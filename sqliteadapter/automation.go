package sqliteadapter

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"time"

	. "github.com/jixoai/keel-board/automation"
	"github.com/jixoai/keel-board/protocol"
	db "github.com/jixoai/keel-board/sqliteadapter/db"
	"github.com/jixoai/keel-board/sqliteadapter/schema"
	"github.com/jixoai/keel-board/storage"
)

// AutomationOptions configure a SQLite automation store.
type AutomationOptions struct {
	// Path is the database file. It is required and its directory must exist.
	Path string
	// BusyTimeout bounds a wait for another connection's write lock. Zero uses
	// db.DefaultBusyTimeout.
	BusyTimeout time.Duration
	// Config bounds retries and leases.
	Config Config
}

// Automation is a SQLite-backed Store. A lease is one BEGIN IMMEDIATE
// transaction, serialized with every other writer by SQLite's file lock; the
// lease token is still compared in the update.
type Automation struct {
	db  *db.DB
	cfg Config
}

// OpenAutomation opens path with opts, applies the schema, and returns a store.
func OpenAutomation(ctx context.Context, opts AutomationOptions) (*Automation, error) {
	cfg, err := opts.Config.WithDefaults()
	if err != nil {
		return nil, err
	}
	handle, err := db.Open(ctx, db.Options{
		Path: opts.Path, BusyTimeout: opts.BusyTimeout,
		ApplicationID: schema.ApplicationID, MaxUserVersion: schema.UserVersion,
	})
	if err != nil {
		return nil, err
	}
	if err := schema.ApplyAll(ctx, handle.SQL()); err != nil {
		_ = handle.Close()
		return nil, err
	}
	return &Automation{db: handle, cfg: cfg}, nil
}

// Close closes the database handle.
func (p *Automation) Close() { _ = p.db.Close() }

// LeaseTTL returns the lease the store grants. Workers compare it with their
// action timeout before they run.
func (p *Automation) LeaseTTL() time.Duration { return p.cfg.LeaseTTL }

// Capabilities implements storage.Reporter.
func (p *Automation) Capabilities() storage.Capabilities { return automationCapabilities() }

// read runs fn in one read-only snapshot after validating the tenant.
func (p *Automation) read(ctx context.Context, tenant string, fn func(*sql.Tx) error) error {
	if err := ValidTenant(tenant); err != nil {
		return err
	}
	return p.db.Read(ctx, fn)
}

// write runs fn in one BEGIN IMMEDIATE transaction after validating the
// tenant.
func (p *Automation) write(ctx context.Context, tenant string, fn func(*sql.Tx) error) error {
	if err := ValidTenant(tenant); err != nil {
		return err
	}
	return p.db.Write(ctx, fn)
}

const watcherColumns = `tenant_id, watcher_id, channel, filter, action, bot_id,
	enabled, cursor_seq, cursor_set, created_at, updated_at`

// actionRecord is the stored form of an ActionSpec. ActionSpec's Params is
// json:"-" so a watcher can never accidentally serialise deployment
// parameters; this record is the one place they are persisted.
type actionRecord struct {
	Name   string          `json:"name"`
	Params json.RawMessage `json:"params,omitempty"`
}

func marshalAction(action ActionSpec) ([]byte, error) {
	raw, err := json.Marshal(actionRecord{Name: action.Name, Params: action.Params})
	if err != nil {
		return nil, protocol.Invalid("action: it isn't JSON")
	}
	return raw, nil
}

func unmarshalAction(raw []byte) (ActionSpec, error) {
	var record actionRecord
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &record); err != nil {
			return ActionSpec{}, fmt.Errorf("automation: decoding an action: %w", err)
		}
	}
	return ActionSpec{Name: record.Name, Params: record.Params}, nil
}

func scanWatcher(row rowScanner) (Watcher, error) {
	var (
		watcher   Watcher
		filterRaw string
		actionRaw string
		enabled   int
		cursorSeq int64
		cursorSet int
		created   int64
		modified  int64
	)
	if err := row.Scan(&watcher.Tenant, &watcher.ID, &watcher.Channel, &filterRaw,
		&actionRaw, &watcher.Bot, &enabled, &cursorSeq, &cursorSet,
		&created, &modified); err != nil {
		return Watcher{}, err
	}
	watcher.Enabled = enabled != 0
	watcher.Cursor = uint64(cursorSeq)
	watcher.CursorSet = cursorSet != 0
	watcher.CreatedAt = db.FromMicros(created)
	watcher.UpdatedAt = db.FromMicros(modified)
	if filterRaw != "" {
		if err := json.Unmarshal([]byte(filterRaw), &watcher.Filter); err != nil {
			return Watcher{}, fmt.Errorf("automation: decoding watcher %s filter: %w", watcher.ID, err)
		}
	}
	decodedAction, err := unmarshalAction([]byte(actionRaw))
	if err != nil {
		return Watcher{}, fmt.Errorf("automation: decoding watcher %s: %w", watcher.ID, err)
	}
	watcher.Action = decodedAction
	return watcher, nil
}

// CreateWatcher implements Store.
func (p *Automation) CreateWatcher(ctx context.Context, watcher Watcher) (Watcher, error) {
	watcher = NormalizeWatcher(watcher)
	if err := watcher.Validate(); err != nil {
		return Watcher{}, err
	}
	filter, err := json.Marshal(watcher.Filter)
	if err != nil {
		return Watcher{}, protocol.Invalid("filter: it isn't JSON")
	}
	action, err := marshalAction(watcher.Action)
	if err != nil {
		return Watcher{}, err
	}
	var stored Watcher
	err = p.write(ctx, watcher.Tenant, func(tx *sql.Tx) error {
		at := db.Micros(time.Now())
		var err error
		stored, err = scanWatcher(tx.QueryRowContext(ctx, `
			INSERT INTO board_watchers
				(tenant_id, watcher_id, channel, filter, action, bot_id, enabled,
				 cursor_seq, cursor_set, created_at, updated_at)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
			RETURNING `+watcherColumns,
			watcher.Tenant, watcher.ID, watcher.Channel, string(filter), string(action),
			watcher.Bot, boolInt(watcher.Enabled), int64(watcher.Cursor),
			boolInt(watcher.CursorSet || watcher.Cursor > 0), at, at))
		if db.IsUnique(err) {
			return ErrExists
		}
		return err
	})
	if err != nil {
		return Watcher{}, err
	}
	return stored, nil
}

// Watcher implements Store.
func (p *Automation) Watcher(ctx context.Context, tenant, id string) (Watcher, bool, error) {
	var (
		stored Watcher
		found  bool
	)
	err := p.read(ctx, tenant, func(tx *sql.Tx) error {
		var err error
		stored, err = scanWatcher(tx.QueryRowContext(ctx, `
			SELECT `+watcherColumns+` FROM board_watchers
			WHERE tenant_id = ? AND watcher_id = ?`, tenant, id))
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		found = err == nil
		return err
	})
	if err != nil {
		return Watcher{}, false, err
	}
	return stored, found, nil
}

// Watchers implements Store.
func (p *Automation) Watchers(ctx context.Context, tenant string) ([]Watcher, error) {
	out := make([]Watcher, 0)
	err := p.read(ctx, tenant, func(tx *sql.Tx) error {
		rows, err := tx.QueryContext(ctx, `
			SELECT `+watcherColumns+` FROM board_watchers
			WHERE tenant_id = ? ORDER BY watcher_id`, tenant)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			watcher, err := scanWatcher(rows)
			if err != nil {
				return err
			}
			out = append(out, watcher)
		}
		return rows.Err()
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// UpdateWatcher implements Store.
func (p *Automation) UpdateWatcher(ctx context.Context, watcher Watcher) (Watcher, error) {
	watcher = NormalizeWatcher(watcher)
	if err := watcher.Validate(); err != nil {
		return Watcher{}, err
	}
	filter, err := json.Marshal(watcher.Filter)
	if err != nil {
		return Watcher{}, protocol.Invalid("filter: it isn't JSON")
	}
	action, err := marshalAction(watcher.Action)
	if err != nil {
		return Watcher{}, err
	}
	var stored Watcher
	err = p.write(ctx, watcher.Tenant, func(tx *sql.Tx) error {
		var err error
		stored, err = scanWatcher(tx.QueryRowContext(ctx, `
			UPDATE board_watchers
			SET channel = ?, filter = ?, action = ?, bot_id = ?, updated_at = ?
			WHERE tenant_id = ? AND watcher_id = ?
			RETURNING `+watcherColumns,
			watcher.Channel, string(filter), string(action), watcher.Bot,
			db.Micros(time.Now()), watcher.Tenant, watcher.ID))
		if errors.Is(err, sql.ErrNoRows) {
			return ErrNotFound
		}
		return err
	})
	if err != nil {
		return Watcher{}, err
	}
	return stored, nil
}

// SetWatcherEnabled implements Store.
func (p *Automation) SetWatcherEnabled(ctx context.Context, tenant, id string, enabled bool, cursor *uint64) (Watcher, error) {
	var cursorValue any
	if cursor != nil {
		cursorValue = int64(*cursor)
	}
	var stored Watcher
	err := p.write(ctx, tenant, func(tx *sql.Tx) error {
		var err error
		stored, err = scanWatcher(tx.QueryRowContext(ctx, `
			UPDATE board_watchers
			SET enabled = ?,
				cursor_seq = MAX(cursor_seq, COALESCE(?, cursor_seq)),
				cursor_set = CASE WHEN ? IS NOT NULL THEN 1 ELSE cursor_set END,
				updated_at = ?
			WHERE tenant_id = ? AND watcher_id = ?
			RETURNING `+watcherColumns,
			boolInt(enabled), cursorValue, cursorValue, db.Micros(time.Now()), tenant, id))
		if errors.Is(err, sql.ErrNoRows) {
			return ErrNotFound
		}
		return err
	})
	if err != nil {
		return Watcher{}, err
	}
	return stored, nil
}

// DeleteWatcher implements Store.
func (p *Automation) DeleteWatcher(ctx context.Context, tenant, id string) error {
	return p.write(ctx, tenant, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, `
			DELETE FROM board_watch_deliveries WHERE tenant_id = ? AND watcher_id = ?`,
			tenant, id); err != nil {
			return err
		}
		result, err := tx.ExecContext(ctx, `
			DELETE FROM board_watchers WHERE tenant_id = ? AND watcher_id = ?`, tenant, id)
		if err != nil {
			return err
		}
		affected, err := result.RowsAffected()
		if err != nil {
			return err
		}
		if affected == 0 {
			return ErrNotFound
		}
		return nil
	})
}

// AdvanceWatcher implements Store.
func (p *Automation) AdvanceWatcher(ctx context.Context, tenant, id string, cursor uint64, events []uint64) (int, error) {
	added := 0
	err := p.write(ctx, tenant, func(tx *sql.Tx) error {
		at := db.Micros(time.Now())
		var (
			current int64
			enabled int
		)
		err := tx.QueryRowContext(ctx, `
			SELECT cursor_seq, enabled FROM board_watchers
			WHERE tenant_id = ? AND watcher_id = ?`, tenant, id).Scan(&current, &enabled)
		if errors.Is(err, sql.ErrNoRows) {
			return ErrNotFound
		}
		if err != nil {
			return err
		}
		if enabled == 0 {
			return ErrWatcherDisabled
		}
		if cursor <= uint64(current) {
			_, err := tx.ExecContext(ctx, `
				UPDATE board_watchers SET cursor_set = 1, updated_at = ?
				WHERE tenant_id = ? AND watcher_id = ?`, at, tenant, id)
			return err
		}
		seen := make(map[uint64]struct{}, len(events))
		sorted := make([]uint64, 0, len(events))
		for _, seq := range events {
			if seq == 0 || seq <= uint64(current) || seq > cursor {
				continue
			}
			if _, duplicate := seen[seq]; duplicate {
				continue
			}
			seen[seq] = struct{}{}
			sorted = append(sorted, seq)
		}
		sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
		for _, seq := range sorted {
			result, err := tx.ExecContext(ctx, `
				INSERT INTO board_watch_deliveries
					(tenant_id, watcher_id, event_seq, next_at, created_at, updated_at)
				VALUES (?, ?, ?, ?, ?, ?)
				ON CONFLICT (tenant_id, watcher_id, event_seq) DO NOTHING`,
				tenant, id, int64(seq), at, at, at)
			if err != nil {
				return err
			}
			affected, err := result.RowsAffected()
			if err != nil {
				return err
			}
			added += int(affected)
		}
		_, err = tx.ExecContext(ctx, `
			UPDATE board_watchers SET cursor_seq = ?, cursor_set = 1, updated_at = ?
			WHERE tenant_id = ? AND watcher_id = ?`, int64(cursor), at, tenant, id)
		return err
	})
	if err != nil {
		return 0, err
	}
	return added, nil
}

// watchDeliveryColumns selects a delivery without its lease credential.
const watchDeliveryColumns = `tenant_id, watcher_id, event_seq, state, attempts, next_at,
	last_error, lease_owner, lease_token, lease_until, created_at, updated_at, completed_at`

func scanWatchDelivery(row rowScanner) (Delivery, error) {
	var (
		delivery   Delivery
		eventSeq   int64
		nextAt     int64
		leaseUntil sql.NullInt64
		created    int64
		modified   int64
		completed  sql.NullInt64
	)
	if err := row.Scan(&delivery.Tenant, &delivery.WatcherID, &eventSeq, &delivery.State,
		&delivery.Attempts, &nextAt, &delivery.LastError, &delivery.LeaseOwner,
		&delivery.Lease, &leaseUntil, &created, &modified, &completed); err != nil {
		return Delivery{}, err
	}
	delivery.EventSeq = uint64(eventSeq)
	delivery.NextAt = db.FromMicros(nextAt)
	delivery.CreatedAt = db.FromMicros(created)
	delivery.UpdatedAt = db.FromMicros(modified)
	if leaseUntil.Valid {
		delivery.LeaseUntil = db.FromMicros(leaseUntil.Int64)
	}
	if completed.Valid {
		value := db.FromMicros(completed.Int64)
		delivery.Completed = &value
	}
	return delivery, nil
}

// LeaseDeliveries implements Store.
func (p *Automation) LeaseDeliveries(ctx context.Context, tenant string, limit int, owner string) ([]Delivery, error) {
	if limit <= 0 {
		limit = 10
	}
	owner = LeaseOwner(owner)
	ttl := p.cfg.LeaseTTL.Microseconds()
	out := make([]Delivery, 0, limit)
	err := p.write(ctx, tenant, func(tx *sql.Tx) error {
		at := db.Micros(time.Now())
		rows, err := tx.QueryContext(ctx, `
			SELECT watcher_id, event_seq FROM (
				SELECT watcher_id, event_seq, state, next_at, lease_until,
					ROW_NUMBER() OVER (PARTITION BY watcher_id ORDER BY event_seq) AS position
				FROM board_watch_deliveries
				WHERE tenant_id = ? AND state IN ('pending', 'leased')
					AND watcher_id IN (
						SELECT watcher_id FROM board_watchers
						WHERE tenant_id = ? AND enabled = 1
					)
			) ranked
			WHERE position = 1
				AND ((state = 'pending' AND next_at <= ?)
					OR (state = 'leased' AND lease_until <= ?))
			ORDER BY event_seq
			LIMIT ?`, tenant, tenant, at, at, limit)
		if err != nil {
			return err
		}
		type head struct {
			watcherID string
			eventSeq  int64
		}
		heads := make([]head, 0, limit)
		for rows.Next() {
			var item head
			if err := rows.Scan(&item.watcherID, &item.eventSeq); err != nil {
				rows.Close()
				return err
			}
			heads = append(heads, item)
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return err
		}
		rows.Close()
		for _, item := range heads {
			token, err := NewLeaseToken()
			if err != nil {
				return err
			}
			delivery, err := scanWatchDelivery(tx.QueryRowContext(ctx, `
				UPDATE board_watch_deliveries
				SET state = 'leased', lease_owner = ?, lease_token = ?,
					lease_until = ?, updated_at = ?
				WHERE tenant_id = ? AND watcher_id = ? AND event_seq = ?
					AND ((state = 'pending' AND next_at <= ?)
						OR (state = 'leased' AND lease_until <= ?))
				RETURNING `+watchDeliveryColumns,
				owner, token, at+ttl, at, tenant, item.watcherID, item.eventSeq, at, at))
			if errors.Is(err, sql.ErrNoRows) {
				continue
			}
			if err != nil {
				return err
			}
			delivery.Lease = token
			out = append(out, delivery)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// AckDelivery implements Store. Every settlement UPDATE repeats the lease
// token and expiry, so a lease that changed after the row read cannot be
// settled; a zero-row update is ErrLeaseLost.
func (p *Automation) AckDelivery(ctx context.Context, tenant, watcherID string, eventSeq uint64, lease string, jobErr error) (AckResult, error) {
	var result AckResult
	err := p.write(ctx, tenant, func(tx *sql.Tx) error {
		at := db.Micros(time.Now())
		var (
			state     string
			attempts  int
			token     string
			leaseTill sql.NullInt64
		)
		err := tx.QueryRowContext(ctx, `
			SELECT state, attempts, lease_token, lease_until
			FROM board_watch_deliveries
			WHERE tenant_id = ? AND watcher_id = ? AND event_seq = ?`,
			tenant, watcherID, int64(eventSeq)).
			Scan(&state, &attempts, &token, &leaseTill)
		if errors.Is(err, sql.ErrNoRows) {
			return ErrLeaseLost
		}
		if err != nil {
			return err
		}
		if state != StateLeased || token == "" || token != lease || !leaseTill.Valid || leaseTill.Int64 <= at {
			return ErrLeaseLost
		}
		if jobErr == nil {
			updated, err := tx.ExecContext(ctx, `
				UPDATE board_watch_deliveries
				SET state = 'done', lease_owner = '', lease_token = '', lease_until = NULL,
					updated_at = ?, completed_at = ?
				WHERE tenant_id = ? AND watcher_id = ? AND event_seq = ?
					AND state = 'leased' AND lease_token = ? AND lease_until > ?`,
				at, at, tenant, watcherID, int64(eventSeq), lease, at)
			if err != nil {
				return err
			}
			if err := expectLeaseUpdate(updated); err != nil {
				return err
			}
			result = AckResult{State: StateDone, Attempts: attempts, Acked: true}
			return nil
		}
		attempts++
		code := ErrorCode(jobErr)
		if IsPermanent(jobErr) || attempts >= p.cfg.Retry.MaxAttempts {
			updated, err := tx.ExecContext(ctx, `
				UPDATE board_watch_deliveries
				SET state = 'dead', attempts = ?, last_error = ?,
					lease_owner = '', lease_token = '', lease_until = NULL,
					updated_at = ?, completed_at = ?
				WHERE tenant_id = ? AND watcher_id = ? AND event_seq = ?
					AND state = 'leased' AND lease_token = ? AND lease_until > ?`,
				attempts, code, at, at, tenant, watcherID, int64(eventSeq), lease, at)
			if err != nil {
				return err
			}
			if err := expectLeaseUpdate(updated); err != nil {
				return err
			}
			result = AckResult{State: StateDead, Attempts: attempts, Dead: true}
			return nil
		}
		updated, err := tx.ExecContext(ctx, `
			UPDATE board_watch_deliveries
			SET state = 'pending', attempts = ?, last_error = ?, next_at = ?,
				lease_owner = '', lease_token = '', lease_until = NULL,
				updated_at = ?, completed_at = NULL
			WHERE tenant_id = ? AND watcher_id = ? AND event_seq = ?
				AND state = 'leased' AND lease_token = ? AND lease_until > ?`,
			attempts, code, at+p.cfg.Retry.Delay(attempts).Microseconds(),
			at, tenant, watcherID, int64(eventSeq), lease, at)
		if err != nil {
			return err
		}
		if err := expectLeaseUpdate(updated); err != nil {
			return err
		}
		result = AckResult{State: StatePending, Attempts: attempts, Retried: true}
		return nil
	})
	if err != nil {
		return AckResult{}, err
	}
	return result, nil
}

// ReleaseDelivery implements Store.
func (p *Automation) ReleaseDelivery(ctx context.Context, tenant, watcherID string, eventSeq uint64, lease string, delay time.Duration) error {
	if delay < 0 {
		delay = 0
	}
	return p.write(ctx, tenant, func(tx *sql.Tx) error {
		at := db.Micros(time.Now())
		result, err := tx.ExecContext(ctx, `
			UPDATE board_watch_deliveries
			SET state = 'pending', next_at = ?,
				lease_owner = '', lease_token = '', lease_until = NULL, updated_at = ?
			WHERE tenant_id = ? AND watcher_id = ? AND event_seq = ?
				AND state = 'leased' AND lease_token = ? AND lease_until > ?`,
			at+delay.Microseconds(), at, tenant, watcherID, int64(eventSeq), lease, at)
		if err != nil {
			return err
		}
		affected, err := result.RowsAffected()
		if err != nil {
			return err
		}
		if affected == 0 {
			return ErrLeaseLost
		}
		return nil
	})
}

// RenewDelivery implements Store.
func (p *Automation) RenewDelivery(ctx context.Context, tenant, watcherID string, eventSeq uint64, lease string, ttl time.Duration) error {
	if ttl <= 0 {
		ttl = p.cfg.LeaseTTL
	}
	return p.write(ctx, tenant, func(tx *sql.Tx) error {
		at := db.Micros(time.Now())
		result, err := tx.ExecContext(ctx, `
			UPDATE board_watch_deliveries
			SET lease_until = ?, updated_at = ?
			WHERE tenant_id = ? AND watcher_id = ? AND event_seq = ?
				AND state = 'leased' AND lease_token = ? AND lease_until > ?`,
			at+ttl.Microseconds(), at, tenant, watcherID, int64(eventSeq), lease, at)
		if err != nil {
			return err
		}
		affected, err := result.RowsAffected()
		if err != nil {
			return err
		}
		if affected == 0 {
			return ErrLeaseLost
		}
		return nil
	})
}

// Deliveries implements Store.
func (p *Automation) Deliveries(ctx context.Context, tenant, watcherID string, limit int) ([]Delivery, error) {
	return p.listDeliveries(ctx, tenant, watcherID, "", limit)
}

// DeadDeliveries implements Store.
func (p *Automation) DeadDeliveries(ctx context.Context, tenant, watcherID string, limit int) ([]Delivery, error) {
	return p.listDeliveries(ctx, tenant, watcherID, StateDead, limit)
}

func (p *Automation) listDeliveries(ctx context.Context, tenant, watcherID, state string, limit int) ([]Delivery, error) {
	if limit <= 0 {
		limit = 100
	}
	out := make([]Delivery, 0)
	err := p.read(ctx, tenant, func(tx *sql.Tx) error {
		query := `SELECT ` + watchDeliveryColumns + ` FROM board_watch_deliveries
			WHERE tenant_id = ? AND watcher_id = ?`
		args := []any{tenant, watcherID}
		if state != "" {
			query += ` AND state = ?`
			args = append(args, state)
		}
		query += ` ORDER BY event_seq LIMIT ?`
		args = append(args, limit)
		rows, err := tx.QueryContext(ctx, query, args...)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			delivery, err := scanWatchDelivery(rows)
			if err != nil {
				return err
			}
			out = append(out, delivery)
		}
		return rows.Err()
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// RetryDelivery implements Store.
func (p *Automation) RetryDelivery(ctx context.Context, tenant, watcherID string, eventSeq uint64) error {
	return p.write(ctx, tenant, func(tx *sql.Tx) error {
		at := db.Micros(time.Now())
		result, err := tx.ExecContext(ctx, `
			UPDATE board_watch_deliveries
			SET state = 'pending', attempts = 0, last_error = '', next_at = ?,
				completed_at = NULL, updated_at = ?
			WHERE tenant_id = ? AND watcher_id = ? AND event_seq = ? AND state = 'dead'`,
			at, at, tenant, watcherID, int64(eventSeq))
		if err != nil {
			return err
		}
		affected, err := result.RowsAffected()
		if err != nil {
			return err
		}
		if affected == 0 {
			return ErrNotDead
		}
		return nil
	})
}

// ClearDeliveries implements Store.
func (p *Automation) ClearDeliveries(ctx context.Context, tenant, watcherID string) (int64, error) {
	var removed int64
	err := p.write(ctx, tenant, func(tx *sql.Tx) error {
		var exists bool
		if err := tx.QueryRowContext(ctx, `
			SELECT EXISTS (SELECT 1 FROM board_watchers WHERE tenant_id = ? AND watcher_id = ?)`,
			tenant, watcherID).Scan(&exists); err != nil {
			return err
		}
		if !exists {
			return ErrNotFound
		}
		result, err := tx.ExecContext(ctx, `
			DELETE FROM board_watch_deliveries
			WHERE tenant_id = ? AND watcher_id = ? AND state = 'dead'`, tenant, watcherID)
		if err != nil {
			return err
		}
		removed, err = result.RowsAffected()
		return err
	})
	if err != nil {
		return 0, err
	}
	return removed, nil
}

// DeliveryDepth implements Store.
func (p *Automation) DeliveryDepth(ctx context.Context, tenant, watcherID string) (Depth, error) {
	var depth Depth
	err := p.read(ctx, tenant, func(tx *sql.Tx) error {
		return tx.QueryRowContext(ctx, `
			SELECT
				COALESCE(SUM(CASE WHEN state = 'pending' THEN 1 ELSE 0 END), 0),
				COALESCE(SUM(CASE WHEN state = 'leased' THEN 1 ELSE 0 END), 0),
				COALESCE(SUM(CASE WHEN state = 'done' THEN 1 ELSE 0 END), 0),
				COALESCE(SUM(CASE WHEN state = 'dead' THEN 1 ELSE 0 END), 0)
			FROM board_watch_deliveries
			WHERE tenant_id = ? AND watcher_id = ?`, tenant, watcherID).
			Scan(&depth.Pending, &depth.Leased, &depth.Done, &depth.Dead)
	})
	if err != nil {
		return Depth{}, err
	}
	return depth, nil
}

// WatcherStats implements StatsReader.
func (p *Automation) WatcherStats(ctx context.Context, tenant, watcherID string) (WatcherStats, error) {
	var stats WatcherStats
	err := p.read(ctx, tenant, func(tx *sql.Tx) error {
		var last sql.NullInt64
		if err := tx.QueryRowContext(ctx, `
			SELECT COALESCE(SUM(CASE WHEN state = 'dead' THEN 1 ELSE 0 END), 0), MAX(updated_at)
			FROM board_watch_deliveries
			WHERE tenant_id = ? AND watcher_id = ?`, tenant, watcherID).
			Scan(&stats.Dead, &last); err != nil {
			return err
		}
		if last.Valid {
			stats.LastDeliveryAt = db.FromMicros(last.Int64)
		}
		err := tx.QueryRowContext(ctx, `
			SELECT last_error FROM board_watch_deliveries
			WHERE tenant_id = ? AND watcher_id = ? AND last_error <> ''
			ORDER BY updated_at DESC, event_seq DESC LIMIT 1`, tenant, watcherID).
			Scan(&stats.LastError)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		return err
	})
	if err != nil {
		return WatcherStats{}, err
	}
	return stats, nil
}

const scheduleColumns = `tenant_id, schedule_id, channel, COALESCE(re, 0), message_text, labels,
	creator_actor, creator_kind, COALESCE(creator_via, '{}'), creation_key, creation_digest,
	next_run_at, COALESCE(every_seconds, 0), until_at, COALESCE(times, 0),
	sent, status, attempts, last_error, cancel_reason, lease_owner, lease_token,
	lease_until, created_at, updated_at, completed_at`

func scanSchedule(row rowScanner) (Schedule, error) {
	var (
		schedule     Schedule
		re           int64
		labels       string
		creatorVia   string
		nextRun      int64
		everySeconds int
		untilAt      sql.NullInt64
		times        int
		leaseUntil   sql.NullInt64
		created      int64
		modified     int64
		completed    sql.NullInt64
	)
	if err := row.Scan(&schedule.Tenant, &schedule.ID, &schedule.Channel, &re,
		&schedule.Text, &labels, &schedule.Creator, &schedule.CreatorKind, &creatorVia,
		&schedule.CreationKey, &schedule.CreationDigest, &nextRun,
		&everySeconds, &untilAt, &times, &schedule.Sent, &schedule.Status,
		&schedule.Attempts, &schedule.LastError, &schedule.CancelReason,
		&schedule.LeaseOwner, &schedule.Lease, &leaseUntil,
		&created, &modified, &completed); err != nil {
		return Schedule{}, err
	}
	if labels != "" {
		if err := json.Unmarshal([]byte(labels), &schedule.Labels); err != nil {
			return Schedule{}, fmt.Errorf("automation: decoding schedule %s labels: %w", schedule.ID, err)
		}
	}
	if creatorVia != "" && creatorVia != "{}" {
		var via protocol.Via
		if err := json.Unmarshal([]byte(creatorVia), &via); err != nil {
			return Schedule{}, fmt.Errorf("automation: decoding schedule %s creator via: %w", schedule.ID, err)
		}
		if via.Name != "" {
			schedule.CreatorVia = &via
		}
	}
	if re != 0 {
		value := uint64(re)
		schedule.Re = &value
	}
	schedule.EverySeconds = everySeconds
	schedule.Times = times
	schedule.NextRunAt = db.FromMicros(nextRun)
	schedule.CreatedAt = db.FromMicros(created)
	schedule.UpdatedAt = db.FromMicros(modified)
	if untilAt.Valid {
		value := db.FromMicros(untilAt.Int64)
		schedule.UntilAt = &value
	}
	if leaseUntil.Valid {
		schedule.LeaseUntil = db.FromMicros(leaseUntil.Int64)
	}
	if completed.Valid {
		value := db.FromMicros(completed.Int64)
		schedule.Completed = &value
	}
	return schedule, nil
}

func marshalLabels(labels map[string]string) ([]byte, error) {
	if labels == nil {
		labels = map[string]string{}
	}
	raw, err := json.Marshal(labels)
	if err != nil {
		return nil, protocol.Invalid("labels: they aren't JSON")
	}
	return raw, nil
}

// CreateSchedule implements Store.
func (p *Automation) CreateSchedule(ctx context.Context, schedule Schedule) (Schedule, error) {
	if schedule.ID == "" {
		id, err := NewScheduleID()
		if err != nil {
			return Schedule{}, err
		}
		schedule.ID = id
	}
	if schedule.Status == "" {
		schedule.Status = SchedulePending
	}
	if err := schedule.Validate(); err != nil {
		return Schedule{}, err
	}
	if schedule.Status != SchedulePending {
		return Schedule{}, protocol.Invalid("status: a new schedule is pending")
	}
	labels, err := marshalLabels(schedule.Labels)
	if err != nil {
		return Schedule{}, err
	}
	var re any
	if schedule.Re != nil {
		re = int64(*schedule.Re)
	}
	var every, times any
	if schedule.EverySeconds > 0 {
		every = schedule.EverySeconds
	}
	if schedule.Times > 0 {
		times = schedule.Times
	}
	var until any
	if schedule.UntilAt != nil {
		until = db.Micros(*schedule.UntilAt)
	}
	var via any
	if schedule.CreatorVia != nil {
		raw, err := json.Marshal(schedule.CreatorVia)
		if err != nil {
			return Schedule{}, protocol.Invalid("creatorVia: it isn't JSON")
		}
		via = string(raw)
	}
	var stored Schedule
	err = p.write(ctx, schedule.Tenant, func(tx *sql.Tx) error {
		at := db.Micros(time.Now())
		var err error
		stored, err = scanSchedule(tx.QueryRowContext(ctx, `
			INSERT INTO board_schedules
				(tenant_id, schedule_id, channel, re, message_text, labels, creator_actor,
				 creator_kind, creator_via, creation_key, creation_digest,
				 next_run_at, every_seconds, until_at, times, status, created_at, updated_at)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'pending', ?, ?)
			ON CONFLICT DO NOTHING
			RETURNING `+scheduleColumns,
			schedule.Tenant, schedule.ID, schedule.Channel, re, schedule.Text,
			string(labels), schedule.Creator, schedule.CreatorKind, via,
			schedule.CreationKey, schedule.CreationDigest, db.Micros(schedule.NextRunAt),
			every, until, times, at, at))
		if err == nil {
			return nil
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		// A unique conflict: a creation-key retry answers the first plan,
		// while another digest or a duplicate schedule ID is a conflict.
		if schedule.CreationKey == "" {
			return ErrExists
		}
		existing, lookupErr := scanSchedule(tx.QueryRowContext(ctx, `
			SELECT `+scheduleColumns+` FROM board_schedules
			WHERE tenant_id = ? AND creation_key = ?`, schedule.Tenant, schedule.CreationKey))
		if lookupErr != nil {
			return ErrExists
		}
		if existing.CreationDigest != schedule.CreationDigest {
			return ErrExists
		}
		existing.Replayed = true
		stored = existing
		return nil
	})
	if db.IsUnique(err) {
		return Schedule{}, ErrExists
	}
	if err != nil {
		return Schedule{}, err
	}
	return stored, nil
}

// Schedule implements Store.
func (p *Automation) Schedule(ctx context.Context, tenant, id string) (Schedule, bool, error) {
	var (
		stored Schedule
		found  bool
	)
	err := p.read(ctx, tenant, func(tx *sql.Tx) error {
		var err error
		stored, err = scanSchedule(tx.QueryRowContext(ctx, `
			SELECT `+scheduleColumns+` FROM board_schedules
			WHERE tenant_id = ? AND schedule_id = ?`, tenant, id))
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		found = err == nil
		return err
	})
	if err != nil {
		return Schedule{}, false, err
	}
	return stored, found, nil
}

// Schedules implements Store.
func (p *Automation) Schedules(ctx context.Context, tenant string) ([]Schedule, error) {
	out := make([]Schedule, 0)
	err := p.read(ctx, tenant, func(tx *sql.Tx) error {
		rows, err := tx.QueryContext(ctx, `
			SELECT `+scheduleColumns+` FROM board_schedules
			WHERE tenant_id = ? ORDER BY next_run_at, schedule_id`, tenant)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			schedule, err := scanSchedule(rows)
			if err != nil {
				return err
			}
			out = append(out, schedule)
		}
		return rows.Err()
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// UpdateSchedule implements Store.
func (p *Automation) UpdateSchedule(ctx context.Context, schedule Schedule) (Schedule, error) {
	var stored Schedule
	err := p.write(ctx, schedule.Tenant, func(tx *sql.Tx) error {
		current, err := scanSchedule(tx.QueryRowContext(ctx, `
			SELECT `+scheduleColumns+` FROM board_schedules
			WHERE tenant_id = ? AND schedule_id = ?`, schedule.Tenant, schedule.ID))
		if errors.Is(err, sql.ErrNoRows) {
			return ErrNotFound
		}
		if err != nil {
			return err
		}
		if schedule.ExpectedUpdatedAt != nil && !SameInstant(current.UpdatedAt, *schedule.ExpectedUpdatedAt) {
			return ErrVersionConflict
		}
		if current.LeaseUntil.After(time.Now().UTC()) {
			return ErrLeased
		}
		updated := CloneSchedule(schedule)
		updated.Creator = current.Creator
		updated.CreatorKind = current.CreatorKind
		updated.CreatorVia = current.CreatorVia
		updated.CreationKey = current.CreationKey
		updated.CreationDigest = current.CreationDigest
		updated.Status = current.Status
		updated.Sent = current.Sent
		updated.Attempts = current.Attempts
		updated.LastError = current.LastError
		updated.CancelReason = current.CancelReason
		updated.CreatedAt = current.CreatedAt
		updated.Completed = current.Completed
		updated.Lease = ""
		updated.LeaseOwner = ""
		updated.LeaseUntil = time.Time{}
		if err := updated.Validate(); err != nil {
			return err
		}
		labels, err := marshalLabels(updated.Labels)
		if err != nil {
			return err
		}
		var re any
		if updated.Re != nil {
			re = int64(*updated.Re)
		}
		var every, times, until any
		if updated.EverySeconds > 0 {
			every = updated.EverySeconds
		}
		if updated.Times > 0 {
			times = updated.Times
		}
		if updated.UntilAt != nil {
			until = db.Micros(*updated.UntilAt)
		}
		stored, err = scanSchedule(tx.QueryRowContext(ctx, `
			UPDATE board_schedules
			SET channel = ?, re = ?, message_text = ?, labels = ?, next_run_at = ?,
				every_seconds = ?, until_at = ?, times = ?, updated_at = ?
			WHERE tenant_id = ? AND schedule_id = ?
			RETURNING `+scheduleColumns,
			updated.Channel, re, updated.Text, string(labels), db.Micros(updated.NextRunAt),
			every, until, times, db.Micros(time.Now()), updated.Tenant, updated.ID))
		return err
	})
	if err != nil {
		return Schedule{}, err
	}
	return stored, nil
}

// SetScheduleEnabled implements Store.
func (p *Automation) SetScheduleEnabled(ctx context.Context, tenant, id string, enabled bool, now time.Time) (Schedule, error) {
	if now.IsZero() {
		now = time.Now().UTC()
	}
	var stored Schedule
	err := p.write(ctx, tenant, func(tx *sql.Tx) error {
		current, err := scanSchedule(tx.QueryRowContext(ctx, `
			SELECT `+scheduleColumns+` FROM board_schedules
			WHERE tenant_id = ? AND schedule_id = ?`, tenant, id))
		if errors.Is(err, sql.ErrNoRows) {
			return ErrNotFound
		}
		if err != nil {
			return err
		}
		if current.LeaseUntil.After(now) {
			return ErrLeased
		}
		if enabled {
			switch current.Status {
			case SchedulePending:
				if current.NextRunAt.Before(now) {
					current.NextRunAt = now
				}
			case ScheduleDisabled, ScheduleDead:
				current.Status = SchedulePending
				current.Attempts = 0
				current.LastError = ""
				current.CancelReason = ""
				current.Completed = nil
				if current.NextRunAt.Before(now) {
					current.NextRunAt = now
				}
			default:
				return ErrScheduleNotPending
			}
		} else {
			switch current.Status {
			case SchedulePending, ScheduleDisabled:
				current.Status = ScheduleDisabled
			default:
				return ErrScheduleNotPending
			}
		}
		var completed any
		if current.Completed != nil {
			completed = db.Micros(*current.Completed)
		}
		stored, err = scanSchedule(tx.QueryRowContext(ctx, `
			UPDATE board_schedules
			SET status = ?, next_run_at = ?, attempts = ?, last_error = ?,
				cancel_reason = ?, completed_at = ?,
				lease_owner = '', lease_token = '', lease_until = NULL, updated_at = ?
			WHERE tenant_id = ? AND schedule_id = ?
			RETURNING `+scheduleColumns,
			current.Status, db.Micros(current.NextRunAt), current.Attempts,
			current.LastError, current.CancelReason, completed,
			db.Micros(time.Now()), tenant, id))
		return err
	})
	if err != nil {
		return Schedule{}, err
	}
	return stored, nil
}

// DeleteSchedule implements Store.
func (p *Automation) DeleteSchedule(ctx context.Context, tenant, id string) error {
	return p.write(ctx, tenant, func(tx *sql.Tx) error {
		result, err := tx.ExecContext(ctx, `
			DELETE FROM board_schedules WHERE tenant_id = ? AND schedule_id = ?`, tenant, id)
		if err != nil {
			return err
		}
		affected, err := result.RowsAffected()
		if err != nil {
			return err
		}
		if affected == 0 {
			return ErrNotFound
		}
		return nil
	})
}

// LeaseSchedules implements Store.
func (p *Automation) LeaseSchedules(ctx context.Context, tenant string, limit int, owner string) ([]Schedule, error) {
	if limit <= 0 {
		limit = 10
	}
	owner = LeaseOwner(owner)
	ttl := p.cfg.LeaseTTL.Microseconds()
	out := make([]Schedule, 0, limit)
	err := p.write(ctx, tenant, func(tx *sql.Tx) error {
		at := db.Micros(time.Now())
		rows, err := tx.QueryContext(ctx, `
			SELECT schedule_id FROM board_schedules
			WHERE tenant_id = ? AND status = 'pending' AND next_run_at <= ?
				AND (lease_until IS NULL OR lease_until <= ?)
			ORDER BY next_run_at, schedule_id
			LIMIT ?`, tenant, at, at, limit)
		if err != nil {
			return err
		}
		ids := make([]string, 0, limit)
		for rows.Next() {
			var id string
			if err := rows.Scan(&id); err != nil {
				rows.Close()
				return err
			}
			ids = append(ids, id)
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return err
		}
		rows.Close()
		for _, id := range ids {
			token, err := NewLeaseToken()
			if err != nil {
				return err
			}
			schedule, err := scanSchedule(tx.QueryRowContext(ctx, `
				UPDATE board_schedules
				SET lease_owner = ?, lease_token = ?, lease_until = ?, updated_at = ?
				WHERE tenant_id = ? AND schedule_id = ? AND status = 'pending'
					AND next_run_at <= ?
					AND (lease_until IS NULL OR lease_until <= ?)
				RETURNING `+scheduleColumns,
				owner, token, at+ttl, at, tenant, id, at, at))
			if errors.Is(err, sql.ErrNoRows) {
				continue
			}
			if err != nil {
				return err
			}
			schedule.Lease = token
			out = append(out, schedule)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// AckSchedule implements Store. The settlement UPDATE repeats the lease token
// and expiry, so a lease that changed after the row read cannot be settled.
func (p *Automation) AckSchedule(ctx context.Context, tenant, id, lease string, result ScheduleResult) (Schedule, error) {
	var stored Schedule
	err := p.write(ctx, tenant, func(tx *sql.Tx) error {
		schedule, err := scanSchedule(tx.QueryRowContext(ctx, `
			SELECT `+scheduleColumns+` FROM board_schedules
			WHERE tenant_id = ? AND schedule_id = ?`, tenant, id))
		if errors.Is(err, sql.ErrNoRows) {
			return ErrLeaseLost
		}
		if err != nil {
			return err
		}
		now := time.Now().UTC()
		if schedule.Lease != lease || !schedule.LeaseUntil.After(now) {
			return ErrLeaseLost
		}
		if result.At.IsZero() {
			result.At = now
		}
		var (
			status       = schedule.Status
			sent         = schedule.Sent
			attempts     = schedule.Attempts
			lastError    = schedule.LastError
			cancelReason = schedule.CancelReason
			nextRunAt    = schedule.NextRunAt
			completed    *time.Time
		)
		switch result.Outcome {
		case ScheduleSent:
			sent++
			attempts = 0
			lastError = ""
			done := result.Done || schedule.EverySeconds == 0
			if !done && schedule.Times > 0 && sent >= schedule.Times {
				done = true
			}
			if !done && schedule.UntilAt != nil && !result.NextRunAt.Before(*schedule.UntilAt) {
				done = true
			}
			if done {
				status = ScheduleDone
				completed = &result.At
			} else {
				status = SchedulePending
				nextRunAt = result.NextRunAt
				if nextRunAt.IsZero() {
					nextRunAt = result.At
				}
			}
		case ScheduleRetry:
			attempts++
			lastError = ErrorCode(result.Err)
			if IsPermanent(result.Err) || attempts >= p.cfg.Retry.MaxAttempts {
				status = ScheduleDead
				completed = &now
			} else {
				status = SchedulePending
				nextRunAt = now.Add(p.cfg.Retry.Delay(attempts))
			}
		case ScheduleRevoked:
			status = ScheduleCanceled
			cancelReason = result.Reason
			if cancelReason == "" {
				cancelReason = "revoked"
			}
			completed = &now
		default:
			return protocol.Invalidf("outcome: %q isn't a schedule outcome", result.Outcome)
		}
		var completedMicros any
		if completed != nil {
			completedMicros = db.Micros(*completed)
		}
		stored, err = scanSchedule(tx.QueryRowContext(ctx, `
			UPDATE board_schedules
			SET status = ?, sent = ?, attempts = ?, last_error = ?,
				cancel_reason = ?, next_run_at = ?, completed_at = ?,
				lease_owner = '', lease_token = '', lease_until = NULL, updated_at = ?
			WHERE tenant_id = ? AND schedule_id = ?
				AND lease_token = ? AND lease_until > ?
			RETURNING `+scheduleColumns,
			status, sent, attempts, lastError, cancelReason, db.Micros(nextRunAt),
			completedMicros, db.Micros(now), tenant, id, lease, db.Micros(now)))
		if errors.Is(err, sql.ErrNoRows) {
			return ErrLeaseLost
		}
		return err
	})
	if err != nil {
		return Schedule{}, err
	}
	return stored, nil
}

// ReleaseSchedule implements Store.
func (p *Automation) ReleaseSchedule(ctx context.Context, tenant, id, lease string, delay time.Duration) error {
	if delay < 0 {
		delay = 0
	}
	return p.write(ctx, tenant, func(tx *sql.Tx) error {
		at := db.Micros(time.Now())
		result, err := tx.ExecContext(ctx, `
			UPDATE board_schedules
			SET next_run_at = CASE WHEN status = 'pending' THEN ? ELSE next_run_at END,
				lease_owner = '', lease_token = '', lease_until = NULL, updated_at = ?
			WHERE tenant_id = ? AND schedule_id = ?
				AND lease_token = ? AND lease_until > ?`,
			at+delay.Microseconds(), at, tenant, id, lease, at)
		if err != nil {
			return err
		}
		affected, err := result.RowsAffected()
		if err != nil {
			return err
		}
		if affected == 0 {
			return ErrLeaseLost
		}
		return nil
	})
}

// RetrySchedule implements Store.
func (p *Automation) RetrySchedule(ctx context.Context, tenant, id string) error {
	return p.write(ctx, tenant, func(tx *sql.Tx) error {
		at := db.Micros(time.Now())
		var (
			status    string
			leaseTill sql.NullInt64
		)
		err := tx.QueryRowContext(ctx, `
			SELECT status, lease_until FROM board_schedules
			WHERE tenant_id = ? AND schedule_id = ?`, tenant, id).Scan(&status, &leaseTill)
		if errors.Is(err, sql.ErrNoRows) {
			return ErrNotFound
		}
		if err != nil {
			return err
		}
		if leaseTill.Valid && leaseTill.Int64 > at {
			return ErrLeased
		}
		if status != ScheduleDead {
			return ErrNotDead
		}
		_, err = tx.ExecContext(ctx, `
			UPDATE board_schedules
			SET status = 'pending', attempts = 0, last_error = '', cancel_reason = '',
				completed_at = NULL, next_run_at = ?, updated_at = ?
			WHERE tenant_id = ? AND schedule_id = ?`, at, at, tenant, id)
		return err
	})
}

// ClearSchedule implements Store.
func (p *Automation) ClearSchedule(ctx context.Context, tenant, id string) error {
	return p.write(ctx, tenant, func(tx *sql.Tx) error {
		var status string
		err := tx.QueryRowContext(ctx, `
			SELECT status FROM board_schedules
			WHERE tenant_id = ? AND schedule_id = ?`, tenant, id).Scan(&status)
		if errors.Is(err, sql.ErrNoRows) {
			return ErrNotFound
		}
		if err != nil {
			return err
		}
		if status != ScheduleDead {
			return ErrNotDead
		}
		_, err = tx.ExecContext(ctx,
			`DELETE FROM board_schedules WHERE tenant_id = ? AND schedule_id = ?`, tenant, id)
		return err
	})
}

var (
	_ Store       = (*Automation)(nil)
	_ StatsReader = (*Automation)(nil)
)
