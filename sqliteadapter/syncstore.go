package sqliteadapter

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	db "github.com/jixoai/keel-board/sqliteadapter/db"
	"github.com/jixoai/keel-board/sqliteadapter/schema"
	boardsync "github.com/jixoai/keel-board/sync"
	. "github.com/jixoai/keel-board/syncstore"
)

// SyncOptions configure a SQLite sync store.
type SyncOptions struct {
	// Path is the database file. It is required and its directory must exist.
	Path string
	// BusyTimeout bounds a wait for another connection's write lock. Zero uses
	// db.DefaultBusyTimeout.
	BusyTimeout time.Duration
	// Config bounds retries and leases.
	Config Config
}

// SyncStore is a SQLite-backed Store. A lease is one BEGIN IMMEDIATE
// transaction, and the row's token is compared in the update, so concurrent
// goroutines in this process are safe. SQLite is assembled for one process, so
// the adapter does not declare CrossProcessLeases; a second process must not
// share the file.
type SyncStore struct {
	db  *db.DB
	cfg Config
}

// OpenSync opens path with opts, applies the schema, and returns a store.
func OpenSync(ctx context.Context, opts SyncOptions) (*SyncStore, error) {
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
	return &SyncStore{db: handle, cfg: cfg}, nil
}

// Close closes the database handle.
func (p *SyncStore) Close() { _ = p.db.Close() }

// read runs fn in one read-only snapshot after validating the tenant.
func (p *SyncStore) read(ctx context.Context, tenant string, fn func(*sql.Tx) error) error {
	if err := ValidTenant(tenant); err != nil {
		return err
	}
	return p.db.Read(ctx, fn)
}

// write runs fn in one BEGIN IMMEDIATE transaction after validating the tenant.
func (p *SyncStore) write(ctx context.Context, tenant string, fn func(*sql.Tx) error) error {
	if err := ValidTenant(tenant); err != nil {
		return err
	}
	return p.db.Write(ctx, fn)
}

// rowScanner is what a row and a row set share.
type rowScanner interface {
	Scan(dest ...any) error
}

const entryColumns = `tenant_id, sync_key, platform, enabled, created_at, updated_at`

func scanEntry(row rowScanner) (Entry, error) {
	var (
		entry    Entry
		enabled  int
		created  int64
		modified int64
	)
	err := row.Scan(&entry.Tenant, &entry.Key, &entry.Platform, &enabled, &created, &modified)
	entry.Enabled = enabled != 0
	entry.CreatedAt = db.FromMicros(created)
	entry.UpdatedAt = db.FromMicros(modified)
	return entry, err
}

// UpsertEntry implements Store.
func (p *SyncStore) UpsertEntry(ctx context.Context, entry Entry) (Entry, error) {
	if err := entry.Validate(); err != nil {
		return Entry{}, err
	}
	var stored Entry
	err := p.write(ctx, entry.Tenant, func(tx *sql.Tx) error {
		at := db.Micros(time.Now())
		var err error
		stored, err = scanEntry(tx.QueryRowContext(ctx, `
			INSERT INTO board_sync_entries (tenant_id, sync_key, platform, enabled, created_at, updated_at)
			VALUES (?, ?, ?, ?, ?, ?)
			ON CONFLICT (tenant_id, sync_key) DO UPDATE
			SET platform = excluded.platform, updated_at = excluded.updated_at
			RETURNING `+entryColumns,
			entry.Tenant, entry.Key, entry.Platform, boolInt(entry.Enabled), at, at))
		return err
	})
	if err != nil {
		return Entry{}, err
	}
	return stored, nil
}

// Entry implements Store.
func (p *SyncStore) Entry(ctx context.Context, tenant string, key boardsync.Key) (Entry, bool, error) {
	if err := ExpectKey(key); err != nil {
		return Entry{}, false, err
	}
	var (
		entry Entry
		found bool
	)
	err := p.read(ctx, tenant, func(tx *sql.Tx) error {
		var err error
		entry, err = scanEntry(tx.QueryRowContext(ctx, `
			SELECT `+entryColumns+` FROM board_sync_entries
			WHERE tenant_id = ? AND sync_key = ?`, tenant, string(key)))
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		found = err == nil
		return err
	})
	if err != nil {
		return Entry{}, false, err
	}
	return entry, found, nil
}

// Entries implements Store.
func (p *SyncStore) Entries(ctx context.Context, tenant string) ([]Entry, error) {
	entries := make([]Entry, 0)
	err := p.read(ctx, tenant, func(tx *sql.Tx) error {
		rows, err := tx.QueryContext(ctx, `
			SELECT `+entryColumns+` FROM board_sync_entries
			WHERE tenant_id = ? ORDER BY sync_key`, tenant)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			entry, err := scanEntry(rows)
			if err != nil {
				return err
			}
			entries = append(entries, entry)
		}
		return rows.Err()
	})
	if err != nil {
		return nil, err
	}
	return entries, nil
}

// SetEntryEnabled implements Store.
func (p *SyncStore) SetEntryEnabled(ctx context.Context, tenant string, key boardsync.Key, enabled bool) (bool, error) {
	if err := ExpectKey(key); err != nil {
		return false, err
	}
	var changed bool
	err := p.write(ctx, tenant, func(tx *sql.Tx) error {
		result, err := tx.ExecContext(ctx, `
			UPDATE board_sync_entries SET enabled = ?, updated_at = ?
			WHERE tenant_id = ? AND sync_key = ?`,
			boolInt(enabled), db.Micros(time.Now()), tenant, string(key))
		if err != nil {
			return err
		}
		affected, err := result.RowsAffected()
		if err != nil {
			return err
		}
		changed = affected > 0
		return nil
	})
	if err != nil {
		return false, err
	}
	return changed, nil
}

const inboxItemColumns = `seq, id, dedupe, lane, event, COALESCE(raw, x''), attempts`

func scanInboxItem(row rowScanner) (boardsync.InboxItem, string, error) {
	var (
		seq      int64
		item     boardsync.InboxItem
		lane     string
		eventRaw string
		raw      []byte
		attempts int
	)
	if err := row.Scan(&seq, &item.ID, &item.Dedupe, &lane, &eventRaw, &raw, &attempts); err != nil {
		return boardsync.InboxItem{}, "", err
	}
	var decoded boardsync.Event
	if err := json.Unmarshal([]byte(eventRaw), &decoded); err != nil {
		return boardsync.InboxItem{}, "", fmt.Errorf("syncstore: decoding inbox event %q: %w", item.ID, err)
	}
	item.Event = decoded
	item.Raw = append([]byte(nil), raw...)
	item.Thread = lane
	item.Attempts = attempts
	return item, lane, nil
}

// PushInbox implements Store.
func (p *SyncStore) PushInbox(ctx context.Context, tenant string, key boardsync.Key, records []boardsync.Record) (InboxPush, error) {
	prepared, err := PrepareRecords(key, records)
	if err != nil {
		return InboxPush{}, err
	}
	added := 0
	err = p.write(ctx, tenant, func(tx *sql.Tx) error {
		at := db.Micros(time.Now())
		for _, record := range prepared {
			event, err := json.Marshal(record.Event)
			if err != nil {
				return fmt.Errorf("%w: event %q can't be stored", boardsync.ErrBadRequest, record.Event.ID)
			}
			lane := record.Event.Thread
			if record.Event.Subthread != "" {
				lane = record.Event.Subthread
			}
			raw := record.Raw
			if len(raw) == 0 {
				raw = record.Event.Raw
			}
			result, err := tx.ExecContext(ctx, `
				INSERT INTO board_sync_inbox
					(tenant_id, sync_key, id, dedupe, lane, platform, kind, event, raw,
					 available_at, created_at, updated_at)
				VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
				ON CONFLICT (tenant_id, sync_key, dedupe) DO NOTHING`,
				tenant, string(key), record.Event.ID, record.Dedupe, lane,
				string(record.Event.Platform), record.Event.Kind, string(event), raw,
				at, at, at)
			if err != nil {
				return err
			}
			affected, err := result.RowsAffected()
			if err != nil {
				return err
			}
			added += int(affected)
		}
		return nil
	})
	if err != nil {
		return InboxPush{}, err
	}
	return InboxPush{Added: added, Skipped: len(prepared) - added}, nil
}

// LeaseInbox implements Store.
func (p *SyncStore) LeaseInbox(ctx context.Context, tenant string, key boardsync.Key, limit int, owner string) ([]boardsync.InboxItem, error) {
	if err := ExpectKey(key); err != nil {
		return nil, err
	}
	if limit <= 0 {
		limit = 10
	}
	owner = LeaseOwner(owner)
	ttl := p.cfg.LeaseTTL.Microseconds()
	out := make([]boardsync.InboxItem, 0, limit)
	err := p.write(ctx, tenant, func(tx *sql.Tx) error {
		at := db.Micros(time.Now())
		rows, err := tx.QueryContext(ctx, `
			SELECT seq FROM (
				SELECT seq, lane,
					ROW_NUMBER() OVER (PARTITION BY lane ORDER BY seq) AS position,
					state, available_at, lease_until
				FROM board_sync_inbox
				WHERE tenant_id = ? AND sync_key = ? AND state IN ('pending', 'leased')
			) ranked
			WHERE position = 1
				AND ((state = 'pending' AND available_at <= ?)
					OR (state = 'leased' AND lease_until <= ?))
			ORDER BY seq
			LIMIT ?`, tenant, string(key), at, at, limit)
		if err != nil {
			return err
		}
		seqs := make([]int64, 0, limit)
		for rows.Next() {
			var seq int64
			if err := rows.Scan(&seq); err != nil {
				rows.Close()
				return err
			}
			seqs = append(seqs, seq)
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return err
		}
		rows.Close()
		for _, seq := range seqs {
			token, err := NewLeaseToken()
			if err != nil {
				return err
			}
			item, lane, err := scanInboxItem(tx.QueryRowContext(ctx, `
				UPDATE board_sync_inbox
				SET state = 'leased', lease_owner = ?, lease_token = ?,
					lease_until = ?, updated_at = ?
				WHERE tenant_id = ? AND sync_key = ? AND seq = ?
					AND ((state = 'pending' AND available_at <= ?)
						OR (state = 'leased' AND lease_until <= ?))
				RETURNING `+inboxItemColumns,
				owner, token, at+ttl, at, tenant, string(key), seq, at, at))
			if errors.Is(err, sql.ErrNoRows) {
				continue
			}
			if err != nil {
				return err
			}
			item.Key = key
			item.Lease = token
			item.Thread = lane
			out = append(out, item)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// AckInbox implements Store. The row read validates the lease; every
// settlement UPDATE repeats its token and expiry, so a lease that changed
// after the read cannot be settled.
func (p *SyncStore) AckInbox(ctx context.Context, tenant string, key boardsync.Key, id, lease string, jobErr error) (AckResult, error) {
	if err := ExpectKey(key); err != nil {
		return AckResult{}, err
	}
	var result AckResult
	err := p.write(ctx, tenant, func(tx *sql.Tx) error {
		at := db.Micros(time.Now())
		var (
			seq       int64
			attempts  int
			state     string
			token     string
			leaseTill sql.NullInt64
		)
		err := tx.QueryRowContext(ctx, `
			SELECT seq, attempts, state, lease_token, lease_until
			FROM board_sync_inbox
			WHERE tenant_id = ? AND sync_key = ? AND id = ?`,
			tenant, string(key), id).Scan(&seq, &attempts, &state, &token, &leaseTill)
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
				UPDATE board_sync_inbox
				SET state = 'done', lease_owner = '', lease_token = '', lease_until = NULL,
					updated_at = ?, completed_at = ?
				WHERE tenant_id = ? AND sync_key = ? AND seq = ?
					AND state = 'leased' AND lease_token = ? AND lease_until > ?`,
				at, at, tenant, string(key), seq, lease, at)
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
		if boardsync.IsPermanent(jobErr) || attempts >= p.cfg.InboundRetry.MaxAttempts {
			updated, err := tx.ExecContext(ctx, `
				UPDATE board_sync_inbox
				SET state = 'dead', attempts = ?, last_error = ?,
					lease_owner = '', lease_token = '', lease_until = NULL,
					updated_at = ?, completed_at = ?
				WHERE tenant_id = ? AND sync_key = ? AND seq = ?
					AND state = 'leased' AND lease_token = ? AND lease_until > ?`,
				attempts, code, at, at, tenant, string(key), seq, lease, at)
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
			UPDATE board_sync_inbox
			SET state = 'pending', attempts = ?, last_error = ?,
				available_at = ?, lease_owner = '', lease_token = '', lease_until = NULL,
				updated_at = ?, completed_at = NULL
			WHERE tenant_id = ? AND sync_key = ? AND seq = ?
				AND state = 'leased' AND lease_token = ? AND lease_until > ?`,
			attempts, code, at+p.cfg.InboundRetry.Delay(attempts).Microseconds(),
			at, tenant, string(key), seq, lease, at)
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

// ReleaseInbox implements Store.
func (p *SyncStore) ReleaseInbox(ctx context.Context, tenant string, key boardsync.Key, id, lease string, delay time.Duration) error {
	if err := ExpectKey(key); err != nil {
		return err
	}
	if delay < 0 {
		delay = 0
	}
	return p.write(ctx, tenant, func(tx *sql.Tx) error {
		at := db.Micros(time.Now())
		result, err := tx.ExecContext(ctx, `
			UPDATE board_sync_inbox
			SET state = 'pending', available_at = ?,
				lease_owner = '', lease_token = '', lease_until = NULL, updated_at = ?
			WHERE tenant_id = ? AND sync_key = ? AND id = ?
				AND state = 'leased' AND lease_token = ? AND lease_until > ?`,
			at+delay.Microseconds(), at, tenant, string(key), id, lease, at)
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

// DeadInbox implements Store.
func (p *SyncStore) DeadInbox(ctx context.Context, tenant string, key boardsync.Key, limit int) ([]boardsync.InboxItem, error) {
	if err := ExpectKey(key); err != nil {
		return nil, err
	}
	if limit <= 0 {
		limit = 100
	}
	out := make([]boardsync.InboxItem, 0)
	err := p.read(ctx, tenant, func(tx *sql.Tx) error {
		rows, err := tx.QueryContext(ctx, `
			SELECT `+inboxItemColumns+` FROM board_sync_inbox
			WHERE tenant_id = ? AND sync_key = ? AND state = 'dead'
			ORDER BY seq LIMIT ?`, tenant, string(key), limit)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			item, lane, err := scanInboxItem(rows)
			if err != nil {
				return err
			}
			item.Key = key
			item.Thread = lane
			out = append(out, item)
		}
		return rows.Err()
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// RetryInbox implements Store.
func (p *SyncStore) RetryInbox(ctx context.Context, tenant string, key boardsync.Key, id string) error {
	if err := ExpectKey(key); err != nil {
		return err
	}
	return p.write(ctx, tenant, func(tx *sql.Tx) error {
		at := db.Micros(time.Now())
		result, err := tx.ExecContext(ctx, `
			UPDATE board_sync_inbox
			SET state = 'pending', attempts = 0, last_error = '', available_at = ?,
				lease_owner = '', lease_token = '', lease_until = NULL,
				updated_at = ?, completed_at = NULL
			WHERE tenant_id = ? AND sync_key = ? AND id = ? AND state = 'dead'`,
			at, at, tenant, string(key), id)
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

// InboxDepth implements Store.
func (p *SyncStore) InboxDepth(ctx context.Context, tenant string, key boardsync.Key) (InboxDepth, error) {
	if err := ExpectKey(key); err != nil {
		return InboxDepth{}, err
	}
	var depth InboxDepth
	err := p.read(ctx, tenant, func(tx *sql.Tx) error {
		return tx.QueryRowContext(ctx, `
			SELECT
				COALESCE(SUM(CASE WHEN state = 'pending' THEN 1 ELSE 0 END), 0),
				COALESCE(SUM(CASE WHEN state = 'leased' THEN 1 ELSE 0 END), 0),
				COALESCE(SUM(CASE WHEN state = 'done' THEN 1 ELSE 0 END), 0),
				COALESCE(SUM(CASE WHEN state = 'dead' THEN 1 ELSE 0 END), 0)
			FROM board_sync_inbox WHERE tenant_id = ? AND sync_key = ?`, tenant, string(key)).
			Scan(&depth.Pending, &depth.Leased, &depth.Done, &depth.Dead)
	})
	if err != nil {
		return InboxDepth{}, err
	}
	return depth, nil
}

// EnqueueOutbox implements Store.
func (p *SyncStore) EnqueueOutbox(ctx context.Context, tenant string, key boardsync.Key, event boardsync.BoardEvent, message boardsync.Message, targets []boardsync.ResolvedTarget) (EnqueueResult, error) {
	jobs, err := PrepareOutbox(tenant, key, event, message, targets)
	if err != nil {
		return EnqueueResult{}, err
	}
	if len(jobs) == 0 {
		return EnqueueResult{Skipped: len(targets)}, nil
	}
	added := 0
	err = p.write(ctx, tenant, func(tx *sql.Tx) error {
		at := db.Micros(time.Now())
		for _, job := range jobs {
			eventJSON, err := json.Marshal(job.Event)
			if err != nil {
				return fmt.Errorf("%w: board event %d can't be queued", boardsync.ErrBadRequest, job.Event.ID)
			}
			messageJSON, err := json.Marshal(job.Message)
			if err != nil {
				return fmt.Errorf("%w: board message %d can't be queued", boardsync.ErrBadRequest, job.Message.ID)
			}
			targetJSON, err := json.Marshal(job.Target)
			if err != nil {
				return fmt.Errorf("%w: target can't be queued", boardsync.ErrBadRequest)
			}
			result, err := tx.ExecContext(ctx, `
				INSERT INTO board_sync_outbox
					(tenant_id, delivery_id, lane, sync_key, event_id, event_type,
					 board_thread, board_message, target_key, target, event, message,
					 available_at, created_at, updated_at)
				VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
				ON CONFLICT (tenant_id, delivery_id) DO NOTHING`,
				tenant, job.ID, job.Lane, string(job.Key), int64(job.Event.ID), string(job.Event.Type),
				int64(job.Event.Thread), int64(job.Message.ID), job.TargetKey,
				string(targetJSON), string(eventJSON), string(messageJSON), at, at, at)
			if err != nil {
				return err
			}
			affected, err := result.RowsAffected()
			if err != nil {
				return err
			}
			added += int(affected)
		}
		return nil
	})
	if err != nil {
		return EnqueueResult{}, err
	}
	return EnqueueResult{Added: added, Skipped: len(targets) - added}, nil
}

const syncDeliveryColumns = `id, delivery_id, lane, sync_key, event, message, target,
	attempts, state, available_at, lease_token, last_error, created_at`

func scanSyncDelivery(row rowScanner) (Delivery, string, string, error) {
	var (
		rowID      int64
		delivery   Delivery
		eventRaw   string
		messageRaw string
		targetRaw  string
		leaseToken string
		available  int64
		created    int64
	)
	err := row.Scan(&rowID, &delivery.ID, &delivery.Lane, &delivery.Key, &eventRaw,
		&messageRaw, &targetRaw, &delivery.Attempts, &delivery.State, &available,
		&leaseToken, &delivery.LastError, &created)
	_ = rowID
	if err != nil {
		return Delivery{}, "", "", err
	}
	if err := json.Unmarshal([]byte(eventRaw), &delivery.Event); err != nil {
		return Delivery{}, "", "", fmt.Errorf("syncstore: decoding delivery %q event: %w", delivery.ID, err)
	}
	if err := json.Unmarshal([]byte(messageRaw), &delivery.Message); err != nil {
		return Delivery{}, "", "", fmt.Errorf("syncstore: decoding delivery %q message: %w", delivery.ID, err)
	}
	if err := json.Unmarshal([]byte(targetRaw), &delivery.Target); err != nil {
		return Delivery{}, "", "", fmt.Errorf("syncstore: decoding delivery %q target: %w", delivery.ID, err)
	}
	delivery.Lease = leaseToken
	delivery.AvailableAt = db.FromMicros(available)
	delivery.CreatedAt = db.FromMicros(created)
	return delivery, delivery.Lane, TargetKeyOf(delivery.Target), nil
}

// LeaseOutbox implements Store.
func (p *SyncStore) LeaseOutbox(ctx context.Context, tenant string, keys []boardsync.Key, limit int, owner string) ([]Delivery, error) {
	owned, err := OwnedKeys(keys)
	if err != nil {
		return nil, err
	}
	if len(owned) == 0 {
		return nil, nil
	}
	keyStrings := make([]string, 0, len(owned))
	for key := range owned {
		keyStrings = append(keyStrings, string(key))
	}
	if limit <= 0 {
		limit = 10
	}
	owner = LeaseOwner(owner)
	ttl := p.cfg.LeaseTTL.Microseconds()
	placeholders := strings.TrimSuffix(strings.Repeat("?,", len(keyStrings)), ",")
	out := make([]Delivery, 0, limit)
	err = p.write(ctx, tenant, func(tx *sql.Tx) error {
		at := db.Micros(time.Now())
		rankArgs := make([]any, 0, len(keyStrings)+5)
		rankArgs = append(rankArgs, tenant)
		for _, key := range keyStrings {
			rankArgs = append(rankArgs, key)
		}
		rankArgs = append(rankArgs, at, at, limit)
		// Rank every lane's head first and filter ownership after: a worker
		// must not jump over another key's earlier job on the same board thread.
		rows, err := tx.QueryContext(ctx, `
			SELECT id FROM (
				SELECT id, lane, sync_key,
					ROW_NUMBER() OVER (PARTITION BY lane ORDER BY id) AS position,
					state, available_at, lease_until
				FROM board_sync_outbox
				WHERE tenant_id = ? AND state IN ('pending', 'leased')
			) ranked
			WHERE position = 1
				AND sync_key IN (`+placeholders+`)
				AND ((state = 'pending' AND available_at <= ?)
					OR (state = 'leased' AND lease_until <= ?))
			ORDER BY id
			LIMIT ?`, rankArgs...)
		if err != nil {
			return err
		}
		ids := make([]int64, 0, limit)
		for rows.Next() {
			var id int64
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
			delivery, _, _, err := scanSyncDelivery(tx.QueryRowContext(ctx, `
				UPDATE board_sync_outbox
				SET state = 'leased', lease_owner = ?, lease_token = ?,
					lease_until = ?, updated_at = ?
				WHERE tenant_id = ? AND id = ? AND state IN ('pending', 'leased')
				RETURNING `+syncDeliveryColumns,
				owner, token, at+ttl, at, tenant, id))
			if errors.Is(err, sql.ErrNoRows) {
				continue
			}
			if err != nil {
				return err
			}
			delivery.State = StateLeased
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

// AckOutbox implements Store. Every settlement UPDATE repeats the lease
// token and expiry, so a lease that changed after the row read cannot be
// settled; a zero-row update is ErrLeaseLost.
func (p *SyncStore) AckOutbox(ctx context.Context, tenant, deliveryID, lease string, jobErr error, copy *Copy) (AckResult, error) {
	if err := ValidTenant(tenant); err != nil {
		return AckResult{}, err
	}
	if deliveryID == "" || lease == "" {
		return AckResult{}, fmt.Errorf("%w: an ack needs a delivery and a lease", boardsync.ErrBadRequest)
	}
	if copy != nil {
		if err := copy.Validate(); err != nil {
			return AckResult{}, err
		}
	}
	if copy != nil && jobErr != nil {
		return AckResult{}, fmt.Errorf("%w: a failed delivery has no copy", boardsync.ErrBadRequest)
	}
	var result AckResult
	err := p.write(ctx, tenant, func(tx *sql.Tx) error {
		at := db.Micros(time.Now())
		var (
			rowID        int64
			attempts     int
			key          string
			targetKey    string
			boardThread  int64
			boardMessage int64
			targetRaw    string
			state        string
			token        string
			leaseTill    sql.NullInt64
		)
		err := tx.QueryRowContext(ctx, `
			SELECT id, attempts, sync_key, target_key, board_thread, board_message,
				target, state, lease_token, lease_until
			FROM board_sync_outbox
			WHERE tenant_id = ? AND delivery_id = ?`, tenant, deliveryID).
			Scan(&rowID, &attempts, &key, &targetKey, &boardThread, &boardMessage,
				&targetRaw, &state, &token, &leaseTill)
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
				UPDATE board_sync_outbox
				SET state = 'done', lease_owner = '', lease_token = '', lease_until = NULL,
					updated_at = ?, completed_at = ?
				WHERE tenant_id = ? AND id = ?
					AND state = 'leased' AND lease_token = ? AND lease_until > ?`,
				at, at, tenant, rowID, lease, at)
			if err != nil {
				return err
			}
			if err := expectLeaseUpdate(updated); err != nil {
				return err
			}
			if copy != nil {
				var target boardsync.ResolvedTarget
				if err := json.Unmarshal([]byte(targetRaw), &target); err != nil {
					return fmt.Errorf("syncstore: decoding delivery target: %w", err)
				}
				if copy.Key != boardsync.Key(key) || copy.Target != target {
					return fmt.Errorf("%w: a copy's target isn't the delivery's", boardsync.ErrBadRequest)
				}
				if copy.BoardThread != uint64(boardThread) || copy.BoardMessage != uint64(boardMessage) {
					return fmt.Errorf("%w: a copy's board message isn't the delivery's", boardsync.ErrBadRequest)
				}
				copy.ID = CopyIDOf(copy.Key, copy.Target, copy.BoardMessage)
				files, err := json.Marshal(NonNilFiles(copy.Files))
				if err != nil {
					return fmt.Errorf("syncstore: encoding copy files: %w", err)
				}
				if _, err := tx.ExecContext(ctx, `
					INSERT INTO board_sync_copies
						(tenant_id, id, board_message, board_thread, sync_key, platform,
						 channel, thread, subthread, kind, external_thread, external_message,
						 files, files_set, created_at, updated_at)
					VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
					ON CONFLICT (tenant_id, id) DO UPDATE
					SET external_thread = excluded.external_thread,
						external_message = excluded.external_message,
						files = excluded.files,
						files_set = excluded.files_set,
						updated_at = excluded.updated_at`,
					tenant, copy.ID, int64(copy.BoardMessage), int64(copy.BoardThread), string(copy.Key),
					string(copy.Target.Platform), copy.Target.Channel, copy.Target.Thread,
					copy.Target.Subthread, string(copy.Target.Kind), copy.ExternalThread,
					copy.ExternalMessage, string(files), boolInt(copy.FilesSet), at, at); err != nil {
					return err
				}
			}
			if _, err := tx.ExecContext(ctx, `
				UPDATE board_sync_outbox
				SET cleared_at = ?, updated_at = ?
				WHERE tenant_id = ? AND sync_key = ? AND target_key = ?
					AND state = 'dead' AND cleared_at IS NULL`,
				at, at, tenant, key, targetKey); err != nil {
				return err
			}
			result = AckResult{State: StateDone, Attempts: attempts, Acked: true}
			return nil
		}
		attempts++
		code := ErrorCode(jobErr)
		if boardsync.IsPermanent(jobErr) || attempts >= p.cfg.OutboundRetry.MaxAttempts {
			updated, err := tx.ExecContext(ctx, `
				UPDATE board_sync_outbox
				SET state = 'dead', attempts = ?, last_error = ?,
					lease_owner = '', lease_token = '', lease_until = NULL,
					updated_at = ?, completed_at = ?, cleared_at = NULL
				WHERE tenant_id = ? AND id = ?
					AND state = 'leased' AND lease_token = ? AND lease_until > ?`,
				attempts, code, at, at, tenant, rowID, lease, at)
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
			UPDATE board_sync_outbox
			SET state = 'pending', attempts = ?, last_error = ?,
				available_at = ?, lease_owner = '', lease_token = '', lease_until = NULL,
				updated_at = ?, completed_at = NULL
			WHERE tenant_id = ? AND id = ?
				AND state = 'leased' AND lease_token = ? AND lease_until > ?`,
			attempts, code, at+p.cfg.OutboundRetry.Delay(attempts).Microseconds(),
			at, tenant, rowID, lease, at)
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

// ReleaseOutbox implements Store.
func (p *SyncStore) ReleaseOutbox(ctx context.Context, tenant, deliveryID, lease string, delay time.Duration) error {
	if deliveryID == "" || lease == "" {
		return fmt.Errorf("%w: a release needs a delivery and a lease", boardsync.ErrBadRequest)
	}
	if delay < 0 {
		delay = 0
	}
	return p.write(ctx, tenant, func(tx *sql.Tx) error {
		at := db.Micros(time.Now())
		result, err := tx.ExecContext(ctx, `
			UPDATE board_sync_outbox
			SET state = 'pending', available_at = ?,
				lease_owner = '', lease_token = '', lease_until = NULL, updated_at = ?
			WHERE tenant_id = ? AND delivery_id = ?
				AND state = 'leased' AND lease_token = ? AND lease_until > ?`,
			at+delay.Microseconds(), at, tenant, deliveryID, lease, at)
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

// DeadOutbox implements Store.
func (p *SyncStore) DeadOutbox(ctx context.Context, tenant string, key boardsync.Key, limit int) ([]Delivery, error) {
	if key != "" {
		if err := ExpectKey(key); err != nil {
			return nil, err
		}
	}
	if limit <= 0 {
		limit = 100
	}
	query := `SELECT ` + syncDeliveryColumns + ` FROM board_sync_outbox
		WHERE tenant_id = ? AND state = 'dead'`
	arguments := []any{tenant}
	if key != "" {
		query += ` AND sync_key = ?`
		arguments = append(arguments, string(key))
	}
	query += ` ORDER BY id LIMIT ?`
	arguments = append(arguments, limit)
	out := make([]Delivery, 0)
	err := p.read(ctx, tenant, func(tx *sql.Tx) error {
		rows, err := tx.QueryContext(ctx, query, arguments...)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			delivery, _, _, err := scanSyncDelivery(rows)
			if err != nil {
				return err
			}
			delivery.Lease = ""
			out = append(out, delivery)
		}
		return rows.Err()
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// RetryOutbox implements Store.
func (p *SyncStore) RetryOutbox(ctx context.Context, tenant, deliveryID string) error {
	return p.write(ctx, tenant, func(tx *sql.Tx) error {
		at := db.Micros(time.Now())
		result, err := tx.ExecContext(ctx, `
			UPDATE board_sync_outbox
			SET state = 'pending', attempts = 0, last_error = '', available_at = ?,
				lease_owner = '', lease_token = '', lease_until = NULL,
				updated_at = ?, completed_at = NULL, cleared_at = NULL
			WHERE tenant_id = ? AND delivery_id = ? AND state = 'dead'`,
			at, at, tenant, deliveryID)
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

// OutboxDepth implements Store.
func (p *SyncStore) OutboxDepth(ctx context.Context, tenant string) (OutboxDepth, error) {
	var depth OutboxDepth
	err := p.read(ctx, tenant, func(tx *sql.Tx) error {
		return tx.QueryRowContext(ctx, `
			SELECT
				COALESCE(SUM(CASE WHEN state = 'pending' THEN 1 ELSE 0 END), 0),
				COALESCE(SUM(CASE WHEN state = 'leased' THEN 1 ELSE 0 END), 0),
				COALESCE(SUM(CASE WHEN state = 'done' THEN 1 ELSE 0 END), 0),
				COALESCE(SUM(CASE WHEN state = 'dead' THEN 1 ELSE 0 END), 0)
			FROM board_sync_outbox WHERE tenant_id = ?`, tenant).
			Scan(&depth.Pending, &depth.Leased, &depth.Done, &depth.Dead)
	})
	if err != nil {
		return OutboxDepth{}, err
	}
	return depth, nil
}

// OutboxDepthByKey implements KeyOutboxDepth.
func (p *SyncStore) OutboxDepthByKey(ctx context.Context, tenant string) (map[boardsync.Key]OutboxDepth, error) {
	out := make(map[boardsync.Key]OutboxDepth)
	err := p.read(ctx, tenant, func(tx *sql.Tx) error {
		rows, err := tx.QueryContext(ctx, `
			SELECT sync_key, state, COUNT(*)
			FROM board_sync_outbox
			WHERE tenant_id = ?
			GROUP BY sync_key, state`, tenant)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var (
				key   string
				state string
				count int
			)
			if err := rows.Scan(&key, &state, &count); err != nil {
				return err
			}
			depth := out[boardsync.Key(key)]
			switch state {
			case StatePending:
				depth.Pending = count
			case StateLeased:
				depth.Leased = count
			case StateDone:
				depth.Done = count
			case StateDead:
				depth.Dead = count
			}
			out[boardsync.Key(key)] = depth
		}
		return rows.Err()
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// OutboxDepthFor implements Store.
func (p *SyncStore) OutboxDepthFor(ctx context.Context, tenant string, key boardsync.Key) (OutboxDepth, error) {
	if err := ExpectKey(key); err != nil {
		return OutboxDepth{}, err
	}
	var depth OutboxDepth
	err := p.read(ctx, tenant, func(tx *sql.Tx) error {
		return tx.QueryRowContext(ctx, `
			SELECT
				COALESCE(SUM(CASE WHEN state = 'pending' THEN 1 ELSE 0 END), 0),
				COALESCE(SUM(CASE WHEN state = 'leased' THEN 1 ELSE 0 END), 0),
				COALESCE(SUM(CASE WHEN state = 'done' THEN 1 ELSE 0 END), 0),
				COALESCE(SUM(CASE WHEN state = 'dead' THEN 1 ELSE 0 END), 0)
			FROM board_sync_outbox WHERE tenant_id = ? AND sync_key = ?`, tenant, string(key)).
			Scan(&depth.Pending, &depth.Leased, &depth.Done, &depth.Dead)
	})
	if err != nil {
		return OutboxDepth{}, err
	}
	return depth, nil
}

const copyColumns = `id, board_message, board_thread, sync_key, platform, channel,
	thread, subthread, kind, external_thread, external_message, files, files_set,
	created_at, updated_at`

func scanCopy(row rowScanner) (Copy, error) {
	var (
		copied    Copy
		boardMsg  int64
		boardThr  int64
		platform  string
		channel   string
		thread    string
		subthread string
		kind      string
		filesRaw  string
		filesSet  int
		created   int64
		modified  int64
	)
	if err := row.Scan(&copied.ID, &boardMsg, &boardThr, &copied.Key, &platform, &channel,
		&thread, &subthread, &kind, &copied.ExternalThread, &copied.ExternalMessage,
		&filesRaw, &filesSet, &created, &modified); err != nil {
		return Copy{}, err
	}
	copied.BoardMessage = uint64(boardMsg)
	copied.BoardThread = uint64(boardThr)
	copied.Target = boardsync.ResolvedTarget{
		Key: copied.Key, Platform: boardsync.Platform(platform), Channel: channel,
		Thread: thread, Subthread: subthread, Kind: boardsync.TargetKind(kind),
	}
	if filesRaw != "" {
		if err := json.Unmarshal([]byte(filesRaw), &copied.Files); err != nil {
			return Copy{}, fmt.Errorf("syncstore: decoding copy %q files: %w", copied.ID, err)
		}
	}
	copied.FilesSet = filesSet != 0
	copied.CreatedAt = db.FromMicros(created)
	copied.UpdatedAt = db.FromMicros(modified)
	return copied, nil
}

// Copy implements Store.
func (p *SyncStore) Copy(ctx context.Context, tenant string, key boardsync.Key, target boardsync.ResolvedTarget, boardMessage uint64) (Copy, bool, error) {
	if err := ExpectKey(key); err != nil {
		return Copy{}, false, err
	}
	if err := target.Validate(); err != nil {
		return Copy{}, false, err
	}
	if boardMessage == 0 {
		return Copy{}, false, fmt.Errorf("%w: a copy lookup needs a board message", boardsync.ErrBadRequest)
	}
	var (
		copied Copy
		found  bool
	)
	err := p.read(ctx, tenant, func(tx *sql.Tx) error {
		var err error
		copied, err = scanCopy(tx.QueryRowContext(ctx, `
			SELECT `+copyColumns+` FROM board_sync_copies
			WHERE tenant_id = ? AND id = ?`, tenant, CopyIDOf(key, target, boardMessage)))
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		found = err == nil
		return err
	})
	if err != nil {
		return Copy{}, false, err
	}
	return copied, found, nil
}

// CopyForMessage implements Store.
func (p *SyncStore) CopyForMessage(ctx context.Context, tenant string, key boardsync.Key, boardMessage uint64) ([]Copy, error) {
	if err := ExpectKey(key); err != nil {
		return nil, err
	}
	out := make([]Copy, 0, 2)
	err := p.read(ctx, tenant, func(tx *sql.Tx) error {
		rows, err := tx.QueryContext(ctx, `
			SELECT `+copyColumns+` FROM board_sync_copies
			WHERE tenant_id = ? AND sync_key = ? AND board_message = ?
			ORDER BY id`, tenant, string(key), int64(boardMessage))
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			copied, err := scanCopy(rows)
			if err != nil {
				return err
			}
			out = append(out, copied)
		}
		return rows.Err()
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// CopyByExternal implements Store.
func (p *SyncStore) CopyByExternal(ctx context.Context, tenant string, key boardsync.Key, target boardsync.ResolvedTarget, externalMessage string) (Copy, bool, error) {
	if err := ExpectKey(key); err != nil {
		return Copy{}, false, err
	}
	if err := target.Validate(); err != nil {
		return Copy{}, false, err
	}
	if target.Key != key {
		return Copy{}, false, fmt.Errorf("%w: target key isn't the lookup key", boardsync.ErrBadRequest)
	}
	if externalMessage == "" || len(externalMessage) > 1200 {
		return Copy{}, false, fmt.Errorf("%w: an external message ID is required", boardsync.ErrBadRequest)
	}
	var (
		copied Copy
		found  bool
	)
	err := p.read(ctx, tenant, func(tx *sql.Tx) error {
		var err error
		copied, err = scanCopy(tx.QueryRowContext(ctx, `
			SELECT `+copyColumns+` FROM board_sync_copies
			WHERE tenant_id = ? AND sync_key = ? AND platform = ?
				AND channel = ? AND thread = ? AND subthread = ? AND kind = ?
				AND external_message = ?
			ORDER BY updated_at DESC LIMIT 1`,
			tenant, string(key), string(target.Platform), target.Channel, target.Thread,
			target.Subthread, string(target.Kind), externalMessage))
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		found = err == nil
		return err
	})
	if err != nil {
		return Copy{}, false, err
	}
	return copied, found, nil
}

// CopyByExternalMessage implements Store.
func (p *SyncStore) CopyByExternalMessage(ctx context.Context, tenant string, key boardsync.Key, externalMessage string) (Copy, bool, error) {
	if err := ExpectKey(key); err != nil {
		return Copy{}, false, err
	}
	if externalMessage == "" || len(externalMessage) > 1200 {
		return Copy{}, false, fmt.Errorf("%w: an external message ID is required", boardsync.ErrBadRequest)
	}
	copies := make([]Copy, 0, 2)
	err := p.read(ctx, tenant, func(tx *sql.Tx) error {
		rows, err := tx.QueryContext(ctx, `
			SELECT `+copyColumns+` FROM board_sync_copies
			WHERE tenant_id = ? AND sync_key = ? AND external_message = ?
			ORDER BY updated_at DESC LIMIT 2`, tenant, string(key), externalMessage)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			copied, err := scanCopy(rows)
			if err != nil {
				return err
			}
			copies = append(copies, copied)
		}
		return rows.Err()
	})
	if err != nil {
		return Copy{}, false, err
	}
	switch len(copies) {
	case 0:
		return Copy{}, false, nil
	case 1:
		return copies[0], true, nil
	default:
		return Copy{}, false, fmt.Errorf("%w: external message %q has several copies", boardsync.ErrBadRequest, externalMessage)
	}
}

// SaveCopy implements Store.
func (p *SyncStore) SaveCopy(ctx context.Context, tenant string, copied Copy) (Copy, error) {
	if err := copied.Validate(); err != nil {
		return Copy{}, err
	}
	copied.ID = CopyIDOf(copied.Key, copied.Target, copied.BoardMessage)
	err := p.write(ctx, tenant, func(tx *sql.Tx) error {
		at := db.Micros(time.Now())
		files, err := json.Marshal(NonNilFiles(copied.Files))
		if err != nil {
			return fmt.Errorf("syncstore: encoding copy files: %w", err)
		}
		_, err = tx.ExecContext(ctx, `
			INSERT INTO board_sync_copies
				(tenant_id, id, board_message, board_thread, sync_key, platform,
				 channel, thread, subthread, kind, external_thread, external_message,
				 files, files_set, created_at, updated_at)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
			ON CONFLICT (tenant_id, id) DO UPDATE
			SET external_thread = excluded.external_thread,
				external_message = excluded.external_message,
				files = excluded.files,
				files_set = excluded.files_set,
				updated_at = excluded.updated_at`,
			tenant, copied.ID, int64(copied.BoardMessage), int64(copied.BoardThread),
			string(copied.Key), string(copied.Target.Platform), copied.Target.Channel,
			copied.Target.Thread, copied.Target.Subthread, string(copied.Target.Kind),
			copied.ExternalThread, copied.ExternalMessage, string(files),
			boolInt(copied.FilesSet), at, at)
		return err
	})
	if err != nil {
		return Copy{}, err
	}
	return copied, nil
}

// RemoveCopy implements Store.
func (p *SyncStore) RemoveCopy(ctx context.Context, tenant, id string) error {
	if id == "" {
		return fmt.Errorf("%w: a copy removal needs an ID", boardsync.ErrBadRequest)
	}
	return p.write(ctx, tenant, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx,
			`DELETE FROM board_sync_copies WHERE tenant_id = ? AND id = ?`, tenant, id)
		return err
	})
}

// TargetFailures implements Store.
func (p *SyncStore) TargetFailures(ctx context.Context, tenant string, key boardsync.Key, limit int) ([]Delivery, error) {
	if err := ExpectKey(key); err != nil {
		return nil, err
	}
	if limit <= 0 {
		limit = 100
	}
	out := make([]Delivery, 0)
	err := p.read(ctx, tenant, func(tx *sql.Tx) error {
		rows, err := tx.QueryContext(ctx, `
			SELECT `+syncDeliveryColumns+` FROM board_sync_outbox
			WHERE tenant_id = ? AND sync_key = ?
				AND state = 'dead' AND cleared_at IS NULL
			ORDER BY id LIMIT ?`, tenant, string(key), limit)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			delivery, _, _, err := scanSyncDelivery(rows)
			if err != nil {
				return err
			}
			delivery.Lease = ""
			out = append(out, delivery)
		}
		return rows.Err()
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// targetAggregate is one target's outbound counts, read in one pass.
type targetAggregate struct {
	pending   int
	leased    int
	dead      int
	attempts  int
	updatedAt int64
	lastError string
}

// Targets implements Store.
func (p *SyncStore) Targets(ctx context.Context, tenant string, key boardsync.Key, limit int) ([]TargetHealth, error) {
	if err := ExpectKey(key); err != nil {
		return nil, err
	}
	if limit <= 0 {
		limit = 100
	}
	threads := make([]Thread, 0)
	aggregates := make(map[string]targetAggregate)
	err := p.read(ctx, tenant, func(tx *sql.Tx) error {
		rows, err := tx.QueryContext(ctx, `
			SELECT `+threadColumns+` FROM board_sync_threads
			WHERE tenant_id = ? AND sync_key = ? ORDER BY id LIMIT ?`,
			tenant, string(key), limit)
		if err != nil {
			return err
		}
		for rows.Next() {
			thread, err := scanThread(rows)
			if err != nil {
				rows.Close()
				return err
			}
			threads = append(threads, thread)
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return err
		}
		rows.Close()

		stats, err := tx.QueryContext(ctx, `
			SELECT board_thread, target_key,
				COALESCE(SUM(CASE WHEN state = 'pending' THEN 1 ELSE 0 END), 0),
				COALESCE(SUM(CASE WHEN state = 'leased' THEN 1 ELSE 0 END), 0),
				COALESCE(SUM(CASE WHEN state = 'dead' AND cleared_at IS NULL THEN 1 ELSE 0 END), 0),
				COALESCE(MAX(attempts), 0),
				COALESCE(MAX(updated_at), 0)
			FROM board_sync_outbox
			WHERE tenant_id = ? AND sync_key = ?
			GROUP BY board_thread, target_key`, tenant, string(key))
		if err != nil {
			return err
		}
		for stats.Next() {
			var (
				aggregate   targetAggregate
				boardThread int64
				targetKey   string
			)
			if err := stats.Scan(&boardThread, &targetKey, &aggregate.pending,
				&aggregate.leased, &aggregate.dead, &aggregate.attempts,
				&aggregate.updatedAt); err != nil {
				stats.Close()
				return err
			}
			aggregates[targetAggregateKey(uint64(boardThread), targetKey)] = aggregate
		}
		if err := stats.Err(); err != nil {
			stats.Close()
			return err
		}
		stats.Close()

		errorsRows, err := tx.QueryContext(ctx, `
			SELECT board_thread, target_key, last_error FROM (
				SELECT board_thread, target_key, last_error,
					ROW_NUMBER() OVER (PARTITION BY board_thread, target_key ORDER BY id DESC) AS position
				FROM board_sync_outbox
				WHERE tenant_id = ? AND sync_key = ? AND last_error <> ''
					AND (state <> 'dead' OR cleared_at IS NULL)
			) ranked
			WHERE position = 1`, tenant, string(key))
		if err != nil {
			return err
		}
		defer errorsRows.Close()
		for errorsRows.Next() {
			var (
				boardThread int64
				targetKey   string
				lastError   string
			)
			if err := errorsRows.Scan(&boardThread, &targetKey, &lastError); err != nil {
				return err
			}
			aggregate := aggregates[targetAggregateKey(uint64(boardThread), targetKey)]
			aggregate.lastError = lastError
			aggregates[targetAggregateKey(uint64(boardThread), targetKey)] = aggregate
		}
		return errorsRows.Err()
	})
	if err != nil {
		return nil, err
	}
	out := make([]TargetHealth, 0, len(threads))
	for _, thread := range threads {
		target := boardsync.ResolvedTarget{
			Key: thread.Key, Platform: thread.Platform, Channel: thread.Channel,
			Thread: thread.Thread, Subthread: thread.Subthread, Kind: thread.Kind,
		}
		health := TargetHealth{
			Target: target.External(), BoardThread: thread.BoardThread,
			Key: thread.Key, Platform: thread.Platform, Channel: thread.Channel,
			Thread: thread.Thread, Subthread: thread.Subthread, Kind: thread.Kind,
		}
		if aggregate, found := aggregates[targetAggregateKey(thread.BoardThread, TargetKeyOf(target))]; found {
			health.Pending = aggregate.pending
			health.Leased = aggregate.leased
			health.Dead = aggregate.dead
			health.Attempts = aggregate.attempts
			health.LastError = aggregate.lastError
			if aggregate.updatedAt != 0 {
				health.LastDeliveryAt = db.FromMicros(aggregate.updatedAt)
			}
		}
		health.Undelivered = health.Pending + health.Leased
		switch {
		case health.Dead > 0:
			health.Status = TargetStatusFailed
		case health.Undelivered > 0:
			health.Status = TargetStatusPending
		default:
			health.Status = TargetStatusSynced
		}
		out = append(out, health)
	}
	return out, nil
}

// targetAggregateKey separates one target's rows on one board thread.
func targetAggregateKey(boardThread uint64, targetKey string) string {
	return strconv.FormatUint(boardThread, 10) + "\x00" + targetKey
}

// OldestPending implements Store.
func (p *SyncStore) OldestPending(ctx context.Context, tenant string, key boardsync.Key) (Lag, error) {
	if err := ExpectKey(key); err != nil {
		return Lag{}, err
	}
	var lag Lag
	err := p.read(ctx, tenant, func(tx *sql.Tx) error {
		var (
			inboxCount  int
			inboxOldest sql.NullInt64
		)
		if err := tx.QueryRowContext(ctx, `
			SELECT COUNT(*), MIN(created_at) FROM board_sync_inbox
			WHERE tenant_id = ? AND sync_key = ? AND state IN ('pending', 'leased')`,
			tenant, string(key)).Scan(&inboxCount, &inboxOldest); err != nil {
			return err
		}
		if inboxCount > 0 && inboxOldest.Valid {
			lag.Inbox = &QueueLag{Outstanding: inboxCount, OldestAt: db.FromMicros(inboxOldest.Int64)}
		}
		var (
			outboxCount  int
			outboxOldest sql.NullInt64
		)
		if err := tx.QueryRowContext(ctx, `
			SELECT COUNT(*), MIN(created_at) FROM board_sync_outbox
			WHERE tenant_id = ? AND sync_key = ? AND state IN ('pending', 'leased')`,
			tenant, string(key)).Scan(&outboxCount, &outboxOldest); err != nil {
			return err
		}
		if outboxCount > 0 && outboxOldest.Valid {
			lag.Outbox = &QueueLag{Outstanding: outboxCount, OldestAt: db.FromMicros(outboxOldest.Int64)}
		}
		return nil
	})
	if err != nil {
		return Lag{}, err
	}
	return lag, nil
}

// Failures24h implements Store.
func (p *SyncStore) Failures24h(ctx context.Context, tenant string, key boardsync.Key, since time.Time) (int, error) {
	if err := ExpectKey(key); err != nil {
		return 0, err
	}
	var failures int
	err := p.read(ctx, tenant, func(tx *sql.Tx) error {
		return tx.QueryRowContext(ctx, `
			SELECT COUNT(*) FROM board_sync_outbox
			WHERE tenant_id = ? AND sync_key = ? AND state = 'dead'
				AND cleared_at IS NULL
				AND COALESCE(completed_at, updated_at) >= ?`,
			tenant, string(key), db.Micros(since)).Scan(&failures)
	})
	if err != nil {
		return 0, err
	}
	return failures, nil
}

const threadColumns = `tenant_id, id, board_thread, sync_key, platform, channel,
	thread, subthread, kind, since_seq, created_at, updated_at`

func scanThread(row rowScanner) (Thread, error) {
	var (
		thread    Thread
		boardThr  int64
		sinceSeq  int64
		created   int64
		modified  int64
		platform  string
		channel   string
		threadID  string
		subthread string
		kind      string
	)
	err := row.Scan(&thread.Tenant, &thread.ID, &boardThr, &thread.Key,
		&platform, &channel, &threadID, &subthread, &kind, &sinceSeq, &created, &modified)
	thread.BoardThread = uint64(boardThr)
	thread.Platform = boardsync.Platform(platform)
	thread.Channel = channel
	thread.Thread = threadID
	thread.Subthread = subthread
	thread.Kind = boardsync.TargetKind(kind)
	thread.Since = uint64(sinceSeq)
	thread.CreatedAt = db.FromMicros(created)
	thread.UpdatedAt = db.FromMicros(modified)
	return thread, err
}

// UpsertThread implements Store. A thread target already attached to another
// board thread is refused; the partial unique index decides a race, and the
// pre-check only supplies a friendly error.
func (p *SyncStore) UpsertThread(ctx context.Context, thread Thread) (Thread, error) {
	if err := thread.Validate(); err != nil {
		return Thread{}, err
	}
	target := boardsync.ResolvedTarget{
		Key: thread.Key, Platform: thread.Platform, Channel: thread.Channel,
		Thread: thread.Thread, Subthread: thread.Subthread, Kind: thread.Kind,
	}
	thread.ID = ThreadIDOf(thread.BoardThread, thread.Key, target)
	var stored Thread
	err := p.write(ctx, thread.Tenant, func(tx *sql.Tx) error {
		if thread.Kind == boardsync.TargetThread {
			var existingBoard int64
			err := tx.QueryRowContext(ctx, `
				SELECT board_thread FROM board_sync_threads
				WHERE tenant_id = ? AND sync_key = ? AND platform = ?
					AND channel = ? AND thread = ? AND subthread = ? AND kind = 'thread'`,
				thread.Tenant, string(thread.Key), string(thread.Platform), thread.Channel,
				thread.Thread, thread.Subthread).Scan(&existingBoard)
			switch {
			case err == nil && uint64(existingBoard) != thread.BoardThread:
				return fmt.Errorf("%w: %s board thread %d", ErrThreadAttached, thread.Key, existingBoard)
			case err != nil && !errors.Is(err, sql.ErrNoRows):
				return err
			}
		}
		at := db.Micros(time.Now())
		var err error
		stored, err = scanThread(tx.QueryRowContext(ctx, `
			INSERT INTO board_sync_threads
				(tenant_id, id, board_thread, sync_key, platform, channel, thread, subthread,
				 kind, since_seq, created_at, updated_at)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
			ON CONFLICT (tenant_id, id) DO UPDATE
			SET platform = excluded.platform, channel = excluded.channel,
				thread = excluded.thread, subthread = excluded.subthread,
				kind = excluded.kind,
				since_seq = CASE WHEN board_sync_threads.since_seq = 0
					THEN excluded.since_seq ELSE board_sync_threads.since_seq END,
				updated_at = excluded.updated_at
			RETURNING `+threadColumns,
			thread.Tenant, thread.ID, int64(thread.BoardThread), string(thread.Key),
			string(thread.Platform), thread.Channel, thread.Thread, thread.Subthread,
			string(thread.Kind), int64(thread.Since), at, at))
		// Only the partial index that enforces one board thread per external
		// thread is ErrThreadAttached. SQLite reports its column signature, so
		// a primary-key or another unique constraint must not be mislabeled.
		if db.IsUniqueConstraint(err, "board_sync_threads_unique_thread",
			"board_sync_threads.tenant_id", "board_sync_threads.sync_key",
			"board_sync_threads.platform", "board_sync_threads.channel",
			"board_sync_threads.thread", "board_sync_threads.subthread") {
			return fmt.Errorf("%w: %s", ErrThreadAttached, thread.Key)
		}
		return err
	})
	if err != nil {
		return Thread{}, err
	}
	return stored, nil
}

// processTargetLocks serializes target mapping work inside this process,
// keyed by the database's absolute path and then by target. It is package-level
// so two SyncStore values opened on the same file share the lock; one store's
// object identity is not the process boundary. SQLite declares no
// cross-process lease, so this in-process registry is the whole guarantee.
var processTargetLocks = struct {
	mu    sync.Mutex
	locks map[string]map[string]chan struct{}
}{locks: make(map[string]map[string]chan struct{})}

// acquireTargetLock returns the process-wide lock for one target on one
// database file. The lock is a one-slot channel; release is idempotent.
func acquireTargetLock(ctx context.Context, databasePath, id string) (func(), error) {
	processTargetLocks.mu.Lock()
	byTarget := processTargetLocks.locks[databasePath]
	if byTarget == nil {
		byTarget = make(map[string]chan struct{})
		processTargetLocks.locks[databasePath] = byTarget
	}
	lock := byTarget[id]
	if lock == nil {
		lock = make(chan struct{}, 1)
		lock <- struct{}{}
		byTarget[id] = lock
	}
	processTargetLocks.mu.Unlock()
	select {
	case <-lock:
		var once sync.Once
		return func() {
			once.Do(func() { lock <- struct{}{} })
		}, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// LockTarget implements Store. It serializes target mapping work inside this
// process; the adapter declares no cross-process lease guarantee.
func (p *SyncStore) LockTarget(ctx context.Context, tenant string, key boardsync.Key, target boardsync.ResolvedTarget) (func(), error) {
	if err := ValidTenant(tenant); err != nil {
		return nil, err
	}
	if err := ExpectKey(key); err != nil {
		return nil, err
	}
	if target.Key != key {
		return nil, fmt.Errorf("%w: target key isn't the lock key", boardsync.ErrBadRequest)
	}
	if err := target.Validate(); err != nil {
		return nil, err
	}
	return acquireTargetLock(ctx, p.db.Path(), TargetLockID(tenant, key, target))
}

// Threads implements Store.
func (p *SyncStore) Threads(ctx context.Context, tenant string, boardThread uint64) ([]Thread, error) {
	out := make([]Thread, 0)
	err := p.read(ctx, tenant, func(tx *sql.Tx) error {
		rows, err := tx.QueryContext(ctx, `
			SELECT `+threadColumns+` FROM board_sync_threads
			WHERE tenant_id = ? AND board_thread = ? ORDER BY id`, tenant, int64(boardThread))
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			thread, err := scanThread(rows)
			if err != nil {
				return err
			}
			out = append(out, thread)
		}
		return rows.Err()
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// ThreadByTarget implements Store.
func (p *SyncStore) ThreadByTarget(ctx context.Context, tenant string, key boardsync.Key, target boardsync.ResolvedTarget) (Thread, bool, error) {
	if err := ExpectKey(key); err != nil {
		return Thread{}, false, err
	}
	if target.Key != key {
		return Thread{}, false, fmt.Errorf("%w: target key isn't the lookup key", boardsync.ErrBadRequest)
	}
	if err := target.Validate(); err != nil {
		return Thread{}, false, err
	}
	var (
		thread Thread
		found  bool
	)
	err := p.read(ctx, tenant, func(tx *sql.Tx) error {
		var err error
		thread, err = scanThread(tx.QueryRowContext(ctx, `
			SELECT `+threadColumns+` FROM board_sync_threads
			WHERE tenant_id = ? AND sync_key = ? AND platform = ?
				AND channel = ? AND thread = ? AND subthread = ? AND kind = ?`,
			tenant, string(key), string(target.Platform), target.Channel,
			target.Thread, target.Subthread, string(target.Kind)))
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		found = err == nil
		return err
	})
	if err != nil {
		return Thread{}, false, err
	}
	return thread, found, nil
}

// ThreadSynced implements Store.
func (p *SyncStore) ThreadSynced(ctx context.Context, tenant string, key boardsync.Key, external string) (bool, error) {
	if err := ExpectKey(key); err != nil {
		return false, err
	}
	if err := ExpectLabel(external, "external thread", 1200); err != nil {
		return false, err
	}
	var synced bool
	err := p.read(ctx, tenant, func(tx *sql.Tx) error {
		return tx.QueryRowContext(ctx, `
			SELECT EXISTS (
				SELECT 1 FROM board_sync_threads
				WHERE tenant_id = ? AND sync_key = ?
					AND (? || ':' || CASE WHEN thread = '' THEN channel ELSE thread END) = ?
			)`, tenant, string(key), string(key), external).Scan(&synced)
	})
	if err != nil {
		return false, err
	}
	return synced, nil
}

// RemoveThread implements Store.
func (p *SyncStore) RemoveThread(ctx context.Context, tenant, id string) error {
	if id == "" {
		return fmt.Errorf("%w: a thread removal needs an ID", boardsync.ErrBadRequest)
	}
	return p.write(ctx, tenant, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx,
			`DELETE FROM board_sync_threads WHERE tenant_id = ? AND id = ?`, tenant, id)
		return err
	})
}

// Cursor implements Store.
func (p *SyncStore) Cursor(ctx context.Context, tenant string, key boardsync.Key, source string) (string, bool, error) {
	if err := ExpectKey(key); err != nil {
		return "", false, err
	}
	if err := ExpectLabel(source, "source", 200); err != nil {
		return "", false, err
	}
	var (
		cursor string
		found  bool
	)
	err := p.read(ctx, tenant, func(tx *sql.Tx) error {
		err := tx.QueryRowContext(ctx, `
			SELECT cursor FROM board_sync_source_cursors
			WHERE tenant_id = ? AND sync_key = ? AND source = ?`,
			tenant, string(key), source).Scan(&cursor)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		found = err == nil
		return err
	})
	if err != nil {
		return "", false, err
	}
	return cursor, found, nil
}

// SetCursor implements Store.
func (p *SyncStore) SetCursor(ctx context.Context, tenant string, key boardsync.Key, source, cursor string) error {
	if err := ExpectKey(key); err != nil {
		return err
	}
	if err := ExpectLabel(source, "source", 200); err != nil {
		return err
	}
	if err := ValidCursor(cursor); err != nil {
		return err
	}
	return p.write(ctx, tenant, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, `
			INSERT INTO board_sync_source_cursors (tenant_id, sync_key, source, cursor, updated_at)
			VALUES (?, ?, ?, ?, ?)
			ON CONFLICT (tenant_id, sync_key, source) DO UPDATE
			SET cursor = excluded.cursor, updated_at = excluded.updated_at`,
			tenant, string(key), source, cursor, db.Micros(time.Now()))
		return err
	})
}

// ClaimNonce implements Store.
func (p *SyncStore) ClaimNonce(ctx context.Context, tenant string, key boardsync.Key, nonce string, ttl time.Duration) (bool, error) {
	if err := ExpectKey(key); err != nil {
		return false, err
	}
	if err := ExpectLabel(nonce, "nonce", 500); err != nil {
		return false, err
	}
	if ttl <= 0 {
		ttl = 5 * time.Minute
	}
	claimed := false
	err := p.write(ctx, tenant, func(tx *sql.Tx) error {
		at := db.Micros(time.Now())
		var returned string
		err := tx.QueryRowContext(ctx, `
			INSERT INTO board_sync_bridge_nonces (tenant_id, sync_key, nonce, seen_at, expires_at)
			VALUES (?, ?, ?, ?, ?)
			ON CONFLICT (tenant_id, sync_key, nonce) DO UPDATE
			SET seen_at = excluded.seen_at, expires_at = excluded.expires_at
			WHERE board_sync_bridge_nonces.expires_at <= ?
			RETURNING nonce`,
			tenant, string(key), nonce, at, at+ttl.Microseconds(), at).Scan(&returned)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		claimed = err == nil
		return err
	})
	if err != nil {
		return false, err
	}
	return claimed, nil
}

// PruneNonces implements Store.
func (p *SyncStore) PruneNonces(ctx context.Context, tenant string, before time.Time) (int64, error) {
	if before.IsZero() {
		before = time.Now()
	}
	var removed int64
	err := p.write(ctx, tenant, func(tx *sql.Tx) error {
		result, err := tx.ExecContext(ctx, `
			DELETE FROM board_sync_bridge_nonces
			WHERE tenant_id = ? AND expires_at <= ?`, tenant, db.Micros(before))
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

// boolInt encodes a Go bool for the schema's 0/1 columns.
func boolInt(value bool) int {
	if value {
		return 1
	}
	return 0
}

// expectLeaseUpdate is the settlement guard: an UPDATE scoped by the lease
// token and expiry must change exactly one row. A zero-row update means the
// lease was taken or expired between the row read and the write.
func expectLeaseUpdate(result sql.Result) error {
	affected, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if affected == 0 {
		return ErrLeaseLost
	}
	return nil
}

var (
	_ Store          = (*SyncStore)(nil)
	_ KeyOutboxDepth = (*SyncStore)(nil)
)
