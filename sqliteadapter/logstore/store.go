// Package sqlitelogstore is the SQLite implementation of store.EventStore.
// A board's whole log is one write transaction away: Append checks the keyed
// request, compares the tenant's head, writes the batch and its request row,
// and commits. SQLite's BEGIN IMMEDIATE holds the file's write lock for the
// whole transaction, so the compare-and-set cannot interleave with another
// process.
package sqlitelogstore

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	db "github.com/jixoai/keel-board/sqliteadapter/db"
	"github.com/jixoai/keel-board/sqliteadapter/schema"
	"github.com/jixoai/keel-board/storage"
	. "github.com/jixoai/keel-board/store"
)

// waitPoll is how often Wait checks the head for a write another process made.
// SQLite has no LISTEN/NOTIFY, so Wait polls; it holds no lock while waiting.
const waitPoll = 50 * time.Millisecond

// LogOptions configure a SQLite-backed log.
type LogOptions struct {
	// Path is the database file. It is required and its directory must exist.
	Path string
	// BusyTimeout bounds a wait for another connection's write lock. Zero uses
	// db.DefaultBusyTimeout.
	BusyTimeout time.Duration
}

// LogStore is a SQLite-backed EventStore.
type LogStore struct {
	db *db.DB
}

// OpenLogDSN opens path and applies the schema.
func OpenLogDSN(ctx context.Context, path string) (*LogStore, error) {
	return OpenLog(ctx, LogOptions{Path: path})
}

// OpenLog opens path with opts and applies the schema. Migrations are
// idempotent, so opening a migrated file again changes nothing.
func OpenLog(ctx context.Context, opts LogOptions) (*LogStore, error) {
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
	return &LogStore{db: handle}, nil
}

// Close closes the database handle.
func (p *LogStore) Close() { _ = p.db.Close() }

// Capabilities implements storage.Reporter.
func (p *LogStore) Capabilities() storage.Capabilities { return logCapabilities() }

// recordColumns is the projection every read shares. request_last and
// request_result come from the batch's request row, so board_events stays one
// row per event and a rebuilt log answers a keyed retry without the post events.
const recordColumns = `e.seq, e.kind, COALESCE(e.channel, ''), e.payload, e.created_at,
	COALESCE(e.request_key, ''), COALESCE(e.digest, ''), COALESCE(r.result, '')`

const recordFrom = ` FROM board_events e
	LEFT JOIN board_requests r
	  ON r.tenant_id = e.tenant_id AND r.request_key = e.request_key`

// Load implements EventStore.
func (p *LogStore) Load(ctx context.Context, tenant string) ([]Record, error) {
	return p.readRecords(ctx, tenant, 0, 0)
}

// History implements HistoryStore.
func (p *LogStore) History(ctx context.Context, tenant string, after uint64, limit int) ([]Record, error) {
	if limit <= 0 {
		limit = HistoryDefaultLimit
	}
	return p.readRecords(ctx, tenant, after, limit)
}

// readRecords reads a tenant's records after seq at one snapshot, so a batch
// and its request row are always seen together.
func (p *LogStore) readRecords(ctx context.Context, tenant string, after uint64, limit int) ([]Record, error) {
	records := make([]Record, 0)
	err := p.db.Read(ctx, func(tx *sql.Tx) error {
		query := `SELECT ` + recordColumns + recordFrom +
			` WHERE e.tenant_id = ? AND e.seq > ? ORDER BY e.seq`
		arguments := []any{tenant, int64(after)}
		if limit > 0 {
			query += ` LIMIT ?`
			arguments = append(arguments, limit)
		}
		rows, err := tx.QueryContext(ctx, query, arguments...)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var (
				record      Record
				seq         int64
				payload     string
				at          int64
				requestRaw  string
				requestLast int64
			)
			if err := rows.Scan(&seq, &record.Type, &record.Channel, &payload, &at,
				&record.RequestKey, &record.Digest, &requestRaw); err != nil {
				return err
			}
			record.Seq = uint64(seq)
			record.Payload = []byte(payload)
			record.At = db.FromMicros(at)
			if record.RequestKey != "" && requestRaw != "" {
				record.RequestResult = []byte(requestRaw)
				var stored BatchResult
				if err := json.Unmarshal(record.RequestResult, &stored); err == nil {
					requestLast = int64(stored.LastSeq)
				}
			}
			record.RequestLast = uint64(requestLast)
			records = append(records, record)
		}
		return rows.Err()
	})
	if err != nil {
		return nil, err
	}
	return records, nil
}

// Append implements EventStore.
func (p *LogStore) Append(ctx context.Context, tenant string, records []Record, expectedHead uint64) (AppendResult, error) {
	if len(records) == 0 {
		return AppendResult{}, nil
	}
	normalized, err := NormalizeRecords(records)
	if err != nil {
		return AppendResult{}, err
	}
	records = normalized
	key, digest := RequestOf(records)
	result := BatchResultOf(records)

	appendResult := AppendResult{}
	err = p.db.Write(ctx, func(tx *sql.Tx) error {
		// A retry is answered before the batch or the head is checked: it may
		// name a fresh seq and a stale head, and must still get the first
		// result.
		if key != "" {
			stored, found, err := requestInTx(ctx, tx, tenant, key)
			if err != nil {
				return err
			}
			if found {
				if stored.digest != digest {
					return ErrDuplicateRequest
				}
				appendResult = AppendResult{Replayed: true, BatchResult: stored.result}
				return nil
			}
		}
		if err := CheckBatch(records, expectedHead); err != nil {
			return err
		}
		var current uint64
		readErr := tx.QueryRowContext(ctx,
			`SELECT seq FROM board_heads WHERE tenant_id = ?`, tenant).Scan(&current)
		switch {
		case readErr == nil:
			if err := ensureLogEnd(ctx, tx, tenant, current); err != nil {
				return err
			}
			if current != expectedHead {
				return replayOrHeadMoved(ctx, tx, tenant, key, digest, &appendResult)
			}
			// Compare-and-set the head. BEGIN IMMEDIATE already serialized
			// writers; the predicate is the durable proof that it did.
			updated, err := tx.ExecContext(ctx, `
				UPDATE board_heads
				SET seq = ?, version = version + 1
				WHERE tenant_id = ? AND seq = ?`, int64(result.LastSeq), tenant, int64(current))
			if err != nil {
				return err
			}
			affected, err := updated.RowsAffected()
			if err != nil {
				return err
			}
			if affected != 1 {
				return ErrHeadMoved
			}
		case errors.Is(readErr, sql.ErrNoRows):
			if err := ensureEmptyLog(ctx, tx, tenant); err != nil {
				return err
			}
			if expectedHead != 0 {
				return ErrHeadMoved
			}
			created, err := tx.ExecContext(ctx, `
				INSERT INTO board_heads (tenant_id, seq, version)
				VALUES (?, ?, 1)
				ON CONFLICT (tenant_id) DO NOTHING`, tenant, int64(result.LastSeq))
			if err != nil {
				return err
			}
			affected, err := created.RowsAffected()
			if err != nil {
				return err
			}
			if affected != 1 {
				return replayOrHeadMoved(ctx, tx, tenant, key, digest, &appendResult)
			}
		default:
			return readErr
		}

		if key != "" {
			raw, err := json.Marshal(result)
			if err != nil {
				return fmt.Errorf("store: encoding request %q: %w", key, err)
			}
			inserted, err := tx.ExecContext(ctx, `
				INSERT INTO board_requests (tenant_id, request_key, digest, result)
				VALUES (?, ?, ?, ?)
				ON CONFLICT (tenant_id, request_key) DO NOTHING`,
				tenant, key, digest, string(raw))
			if err != nil {
				return err
			}
			affected, err := inserted.RowsAffected()
			if err != nil {
				return err
			}
			if affected != 1 {
				stored, found, err := requestInTx(ctx, tx, tenant, key)
				if err != nil {
					return err
				}
				if !found {
					return fmt.Errorf("store: request %q is gone", key)
				}
				if stored.digest != digest {
					return ErrDuplicateRequest
				}
				appendResult = AppendResult{Replayed: true, BatchResult: stored.result}
				return nil
			}
		}

		for _, record := range records {
			var requestKey, recordDigest any
			if record.RequestKey != "" {
				requestKey = record.RequestKey
			}
			if record.Digest != "" {
				recordDigest = record.Digest
			}
			if _, err := tx.ExecContext(ctx, `
				INSERT INTO board_events
					(tenant_id, seq, channel, kind, payload, request_key, digest, created_at)
				VALUES (?, ?, NULLIF(?, ''), ?, ?, ?, ?, ?)`,
				tenant, int64(record.Seq), record.Channel, record.Type,
				string(record.Payload), requestKey, recordDigest,
				db.Micros(record.At)); err != nil {
				return err
			}
		}
		appendResult = AppendResult{BatchResult: result}
		return nil
	})
	if err != nil {
		return AppendResult{}, err
	}
	return appendResult, nil
}

// replayOrHeadMoved answers a keyed retry that lost a race, or reports the
// moved head. A moved head is not a lost race when this very key landed first.
func replayOrHeadMoved(ctx context.Context, tx *sql.Tx, tenant, key, digest string, out *AppendResult) error {
	if key != "" {
		stored, found, err := requestInTx(ctx, tx, tenant, key)
		if err != nil {
			return err
		}
		if found {
			if stored.digest != digest {
				return ErrDuplicateRequest
			}
			*out = AppendResult{Replayed: true, BatchResult: stored.result}
			return nil
		}
	}
	return ErrHeadMoved
}

// ensureLogEnd refuses an append when the tenant's head row and its newest
// event disagree. The caller holds the file's write lock, so no other writer
// can move either half.
func ensureLogEnd(ctx context.Context, tx *sql.Tx, tenant string, head uint64) error {
	var maxSeq int64
	if err := tx.QueryRowContext(ctx, `
		SELECT COALESCE(MAX(seq), 0) FROM board_events WHERE tenant_id = ?`, tenant).Scan(&maxSeq); err != nil {
		return err
	}
	if uint64(maxSeq) != head {
		return fmt.Errorf("%w: head #%d, newest event #%d", ErrLogInconsistent, head, maxSeq)
	}
	return nil
}

// ensureEmptyLog refuses to create a tenant's head when events already exist.
func ensureEmptyLog(ctx context.Context, tx *sql.Tx, tenant string) error {
	var maxSeq int64
	if err := tx.QueryRowContext(ctx, `
		SELECT COALESCE(MAX(seq), 0) FROM board_events WHERE tenant_id = ?`, tenant).Scan(&maxSeq); err != nil {
		return err
	}
	if maxSeq == 0 {
		return nil
	}
	var seq int64
	err := tx.QueryRowContext(ctx,
		`SELECT seq FROM board_heads WHERE tenant_id = ?`, tenant).Scan(&seq)
	switch {
	case err == nil:
		return ErrHeadMoved
	case errors.Is(err, sql.ErrNoRows):
		return fmt.Errorf("%w: no head row, newest event #%d", ErrLogInconsistent, maxSeq)
	default:
		return err
	}
}

// Integrity implements IntegrityStore in one statement, so the head row and
// the log end are read at one snapshot.
func (p *LogStore) Integrity(ctx context.Context, tenant string) (Integrity, error) {
	var integrity Integrity
	var head, maxSeq int64
	err := p.db.Read(ctx, func(tx *sql.Tx) error {
		return tx.QueryRowContext(ctx, `
			SELECT
				COALESCE((SELECT seq FROM board_heads WHERE tenant_id = ?), 0),
				COALESCE((SELECT MAX(seq) FROM board_events WHERE tenant_id = ?), 0)`,
			tenant, tenant).Scan(&head, &maxSeq)
	})
	if err != nil {
		return Integrity{}, err
	}
	integrity.Head = uint64(head)
	integrity.MaxSeq = uint64(maxSeq)
	return integrity, nil
}

// Tenants implements TenantStore over both the head rows and the log, so a
// tenant whose head row is missing is still offered to a rebuild. SQLite has no
// RLS bypass; this read is the deliberate cross-tenant operator read, and the
// only one the adapter performs.
func (p *LogStore) Tenants(ctx context.Context) ([]string, error) {
	tenants := make([]string, 0)
	err := p.db.Read(ctx, func(tx *sql.Tx) error {
		rows, err := tx.QueryContext(ctx, `
			SELECT tenant_id FROM board_heads
			UNION
			SELECT tenant_id FROM board_events
			ORDER BY tenant_id`)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var tenant string
			if err := rows.Scan(&tenant); err != nil {
				return err
			}
			tenants = append(tenants, tenant)
		}
		return rows.Err()
	})
	if err != nil {
		return nil, err
	}
	return tenants, nil
}

// Request implements RequestStore.
func (p *LogStore) Request(ctx context.Context, tenant, key string) (Request, bool, error) {
	var stored storedRequest
	var found bool
	err := p.db.Read(ctx, func(tx *sql.Tx) error {
		var err error
		stored, found, err = requestInTx(ctx, tx, tenant, key)
		return err
	})
	if err != nil {
		return Request{}, false, err
	}
	if !found {
		return Request{}, false, nil
	}
	return Request{Digest: stored.digest, Result: stored.result}, true, nil
}

// queryer is what both a transaction and the handle can do: the one read every
// request lookup needs.
type queryer interface {
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

type storedRequest struct {
	digest string
	result BatchResult
}

// requestInTx reads a keyed batch's answer.
func requestInTx(ctx context.Context, q queryer, tenant, key string) (storedRequest, bool, error) {
	var stored storedRequest
	var raw string
	err := q.QueryRowContext(ctx, `
		SELECT digest, result FROM board_requests
		WHERE tenant_id = ? AND request_key = ?`, tenant, key).Scan(&stored.digest, &raw)
	if errors.Is(err, sql.ErrNoRows) {
		return storedRequest{}, false, nil
	}
	if err != nil {
		return storedRequest{}, false, err
	}
	if err := json.Unmarshal([]byte(raw), &stored.result); err != nil {
		return storedRequest{}, false, fmt.Errorf("store: decoding request %q: %w", key, err)
	}
	return stored, true, nil
}

// Head implements HeadStore with one indexed lookup on the tenant's head row.
func (p *LogStore) Head(ctx context.Context, tenant string) (uint64, error) {
	var head int64
	err := p.db.Read(ctx, func(tx *sql.Tx) error {
		err := tx.QueryRowContext(ctx,
			`SELECT seq FROM board_heads WHERE tenant_id = ?`, tenant).Scan(&head)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		return err
	})
	if err != nil {
		return 0, err
	}
	return uint64(head), nil
}

// Wait implements Waiter by polling the tenant's head. It holds no lock, so a
// writer never waits on a waiter.
func (p *LogStore) Wait(ctx context.Context, tenant string, after uint64) error {
	ticker := time.NewTicker(waitPoll)
	defer ticker.Stop()
	for {
		head, err := p.Head(ctx, tenant)
		if err != nil {
			return err
		}
		if head > after {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

var (
	_ EventStore     = (*LogStore)(nil)
	_ HistoryStore   = (*LogStore)(nil)
	_ HeadStore      = (*LogStore)(nil)
	_ Waiter         = (*LogStore)(nil)
	_ RequestStore   = (*LogStore)(nil)
	_ IntegrityStore = (*LogStore)(nil)
	_ TenantStore    = (*LogStore)(nil)
)
