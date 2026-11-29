package sqliteadapter

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"time"

	. "github.com/jixoai/keel-board/audit"
	db "github.com/jixoai/keel-board/sqliteadapter/db"
	"github.com/jixoai/keel-board/sqliteadapter/schema"
	"github.com/jixoai/keel-board/storage"
)

// AuditOptions configure a SQLite-backed audit store.
type AuditOptions struct {
	// Path is the database file. It is required and its directory must exist.
	Path string
	// BusyTimeout bounds a wait for another connection's write lock. Zero uses
	// db.DefaultBusyTimeout.
	BusyTimeout time.Duration
}

// AuditStore is a SQLite-backed Store. Every statement is tenant-scoped by its
// explicit tenant_id predicate: SQLite has no RLS.
type AuditStore struct {
	db *db.DB
}

// OpenAudit opens path and applies only the audit table's migration
// (0004_audit.sql). An audit-only file therefore contains board_audit and its
// ledger, not the board's or sync's tables.
func OpenAudit(ctx context.Context, opts AuditOptions) (*AuditStore, error) {
	handle, err := db.Open(ctx, db.Options{
		Path: opts.Path, BusyTimeout: opts.BusyTimeout,
		ApplicationID: schema.ApplicationID, MaxUserVersion: schema.UserVersion,
	})
	if err != nil {
		return nil, err
	}
	if err := schema.ApplyAudit(ctx, handle.SQL()); err != nil {
		_ = handle.Close()
		return nil, fmt.Errorf("audit: applying migrations: %w", err)
	}
	return &AuditStore{db: handle}, nil
}

// Close closes the database handle.
func (p *AuditStore) Close() { _ = p.db.Close() }

// Capabilities implements storage.Reporter.
func (p *AuditStore) Capabilities() storage.Capabilities { return auditCapabilities() }

// Append implements Store.
func (p *AuditStore) Append(ctx context.Context, event Event) (Event, error) {
	prepared, err := Prepare(event)
	if err != nil {
		return Event{}, err
	}
	detail, err := json.Marshal(prepared.Detail)
	if err != nil {
		return Event{}, fmt.Errorf("audit: encoding detail: %w", err)
	}
	if len(prepared.Detail) == 0 {
		detail = []byte("{}")
	}
	err = p.db.Write(ctx, func(tx *sql.Tx) error {
		var id int64
		if err := tx.QueryRowContext(ctx, `
			INSERT INTO board_audit
				(tenant_id, "at", kind, "key", platform, target, delivery_id, status, attempts, detail)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
			RETURNING id`,
			prepared.Tenant, db.Micros(prepared.At), prepared.Kind, prepared.Key,
			prepared.Platform, prepared.Target, prepared.DeliveryID, prepared.Status,
			prepared.Attempts, string(detail)).Scan(&id); err != nil {
			return err
		}
		prepared.ID = uint64(id)
		return nil
	})
	if err != nil {
		return Event{}, err
	}
	return prepared, nil
}

// Recent implements Store: the tenant's newest rows, newest first.
func (p *AuditStore) Recent(ctx context.Context, tenant string, limit int) ([]Event, error) {
	if err := ValidTenant(tenant); err != nil {
		return nil, err
	}
	if limit <= 0 {
		limit = 100
	}
	if limit > 500 {
		limit = 500
	}
	events := make([]Event, 0, limit)
	err := p.db.Read(ctx, func(tx *sql.Tx) error {
		rows, err := tx.QueryContext(ctx, `
			SELECT id, tenant_id, "at", kind, "key", platform, target, delivery_id, status, attempts, detail
			FROM board_audit
			WHERE tenant_id = ?
			ORDER BY "at" DESC, id DESC
			LIMIT ?`, tenant, limit)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var (
				event     Event
				id        int64
				at        int64
				detailRaw string
			)
			if err := rows.Scan(&id, &event.Tenant, &at, &event.Kind, &event.Key,
				&event.Platform, &event.Target, &event.DeliveryID, &event.Status,
				&event.Attempts, &detailRaw); err != nil {
				return err
			}
			event.ID = uint64(id)
			event.At = db.FromMicros(at)
			if detailRaw != "" && detailRaw != "{}" && detailRaw != "null" {
				if err := json.Unmarshal([]byte(detailRaw), &event.Detail); err != nil {
					return fmt.Errorf("audit: decoding detail for row %d: %w", event.ID, err)
				}
			}
			event.At = event.At.Truncate(time.Microsecond)
			events = append(events, event)
		}
		return rows.Err()
	})
	if err != nil {
		return nil, err
	}
	return events, nil
}

var _ Store = (*AuditStore)(nil)
