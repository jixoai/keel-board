// Package schema owns the SQLite adapter's schema and its migration ledger.
// No other package embeds or applies these files.
//
// Migrations run one transaction per open, in name order, under BEGIN
// IMMEDIATE. SQLite has one writer, so two processes opening the same file
// serialize: the second sees the ledger row the first committed and applies
// nothing. A migration is all-or-nothing; a failure rolls its file back and the
// ledger row is not written.
package schema

import (
	"context"
	"database/sql"
	"embed"
	"errors"
	"fmt"
	"io/fs"
	"sort"
	"strings"
	"time"

	db "github.com/jixoai/keel-board/sqliteadapter/db"
)

//go:embed migrations/*.sql
var migrations embed.FS

// auditMigration is the migration that creates board_audit. It is the only
// migration an audit-only database needs.
const auditMigration = "0004_audit.sql"

// ledgerTable records applied migrations. A missing row means the file must
// run; the version is the file name, so a renamed file is a new migration.
const ledgerTable = "board_schema_migrations"

// ApplicationID is the value written to SQLite's PRAGMA application_id. It
// identifies this adapter's files; a different value is refused on open.
const ApplicationID int64 = 0x6b65656c // "keel"

// UserVersion is the schema generation written to PRAGMA user_version and the
// highest generation this binary accepts. Bump it when a migration changes the
// schema; a newer file is refused rather than opened by an older binary.
const UserVersion int64 = 4

// ApplyAll applies every embedded migration in name order. It is the schema
// entry point every adapter except an audit-only store uses.
func ApplyAll(ctx context.Context, db *sql.DB) error {
	names, err := migrationNames()
	if err != nil {
		return err
	}
	return apply(ctx, db, names)
}

// ApplyAudit applies only the audit table's migration. An audit-only file
// therefore contains board_audit and its ledger, not the board's or sync's
// tables.
func ApplyAudit(ctx context.Context, db *sql.DB) error {
	return apply(ctx, db, []string{auditMigration})
}

// Versions returns the embedded migration file names in apply order. Tests and
// operators use it to state which schema a file is expected to have.
func Versions() ([]string, error) { return migrationNames() }

// migrationNames returns the embedded files in lexical (and therefore
// numeric) order.
func migrationNames() ([]string, error) {
	entries, err := fs.ReadDir(migrations, "migrations")
	if err != nil {
		return nil, fmt.Errorf("schema: reading migrations: %w", err)
	}
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".sql") {
			continue
		}
		names = append(names, entry.Name())
	}
	sort.Strings(names)
	if len(names) == 0 {
		return nil, errors.New("schema: no migrations are embedded")
	}
	return names, nil
}

// apply runs each migration not yet in the ledger, in one write transaction.
func apply(ctx context.Context, db *sql.DB, names []string) error {
	if db == nil {
		return errors.New("schema: a database handle is required")
	}
	tx, err := db.BeginTx(ctx, nil) // BEGIN IMMEDIATE through the adapter's DSN
	if err != nil {
		return fmt.Errorf("schema: beginning migrations: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	if _, err := tx.ExecContext(ctx, `
		CREATE TABLE IF NOT EXISTS `+ledgerTable+` (
			version    TEXT    PRIMARY KEY,
			applied_at INTEGER NOT NULL
		) STRICT`); err != nil {
		return fmt.Errorf("schema: creating the migration ledger: %w", err)
	}
	applied, err := appliedVersions(ctx, tx)
	if err != nil {
		return err
	}
	for _, name := range names {
		if _, done := applied[name]; done {
			continue
		}
		raw, err := migrations.ReadFile("migrations/" + name)
		if err != nil {
			return fmt.Errorf("schema: reading migration %s: %w", name, err)
		}
		if _, err := tx.ExecContext(ctx, string(raw)); err != nil {
			return fmt.Errorf("schema: applying migration %s: %w", name, err)
		}
		if _, err := tx.ExecContext(ctx,
			`INSERT INTO `+ledgerTable+` (version, applied_at) VALUES (?, ?)`,
			name, db2micros(time.Now())); err != nil {
			return fmt.Errorf("schema: recording migration %s: %w", name, err)
		}
	}
	// Record the schema generation. A file whose generation is higher than
	// UserVersion is refused at open, so an older binary cannot guess at a
	// newer schema.
	if _, err := tx.ExecContext(ctx, fmt.Sprintf("PRAGMA user_version = %d", UserVersion)); err != nil {
		return fmt.Errorf("schema: recording user_version: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("schema: committing migrations: %w", err)
	}
	return nil
}

func appliedVersions(ctx context.Context, tx *sql.Tx) (map[string]struct{}, error) {
	rows, err := tx.QueryContext(ctx, `SELECT version FROM `+ledgerTable)
	if err != nil {
		return nil, fmt.Errorf("schema: reading the migration ledger: %w", err)
	}
	defer rows.Close()
	applied := make(map[string]struct{})
	for rows.Next() {
		var version string
		if err := rows.Scan(&version); err != nil {
			return nil, err
		}
		applied[version] = struct{}{}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return applied, nil
}

// db2micros is the schema ledger's timestamp, the adapter's one time form.
func db2micros(t time.Time) int64 { return db.Micros(t) }
