// Package sqlitedb owns the SQLite file's connection policy: WAL, a busy
// timeout, foreign keys, full synchronous durability, and immediate write
// transactions. It is the one place the driver's DSN is built, so every
// adapter in sqliteadapter opens a file with the same guarantees.
//
// A SQLite backend is one file with one writer at a time. Write transactions
// start with BEGIN IMMEDIATE (the driver's _txlock=immediate), which takes the
// file's write lock up front: two processes sharing the file serialize their
// writes instead of discovering the conflict at commit. Readers use a
// read-only transaction (a plain BEGIN, a snapshot in WAL mode), so they never
// wait for a writer and a writer never waits for them.
package sqlitedb

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"strconv"
	"strings"
	"time"

	"modernc.org/sqlite"
	sqlite3 "modernc.org/sqlite/lib"
)

// DefaultBusyTimeout is how long a connection waits for another process's
// write lock before returning SQLITE_BUSY. It bounds two processes sharing one
// file, not one process's own work.
const DefaultBusyTimeout = 5 * time.Second

// Options configure one SQLite database file.
type Options struct {
	// Path is a filesystem path or a file: URI without a query string. The
	// adapter owns the DSN parameters; a caller cannot replace the journal
	// mode or the transaction lock mode.
	Path string
	// BusyTimeout bounds a wait for another connection's write lock. Zero
	// uses DefaultBusyTimeout.
	BusyTimeout time.Duration
}

// DB is one opened SQLite file with the adapter's connection policy applied.
// It is safe for concurrent use; database/sql pools connections and every
// connection is opened with the same DSN.
type DB struct {
	sql  *sql.DB
	path string
}

// ErrNotWAL is returned when the file cannot use WAL mode. The adapter never
// silently runs in a weaker journal mode.
var ErrNotWAL = errors.New("sqlitedb: the database is not in WAL mode")

// Open opens path, verifies the connection policy took effect, and returns a
// handle. The directory must exist; Open never creates it.
func Open(ctx context.Context, opts Options) (*DB, error) {
	path := strings.TrimSpace(opts.Path)
	if path == "" {
		return nil, errors.New("sqlitedb: a database path is required")
	}
	if strings.Contains(path, "?") {
		return nil, errors.New("sqlitedb: the path must not carry query parameters; the adapter owns the connection policy")
	}
	busy := opts.BusyTimeout
	if busy <= 0 {
		busy = DefaultBusyTimeout
	}
	dsn, err := dataSource(path, busy)
	if err != nil {
		return nil, err
	}
	sqlDB, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("sqlitedb: opening %s: %w", path, err)
	}
	// database/sql's default is unlimited connections. A pool that grows with
	// the goroutine count turns one process's writes into avoidable lock
	// contention; readers still proceed in parallel under WAL.
	sqlDB.SetMaxOpenConns(0)
	sqlDB.SetMaxIdleConns(8)
	sqlDB.SetConnMaxLifetime(0)
	handle := &DB{sql: sqlDB, path: path}
	if err := sqlDB.PingContext(ctx); err != nil {
		_ = sqlDB.Close()
		return nil, fmt.Errorf("sqlitedb: connecting to %s: %w", path, err)
	}
	if err := handle.verify(ctx, busy); err != nil {
		_ = sqlDB.Close()
		return nil, err
	}
	return handle, nil
}

// dataSource builds the driver DSN. Shorthand keys are the driver's documented
// form; the order is independent because the driver applies them itself.
func dataSource(path string, busy time.Duration) (string, error) {
	values := url.Values{}
	values.Set("_busy_timeout", strconv.FormatInt(busy.Milliseconds(), 10))
	values.Set("_journal_mode", "WAL")
	values.Set("_synchronous", "FULL")
	values.Set("_foreign_keys", "1")
	values.Set("_txlock", "immediate")
	return path + "?" + values.Encode(), nil
}

// verify reads the applied PRAGMAs back. A driver or filesystem that quietly
// ignored one would leave a weaker backend than the adapter declares, so it is
// an open error, not a warning.
func (d *DB) verify(ctx context.Context, busy time.Duration) error {
	var mode string
	if err := d.sql.QueryRowContext(ctx, "PRAGMA journal_mode").Scan(&mode); err != nil {
		return fmt.Errorf("sqlitedb: reading journal_mode: %w", err)
	}
	if !strings.EqualFold(mode, "wal") {
		return fmt.Errorf("%w: journal_mode is %q", ErrNotWAL, mode)
	}
	var foreignKeys int
	if err := d.sql.QueryRowContext(ctx, "PRAGMA foreign_keys").Scan(&foreignKeys); err != nil {
		return fmt.Errorf("sqlitedb: reading foreign_keys: %w", err)
	}
	if foreignKeys != 1 {
		return fmt.Errorf("sqlitedb: foreign_keys is %d, want 1", foreignKeys)
	}
	var timeout int
	if err := d.sql.QueryRowContext(ctx, "PRAGMA busy_timeout").Scan(&timeout); err != nil {
		return fmt.Errorf("sqlitedb: reading busy_timeout: %w", err)
	}
	if int64(timeout) < busy.Milliseconds() {
		return fmt.Errorf("sqlitedb: busy_timeout is %dms, want at least %dms", timeout, busy.Milliseconds())
	}
	var synchronous int
	if err := d.sql.QueryRowContext(ctx, "PRAGMA synchronous").Scan(&synchronous); err != nil {
		return fmt.Errorf("sqlitedb: reading synchronous: %w", err)
	}
	if synchronous != 2 { // FULL
		return fmt.Errorf("sqlitedb: synchronous is %d, want 2 (FULL); durable rows are not negotiable", synchronous)
	}
	return nil
}

// SQL returns the underlying handle.
func (d *DB) SQL() *sql.DB { return d.sql }

// Path returns the file the handle opened.
func (d *DB) Path() string { return d.path }

// Close closes the handle.
func (d *DB) Close() error { return d.sql.Close() }

// Write runs fn in one write transaction. The driver opens it with BEGIN
// IMMEDIATE, so the file's write lock is held from the first statement and two
// procedures (in this process or another) cannot interleave a read-modify-write.
func (d *DB) Write(ctx context.Context, fn func(*sql.Tx) error) error {
	tx, err := d.sql.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if err := fn(tx); err != nil {
		return err
	}
	return tx.Commit()
}

// Read runs fn in one read-only transaction. The driver opens it with a plain
// BEGIN: under WAL each reader sees one snapshot and never waits for a writer.
func (d *DB) Read(ctx context.Context, fn func(*sql.Tx) error) error {
	tx, err := d.sql.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if err := fn(tx); err != nil {
		return err
	}
	return tx.Commit()
}

// Micros is the adapter's one timestamp representation: microseconds since the
// Unix epoch in UTC. SQLite has no timestamp type, and integers sort and
// compare exactly.
func Micros(t time.Time) int64 { return t.UTC().UnixMicro() }

// FromMicros converts a stored timestamp back to UTC.
func FromMicros(v int64) time.Time { return time.UnixMicro(v).UTC() }

// IsUnique reports a uniqueness constraint failure (a primary key or a unique
// index). SQLite reports both as SQLITE_CONSTRAINT with extended codes 1555
// and 2067.
func IsUnique(err error) bool {
	var sqliteErr *sqlite.Error
	if !errors.As(err, &sqliteErr) {
		return false
	}
	code := sqliteErr.Code()
	return code == sqlite3.SQLITE_CONSTRAINT_PRIMARYKEY ||
		code == sqlite3.SQLITE_CONSTRAINT_UNIQUE
}

// IsBusy reports lock contention (SQLITE_BUSY or SQLITE_LOCKED) that outlived
// the busy timeout. It is a retryable condition, never a corruption.
func IsBusy(err error) bool {
	var sqliteErr *sqlite.Error
	if !errors.As(err, &sqliteErr) {
		return false
	}
	code := sqliteErr.Code()
	primary := code & 0xff
	return primary == sqlite3.SQLITE_BUSY || primary == sqlite3.SQLITE_LOCKED
}
