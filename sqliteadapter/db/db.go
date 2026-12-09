// Package sqlitedb owns the SQLite file's connection policy: WAL, a busy
// timeout, foreign keys, full synchronous durability, immediate write
// transactions, file permissions and the database identity. It is the one
// place the driver's DSN is built, so every adapter in sqliteadapter opens a
// file with the same guarantees.
//
// A SQLite backend is one file with one writer at a time. Write transactions
// start with BEGIN IMMEDIATE (the driver's _txlock=immediate), which takes the
// file's write lock up front: two connections serialize their writes instead of
// discovering the conflict at commit. Readers use a read-only transaction (a
// plain BEGIN, a snapshot in WAL mode), so they never wait for a writer.
package sqlitedb

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"time"

	"github.com/liustack/sqlite"

	"github.com/jixoai/keel-board/storage"
)

// DefaultBusyTimeout is how long a connection waits for another writer before
// returning SQLITE_BUSY. It bounds lock contention between connections, not one
// connection's own work.
const DefaultBusyTimeout = 5 * time.Second

// maxOpenConns bounds the pool. Writes serialize on the file lock, so a larger
// pool only adds contention; readers still run in parallel under WAL.
const maxOpenConns = 8

// privateMode is the only mode the adapter leaves on its files: the database
// and the WAL/SHM sidecars are readable only by the process's user.
const privateMode os.FileMode = 0o600

// Options configure one SQLite database file.
type Options struct {
	// Path is a filesystem path. A relative path is resolved against the
	// process working directory. Query strings, fragments and URL-style
	// "://" separators are refused; the adapter owns the connection policy.
	Path string
	// BusyTimeout bounds a wait for another connection's write lock. Zero
	// uses DefaultBusyTimeout.
	BusyTimeout time.Duration
	// ApplicationID, when nonzero, is written into PRAGMA application_id on a
	// new/empty database and checked on every open. A different value means
	// the file belongs to another application and is refused. A legacy file
	// created by this adapter with application_id 0 is adopted when its
	// migration ledger is present.
	ApplicationID int64
	// MaxUserVersion, when nonzero, refuses a database whose PRAGMA
	// user_version is higher: a newer schema must not be opened by an older
	// binary.
	MaxUserVersion int64
}

// DB is one opened SQLite file with the adapter's connection policy applied.
// It is safe for concurrent use.
type DB struct {
	sql  *sql.DB
	path string
}

// ErrNotWAL is returned when the file cannot use WAL mode. The adapter never
// silently runs in a weaker journal mode.
var ErrNotWAL = errors.New("sqlitedb: the database is not in WAL mode")

// ErrForeignDatabase is returned when a file carries another application's
// application_id, or has user tables but no identity and no adapter ledger.
var ErrForeignDatabase = errors.New("sqlitedb: the database belongs to another application")

// ErrNewerDatabase is returned when a file's user_version is higher than this
// binary understands.
var ErrNewerDatabase = errors.New("sqlitedb: the database schema is newer than this binary")

// Open opens path, applies the connection policy, initializes/checks the
// database identity, and returns a handle. The directory must exist; Open never
// creates it.
func Open(ctx context.Context, opts Options) (*DB, error) {
	path := strings.TrimSpace(opts.Path)
	if path == "" {
		return nil, errors.New("sqlitedb: a database path is required")
	}
	if strings.Contains(path, "?") || strings.Contains(path, "#") || strings.Contains(path, "://") {
		return nil, errors.New("sqlitedb: the path must be a filesystem path; query strings, fragments and :// URLs are not accepted")
	}
	absolute, err := filepath.Abs(path)
	if err != nil {
		return nil, fmt.Errorf("sqlitedb: resolving %s: %w", path, err)
	}
	if err := prepareFile(absolute); err != nil {
		return nil, err
	}
	busy := opts.BusyTimeout
	if busy <= 0 {
		busy = DefaultBusyTimeout
	}
	dsn, err := dataSource(absolute, busy)
	if err != nil {
		return nil, err
	}
	connector, err := sqlite.NewConnector(dsn)
	if err != nil {
		return nil, fmt.Errorf("sqlitedb: opening %s: %w", absolute, err)
	}
	sqlDB := sql.OpenDB(connector)
	sqlDB.SetMaxOpenConns(maxOpenConns)
	sqlDB.SetMaxIdleConns(maxOpenConns)
	sqlDB.SetConnMaxLifetime(0)
	handle := &DB{sql: sqlDB, path: absolute}
	if err := sqlDB.PingContext(ctx); err != nil {
		_ = sqlDB.Close()
		return nil, fmt.Errorf("sqlitedb: connecting to %s: %w", absolute, err)
	}
	if err := handle.verify(ctx, busy); err != nil {
		_ = sqlDB.Close()
		return nil, err
	}
	if err := handle.checkIdentity(ctx, opts.ApplicationID, opts.MaxUserVersion); err != nil {
		_ = sqlDB.Close()
		return nil, err
	}
	handle.secureFiles()
	return handle, nil
}

// prepareFile creates the database file with private permissions before SQLite
// opens it, then enforces the mode on every open. os.OpenFile's mode is
// filtered by the umask, so the Chmod is the authoritative step; it also fixes
// a file created by an older build with 0644.
func prepareFile(path string) error {
	file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, privateMode)
	if err != nil {
		return fmt.Errorf("sqlitedb: creating %s: %w", path, err)
	}
	if err := file.Close(); err != nil {
		return fmt.Errorf("sqlitedb: closing %s: %w", path, err)
	}
	info, err := os.Stat(path)
	if err != nil {
		return fmt.Errorf("sqlitedb: reading %s: %w", path, err)
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("sqlitedb: %s is not a regular file", path)
	}
	if runtime.GOOS != "windows" {
		if err := os.Chmod(path, privateMode); err != nil {
			return fmt.Errorf("sqlitedb: setting %s to 0600: %w", path, err)
		}
	}
	return nil
}

// secureFiles reapplies the private mode to the database and, when SQLite has
// created them, its WAL and shared-memory sidecars. SQLite normally creates the
// sidecars with the database's mode; the explicit Chmod protects a file left
// behind by an older build or another tool.
func (d *DB) secureFiles() {
	if runtime.GOOS == "windows" {
		return
	}
	for _, path := range []string{d.path, d.path + "-wal", d.path + "-shm"} {
		if err := os.Chmod(path, privateMode); err != nil && !errors.Is(err, os.ErrNotExist) {
			// The mode was already enforced on the database before SQLite
			// opened it. A later sidecar error is not a reason to fail a
			// committed write; the next open reapplies it.
			continue
		}
	}
}

// dataSource builds the driver DSN. The liustack driver reads PRAGMAs only as
// _pragma=name(value) parameters, and only from a file: URI; every connection
// therefore applies the same policy. _wal_limit=0 leaves WAL growth to SQLite's
// automatic checkpoint rather than the driver's separate size-triggered
// restart.
func dataSource(path string, busy time.Duration) (string, error) {
	values := url.Values{}
	values.Add("_pragma", "busy_timeout("+strconv.FormatInt(busy.Milliseconds(), 10)+")")
	values.Add("_pragma", "journal_mode(WAL)")
	values.Add("_pragma", "synchronous(FULL)")
	values.Add("_pragma", "foreign_keys(1)")
	values.Set("_txlock", "immediate")
	values.Set("_wal_limit", "0")
	// SQLite reads URI parameters only from a file: URI. The leading slash
	// also makes a Windows drive path (C:/...) a valid absolute URI path.
	slash := filepath.ToSlash(path)
	if !strings.HasPrefix(slash, "/") {
		slash = "/" + slash
	}
	uri := url.URL{Scheme: "file", Path: slash, RawQuery: values.Encode()}
	return uri.String(), nil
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
	// The DSN's _txlock is not a PRAGMA, so it cannot be read back here. Every
	// write path in this package goes through Write, and the driver applies
	// beginMode=immediate to non-read-only transactions.
	return nil
}

// checkIdentity refuses a foreign or newer database and stamps a new/empty one.
// Its order matters: a newer user_version is refused before an unset
// application_id is adopted, so a future file is never "initialized" by an
// older binary.
func (d *DB) checkIdentity(ctx context.Context, applicationID, maxUserVersion int64) error {
	if applicationID == 0 && maxUserVersion == 0 {
		return nil
	}
	if maxUserVersion > 0 {
		var version int64
		if err := d.sql.QueryRowContext(ctx, "PRAGMA user_version").Scan(&version); err != nil {
			return fmt.Errorf("sqlitedb: reading user_version: %w", err)
		}
		if version > maxUserVersion {
			return fmt.Errorf("%w: user_version %d, this binary understands at most %d", ErrNewerDatabase, version, maxUserVersion)
		}
	}
	if applicationID == 0 {
		return nil
	}
	var current int64
	if err := d.sql.QueryRowContext(ctx, "PRAGMA application_id").Scan(&current); err != nil {
		return fmt.Errorf("sqlitedb: reading application_id: %w", err)
	}
	if current != 0 && current != applicationID {
		return fmt.Errorf("%w: application_id %#x, want %#x", ErrForeignDatabase, current, applicationID)
	}
	if current == 0 {
		var userTables int
		if err := d.sql.QueryRowContext(ctx, `
			SELECT COUNT(*) FROM sqlite_master
			WHERE type = 'table' AND name NOT LIKE 'sqlite_%'`).Scan(&userTables); err != nil {
			return fmt.Errorf("sqlitedb: reading the schema: %w", err)
		}
		if userTables > 0 {
			var ledger int
			if err := d.sql.QueryRowContext(ctx, `
				SELECT COUNT(*) FROM sqlite_master
				WHERE type = 'table' AND name = 'board_schema_migrations'`).Scan(&ledger); err != nil {
				return fmt.Errorf("sqlitedb: reading the migration ledger: %w", err)
			}
			if ledger == 0 {
				return fmt.Errorf("%w: it has tables but no application_id or keel migration ledger", ErrForeignDatabase)
			}
		}
		if _, err := d.sql.ExecContext(ctx, fmt.Sprintf("PRAGMA application_id = %d", applicationID)); err != nil {
			return fmt.Errorf("sqlitedb: setting application_id: %w", err)
		}
	}
	return nil
}

// SQL returns the underlying handle.
func (d *DB) SQL() *sql.DB { return d.sql }

// Path returns the absolute file the handle opened.
func (d *DB) Path() string { return d.path }

// Close closes the handle.
func (d *DB) Close() error { return d.sql.Close() }

// Write runs fn in one write transaction. The driver opens it with BEGIN
// IMMEDIATE, so the file's write lock is held from the first statement and two
// writers cannot interleave a read-modify-write. A lock that outlives the busy
// timeout is returned wrapped in storage.ErrBusy.
func (d *DB) Write(ctx context.Context, fn func(*sql.Tx) error) error {
	tx, err := d.sql.BeginTx(ctx, nil)
	if err != nil {
		return wrapBusy(err)
	}
	defer func() { _ = tx.Rollback() }()
	if err := fn(tx); err != nil {
		return wrapBusy(err)
	}
	if err := tx.Commit(); err != nil {
		return wrapBusy(err)
	}
	d.secureFiles()
	return nil
}

// Read runs fn in one read-only transaction. The driver opens it with a plain
// BEGIN: under WAL each reader sees one snapshot and never waits for a writer.
func (d *DB) Read(ctx context.Context, fn func(*sql.Tx) error) error {
	tx, err := d.sql.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return wrapBusy(err)
	}
	defer func() { _ = tx.Rollback() }()
	if err := fn(tx); err != nil {
		return wrapBusy(err)
	}
	if err := tx.Commit(); err != nil {
		return wrapBusy(err)
	}
	return nil
}

// wrapBusy gives a lock timeout the domain's retryable identity while keeping
// the driver error available to errors.As.
func wrapBusy(err error) error {
	if err == nil || !IsBusy(err) {
		return err
	}
	return fmt.Errorf("%w: %w", storage.ErrBusy, err)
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
	code := sqliteErr.ExtendedCode()
	return code == sqlite.CONSTRAINT_PRIMARYKEY ||
		code == sqlite.CONSTRAINT_UNIQUE
}

// IsUniqueConstraint reports whether err is a uniqueness failure attributed to
// the named index or, when SQLite reports the indexed columns instead of the
// index name, to the exact column signature. SQLite names the columns for a
// partial unique index ("UNIQUE constraint failed: table.a, table.b"), and the
// extended error code does not carry a constraint name. Requiring every
// column makes a primary-key or another index's conflict distinct.
func IsUniqueConstraint(err error, index string, columns ...string) bool {
	if !IsUnique(err) {
		return false
	}
	message := err.Error()
	if index != "" && strings.Contains(message, index) {
		return true
	}
	if len(columns) == 0 {
		return false
	}
	for _, column := range columns {
		if !strings.Contains(message, column) {
			return false
		}
	}
	return true
}

// IsBusy reports lock contention (SQLITE_BUSY or SQLITE_LOCKED) that outlived
// the busy timeout. It is a retryable condition, never a corruption.
func IsBusy(err error) bool {
	var sqliteErr *sqlite.Error
	if !errors.As(err, &sqliteErr) {
		return false
	}
	code := sqliteErr.Code()
	return code == sqlite.BUSY || code == sqlite.LOCKED
}
