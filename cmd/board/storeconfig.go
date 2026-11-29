package main

import (
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jixoai/keel-board/pgadapter"
	"github.com/jixoai/keel-board/pgadapter/logstore"
	"github.com/jixoai/keel-board/sqliteadapter"
	db "github.com/jixoai/keel-board/sqliteadapter/db"
	sqlitelogstore "github.com/jixoai/keel-board/sqliteadapter/logstore"
	"github.com/jixoai/keel-board/storage"
)

// storeDialect names the backend a process runs. It is explicit: a DSN scheme
// selects it, or --store names it, and an unrecognized value is an error rather
// than a fallback.
type storeDialect string

const (
	storeAuto     storeDialect = "auto"
	storeMemory   storeDialect = "memory"
	storePostgres storeDialect = "postgres"
	storeSQLite   storeDialect = "sqlite"
)

// storeConfig is one resolved backend: its dialect and, for a durable backend,
// the DSN or SQLite file path.
type storeConfig struct {
	Dialect storeDialect
	DSN     string
	// BusyTimeout applies only to SQLite.
	BusyTimeout time.Duration
}

// String labels the backend in logs and startup output. It never includes a
// credential: a PostgreSQL DSN is not printed.
func (c storeConfig) String() string {
	if c.Dialect == storeSQLite {
		return "sqlite:" + c.DSN
	}
	return string(c.Dialect)
}

// resolveStoreConfig turns --store and --dsn into one backend. Rules:
//
//   - --store auto (or empty) with no DSN is memory, the explicit development
//     default. With a DSN, its scheme selects postgres or sqlite; anything else
//     is an error, never a quiet memory fallback.
//   - --store postgres requires a postgres:// or postgresql:// DSN.
//   - --store sqlite requires a DSN; a sqlite:/file:/plain path is accepted and
//     stored as a filesystem path.
//   - --store memory refuses a DSN, so a durable request is never served from
//     memory.
func resolveStoreConfig(kind, dsn string, busy time.Duration) (storeConfig, error) {
	if busy <= 0 {
		busy = db.DefaultBusyTimeout
	}
	kind = strings.ToLower(strings.TrimSpace(kind))
	dsn = strings.TrimSpace(dsn)
	switch storeDialect(kind) {
	case "", storeAuto:
		if dsn == "" {
			return storeConfig{Dialect: storeMemory, BusyTimeout: busy}, nil
		}
		dialect, err := dialectFromDSN(dsn)
		if err != nil {
			return storeConfig{}, err
		}
		if dialect == storeSQLite {
			path, err := sqlitePath(dsn)
			if err != nil {
				return storeConfig{}, err
			}
			return storeConfig{Dialect: storeSQLite, DSN: path, BusyTimeout: busy}, nil
		}
		return storeConfig{Dialect: storePostgres, DSN: dsn, BusyTimeout: busy}, nil
	case storeMemory:
		if dsn != "" {
			return storeConfig{}, errors.New("--store memory refuses --dsn; a durable DSN needs --store postgres or --store sqlite")
		}
		return storeConfig{Dialect: storeMemory, BusyTimeout: busy}, nil
	case storePostgres:
		if dsn == "" {
			return storeConfig{}, errors.New("--store postgres needs --dsn postgres://...")
		}
		dialect, err := dialectFromDSN(dsn)
		if err != nil || dialect != storePostgres {
			return storeConfig{}, errors.New("--store postgres needs a postgres:// or postgresql:// DSN")
		}
		return storeConfig{Dialect: storePostgres, DSN: dsn, BusyTimeout: busy}, nil
	case storeSQLite:
		if dsn == "" {
			return storeConfig{}, errors.New("--store sqlite needs --dsn sqlite:/path/to/board.db")
		}
		path, err := sqlitePath(dsn)
		if err != nil {
			return storeConfig{}, err
		}
		return storeConfig{Dialect: storeSQLite, DSN: path, BusyTimeout: busy}, nil
	default:
		return storeConfig{}, fmt.Errorf("unknown --store %q (want auto, postgres, sqlite or memory)", kind)
	}
}

// dialectFromDSN reads the scheme of a DSN. It never echoes the DSN: a
// PostgreSQL URL can carry a password.
func dialectFromDSN(dsn string) (storeDialect, error) {
	lower := strings.ToLower(dsn)
	switch {
	case strings.HasPrefix(lower, "postgres://"), strings.HasPrefix(lower, "postgresql://"):
		return storePostgres, nil
	case strings.HasPrefix(lower, "sqlite:"), strings.HasPrefix(lower, "file:"):
		return storeSQLite, nil
	default:
		return "", errors.New("unrecognized DSN scheme; use postgres:// or sqlite:/path/to/board.db (or set --store)")
	}
}

// sqlitePath normalizes a SQLite DSN to a filesystem path. Accepted forms:
// sqlite:/abs/path.db, SQLITE:/abs/path.db, sqlite:relative.db, file:/path.db
// (case-insensitive scheme), and a plain path (with an explicit --store
// sqlite). URL-style "://" separators, fragments, and query parameters are
// refused: the adapter owns WAL, busy_timeout, foreign_keys, the write-lock
// mode and the file's permissions, and a caller cannot weaken them.
func sqlitePath(dsn string) (string, error) {
	value := strings.TrimSpace(dsn)
	if strings.Contains(value, "://") {
		return "", errors.New("a SQLite DSN uses sqlite:/path or file:/path, not a :// URL")
	}
	if strings.Contains(value, "#") {
		return "", errors.New("a SQLite DSN must not carry a fragment")
	}
	if strings.Contains(value, "?") {
		return "", errors.New("a SQLite DSN must not carry query parameters; the adapter owns its connection policy")
	}
	lower := strings.ToLower(value)
	switch {
	case strings.HasPrefix(lower, "sqlite:"):
		value = value[len("sqlite:"):]
	case strings.HasPrefix(lower, "file:"):
		value = value[len("file:"):]
	}
	if strings.TrimSpace(value) == "" {
		return "", errors.New("a SQLite DSN needs a file path")
	}
	return value, nil
}

// auxiliaryStore resolves a side store (sync, automation, audit) that may
// inherit the board's backend. An explicit DSN must name its own scheme; an
// empty one inherits cfg, which may itself be memory (development only).
func auxiliaryStore(explicit string, busy time.Duration, cfg storeConfig) (storeConfig, error) {
	explicit = strings.TrimSpace(explicit)
	if explicit == "" {
		return cfg, nil
	}
	return resolveStoreConfig("", explicit, busy)
}

// declaredCapabilities returns an adapter's promise without opening it. It is
// what lets the cluster profile refuse SQLite before a database file is
// created or migrated. Memory has no durable adapter and is gated separately by
// --dev.
func declaredCapabilities(dialect storeDialect, backend storeBackend) (storage.Capabilities, bool) {
	switch dialect {
	case storePostgres:
		if backend == backendLog {
			return pglogstore.DeclaredCapabilities(), true
		}
		return pgadapter.DeclaredCapabilities(), true
	case storeSQLite:
		if backend == backendLog {
			return sqlitelogstore.DeclaredCapabilities(), true
		}
		return sqliteadapter.DeclaredCapabilities(), true
	default:
		return storage.Capabilities{}, false
	}
}

// storeBackend selects which adapter's declaration a preflight reads.
type storeBackend int

const (
	backendService storeBackend = iota
	backendLog
)

// preflightProfile checks the profile against the adapter's declared
// capabilities before opening it.
func preflightProfile(dialect storeDialect, backend storeBackend, name string, profile assemblyProfile) error {
	capabilities, ok := declaredCapabilities(dialect, backend)
	if !ok {
		return nil
	}
	for _, capability := range profile.requiredCapabilities() {
		if err := capabilities.Require(capability); err != nil {
			return profileError(name, profile, err)
		}
	}
	return nil
}

// validateDevSelection makes the in-memory store an explicit development
// choice. The no-DSN path used to select memory silently; now it needs --dev,
// and --dev cannot be combined with a durable DSN.
func validateDevSelection(cfg storeConfig, dev bool) error {
	if cfg.Dialect == storeMemory {
		if !dev {
			return errors.New("the memory store is development-only; pass --dev (or a durable --dsn)")
		}
		return nil
	}
	if dev {
		return errors.New("--dev selects the in-memory store; omit --dsn")
	}
	return nil
}
