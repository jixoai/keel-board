package main

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jixoai/keel-board/storage"
)

type fakeReporter struct{ caps storage.Capabilities }

func (f fakeReporter) Capabilities() storage.Capabilities { return f.caps }

func TestResolveStoreConfig(t *testing.T) {
	cases := []struct {
		name    string
		kind    string
		dsn     string
		dialect storeDialect
		path    string
		wantErr bool
	}{
		{name: "auto memory", dialect: storeMemory},
		{name: "auto postgres", dsn: "postgres://user:pass@localhost:5432/board?sslmode=disable", dialect: storePostgres},
		{name: "auto sqlite", dsn: "sqlite:/tmp/board.db", dialect: storeSQLite, path: "/tmp/board.db"},
		{name: "auto sqlite uppercase", dsn: "SQLITE:/tmp/board.db", dialect: storeSQLite, path: "/tmp/board.db"},
		{name: "auto file uri uppercase", dsn: "FILE:/tmp/board.db", dialect: storeSQLite, path: "/tmp/board.db"},
		{name: "auto sqlite url form refused", dsn: "sqlite:///tmp/board.db", wantErr: true},
		{name: "auto sqlite fragment refused", dsn: "sqlite:/tmp/board.db#frag", wantErr: true},
		{name: "auto plain path", dsn: "board.db", wantErr: true},
		{name: "auto unknown scheme", dsn: "mysql://localhost/board", wantErr: true},
		{name: "postgres explicit", kind: "postgres", dsn: "postgresql://localhost/board", dialect: storePostgres},
		{name: "postgres wrong scheme", kind: "postgres", dsn: "sqlite:/tmp/board.db", wantErr: true},
		{name: "postgres without dsn", kind: "postgres", wantErr: true},
		{name: "sqlite explicit plain path", kind: "sqlite", dsn: "/tmp/board.db", dialect: storeSQLite, path: "/tmp/board.db"},
		{name: "sqlite without dsn", kind: "sqlite", wantErr: true},
		{name: "sqlite query params refused", kind: "sqlite", dsn: "sqlite:/tmp/board.db?mode=ro", wantErr: true},
		{name: "memory with dsn", kind: "memory", dsn: "sqlite:/tmp/board.db", wantErr: true},
		{name: "unknown kind", kind: "mysql", dsn: "sqlite:/tmp/board.db", wantErr: true},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			cfg, err := resolveStoreConfig(test.kind, test.dsn, time.Second)
			if test.wantErr {
				if err == nil {
					t.Fatalf("resolved %+v without an error", cfg)
				}
				return
			}
			if err != nil {
				t.Fatalf("resolve: %v", err)
			}
			if cfg.Dialect != test.dialect {
				t.Fatalf("dialect = %q, want %q", cfg.Dialect, test.dialect)
			}
			if test.path != "" && cfg.DSN != test.path {
				t.Fatalf("path = %q, want %q", cfg.DSN, test.path)
			}
		})
	}
}

func TestAuxiliaryStoreInheritsOrResolves(t *testing.T) {
	board := storeConfig{Dialect: storeSQLite, DSN: "/tmp/board.db", BusyTimeout: time.Second}
	inherited, err := auxiliaryStore("", time.Second, board)
	if err != nil || inherited != board {
		t.Fatalf("inherited = %+v, %v", inherited, err)
	}
	explicit, err := auxiliaryStore("sqlite:/tmp/audit.db", time.Second, board)
	if err != nil || explicit.DSN != "/tmp/audit.db" {
		t.Fatalf("explicit = %+v, %v", explicit, err)
	}
	if _, err := auxiliaryStore("plain.db", time.Second, board); err == nil {
		t.Fatal("a side store with a plain path and no scheme should be refused")
	}
}

func TestResolveProfile(t *testing.T) {
	defaultProfile, err := resolveProfile("")
	if err != nil || defaultProfile != profileCluster {
		t.Fatalf("default profile = %q, %v; want cluster", defaultProfile, err)
	}
	single, err := resolveProfile("single")
	if err != nil || single != profileSingle {
		t.Fatalf("single profile = %q, %v", single, err)
	}
	if _, err := resolveProfile("multi"); err == nil {
		t.Fatal("an unknown profile should be refused")
	}
}

func TestAssemblyProfilesRequireCapabilities(t *testing.T) {
	full := storage.Capabilities{Durable: true, CrossProcessLeases: true, Migrations: true}
	singleProcess := storage.Capabilities{Durable: true, Migrations: true}
	weak := storage.Capabilities{Migrations: true}

	if err := requireAdapterCapabilities(fakeReporter{full}, profileCluster); err != nil {
		t.Fatalf("full adapter in cluster: %v", err)
	}
	if err := requireAdapterCapabilities(fakeReporter{full}, profileSingle); err != nil {
		t.Fatalf("full adapter in single: %v", err)
	}
	if err := requireAdapterCapabilities(fakeReporter{singleProcess}, profileSingle); err != nil {
		t.Fatalf("single-process adapter in single: %v", err)
	}
	err := requireAdapterCapabilities(fakeReporter{singleProcess}, profileCluster)
	if !errors.Is(err, storage.ErrUnsupported) {
		t.Fatalf("single-process adapter in cluster = %v, want ErrUnsupported", err)
	}
	wrapped := profileError("sqlite", profileCluster, err)
	if !errors.Is(wrapped, storage.ErrUnsupported) {
		t.Fatalf("profileError lost the typed error: %v", wrapped)
	}
	if !strings.Contains(wrapped.Error(), "--profile single") {
		t.Fatalf("profileError doesn't name the operator fix: %v", wrapped)
	}
	if err := requireAdapterCapabilities(fakeReporter{weak}, profileSingle); !errors.Is(err, storage.ErrUnsupported) {
		t.Fatalf("non-durable adapter in single = %v, want ErrUnsupported", err)
	}
}

// TestSQLiteClusterAssemblyFailsClosed is the assembly contract: the default
// cluster profile refuses SQLite with a typed ErrUnsupported, and an explicit
// single-process profile opens it.
func TestSQLiteClusterAssemblyFailsClosed(t *testing.T) {
	path := filepath.Join(t.TempDir(), "board.db")
	cfg := storeConfig{Dialect: storeSQLite, DSN: path, BusyTimeout: 2 * time.Second}
	events, closeStore, _, err := openStore(t.Context(), cfg, profileCluster)
	if !errors.Is(err, storage.ErrUnsupported) {
		t.Fatalf("cluster sqlite error = %v, want ErrUnsupported", err)
	}
	if events != nil || closeStore != nil {
		t.Fatal("a refused adapter must not leave a handle behind")
	}
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("a cluster refusal created the database file: %v", err)
	}

	events, closeStore, name, err := openStore(t.Context(), cfg, profileSingle)
	if err != nil {
		t.Fatalf("single sqlite open: %v", err)
	}
	defer closeStore()
	if name != "sqlite:"+path {
		t.Fatalf("store name = %q", name)
	}
	if _, ok := events.(interface {
		Capabilities() storage.Capabilities
	}); !ok {
		t.Fatal("the opened SQLite log should report capabilities")
	}
}

func TestSQLiteAuditClusterAssemblyFailsClosed(t *testing.T) {
	path := filepath.Join(t.TempDir(), "audit.db")
	cfg := storeConfig{Dialect: storeSQLite, DSN: path, BusyTimeout: 2 * time.Second}
	if _, _, _, err := openAudit(t.Context(), cfg, profileCluster); !errors.Is(err, storage.ErrUnsupported) {
		t.Fatalf("cluster sqlite audit error = %v, want ErrUnsupported", err)
	}
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("a cluster audit refusal created the database file: %v", err)
	}
	store, closeStore, _, err := openAudit(t.Context(), cfg, profileSingle)
	if err != nil || store == nil || closeStore == nil {
		t.Fatalf("single sqlite audit = %v, %v", store, err)
	}
	closeStore()
}

func TestSQLiteSyncAndAutomationClusterRefusalCreatesNoFile(t *testing.T) {
	dir := t.TempDir()
	syncPath := filepath.Join(dir, "sync.db")
	syncCfg := storeConfig{Dialect: storeSQLite, DSN: syncPath, BusyTimeout: 2 * time.Second}
	if _, _, _, err := openSyncStore(t.Context(), syncCfg, profileCluster, ""); !errors.Is(err, storage.ErrUnsupported) {
		t.Fatalf("cluster sqlite sync error = %v, want ErrUnsupported", err)
	}
	if _, err := os.Stat(syncPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("a cluster sync refusal created the database file: %v", err)
	}

	automationPath := filepath.Join(dir, "automation.db")
	automationCfg := storeConfig{Dialect: storeSQLite, DSN: automationPath, BusyTimeout: 2 * time.Second}
	if _, _, _, err := openAutomationStore(t.Context(), automationCfg, profileCluster, "", 5*time.Minute); !errors.Is(err, storage.ErrUnsupported) {
		t.Fatalf("cluster sqlite automation error = %v, want ErrUnsupported", err)
	}
	if _, err := os.Stat(automationPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("a cluster automation refusal created the database file: %v", err)
	}
}

func TestValidateDevSelection(t *testing.T) {
	memory := storeConfig{Dialect: storeMemory}
	if err := validateDevSelection(memory, false); err == nil {
		t.Fatal("memory without --dev should be refused")
	}
	if err := validateDevSelection(memory, true); err != nil {
		t.Fatalf("memory with --dev: %v", err)
	}
	sqlite := storeConfig{Dialect: storeSQLite, DSN: "/tmp/board.db"}
	if err := validateDevSelection(sqlite, true); err == nil {
		t.Fatal("--dev with a durable DSN should be refused")
	}
	if err := validateDevSelection(sqlite, false); err != nil {
		t.Fatalf("durable without --dev: %v", err)
	}
}

func TestSchemaFlagsOnlyApplyToPostgres(t *testing.T) {
	board := storeConfig{Dialect: storeSQLite, DSN: filepath.Join(t.TempDir(), "board.db"), BusyTimeout: time.Second}
	syncFlagsValue := &syncFlags{
		tenant:  "t1",
		schema:  "sync",
		keys:    []string{"slack=slack"},
		mirrors: []string{"slack=C1:support"},
	}
	if _, err := buildSyncOptions(t.Context(), syncFlagsValue, "t1", board, profileSingle, time.Second); err == nil {
		t.Fatal("--sync-schema should be refused for a non-PostgreSQL sync store")
	}
	automationFlagsValue := &automationFlags{tenant: "t1", schema: "automation"}
	if _, err := buildAutomation(t.Context(), automationFlagsValue, board, profileSingle, time.Second); err == nil {
		t.Fatal("--automation-schema should be refused for a non-PostgreSQL automation store")
	}
}
