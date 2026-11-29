// Command board runs a phase-1 Keel board: the message, channel, task, claim,
// needs, label and event-feed core over HTTP.
//
//	board serve --dev --addr 127.0.0.1:8790
//	board serve --dsn 'postgres://user:pass@host/db?sslmode=disable'
//	board serve --store sqlite --profile single --dsn sqlite:/var/lib/keel/board.db
//
// --dev is the explicit in-memory store: it is lost when the process exits.
// A --dsn selects PostgreSQL or SQLite and a restart replays the log.
// --profile cluster (default) requires cross-process leases and is the
// PostgreSQL multi-process assembly; --profile single is one process and is
// required for SQLite. Processes sharing a PostgreSQL log see each other's
// writes within --freshness (one second by default): a board rechecks the
// store's head at that interval, not per request, and a write that loses a race
// catches up and decides again once.
//
// The development server trusts its caller headers (see server.DevActor) and
// allows every permission. It is for curl smoke tests and local work, never
// for a shared deployment; a deployment embeds server.New with its own
// Authorizer and actor verifier.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/jixoai/keel-board/audit"
	"github.com/jixoai/keel-board/blob"
	"github.com/jixoai/keel-board/log"
	"github.com/jixoai/keel-board/metrics"
	"github.com/jixoai/keel-board/pgadapter"
	"github.com/jixoai/keel-board/pgadapter/logstore"
	"github.com/jixoai/keel-board/server"
	"github.com/jixoai/keel-board/sqliteadapter"
	sqlitelogstore "github.com/jixoai/keel-board/sqliteadapter/logstore"
	"github.com/jixoai/keel-board/storage"
	"github.com/jixoai/keel-board/store"
	boardsync "github.com/jixoai/keel-board/sync"
)

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	switch os.Args[1] {
	case "serve":
		if err := serve(os.Args[2:]); err != nil {
			fmt.Fprintln(os.Stderr, "board:", err)
			os.Exit(1)
		}
	case "rebuild":
		if err := rebuild(os.Args[2:]); err != nil {
			fmt.Fprintln(os.Stderr, "board:", err)
			os.Exit(1)
		}
	case "version":
		fmt.Println(server.Version)
	case "help", "-h", "--help":
		usage()
	default:
		fmt.Fprintf(os.Stderr, "board: unknown command %q\n\n", os.Args[1])
		usage()
		os.Exit(2)
	}
}

func usage() {
	fmt.Fprint(os.Stderr, `board: the Keel board server

Usage:
  board serve [--addr 127.0.0.1:8790] [--store auto|postgres|sqlite|memory]
              [--profile cluster|single] [--dev]
              [--dsn postgres://... | sqlite:/path/board.db]
              [--sqlite-busy-timeout 5s] [--freshness 1s] [--blobs <dir>] [--verbose]
              [--audit-dsn postgres://... | sqlite:/path/audit.db]
              [--sync-tenant <tenant>] [--sync-dsn <dsn>] [--sync-schema <schema>]
              [--sync-key key=platform] [--sync-mirror key=platformChannel:boardChannel]
              [--sync-start key=platformChannel]
              [--automation-tenant <tenant>] [--automation-dsn <dsn>] [--automation-schema <schema>]
              [--automation-poll 1s] [--automation-lease 5m] [--automation-action-timeout 2m]
              [--automation-bot actor]
  board rebuild --dsn postgres://... | sqlite:/path/board.db [--store ...] [--tenant <tenant>]...
  board version

--store selects the backend. auto reads the DSN scheme (postgres:// or
sqlite:/file:, case-insensitive); with no DSN the store is memory and --dev is
required. It never falls back to memory when a DSN was given.

--dev is the explicit in-memory development store. It is refused with a DSN.

--profile is the assembly contract. cluster (default) is multi-process and
requires Durable, CrossProcessLeases and Migrations; a SQLite adapter declares
no cross-process leases, so it is refused with a typed storage.ErrUnsupported
before any file is created. single is explicit: one process owns the backend, so
it requires Durable and Migrations but not cross-process leases. Use --profile
single with SQLite.

board rebuild replays each tenant's durable log into a cold projection and
prints its digest; a running server rebuilds through
POST /v1/board/admin/projection/rebuild. A rebuild never writes or deletes an
event. It is an offline single-process reader and requires Durable + Migrations.

With --blobs, attachment bytes and their records live under that directory;
without it they live in memory and are gone when the process ends.

Metrics are always served at GET /metrics (Prometheus text, no board token,
no tenant or message content). The operational audit is written to
--audit-dsn, else the board's backend, else memory (development only) and read
through GET /v1/board/admin/audit with board.manage.

Watchers and schedules are always served. Their state uses --automation-dsn,
else KEEL_AUTOMATION_DSN, else the board's backend, else memory (development
only). The built-in post action writes a fixed message as the watcher's bot;
other actions are registered by an embedding deployment, never fetched from a
URL.

Sync is disabled unless at least one --sync-key is given. Its state uses
--sync-dsn, else KEEL_SYNC_DSN, else the board's backend. Each key's credentials
come from KEEL_SYNC_<KEY>_* environment variables (SIGNING_SECRET or
WEBHOOK_SECRET, BOT_TOKEN/TOKEN, BOT_USER_ID, and the platform's allowlists);
for a chatsdk key (--sync-key key=chatsdk) use BRIDGE_URL, BRIDGE_SECRET,
PLATFORM, and SELF_IDS. Secrets never come from flags or the board log. One
process must own each key.
`)
}

// openStore opens the log's store for the resolved backend. closeStore is
// never nil. Memory is returned only when the resolved dialect is memory,
// which the resolver selects only from an empty DSN.
func openStore(ctx context.Context, cfg storeConfig, profile assemblyProfile) (events store.EventStore, closeStore func(), name string, err error) {
	switch cfg.Dialect {
	case storeMemory:
		return store.NewMemory(), func() {}, "memory", nil
	case storePostgres:
		if err := preflightProfile(storePostgres, backendLog, "postgres", profile); err != nil {
			return nil, nil, "", err
		}
		postgres, err := pglogstore.OpenLogDSN(ctx, cfg.DSN)
		if err != nil {
			return nil, nil, "", err
		}
		if err := requireAdapterCapabilities(postgres, profile); err != nil {
			postgres.Close()
			return nil, nil, "", profileError("postgres", profile, err)
		}
		return postgres, postgres.Close, "postgres", nil
	case storeSQLite:
		if err := preflightProfile(storeSQLite, backendLog, "sqlite", profile); err != nil {
			return nil, nil, "", err
		}
		sqliteStore, err := sqlitelogstore.OpenLog(ctx, sqlitelogstore.LogOptions{
			Path: cfg.DSN, BusyTimeout: cfg.BusyTimeout,
		})
		if err != nil {
			return nil, nil, "", err
		}
		if err := requireAdapterCapabilities(sqliteStore, profile); err != nil {
			sqliteStore.Close()
			return nil, nil, "", profileError("sqlite", profile, err)
		}
		return sqliteStore, sqliteStore.Close, cfg.String(), nil
	default:
		return nil, nil, "", fmt.Errorf("board: unexpected store dialect %q", cfg.Dialect)
	}
}

// openAudit opens the operational audit store for its resolved backend.
func openAudit(ctx context.Context, cfg storeConfig, profile assemblyProfile) (audit.Store, func(), string, error) {
	switch cfg.Dialect {
	case storeMemory:
		return audit.NewMemory(), func() {}, "memory", nil
	case storePostgres:
		if err := preflightProfile(storePostgres, backendService, "postgres audit", profile); err != nil {
			return nil, nil, "", err
		}
		postgres, err := pgadapter.OpenAudit(ctx, pgadapter.AuditOptions{DSN: cfg.DSN})
		if err != nil {
			return nil, nil, "", err
		}
		if err := requireAdapterCapabilities(postgres, profile); err != nil {
			postgres.Close()
			return nil, nil, "", profileError("postgres", profile, err)
		}
		return postgres, postgres.Close, "postgres", nil
	case storeSQLite:
		if err := preflightProfile(storeSQLite, backendService, "sqlite audit", profile); err != nil {
			return nil, nil, "", err
		}
		sqliteStore, err := sqliteadapter.OpenAudit(ctx, sqliteadapter.AuditOptions{
			Path: cfg.DSN, BusyTimeout: cfg.BusyTimeout,
		})
		if err != nil {
			return nil, nil, "", err
		}
		if err := requireAdapterCapabilities(sqliteStore, profile); err != nil {
			sqliteStore.Close()
			return nil, nil, "", profileError("sqlite", profile, err)
		}
		return sqliteStore, sqliteStore.Close, cfg.String(), nil
	default:
		return nil, nil, "", fmt.Errorf("board: unexpected audit dialect %q", cfg.Dialect)
	}
}

// assemblyProfile names the capability contract a process requires. cluster is
// the default: it is the multi-process assembly and requires cross-process
// leases. single is explicit: one process owns the backend, so it requires
// durability and migrations but not cross-process leases. A SQLite backend
// declares itself single-process, so it is usable only with --profile single.
type assemblyProfile string

const (
	profileCluster assemblyProfile = "cluster"
	profileSingle  assemblyProfile = "single"
)

func resolveProfile(value string) (assemblyProfile, error) {
	switch assemblyProfile(strings.ToLower(strings.TrimSpace(value))) {
	case "", profileCluster:
		return profileCluster, nil
	case profileSingle:
		return profileSingle, nil
	default:
		return "", fmt.Errorf("board: unknown --profile %q (want cluster or single)", value)
	}
}

// requiredCapabilities is the profile's contract.
func (p assemblyProfile) requiredCapabilities() []storage.Capability {
	if p == profileSingle {
		return []storage.Capability{storage.Durable, storage.Migrations}
	}
	return []storage.Capability{storage.Durable, storage.CrossProcessLeases, storage.Migrations}
}

// requireAdapterCapabilities refuses a storage adapter that does not declare
// the guarantees the selected assembly requires. Memory is selected explicitly
// by an empty DSN and does not pass through here.
func requireAdapterCapabilities(adapter storage.Reporter, profile assemblyProfile) error {
	capabilities := adapter.Capabilities()
	for _, capability := range profile.requiredCapabilities() {
		if err := capabilities.Require(capability); err != nil {
			return err
		}
	}
	return nil
}

// profileError keeps the typed storage error but tells the operator how a
// single-process backend is assembled. errors.Is still answers ErrUnsupported.
func profileError(backend string, profile assemblyProfile, err error) error {
	if profile == profileCluster {
		return fmt.Errorf("%s does not satisfy the cluster assembly (use --profile single for one process): %w", backend, err)
	}
	return fmt.Errorf("%s does not satisfy the %s assembly: %w", backend, profile, err)
}

// openBlobs returns the attachment store a serve process uses: memory by
// default, files under dir when one is given.
func openBlobs(dir string) (blob.Store, error) {
	if dir == "" {
		return blob.NewMemory(), nil
	}
	files, err := blob.NewFS(dir)
	if err != nil {
		return nil, fmt.Errorf("blobs: %w", err)
	}
	return files, nil
}

// devHandler is the development server's handler over the board and blob store
// the serve process opened. It is what `board serve` runs, and what the smoke
// test drives. Metrics and the operational audit are on, over a process-local
// registry and an in-memory audit store.
func devHandler(logger *slog.Logger, board *log.Board, blobs blob.Store) http.Handler {
	return devServer(logger, board, blobs, nil)
}

// devServer is devHandler with explicit sync and automation surfaces; serve
// uses it.
func devServer(logger *slog.Logger, board *log.Board, blobs blob.Store, syncOptions *server.SyncOptions) *server.Server {
	return devServerWithAutomation(logger, board, blobs, syncOptions, nil)
}

func devServerWithAutomation(logger *slog.Logger, board *log.Board, blobs blob.Store, syncOptions *server.SyncOptions, automationOptions *server.AutomationOptions) *server.Server {
	return devServerWithObservability(logger, board, blobs, syncOptions, automationOptions,
		metrics.NewRegistry(), audit.NewMemory())
}

// devServerWithObservability is the serve process's server: metrics and the
// durable audit are shared with the workers and the /metrics route.
func devServerWithObservability(logger *slog.Logger, board *log.Board, blobs blob.Store, syncOptions *server.SyncOptions, automationOptions *server.AutomationOptions, registry *metrics.Registry, auditLog audit.Store) *server.Server {
	return server.New(server.Options{
		Board: board, Logger: logger, Blobs: blobs,
		Sync: syncOptions, Automation: automationOptions,
		Metrics: registry, Audit: auditLog,
	})
}

// serve runs the HTTP server until it's interrupted.
func serve(args []string) error {
	flags := flag.NewFlagSet("board serve", flag.ExitOnError)
	addr := flags.String("addr", "127.0.0.1:8790", "the address to listen on")
	storeKind := flags.String("store", "auto", "backend: auto (from --dsn scheme), postgres, sqlite or memory")
	profileFlag := flags.String("profile", "cluster", "assembly profile: cluster (multi-process, requires cross-process leases) or single (one process; required for sqlite)")
	dsn := flags.String("dsn", "", "PostgreSQL DSN or SQLite file for the board's log; empty requires --dev")
	dev := flags.Bool("dev", false, "use the in-memory store (development only; required when no --dsn is given)")
	sqliteBusy := flags.Duration("sqlite-busy-timeout", 5*time.Second, "how long a SQLite connection waits for another writer before failing")
	freshness := flags.Duration("freshness", time.Second, "how stale a shared store cache may be; negative disables the check")
	blobsDir := flags.String("blobs", "", "directory for attachment files (default: memory)")
	auditDSN := flags.String("audit-dsn", "", "DSN for the operational audit (postgres:// or sqlite:/path); empty uses --dsn, or memory when that is empty")
	verbose := flags.Bool("verbose", false, "log every request")
	syncCfg := registerSyncFlags(flags)
	automationCfg := registerAutomationFlags(flags)
	if err := flags.Parse(args); err != nil {
		return err
	}

	profile, err := resolveProfile(*profileFlag)
	if err != nil {
		return err
	}
	boardCfg, err := resolveStoreConfig(*storeKind, *dsn, *sqliteBusy)
	if err != nil {
		return err
	}
	auditCfg, err := auxiliaryStore(*auditDSN, *sqliteBusy, boardCfg)
	if err != nil {
		return err
	}
	if err := validateDevSelection(boardCfg, *dev); err != nil {
		return err
	}

	level := slog.LevelInfo
	if *verbose {
		level = slog.LevelDebug
	}
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: level}))

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	events, closeStore, storeName, err := openStore(ctx, boardCfg, profile)
	if err != nil {
		return err
	}
	defer closeStore()

	blobs, err := openBlobs(*blobsDir)
	if err != nil {
		return err
	}

	auditLog, closeAudit, auditName, err := openAudit(ctx, auditCfg, profile)
	if err != nil {
		return err
	}
	defer closeAudit()
	registry := metrics.NewRegistry()

	board := log.New(log.Options{Store: events, Freshness: *freshness})
	var syncOptions *server.SyncOptions
	var syncRuntime *serverSyncRuntime
	if syncCfg.enabled() {
		syncRuntime, err = buildSyncOptions(ctx, syncCfg, "default", boardCfg, profile, *sqliteBusy)
		if err != nil {
			return err
		}
		syncOptions = &server.SyncOptions{
			Store: syncRuntime.store, Registry: syncRuntime.registry,
			Tenant:        func(*http.Request) (string, error) { return syncRuntime.tenant, nil },
			Owned:         syncRuntime.owned,
			StartChannels: syncRuntime.startChannels,
			BridgeSecret: func(tenant string, key boardsync.Key) (boardsync.Secret, bool) {
				if tenant != syncRuntime.tenant {
					return "", false
				}
				secret, ok := syncRuntime.bridgeSecrets[key]
				return secret, ok
			},
			FileHosts: syncRuntime.fileHosts,
			Logger:    logger,
		}
	}
	automationRuntime, err := buildAutomation(ctx, automationCfg, boardCfg, profile, *sqliteBusy)
	if err != nil {
		if syncRuntime != nil {
			syncRuntime.closeStore()
		}
		return err
	}
	api := devServerWithObservability(logger, board, blobs, syncOptions, automationRuntime.options(logger), registry, auditLog)
	handler := http.Handler(api)
	stopSync, err := startSyncWorkers(ctx, logger, syncRuntime, api)
	if err != nil {
		automationRuntime.closeStore()
		return err
	}
	defer stopSync()
	stopAutomation, err := startAutomationWorkers(ctx, logger, automationRuntime, board, server.AllowAll{})
	if err != nil {
		return err
	}
	defer stopAutomation()

	if *verbose {
		handler = requestLogger(logger, handler)
	}
	httpServer := &http.Server{
		Addr:              *addr,
		Handler:           handler,
		ReadHeaderTimeout: 10 * time.Second,
		// No WriteTimeout: the event feed is a long-lived SSE stream.
	}

	serverErr := make(chan error, 1)
	go func() {
		logger.Info("board serving", "addr", "http://"+*addr+server.APIPrefix, "store", storeName, "audit", auditName, "metrics", "http://"+*addr+"/metrics")
		fmt.Printf("board listening on http://%s%s (store: %s, audit: %s, metrics: http://%s/metrics)\n",
			*addr, server.APIPrefix, storeName, auditName, *addr)
		err := httpServer.ListenAndServe()
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			serverErr <- err
		}
		close(serverErr)
	}()

	select {
	case err := <-serverErr:
		return err
	case <-ctx.Done():
	}

	logger.Info("board shutting down")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return httpServer.Shutdown(shutdownCtx)
}

// requestLogger logs one line per request, after it finishes.
func requestLogger(logger *slog.Logger, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		started := time.Now()
		next.ServeHTTP(w, r)
		logger.Debug("request",
			"method", r.Method,
			"path", strings.TrimSpace(r.URL.Path),
			"query", r.URL.RawQuery,
			"tenant", r.Header.Get("X-Board-Tenant"),
			"took", time.Since(started).String(),
		)
	})
}
