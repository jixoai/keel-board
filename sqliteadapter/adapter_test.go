package sqliteadapter_test

import (
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/jixoai/keel-board/automation"
	"github.com/jixoai/keel-board/sqliteadapter"
	db "github.com/jixoai/keel-board/sqliteadapter/db"
	sqlitelogstore "github.com/jixoai/keel-board/sqliteadapter/logstore"
	"github.com/jixoai/keel-board/sqliteadapter/schema"
	"github.com/jixoai/keel-board/storage"
	"github.com/jixoai/keel-board/store"
	boardsync "github.com/jixoai/keel-board/sync"
	"github.com/jixoai/keel-board/syncstore"
)

// TestConnectionPolicy proves the adapter's guarantees are the file's, not a
// comment: WAL, foreign keys, full synchronous durability and a busy timeout
// are read back from a live connection.
func TestConnectionPolicy(t *testing.T) {
	handle, err := db.Open(t.Context(), db.Options{Path: filepath.Join(t.TempDir(), "policy.db")})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = handle.Close() })

	var journal string
	if err := handle.SQL().QueryRowContext(t.Context(), "PRAGMA journal_mode").Scan(&journal); err != nil {
		t.Fatal(err)
	}
	if journal != "wal" {
		t.Fatalf("journal_mode = %q, want wal", journal)
	}
	var foreignKeys int
	if err := handle.SQL().QueryRowContext(t.Context(), "PRAGMA foreign_keys").Scan(&foreignKeys); err != nil {
		t.Fatal(err)
	}
	if foreignKeys != 1 {
		t.Fatalf("foreign_keys = %d, want 1", foreignKeys)
	}
	var synchronous int
	if err := handle.SQL().QueryRowContext(t.Context(), "PRAGMA synchronous").Scan(&synchronous); err != nil {
		t.Fatal(err)
	}
	if synchronous != 2 {
		t.Fatalf("synchronous = %d, want 2 (FULL)", synchronous)
	}
	var busyTimeout int
	if err := handle.SQL().QueryRowContext(t.Context(), "PRAGMA busy_timeout").Scan(&busyTimeout); err != nil {
		t.Fatal(err)
	}
	if busyTimeout < int(db.DefaultBusyTimeout.Milliseconds()) {
		t.Fatalf("busy_timeout = %dms, want at least %dms", busyTimeout, db.DefaultBusyTimeout.Milliseconds())
	}
}

// TestPathWithSpacesAndUnicode proves the driver DSN encodes the file path:
// liustack reads PRAGMAs only from a file: URI, so a path that needs URI
// escaping must still open and reopen the same database.
func TestPathWithSpacesAndUnicode(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "dir with space")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	path := filepath.Join(dir, "board ü.db")
	ctx := t.Context()
	handle, err := db.Open(ctx, db.Options{Path: path})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	if err := handle.Write(ctx, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, `CREATE TABLE probe (x INTEGER) STRICT`)
		return err
	}); err != nil {
		handle.Close()
		t.Fatalf("create probe: %v", err)
	}
	if err := handle.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	reopened, err := db.Open(ctx, db.Options{Path: path})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer reopened.Close()
	var tables int
	if err := reopened.SQL().QueryRowContext(ctx, `
		SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = 'probe'`).
		Scan(&tables); err != nil {
		t.Fatalf("read schema: %v", err)
	}
	if tables != 1 {
		t.Fatalf("probe tables = %d, want 1", tables)
	}
}

// TestMigrationsAreIdempotentAndConcurrent opens the same file repeatedly,
// including concurrently, and proves the ledger records each migration once.
func TestMigrationsAreIdempotentAndConcurrent(t *testing.T) {
	path := filepath.Join(t.TempDir(), "migrations.db")
	versions, err := schema.Versions()
	if err != nil {
		t.Fatalf("versions: %v", err)
	}
	if len(versions) == 0 {
		t.Fatal("no migrations embedded")
	}

	first, err := sqlitelogstore.OpenLog(t.Context(), sqlitelogstore.LogOptions{Path: path})
	if err != nil {
		t.Fatalf("first open: %v", err)
	}
	first.Close()
	second, err := sqlitelogstore.OpenLog(t.Context(), sqlitelogstore.LogOptions{Path: path})
	if err != nil {
		t.Fatalf("second open: %v", err)
	}
	second.Close()

	// A concurrent open of the same file must serialize on BEGIN IMMEDIATE and
	// see the ledger rather than re-running a migration.
	const openers = 6
	errs := make(chan error, openers)
	var wg sync.WaitGroup
	for i := 0; i < openers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			handle, err := sqlitelogstore.OpenLog(t.Context(), sqlitelogstore.LogOptions{Path: path})
			if err != nil {
				errs <- err
				return
			}
			handle.Close()
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent open: %v", err)
	}

	handle, err := db.Open(t.Context(), db.Options{Path: path})
	if err != nil {
		t.Fatalf("inspect open: %v", err)
	}
	defer handle.Close()
	var applied int
	if err := handle.SQL().QueryRowContext(t.Context(),
		`SELECT COUNT(*) FROM board_schema_migrations`).Scan(&applied); err != nil {
		t.Fatal(err)
	}
	if applied != len(versions) {
		t.Fatalf("applied migrations = %d, want %d", applied, len(versions))
	}
}

// TestAuditOnlyMigration proves an audit-only file contains the audit table and
// not the board's log, and that a later board open adds the rest.
func TestAuditOnlyMigration(t *testing.T) {
	path := filepath.Join(t.TempDir(), "audit-only.db")
	auditStore, err := sqliteadapter.OpenAudit(t.Context(), sqliteadapter.AuditOptions{Path: path})
	if err != nil {
		t.Fatalf("open audit: %v", err)
	}
	auditStore.Close()

	handle, err := db.Open(t.Context(), db.Options{Path: path})
	if err != nil {
		t.Fatalf("inspect open: %v", err)
	}
	if !tableExists(t, handle.SQL(), "board_audit") {
		t.Fatal("board_audit is missing from an audit-only file")
	}
	if tableExists(t, handle.SQL(), "board_events") {
		t.Fatal("board_events must not exist in an audit-only file")
	}
	_ = handle.Close()

	logStore, err := sqlitelogstore.OpenLog(t.Context(), sqlitelogstore.LogOptions{Path: path})
	if err != nil {
		t.Fatalf("open log on audit file: %v", err)
	}
	logStore.Close()
	handle, err = db.Open(t.Context(), db.Options{Path: path})
	if err != nil {
		t.Fatalf("inspect open after log: %v", err)
	}
	defer handle.Close()
	if !tableExists(t, handle.SQL(), "board_events") || !tableExists(t, handle.SQL(), "board_audit") {
		t.Fatal("a full open should add the board tables beside the audit table")
	}
}

func tableExists(t *testing.T, db *sql.DB, name string) bool {
	t.Helper()
	var count int
	if err := db.QueryRowContext(t.Context(),
		`SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = ?`, name).Scan(&count); err != nil {
		t.Fatal(err)
	}
	return count == 1
}

// TestDurableAcrossReopen closes the handle and reads the log from a fresh one:
// the rows, payloads and idempotency answers survive the process boundary.
func TestDurableAcrossReopen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "durable.db")
	ctx := t.Context()
	tenant := "durable-tenant"
	first, err := sqlitelogstore.OpenLog(ctx, sqlitelogstore.LogOptions{Path: path})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	if _, err := first.Append(ctx, tenant, []store.Record{
		{Seq: 1, Type: "probe", Payload: []byte(`{"n":1}`), RequestKey: "req-1", Digest: "digest-1",
			RequestResult: []byte(`{"firstSeq":1,"lastSeq":1,"messageIds":[1]}`)},
		{Seq: 2, Type: "probe", Payload: []byte(`{"n":2}`)},
	}, 0); err != nil {
		t.Fatalf("append: %v", err)
	}
	first.Close()

	second, err := sqlitelogstore.OpenLog(ctx, sqlitelogstore.LogOptions{Path: path})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	t.Cleanup(second.Close)
	records, err := second.Load(ctx, tenant)
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if len(records) != 2 || string(records[0].Payload) != `{"n":1}` || records[1].Seq != 2 {
		t.Fatalf("reloaded records = %+v", records)
	}
	stored, found, err := second.Request(ctx, tenant, "req-1")
	if err != nil || !found || stored.Digest != "digest-1" || stored.Result.LastSeq != 2 {
		t.Fatalf("request after reopen = %+v, %v, %v", stored, found, err)
	}
}

// TestBusyTimeoutIsTyped holds one handle's write transaction and proves a
// second handle's write waits, then fails with the typed busy condition rather
// than silently proceeding.
func TestBusyTimeoutIsTyped(t *testing.T) {
	path := filepath.Join(t.TempDir(), "busy.db")
	ctx := t.Context()
	holder, err := db.Open(ctx, db.Options{Path: path, BusyTimeout: 150 * time.Millisecond})
	if err != nil {
		t.Fatalf("open holder: %v", err)
	}
	t.Cleanup(func() { _ = holder.Close() })
	if err := holder.Write(ctx, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, `CREATE TABLE busy_probe (x INTEGER) STRICT`)
		return err
	}); err != nil {
		t.Fatalf("create probe: %v", err)
	}
	contender, err := db.Open(ctx, db.Options{Path: path, BusyTimeout: 150 * time.Millisecond})
	if err != nil {
		t.Fatalf("open contender: %v", err)
	}
	t.Cleanup(func() { _ = contender.Close() })

	started := make(chan struct{})
	release := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- holder.Write(ctx, func(tx *sql.Tx) error {
			close(started)
			<-release
			return nil
		})
	}()
	<-started
	start := time.Now()
	err = contender.Write(ctx, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, `INSERT INTO busy_probe (x) VALUES (1)`)
		return err
	})
	elapsed := time.Since(start)
	close(release)
	if holderErr := <-done; holderErr != nil {
		t.Fatalf("holder: %v", holderErr)
	}
	if err == nil {
		t.Fatal("the second writer succeeded while the first held the write lock")
	}
	if !db.IsBusy(err) {
		t.Fatalf("second writer error = %v, want a typed SQLITE_BUSY", err)
	}
	if elapsed < 100*time.Millisecond {
		t.Fatalf("busy wait was %s, shorter than the configured timeout", elapsed)
	}
}

// TestConcurrentAppendsAcrossHandles runs writers against two handles on one
// file. A stale expected head is retried; every record lands once and the log
// stays contiguous.
func TestConcurrentAppendsAcrossHandles(t *testing.T) {
	path := filepath.Join(t.TempDir(), "concurrent.db")
	ctx := t.Context()
	tenant := "concurrent-tenant"
	first, err := sqlitelogstore.OpenLog(ctx, sqlitelogstore.LogOptions{Path: path})
	if err != nil {
		t.Fatalf("open first: %v", err)
	}
	t.Cleanup(first.Close)
	second, err := sqlitelogstore.OpenLog(ctx, sqlitelogstore.LogOptions{Path: path})
	if err != nil {
		t.Fatalf("open second: %v", err)
	}
	t.Cleanup(second.Close)

	const writers = 6
	const perWriter = 4
	errs := make(chan error, writers)
	var wg sync.WaitGroup
	for writer := 0; writer < writers; writer++ {
		writer := writer
		wg.Add(1)
		go func() {
			defer wg.Done()
			handle := first
			if writer%2 == 1 {
				handle = second
			}
			for record := 0; record < perWriter; record++ {
				for {
					head, err := handle.Head(ctx, tenant)
					if err != nil {
						errs <- err
						return
					}
					_, err = handle.Append(ctx, tenant, []store.Record{{
						Seq: head + 1, Type: "probe",
						Payload: []byte(fmt.Sprintf(`{"writer":%d,"record":%d}`, writer, record)),
					}}, head)
					switch {
					case err == nil:
						goto next
					case errors.Is(err, store.ErrHeadMoved):
						continue
					default:
						errs <- err
						return
					}
				}
			next:
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("writer: %v", err)
	}
	records, err := first.Load(ctx, tenant)
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if len(records) != writers*perWriter {
		t.Fatalf("records = %d, want %d", len(records), writers*perWriter)
	}
	for index, record := range records {
		if record.Seq != uint64(index+1) {
			t.Fatalf("record %d has seq %d, want %d", index, record.Seq, index+1)
		}
	}
}

// TestWALCheckpointAcrossTenants writes two tenants through two handles on one
// file, then checkpoints the WAL through a third connection while both stay
// open. The checkpoint must fold every frame, and both tenants must still read
// their own log after it.
func TestWALCheckpointAcrossTenants(t *testing.T) {
	path := filepath.Join(t.TempDir(), "checkpoint.db")
	ctx := t.Context()
	first, err := sqlitelogstore.OpenLog(ctx, sqlitelogstore.LogOptions{Path: path})
	if err != nil {
		t.Fatalf("open first: %v", err)
	}
	t.Cleanup(first.Close)
	second, err := sqlitelogstore.OpenLog(ctx, sqlitelogstore.LogOptions{Path: path})
	if err != nil {
		t.Fatalf("open second: %v", err)
	}
	t.Cleanup(second.Close)

	for _, write := range []struct {
		store  *sqlitelogstore.LogStore
		tenant string
		seq    uint64
	}{
		{first, "tenant-a", 1},
		{second, "tenant-b", 1},
	} {
		if _, err := write.store.Append(ctx, write.tenant, []store.Record{{
			Seq: write.seq, Type: "probe",
			Payload: []byte(fmt.Sprintf(`{"tenant":%q}`, write.tenant)),
		}}, write.seq-1); err != nil {
			t.Fatalf("append %s: %v", write.tenant, err)
		}
	}

	handle, err := db.Open(ctx, db.Options{Path: path})
	if err != nil {
		t.Fatalf("open checkpoint handle: %v", err)
	}
	defer handle.Close()
	// PASSIVE reports the frame counts before it copies them; TRUNCATE also
	// truncates the file and then reports zeros by SQLite's own convention.
	var busy, logFrames, checkpointed int
	if err := handle.SQL().QueryRowContext(ctx, "PRAGMA wal_checkpoint(PASSIVE)").
		Scan(&busy, &logFrames, &checkpointed); err != nil {
		t.Fatalf("checkpoint: %v", err)
	}
	if busy != 0 {
		t.Fatalf("checkpoint busy = %d, want 0", busy)
	}
	if logFrames == 0 || checkpointed != logFrames {
		t.Fatalf("checkpoint log=%d checkpointed=%d, want every frame folded", logFrames, checkpointed)
	}
	if _, err := handle.SQL().ExecContext(ctx, "PRAGMA wal_checkpoint(TRUNCATE)"); err != nil {
		t.Fatalf("truncate checkpoint: %v", err)
	}
	if info, err := os.Stat(path + "-wal"); err == nil && info.Size() != 0 {
		t.Fatalf("WAL size after TRUNCATE checkpoint = %d, want 0", info.Size())
	}

	for _, read := range []struct {
		store  *sqlitelogstore.LogStore
		tenant string
	}{
		{first, "tenant-a"},
		{second, "tenant-b"},
	} {
		records, err := read.store.Load(ctx, read.tenant)
		if err != nil {
			t.Fatalf("load %s: %v", read.tenant, err)
		}
		if len(records) != 1 || records[0].Seq != 1 {
			t.Fatalf("%s records = %+v, want one seq-1 record", read.tenant, records)
		}
	}
}

// TestLeaseAcrossHandlesIsSingleWinner runs two handles on one file (two
// connections in one process) and proves the lease compare-and-set hands one
// job to exactly one caller. The adapter does not claim this across processes.
func TestLeaseAcrossHandlesIsSingleWinner(t *testing.T) {
	path := filepath.Join(t.TempDir(), "lease.db")
	ctx := t.Context()
	first, err := sqliteadapter.OpenSync(ctx, sqliteadapter.SyncOptions{Path: path})
	if err != nil {
		t.Fatalf("open first: %v", err)
	}
	t.Cleanup(first.Close)
	second, err := sqliteadapter.OpenSync(ctx, sqliteadapter.SyncOptions{Path: path})
	if err != nil {
		t.Fatalf("open second: %v", err)
	}
	t.Cleanup(second.Close)

	tenant := "lease-tenant"
	key := boardsync.Key("slack")
	event := boardsync.BoardEvent{ID: 1, Type: boardsync.BoardMessagePosted, Thread: 100}
	message := boardsync.Message{
		ID: 100, Thread: 100, Channel: "support", Text: "root",
		Actor: "local:user:alice", ActorName: "Alice", Verified: true,
	}
	target := boardsync.ResolvedTarget{
		Key: key, Platform: "slack", Channel: "C0123", Thread: "C0123:T1",
		Kind: boardsync.TargetThread,
	}
	if _, err := first.EnqueueOutbox(ctx, tenant, key, event, message, []boardsync.ResolvedTarget{target}); err != nil {
		t.Fatalf("enqueue: %v", err)
	}

	results := make(chan int, 2)
	errs := make(chan error, 2)
	var wg sync.WaitGroup
	for _, handle := range []*sqliteadapter.SyncStore{first, second} {
		handle := handle
		wg.Add(1)
		go func() {
			defer wg.Done()
			jobs, err := handle.LeaseOutbox(ctx, tenant, []boardsync.Key{key}, 1, "worker")
			if err != nil {
				errs <- err
				return
			}
			results <- len(jobs)
		}()
	}
	wg.Wait()
	close(results)
	close(errs)
	for err := range errs {
		t.Fatalf("lease: %v", err)
	}
	leased := 0
	for count := range results {
		leased += count
	}
	if leased != 1 {
		t.Fatalf("leased %d jobs, want exactly 1", leased)
	}

	capabilities := first.Capabilities()
	if capabilities.CrossProcessLeases {
		t.Fatal("SQLite must not declare cross-process leases")
	}
	if err := capabilities.Require(storage.CrossProcessLeases); !errors.Is(err, storage.ErrUnsupported) {
		t.Fatalf("Require(CrossProcessLeases) = %v, want ErrUnsupported", err)
	}
}

// TestDatabaseFilesArePrivate proves the database and its WAL/SHM sidecars are
// 0600. SQLite normally copies the database's mode to a sidecar; the adapter
// enforces the mode on every open and after every commit.
func TestDatabaseFilesArePrivate(t *testing.T) {
	path := filepath.Join(t.TempDir(), "private.db")
	// A database left by an older build with 0644 is tightened on open.
	if err := os.WriteFile(path, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, 0o644); err != nil {
		t.Fatal(err)
	}
	logStore, err := sqlitelogstore.OpenLog(t.Context(), sqlitelogstore.LogOptions{Path: path})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer logStore.Close()
	if _, err := logStore.Append(t.Context(), "mode-tenant", []store.Record{{
		Seq: 1, Type: "probe", Payload: []byte(`{"mode":"private"}`),
	}}, 0); err != nil {
		t.Fatalf("append: %v", err)
	}
	assertMode(t, path, 0o600)
	for _, suffix := range []string{"-wal", "-shm"} {
		sidecar := path + suffix
		for attempt := 0; attempt < 50; attempt++ {
			if _, err := os.Stat(sidecar); err == nil {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		assertMode(t, sidecar, 0o600)
	}
}

func assertMode(t *testing.T, path string, want os.FileMode) {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat %s: %v", path, err)
	}
	if got := info.Mode().Perm(); got != want {
		t.Fatalf("%s mode = %#o, want %#o", path, got, want)
	}
}

// TestApplicationIdentity proves a foreign application_id and a newer
// user_version are refused, and a new file is stamped with this adapter's
// identity and generation.
func TestApplicationIdentity(t *testing.T) {
	t.Run("fresh file is stamped", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "stamped.db")
		store, err := sqlitelogstore.OpenLog(t.Context(), sqlitelogstore.LogOptions{Path: path})
		if err != nil {
			t.Fatalf("open: %v", err)
		}
		store.Close()
		handle, err := db.Open(t.Context(), db.Options{Path: path})
		if err != nil {
			t.Fatalf("inspect: %v", err)
		}
		defer handle.Close()
		var applicationID, userVersion int64
		if err := handle.SQL().QueryRowContext(t.Context(), "PRAGMA application_id").Scan(&applicationID); err != nil {
			t.Fatal(err)
		}
		if err := handle.SQL().QueryRowContext(t.Context(), "PRAGMA user_version").Scan(&userVersion); err != nil {
			t.Fatal(err)
		}
		if applicationID != schema.ApplicationID || userVersion != schema.UserVersion {
			t.Fatalf("identity = app %#x version %d, want app %#x version %d",
				applicationID, userVersion, schema.ApplicationID, schema.UserVersion)
		}
	})
	t.Run("foreign application is refused", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "foreign.db")
		foreign, err := db.Open(t.Context(), db.Options{Path: path, ApplicationID: 0x12345678})
		if err != nil {
			t.Fatalf("create foreign: %v", err)
		}
		foreign.Close()
		if _, err := sqlitelogstore.OpenLog(t.Context(), sqlitelogstore.LogOptions{Path: path}); !errors.Is(err, db.ErrForeignDatabase) {
			t.Fatalf("foreign open = %v, want ErrForeignDatabase", err)
		}
	})
	t.Run("newer user_version is refused", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "newer.db")
		handle, err := db.Open(t.Context(), db.Options{Path: path, ApplicationID: schema.ApplicationID})
		if err != nil {
			t.Fatalf("create ours: %v", err)
		}
		if _, err := handle.SQL().ExecContext(t.Context(), fmt.Sprintf("PRAGMA user_version = %d", schema.UserVersion+1)); err != nil {
			handle.Close()
			t.Fatal(err)
		}
		handle.Close()
		if _, err := sqlitelogstore.OpenLog(t.Context(), sqlitelogstore.LogOptions{Path: path}); !errors.Is(err, db.ErrNewerDatabase) {
			t.Fatalf("newer open = %v, want ErrNewerDatabase", err)
		}
	})
}

// TestSubMillisecondBusyTimeout proves a sub-millisecond timeout is not rounded
// into the default: the driver gets busy_timeout=0 and a held write fails at
// once with the typed busy error.
func TestSubMillisecondBusyTimeout(t *testing.T) {
	path := filepath.Join(t.TempDir(), "subms.db")
	ctx := t.Context()
	holder, err := db.Open(ctx, db.Options{Path: path, BusyTimeout: time.Microsecond})
	if err != nil {
		t.Fatalf("open holder: %v", err)
	}
	defer holder.Close()
	if err := holder.Write(ctx, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, `CREATE TABLE probe (x INTEGER) STRICT`)
		return err
	}); err != nil {
		t.Fatalf("create probe: %v", err)
	}
	contender, err := db.Open(ctx, db.Options{Path: path, BusyTimeout: time.Microsecond})
	if err != nil {
		t.Fatalf("open contender: %v", err)
	}
	defer contender.Close()

	started := make(chan struct{})
	release := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- holder.Write(ctx, func(tx *sql.Tx) error {
			close(started)
			<-release
			return nil
		})
	}()
	<-started
	start := time.Now()
	err = contender.Write(ctx, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, `INSERT INTO probe (x) VALUES (1)`)
		return err
	})
	elapsed := time.Since(start)
	close(release)
	if holderErr := <-done; holderErr != nil {
		t.Fatalf("holder: %v", holderErr)
	}
	if err == nil || !db.IsBusy(err) || !errors.Is(err, storage.ErrBusy) {
		t.Fatalf("sub-ms contender = %v, want typed busy", err)
	}
	if elapsed > time.Second {
		t.Fatalf("sub-ms busy wait took %s; the timeout was rounded up", elapsed)
	}
}

// TestBusyWriteThroughLogStore proves the production append path returns the
// retryable storage error when another connection holds the write lock.
func TestBusyWriteThroughLogStore(t *testing.T) {
	path := filepath.Join(t.TempDir(), "busy-append.db")
	ctx := t.Context()
	logStore, err := sqlitelogstore.OpenLog(ctx, sqlitelogstore.LogOptions{
		Path: path, BusyTimeout: 150 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("open log: %v", err)
	}
	defer logStore.Close()
	holder, err := db.Open(ctx, db.Options{Path: path, BusyTimeout: 150 * time.Millisecond})
	if err != nil {
		t.Fatalf("open holder: %v", err)
	}
	defer holder.Close()

	started := make(chan struct{})
	release := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- holder.Write(ctx, func(tx *sql.Tx) error {
			close(started)
			<-release
			return nil
		})
	}()
	<-started
	_, err = logStore.Append(ctx, "busy-tenant", []store.Record{{
		Seq: 1, Type: "probe", Payload: []byte(`{"n":1}`),
	}}, 0)
	close(release)
	if holderErr := <-done; holderErr != nil {
		t.Fatalf("holder: %v", holderErr)
	}
	if !errors.Is(err, storage.ErrBusy) {
		t.Fatalf("busy append = %v, want storage.ErrBusy", err)
	}
}

// TestAckGuardsLease proves a settlement whose lease changed after the row read
// is refused, for the outbox and a schedule.
func TestAckGuardsLease(t *testing.T) {
	path := filepath.Join(t.TempDir(), "ack.db")
	ctx := t.Context()
	store, err := sqliteadapter.OpenSync(ctx, sqliteadapter.SyncOptions{Path: path})
	if err != nil {
		t.Fatalf("open sync: %v", err)
	}
	defer store.Close()
	tenant := "ack-tenant"
	key := boardsync.Key("slack")
	event := boardsync.BoardEvent{ID: 1, Type: boardsync.BoardMessagePosted, Thread: 100}
	message := boardsync.Message{
		ID: 100, Thread: 100, Channel: "support", Text: "root",
		Actor: "local:user:alice", ActorName: "Alice", Verified: true,
	}
	target := boardsync.ResolvedTarget{
		Key: key, Platform: "slack", Channel: "C0123", Thread: "C0123:T1",
		Kind: boardsync.TargetThread,
	}
	if _, err := store.EnqueueOutbox(ctx, tenant, key, event, message, []boardsync.ResolvedTarget{target}); err != nil {
		t.Fatalf("enqueue: %v", err)
	}
	jobs, err := store.LeaseOutbox(ctx, tenant, []boardsync.Key{key}, 1, "worker")
	if err != nil || len(jobs) != 1 {
		t.Fatalf("lease: %+v, %v", jobs, err)
	}
	// Rotate the token behind the store's back; the settlement must not land.
	raw, err := db.Open(ctx, db.Options{Path: path})
	if err != nil {
		t.Fatalf("open raw: %v", err)
	}
	defer raw.Close()
	if err := raw.Write(ctx, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, `
			UPDATE board_sync_outbox SET lease_token = 'rotated'
			WHERE tenant_id = ? AND delivery_id = ?`, tenant, jobs[0].ID)
		return err
	}); err != nil {
		t.Fatalf("rotate: %v", err)
	}
	if _, err := store.AckOutbox(ctx, tenant, jobs[0].ID, jobs[0].Lease, nil, nil); !errors.Is(err, syncstore.ErrLeaseLost) {
		t.Fatalf("ack with rotated token = %v, want ErrLeaseLost", err)
	}
}

// TestLockTargetIsProcessWide proves two SyncStore values on one file share
// the target lock, while a different file has an independent lock.
func TestLockTargetIsProcessWide(t *testing.T) {
	dir := t.TempDir()
	first, err := sqliteadapter.OpenSync(t.Context(), sqliteadapter.SyncOptions{Path: filepath.Join(dir, "one.db")})
	if err != nil {
		t.Fatalf("open first: %v", err)
	}
	defer first.Close()
	second, err := sqliteadapter.OpenSync(t.Context(), sqliteadapter.SyncOptions{Path: filepath.Join(dir, "one.db")})
	if err != nil {
		t.Fatalf("open second: %v", err)
	}
	defer second.Close()
	target := boardsync.ResolvedTarget{
		Key: "slack", Platform: "slack", Channel: "C1", Thread: "C1:T1",
		Kind: boardsync.TargetThread,
	}
	release, err := first.LockTarget(t.Context(), "t1", "slack", target)
	if err != nil {
		t.Fatalf("first lock: %v", err)
	}
	acquired := make(chan struct{})
	go func() {
		secondRelease, err := second.LockTarget(t.Context(), "t1", "slack", target)
		if err != nil {
			t.Errorf("second lock: %v", err)
			return
		}
		close(acquired)
		secondRelease()
	}()
	select {
	case <-acquired:
		t.Fatal("two store objects on one file acquired the same target lock")
	case <-time.After(100 * time.Millisecond):
	}
	release()
	select {
	case <-acquired:
	case <-time.After(time.Second):
		t.Fatal("the second lock was never acquired after release")
	}

	other, err := sqliteadapter.OpenSync(t.Context(), sqliteadapter.SyncOptions{Path: filepath.Join(dir, "two.db")})
	if err != nil {
		t.Fatalf("open other: %v", err)
	}
	defer other.Close()
	otherRelease, err := other.LockTarget(t.Context(), "t1", "slack", target)
	if err != nil {
		t.Fatalf("other file lock: %v", err)
	}
	otherRelease()
}

// TestAckScheduleGuardsLease is the schedule half of the settlement guard: a
// lease token rotated after the row read cannot be acked.
func TestAckScheduleGuardsLease(t *testing.T) {
	path := filepath.Join(t.TempDir(), "ack-schedule.db")
	ctx := t.Context()
	schedules, err := sqliteadapter.OpenAutomation(ctx, sqliteadapter.AutomationOptions{Path: path})
	if err != nil {
		t.Fatalf("open automation: %v", err)
	}
	defer schedules.Close()
	tenant := "ack-schedule-tenant"
	created, err := schedules.CreateSchedule(ctx, automation.Schedule{
		Tenant: tenant, Channel: "work", Text: "hello",
		Creator: "local:user:alice", NextRunAt: time.Now().UTC().Add(-time.Second),
	})
	if err != nil {
		t.Fatalf("create schedule: %v", err)
	}
	leased, err := schedules.LeaseSchedules(ctx, tenant, 1, "worker")
	if err != nil || len(leased) != 1 {
		t.Fatalf("lease schedule: %+v, %v", leased, err)
	}
	raw, err := db.Open(ctx, db.Options{Path: path})
	if err != nil {
		t.Fatalf("open raw: %v", err)
	}
	defer raw.Close()
	if err := raw.Write(ctx, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, `
			UPDATE board_schedules SET lease_token = 'rotated'
			WHERE tenant_id = ? AND schedule_id = ?`, tenant, created.ID)
		return err
	}); err != nil {
		t.Fatalf("rotate: %v", err)
	}
	if _, err := schedules.AckSchedule(ctx, tenant, created.ID, leased[0].Lease, automation.ScheduleResult{
		Outcome: automation.ScheduleSent, At: time.Now().UTC(),
	}); !errors.Is(err, automation.ErrLeaseLost) {
		t.Fatalf("ack with rotated token = %v, want ErrLeaseLost", err)
	}
}

// TestUniqueConstraintAttribution proves the adapter can identify the partial
// unique index that rejected a row from SQLite's column signature, and does not
// mistake a primary-key violation for it.
func TestUniqueConstraintAttribution(t *testing.T) {
	path := filepath.Join(t.TempDir(), "unique.db")
	handle, err := db.Open(t.Context(), db.Options{Path: path})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer handle.Close()
	if err := handle.Write(t.Context(), func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(t.Context(), `
			CREATE TABLE probe (id TEXT PRIMARY KEY, thread TEXT);
			CREATE UNIQUE INDEX probe_thread ON probe (thread) WHERE id IS NOT NULL`); err != nil {
			return err
		}
		_, err := tx.ExecContext(t.Context(), `INSERT INTO probe (id, thread) VALUES ('a', 't')`)
		return err
	}); err != nil {
		t.Fatalf("setup: %v", err)
	}
	_, err = handle.SQL().ExecContext(t.Context(), `INSERT INTO probe (id, thread) VALUES ('b', 't')`)
	if !db.IsUniqueConstraint(err, "probe_thread", "probe.thread") {
		t.Fatalf("unique index error = %v", err)
	}
	if db.IsUniqueConstraint(err, "another_index", "probe.id") {
		t.Fatalf("error %v was attributed to another constraint", err)
	}
	_, primaryKeyErr := handle.SQL().ExecContext(t.Context(), `INSERT INTO probe (id, thread) VALUES ('a', 'other')`)
	if db.IsUniqueConstraint(primaryKeyErr, "probe_thread", "probe.thread") {
		t.Fatalf("primary-key error %v was attributed to the thread index", primaryKeyErr)
	}
}
