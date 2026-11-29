package sqliteadapter_test

import (
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/jixoai/keel-board/sqliteadapter"
	db "github.com/jixoai/keel-board/sqliteadapter/db"
	sqlitelogstore "github.com/jixoai/keel-board/sqliteadapter/logstore"
	"github.com/jixoai/keel-board/sqliteadapter/schema"
	"github.com/jixoai/keel-board/storage"
	"github.com/jixoai/keel-board/store"
	boardsync "github.com/jixoai/keel-board/sync"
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
