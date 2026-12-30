package log

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	sqlitedb "github.com/jixoai/keel-board/sqliteadapter/db"
	sqlitelogstore "github.com/jixoai/keel-board/sqliteadapter/logstore"
	"github.com/jixoai/keel-board/store"
)

// openSQLiteTestStore opens a fresh SQLite log file for one test. The
// projection tests run on SQLite, the only durable backend after the
// PostgreSQL removal.
func openSQLiteTestStore(t *testing.T) *sqlitelogstore.LogStore {
	t.Helper()
	return openSQLiteTestStoreAt(t, filepath.Join(t.TempDir(), "board.db"))
}

// openSQLiteTestStoreAt opens one SQLite log file; calling it twice on the
// same path gives two handles to the same durable log.
func openSQLiteTestStoreAt(t *testing.T, path string) *sqlitelogstore.LogStore {
	t.Helper()
	handle, err := sqlitelogstore.OpenLog(t.Context(), sqlitelogstore.LogOptions{Path: path})
	if err != nil {
		t.Fatalf("opening SQLite store: %v", err)
	}
	t.Cleanup(handle.Close)
	return handle
}

// openSQLiteTestFile opens the same file twice so a test can tamper with the
// stored rows through a second handle, as an operator or bug might.
func openSQLiteTestFile(t *testing.T, path string) *sqlitedb.DB {
	t.Helper()
	handle, err := sqlitedb.Open(t.Context(), sqlitedb.Options{Path: path})
	if err != nil {
		t.Fatalf("opening SQLite file: %v", err)
	}
	t.Cleanup(func() { _ = handle.Close() })
	return handle
}

// tamperSQLite executes one statement directly on the SQLite file.
func tamperSQLite(t *testing.T, db *sqlitedb.DB, statement string, args ...any) {
	t.Helper()
	if err := db.Write(t.Context(), func(tx *sql.Tx) error {
		_, err := tx.ExecContext(t.Context(), statement, args...)
		return err
	}); err != nil {
		t.Fatalf("tampering: %v", err)
	}
}

// appendProjectionMessage appends one message through the board.// appendProjectionMessage appends one message through the board.
func appendProjectionMessage(t *testing.T, board *Board, tenant, text string) uint64 {
	t.Helper()
	var id uint64
	err := board.Update(context.Background(), tenant, UpdateOptions{}, func(tx *Tx) error {
		id = tx.NextID(0)
		tx.Emit(EventMessagePosted, &MessagePostedPayload{
			ID: id, Channel: "work", Text: text, Thread: ThreadKey(id),
			By: projectionAuthor, Labels: map[string]string{},
		})
		tx.RecordResult(id)
		return nil
	})
	if err != nil {
		t.Fatalf("append %q: %v", text, err)
	}
	return id
}

func TestSQLiteProjectionCheckAndRebuild(t *testing.T) {
	path := filepath.Join(t.TempDir(), "board.db")
	events := openSQLiteTestStoreAt(t, path)
	board := newProjectionBoard(events)
	root, _ := seedProjection(t, board, "default")
	before := recordCount(t, events, "default")

	report, err := board.CheckProjection(t.Context(), "default")
	if err != nil {
		t.Fatalf("check: %v", err)
	}
	if !report.Consistent {
		t.Fatalf("a PostgreSQL projection should be consistent: %+v", report)
	}
	corruptProjection(t, board, "default", root)
	drifted, err := board.CheckProjection(t.Context(), "default")
	if err != nil || drifted.Consistent || drifted.Digest == drifted.ReplayDigest {
		t.Fatalf("drift: %+v, %v", drifted, err)
	}
	rebuilt, err := board.Rebuild(t.Context(), "default")
	if err != nil {
		t.Fatalf("rebuild: %v", err)
	}
	if !rebuilt.Consistent || rebuilt.Digest != report.Digest {
		t.Fatalf("rebuild: %+v, want the original digest %s", rebuilt, report.Digest)
	}
	if messageText(t, board, "default", root) != "root" {
		t.Fatalf("the rebuilt text isn't the log's")
	}
	if after := recordCount(t, events, "default"); after != before {
		t.Fatalf("a rebuild changed the log: %d -> %d", before, after)
	}
}

func TestSQLiteProjectionLagAndRebuild(t *testing.T) {
	path := filepath.Join(t.TempDir(), "board.db")
	events := openSQLiteTestStoreAt(t, path)
	board := newProjectionBoard(events)
	root, reply := seedProjection(t, board, "default")
	records, err := events.Load(t.Context(), "default")
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	through := records[0].Seq
	lagProjection(t, board, "default", through)

	report, err := board.CheckProjection(t.Context(), "default")
	if err != nil {
		t.Fatalf("check: %v", err)
	}
	if report.Consistent || !hasProblem(report, "lags") {
		t.Fatalf("lag: %+v", report)
	}
	if report.ProjectionHead != through || report.LogHead != uint64(len(records)) {
		t.Fatalf("watermarks: %+v", report)
	}
	if report.Digest != report.ReplayDigest {
		t.Fatalf("a lagging prefix should match its own replay: %+v", report)
	}
	if _, err := board.Rebuild(t.Context(), "default"); err != nil {
		t.Fatalf("rebuild: %v", err)
	}
	if text := messageText(t, board, "default", root); text != "root" {
		t.Fatalf("root text after rebuild: %q", text)
	}
	if text := messageText(t, board, "default", reply); text != "reply" {
		t.Fatalf("reply text after rebuild: %q", text)
	}
}

func TestSQLiteInconsistentHeadRejectsWrites(t *testing.T) {
	path := filepath.Join(t.TempDir(), "board.db")
	events := openSQLiteTestStoreAt(t, path)
	conn := openSQLiteTestFile(t, path)
	board := newProjectionBoard(events)
	message := appendProjectionMessage(t, board, "default", "one")
	corruptProjection(t, board, "default", message)

	// Move the head row without an event: the store must refuse to extend the
	// log.
	tamperSQLite(t, conn, `UPDATE board_heads SET seq = seq + 1 WHERE tenant_id = ?1`, "default")
	err := board.Update(t.Context(), "default", UpdateOptions{}, func(tx *Tx) error {
		id := tx.NextID(0)
		tx.Emit(EventMessagePosted, &MessagePostedPayload{
			ID: id, Channel: "work", Text: "refused", Thread: ThreadKey(id),
			By: projectionAuthor, Labels: map[string]string{},
		})
		return nil
	})
	if !errors.Is(err, store.ErrLogInconsistent) {
		t.Fatalf("a write over a mismatched head: %v", err)
	}
	if got := recordCount(t, events, "default"); got != 1 {
		t.Fatalf("a refused write appended: %d events", got)
	}
	report, err := board.CheckProjection(t.Context(), "default")
	if err != nil {
		t.Fatalf("check: %v", err)
	}
	if report.Consistent || !hasProblem(report, "head row") {
		t.Fatalf("the check should name the head mismatch: %+v", report)
	}
	// A replay can't repair a broken head row; the rebuild refuses to swap in
	// a projection that omits the event the head names.
	if _, err := board.Rebuild(t.Context(), "default"); !errors.Is(err, store.ErrLogInconsistent) {
		t.Fatalf("rebuild over a mismatched head: %v", err)
	}
	if text := messageText(t, board, "default", message); text != "corrupted" {
		t.Fatalf("the refused rebuild replaced the cache: %q", text)
	}

	// Restoring the head makes a rebuild work again, and it repairs the
	// deliberately corrupted cache.
	tamperSQLite(t, conn, `UPDATE board_heads SET seq = 1 WHERE tenant_id = ?1`, "default")
	rebuilt, err := board.Rebuild(t.Context(), "default")
	if err != nil || !rebuilt.Consistent {
		t.Fatalf("rebuild after restore: %+v, %v", rebuilt, err)
	}
	if text := messageText(t, board, "default", message); text != "one" {
		t.Fatalf("the repaired cache is %q", text)
	}
	appendProjectionMessage(t, board, "default", "two")
	if got := recordCount(t, events, "default"); got != 2 {
		t.Fatalf("the log after restore: %d events", got)
	}
}

func TestSQLiteMissingTailRejectsWrites(t *testing.T) {
	path := filepath.Join(t.TempDir(), "board.db")
	events := openSQLiteTestStoreAt(t, path)
	conn := openSQLiteTestFile(t, path)
	board := newProjectionBoard(events)
	message := appendProjectionMessage(t, board, "default", "one")
	appendProjectionMessage(t, board, "default", "two")
	corruptProjection(t, board, "default", message)

	// Remove the newest event; the head row now names a seq the log lacks.
	tamperSQLite(t, conn, `DELETE FROM board_events WHERE tenant_id = ?1 AND seq = 2`, "default")
	err := board.Update(t.Context(), "default", UpdateOptions{}, func(tx *Tx) error {
		id := tx.NextID(0)
		tx.Emit(EventMessagePosted, &MessagePostedPayload{
			ID: id, Channel: "work", Text: "refused", Thread: ThreadKey(id),
			By: projectionAuthor, Labels: map[string]string{},
		})
		return nil
	})
	if !errors.Is(err, store.ErrLogInconsistent) {
		t.Fatalf("a write past a missing tail: %v", err)
	}
	report, err := board.CheckProjection(t.Context(), "default")
	if err != nil {
		t.Fatalf("check: %v", err)
	}
	if report.Consistent || !hasProblem(report, "head row") {
		t.Fatalf("the check should name the missing tail: %+v", report)
	}
	if _, err := board.Rebuild(t.Context(), "default"); !errors.Is(err, store.ErrLogInconsistent) {
		t.Fatalf("rebuild over a missing tail: %v", err)
	}
	if text := messageText(t, board, "default", message); text != "corrupted" {
		t.Fatalf("the refused rebuild replaced the cache: %q", text)
	}
}

func TestSQLiteIntegrityDirections(t *testing.T) {
	path := filepath.Join(t.TempDir(), "board.db")
	events := openSQLiteTestStoreAt(t, path)
	conn := openSQLiteTestFile(t, path)
	board := newProjectionBoard(events)

	for _, tc := range []struct {
		tenant string
		tamper string
	}{
		{"behind", `UPDATE board_heads SET seq = 0 WHERE tenant_id = $1`},
		{"missing", `DELETE FROM board_heads WHERE tenant_id = $1`},
	} {
		t.Run(tc.tenant, func(t *testing.T) {
			message := appendProjectionMessage(t, board, tc.tenant, "one")
			tamperSQLite(t, conn, strings.ReplaceAll(tc.tamper, "$1", "?1"), tc.tenant)
			integrity, err := events.Integrity(t.Context(), tc.tenant)
			if err != nil {
				t.Fatalf("integrity: %v", err)
			}
			if integrity.Head != 0 || integrity.MaxSeq != 1 || integrity.Consistent() {
				t.Fatalf("integrity after %s: %+v", tc.tenant, integrity)
			}
			report, err := board.CheckProjection(t.Context(), tc.tenant)
			if err != nil {
				t.Fatalf("check: %v", err)
			}
			if report.Consistent || !hasProblem(report, "head row") {
				t.Fatalf("the check should name the %s head: %+v", tc.tenant, report)
			}
			err = board.Update(t.Context(), tc.tenant, UpdateOptions{}, func(tx *Tx) error {
				id := tx.NextID(0)
				tx.Emit(EventMessagePosted, &MessagePostedPayload{
					ID: id, Channel: "work", Text: "refused", Thread: ThreadKey(id),
					By: projectionAuthor, Labels: map[string]string{},
				})
				return nil
			})
			if !errors.Is(err, store.ErrLogInconsistent) {
				t.Fatalf("a write with a %s head: %v", tc.tenant, err)
			}
			if text := messageText(t, board, tc.tenant, message); text != "one" {
				t.Fatalf("the cache changed after a refused write: %q", text)
			}
		})
	}
}

func TestSQLiteRebuildSurvivesACanceledLoad(t *testing.T) {
	path := filepath.Join(t.TempDir(), "board.db")
	events := openSQLiteTestStoreAt(t, path)
	board := newProjectionBoard(events)
	root, _ := seedProjection(t, board, "default")
	corruptProjection(t, board, "default", root)

	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := board.Rebuild(canceled, "default"); err == nil {
		t.Fatal("a canceled load should fail the rebuild")
	}
	if text := messageText(t, board, "default", root); text != "corrupted" {
		t.Fatalf("a canceled rebuild replaced the cache: %q", text)
	}
	rebuilt, err := board.Rebuild(t.Context(), "default")
	if err != nil {
		t.Fatalf("retry: %v", err)
	}
	if !rebuilt.Consistent || messageText(t, board, "default", root) != "root" {
		t.Fatalf("the retry didn't rebuild: %+v", rebuilt)
	}
}

func TestSQLiteRebuildWithConcurrentWrites(t *testing.T) {
	path := filepath.Join(t.TempDir(), "board.db")
	writerStore := openSQLiteTestStoreAt(t, path)
	rebuilderStore := openSQLiteTestStoreAt(t, path)
	writer := newProjectionBoard(writerStore)
	rebuilder := newProjectionBoard(rebuilderStore)

	const writes = 20
	errs := make(chan error, 1)
	var wait sync.WaitGroup
	wait.Add(1)
	go func() {
		defer wait.Done()
		for i := 0; i < writes; i++ {
			var id uint64
			err := writer.Update(context.Background(), "default", UpdateOptions{}, func(tx *Tx) error {
				id = tx.NextID(0)
				tx.Emit(EventMessagePosted, &MessagePostedPayload{
					ID: id, Channel: "work", Text: fmt.Sprintf("concurrent %d", i), Thread: ThreadKey(id),
					By: projectionAuthor, Labels: map[string]string{},
				})
				tx.RecordResult(id)
				return nil
			})
			if err != nil {
				select {
				case errs <- err:
				default:
				}
				return
			}
		}
	}()
	for i := 0; i < 5; i++ {
		if _, err := rebuilder.Rebuild(context.Background(), "default"); err != nil {
			t.Fatalf("rebuild: %v", err)
		}
	}
	wait.Wait()
	select {
	case err := <-errs:
		t.Fatalf("concurrent write: %v", err)
	default:
	}

	// A final rebuild reads the whole log; no concurrent write is lost.
	report, err := rebuilder.Rebuild(context.Background(), "default")
	if err != nil {
		t.Fatalf("final rebuild: %v", err)
	}
	if !report.Consistent {
		t.Fatalf("final rebuild: %+v", report)
	}
	if got := recordCount(t, writerStore, "default"); got != writes {
		t.Fatalf("expected %d events, got %d", writes, got)
	}
	if head, err := rebuilder.Head("default"); err != nil || head != writes {
		t.Fatalf("rebuilt head = %d, %v, want %d", head, err, writes)
	}
}

func TestSQLiteRebuildIsTenantScoped(t *testing.T) {
	path := filepath.Join(t.TempDir(), "board.db")
	events := openSQLiteTestStoreAt(t, path)
	board := newProjectionBoard(events)
	rootA, _ := seedProjection(t, board, "a")
	seedProjection(t, board, "b")

	beforeB, err := board.CheckProjection(t.Context(), "b")
	if err != nil || !beforeB.Consistent {
		t.Fatalf("check b: %+v, %v", beforeB, err)
	}
	corruptProjection(t, board, "a", rootA)
	if _, err := board.Rebuild(t.Context(), "a"); err != nil {
		t.Fatalf("rebuild a: %v", err)
	}
	afterB, err := board.CheckProjection(t.Context(), "b")
	if err != nil || !afterB.Consistent || afterB.Digest != beforeB.Digest {
		t.Fatalf("tenant b changed by tenant a's rebuild: %+v, %v", afterB, err)
	}
}
