package store_test

import (
	"fmt"
	"path/filepath"
	"sync/atomic"
	"testing"

	sqlitelogstore "github.com/jixoai/keel-board/sqliteadapter/logstore"
	"github.com/jixoai/keel-board/store"
)

var sqliteContractSeq atomic.Uint64

// TestSQLiteContract runs the store contract against SQLite, the only durable
// backend. Each subtest opens its own file (a fresh durable log, like the
// PostgreSQL contract test's per-test schema).
func TestSQLiteContract(t *testing.T) {
	storeContract(t, func(t *testing.T) store.EventStore {
		t.Helper()
		path := filepath.Join(t.TempDir(), fmt.Sprintf("board-%d.db", sqliteContractSeq.Add(1)))
		handle, err := sqlitelogstore.OpenLog(t.Context(), sqlitelogstore.LogOptions{Path: path})
		if err != nil {
			t.Fatalf("opening SQLite store: %v", err)
		}
		t.Cleanup(handle.Close)
		return handle
	})
}
