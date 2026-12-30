package conformance_test

import (
	"path/filepath"
	"testing"

	"github.com/jixoai/keel-board/conformance"
	sqlitelogstore "github.com/jixoai/keel-board/sqliteadapter/logstore"
	"github.com/jixoai/keel-board/store"
)

// TestMemory runs the conformance suite over the in-memory log.
func TestMemory(t *testing.T) {
	memory := store.NewMemory()
	conformance.Run(t, conformance.Options{
		Name:  "memory",
		Store: func(*testing.T) store.EventStore { return memory },
	})
}

// TestSQLite runs the same suite over SQLite (the only durable backend after
// the PostgreSQL removal): every handle the suite asks for opens the same file
// again, modelling a process restart on a durable log.
func TestSQLite(t *testing.T) {
	path := filepath.Join(t.TempDir(), "board.db")
	conformance.Run(t, conformance.Options{
		Name: "sqlite",
		Store: func(t *testing.T) store.EventStore {
			t.Helper()
			handle, err := sqlitelogstore.OpenLog(t.Context(), sqlitelogstore.LogOptions{Path: path})
			if err != nil {
				t.Fatalf("opening SQLite store: %v", err)
			}
			t.Cleanup(handle.Close)
			return handle
		},
	})
}
