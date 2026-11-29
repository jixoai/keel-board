package sqliteadapter_test

import (
	"path/filepath"
	"testing"

	"github.com/jixoai/keel-board/audit"
	"github.com/jixoai/keel-board/automation"
	"github.com/jixoai/keel-board/conformance"
	"github.com/jixoai/keel-board/sqliteadapter"
	sqlitelogstore "github.com/jixoai/keel-board/sqliteadapter/logstore"
	"github.com/jixoai/keel-board/storage"
	"github.com/jixoai/keel-board/store"
	"github.com/jixoai/keel-board/syncstore"
)

// TestStorageSQLite is the SQLite adapter's opt-in to the dialect-neutral
// storage conformance suite. Every factory opens its own handle on one file, so
// the suite's "second handle" checks model a second process, not a second
// object in one pool.
func TestStorageSQLite(t *testing.T) {
	path := filepath.Join(t.TempDir(), "board.db")

	openLog := func(t *testing.T) *sqlitelogstore.LogStore {
		t.Helper()
		handle, err := sqlitelogstore.OpenLog(t.Context(), sqlitelogstore.LogOptions{Path: path})
		if err != nil {
			t.Fatalf("open sqlite log: %v", err)
		}
		t.Cleanup(handle.Close)
		return handle
	}
	openSync := func(t *testing.T) *sqliteadapter.SyncStore {
		t.Helper()
		handle, err := sqliteadapter.OpenSync(t.Context(), sqliteadapter.SyncOptions{Path: path})
		if err != nil {
			t.Fatalf("open sqlite sync: %v", err)
		}
		t.Cleanup(handle.Close)
		return handle
	}
	openAudit := func(t *testing.T) *sqliteadapter.AuditStore {
		t.Helper()
		handle, err := sqliteadapter.OpenAudit(t.Context(), sqliteadapter.AuditOptions{Path: path})
		if err != nil {
			t.Fatalf("open sqlite audit: %v", err)
		}
		t.Cleanup(handle.Close)
		return handle
	}
	openAutomation := func(t *testing.T) *sqliteadapter.Automation {
		t.Helper()
		handle, err := sqliteadapter.OpenAutomation(t.Context(), sqliteadapter.AutomationOptions{Path: path})
		if err != nil {
			t.Fatalf("open sqlite automation: %v", err)
		}
		t.Cleanup(handle.Close)
		return handle
	}

	capabilities := storage.Capabilities{
		Durable:            true,
		CrossProcessLeases: false,
		Migrations:         true,
		ListenNotify:       false,
	}
	conformance.RunStorage(t, conformance.StorageOptions{
		Name:         "sqlite",
		Store:        func(t *testing.T) store.EventStore { return openLog(t) },
		SyncStore:    func(t *testing.T) syncstore.Store { return openSync(t) },
		Audit:        func(t *testing.T) audit.Store { return openAudit(t) },
		Automation:   func(t *testing.T) automation.Store { return openAutomation(t) },
		Capabilities: &capabilities,
		Reporters: []storage.Reporter{
			(*sqlitelogstore.LogStore)(nil), (*sqliteadapter.SyncStore)(nil),
			(*sqliteadapter.AuditStore)(nil), (*sqliteadapter.Automation)(nil),
		},
	})
}
