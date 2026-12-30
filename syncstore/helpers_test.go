package syncstore_test

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/jixoai/keel-board/sqliteadapter"
	boardsync "github.com/jixoai/keel-board/sync"
	"github.com/jixoai/keel-board/syncstore"
)

// testConfig is the low-latency policy contract tests use: a failed attempt is
// due immediately unless a test asks for a backoff.
func testConfig() syncstore.Config {
	return syncstore.Config{
		InboundRetry:  boardsync.RetryPolicy{MaxAttempts: 3, BaseDelay: 0, MaxDelay: 0, Jitter: 0},
		OutboundRetry: boardsync.RetryPolicy{MaxAttempts: 3, BaseDelay: 0, MaxDelay: 0, Jitter: 0},
		LeaseTTL:      time.Minute,
	}
}

// withStores runs fn against an in-memory store and the SQLite store (the only
// durable backend). SQLite declares no cross-process leases, so its assembly is
// one process; a fresh file per test is the whole backend.
func withStores(t *testing.T, cfg syncstore.Config, fn func(t *testing.T, store syncstore.Store)) {
	t.Helper()
	t.Run("memory", func(t *testing.T) {
		memory, err := syncstore.NewMemory(cfg)
		if err != nil {
			t.Fatalf("new memory store: %v", err)
		}
		fn(t, memory)
	})
	t.Run("sqlite", func(t *testing.T) {
		sqliteStore, err := sqliteadapter.OpenSync(t.Context(), sqliteadapter.SyncOptions{
			Path: filepath.Join(t.TempDir(), "sync.db"), Config: cfg,
		})
		if err != nil {
			t.Fatalf("opening SQLite sync store: %v", err)
		}
		t.Cleanup(sqliteStore.Close)
		fn(t, sqliteStore)
	})
}

func testEvent(id, thread string) boardsync.Event {
	return boardsync.Event{
		ID: id, Key: "slack", Platform: "slack",
		Kind: boardsync.KindMessage, Type: boardsync.TypeMessage,
		Channel: "C0123", Thread: thread, Message: id,
		Text:   "hello " + id,
		Author: boardsync.Author{ID: "slack:user:U1", Handle: "ada", Name: "Ada"},
	}
}

func testRecord(id, thread string) boardsync.Record {
	return boardsync.Record{
		Dedupe: "dedupe-" + id,
		Event:  testEvent(id, thread),
	}
}

func boardMessage(id, thread uint64, text string) boardsync.Message {
	return boardsync.Message{
		ID: id, Thread: thread, Channel: "support", Text: text,
		Actor: "slack:user:U1", ActorName: "Ada", Verified: true,
	}
}

func threadTarget(channel, thread string) boardsync.ResolvedTarget {
	return boardsync.ResolvedTarget{
		Key: "slack", Platform: "slack", Channel: channel, Thread: thread,
		Kind: boardsync.TargetThread,
	}
}

func channelTarget(channel string) boardsync.ResolvedTarget {
	return boardsync.ResolvedTarget{
		Key: "slack", Platform: "slack", Channel: channel, Kind: boardsync.TargetChannel,
	}
}

func seedEntry(t *testing.T, store syncstore.Store, tenant string, key boardsync.Key, enabled bool) {
	t.Helper()
	entry := syncstore.Entry{Tenant: tenant, Key: key, Platform: "slack", Enabled: enabled}
	if _, err := store.UpsertEntry(t.Context(), entry); err != nil {
		t.Fatalf("seed entry: %v", err)
	}
}
