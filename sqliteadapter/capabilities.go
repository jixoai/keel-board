package sqliteadapter

import "github.com/jixoai/keel-board/storage"

// sqliteCapabilities is what the SQLite adapters in this package guarantee.
//
// Durable: every write commits under synchronous=FULL in WAL mode.
// Migrations: the adapter owns and applies its own schema.
// CrossProcessLeases: false. SQLite is assembled for one process. Its write
// transactions are still BEGIN IMMEDIATE and every lease token is compared in
// the UPDATE, so concurrent goroutines in the single process are safe; the
// adapter does not promise that two processes sharing the file can hand out
// leases or target locks safely. A cluster assembly rejects this adapter with
// storage.ErrUnsupported instead of running with a weaker guarantee.
// ListenNotify: false. Wait polls the head; SQLite has no push notification.
var sqliteCapabilities = storage.Capabilities{
	Durable:            true,
	CrossProcessLeases: false,
	Migrations:         true,
	ListenNotify:       false,
}

func auditCapabilities() storage.Capabilities { return sqliteCapabilities }

func automationCapabilities() storage.Capabilities { return sqliteCapabilities }

// Capabilities implements storage.Reporter.
func (p *SyncStore) Capabilities() storage.Capabilities { return sqliteCapabilities }

// DeclaredCapabilities states the SQLite guarantees without opening or
// migrating a file. The assembly gate uses it to refuse a cluster profile
// before any file is created.
func DeclaredCapabilities() storage.Capabilities { return sqliteCapabilities }
