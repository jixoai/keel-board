package sqlitelogstore

import "github.com/jixoai/keel-board/storage"

// logCapabilities is what the SQLite log guarantees. Appends are durable and
// the adapter owns its schema. CrossProcessLeases is false: SQLite is assembled
// for one process, so a cluster assembly must reject it rather than assume the
// file's locking is a shared lease service. Wait polls the head (SQLite has no
// LISTEN/NOTIFY), so ListenNotify stays false.
var logCapabilitiesValue = storage.Capabilities{
	Durable:            true,
	CrossProcessLeases: false,
	Migrations:         true,
	ListenNotify:       false,
}

func logCapabilities() storage.Capabilities { return logCapabilitiesValue }

// DeclaredCapabilities states the SQLite log's guarantees without opening or
// migrating a file.
func DeclaredCapabilities() storage.Capabilities { return logCapabilities() }
