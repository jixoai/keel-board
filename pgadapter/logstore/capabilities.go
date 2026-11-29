package pglogstore

import "github.com/jixoai/keel-board/storage"

// logCapabilitiesValue is the log's guarantee set: durable, shared between
// processes, with an adapter-owned schema. Wait polls the head instead of
// using LISTEN/NOTIFY.
var logCapabilitiesValue = storage.Capabilities{
	Durable:            true,
	CrossProcessLeases: true,
	Migrations:         true,
	ListenNotify:       false,
}

// Capabilities implements storage.Reporter.
func (p *LogStore) Capabilities() storage.Capabilities { return logCapabilitiesValue }

// DeclaredCapabilities states the log's guarantees without opening a database.
func DeclaredCapabilities() storage.Capabilities { return logCapabilitiesValue }
