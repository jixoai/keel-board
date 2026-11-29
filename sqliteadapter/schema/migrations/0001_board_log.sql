-- The board log, one row per event. A SQLite schema has no row-level security:
-- tenant isolation is the explicit tenant_id predicate on every statement,
-- which the adapter never omits. board_heads is the log's head and fencing
-- version. board_requests is the answer a keyed append's retry gets.

CREATE TABLE IF NOT EXISTS board_heads (
    tenant_id TEXT    PRIMARY KEY,
    seq       INTEGER NOT NULL DEFAULT 0 CHECK (seq >= 0),
    version   INTEGER NOT NULL DEFAULT 0 CHECK (version >= 0)
) STRICT;

CREATE TABLE IF NOT EXISTS board_events (
    tenant_id   TEXT    NOT NULL,
    seq         INTEGER NOT NULL CHECK (seq > 0),
    channel     TEXT,
    kind        TEXT    NOT NULL,
    payload     TEXT    NOT NULL,
    request_key TEXT,
    digest      TEXT,
    created_at  INTEGER NOT NULL,
    PRIMARY KEY (tenant_id, seq)
) STRICT;

CREATE UNIQUE INDEX IF NOT EXISTS board_events_request_key
    ON board_events (tenant_id, request_key)
    WHERE request_key IS NOT NULL;

CREATE INDEX IF NOT EXISTS board_events_channel
    ON board_events (tenant_id, channel, seq);

CREATE INDEX IF NOT EXISTS board_events_kind
    ON board_events (tenant_id, kind, seq);

CREATE INDEX IF NOT EXISTS board_events_created_at
    ON board_events (tenant_id, created_at);

CREATE TABLE IF NOT EXISTS board_requests (
    tenant_id   TEXT NOT NULL,
    request_key TEXT NOT NULL,
    digest      TEXT NOT NULL,
    result      TEXT NOT NULL,
    PRIMARY KEY (tenant_id, request_key)
) STRICT;
