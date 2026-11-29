-- Sync's durable state. Every table carries tenant_id, and every statement the
-- adapter issues names it: SQLite has no RLS, so the predicate is the whole
-- isolation boundary. Times are microseconds since the Unix epoch; booleans are
-- 0/1; JSON is TEXT (the domain validates it before storing).
--
-- board_sync_inbox is the durable inbound queue. (tenant_id, sync_key, dedupe)
-- is unique, so a redelivered webhook is stored once. A row is pending, leased
-- until lease_until, done, or dead.
--
-- board_sync_outbox is the per-board-thread delivery lane. delivery_id is
-- deterministic, so enqueueing the same fact twice is one row. Dead rows stay
-- for an operator; cleared_at is set when a later delivery to the same target
-- succeeds.

CREATE TABLE IF NOT EXISTS board_sync_entries (
    tenant_id  TEXT    NOT NULL,
    sync_key   TEXT    NOT NULL,
    platform   TEXT    NOT NULL,
    enabled    INTEGER NOT NULL DEFAULT 1 CHECK (enabled IN (0, 1)),
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    PRIMARY KEY (tenant_id, sync_key)
) STRICT;

CREATE TABLE IF NOT EXISTS board_sync_inbox (
    seq          INTEGER PRIMARY KEY AUTOINCREMENT,
    tenant_id    TEXT    NOT NULL,
    sync_key     TEXT    NOT NULL,
    id           TEXT    NOT NULL,
    dedupe       TEXT    NOT NULL,
    lane         TEXT    NOT NULL,
    platform     TEXT    NOT NULL,
    kind         TEXT    NOT NULL,
    event        TEXT    NOT NULL,
    raw          BLOB,
    attempts     INTEGER NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    state        TEXT    NOT NULL DEFAULT 'pending'
        CHECK (state IN ('pending', 'leased', 'done', 'dead')),
    available_at INTEGER NOT NULL,
    lease_owner  TEXT    NOT NULL DEFAULT '',
    lease_token  TEXT    NOT NULL DEFAULT '',
    lease_until  INTEGER,
    last_error   TEXT    NOT NULL DEFAULT '',
    created_at   INTEGER NOT NULL,
    updated_at   INTEGER NOT NULL,
    completed_at INTEGER,
    CONSTRAINT board_sync_inbox_dedupe UNIQUE (tenant_id, sync_key, dedupe),
    CONSTRAINT board_sync_inbox_event UNIQUE (tenant_id, sync_key, id)
) STRICT;

CREATE INDEX IF NOT EXISTS board_sync_inbox_lane
    ON board_sync_inbox (tenant_id, sync_key, lane, seq)
    WHERE state IN ('pending', 'leased');

CREATE INDEX IF NOT EXISTS board_sync_inbox_available
    ON board_sync_inbox (tenant_id, sync_key, available_at)
    WHERE state = 'pending';

CREATE INDEX IF NOT EXISTS board_sync_inbox_dead
    ON board_sync_inbox (tenant_id, sync_key, seq)
    WHERE state = 'dead';

CREATE TABLE IF NOT EXISTS board_sync_threads (
    tenant_id    TEXT    NOT NULL,
    id           TEXT    NOT NULL,
    board_thread INTEGER NOT NULL CHECK (board_thread > 0),
    sync_key     TEXT    NOT NULL,
    platform     TEXT    NOT NULL,
    channel      TEXT    NOT NULL,
    thread       TEXT    NOT NULL DEFAULT '',
    subthread    TEXT    NOT NULL DEFAULT '',
    kind         TEXT    NOT NULL CHECK (kind IN ('channel', 'thread')),
    since_seq    INTEGER NOT NULL DEFAULT 0 CHECK (since_seq >= 0),
    created_at   INTEGER NOT NULL,
    updated_at   INTEGER NOT NULL,
    PRIMARY KEY (tenant_id, id),
    CONSTRAINT board_sync_threads_target UNIQUE
        (tenant_id, board_thread, sync_key, channel, thread, subthread)
) STRICT;

CREATE INDEX IF NOT EXISTS board_sync_threads_board
    ON board_sync_threads (tenant_id, board_thread);

CREATE UNIQUE INDEX IF NOT EXISTS board_sync_threads_unique_thread
    ON board_sync_threads (tenant_id, sync_key, platform, channel, thread, subthread)
    WHERE kind = 'thread';

CREATE TABLE IF NOT EXISTS board_sync_copies (
    tenant_id        TEXT    NOT NULL,
    id               TEXT    NOT NULL,
    board_message    INTEGER NOT NULL CHECK (board_message > 0),
    board_thread     INTEGER NOT NULL CHECK (board_thread > 0),
    sync_key         TEXT    NOT NULL,
    platform         TEXT    NOT NULL,
    channel          TEXT    NOT NULL,
    thread           TEXT    NOT NULL DEFAULT '',
    subthread        TEXT    NOT NULL DEFAULT '',
    kind             TEXT    NOT NULL CHECK (kind IN ('channel', 'thread')),
    external_thread  TEXT    NOT NULL,
    external_message TEXT    NOT NULL,
    files            TEXT    NOT NULL DEFAULT '[]',
    files_set        INTEGER NOT NULL DEFAULT 0 CHECK (files_set IN (0, 1)),
    created_at       INTEGER NOT NULL,
    updated_at       INTEGER NOT NULL,
    PRIMARY KEY (tenant_id, id),
    CONSTRAINT board_sync_copies_target UNIQUE
        (tenant_id, sync_key, board_message, channel, thread, subthread)
) STRICT;

CREATE INDEX IF NOT EXISTS board_sync_copies_message
    ON board_sync_copies (tenant_id, sync_key, board_message);

CREATE TABLE IF NOT EXISTS board_sync_outbox (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    tenant_id     TEXT    NOT NULL,
    delivery_id   TEXT    NOT NULL,
    lane          TEXT    NOT NULL,
    sync_key      TEXT    NOT NULL,
    event_id      INTEGER NOT NULL CHECK (event_id > 0),
    event_type    TEXT    NOT NULL,
    board_thread  INTEGER NOT NULL CHECK (board_thread > 0),
    board_message INTEGER NOT NULL CHECK (board_message > 0),
    target_key    TEXT    NOT NULL,
    target        TEXT    NOT NULL,
    event         TEXT    NOT NULL,
    message       TEXT    NOT NULL,
    attempts      INTEGER NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    state         TEXT    NOT NULL DEFAULT 'pending'
        CHECK (state IN ('pending', 'leased', 'done', 'dead')),
    available_at  INTEGER NOT NULL,
    lease_owner   TEXT    NOT NULL DEFAULT '',
    lease_token   TEXT    NOT NULL DEFAULT '',
    lease_until   INTEGER,
    last_error    TEXT    NOT NULL DEFAULT '',
    cleared_at    INTEGER,
    created_at    INTEGER NOT NULL,
    updated_at    INTEGER NOT NULL,
    completed_at  INTEGER,
    CONSTRAINT board_sync_outbox_delivery UNIQUE (tenant_id, delivery_id)
) STRICT;

CREATE INDEX IF NOT EXISTS board_sync_outbox_lane
    ON board_sync_outbox (tenant_id, lane, id)
    WHERE state IN ('pending', 'leased');

CREATE INDEX IF NOT EXISTS board_sync_outbox_available
    ON board_sync_outbox (tenant_id, available_at)
    WHERE state = 'pending';

CREATE INDEX IF NOT EXISTS board_sync_outbox_dead
    ON board_sync_outbox (tenant_id, sync_key, id)
    WHERE state = 'dead';

CREATE INDEX IF NOT EXISTS board_sync_outbox_failures
    ON board_sync_outbox (tenant_id, sync_key, target_key)
    WHERE state = 'dead' AND cleared_at IS NULL;

CREATE TABLE IF NOT EXISTS board_sync_source_cursors (
    tenant_id  TEXT    NOT NULL,
    sync_key   TEXT    NOT NULL,
    source     TEXT    NOT NULL,
    cursor     TEXT    NOT NULL,
    updated_at INTEGER NOT NULL,
    PRIMARY KEY (tenant_id, sync_key, source)
) STRICT;

CREATE TABLE IF NOT EXISTS board_sync_bridge_nonces (
    tenant_id  TEXT    NOT NULL,
    sync_key   TEXT    NOT NULL,
    nonce      TEXT    NOT NULL,
    seen_at    INTEGER NOT NULL,
    expires_at INTEGER NOT NULL,
    PRIMARY KEY (tenant_id, sync_key, nonce)
) STRICT;

CREATE INDEX IF NOT EXISTS board_sync_bridge_nonces_expiry
    ON board_sync_bridge_nonces (expires_at);
