-- Board automation: watchers and schedules. Both are durable consumers of the
-- board log. Tenant isolation is the explicit tenant_id predicate on every
-- statement; SQLite has no RLS.
--
-- board_watchers is the deployment-time declaration. channel is a channel or a
-- channel subtree; filter narrows the events the watcher sees; action names a
-- registered action and its bounded parameters. cursor_seq is the last board
-- sequence the planner evaluated; cursor_set separates "evaluated through 0"
-- from "never evaluated".
--
-- board_watch_deliveries is the durable delivery queue. (tenant_id,
-- watcher_id, event_seq) is the delivery identity, so planning the same event
-- twice inserts one row. Only the oldest pending row of a watcher is offered
-- at a time.
--
-- board_schedules is a persisted send plan. status is pending, disabled, done,
-- canceled, or dead.

CREATE TABLE IF NOT EXISTS board_watchers (
    tenant_id  TEXT    NOT NULL,
    watcher_id TEXT    NOT NULL,
    channel    TEXT    NOT NULL,
    filter     TEXT    NOT NULL DEFAULT '{}',
    action     TEXT    NOT NULL,
    bot_id     TEXT    NOT NULL DEFAULT '',
    enabled    INTEGER NOT NULL DEFAULT 1 CHECK (enabled IN (0, 1)),
    cursor_seq INTEGER NOT NULL DEFAULT 0 CHECK (cursor_seq >= 0),
    cursor_set INTEGER NOT NULL DEFAULT 0 CHECK (cursor_set IN (0, 1)),
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    PRIMARY KEY (tenant_id, watcher_id)
) STRICT;

CREATE TABLE IF NOT EXISTS board_watch_deliveries (
    tenant_id    TEXT    NOT NULL,
    watcher_id   TEXT    NOT NULL,
    event_seq    INTEGER NOT NULL CHECK (event_seq > 0),
    state        TEXT    NOT NULL DEFAULT 'pending'
        CHECK (state IN ('pending', 'leased', 'done', 'dead')),
    attempts     INTEGER NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    next_at      INTEGER NOT NULL,
    lease_owner  TEXT    NOT NULL DEFAULT '',
    lease_token  TEXT    NOT NULL DEFAULT '',
    lease_until  INTEGER,
    last_error   TEXT    NOT NULL DEFAULT '',
    created_at   INTEGER NOT NULL,
    updated_at   INTEGER NOT NULL,
    completed_at INTEGER,
    PRIMARY KEY (tenant_id, watcher_id, event_seq)
) STRICT;

CREATE INDEX IF NOT EXISTS board_watch_deliveries_due
    ON board_watch_deliveries (tenant_id, next_at)
    WHERE state = 'pending';

CREATE INDEX IF NOT EXISTS board_watch_deliveries_lane
    ON board_watch_deliveries (tenant_id, watcher_id, event_seq)
    WHERE state IN ('pending', 'leased');

CREATE INDEX IF NOT EXISTS board_watch_deliveries_dead
    ON board_watch_deliveries (tenant_id, watcher_id, event_seq)
    WHERE state = 'dead';

CREATE TABLE IF NOT EXISTS board_schedules (
    tenant_id       TEXT    NOT NULL,
    schedule_id     TEXT    NOT NULL,
    channel         TEXT    NOT NULL,
    re              INTEGER,
    message_text    TEXT    NOT NULL,
    labels          TEXT    NOT NULL DEFAULT '{}',
    creator_actor   TEXT    NOT NULL,
    creator_kind    TEXT    NOT NULL DEFAULT '',
    creator_via     TEXT,
    creation_key    TEXT    NOT NULL DEFAULT '',
    creation_digest TEXT    NOT NULL DEFAULT '',
    next_run_at     INTEGER NOT NULL,
    every_seconds   INTEGER CHECK (every_seconds IS NULL OR every_seconds > 0),
    until_at        INTEGER,
    times           INTEGER CHECK (times IS NULL OR times > 0),
    sent            INTEGER NOT NULL DEFAULT 0 CHECK (sent >= 0),
    status          TEXT    NOT NULL DEFAULT 'pending'
        CHECK (status IN ('pending', 'disabled', 'done', 'canceled', 'dead')),
    attempts        INTEGER NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    last_error      TEXT    NOT NULL DEFAULT '',
    cancel_reason   TEXT    NOT NULL DEFAULT '',
    lease_owner     TEXT    NOT NULL DEFAULT '',
    lease_token     TEXT    NOT NULL DEFAULT '',
    lease_until     INTEGER,
    created_at      INTEGER NOT NULL,
    updated_at      INTEGER NOT NULL,
    completed_at    INTEGER,
    PRIMARY KEY (tenant_id, schedule_id)
) STRICT;

CREATE INDEX IF NOT EXISTS board_schedules_due
    ON board_schedules (tenant_id, next_run_at)
    WHERE status = 'pending';

CREATE INDEX IF NOT EXISTS board_schedules_tenant
    ON board_schedules (tenant_id, status, next_run_at);

CREATE UNIQUE INDEX IF NOT EXISTS board_schedules_creation
    ON board_schedules (tenant_id, creation_key)
    WHERE creation_key <> '';
