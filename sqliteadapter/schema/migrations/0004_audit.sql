-- Operational audit rows: bounded facts about sync webhooks, dead letters,
-- retries, and bridge failures. A row never holds a raw body, a message body, a
-- token, or a secret. Tenant isolation is the explicit tenant_id predicate on
-- every statement; SQLite has no RLS and no bypass, so a query that loses its
-- predicate must be fixed, not excused.

CREATE TABLE IF NOT EXISTS board_audit (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    tenant_id   TEXT    NOT NULL,
    "at"        INTEGER NOT NULL,
    kind        TEXT    NOT NULL,
    "key"       TEXT    NOT NULL DEFAULT '',
    platform    TEXT    NOT NULL DEFAULT '',
    target      TEXT    NOT NULL DEFAULT '',
    delivery_id TEXT    NOT NULL DEFAULT '',
    status      TEXT    NOT NULL DEFAULT '',
    attempts    INTEGER NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    detail      TEXT    NOT NULL DEFAULT '{}'
) STRICT;

CREATE INDEX IF NOT EXISTS board_audit_tenant_at
    ON board_audit (tenant_id, "at" DESC, id DESC);
