# SQLite storage adapter — evidence

Branch: `feat/sqlite-storage` (worktree `/tmp/keel-board-sqlite`, based on
`3d6115b`).

Environment: macOS 27.2.0 arm64, Go 1.27.4, `modernc.org/sqlite v1.63.0`,
PostgreSQL 18 on `127.0.0.1:5432` for the regression run.

## Commands and exit codes

| Command | Exit | Observed |
| --- | --- | --- |
| `gofmt -l .` | 0 | no output |
| `go vet ./...` | 0 | no output |
| `CGO_ENABLED=0 KEEL_BOARD_SKIP_POSTGRES=1 go test -count=1 ./...` | 0 | every package `ok`; PostgreSQL tests skipped explicitly |
| `CGO_ENABLED=0 KEEL_BOARD_SKIP_POSTGRES=1 go test -race -count=1 ./...` | 0 | every package `ok` |
| `go test -count=1 -run 'TestStorageSQLite\|TestSQLiteBoundary' -v ./sqliteadapter/` | 0 | `PASS` (conformance + boundary) |
| `KEEL_BOARD_TEST_DSN='postgres://kzf@127.0.0.1:5432/postgres?sslmode=disable' go test -count=1 ./...` | 0 | 22 packages `ok`, no failures (e.g. `store` 167s, `syncstore` 248s); SQLite and PostgreSQL both exercised |
| `git diff --check` | 0 | no whitespace errors |

Full logs: `/tmp/keel-sqlite-test-nopg.log`,
`/tmp/keel-sqlite-race-nopg.log`, `/tmp/keel-sqlite-test-pg.log`.

The SQLite-only job is also defined in `.github/workflows/ci.yml` (`sqlite`,
`ubuntu-latest`, `CGO_ENABLED=0`, `KEEL_BOARD_SKIP_POSTGRES=1`); the existing
self-hosted macOS job runs the full matrix with a PostgreSQL DSN.

## Conformance output (SQLite)

```
--- PASS: TestStorageSQLite/sqlite/capabilities_are_explicit
--- PASS: TestStorageSQLite/sqlite/append_log_contract
    --- PASS: .../store_handles_share_the_log
    --- PASS: .../append_load_history
    --- PASS: .../conditional_append
    --- PASS: .../idempotency
    --- PASS: .../message_thread
    --- PASS: .../idempotent_post
    --- PASS: .../concurrent_claim
    --- PASS: .../tenant_isolation
    --- PASS: .../unknown_event
    --- PASS: .../sse_cursor
    --- PASS: .../seams
--- PASS: TestStorageSQLite/sqlite/sync_lease_and_health
--- PASS: TestStorageSQLite/sqlite/automation_lease
--- PASS: TestStorageSQLite/sqlite/audit
```

The same suite runs over memory and PostgreSQL; the adapter test declares
`CrossProcessLeases=false`, and the suite asserts `Require` returns
`storage.ErrUnsupported`.

The sync and automation domain suites also run their SQLite subtests:
`go test -v -run TestLockTargetSerializesOneTarget ./syncstore` shows
`memory`, `postgres` (skipped without DSN), and `sqlite` PASS; the `withStores`
helpers in `syncstore/helpers_test.go` and `automation/store_test.go` add the
SQLite backend to every contract test in those packages.

## CLI smoke (single process, durability across restart)

Script (run from the worktree; binary built into the temp dir):

```sh
DIR=$(mktemp -d /tmp/keel-sqlite-evidence.XXXXXX)
BIN=$DIR/board; go build -o "$BIN" ./cmd/board
PORT=13757; DB="$DIR/board.db"
start() { "$BIN" serve --store sqlite --profile single --dsn "sqlite:$DB" \
  --addr 127.0.0.1:$PORT --automation-poll 50ms >"$DIR/server-$1.log" 2>&1 & PID=$!; }
start first; # wait for GET /v1/board
curl -X POST .../v1/board/messages -H 'content-type: application/json' \
  -H 'X-Board-Actor: local:user:alice' -d '{"channel":"support","text":"sqlite smoke"}'
kill -TERM $PID; wait $PID
start second; # GET /v1/board/messages?channel=support
kill -TERM $PID; wait $PID
```

Observed:

```
ready
post_id=2
server1_exit=0
ready
restart_text_present=yes
server2_exit=0
board
board.db
server-first.log
server-second.log
```

The `-wal`/`-shm` files were absent after the clean shutdown (checkpointed), and
the message posted before the restart was returned afterward.

## Cluster profile refuses SQLite (fail closed)

```
$ board serve --store sqlite --dsn sqlite:/tmp/board.db
board: sqlite does not satisfy the cluster assembly (use --profile single for one process): storage: capability is not supported: cross_process_leases
$ echo $?
1
```

The error wraps `storage.ErrUnsupported`; `errors.Is` in
`cmd/board/storeconfig_test.go` asserts both the typed error and the operator
hint. The same gate covers the audit, sync and automation adapters.

## Implemented vs deferred

Implemented:

- `sqliteadapter/db`: pure-Go SQLite connection policy (WAL,
  `synchronous=FULL`, `foreign_keys=1`, `busy_timeout`, `_txlock=immediate`),
  verification read back at open, typed `IsBusy`/`IsUnique`.
- `sqliteadapter/schema`: embedded migrations 0001–0004, ledger table,
  idempotent and concurrent open, audit-only migration.
- `sqliteadapter/logstore`: all `store` interfaces (Load/Append/History/Head/
  Wait/Request/Integrity/Tenants), transactional head compare-and-set and keyed
  idempotency.
- `sqliteadapter`: sync (`Store`, `KeyOutboxDepth`), audit (`Store`),
  automation (`Store`, `StatsReader`), tenant predicates on every statement,
  JSON/TIME/BLOB conversions, in-process `LockTarget`.
- Assembly: `--store auto|postgres|sqlite|memory`; `--profile cluster|single`;
  typed capability gate; no memory fallback when a DSN is set; schema flags
  refused for SQLite; `--sqlite-busy-timeout`; `board rebuild` on SQLite.
- Tests: conformance, migrations idempotence/concurrency, WAL/busy policy,
  typed busy timeout, reconnect durability, concurrent appends across handles,
  single-winner lease across handles, audit-only migration, boundary proof,
  profile gate. SQLite subtests added to the syncstore/automation/audit
  contract suites.
- Docs and CI: `README.md`, `docs/STORAGE.md`, `docs/SQLITE.md`, SQLite CI job.

Deferred / not claimed:

- Cross-process SQLite. `CrossProcessLeases=false`; cluster profile rejects it.
  Two `--profile single` processes on one file are unsupported. Target locks are
  process-local.
- Row-level security. SQLite has none; tenant isolation is application
  predicates only.
- LISTEN/NOTIFY. Head polling only; `ListenNotify=false`.
- Keel-side selection. Keel's `internal/boardintegration` still opens
  PostgreSQL; selecting SQLite there is a follow-up and is not claimed.
- Replication, failover, point-in-time recovery. Backups are file-level
  (`.backup` / `VACUUM INTO` / cold copy).
- PostgreSQL-only types/features (jsonb, arrays, RLS, advisory locks) are not
  emulated; the SQLite schema is native.

## Residual risks

- Write throughput is one commit at a time. A write burst longer than
  `busy_timeout` surfaces `SQLITE_BUSY`; workers retry per policy.
- The file must live on a local filesystem with working SQLite locking. Network
  filesystems are unsupported.
- A tenant predicate is the only isolation boundary; a future adapter method
  that omits it would leak rows without a database error. Review is required.
- `LockTarget` serializes only within one adapter process. A second process
  bypassing the cluster gate is an operator error, not a supported mode.
- The adapter does not claim PostgreSQL parity. The conformance and domain
  suites cover semantics, not performance or multi-node behavior.
