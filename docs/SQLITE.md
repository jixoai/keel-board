# SQLite runbook (single-process backend)

The `sqliteadapter` packages are a first-class dialect adapter: the same domain
interfaces as `pgadapter`, an owned schema, migrations, tenant predicates,
leases, health reads and the same conformance suite. It uses
`modernc.org/sqlite` (pure Go, no cgo).

SQLite is assembled for **one process**. It deliberately declares
`CrossProcessLeases=false`; the default cluster profile refuses it with a typed
`storage.ErrUnsupported`. It is not a fallback for PostgreSQL and it never
silently downgrades.

- Adapter: `sqliteadapter` (sync, audit, automation), `sqliteadapter/logstore`
  (board log), `sqliteadapter/schema` (migrations), `sqliteadapter/db`
  (connection policy).
- Capabilities: `Durable=true`, `Migrations=true`,
  `CrossProcessLeases=false`, `ListenNotify=false`.
- Schema files: `sqliteadapter/schema/migrations/0001..0004`.

## Exact DSN forms

The board log DSN is a SQLite file. The adapter accepts these forms; `--store
sqlite` additionally accepts a plain path.

| Form | Meaning |
| --- | --- |
| `sqlite:/abs/path/board.db` | absolute file |
| `sqlite:///abs/path/board.db` | absolute file (URI spelling) |
| `sqlite:relative/board.db` | relative to the process working directory |
| `file:/abs/path/board.db` | absolute file (`file:` spelling) |
| `/abs/path/board.db` | plain path, only with explicit `--store sqlite` |

Query parameters are refused (`sqlite:/path/board.db?mode=ro` is an error). The
adapter owns the connection policy and a caller cannot weaken it. Side stores
use the same forms:

```sh
--audit-dsn sqlite:/var/lib/keel/audit.db
--sync-dsn sqlite:/var/lib/keel/sync.db
--automation-dsn sqlite:/var/lib/keel/automation.db
```

An explicitly set side-store DSN must name its scheme (`sqlite:` or `file:`); an
empty one inherits the board's backend. `--sync-schema` and
`--automation-schema` are PostgreSQL-only and are refused for SQLite.

Start a single-process server:

```sh
board serve \
  --store sqlite --profile single \
  --dsn sqlite:/var/lib/keel/board.db \
  --addr 127.0.0.1:8790
```

The default cluster profile intentionally refuses the same command:

```sh
$ board serve --store sqlite --dsn sqlite:/tmp/board.db
board: sqlite does not satisfy the cluster assembly (use --profile single for one process): storage: capability is not supported: cross_process_leases
$ echo $?
1
```

`board rebuild` is an offline single-process reader: it requires
`Durable + Migrations`, not cross-process leases, so it works on a SQLite log
without `--profile`:

```sh
board rebuild --dsn sqlite:/var/lib/keel/board.db
```

## Assembly profiles

| Profile | Requires | Intended use |
| --- | --- | --- |
| `cluster` (default) | `Durable`, `CrossProcessLeases`, `Migrations` | More than one process; PostgreSQL |
| `single` (explicit) | `Durable`, `Migrations` | Exactly one process; SQLite |

`--profile single` with PostgreSQL is allowed (one process may own a PostgreSQL
backend), but `--profile cluster` with SQLite is refused before the HTTP server
starts. Memory is selected only by an empty DSN and is a development store, not
a profile; a DSN never falls back to memory.

The Keel-side mount is a follow-up in this change. Keel's
`internal/boardintegration` still opens PostgreSQL and requires the cluster
capabilities; it does not select SQLite yet.

## Concurrency and leases

- One writer. Every mutation runs in `BEGIN IMMEDIATE` (the driver's
  `_txlock=immediate`), so a write takes the file's write lock up front.
  Concurrent goroutines in the one process serialize instead of discovering a
  conflict at commit.
- `busy_timeout=5s` (configurable with `--sqlite-busy-timeout`). A wait longer
  than that returns `SQLITE_BUSY`; the adapter reports it as a typed busy
  condition (`sqlitedb.IsBusy`) and workers retry per their policy. It is never
  reported as success.
- Readers use read-only transactions (a deferred `BEGIN`); under WAL a reader
  sees one snapshot and never blocks a writer or waits for one.
- Lease acquisition, ack, release and schedule claims are one transaction, and
  every update still compares the lease token. This is safe for concurrent
  goroutines in the single process. It is **not** claimed across processes.
- `SyncStore.LockTarget` is a process-local keyed lock. It serializes root
  creation and attachment inside the one process; it is not a database lock.
- `Wait` polls the head every 50 ms because SQLite has no `LISTEN/NOTIFY`;
  `ListenNotify=false` is honest, and no SSE client depends on push wakeups.

Do **not** open one SQLite file from more than one process. The cluster profile
prevents that assembly, but an operator can still start two `--profile single`
processes. That configuration is unsupported: leases and target locks are not
coordinated between them.

## WAL, durability, backup

Connection policy, read back from every open (`sqliteadapter/db`):

```sql
PRAGMA journal_mode = WAL;      -- readers concurrent with one writer
PRAGMA synchronous = FULL;      -- durable commit, not NORMAL
PRAGMA foreign_keys = 1;
PRAGMA busy_timeout = 5000;     -- --sqlite-busy-timeout
```

- Files: `board.db`, `board.db-wal`, `board.db-shm`. Keep all three together
  while the process runs; never delete `-wal` or `-shm` from under a live
  process.
- Online backup (preferred, consistent while the server runs):

  ```sh
  sqlite3 /var/lib/keel/board.db ".backup '/backup/board-$(date +%F).db'"
  ```

  `VACUUM INTO '/backup/board.db'` is an equivalent single-file snapshot.
- Cold copy: stop the process, then copy `board.db`; a clean shutdown
  checkpoints and removes the WAL/SHM files. If they remain, copy all three
  files together.
- Do not copy a live database with `cp` alone: a copy that omits a matching
  `-wal`/`-shm` pair is not a consistent snapshot.
- Restore: stop the process, replace `board.db` (and delete any stale `-wal`/
  `-shm` beside the old file), start once with `--profile single`.
- Durability scope: `synchronous=FULL` in WAL mode means a committed row is on
  disk when the commit returns, subject to the storage stack honouring fsync.
  This is single-node durability; there is no replication, failover or
  point-in-time recovery.

## Isolation and schema

SQLite has no row-level security. Tenant isolation is the explicit `tenant_id`
predicate on **every** statement in `sqliteadapter`; there is no database
backstop. A query that loses its predicate is a defect that SQLite cannot catch,
unlike PostgreSQL's `FORCE ROW LEVEL SECURITY`. Review every new statement for
the predicate.

Schema choices (all SQLite-native, no PostgreSQL types):

| PostgreSQL | SQLite |
| --- | --- |
| `timestamptz` | `INTEGER` microseconds since the Unix epoch, UTC |
| `jsonb` | `TEXT` JSON validated by the domain before storage |
| `bytea` | `BLOB` |
| `boolean` | `INTEGER` 0/1 with a `CHECK` |
| `bigserial` | `INTEGER PRIMARY KEY AUTOINCREMENT` |
| `text[]` | `TEXT` JSON array (`files`) |

Migrations are embedded and recorded in `board_schema_migrations`. Opening a
file applies every missing migration in name order inside one `BEGIN
IMMEDIATE`; two concurrent opens serialize and the second sees the ledger.
`OpenAudit` applies only `0004_audit.sql`, so an audit-only file contains
`board_audit` and no board tables.

## Trade-offs and residual risks

- **Single process only.** No cross-process leases, no shared target locks.
  The cluster profile fails closed. Two `--profile single` processes on one
  file are unsupported.
- **One writer.** Write throughput is the file's serialized commit rate.
  Read-heavy boards are fine; a write-heavy fan-out should use PostgreSQL.
- **Local filesystem only.** WAL requires working shared-memory/file locks.
  Do not put the file on NFS, SMB, or a container overlay that does not support
  SQLite locking correctly.
- **No RLS.** Tenant isolation is application predicates only.
- **No LISTEN/NOTIFY.** Head polling is the wakeup path; it is capped at 50 ms
  per waiter and never holds a lock.
- **No replication / PITR.** Backup is file-level (`.backup` or a cold copy).
- **PostgreSQL remains the cluster backend.** This change does not remove,
  weaken or wrap the PostgreSQL path.

## Verification evidence

Run from the `feat/sqlite-storage` worktree. Exact commands and observed
results are recorded in the change's evidence section; the required matrix is:

```sh
gofmt -l .                                   # no output
go vet ./...                                 # exit 0
go test -count=1 ./...                       # SQLite always; PostgreSQL with DSN
go test -race -count=1 ./...                 # SQLite always; PostgreSQL with DSN
KEEL_BOARD_SKIP_POSTGRES=1 CGO_ENABLED=0 go test -count=1 ./...   # SQLite-only matrix
KEEL_BOARD_TEST_DSN='postgres://...' go test -count=1 ./...       # PostgreSQL regression
go test -count=1 -run TestStorageSQLite -v ./sqliteadapter         # conformance
```

See `docs/SQLITE-EVIDENCE.md` for the run log (commands, exit codes, residual
risks).
