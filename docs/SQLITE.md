# SQLite runbook (single-process backend)

The `sqliteadapter` packages are a first-class dialect adapter: the same domain
interfaces as `pgadapter`, an owned schema, migrations, tenant predicates,
leases, health reads and the same conformance suite. It uses
`github.com/liustack/sqlite` v0.6.1 (cgo-free, builds with `CGO_ENABLED=0`).
It does **not** claim PostgreSQL parity: cross-process behavior, row-level
security, push wakeups and performance are deliberately different and are
documented below.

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
| `SQLITE:/abs/path/board.db` | absolute file (the scheme is case-insensitive) |
| `sqlite:relative/board.db` | relative to the process working directory |
| `file:/abs/path/board.db` | absolute file (`file:` spelling) |
| `/abs/path/board.db` | plain path, only with explicit `--store sqlite` |

URL-style `://`, fragments (`#`), and query parameters are refused
(`sqlite:///path/board.db`, `sqlite:/path/board.db#frag`, and
`sqlite:/path/board.db?mode=ro` are errors). The adapter owns the connection
policy, file mode and identity, and a caller cannot weaken them. A relative path
is resolved to an absolute path before the driver opens it. Side stores use the
same forms:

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
backend), but `--profile cluster` with SQLite is refused before the adapter is
opened: no database file is created and no migration is applied. Memory is not a
profile. It requires the explicit `--dev` flag, cannot be combined with a DSN,
and a DSN never falls back to memory.

The Keel-side mount is a follow-up in this change. Keel's
`internal/boardintegration` still opens PostgreSQL and requires the cluster
capabilities; it does not select SQLite yet.

## Concurrency and leases

- One writer. Every mutation runs in `BEGIN IMMEDIATE` (the driver's
  `_txlock=immediate`), so a write takes the file's write lock up front.
  Concurrent goroutines in the one process serialize instead of discovering a
  conflict at commit.
- `busy_timeout=5s` (configurable with `--sqlite-busy-timeout`). A wait longer
  than that returns `SQLITE_BUSY`; the adapter wraps it in `storage.ErrBusy`,
  the HTTP layer maps it to 503 `unavailable`, and sync/automation workers retry
  it per their policy. It is never reported as success. A sub-millisecond
  timeout is passed through as `busy_timeout=0`, not rounded up to the default.
- Readers use read-only transactions (a deferred `BEGIN`); under WAL a reader
  sees one snapshot and never blocks a writer or waits for one.
- Lease acquisition, ack, release and schedule claims are one transaction, and
  every settlement UPDATE repeats the lease token and expiry predicate, so a
  lease that changed after the row read cannot be settled. This is safe for
  concurrent goroutines in the single process. It is **not** claimed across
  processes.
- `SyncStore.LockTarget` is a process-wide keyed lock, keyed by the database's
  absolute path and the target. Two store objects opened on the same file share
  it; it is not a database lock and not a cross-process lock.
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
PRAGMA application_id = ...;    -- "keel"; a foreign value is refused
PRAGMA user_version = 4;        -- schema generation; a newer value is refused
```

- Permissions: the adapter creates the file with `O_CREATE` at `0600`, then
  chmods it to `0600` on every open; SQLite creates `-wal`/`-shm` with the
  database's mode, and the adapter re-applies `0600` to existing sidecars after
  a commit. Create the containing directory as `0700` yourself; the adapter
  does not tighten the directory. On Windows the mode bits are not meaningful;
  ACLs must provide the equivalent protection.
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

The file carries `PRAGMA application_id = 0x6b65656c` ("keel") and
`PRAGMA user_version = 4` (the schema generation). A nonzero application id that
is not ours, a file with user tables but no identity and no migration ledger, or
a `user_version` higher than this binary understands is refused at open. A
legacy file created by an earlier build with application_id 0 is adopted only
when the migration ledger proves it is ours.

`board rebuild` is logically read-only: it appends no event. The adapter still
opens the file read-write to apply migrations and WAL policy, so `-wal`/`-shm`
may exist during or after the command; stop the process before a cold backup.

## Packaging

The SQLite driver is cgo-free and linked into the normal `board` binary; the
deployment choice is `--store sqlite --profile single`, not a build tag. On
darwin/arm64 with `CGO_ENABLED=0`, the liustack build is 27.5 MB against
26.7 MB for the modernc build (`cmd/board`), a 0.74 MB increase. A separate
`board-sqlite` binary (or a build tag) is a possible future packaging choice,
but it is not implemented: a build-tag-only SQLite path that could leave
`cmd/board` broken is deliberately avoided. The NOTICE file credits
`github.com/liustack/sqlite` (MIT) and SQLite (public domain).

## Trade-offs and residual risks

- **Single process only.** No cross-process leases, no shared target locks.
  The cluster profile fails closed. Two `--profile single` processes on one
  file are unsupported.
- **One writer.** Write throughput is the file's serialized commit rate.
  Read-heavy boards are fine; a write-heavy fan-out should use PostgreSQL. A
  write burst longer than `busy_timeout` becomes `storage.ErrBusy` (503/retry),
  not a lost write.
- **Local filesystem only.** WAL requires working shared-memory/file locks.
  Do not put the file on NFS, SMB, or a container overlay that does not support
  SQLite locking correctly.
- **No RLS.** Tenant isolation is application predicates only.
- **No LISTEN/NOTIFY.** Head polling is the wakeup path; it is capped at 50 ms
  per waiter and never holds a lock.
- **No replication / PITR.** Backup is file-level (`.backup` or a cold copy).
- **Host permissions.** Files are `0600` on Unix, but the directory must be
  `0700` and the host account must not be shared. Windows uses ACLs, not mode
  bits; protect the directory there.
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
