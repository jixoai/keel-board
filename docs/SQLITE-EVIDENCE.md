# SQLite storage adapter — evidence

> Historical note (jixoai/keel #749): PostgreSQL and `pgadapter` were removed
after this evidence was captured; the PostgreSQL regression runs recorded below
no longer apply. The SQLite guarantees remain covered by `go test ./...`.

> Driver note (issue #1): this evidence was captured before the driver
> cutover, on `modernc.org/sqlite v1.63.0`. The current adapter uses
> `github.com/liustack/sqlite v0.6.1`; the guarantees recorded here were
> re-run on the new driver in the cutover PR. The historical commands and
> logs below are left as captured.

Branch: `feat/sqlite-storage` (worktree `/tmp/keel-board-sqlite`, based on
`3d6115b`). This evidence covers the follow-up review commit on top of the
first SQLite adapter commit.

Environment: macOS 27.2.0 arm64, Go 1.27.4, `modernc.org/sqlite v1.63.0`,
PostgreSQL 18.7 on `127.0.0.1:5432` for the regression run.

## Review fixes in this commit

- P1 file permissions: the adapter creates the database with
  `O_CREATE|O_RDWR` at `0600`, chmods it to `0600` on every open, resolves the
  path to absolute before the DSN, and re-applies `0600` to existing
  `-wal`/`-shm` sidecars after a commit. A test opens a 0644 file and asserts
  the database and both sidecars are `0600` while live. `docs/SQLITE.md`
  requires a `0700` directory and explains the Windows ACL caveat.
- Cluster refusal happens before open: each adapter exposes
  `DeclaredCapabilities()`, and the assembly gate reads it before
  `OpenLog`/`OpenAudit`/`OpenSync`/`OpenAutomation`. Tests assert a cluster
  refusal creates no file for all four.
- Memory requires `--dev`: `board serve` without a DSN and without `--dev`
  fails; `--dev` with a DSN fails; a real backend never falls back to memory.
- `SetMaxOpenConns(8)`/`SetMaxIdleConns(8)` replaces the unlimited pool.
- Busy errors are wrapped in `storage.ErrBusy`; the HTTP layer maps it to 503
  `unavailable`; workers retry. Tests cover a sub-millisecond timeout, the
  production `Append` path, and the HTTP 503.
- Settlement updates repeat the lease token and expiry in the `UPDATE`
  (`AckInbox`, `AckOutbox`, `AckDelivery`, `AckSchedule`), and a zero-row
  update is `ErrLeaseLost`. Tests rotate the token behind the store's back.
- `LockTarget` uses a package-level registry keyed by absolute database path,
  so two `SyncStore` values on one file share the lock. A test proves it.
- Unique mapping names the thread index's column signature; a primary-key or
  another unique violation is not mislabeled. A test proves attribution.
- SQLite DSNs are case-insensitive in the scheme (`SQLITE:`, `FILE:`), reject
  `://`, `#`, and query parameters, and resolve relative paths to absolute.
- `PRAGMA application_id = 0x6b65656c ("keel")` and `PRAGMA user_version = 4`
  are written/checked. Foreign IDs, foreign tables with no identity, and newer
  generations are refused. Tests cover fresh stamping, foreign, and newer.
- Stale PostgreSQL-only help/docs were updated; `NOTICE` credits
  `modernc.org/sqlite` (BSD-3-Clause) and SQLite (public domain);
  `docs/SQLITE.md` notes the roughly 6 MB binary growth and the separate-binary
  option that is not implemented.

## Commands and exit codes

| Command | Exit | Observed |
| --- | --- | --- |
| `gofmt -l .` | 0 | no output |
| `go vet ./...` | 0 | no output |
| `git diff --check` | 0 | no whitespace errors |
| `CGO_ENABLED=0 KEEL_BOARD_SKIP_POSTGRES=1 go test -count=1 ./...` | 0 | every package `ok`; PostgreSQL tests skipped explicitly |
| `CGO_ENABLED=0 KEEL_BOARD_SKIP_POSTGRES=1 go test -race -count=1 ./...` | 0 | every package `ok` |
| `go test -count=1 -run 'TestStorageSQLite\|TestSQLiteBoundary' -v ./sqliteadapter/` | 0 | `TestSQLiteBoundary` PASS, `TestStorageSQLite` PASS |
| `KEEL_BOARD_TEST_DSN='postgres://kzf@127.0.0.1:5432/postgres?sslmode=disable' go test -count=1 ./...` | 0 | 22 packages `ok`, no failures (`store` 93.0s, `syncstore` 133.3s) |

Logs: `/tmp/keel-sqlite-final-nopg.log`, `/tmp/keel-sqlite-final-race.log`,
`/tmp/keel-sqlite-conformance2.log`, `/tmp/keel-sqlite-test-pg2.log`.

## CLI smoke

```
$ board serve --store sqlite --dsn sqlite:/tmp/.../cluster.db
board: sqlite does not satisfy the cluster assembly (use --profile single for one process): storage: capability is not supported: cross_process_leases
$ echo $?
1
cluster_file=absent

$ board serve
board: the memory store is development-only; pass --dev (or a durable --dsn)
$ echo $?
1

$ board serve --dev --dsn sqlite:/tmp/.../x.db
board: --dev selects the in-memory store; omit --dsn
$ echo $?
1
```

Single-process SQLite server, one post, then shutdown:

```
-rw------- board.db
-rw------- board.db-wal
-rw------- board.db-shm
server_exit=0

$ board rebuild --dsn sqlite:/tmp/.../board.db
default: head=2 digest=dad4c2e... consistent=true
rebuild_exit=0
```

`board serve --dev` (in-memory) also started, answered the discovery route,
and exited 0 on SIGTERM.

## Implemented vs deferred

Implemented: full SQLite log/sync/audit/automation adapter on
`modernc.org/sqlite`; owned schema and migrations; WAL, `synchronous=FULL`,
foreign keys, busy timeout, `BEGIN IMMEDIATE`; tenant predicates on every
statement; capabilities (`Durable`, `Migrations`, `CrossProcessLeases=false`,
`ListenNotify=false`); cluster/single profiles with a pre-open gate; `--dev`
memory mode; durable busy/503 mapping; process-wide target lock registry;
database identity and generation checks; private file modes; documentation,
evidence and CI.

Deferred / not claimed: cross-process SQLite (`CrossProcessLeases=false`; the
cluster profile rejects it and no file is created); RLS (none); LISTEN/NOTIFY;
Keel-side SQLite selection (not wired); replication/failover/PITR;
PostgreSQL-only types and advisory-lock semantics; PostgreSQL performance
parity.

## Residual risks

- One writer. A write burst longer than `busy_timeout` surfaces
  `storage.ErrBusy` (503/retry), not a lost write.
- Local filesystem only. Network filesystems are unsupported.
- Tenant isolation is application predicates only; SQLite has no RLS backstop.
- Single process only. Target locks are process-wide, not host-wide. Two
  `--profile single` processes on one file are unsupported.
- Unix files are `0600`; the directory must be `0700`. Windows relies on ACLs.
- The pure-Go driver adds roughly 6 MB to the binary; packaging is not split.
