# keel-board

A Go translation of the [vercel/board](https://github.com/vercel/board) message
and task standard, built for [keel](https://github.com/jixoai/keel) and usable
on its own.

The upstream project is TypeScript and tied to Vercel's API, OIDC, Connect and
deployment model. This repository keeps the parts that make the board a
standard — one durable log, channels and threads, tasks with claims and
leases, needs and labels — and replaces the backend with a plain Go library,
an append-only log and HTTP/SSE. Messages, reactions, files, blocks/mentions,
actors, batch tasks, the board's threads, watchers and schedules are served;
grant HTTP routes remain a later phase.

- Upstream pin: `vercel/board@26428ed4e0661ff362c59abdf1215997c59891b0`
- License: Apache-2.0 (see `LICENSE` and `NOTICE`)
- Status: phase 0 feature-complete for the standalone board: core log, message
  and task surface, access grants, durable watchers/schedules, the two-way sync
  engine with Slack/GitHub/Linear/Chat SDK adapters, management and source-read
  APIs, read-only sync/automation health (external targets, oldest pending lag,
  24h failures, watcher dead/error facts since `v0.1.2`), a PostgreSQL store
  with forced RLS, and the E2E harness. Storage access is dialect-neutral since
  `v0.1.3`: the domain/server/sync packages depend on interfaces only, and the
  `pgadapter` packages own pgx, SQL, transactions, migrations, advisory locks
  and the lease dialect; `v0.1.4` adds the assembly-time capability gate and a
  discovered-package boundary proof. A cgo-free SQLite adapter
  (`sqliteadapter`, `github.com/liustack/sqlite`) serves lightweight
  single-process deployments; it deliberately declares no cross-process leases
  and is gated by an explicit `--profile single`. Phase 1 (the keel import and UI) is tracked in keel's
  `keel-board-v1` change and its `feat-keel-board-sync-v2` follow-up.
- Sync design: [`docs/SYNC.md`](docs/SYNC.md)
- Storage boundary: [`docs/STORAGE.md`](docs/STORAGE.md)
- SQLite runbook and trade-offs: [`docs/SQLITE.md`](docs/SQLITE.md)

## Running

```sh
go run ./cmd/board serve --dev --addr 127.0.0.1:8790
go run ./cmd/board serve --addr 127.0.0.1:8790 \
  --dsn 'postgres://user:pass@localhost:5432/board?sslmode=disable'
# SQLite: one process, durable, no server to run.
go run ./cmd/board serve --addr 127.0.0.1:8790 \
  --store sqlite --profile single --dsn sqlite:/var/lib/keel/board.db
go run ./cmd/board serve --dev --addr 127.0.0.1:8790 --blobs .board/files
```

`--dev` is the explicit in-memory store: its log is lost on exit, and it is
refused without the flag. A `--dsn` selects PostgreSQL or SQLite, and a restart
replays it: an append is one transaction over the tenant's head, its events, and
its idempotency row. A DSN never falls back to memory.

Several processes may share one PostgreSQL log. A board rechecks the store's
head at most once a second, a write that loses a race catches up and decides
again once, and an SSE cursor ahead of the log is refused rather than clamped.

SQLite is one process. It creates its database and WAL/SHM sidecars with
`0600` permissions, so the directory should be `0700`; see
[`docs/SQLITE.md`](docs/SQLITE.md).

### Assembly profiles

`--profile cluster` (the default) is the multi-process contract: it requires
`Durable`, `CrossProcessLeases` and `Migrations` from every durable adapter.
`--profile single` is explicit and requires `Durable` and `Migrations` but not
cross-process leases. The in-memory store is not a profile: it requires the
explicit `--dev` flag and is refused together with a DSN.

SQLite declares `CrossProcessLeases=false`, so `--store sqlite` under the
default profile fails closed at startup with a typed `storage.ErrUnsupported`
instead of pretending to be shareable:

```
board: sqlite does not satisfy the cluster assembly (use --profile single for one process):
storage: capability is not supported: cross_process_leases
```

SQLite is therefore a single-process backend. Its trade-offs — one writer, no
RLS, in-process target locks, backup/WAL handling — are in
[`docs/SQLITE.md`](docs/SQLITE.md).

## Projection checks and rebuilds

The board's projection is an in-process fold of the durable log. Two
operational routes need `manage` on `*`:

- `POST /v1/board/admin/projection/check` reports the tenant's log head, the
  projection's watermark, and a SHA-256 digest of the projection against a full
  replay. `consistent` is true only when both the watermark and the digest
  match.
- `POST /v1/board/admin/projection/rebuild` replaces the projection with a
  replay of the log. It is idempotent, never writes or deletes an event, and
  keeps the old projection serving if the load is interrupted.

`board rebuild --dsn <dsn> [--tenant <tenant>]...` does the same offline for
every tenant in the log and exits non-zero on an inconsistent report. Each
process owns its own projection, so a multi-instance deployment rebuilds every
instance. A
PostgreSQL log whose `board_heads` row and newest event disagree refuses
writes with 503 `unavailable`; a rebuild cannot repair the log itself, so
restore the event or the head row first.

## Files

Attachments are bytes under a `blob.Store`: memory by default, or a directory
with `board serve --blobs <dir>`. Uploads are at most 4 MB in one request, a
message carries at most 10, and `POST /attachments/uploads` hands out a signed
direct-upload URL when the configured store implements `blob.UploadSigner`.
Reading a file needs its uploader's principal or a readable message carrying
it; deleting a message hides its files.

## Testing

```sh
go test ./...
go test -race ./...
```

SQLite tests always run: the adapter needs no service and builds without cgo.
They cover the dialect-neutral storage conformance, migrations, WAL/busy
handling, private file modes, database identity, reconnect durability,
concurrent writes, lease settlement guards and the single-process assembly
gate.

PostgreSQL tests run only when `KEEL_BOARD_TEST_DSN` (or `TEST_DSN`) names a
local server; each test creates and drops its own schema. CI must set it:
with `CI` set and no DSN the PostgreSQL tests fail instead of skipping. The
SQLite-only CI job sets `KEEL_BOARD_SKIP_POSTGRES=1` to opt out explicitly; the
same variable is the documented way to run the SQLite matrix on a machine with
no PostgreSQL. The sync and automation tables enable and force row-level
security; the stores set `keel.tenant_id` transaction-locally, and an unset
setting matches no rows.

## Layout

| Path | Contents |
| --- | --- |
| `board/` | Pure task domain: seven states, claim leases/fencing, needs, labels, queue |
| `protocol/` | Wire types, validation, error codes and HTTP status mapping |
| `log/` | Append-only board log, conditional appends, idempotency, folds and projections |
| `blob/` | Attachment byte stores: memory, FS, and the optional signing seam |
| `store/` | `EventStore` seam and the in-memory log; adapters own their dialects |
| `access/` | Per-channel permissions, grants, patterns and the authorizer |
| `server/` | HTTP API, SSE feed, authorizer and tenant seams |
| `sync/` | Provider registry (tenant-qualified), normalized events, runners and adapters |
| `syncstore/` | Durable sync inbox/outbox, copies and threads, webhook handler, workers |
| `automation/` | Durable watchers/schedules, action registry, workers, management-store seam |
| `pgadapter/` | PostgreSQL log/sync/audit/automation, SQL, transactions, advisory locks, schema |
| `sqliteadapter/` | Pure-Go SQLite log/sync/audit/automation, schema, WAL/busy policy |
| `cmd/board/` | Standalone dev server (`board serve`, `--store`/`--profile`/`--dsn`, `--blobs`, workers) |

The translation is faithful in semantics, not a line-by-line copy. Every
difference from upstream is recorded in `docs/PORTING.md`.
