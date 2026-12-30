# Storage boundary

The board's domain, server and sync packages name what they need; a dialect
adapter owns how that need is met. Nothing above an adapter imports
`github.com/liustack/sqlite` or `database/sql`, and the discovered-package
boundary tests fail if one starts to. PostgreSQL (`pgadapter`, pgx) was removed
for jixoai/keel #749; SQLite is the only durable dialect. The old
`modernc.org/sqlite` driver is not linked at all after the issue #1 cutover.

## Packages

| Package | Owns |
| --- | --- |
| `store`, `syncstore`, `audit`, `automation` | Interfaces and dialect-neutral types: the append log, sync entries/inbox/outbox/health, the operational audit, watchers/schedules/deliveries. In-memory implementations live here. |
| `storage` | Capability contract: `Capability`, `Capabilities`, `ErrUnsupported`, `Reporter`. No driver, no SQL. |
| `sqliteadapter` | SQLite implementations of `syncstore.Store`, `audit.Store` and `automation.Store`; SQL, transactions, in-process target locks and migrations. |
| `sqliteadapter/logstore` | SQLite `store.EventStore`; the log's SQL and transactions. |
| `sqliteadapter/schema` | The embedded SQLite migrations and their ledger. |
| `sqliteadapter/db` | The SQLite connection policy: WAL, `synchronous=FULL`, `busy_timeout`, `foreign_keys`, `BEGIN IMMEDIATE`, typed busy/unique errors. |

The split keeps each log adapter free of the automation package (which imports
`log`), so even `log`'s internal tests can open a log through an adapter without
an import cycle.

## Capabilities

An adapter declares what its backend guarantees; callers must not assume more.
`storage.Capabilities.Require` returns a typed, wrapped
`storage.ErrUnsupported` when a capability is absent.

| Capability | SQLite | In-memory log | In-memory sync/audit/automation |
| --- | --- | --- | --- |
| `Durable` | yes (`synchronous=FULL`, WAL) | no | no |
| `CrossProcessLeases` | **no** (single process) | no | no |
| `Migrations` | yes (`sqliteadapter/schema`) | no | no |
| `ListenNotify` | no (wait polls the head) | yes (in-process wakeup) | no |

`ListenNotify` is deliberately false for SQLite: `Wait` polls the head at a
fixed interval (50 ms).

`storage.ErrBusy` is the retryable lock timeout an adapter may return. SQLite
wraps `SQLITE_BUSY` in it; the HTTP layer answers 503 `unavailable` and workers
retry. It is distinct from a capability: every durable adapter can be busy.

SQLite's `CrossProcessLeases=false` is deliberate, not a gap to paper over.
Its write transactions and in-process target lock are correct for one process;
a cluster assembly must reject it rather than assume the file is a shared lease
service. See [`SQLITE.md`](SQLITE.md).

## Conformance

`conformance.RunStorage` is the dialect-neutral suite. It runs the append-log
contract plus sync entry/lease/health, automation lease, audit and capability
assertions through the domain interfaces only. It imports no driver.

- `sqliteadapter/storage_conformance_test.go` opts SQLite in with a fresh file;
  every factory opens its own handle, so the suite's second-handle checks are
  real connections on one file. It declares `CrossProcessLeases=false` and the
  suite asserts `Require` refuses it.
- `conformance/storage_memory_test.go` runs the same suite against the
  in-memory adapters, proving the suite is dialect-neutral.

The sync and automation contract suites also run their SQLite subtests on a
fresh file (`syncstore/helpers_test.go`, `automation/store_test.go`), so the
domain tests, not only conformance, exercise the dialect.

Run them:

```sh
go test ./conformance ./sqliteadapter/...
```

## Boundary proof

```sh
go list -deps ./store ./syncstore ./audit ./automation ./server ./sync/... ./log \
  | grep -E 'jackc/pgx|liustack/sqlite|modernc.org/sqlite'
```

The command prints nothing. `TestSQLiteBoundary` in
`sqliteadapter/boundary_test.go` discovers every module package, skips
`sqliteadapter`, `cmd` and `scripts`, and does the same for
`github.com/liustack/sqlite`, skipping `sqliteadapter`, `cmd` and `scripts`, and
asserts `sqliteadapter/db` owns the driver while `modernc.org/sqlite` stays
absent. `TestSQLiteSQLAvoidsDollarPlaceholders` rejects a `$N` placeholder in
the adapter's Go or SQL files.

## Assembly gate

`cmd/board` gates every durable adapter with the selected profile:

| Profile | Requires |
| --- | --- |
| `cluster` (default) | `Durable`, `CrossProcessLeases`, `Migrations` |
| `single` (explicit) | `Durable`, `Migrations` |

A deployment that selects a weaker adapter fails at startup with a typed
`storage.ErrUnsupported`; the error preserves `errors.Is` and names the operator
fix. The gate reads the adapter's declared capabilities *before* opening it, so
`--store sqlite` under the default cluster profile refuses before creating or
migrating a database file. `--profile single` is required for SQLite.

Memory is not a profile. The in-memory store needs the explicit `--dev` flag,
is refused together with a DSN, and is never a fallback for a durable backend.

`board rebuild` is an offline single-process reader and uses the single-profile
contract (durable + migrations, no leases). It opens the database read-write for
migrations and WAL policy, but appends no event.

Keel's `internal/boardintegration` selects SQLite too (jixoai/keel #749); the
PostgreSQL board backend was removed.
