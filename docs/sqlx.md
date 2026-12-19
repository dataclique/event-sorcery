# SQLx

## Offline mode (`SQLX_OFFLINE=true`)

The nix dev shell sets `SQLX_OFFLINE=true` (in `flake.nix`), which tells sqlx
compile-time macros (`query!`, `query_scalar!`, etc.) to use cached metadata
from the `.sqlx/` directory instead of connecting to the database. This means:

- Regular `cargo check` uses `.sqlx/` cache files without a running database.
  Runtime tests still need their storage: SQLite tests use in-memory databases,
  while PostgreSQL tests need PostgreSQL. Test code using `query!` macros has
  additional compile-time requirements (see below).
- If you add or change a `query!` macro invocation, you must regenerate the
  cache before the change will compile under `SQLX_OFFLINE=true`.
- PostgreSQL tests run in the normal workspace suite, without a test-specific
  feature flag. `SQLX_OFFLINE` controls macro analysis, not runtime connections;
  database tests fail when required storage is unavailable. Linux flake checks
  provision PostgreSQL through the test hook. The pinned nixpkgs hook marks
  Darwin unsupported because of upstream sandbox IPC leaks, so pure Nix
  PostgreSQL test provisioning there remains blocked rather than bypassed with
  test exclusions.
- Colocated Rust tests use `#[cfg(test)]` modules, which the pinned Clippy
  recognizes for its configured `allow-unwrap-in-tests` exception.

When a database test also exercises paused Tokio time, finish SQLx pool setup
and database operations before pausing, and resume time before further database
I/O. SQLite work runs on background threads; an idle paused runtime can advance
the pool acquisition deadline before that work completes, producing
`PoolTimedOut` during setup. Pause only the timer-only phase under test.

`migrate!` can otherwise leave a stale embedded migration after SQL-only edits
on the pinned stable toolchain. Both backend crates have build scripts watching
their `migrations/` directories so Cargo rebuilds the owning migrator when SQL
inputs change.

## Local PostgreSQL and flake tests

The development shell uses devenv's flake integration, not the native devenv
CLI. Its `devenv test` compatibility helper executes the test script without
starting or stopping configured processes. The upstream
[flake feature comparison](https://devenv.sh/guides/using-with-flakes/)
documents this distinction.

Use `devenv up postgres` for an interactive development service. Automated
PostgreSQL checks must own their database lifecycle through the Nix flake,
without depending on an already-running developer service.

## Regenerating the query cache

Prepare each adapter separately. A single `DATABASE_URL` cannot describe both
SQLite and PostgreSQL. Use disposable databases, apply the corresponding
migrations, and point `SQLX_OFFLINE_DIR` at the shared cache. For PostgreSQL,
set `PREPARE_PG_URL` to an empty test database, not an application database.

```bash
mkdir -p .tmp/sqlx
sqlite_url="sqlite://$PWD/.tmp/sqlx/prepare.sqlite"
sqlx --no-dotenv database create --database-url "$sqlite_url"
sqlx --no-dotenv migrate run --database-url "$sqlite_url" --source crates/sqlite-es/migrations
sqlx --no-dotenv migrate run --database-url "$PREPARE_PG_URL" --source crates/postgr-es/migrations

export SQLX_OFFLINE_DIR="$PWD/.sqlx"
SQLX_OFFLINE=false DATABASE_URL="$sqlite_url" cargo check -p sqlite-es --all-targets --all-features
SQLX_OFFLINE=false DATABASE_URL="$PREPARE_PG_URL" cargo check -p postgr-es --all-targets --all-features
SQLX_OFFLINE=true cargo check --workspace --all-targets --all-features
```

Review the generated metadata and remove entries for retired queries only after
checking both adapters. Include test targets: a library-only check misses
queries used only by integration tests. Keep static SQL in checked macros. For
example, each adapter uses `query_file_scalar!` for the renewal fence so its
query-plan test can read the same SQL. Use runtime queries for SQL assembled
from identifiers or clauses selected at runtime.

## Dynamic PostgreSQL queries

Indexed projection queries use SQLx `QueryBuilder` and `PgArguments`. The
PostgreSQL driver encodes values and formats its own numbered placeholders;
there is no separate placeholder allocator or binding list. Argument counts are
checked against the protocol's `u16` range, including the row limit. Identifiers
are quoted separately from bound values.

In SQLx 0.9, `QueryBuilder::push_bind` can panic when argument encoding fails.
The indexed-query extension instead uses fallible `Arguments::add`, then passes
the encoded arguments to `QueryBuilder::with_arguments`. Encoding failures
return typed errors without executing SQL.

## Cancellation and pooled transactions

Never pair a raw `BEGIN` statement on a `PoolConnection` with a later raw
`COMMIT` or `ROLLBACK`. An async future can be cancelled between those
statements. Dropping the future then returns a connection with an open
transaction to the pool, where the next borrower sees
`cannot start a transaction within a transaction` and the retained writer lock
makes other connections see `SQLITE_BUSY`.

Use `Pool::begin` or `Pool::begin_with` and keep the returned SQLx `Transaction`
guard alive across the whole operation. Its drop path queues a rollback before
the pooled connection is reused. The durable-job claim uses
`begin_with("BEGIN IMMEDIATE")` because it needs the write lock at transaction
start.

## PostgreSQL migration connections

SQLx 0.9 migrations hold a session advisory lock; an error can return before
unlocking it. PostgreSQL bootstrap acquires a connection and marks it
`close_on_drop` before migrating, so failure or cancellation cannot return a
lock-holding session to the pool.

`Migrator::run` delegates to `run_direct(None, connection, false)`. The
bootstrap uses that same pipeline directly because the generic `Acquire` wrapper
fails lifetime inference for the borrowed connection in its required `Send`
future. Locking, migration validation, and execution remain enabled.

## `SQLITE_BUSY` vs `SQLITE_BUSY_SNAPSHOT`

`sqlx-sqlite` surfaces both as the _extended_ result code via
`DatabaseError::code()`:

- `SQLITE_BUSY` = `"5"` -- ordinary lock wait. `busy_timeout` usually covers
  this by retrying internally within the configured window.
- `SQLITE_BUSY_SNAPSHOT` = `"517"` -- WAL write-write conflict detection.
  `busy_timeout` does **not** retry this at all; the transaction must be rolled
  back and re-begun on a fresh snapshot by the caller.

`is_retryable_sqlite_busy` walks the error's `source()` chain looking for
SQLite busy codes `"5"` and `"517"`.

### Pitfall: `PersistenceError` and `AggregateError` break naive `source()` walks

`cqrs-es` declares `PersistenceError::ConnectionError(Box<dyn Error>)`,
`PersistenceError::UnknownError(Box<dyn Error>)`, and
`AggregateError::DatabaseConnectionError(Box<dyn Error>)` without `#[source]`,
so a standard `.source()` walk stops before reaching the inner `sqlx::Error`:

- `PersistenceError` is concrete, so `is_retryable_sqlite_busy` downcasts it and
  continues walking into its boxed inner error. Busy errors surfaced through
  `MaterializedViewError` or `sqlite-es` repositories are therefore recognized.
- `AggregateError<T>` is generic over the entity's error type `T` and cannot be
  downcast from generic retry code. A SQLite busy error raised inside a nested
  `Store::send` call is unreachable and fails closed (not retried).

### Pitfall: `#[error(transparent)]` skips `sqlx::Error`

`#[error(transparent)]` delegates `Error::source()` to the wrapped error's own
source, skipping `sqlx::Error` itself and landing on `Box<dyn DatabaseError>`
inside `sqlx::Error::Database`. `is_retryable_sqlite_busy` downcasts both
`sqlx::Error` and `Box<dyn sqlx::error::DatabaseError>`, so custom reactor
errors work whether they wrap `sqlx::Error` with `#[error(transparent)]` or an
explicit `#[source]` variant.

The [reactor adapter](../crates/sqlite-es/src/reactor.rs) retries the entire
handler, including effects that may already have succeeded. Use it only when
repeating those effects is safe.
