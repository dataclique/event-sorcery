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

The checked-in metadata describes SQLite queries. The development shell's
`DATABASE_URL` points to PostgreSQL for fixture tests, so override it explicitly
when preparing the SQLite query cache. Create a disposable database and apply
the library's SQLite migrations first:

```bash
mkdir -p .tmp/sqlx
sqlx --no-dotenv database create --database-url sqlite://.tmp/sqlx/prepare.sqlite
sqlx --no-dotenv migrate run --database-url sqlite://.tmp/sqlx/prepare.sqlite \
  --source crates/sqlite-es/migrations
cargo sqlx prepare --no-dotenv --workspace \
  --database-url sqlite://.tmp/sqlx/prepare.sqlite -- --all-targets --all-features
```

`prepare` performs online query analysis against that database; ordinary builds
continue using `SQLX_OFFLINE=true`. PostgreSQL repository queries use runtime
query functions and are verified by their real-database tests, not this SQLite
metadata cache.

Inspect the updated `.sqlx/` files and check the relevant metadata into version
control. Keep the disposable database in the ignored `.tmp/` directory; do not
commit it.

### Pitfall: missing offline metadata for test-only queries

Test-only query macros need cache entries for the targets and features used by
the test run. If preparation omits one, `cargo nextest run` can enable a query
whose metadata is absent and fail with:

```text
`SQLX_OFFLINE=true` but there is no cached data for this query
```

**The fix: use runtime query functions in test code.** Instead of the
compile-time macro `sqlx::query_scalar!("...")`, use the runtime function
`sqlx::query_scalar("...")`. The non-macro version doesn't need offline cache
entries. Runtime queries avoid compile-time cache requirements; tests still
execute against their actual storage backend.

```rust
// Requires an offline cache entry when SQLX_OFFLINE=true.
#[cfg(test)]
let count = sqlx::query_scalar!("SELECT COUNT(*) FROM my_table")
    .fetch_one(pool).await?;

// WORKS -- runtime query, no cache needed
#[cfg(test)]
let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM my_table")
    .fetch_one(pool).await?;
```

Note the type annotation on the `let` binding -- the runtime function doesn't
infer return types like the macro does.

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
`cannot start a
transaction within a transaction` and the retained writer lock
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

`crates/event-sorcery/src/reactor.rs`'s `is_retryable_sqlite_busy` classifies
both as retryable by walking the error's `source()` chain and downcasting to
`sqlx::Error`.

### Pitfall: the source-chain walk has a real, only partially-closable blind spot

`cqrs-es`'s own `PersistenceError::ConnectionError(Box<dyn Error>)` and
`AggregateError::DatabaseConnectionError(Box<dyn Error>)` are declared with
plain `#[error("{0}")]` and **no** `#[source]`/`#[from]` on the boxed field.
`thiserror` only wires `source()` for fields marked `#[source]`/`#[from]`/named
`source`, so a naive `.source()`-only walk stalls at the first
`PersistenceError`/`AggregateError` it hits and never reaches the `sqlx::Error`
sealed inside.

Two sub-cases, and they are not symmetric:

- `cqrs_es::persist::PersistenceError` is a **concrete, non-generic** public
  enum. Its boxed field is reachable without knowing any `Entity` type --
  `error.downcast_ref::<PersistenceError>()` works from fully generic code.
  `is_retryable_sqlite_busy` special-cases it: match `ConnectionError`/
  `UnknownError` and manually continue the walk into the boxed inner error as
  the next "source". This closes the gap for any reactor error chain that passes
  through `PersistenceError` directly (e.g. via `MaterializedViewError<Entity>`
  or `sqlite_event_repository.rs`'s conversions).
- `cqrs_es::AggregateError<T>` (what `Store::send`'s error type resolves to) is
  **generic over `T`**. Downcasting to a concrete
  `AggregateError<LifecycleError<Entity>>` requires naming `Entity`, which is
  unknowable at a generic classification site. This half of the gap is **not
  closable** without a new bound on `Reactor` or a downstream-supplied hook --
  both out of scope. A busy error originating inside a nested `Store::send()`
  call (cross-aggregate orchestration) stays unreachable and
  `is_retryable_sqlite_busy` fails closed ("not retryable") for it. This is the
  correct default: don't retry what can't be positively identified as a safe
  SQLite conflict.

### Pitfall: `#[error(transparent)]` breaks the walk differently than expected

`#[error(transparent)]` is the idiomatic thiserror pattern for "just forward a
foreign error", and it changes what `source()` returns in a way that could
defeat the walk above: thiserror generates `source()` to delegate to the
_wrapped field's own_ `source()`, not to return the field itself. So a variant
like `#[error(transparent)] Sqlx(#[from] sqlx::Error)` never surfaces the
wrapped `sqlx::Error` node to the walk directly -- it's skipped straight
through, and the walk instead lands on whatever `sqlx::Error::source()` itself
returns.

For the case that matters here
(`sqlx::Error::Database(#[source] Box<dyn
DatabaseError>)`), that is one further
hop in: `Box<dyn DatabaseError>` itself, _not_ the concrete
`sqlx::sqlite::SqliteError` sealed inside it. This was verified empirically
against a real provoked `SQLITE_BUSY`: the node reachable after the transparent
skip downcasts successfully as `Box<dyn
sqlx::error::DatabaseError>` (sqlx's own
`impl StdError for Box<dyn
DatabaseError> {}` is what makes this typecheck) but
fails to downcast as `SqliteError` -- the concrete sqlite type is not what the
trait-object coercion vtables on. `is_retryable_sqlite_busy` therefore downcasts
to `Box<dyn
DatabaseError>` (in addition to `sqlx::Error` for the
non-transparent shape) to close this gap for arbitrary downstream reactor error
types, without requiring those types to avoid `transparent` the way
`MaterializedViewError`'s own `Sqlx` and `Persistence` variants do (see above --
that fix still stands for this crate's own error type, it just isn't the only
way to close the gap anymore).

Downstream reactor error types are free to use either shape:
`#[error(transparent)] Sqlx(#[from] sqlx::Error)` now works, and an explicit
`#[error("...: {0}")] Sqlx(#[source] sqlx::Error)` still works as before. A
`transparent` variant wrapping something other than `sqlx::Error` directly (or a
type that doesn't ultimately expose a `sqlx::Error`/`Box<dyn DatabaseError>`
node in its `source()` chain) is still an unclosable blind spot from this
function's perspective, same as the `AggregateError<T>` case above.
