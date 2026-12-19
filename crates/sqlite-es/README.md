# sqlite-es

`SqliteBackend` connects Event Sorcery stores, materialized views and durable
workers to a SQLx `SqlitePool`. For the full command and worker paths, see the
[support ticket example](../../examples/simple/src/main.rs).

## Storage setup

For a file-backed store, configure WAL, full synchronous writes and a busy
timeout of at least five seconds on every connection:

```rust
use std::time::Duration;
use sqlx::SqlitePool;
use sqlx::sqlite::{SqliteConnectOptions, SqliteJournalMode, SqliteSynchronous};

let options = SqliteConnectOptions::new()
    .filename("events.db")
    .create_if_missing(true)
    .journal_mode(SqliteJournalMode::Wal)
    .synchronous(SqliteSynchronous::Full)
    .busy_timeout(Duration::from_secs(5));

let pool = SqlitePool::connect_with(options).await?;
sqlite_es::MIGRATOR.run(&pool).await?;
```

`MIGRATOR` embeds the [complete library schema](migrations/), including event
history, snapshot checkpoints and the job queue projection. Create application
view tables separately before building their stores. For isolated tests,
`sqlite_es::testing::create_test_pool().await?` returns an in-memory pool with
the library schema applied.

## Choose the interface

- For `EventSourced` entities, pass `sqlite_es::SqliteBackend { pool }` to
  `StoreBuilder::with_backend`. See
  [building the store](../../docs/cqrs.md#build-the-store).
- For a `cqrs_es::Aggregate` implementation, `sqlite_es::sqlite_cqrs` accepts
  the pool, query processors and aggregate services. For example, if
  `MyAggregate::Services` is `()`, use
  `sqlite_es::sqlite_cqrs::<MyAggregate>(pool, vec![], ())`.

SQLite serializes writers. See
[SQLite contention](../../docs/sqlx.md#sqlite-contention) before enabling
retries on a reactor.
