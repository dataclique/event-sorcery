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
history, snapshot checkpoints and the job queue projection. Applications can
copy those migrations alongside their own view/projection tables and run
`sqlx::migrate!`, or run `sqlite_es::MIGRATOR.run(&pool)` directly. For isolated
tests, `sqlite_es::testing::create_test_pool().await?` returns an in-memory pool
with the library schema applied.

## Choose the interface

- For `EventSourced` entities, pass
  `sqlite_es::SqliteBackend::bootstrap(pool, &migrator).await?` to
  `StoreBuilder::with_backend`. See
  [building the store](../../docs/cqrs.md#build-the-store).
- For a `cqrs_es::Aggregate` implementation, `sqlite_es::sqlite_cqrs` accepts
  the pool, query processors and aggregate services. For example, if
  `MyAggregate::Services` is `()`, use
  `sqlite_es::sqlite_cqrs::<MyAggregate>(pool, vec![], ())`.

## Database schema

`MIGRATOR` creates the library tables (including `events`, `snapshots`, and
`job_queue_projection`). The core event and snapshot tables are:

```sql
CREATE TABLE IF NOT EXISTS events (
    aggregate_type TEXT NOT NULL,
    aggregate_id TEXT NOT NULL,
    sequence BIGINT NOT NULL,
    event_type TEXT NOT NULL,
    event_version TEXT NOT NULL,
    payload JSON NOT NULL,
    metadata JSON NOT NULL,
    PRIMARY KEY (aggregate_type, aggregate_id, sequence)
);

CREATE TABLE IF NOT EXISTS snapshots (
    aggregate_type TEXT NOT NULL,
    aggregate_id TEXT NOT NULL,
    last_sequence BIGINT NOT NULL,
    snapshot_version BIGINT NOT NULL DEFAULT 0,
    payload JSON NOT NULL,
    timestamp TEXT NOT NULL,
    PRIMARY KEY (aggregate_type, aggregate_id)
);
```

SQLite serializes writers at the database level, uses `?` parameter
placeholders, and defaults to `SERIALIZABLE` isolation. See
[SQLite busy-retry notes](../../docs/sqlx.md#sqlite_busy-vs-sqlite_busy_snapshot)
before wrapping an idempotent reactor in `sqlite_es::RetryOnBusy`.
