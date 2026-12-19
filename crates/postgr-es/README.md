# postgr-es

PostgreSQL persistence integration for `event-sorcery`, built on the maintained
CQRS fork's `postgres-es` adapter. Event, snapshot, replay, and ordinary view
I/O delegate to that adapter. This crate adds atomic job writes, native store
startup and projection recovery, and indexed view queries. Entity definitions
and shared schema and snapshot policy remain in `event-sorcery`.

`JobRuntime::build` recovers the PostgreSQL queue before workers start. The
native Rust worker API is shared with SQLite.

## Public API

| Export                    | Purpose                                                                  |
| ------------------------- | ------------------------------------------------------------------------ |
| `PostgresBackend`         | Native persistence over an application-provisioned `PgPool`.             |
| `PostgresStoreRepository` | Policy-aware repository supplied by the native backend.                  |
| `PostgresEventRepository` | Events, snapshots, and replay through the `cqrs-es` repository contract. |
| `PostgresViewRepository`  | Application-owned materialized-view storage and optimistic updates.      |
| `PostgresViewBackend`     | Native view queries and retained-history projection recovery.            |
| `MIGRATOR`                | Canonical PostgreSQL library-storage migrations.                         |

## Committed feed

Use the feed only on a freshly provisioned database. A trusted database owner
calls `provision_committed_feed` with a maintenance pool, a new database name,
and an existing non-owner runtime login. The maintenance pool must connect as a
trusted role with `CREATEDB` or as a superuser. The runtime login needs neither
privilege. The function installs the framework schema and grants the runtime
login read access, access to the protected writer routines, and `TEMPORARY` for
transaction-local projection staging. Running `MIGRATOR` alone does not mark a
store as fresh. If provisioning returns `ProvisionFeedError::UnknownCommit`, the
marker and runtime `CONNECT` grant may already be in place. Inspect the store as
its owner before proceeding.

The owner calls `activate_committed_feed` on the provisioned database before
starting the application. This creates the feed generation and its empty anchor
in one transaction. On startup and reopen, construct the backend with
`PostgresBackend::open_committed_feed` before building stores. Use a dedicated
runtime pool that connects to the same database under the same restricted login
on every connection. Do not run migrations from that pool. A failed reopen does
not create another generation. Applications grant additional privileges for
their own projection tables separately.

## Native stores

Bootstrap library storage before building stores. The application owns the
connection pool and shares it with the backend:

```rust
use sqlx::PgPool;

use event_sorcery::PersistenceBackend;
use postgr_es::{PostgresBackend, PostgresBackendError};

async fn bootstrap(pool: PgPool) -> Result<PostgresBackend, PostgresBackendError> {
    let backend = PostgresBackend { pool };
    backend.bootstrap_persistence().await?;
    Ok(backend)
}
```

For an application entity `Note` declaring `Materialized = Nil`, construct its
store with:

```rust
use event_sorcery::StoreBuilder;
use postgr_es::PostgresBackend;

let backend = bootstrap(pool).await?;
let store = StoreBuilder::<Note, PostgresBackend>::with_backend(backend)
    .build()
    .await?;
```

Startup reconciles the entity schema and registers its version in one
transaction before exposing the store. Snapshot recovery respects the entity's
compaction policy. Commands continue through the existing CQRS execution path.

For an application entity `ProjectedNote` declaring `Materialized = Table` and
`MATERIALIZED_VIEW = Table("notes_projection")`, apply its view-table migration
before building:

```rust
use event_sorcery::StoreBuilder;
use postgr_es::PostgresBackend;

let backend = bootstrap(pool).await?;
let (store, projection) =
    StoreBuilder::<ProjectedNote, PostgresBackend>::with_backend(backend)
        .build()
        .await?;

let notes = projection.load_all().await?;
```

Projected stores require retained event history. Startup uses the same borrowed
transaction connection for schema reconciliation, projection recovery, and
registry registration, including with a one-connection pool. A changed schema
rebuilds the projection; an unchanged schema catches up missing or lagging rows.
On an active feed, a schema rebuild writes each replacement row to a temporary
table before taking the feed fence. Under the fence, startup checks the feed
generation and any new entity or schema registry events. Relevant changes
require a fresh fold; unrelated appends do not. Publication replaces the live
rows and records the schema in one transaction. Commit or rollback removes the
temporary table. The stream list and each stream's replay still use application
memory, but rebuilt payloads do not accumulate there.

Recovered checkpoints record the captured event maximum, not an update count. A
replay or registry-write failure rolls back the projection and snapshot changes
and does not register the new schema version.

The returned projection supports `load`, `load_all`, typed `filter`, indexed
`find`, `catch_up`, `rebuild`, and `rebuild_all`. Explicit recovery uses its own
transaction. Quiesce command writers during schema upgrades and explicit
rebuilds: the registry lock serializes startup reconciliation, not live
commands.

## Materialized-view storage

Applications provide their own view-table migrations. A table requires
`view_id TEXT PRIMARY KEY`, a positive `BIGINT` `version`, and a non-null
`JSONB` `payload`. Use the `_projection` suffix for projection tables, or
`_view` for a simple materialized view.

For the [ticket filter](../../docs/cqrs.md#build-the-store), expose the `status`
field inside `Lifecycle::Live` as a text column. The table name must match the
entity's `MATERIALIZED_VIEW`:

```sql
CREATE TABLE support_ticket_view (
    view_id TEXT PRIMARY KEY,
    version BIGINT NOT NULL CHECK (version > 0),
    payload JSONB NOT NULL,
    status TEXT GENERATED ALWAYS AS (payload #>> '{Live,status}') STORED
);

CREATE INDEX support_ticket_view_status ON support_ticket_view (status);
```

Construct storage with
`PostgresViewRepository::<ViewState, AggregateType>::new(pool, "notes_projection")`.
It implements `cqrs_es::persist::ViewRepository`: reads expose the stored view
and optimistic version; updates fence stale writers and preserve additional
columns.

Indexed reads use `indexed_query::IndexedView` with its shared `Predicate`,
`Term`, `Cmp`, `Value`, and `Order` query types. PostgreSQL retains native
argument encoding and quotes table and column names as complete, literal
identifiers. Invalid query inputs and versions are reported through
`ProjectionQueryError` and `ProjectionVersionError`.

Native view versions are aggregate-local event checkpoints. Framework delivery
carries the persisted sequence so an event already included by recovery is not
applied again. Out-of-order delivery retries without advancing past missing
history; `catch_up` repairs a remaining lag. Use framework delivery rather than
mixing direct, unsequenced `Reactor::react` calls into a native projection.

## Standalone durable enqueue

`PostgresEventRepository::enqueue` is the low-level entry point for an already
encoded job that has no application command transaction to join. Apply the
library migrations first. The repository commits the enqueue event and initial
queue row in one transaction.

The routing key identifies which job implementation should handle the payload.
For a Rust `StandaloneJob`, it must match that implementation's `KIND` (for
example, `"send-email"`). It is persisted in job history and used by workers to
select jobs. It is not the job instance's `JobId` or a worker name. This erased
entry point cannot check that the payload matches the job implementation or that
a worker is registered for the key.

```rust
use cqrs_es::persist::PersistenceError;
use sqlx::PgPool;

use event_sorcery::{JobId, JobSeed, StandaloneJob};
use postgr_es::PostgresEventRepository;

async fn enqueue_job<Job: StandaloneJob>(
    pool: PgPool,
    job_id: JobId,
    job: Job,
    run_at_ms: i64,
) -> Result<(), PersistenceError> {
    let payload = serde_json::to_value(job)?;
    PostgresEventRepository { pool }
        .enqueue(JobSeed::new(job_id, Job::KIND, payload, run_at_ms))
        .await
}
```

`run_at_ms` is the scheduled Unix timestamp in milliseconds. Supply a fresh job
identity for a new enqueue; reusing an existing identity returns a persistence
error rather than creating another job. Enqueue records durable intent; it does
not execute the job's external effects.

### Queue recovery contract

The `job` event stream is authoritative; `job_queue_projection` is derived
state. The adapter's PostgreSQL conformance tests exercise the library-owned job
fold through native projection recovery and indexed reads, without starting a
worker. The tests use the same indexed `find` contract as other native
projections: they locate a recovered claim by `status`, `run_at`, and the
recorded `lease_until` deadline. Both time fields use Unix milliseconds.

When catch-up or rebuild replays a claimed job, it restores `lease_until` from
`JobClaimed` and any subsequent `JobLeaseRenewed` events for that claim. This
also restores the deadline when the queue row is missing. Jobs without an active
claim have `lease_until` unset. A failed or cancelled recovery does not publish
a partial queue or advance the schema registry.

### Job ownership

`PostgresBackend` implements `EventBackend`. A claim locks the job's queue row,
reads its current lease, and lets the library decide whether to claim, skip, or
abandon the job. The claim event, queue version, and lease commit in one
transaction. An abandoned job records a terminal event and clears the lease. The
claim budget is separate from the job's failure-attempt counter.

An extension appends `JobLeaseRenewed` and updates the queue in one transaction.
The deadline is stored in Unix milliseconds. The original claim sequence stays
fixed as renewals advance the stream and queue checkpoint. Reclaim and
settlement end the previous claim's authority to renew. Replay restores the last
recorded deadline; an expired claim can be reclaimed.

### Run a worker

After applying the library and application migrations, build one job runtime and
share it across workers. For example, if `SendEmail` implements `StandaloneJob`
and `email_client` is its input:

```rust,ignore
use event_sorcery::{Clock, JobRuntime, JobWorkerConfig, build_supervised_worker};
use postgr_es::PostgresBackend;

let runtime = JobRuntime::build(PostgresBackend { pool }).await?;
let monitor = build_supervised_worker!(runtime, JobWorkerConfig::default(), Clock::system(), {
    SendEmail => email_client,
});
monitor.run().await?;
```

Startup recovers the queue before polling begins. Pending jobs retain their
scheduled times, and workers can reclaim expired claims. A displaced worker
cannot settle a reclaimed job. For dispatched jobs, a replacement worker checks
whether an earlier submission reached the external system; an indeterminate
result defers the job without resubmitting it or consuming a retry attempt.

`JobWorkerConfig::settlement_timeout` bounds the total time spent recording the
native worker's outcome, including transient retries and their backoff. It
defaults to five seconds and does not rerun the handler or change the lease.

A standalone job may repeat an external effect if an earlier attempt performed
it but did not durably settle. When the provider supports idempotency keys, use
`JobContext::job_id()` as the key for the same effect on every attempt so the
provider can deduplicate it.

## Migrations

Use `PostgresBackend::bootstrap_persistence` to apply the library migrations
from a pool. Bootstrap failures return `PostgresBackendError::Migration`, which
retains the underlying SQLx migration error. Bootstrap closes its migration
connection on drop, so failure or cancellation cannot return a connection
holding the migration advisory lock to the pool.

Existing bootstrap error handlers should match `PostgresBackendError::Migration`
instead of `sqlx::Error::Migrate`. The inner `sqlx::migrate::MigrateError` is
unchanged. Import `PersistenceBackend` to call the method:

```rust,ignore
use event_sorcery::PersistenceBackend;
use postgr_es::PostgresBackendError;

match backend.bootstrap_persistence().await {
    Err(PostgresBackendError::Migration(source)) => handle_migration_error(source),
    result => result?,
}
```

Use one storage schema consistently across all connections in a pool. Bootstrap
and runtime use the first schema on the application search path containing
`events`, or the first usable application schema for a new store. To initialize
an independent tenant, omit existing stores from its initial search path.
Ordinary non-feed stores can use a nonpublic schema: `bootstrap_persistence`
installs the original framework bootstrap migration there and keeps its
migration ledger separate from `public`, even if the database also contains a
public feed. Run tenant application migrations separately. Do not copy the feed
migrations into a tenant migrator: they install routines in `public`.

Provision committed feeds with `provision_committed_feed`. A feed runtime uses
`public` and must not select another usable application schema first.

Public storage requires PostgreSQL 15 or later. `bootstrap_persistence` applies
all feed migrations in `public`, including a `NULLS NOT DISTINCT` constraint,
even when the feed is inactive. For ordinary `public` storage, an application
migrator that includes the complete set from this crate's `migrations/`
directory can replace library bootstrap.

If the library and application run separate migrators in the same schema, give
them distinct migration history tables from the first run. For example, leave
the library on `_sqlx_migrations` and configure the application migrator with
`dangerous_set_table_name("_app_sqlx_migrations")`. Sharing the default table
makes either migrator reject versions present only in the other set
(`VersionMissing`), regardless of execution order. Do not rename an existing
history table without preserving its migration records.

The backend crates watch their migration directories so SQL-only changes rebuild
the embedded migrator.

## Testing

Real PostgreSQL tests run in the normal crate suite. Start PostgreSQL, set
`DATABASE_URL` to a login with `CREATEDB`, and ensure the same cluster has the
separate `event_sorcery_feed_test` login. See the
[local PostgreSQL setup](../../README.md#local-postgresql) for role setup.

```sh
cargo nextest run -p postgr-es
```

Database tests fail when storage is unavailable; `SQLX_OFFLINE` does not replace
a runtime database.

See [SQLx development notes](../../docs/sqlx.md) for database setup and
[the domain glossary](../../docs/domain.md) for terminology.
