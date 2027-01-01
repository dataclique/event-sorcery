# Event Sourcing with event-sorcery

Follow the [support ticket example](../examples/simple/src/main.rs) to build a
store, send a command and query the resulting state. The
[domain glossary](domain.md) explains the terms used here.

```mermaid
flowchart LR
    command[Command] --> store[Store.send]
    store --> handler[initialize or transition]
    handler -->|Effect| commit[Database transaction]
    commit --> events[Event stream]
    commit -->|Dispatch only| queue[Job queue]
    events --> fold[originate or evolve]
    fold --> view[Materialized view]
    queue --> worker[Worker]
    worker -->|Verdict command| store
```

The dispatch event and job enqueue commit together. Updating the view and
running the worker are separate operations.

## Implement EventSourced

```text
Application                    Framework                 cqrs-es
Store<SupportTicket, ...> ---> Lifecycle<SupportTicket> implements Aggregate
                                       |
                                       v
                               SupportTicket implements EventSourced
```

`Lifecycle` is private. Your application supplies the domain type and uses its
typed ID with `Store::send`.

Implement `EventSourced` on the domain type, not on a storage wrapper. See
[`SupportTicket`](../examples/simple/src/support_ticket.rs) for all four
methods:

| Input   | No entity yet         | Existing entity              |
| ------- | --------------------- | ---------------------------- |
| Command | `initialize(command)` | `transition(&self, command)` |
| Event   | `originate(event)`    | `evolve(entity, event)`      |

Command handlers return `Result<Effect<Self>, Self::Error>` synchronously. Pass
observations such as the current time on the command. Persist them in events if
the fold needs them during replay. Return a dispatch for external work: placing
an order inside a handler could leave a live order behind if the commit fails.

When migrating an existing entity, remove `#[async_trait]` from its
`EventSourced` implementation and `async` from both handlers. For example,
replace `Self::default().transition(command).await` with
`Self::default().transition(command)`. Keep `.await` on `Store::send`.

Choose a typed `Id`, a stable `AGGREGATE_TYPE`, a `SCHEMA_VERSION`, a
`SNAPSHOT_SIZE` and a `COMPACTION_POLICY`. Declare allowed jobs with
`type Jobs = jobs![NotifyClosed]` or use `Nil` if there are none.

For example, these declarations inside `impl EventSourced for SupportTicket`
connect the entity to its view and restrict dispatch to one job type:

```rust
type Materialized = Table;
type Jobs = event_sorcery::jobs![NotifyClosed];

const MATERIALIZED_VIEW: Table = Table("support_ticket_view");
const COMPACTION_POLICY: CompactionPolicy = CompactionPolicy::Retain;
```

## Build the store

Choose `sqlite_es::SqliteBackend` or `postgr_es::PostgresBackend` and supply its
SQLx pool. For file-backed SQLite, use
[WAL, full synchronous writes and a busy timeout of at least five seconds](../crates/sqlite-es/README.md#storage-setup).
Prepare library storage by copying the adapter's migrations into your
application's `migrations/` directory alongside your view and projection tables,
and pass the combined `&sqlx::migrate!()` to `bootstrap`. Reserve `MIGRATOR` for
library-only ledgers that do not share `_sqlx_migrations` with application
migrations. Build one store per entity type at startup and share it. Only the
reactors attached to the store handling a command see that dispatch.

- `type Materialized = Nil` and `MATERIALIZED_VIEW = Nil` give you a store.
- `type Materialized = Table` and `MATERIALIZED_VIEW = Table("ticket_view")`
  give you a store and a `MaterializedView`. The table name must match the
  application schema. Select `CompactionPolicy::Retain` for these entities.

Closing a ticket dispatches a notification job. Build the store through the job
runtime so it can deliver the outcome to that same store. Given a prepared
SQLite pool and the ID of an open ticket:

```rust
let backend = sqlite_es::SqliteBackend::bootstrap(pool, &sqlx::migrate!()).await?;
let runtime = JobRuntime::build(backend).await?;
let (store, tickets) = runtime.store::<SupportTicket>().build().await?;

store.send(&id, SupportTicketCommand::Close { at: now }).await?;
let closing = tickets.filter(STATUS, &Status::Closing).await?;
```

A successful `send` confirms the command, not the view write. If the view update
exhausts its retries, the framework logs the failure and `closing` can omit the
ticket. Call `tickets.catch_up().await?` before querying again. Use
`store.load(&id).await?` when you need the event-store state.

`filter` takes a `Column` and a borrowed value encoded by the selected driver.
It returns `(id, entity)` pairs, as does `load_all`. Use
`MaterializedView::load` for one stored view row or `Store::load` to reconstruct
the entity from the event store. `STATUS` names a generated column on the ticket
view, not a JSON expression supplied by the caller. See the
[PostgreSQL table layout](../crates/postgr-es/README.md#materialized-view-storage)
for the corresponding JSONB requirements.

## Durable work

Closing the ticket dispatches `NotifyClosed`. The command commits the dispatch
and job together. The ticket is `Closing`, not `Closed`, until the worker
returns a successful verdict to the origin store.

- In `transition`, use the embedded `DispatchedJob` guard to dispatch the job.
  In `initialize`, use `Effect::kickoff` for an initial dispatch.
- Build the store with `runtime.store::<SupportTicket>().build().await?` on each
  startup. The runtime delivers verdicts through that store, including its
  reactors. The job need not declare a destination.
- Implement `Job::perform` and `Job::check`. Register only the dependencies:
  `worker! { NotifyClosed => Notifier, SweepStaleTickets }`.

For independent work, save the caller ID and complete job before calling
`runtime.dispatch(id, job)`. Include any external operation ID in that job. The
same implementation can also run on behalf of an entity.
`DispatchResult::Created` and `DispatchResult::Existing` both carry the
committed `Dispatch`. `runtime.load::<Receipt>(&id)` returns `Ok(None)` only for
an unknown ID. `DispatchStatus` distinguishes pending work, success, rejection
and exhaustion.

Changing the job for an existing ID returns `DispatchError::Conflict`.
`DispatchError::Commit` does not prove rollback, and `DispatchError::Load` can
occur when reading back a committed job. A failed read does not prove absence.
Keep the original ID and job. Retry the same dispatch or load that ID rather
than risk starting a second operation under a new ID.

`DispatchStatus::Exhausted` means the worker stopped trying. It does not
establish rejection or prove that the operation never ran. Reusing the ID
recovers the same job without restarting it. Reconcile the external effect using
the saved job ID before authorizing replacement work.

For entity jobs, `DispatchFailure::Rejected` records a business rejection.
`DispatchFailure::DeadLettered` can mean that a worker submitted the operation
and crashed before recording its result. Dispatching again from `Failed` gives
the replacement a new job ID and starts with `perform`, not `check`. Reconcile
the previous job ID first or reuse a business operation key that the external
service deduplicates across dispatches.

Match `DispatchFailure::DeadLettered` on `reason` and `detail`, not on the
rendered message. `FailureDetail::ExecutionTimeout { limit }` retains the
configured duration. `ClaimBudgetExhausted` means no execution claims remain; it
does not identify why a worker failed to settle. `OperationRejected` marks the
queue's dead letter after a rejection reaches the origin. Application errors and
historical text remain `External(String)` even when their wording matches a
framework error.

Run a native worker for each routed entity or independent job kind. Ordinary
callers can see these jobs in `poll_jobs`, but `claim_job` skips them because
ordinary acknowledgement cannot settle a typed result. Pass a `JobKind` to
`enqueue_raw`, borrow it in `poll_jobs`, and use `WorkerName::new("sender")`
when claiming. Reusing a worker name does not reuse the claim identity.

Before upgrading an installation with unrouted entity jobs, stop legacy
submissions and let the old workers finish delivery. The new entity worker skips
those jobs even after a queue rebuild, leaving their origins in flight.

Use a stable, injective `Display` for keys. Keep the kind unique across all
workers. While dispatch history is retained, keep the job, success and rejection
codecs compatible. Recovery decodes the payload even for completed jobs.

A verdict must survive a JSON round trip and fit PostgreSQL JSONB. Neither
strings nor object keys may contain U+0000. If encoding fails before settlement,
repair the codec before claims run out or reconcile the operation by job ID
after exhaustion. If a worker cannot decode an already sealed verdict, delivery
defers until a compatible reader is restored. The operation must not run again.

`Job::check` returns `Completed` only for an established outcome. `NotStarted`
permits submission; `Unknown` defers it. Duplicate tolerance alone is not proof
of success. The examples use a simulated notification result, not a delivery
check.

The [ticket example](../examples/simple/src/main.rs) recovers a sweep after
restarting the runtime. The [order example](../examples/complex/src/main.rs)
uses one confirmation job for both entity and independent dispatch. See the
[durable job contract](../SPEC.md#durable-jobs-and-apalis) for lease ownership
and retry rules.

The distinction between a request and its result matters after a crash:

```mermaid
sequenceDiagram
    participant T as Ticket store
    participant W as Worker
    participant N as Notifier
    T->>T: Commit Closing and enqueue NotifyClosed
    W->>N: Submit with stable operation key
    Note over W,N: Response lost before settlement
    W->>N: Reconcile on a later claim
    alt Delivery confirmed
        W->>W: Seal verdict in the job stream
        W->>T: Deliver the recorded verdict on a delivery-only claim
        T->>T: Record Closed
    else No request reached the provider
        W->>N: Submit with the same key
    else Outcome unknown
        W->>W: Defer and check again
    end
```

You can test the decision without starting the worker. This excerpt from the
[ticket tests](../examples/simple/src/support_ticket.rs) uses their `opened` and
`fixed_instant` fixtures. The command emits a dispatch, not a successful
notification:

```rust
let events = TestHarness::<SupportTicket>::new()
    .given(vec![opened(TicketId(1))])
    .when(SupportTicketCommand::Close { at: fixed_instant() })
    .await
    .events();

assert!(matches!(events.as_slice(), [
    SupportTicketEvent::Dispatch(DispatchEvent::Dispatched { job, .. })
] if job.ticket == TicketId(1)));
```

## Reactors

Declare the input entities with `deps!` and register the reactor with `.with()`
before building each participating store. The
[inventory example](../examples/complex/src/main.rs) shares one
`Arc<StockAlert>` across the order and inventory stores. A reactor observes
committed events; its effects are not part of the originating commit.

A retry can repeat a successful earlier effect. Use `sqlite_es::RetryOnBusy`
only for an idempotent reactor. The
[SQLite busy-retry notes](sqlx.md#sqlite_busy-vs-sqlite_busy_snapshot) explain
which errors qualify. If a command and a job must commit together, use dispatch
rather than enqueueing from a reactor.

## View tables and generated columns

`MaterializedView` stores one row per entity ID with `view_id TEXT PRIMARY KEY`,
a positive `BIGINT` `version` (the event sequence checkpoint), and `payload`
(`JSON` text on SQLite, `JSONB` on PostgreSQL). Applications own their view
table migrations.

Because `Lifecycle<Entity>` uses serde's externally-tagged representation,
stored payloads have the shape:

- `Lifecycle::Uninitialized` -> `"Uninitialized"`
- `Lifecycle::Live(data)` -> `{"Live": <data>}`
- `Lifecycle::Failed { error, last_valid_state }` -> `{"Failed": {...}}`

For **struct-typed** entities, fields sit at stable JSON paths inside `Live` and
can be exposed as indexed generated columns for `MaterializedView::filter`:

```sql
-- SQLite
CREATE TABLE IF NOT EXISTS support_ticket_view (
    view_id TEXT PRIMARY KEY,
    version BIGINT NOT NULL CHECK (version > 0),
    payload JSON NOT NULL,
    status TEXT GENERATED ALWAYS AS (
        json_extract(payload, '$.Live.status')
    ) STORED
);
CREATE INDEX IF NOT EXISTS support_ticket_view_status
    ON support_ticket_view (status);
```

See the
[PostgreSQL table layout](../crates/postgr-es/README.md#materialized-view-storage)
for the `JSONB` equivalent (`payload #>> '{Live,status}'`).

For **enum-typed** entities, the JSON path changes per active variant
(`$.Live.Pending.symbol` vs `$.Live.Filled.symbol`), so generated columns are
fragile. Load rows with `MaterializedView::load` or `load_all` and match in Rust
instead.

## Schema versioning and upcasters

Bump `EventSourced::SCHEMA_VERSION` when an entity's state, event, or view
schema changes. On startup, `StoreBuilder::build` checks the entity's current
`COMPACTION_POLICY`. For `CompactionPolicy::Retain`, it clears stale snapshots
only when every positive sequence through each snapshot's covered boundary is
present; missing or sparse covered history returns
`ReconcileError::UnprovenSnapshotHistory` without clearing snapshots or
advancing the registry. For compactable policies (`CompactAfterSnapshot` and
`RetainLast`), startup rejects a recorded schema version change with
`ReconcileError::CompactedSnapshotClear` even if compaction has not yet deleted
any events.

First registration of a `Retain` entity runs the same snapshot-history check
when snapshots already exist without a registered version.

### Adding optional fields to events

When adding a field with a valid default for historical events, annotate it with
`#[serde(default)]` rather than writing an upcaster:

```rust
#[derive(Serialize, Deserialize)]
enum TicketEvent {
    Opened {
        subject: String,
        #[serde(default)]
        priority: u8, // old events deserialize as 0
    },
}
```

Use `Option<T>` with `#[serde(default)]` when old events must remain distinct
from an explicit zero or default value. Bump `SCHEMA_VERSION` after adding the
field so materialized views rebuild with the new shape.

### Event upcasters

When an event structure changes incompatibly and a default would be misleading,
use `cqrs_es::persist::EventUpcaster` (such as `SemanticVersionEventUpcaster`)
to transform old payloads at load time and bump `DomainEvent::event_version()`
for newly emitted events. `StoreBuilder` does not register `EventUpcaster`s
directly: pass ordered `Box<dyn EventUpcaster>` values to deterministic
multi-aggregate projections, or register them on
`cqrs_es::persist::PersistedEventStore::with_upcasters`.

## Testing

Downstream crates must enable `features = ["test-support"]` on `event-sorcery`
(typically in `[dev-dependencies]`) to import these helpers. Choose the lightest
helper that exercises the boundary under test:

- `event_sorcery::replay::<Entity>(events)` -- pure fold of `originate` and
  `evolve` with no command handler or database.
- `event_sorcery::TestHarness::<Entity>::new()` -- BDD-style `given` / `when`
  command decision testing without storage or workers.
- `event_sorcery::TestStore::<Entity>::new()` -- in-memory `Store::send` and
  `Store::load` across multiple commands.
- `event_sorcery::test_store::<Entity, _>(backend)` -- real SQLite or PostgreSQL
  persistence without reactors or materialized views. Use `StoreBuilder` when
  testing views or reactors.

## Forbidden patterns

- **Never write to or query `events` or view tables with raw SQL in application
  code.** Emit events through `Store::send` and read views through
  `MaterializedView` (`load`, `load_all`, `filter`). Direct writes break
  sequence numbering, optimistic concurrency, and reactor delivery.
- **Never modify or delete retained events.** Emit compensating events for
  corrections; only explicit compaction policies prune snapshot-covered history.
- **Never perform external I/O in `initialize`, `transition`, `originate`, or
  `evolve`.** Pass observations on the command and use `Effect::Dispatch` for
  atomic durable work.
- **Never implement `cqrs_es::Aggregate` or construct `Lifecycle` directly.**
  Implement `EventSourced` and wire stores through `StoreBuilder`.
- **Never build multiple `Store<Entity, Backend>` instances for the same entity
  type.** Build one store at startup with all reactors attached via `.with()`
  and share it; a second store silently bypasses the first store's reactors and
  views.

## Event compaction

`Retain` keeps the complete stream. `CompactAfterSnapshot` permits removing all
events through the snapshot checkpoint. `RetainLast { events }` additionally
protects a trailing window per stream. Both preserve every event newer than the
snapshot, even when the unsnapshotted tail exceeds the window. Without a
snapshot, nothing is removed.

A retained stream can rebuild its view from events. `catch_up` processes missing
events; `rebuild(&id)` reconstructs one row and `rebuild_all` reconstructs the
view. A compacted stream may depend on its snapshot for the entire removed
prefix. Never delete that snapshot or assume changing the policy to `Retain`
restores missing history. A schema version bump cannot reconstruct missing
events. Startup rejects a version change for a registered compactable entity
even if compaction has not yet removed any events.

For a dense stream through sequence 10 with a snapshot at 7, a trailing window
of five protects events 6 through 10. A window of two still keeps event 8: only
events covered by the snapshot can be removed.

```text
sequence                 1 2 3 4 5 6 7 | 8 9 10
Retain                   + + + + + + + | + + +
RetainLast { events: 5 } - - - - - + + | + + +
RetainLast { events: 2 } - - - - - - - | + + +
CompactAfterSnapshot     - - - - - - - | + + +

+ retained    - eligible for removal    | snapshot boundary
```

## CQRS dependency for external backends

Cargo treats registry and Git packages as distinct even at the same version. The
repository and framework must agree on the identity of `cqrs-es` or their
repository traits and event types will not match. For a registry requirement,
use the [simple example's root manifest](../examples/simple/Cargo.toml) as a
reference. Cargo ignores patches in dependencies' manifests. A root patch is
eligible only if the pinned package satisfies the backend's dependency
requirement. Otherwise select a compatible backend or update its dependency
before using the patch.

Check `cargo tree -i cqrs-es` at the application root. A single package identity
is necessary but does not implement snapshot semantics. A custom repository's
`persist_with_snapshot` must preserve both
`SerializedSnapshot::current_sequence` (the checkpoint) and `current_snapshot`
(the update counter). The default adapter's older tuple cannot carry both. See
[ADR 0013](../adrs/0013-snapshot-checkpoint-dependency.md).
