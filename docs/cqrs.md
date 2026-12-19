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

Command handlers decide what should happen. Event application reconstructs
state, including during replay. Put observations such as the current time on the
command and persist them in events if the fold needs them later.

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
Prepare library storage with `PersistenceBackend::bootstrap_persistence` or the
adapter's complete migration set. Applications supply their own view tables.
Build one store per entity type at startup and share it. Only the reactors
attached to the store handling a command see that dispatch.

- `type Materialized = Nil` and `MATERIALIZED_VIEW = Nil` give you a store.
- `type Materialized = Table` and `MATERIALIZED_VIEW = Table("ticket_view")`
  give you a store and a `MaterializedView`. The table name must match the
  application schema. Select `CompactionPolicy::Retain` for these entities.

Given a prepared SQLite pool and the ID of an open ticket:

```rust
let (store, tickets) = StoreBuilder::<SupportTicket, _>::with_backend(
    sqlite_es::SqliteBackend { pool: pool.clone() },
)
.build()
.await?;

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
- Implement `Job::submit` and `Job::reconcile`. A later claim must determine
  what happened to the first request before issuing another. Supply the origin
  store and dependencies through `JobInput`.
- For independent work, implement `StandaloneJob::perform` and enqueue through
  `JobRuntime`. Do not enqueue an entity job this way: the origin would have no
  dispatch to settle.

Reconciliation returns `Settled` only for an established outcome. `NotSubmitted`
permits submission; `Indeterminate` defers it. Duplicate tolerance alone is not
proof of success. The examples use a simulated notification result, not a
delivery check.

Build `JobRuntime` over the same storage and register the jobs with
`build_supervised_worker!`. The example runs both `NotifyClosed` and a
standalone `SweepStaleTickets` worker. See the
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
        W->>T: Deliver successful verdict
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
only for an `IdempotentReactor`. The
[SQLite contention notes](sqlx.md#sqlite-contention) explain which errors
qualify. If a command and a job must commit together, use dispatch rather than
enqueueing from a reactor.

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
