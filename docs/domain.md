# Domain Model

Use these terms in the Rust API and its documentation. For a working example,
see the [entity guide](cqrs.md). The [system specification](../SPEC.md) defines
storage and execution guarantees.

## Commands and events

- **Entity**: a domain type implementing `EventSourced`. One instance is the
  consistency boundary that `cqrs-es` calls an aggregate. `Lifecycle` adapts the
  entity to `cqrs-es` internally; it does not belong in public bounds.
- **Aggregate type**: `EventSourced::AGGREGATE_TYPE`, a stable persisted name
  such as `Order`. Renaming a Rust type must not change this identifier.
- **Aggregate ID**: `EventSourced::Id`, a domain-specific identifier with a
  stable `Display` and `FromStr` round trip. The type and ID identify one
  stream.
- **Command**: a request, named in the imperative (`PlaceOrder`). `initialize`
  handles a command for a missing entity; `transition` handles a live one. Both
  return an `Effect` or a domain error. Commands carry any observations needed
  to decide the outcome, such as a timestamp.
- **Event**: a fact, named in the past tense (`OrderPlaced`). Keep the
  `DomainEvent::event_type()` identifier stable, conventionally
  `EventEnum::Variant`. Use `event_version()` to distinguish payload formats.
  Correct prior facts with new events rather than rewriting history.
- **Event application**: `originate` constructs initial state from a creating
  event. `evolve` derives the next state from existing state and an event.
  Neither method performs external work.

## Persistence and recovery

- **Event store**: the authoritative history in the SQLite or PostgreSQL
  `events` table. The sequence orders events within one stream. Comparing
  sequence numbers from different streams does not establish commit order.
- **Persistence backend**: `PersistenceBackend` supplies repository access and
  explicit library storage setup. `EventBackend` also supports durable jobs. The
  native adapters are `sqlite-es` and `postgr-es`.
- **Store**: `Store<Entity, Backend>` sends commands to typed IDs.
  `StoreBuilder` connects the backend, materialized view and reactors at
  startup.
- **Snapshot**: entity state through a particular event sequence. The covered
  sequence identifies where replay resumes; the snapshot version protects
  concurrent updates. They are separate counters.
- **Compaction**: removal of snapshot-covered events under an explicit
  [retention policy](cqrs.md#event-compaction). A snapshot may be the only
  remaining record of the state derived from a removed prefix.
- **Schema version**: `EventSourced::SCHEMA_VERSION` identifies the entity
  schema checked at startup. It is distinct from the version of an individual
  event payload and from a snapshot's update counter.

## Reading and reacting

- **Projection**: state derived from events. A projection can combine streams
  only if its inputs and any required ordering are available during replay.
  [ADR 0014](../adrs/0014-replayable-multi-aggregate-projections.md) describes
  the separate multi-aggregate design.
- **Materialized view**: `MaterializedView<Entity, Backend>` stores one entity's
  state per ID. Native Rust stores support this on SQLite and PostgreSQL. The C
  ABI uses SQLite. `ViewBackend` supplies the underlying view repository.
- **View table**: an application-owned table for derived state. Use snake case
  and the `_projection` suffix, or `_view` for a simple materialized view.
  Declare it with `type Materialized = Table` and, for example,
  `const MATERIALIZED_VIEW: Table = Table("order_view");`.
- **Reactor**: an event handler that can perform work, such as sending a command
  to another entity. Repeating a reactor can repeat its effects. See
  [reactor retries](cqrs.md#reactors).

## Durable work

- **Effect**: the command decision. `Effect::Events` records domain events;
  `Effect::Dispatch` starts one job and records its dispatch atomically.
- **Job**: work requested by an origin entity. `DispatchedJob` tracks the
  operation on the entity. `DispatchEvent` records its transitions and
  `DispatchOutcome` carries the worker's verdict back to the origin.
- **Standalone job**: work without an origin entity. A `StandaloneJob` runs
  `perform`. Only enqueue work without an origin directly through `JobRuntime`.
  Entity jobs also implement `StandaloneJob`, but require `Effect::Dispatch` so
  the origin has a recorded request to settle.
- **Keyed job**: standalone work with a caller key scoped to `KeyedJob::KIND`.
  `JobRuntime::dispatch` reserves the key. `JobRuntime::load` returns a
  `RecoveredJob` with the original payload and its `DispatchStatus`.
- **Delivery-only claim**: authority to deliver a recorded entity verdict, not
  to execute the operation again. The execution claim limit does not apply.
- **Claim**: time-limited authority to execute and settle a job. Renewal extends
  that claim. Reclaim replaces it. Neither guarantees exactly-once execution of
  an external request.

See the [durable job contract](../SPEC.md#durable-jobs-and-apalis) for the
separate claim and failure budgets, deferral and reconciliation.

## Naming conventions

- **Hide `cqrs-es` names in public APIs**: expose `EventSourced`, `Store`,
  `MaterializedView`, `Projection`, and `Reactor` rather than `Aggregate`,
  `Query`, `View`, or `CqrsFramework`.
- **Keep `AGGREGATE_TYPE` permanent**: use PascalCase matching the domain type
  (`"SupportTicket"`, `"Order"`). Never change it after events are persisted.
- **Name event types `EventEnum::Variant`**: keep `DomainEvent::event_type()`
  stable and bump `event_version()` when a variant's payload format changes.
- **Suffix derived tables `_projection` or `_view`**: use snake_case matching
  `Entity::MATERIALIZED_VIEW` (`"order_view"`, `"totals_projection"`).
- **Store domain types in errors**: carry typed identifiers (`InvalidOrder(OrderId)`)
  rather than formatted strings.
- **Keep renames complete**: when renaming a concept or type, update variables,
  parameters, helpers, and docs together so no stale vocabulary remains.
