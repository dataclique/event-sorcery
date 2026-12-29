# event-sorcery 0.4.0 system specification

This specification defines the shared Rust engine and its language bindings. The
key words MUST, MUST NOT, SHOULD, SHOULD NOT, and MAY are to be interpreted as
described in RFC 2119.

This specification takes precedence over conflicting implementation,
documentation, and architectural decisions. Existing behavior that is not
changed here remains the compatibility authority and MUST be captured by tests
before it is moved.

## Status and scope

`event-sorcery` 0.4.0 is one existing Rust implementation exposed through two
typed language surfaces:

- the current native Rust API; and
- an idiomatic Haskell binding over a versioned C ABI.

Data Clique Software Design FZCO maintains the open-source
`dataclique/event-sorcery` repository.

The shared engine MUST be extracted from the implementation already present in
this repository. It MUST continue to build on:

- `cqrs-es` for aggregate execution, event persistence contracts, snapshots, and
  query dispatch;
- Apalis for native Rust worker hosting and task execution;
- `sqlite-es`, SQLx, and SQLite for the existing SQLite persistence path; and
- the existing event-sourced job, dispatch, reactor, projection, schema, and
  delivery implementations.

Additional storage backends extend its repository contracts, not its execution
or lifecycle semantics. Neither permits a second event store, queue, workflow
engine, or set of durable decisions.

## Goals

- Make the existing Rust implementation the only production implementation of
  persistence and durable state transitions.
- Preserve the native Rust domain API while routing it through a reusable,
  erased engine facade.
- Provide Haskell users with the same domain capabilities through idiomatic
  Haskell types and a thin FFI adapter.
- Keep domain folds and handlers in the language where the domain is written.
- Make cross-language behavior testable against the same shared engine and
  persistence implementation.
- Keep the Nix development and release graph reproducible for both languages.

## Non-goals

The following are explicitly out of scope for 0.4.0:

- replacing `cqrs-es`, Apalis, `sqlite-es`, SQLx, or SQLite;
- replacing the current JSON persistence representation merely to support an
  FFI;
- introducing a parallel `JobRecord`, job kernel, queue schema, event schema,
  snapshot model, or checkpoint model;
- redesigning `ClaimId`, claim sequence routing, retries, leases, fencing, or
  dispatch settlement;
- adding a general broker, transport, or outbox framework;
- maintaining the standalone Haskell storage implementation; and
- making Haskell reproduce Rust storage or job decisions.

Any such change requires a separate specification and compatibility decision.

## Persistence backends

Database independence follows `cqrs-es`: `PersistedEventStore` is generic over
`PersistedEventRepository`, concrete database repositories implement
persistence, and `ViewRepository` defines read-model storage separately.
Additional backends MUST extend these repository contracts and event-sorcery's
existing backend boundary, not introduce another execution engine or
backend-selection framework.

The library MUST provide SQLite and PostgreSQL repositories that satisfy these
shared persistence contracts.

Database-specific SQL and transaction mechanisms MAY differ. Command validation,
job-event construction, and durable lifecycle decisions MUST remain shared
library code. Adding a backend MUST preserve existing backend behavior,
migrations, and stored data. The Rust 0.6 crate split moves backend-specific
constructors and types to their owning adapters without compatibility shims. It
does not change the C ABI.

The framework and shared core MUST NOT depend on database adapters or drivers,
including in their test builds. Each adapter MUST own its concrete repository
and startup wiring. Rust applications opt in by selecting an adapter and passing
its backend to the framework. Neither adapter may pull in the other's driver.

Backend type parameters MUST NOT have implicit database defaults. Named type
annotations specify the backend; constructors MAY infer it from their inputs or
backend-specific implementation.

Shared indexed-query contracts and SQL lowering MUST live in a focused neutral
workspace crate, not in a storage backend or the temporary CQRS fix fork.
Existing SQLite query imports MUST remain available through reexports of those
shared definitions. Repositories retain database execution and pool ownership.

Each persistence implementation MUST:

- Bootstrap library-owned event, snapshot, and job-queue storage through
  versioned migrations. Reapplying bootstrap MUST preserve existing data.
- Persist and reload the existing serialized event and snapshot values. Stream
  identity and sequence remain the event uniqueness key. Numeric conversions
  MUST fail explicitly rather than truncate or substitute a value.
- Validate expected stream versions under the transaction's concurrency
  protection, including an empty stream. Competing writes from one expected
  version MUST NOT both succeed. Conflict results MUST remain distinguishable
  from unrelated constraint and infrastructure failures.
- Commit aggregate events, optional snapshot updates, dispatched-job events, and
  their queue seeds in one transaction. A standalone enqueue MUST commit its job
  event and queue seed together through the same storage path.
- Preserve snapshot version and covered-sequence semantics. An independent
  snapshot write MUST NOT cover events beyond the committed stream version.
- Roll back the entire transaction on a pre-commit failure. A cancellation-safe
  guard MUST own the transaction from acquisition through explicit commit or
  rollback. Dropping it before commit MUST release database resources safely; no
  open transaction may return to the connection pool. An uncertain commit result
  MUST NOT be reported as a confirmed success.

The existing `job` event stream remains the lifecycle authority and
`job_queue_projection` remains a derived projection. Every backend MUST use the
existing crate-owned job preparation rather than define another event or queue
model. All writes belonging to a command MUST join the repository's persistence
transaction; enqueueing after that transaction commits does not satisfy
atomicity. Backend implementations MUST expose their supported capabilities
explicitly and MUST NOT satisfy contracts with success-returning stubs. Existing
`EventBackend` implementations MUST retain their method contracts. Applications
MUST resolve the framework and backend to one compatible CQRS package source; a
matching version number alone does not unify registry and Git identities. For
registry-based 0.5.0 backends, apply the framework’s pinned CQRS patch at the
application workspace root. With that dependency alignment, existing backend
source remains compatible.

Each backend's tests MUST use its real storage implementation to prove event and
snapshot reload, optimistic conflict, atomic command/enqueue success, rollback
after injected write failures, and competing writes. Existing backend
regressions and ordinary project checks remain required. Tests MUST fail visibly
when required storage is unavailable rather than silently skip.

## Projections and materialized views

A projection derives state from committed events. The event store is the sole
authority for event-sourced facts. Neither the library nor its consumers may
change those facts by writing directly to a projection or another store. Replay
must reconstruct the same state from the recorded history; an index, cache, or
materialized view must not contain independently mutable facts needed for
correctness.

A materialized view persists a projection for queries; mirroring one aggregate
instance per row is one specialization, not the general projection abstraction.
The aggregate-state API MUST use `MaterializedView` terminology. Its breaking
rename MUST include a package version bump without compatibility aliases, while
preserving physical table names and stored data.

General multi-aggregate projections MUST use a synchronous deterministic fold
over serializable state with a typed error, separate from the asynchronous
`Reactor` trait. The caller supplies the initial state. Replay MUST NOT perform
external effects or query present-day state as a substitute for recorded inputs. Typed dependency
events MUST support exhaustive synchronous dispatch in `deps!` order. Only the
selected handler runs, and its result is returned directly. Asynchronous reactor
dispatch remains available.

A durable ordered event feed MUST provide reproducible cross-stream ordering.
Its entries reference the existing event store and commit atomically with their
events through the existing writer. Serialized transactional append ordering
MUST prevent a consumer from checkpointing beyond an earlier event that can
still commit. Timestamps and uncoordinated sequence allocation are insufficient.
Feed order MUST preserve each aggregate stream's sequence, including events
written in the same transaction. Ordering metadata is authoritative, not a
disposable projection.

Projection storage MUST atomically persist its JSON payload, optimistic version
and consumed feed position, with a distinct projection schema version. Failure,
cancellation and competing processing MUST NOT advance a checkpoint without its
corresponding state. Rebuilds MUST use retained history through a captured
committed boundary and MUST NOT expose incomplete state as successfully rebuilt.
Publication MUST use the same competing-processor fence as live processing and
MUST NOT replace a newer consumed position with an older one. A stale rebuild
must catch up or retry before publication rather than regress visible state.
Activation over historical events requires an explicit bootstrap policy; missing
historical cross-stream order MUST NOT be silently fabricated.

Applications MAY create additional derived tables. Such tables MUST remain
reconstructible from durable inputs: required observations, adjustments and
configuration must be recorded, and required history must survive compaction.
Ordinary effectful reactors MUST NOT be replayed during reconstruction.

### Committed event feed

#### Feed read contract

The following signatures specify the required committed-feed contract, not
methods available in the current release. `EventBackend` currently exposes
`event_head` and `read_events` over `EventPosition`. Those methods do not
provide generation-scoped references or detect missing history.

```rust,ignore
pub trait PersistenceBackend: Clone + Send + Sync + 'static {
    // ... repository, bootstrap, and reconciliation methods ...

    fn committed_head(
        &self,
    ) -> impl Future<Output = Result<CommittedHead, CommittedReadError<sqlx::Error>>> + Send;

    fn read_committed(
        &self,
        after: Option<CommittedPosition>,
        through: CommittedPosition,
        limit: NonZeroUsize,
    ) -> impl Future<Output = Result<Vec<CommittedEventRef>, CommittedReadError<sqlx::Error>>> + Send;

    fn load_committed(
        &self,
        reference: &CommittedEventRef,
    ) -> impl Future<Output = Result<SerializedEvent, CommittedReadError<sqlx::Error>>> + Send;
}

#[non_exhaustive]
pub enum CommittedHead {
    /// The active generation has no committed events.
    Empty { generation: FeedGeneration },
    /// The last position committed in the active generation.
    At(CommittedPosition),
}

impl CommittedHead {
    /// The generation of this head, whether empty or nonempty.
    pub fn generation(&self) -> FeedGeneration;
}

pub struct CommittedPosition {
    generation: FeedGeneration,
    position: NonZeroU64,
}

pub struct CommittedEventRef {
    /// Resume cursor in the committed feed, not an aggregate sequence.
    pub position: CommittedPosition,
    /// Existing aggregate type and ID identifying the event stream.
    pub stream: StreamIdentity,
    /// Sequence of the referenced event within that stream.
    pub sequence: NonZeroUsize,
}

#[non_exhaustive]
pub enum CommittedReadError<StorageError> {
    Inactive,
    ForeignGeneration,
    InvalidRange,
    InvalidLimit,
    IncompleteHistory(HistoryFault),
    Storage(StorageError),
}

#[non_exhaustive]
pub enum HistoryFault {
    MissingAnchor,
    InvalidMetadata,
    MissingBoundary(CommittedPosition),
    BrokenPredecessor { expected: Option<CommittedPosition>, next: CommittedPosition },
    MissingReference(CommittedPosition),
    ReferenceMismatch(CommittedPosition),
    MissingEnvelope(CommittedPosition),
    InvalidEnvelope {
        position: CommittedPosition,
        source: EnvelopeDecodeError,
    },
}
```

`FeedGeneration` is an opaque, durably stored UUID. A position is
generation-scoped, persistable and comparable for equality; callers cannot
construct one from an offset or use arithmetic to infer coverage. Its storage
number is positive and bounded by `i64::MAX` on both backends. Check all numeric
conversions, including the page limit; reject out-of-range values without
truncation. Use the existing `StreamIdentity` and `SerializedEvent`. Typed
history faults identify the location of the failed check. `EnvelopeDecodeError`
is a typed wrapper for the validation or decoding cause, not a string message.
Backends that have not activated a committed feed return
`CommittedReadError::Inactive`.

#### Persistence and writer contract

Use a singleton active feed state (generation and nullable committed anchor) and
`committed_events` in the same database as `events`. Each feed row stores its
generation, positive position, optional predecessor position, and the existing
`(aggregate_type, aggregate_id, sequence)` key. `NULL` predecessor means
genesis. Enforce unique positions and unique referenced event identities, and
allow only one successor per predecessor (including genesis). Protect
references, anchor state, and event targets from deletion or mutation. No event
envelope is copied and the existing `events` schema is unchanged.

Acquire the common database-wide append lock before allocating any position and
hold it until transaction completion. Coordinate the lock order with other
existing locks so all writers take them in the same order. In SQLite use the
serialized writer transaction; in PostgreSQL use a transaction-scoped lock
shared by all writers. Under that lock, link the first new reference to the old
anchor and each subsequent reference to the preceding new one. Positions must
increase, but may have gaps. Preserve stream-local sequence order, including
across chunks within one transaction. Each appended event gets exactly one
reference; commit the new anchor with all event, snapshot, and job queue writes
in that transaction. A transaction with no events does not advance the anchor.
Exhausted position space fails the append without any partial write.

Coverage includes PostgreSQL repository writes, native commands, transactional
job seeds from dispatch and standalone enqueue (including encoded enqueue),
direct job claim and abandon, and schema registry events appended in the startup
recovery transaction. PostgreSQL job writers acquire the feed fence before
taking queue locks; claims take the queue table lock before the row lock. The
registry append uses a separate transaction-bound repository path and must join
the same append-lock protocol without opening a second transaction. If the
initial registry check finds a matching version, startup holds the registry lock
through materialized-view catch-up but takes no feed lock and appends nothing.
If the version differs, startup releases the initial registry lock before taking
the feed lock, then reads the registry again under both locks before making
changes.

SQLite covers CQRS repository and native/binding commands, dispatch and
standalone job writes, and direct claim/abandon writers. Any additional job
event writer present when an adapter integrates the feed must also participate.
Custom event tables are outside the first feed contract; refuse activation if a
writer in the store's replay scope can route to an uncovered table. Snapshots
and projection updates are not feed entries. Before activation each adapter must
enumerate the inserting routes and covered tables and verify an enforceable
fence against older writers and uncovered table configurations. The fence must
remain in effect on reopen. The append lock does not fence a writer that never
takes it.

##### Uncertain writer commits

The feed does not identify write attempts. After losing a commit
acknowledgement, report a typed unknown commit outcome and do not automatically
retry the write. The presence of the expected event key, even with an identical
envelope and feed reference, proves that an event committed, not which attempt
committed it. Its absence does not prove rollback while the original transaction
could still commit. Confirm rollback only with definitive evidence from the
transaction, not by reading an empty range. Resume reading from durable state
without attributing any matching event to the uncertain attempt.

Apply the same rule to an independent snapshot write: matching coverage,
snapshot version and payload do not identify the writer, and the write has no
feed entry. This contract neither adds durable attempt receipts nor guarantees
that an uncertain outcome can be resolved. A caller that requires definitive
attribution needs a separate attempt-identity contract before allowing retries
based on that attribution.

#### Activation and retention

Activation is explicit and serialized with writes. It succeeds only for a
provably fresh store: trusted provisioning creates the event schema in a new
database before granting writer access and records an inactive feed lifecycle
marker there. Do not create this marker retroactively on an existing store.
Check for legacy events, snapshots, or other durable evidence of prior history
under the append lock. An empty `events` table alone does not establish
freshness. Exclude legacy writers before activation and ensure they cannot write
afterward. Refuse with a typed activation error distinguishing legacy history,
unknown provenance or incompatible writers.

Commit the marker's transition to active with initialization of the separate
anchor record for the same generation. Failure or cancellation before commit
leaves activation unchanged. Reopen an intact active generation without
reinitializing it. Active marker with missing anchor is `MissingAnchor`; absent
or inconsistent lifecycle metadata on reopen is `InvalidMetadata`. Do not invent
a new generation for a damaged store.

Retain every reference and its envelope for the active generation. Reject a
compaction or deletion policy that would remove either; snapshots and consumer
progress do not authorize pruning. The adapter must reject supported deletion or
mutation paths even for references already consumed. Protecting the full feed is
a storage invariant, not a promise that each page scans previously consumed
history. Backup and restore must preserve events, snapshots, generation, anchor,
references, and projection state from one consistent database point, or discard
the projection state and rebuild from a verified complete restored feed.
Invalidate all external checkpoints unless the restore procedure can verify they
belong to the same consistent backup. A matching generation UUID alone is not
proof. Never combine components from separate restore points. This detects
broken links, missing anchors and missing required data; it is not a
tamper-proof log or a detector of a coherent rollback of the entire store.

#### Bounded replay and failure

Decode durable cursors before seeking: reject malformed generations, zero and
out-of-range positions. Within one consistent storage read per call, validate
lifecycle metadata and the live anchor first, then input generations, then range
and limit, then endpoint/reference rows and contents. Use `MissingAnchor` for an
absent anchor record or anchor target, `InvalidMetadata` for malformed stored
feed data, `InvalidRange` for reversed bounds or a boundary beyond the live
anchor, and `MissingBoundary` for an absent in-range endpoint. Use
`InvalidLimit` only for an unrepresentable requested page size. A foreign
reference fails with `ForeignGeneration` before its row is looked up.

- `committed_head` reads the independent anchor, never `MAX(position)`. Return
  `Empty` only for an active generation with a valid empty anchor and no feed
  entries. An inactive or damaged feed is not empty. A nonempty anchor must
  identify an existing reference. A reference beyond the live anchor is
  inconsistent metadata, not additional committed history.
- `read_committed` returns at most `limit` references in `(after, through]`.
  `None` means genesis. Reject a foreign generation, reversed bounds, a boundary
  beyond the live anchor, or a missing endpoint. Validate the live anchor and
  both endpoints even for a full page or equal bounds. Equal validated bounds
  return an empty page. In a consistent read, check each predecessor against the
  preceding position (initially `after`, or genesis) and ensure the page reaches
  `through` unless it is full. An empty page before `through` is incomplete
  history. A page never includes later appends. Do not filter by dependency
  here.
- `load_committed` rechecks the stored reference against the supplied position,
  generation and event key, and loads the matching envelope in one consistent
  read. Missing or changed references and missing or invalid envelopes fail;
  they are not skipped. Load every reference before applying dependency filters,
  so missing history outside a projection's dependencies still fails replay.
  Validate the serialized storage envelope here; decoding a relevant event's
  domain payload is the consumer's responsibility.
- With append-only retention, separate reader calls need no pinned database
  snapshot. Each call detects loss in the boundaries, links, references and
  envelopes it is required to validate, not arbitrary corruption outside that
  scope. For example, after consuming through position 3, a read from 3 through
  4 does not revalidate position 2. A full rebuild or restore verification must
  traverse from genesis to the captured anchor and load every envelope; it must
  detect that missing reference or envelope. Once history loss is known, stop
  consuming the damaged generation until it is restored and verified. Do not
  return successful partial pages on a validation or storage failure.

The consumer captures one head per catch-up or rebuild. It loads references in
order and advances progress past irrelevant events only after validating them.
It publishes state and checkpoint atomically; a rebuild publishes nothing until
it reaches the captured boundary. A stale rebuild cannot replace a newer
checkpoint. On a write failure or cancellation before commit neither state nor
checkpoint advances. After an uncertain commit acknowledgement, reread durable
state before retrying; neither success nor failure may be inferred from the lost
acknowledgement.

The consumer must not reapply a durable checkpoint, publish incomplete rebuilds,
or retry uncertain writes blindly. Test reconciliation for both
committed-with-lost-acknowledgement and aborted outcomes.

#### Storage acceptance cases

Run these cases against each adapter’s real storage:

- Reopen an intact feed with its original generation, then fault-inject loss of
  the separate anchor record and verify `MissingAnchor`.
- Race an incompatible writer with activation and try that writer again after
  activation. Refuse activation or reject the incompatible append; no active
  feed may coexist with an unreferenced committed event.
- Capture a head, append another event, then remove the live anchor's target.
  Paging through the older head must fail even if both requested endpoints still
  exist.
- Restore a consistent backup and present a later external checkpoint from the
  same generation. The restore procedure must reject that checkpoint.
- Run PostgreSQL startup recovery that records a schema registry event. Its
  event, reference and anchor update must commit with recovery. Force recovery's
  transaction to roll back and verify none of those writes become visible.
- Consume a prefix, then try to delete an interior reference and its envelope
  through supported storage paths. Both deletions must be refused. Separately,
  inject loss before the cursor outside those paths: a suffix read is not a full
  audit, but verification from genesis must fail for either deletion.
- Exercise an append that commits with a lost acknowledgement and an append that
  aborts with no definitive acknowledgement. In the second case, let a competing
  writer commit an identical event at the same key. The original call reports
  unknown in both cases, never attributes the competing write to itself, and
  does not retry automatically. Repeat for a snapshot-only write with identical
  coverage, version and payload; neither attempt advances the feed.

| Case                                                                                  | Required result                                                                                             |
| ------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------- |
| Fresh, legacy, snapshot-only and unknown-provenance stores                            | Only the verified fresh store activates; incompatible writers cannot bypass activation.                     |
| Paused writer before commit, competing writer and reader                              | No later head becomes visible while the earlier transaction can still commit.                               |
| Rollback after allocation, then a successful append                                   | Neither rolled-back row nor anchor change is visible; the allocator gap does not prevent replay.            |
| Every writer route, chunked batches and dispatched job seeds                          | One reference per committed event; stream order preserved; snapshot or queue failure rolls everything back. |
| Empty head, bounded pages, later appends and restart                                  | Pages stop at the captured anchor and resume strictly after the supplied cursor.                            |
| Missing interior reference, missing tail or lost anchor                               | Typed refusal; no apparently successful shortened replay.                                                   |
| Reference or envelope disappears between page and load, including an irrelevant event | Typed refusal from the reader, even for a reference outside the consumer's dependencies.                    |
| Foreign generation, reversed bounds and out-of-range persisted values                 | Typed rejection, no seek from an invented checkpoint.                                                       |
| Retention request and consistent backup/restore                                       | Required data cannot be pruned; restored replay yields the same order through its restored head.            |
| Cancellation before commit and uncertain commit acknowledgement                       | No partial write; unknown writer outcomes are reported as unknown and are not retried automatically.        |

### Projection instances and persistence

#### Fold and decoding

Expose the deterministic fold trait as `event_sorcery::Projection` after the
aggregate-state type is renamed to `MaterializedView` as specified above. The
old aggregate-state `Projection` name does not remain as a compatibility alias.

```rust,ignore
pub trait Projection: Dependent + Serialize + DeserializeOwned + 'static {
    type Error: std::error::Error + Send + Sync + 'static;

    fn apply(
        self,
        event: <Self::Dependencies as EntityList>::Event,
    ) -> Result<Self, Self::Error>;
}
```

`Self` is the checkpointed projection state. `apply` consumes it and returns the next
state so it can reuse allocations. The adapter retains a reproducible genesis
value for the registered revision. It clones that value only when starting
without a row or rebuilding. A saved state always wins on catch-up, even if it
looks empty. Persist any configuration needed by later transitions in `Self`.
Replay requires `Clone` for genesis and `PartialEq` to verify JSON round trips.
A failed fold discards the candidate without publishing it. The fold uses only
its state and the typed event. It must not read clocks, query current
aggregates, dispatch commands or perform I/O. Ordinary reactors are not invoked
during catch-up or rebuild. Reactor notifications may wake the processor but
never determine order.

The framework loads and validates every reference and envelope before filtering.
An undeclared aggregate type is irrelevant. For a declared type, parse the
stored aggregate ID using the dependency's ID contract, resolve and upcast the
event with the registered decoder for its stored type and version, then inject
the typed pair into the existing `deps!` union. Unknown event types or versions
for a declared aggregate, invalid IDs and failed upcasts are decoding errors,
not irrelevant events. Duplicate registrations for the same stored aggregate
type are invalid. Upcasting never changes the feed position or aggregate
identity. The decoder and its upcast rules are part of the versioned
deterministic inputs.

#### Registration and row identity

Bind each adapter handle to one event store and one registered instance.
Deployment proposes bindings, but a framework-owned registry in the event store
database is authoritative. It uniquely reserves the application routing key and
opaque `ProjectionId` (ULID), and binds them to an immutable projection kind and
qualified caller-owned table. Restart resolves the same key to the same ID. Only
explicit registration can reserve a new key and ID; it does not insert a
projection row. Reopen requires an existing active binding, validates
compatibility, and never creates or changes a binding. A missing or retired
binding is an error; an active binding without a row is valid. Conflicting
registration proposals cannot replace the binding that wins. Manifest removal
does not delete a binding. Explicit retirement prevents publication and reserves
both identifiers in the retained registry history. Only schema and configuration
can change on an active binding.

The caller owns table creation and migrations. The framework validates table
identifiers before generating SQL: an unqualified name must match
`[a-z][a-z0-9_]*_projection`, be at most 63 ASCII bytes, and resolve to the
intended table in the configured namespace, not through a mutable search path.
In PostgreSQL, the qualifier is a schema name. In SQLite, it is the name of the
SQLite database containing the event store and registry, normally `main`. Quote
identifiers and bind values. Reject missing tables or incompatible columns and
primary key; do not create a fallback table.

Each table has one row per ID. Store the ID as canonical ULID text with a
primary key; store a schema version and a write version as positive integers
bounded by `i64::MAX`. Persist immutable configuration identity separately from
the schema version. Store the feed generation even for a null checkpoint, and
encode a non-null checkpoint as the positive signed 64-bit position alongside
its generation. A shared storage codec reconstructs the feed’s opaque cursor
from that pair and rejects malformed values or a generation mismatch. Ordering
is storage-only and within one generation. Restore follows the feed provenance
rules; a matching generation does not validate an external checkpoint. When
restoring without projection rows, preserve the registry (including retired
routing keys and IDs) and required immutable configuration inputs at the same
restore point as the feed. Only the derived rows are discarded. A consistent
restore brings back the registry as of that point: a backup before registration
has no binding, and a backup before retirement can contain the active binding.
Resolve instances and replay inputs from the restored data, not the current
deployment manifest. Missing required data must not be treated as a new
registration or default inputs.

Before resuming processing, the restore procedure must ensure that pre-restore
operations cannot continue or publish to the restored store, even if their
commit outcome was unknown. Discard their candidates whether or not projection
rows were retained. Start again from restored state; matching metadata does not
establish that an in-flight replay used the restored feed.

Store the payload as JSON (JSONB or validated JSON text); the caller receives
the typed payload. The row's logical columns are `projection_id`,
`schema_version`, `configuration_revision`, `write_version`, `feed_generation`,
`checkpoint_position` and `payload`. Only `checkpoint_position` is nullable. A
saved genesis state is a real row, not an absent row.

Each schema version names one interpretation of the payload, dependency set,
decoder/upcaster set and fold. The configuration identity is an immutable
revision key resolving to durable, recoverable inputs; a revision key without
its inputs is insufficient. Store those inputs in immutable versioned
configuration records or recorded events. A configuration change that affects
replay requires a new revision, never editing the inputs behind an existing
revision. If configuration changes over event time, record those changes as
events rather than consulting current settings. On open or reopen, select the
fold, dependency set and ordered decoder/upcasters for the registered kind and
schema version, and construct them from the inputs resolved by the registered
configuration revision. The caller must construct the supplied fold and decoder
from those resolved inputs, including when reopening after restore or preparing
a cutover. The framework checks definition identity, required inputs and state
compatibility. Before replay, check the definition's identity and required
inputs against the registry and reject missing inputs or incompatible state.
Catch-up cannot mix interpretations. To change schema or configuration, rebuild
from genesis using the proposed interpretation while the old registration and
row remain public. The cutover transaction installs both the new active
registration and replacement row, or neither. Rebuild validates old row metadata
without decoding its old payload. Each active registration has a non-reusable
token, distinct from configuration and write versions. Use a new token at
cutover even when returning to a previous configuration. Retirement invalidates
the token. Reject schema downgrades.

##### Configuration cutover

Use `rebuild_with` on the active instance's adapter to change its schema or
configuration. It uses the same rebuild path as `rebuild`, but takes an explicit
replacement definition and can return a different payload type. Plain `rebuild`
uses the current definition and cannot change the registration. Opening a handle
never performs a cutover. `rebuild_with` MUST reject a replacement with the same
schema version and configuration revision without rotating the registration
token or writing a row. Use `rebuild` for the same identity. A cutover requires
a higher schema version, a different configuration revision, or both.

1. Ensure the proposed configuration revision and its immutable inputs are
   durable without changing the active binding. A schema-only change can reuse
   the revision if its inputs are unchanged. Build the replacement fold and
   ordered decoder/upcasters for the registered kind and proposed schema from
   those inputs, just as for reopen. Use the normal dependency decoder for its
   `deps!` list; the cutover has no separate decoder or event format.
2. Call `adapter.rebuild_with(replacement).await` on the current handle. The
   adapter verifies that the replacement belongs to the same projection kind and
   that the version and configuration are compatible with a cutover. It checks
   the handle's token against the active registration and reads the row fence
   before folding. Readers still see the old registration and row until
   publication commits both replacements.
3. On success the caller receives the new typed state. Reopen the same instance
   with the replacement definition for subsequent operations; old handles fail
   with a stale-registration error. On a confirmed failure, this call publishes
   neither change. On an unknown outcome, call `inspect_instance` on the store
   using the same routing key. Use the returned registration's kind, schema and
   configuration to select the caller-supplied typed definition for reopen.
   Start a new operation if needed; never reuse the candidate.

#### Caller and storage contracts

The shared sans-I/O `ReplayDriver` in `event_sorcery::projection`
owns boundary validation, page monotonicity checks, envelope decoding, folding,
JSON round-trip validation, and row-fence progression. Each concrete backend
projection adapter binds a registered instance, verifies registration and
configuration inputs, and drives `ReplayDriver` against its feed and checkpoint
storage without separate adapter or registry-reader traits.
`postgr_es::projection_checkpoint::ProjectionAdapter` exposes `load`, `catch_up`, and
`rebuild`; `rebuild_with` and store-scoped `inspect_instance` remain
specification requirements awaiting concrete adapter implementation.

```rust,ignore
pub struct ProjectionDefinition<P: Projection> {
    /// Stable kind that must match the instance's registered kind.
    pub kind: ProjectionKind,
    /// Schema interpretation supplied by this fold and decoder.
    pub schema_version: ProjectionSchemaVersion,
    /// Revision identifying the durable inputs used to construct the fold and decoder.
    pub configuration: ProjectionConfigRevision,
    /// Initial projection state for a missing row or a rebuild.
    pub genesis: P,
    /// Ordered upcasters for the projection's declared events.
    pub upcasters: Vec<Box<dyn EventUpcaster>>,
}

pub struct PublishedProjection {
    /// Active binding, including ID, kind, table, schema and configuration.
    pub registration: ActiveProjectionRegistration,
    /// Published row with a JSON payload, or None if not yet published.
    pub state: Option<ProjectionState<serde_json::Value>>,
}

pub struct ProjectionState<Payload> {
    /// Opaque identity of this registered row.
    pub id: ProjectionId,
    /// Version of the payload and its interpretation.
    pub schema_version: ProjectionSchemaVersion,
    /// Immutable revision of the deterministic configuration.
    pub configuration: ProjectionConfigRevision,
    /// Optimistic fence, incremented once per committed publication.
    pub write_version: ProjectionWriteVersion,
    /// Active feed generation, including when no entry has been consumed.
    pub generation: FeedGeneration,
    /// Last feed entry covered by this published state, including irrelevant entries.
    /// None means genesis.
    pub checkpoint: Option<CommittedPosition>,
    /// Published projection state at the checkpoint.
    pub payload: Payload,
}
```

Storage reads a published row and atomically publishes a candidate
using the handle's registration token from open and either `Absent` or the
observed `ProjectionWriteVersion`. Read registration and row consistently; check
both preconditions atomically with publication, including first insert and
cutover. Insert under the primary key for `Absent`; update only while the fence
matches otherwise. Check that generation is unchanged and the candidate
checkpoint does not precede the published checkpoint. Compare positions within
the generation at the storage boundary; `None` precedes every position. Never
compare cursors by serialized bytes or infer coverage from their numeric gaps.
Insert starts at write version 1. Updates increment once with checked
arithmetic; exhaustion is an error without publication. Check registration
before the row fence. A retired binding returns `RegistrationError::Retired`; an
active binding with a different token returns `RegistrationError::Stale`,
including at publication. Only a row fence miss under the same active token
returns `Conflict`. Discard the candidate in all three cases. Reopen with the
active definition after a stale error; retirement is terminal for that key and
ID.

Table maintenance must not make a previously observed token and row fence match
a different row state. This applies to `Absent` and to write-version fences,
including fences observed during maintenance. Changing the token alone is
insufficient if a publisher observes it with the pre-reset row and that same
fence can match again afterward.

`load` returns `None` only for a valid active registration without a row. It
reads published state, not the feed, and does not certify freshness. Catch-up
and rebuild validate the feed independently.

`inspect_instance` reads the active registry binding and its published row in
one consistent storage read. It is available independently of any handle,
including when the caller's old handle is stale. An unknown key returns
`RegistrationError::Missing`; a retired key returns
`RegistrationError::Retired`. For an active binding, `None` means no published
row. Validate row identity, schema, configuration and cursor metadata against
the binding and row generation; inconsistent metadata is an error. Decode the
payload as JSON, not as either projection's typed state. This is a read-only
observation, not proof of commit attribution or a fence for future writes.

Return typed errors distinguishing registration and table validation, missing
configuration, incompatible state, reader/history failure, envelope or
dependency decoding, fold failure, payload encoding or decoding, numeric
exhaustion, conflict and unknown commit outcome. Preserve source errors and
identify the instance and, for event-specific failures, the position. Missing
history never becomes an empty feed or no-op.

#### Catch-up and rebuild

Load the row first, then capture one `CommittedHead`. Reject a generation
mismatch or a saved checkpoint beyond that boundary, including any non-null
checkpoint against an empty head. Use `read_committed` and `load_committed` in
order through the captured boundary; validate equal nonempty bounds using
`read_committed`. Writes after capture are for a later operation. A successful
`catch_up()` MUST cover the entire captured head. The page limit bounds each
page and its publication transaction, not the total number of events per call.
Previously committed pages can survive a later error, but partial progress MUST
NOT be returned as success.

For a startup barrier, capture the target `CommittedHead` before calling
`catch_up()`. Proceed only if the call succeeds and the returned state's
`generation` equals `target.generation()`. Within one intact generation, the
call's later head cannot precede the target, so successful catch-up covers it
without ordering opaque cursors. The same rule applies to an empty target. An
error, cancellation, unknown outcome, or different generation does not satisfy
the barrier.

Catch-up starts at the saved checkpoint or the supplied genesis state. Publish each
complete nonempty page atomically with its last position. A page containing only
irrelevant events still advances the checkpoint and write version. On an empty
feed with no row, publish the supplied genesis state with the captured generation. A
compatible row already at the head is returned unchanged, without a version
bump. Each page uses the fence for the exact state it extends: the initially
loaded row (or `Absent`), then the state and write version from the preceding
confirmed publication. An intervening write invalidates that fence even at the
same checkpoint. Discard the candidate rather than refreshing its fence.
Confirmed nonpublication leaves that page unpublished and earlier committed
pages intact. An unknown outcome requires the durable reread described below.

Rebuild folds privately from the supplied genesis state, using the same captured
head, and publishes once. On an empty feed it publishes that state, subject to
the same fence and non-regression checks. On confirmed failure, the rebuild
publishes nothing. Keep the original fence across the entire rebuild: a newer
row, even at the same checkpoint, invalidates the candidate. Do not refresh the
fence on an old candidate. After a conflict, a new operation may reload and
recapture a head; rebuild recomputes from genesis and catch-up resumes from the
durable checkpoint. No blind retry of an already folded candidate.

On failure or cancellation before publication commit, neither payload nor
checkpoint changes for that publication unit. If commit acknowledgement is
uncertain, report unknown, never confirmed success or rollback. Before retrying,
reread durable registration and row, then start a new operation from that state.
If a checkpoint already advanced, catch-up does not fold its events again. A
matching row is evidence of published progress, not proof of which attempt wrote
it. An absent or unchanged row does not prove rollback while the original
transaction can still commit. Stop the uncertain operation. A new operation that
sees the old fence must still contend on publication and discard its candidate
if the original transaction wins. A dropped caller cannot receive a result; its
next operation must perform the same durable reread. The
[writer commit rules](#uncertain-writer-commits) govern event-writer uncertainty
separately.

#### Conformance obligations

With a page limit smaller than the captured feed, verify one successful
`catch_up()` covers the captured head. Inject a later page failure and verify
that the call fails even though earlier pages remain durable. Verify startup
barriers for empty and nonempty targets, including rejection after a generation
change. Verify that a rejected same-identity cutover leaves both the active
token and published row unchanged.

Verify that only explicit registration creates a binding, that conflicting first
proposals cannot replace the winning binding, and that reopening missing or
retired keys never creates a row or binding. Race an equal-checkpoint rebuild
between two catch-up publications: the next page must lose its old fence.

Exercise a reread that sees old state before the original uncertain publication
wins; the new candidate must lose its fence. Race cutover against old catch-up,
first insert and equal-checkpoint rebuilds. Exercise `rebuild_with` from the old
adapter with a replacement payload type; verify its return value and that
reopening loads the replacement state while the old handle is stale. Verify
failed cutover preserves the old pair, and a stale token fails after
configuration A -> B -> A, including a new call made on the original A handle.
After an uncertain cutover, inspect by routing key without a typed handle.
Verify observation of the old pair after abort and the replacement pair after
commit, never a mixed pair. Verify that retirement and token mismatch return
registration errors, even when the row fence also misses, and that a row fence
miss alone returns `Conflict`.

Verify that reopen and cutover use the fold and ordered upcasters built from the
identified durable inputs, not current settings. Restore without projection rows
and verify stable IDs, preserved retirement reservations and replay from
restored inputs. With projection rows retained, verify that a replay started
before restore cannot publish even if generation, token and row fence still
match. Exercise maintenance with outstanding `Absent` and write-version fences,
including an observation during maintenance. No fence from before the row reset
may authorize publication against the reset row.

- Cover typed decode, version/upcast failure, declared versus irrelevant types,
  and synchronous fold behavior; cover ordering, publication units and restart
  with a deterministic reader/storage harness.
- Cover real PostgreSQL first-insert races, empty and irrelevant-only input,
  bounded resume, atomic page writes, conflicts, and pre-commit cancellation.
  Exercise both possible outcomes of a lost commit acknowledgement and verify
  reread before retry.
- Cover real PostgreSQL rebuild with a captured head, decode/fold or history
  failure without publication, configuration changes, and a rebuild racing live
  catch-up or another rebuild. A stale candidate cannot replace a newer row at
  either an equal or greater checkpoint.
- Cover equivalent persistence and recovery cases against SQLite. Both adapters
  must test missing configuration, invalid row encodings and restore-generation
  mismatches. Legal cursor gaps are not failures; missing required references or
  envelopes are.

## 0.5.0 direction

Release 0.5.0 is intended to add a typed TypeScript binding over the shared Rust
engine. This records the release direction only; TypeScript implementation is
outside the 0.4.0 scope and contract.

The TypeScript binding MUST remain a veneer over the existing engine and MUST
NOT introduce independent storage or durable protocol decisions. Its runtime
integration, packaging, public surface, and conformance requirements require a
separate 0.5.0 specification and compatibility decision.

## Architectural rule

```text
       native Rust API                 Haskell API
EventSourced / Store / jobs      type families / Effect / jobs
           |                              |
           | direct Rust calls            | deterministic CBOR over C ABI
           v                              v
       +---------- erased engine facade ----------+
       | existing store and durable operations     |
       | existing cqrs-es repository adapters      |
       | existing job, dispatch, and query logic   |
       +--------------------------------------------+
                  |                    |
               cqrs-es              Apalis
                  |                    |
                  +-- persistence repositories
                                 |
                          configured database
```

The erased facade is a reusable entry point into the current implementation. It
is not a new implementation beside it.

The native Rust API and the C ABI MUST reach the same writer path. A feature
that works through one surface MUST NOT have a separate persistence or durable
decision implementation through the other.

No database transaction may span the FFI. The Rust engine owns every atomic
storage operation. The engine never calls foreign code and the ABI contains no
callbacks or function pointers.

## Existing semantic authorities

The following code is the source from which the shared engine is extracted. Its
behavior MUST be characterized before structural changes are made.

### Aggregate execution and persistence

The existing `EventSourced`, `Store`, `cqrs_es::CqrsFramework`,
`PersistedEventStore`, and repository implementations define aggregate load,
command execution, optimistic concurrency, snapshots, and query dispatch.

The current SQLite event repository atomically persists the aggregate events,
snapshot changes, durable job intent, job events, and queue projection that
already belong to one command. Extraction MUST preserve that atomic boundary.

#### Snapshot-bounded event retention

Each aggregate's `CompactionPolicy` selects its event-retention behavior:

- `Retain` MUST preserve all events.
- `CompactAfterSnapshot` MAY delete events at or below the current snapshot's
  covered sequence.
- `RetainLast { events: window }` MAY delete an event only when its sequence is
  both covered by the current snapshot and at most `newest_sequence - window`.
  The newest sequence MUST be computed independently for each aggregate type and
  ID. The window MUST fit SQLite's signed integer representation; an
  unrepresentable window MUST fail before deleting events.

A stream without a snapshot MUST retain all events. Unsnapshotted events MUST
remain even when they exceed the configured window. The window measures a
sequence interval, not an exact row count for sparse histories; zero retains
only events newer than the snapshot. Projected entities MUST use `Retain` so
that their views remain rebuildable from the event log.

When the current policy is `CompactAfterSnapshot` or `RetainLast`, an
incompatible snapshot MUST produce a typed deserialization error without
changing the stored snapshot. Reconciliation MUST refuse a recorded schema
version change under either policy rather than clearing the snapshot. Recovery
requires an explicit snapshot-aware migration, not replay from a potentially
compacted prefix.

### Durable jobs and Apalis

The current `JobEvent`, `JobState`, `plan_claim`, `PersistenceBackend`, `JobContext`,
lease renewal, acknowledgement, retry, defer, and dead-letter paths define the
job protocol.

The `job` aggregate event stream is the sole authority for job state, claim
ownership, and the lease deadline. Every change to any of them, including a
heartbeat that extends a lease, MUST be recorded as a job event. On every
backend, a claim or renewal MUST append its event and update the polling
projection in the same transaction. The indexed `lease_until` column is a
derived field, never an independent source of truth. Catch-up and rebuild MUST
reproduce the same ownership and deadline by replaying the claim and renewal
events. A deadline written only to the polling row is not durable. Replay can
make a job eligible for reclaim while an earlier worker is still running.

`ClaimId` and the sequence of its claim event remain stable across renewals. The
stream version and the projection checkpoint advance with each renewal; neither
replaces the claim's fencing identity. Only the current claim may renew or
settle. First execution versus reconciliation still depends on the claim, not on
the number of renewals. The ABI MAY encode these values as an opaque claim
handle, but MUST NOT replace them with a newly invented token model.

Apalis remains the native Rust worker host. For each supported job protocol,
foreign workers MUST use the same engine operations for claims, renewal and
settlement as the Apalis backend. See [Routed jobs](#routed-jobs) for the
current binding limitation.

A typed Haskell worker accepting a job ID must match the durable job kind inside
the claim transaction before consuming a claim or abandoning the job. A mismatch is skipped without
invoking the worker. ABI 0.7 adds `es_job_claim_kind` with the CBOR request
`[1, expected_kind, claim_request]`, nesting the unchanged `es_job_claim`
request and returning its existing outcomes. The Haskell binding requires
minor 7 for this check.

#### Enqueue and execution

`Effect::Dispatch` commits the job's `Enqueued` event and initial queue row with
the originating command's events and any snapshot. A failed commit MUST leave
neither the command nor the job partially published. Standalone
`JobRuntime::enqueue` and `enqueue_with_delay` commit the job event and row in
their own transaction. Only jobs with `Job::Id = Never` allow ordinary enqueue.
Where no caller ID is supplied, the runtime generates a ULID.
An enqueue cannot make a previous event or external effect atomic with it.

The same `Job` implementation supports independent `JobRuntime::dispatch` and
entity `Effect::Dispatch`. Both use `worker!` with the operation's dependencies.

`JobRuntime::dispatch` commits the complete job and queue seed atomically.
`Dispatch::id` is the caller's `Job::Id`. The canonical JSON pair of `Job::KIND`
and the stable display value of that ID identifies the stream, queue row and
worker claims directly. No additional ULID or lookup index is required.
Reusing that ID with an equal job returns the original ID and payload, including after
restart. Different terms conflict. `JobRuntime::load` reads retained history,
not the polling row. It distinguishes absence from failure, pending work, typed
success, definitive rejection and operational exhaustion. Historical success
without output MUST NOT be interpreted as a typed result. Workers bind concrete
inputs at registration. Every native job has a durable output codec.

A poll identifies candidates, not owners. The backend MUST recheck eligibility
inside the claim transaction. A pending job is eligible when its scheduled time
arrives. A claimed job becomes eligible only after its recorded deadline. SQLite
acquires the writer lock with `BEGIN IMMEDIATE`; PostgreSQL locks the queue row.
A competing claimant that no longer sees eligible work MUST NOT execute it.

The native worker reserves execution capacity before claiming work. It MUST
check the deadline before polling the handler and refuse execution if the lease
has expired. The lease can expire between that check and the first poll. Lease
renewal reduces the chance of concurrent execution but cannot cancel an external
request already in flight. A worker that loses its claim MUST NOT settle the
replacement claim. An optimistic conflict with a renewal does not by itself
prove ownership loss. The worker retries the claim check only if time remains
before the settlement deadline after the retry delay.

#### Retry, deferral and recovery

- A recorded transient failure consumes an attempt. `RetryScheduled` preserves
  the claim count and schedules another run with backoff. Exhausting the attempt
  budget or reporting a terminal failure sends standalone and independent jobs to
  `Dead`. Routed entity jobs remain runnable for delivery and enter `Dead`
  only after origin acceptance.
- `JobOutcome::Defer` records `Rescheduled`, preserves the attempt count and
  resets the claim count. Waiting for an external result is not a failure.
- A crash before settlement can consume a claim without recording an attempt.
  When eligible work has exhausted `max_claims`, the next claim decision records
  `Dead` with `DeadReason::Abandoned` instead of starting another run, except
  for entity dispatches with a recorded route. These seal abandonment for
  delivery to the origin.
- A succeeded or dead job is not runnable. Terminal history remains available
  for reconciliation. A dead job does not stop later jobs of the same kind.

A handler can run more than once, or not at all if every claim expires before
execution and the claim budget runs out. A crash can separate an external
success from its durable acknowledgement. Consumers MUST deduplicate by a stable
operation key. `JobContext::job_id` is stable across retries of one job, not
across separate enqueues of the same business operation. On later execution
claims, independent and entity workers MUST reconcile before submitting again. Only
`NotStarted` permits another submission. `Unknown` requires deferral.

### Routed jobs

All native jobs implement `Job`. The job declares its dependency input, output,
error and stable kind. `perform` starts the operation and `check` resolves an
uncertain attempt. Origins belong to the dispatch, not the job type. A command
uses its own aggregate identity for delivery. An independent caller supplies a
stable ID and job to `dispatch`; `load` returns the committed job and status.

Build dispatching stores through `runtime.store::<Entity>()`. Building the
store binds delivery for its declared jobs to that configured store, including
reactors. A worker takes only the operation dependencies. A missing store MUST
NOT allow a different entity to accept delivery.

Native entity jobs created by `Effect::Dispatch` and independent jobs created by
`JobRuntime::dispatch` record a route. Only a matching native worker can claim
these jobs. A worker registered with a caller ID MUST NOT execute an unrouted payload, even when the
kind and payload match. `poll_jobs` can list routed candidates, but the
language-neutral `claim_job` returns `JobClaimResult::Skipped` without consuming
a claim or abandoning the job.

**Deferred binding parity.** Non-Rust bindings, including Haskell, do not yet
support routed jobs. `OpaqueCommitRequest::with_job` commits a binding's
`PendingJob` atomically with its events but records no route. These jobs use
ordinary settlement without a durable verdict separate from origin delivery.
Lightweight standalone enqueues and historical jobs without a route also
remain eligible for ordinary claims.

When bindings support routed jobs, they MUST provide the same recovery
guarantees as Rust. After the engine records an entity job's verdict, a
replacement worker MUST retry only delivery, even after the execution limit.
It MUST NOT submit or reconcile the external operation again.

Before dispatch, caller-supplied jobs MUST round-trip
unchanged through the owned JSON values used for recovery. Workers MUST apply
that same check to typed successes and rejections before recording a verdict.
A codec failure cannot establish an authoritative result.

### Entity-scoped dispatch

For entity jobs enqueued with a recorded route, the current claim MUST record
the verdict before origin delivery, including rejection and operational
exhaustion. Delivery-only claims may exceed the
execution claim limit. They MUST retry only the sealed verdict, never submit or
reconcile the operation, and may acknowledge it only under the current fence.

A worker MUST follow the recorded route, not infer an origin from a job kind
or payload. A handler cannot settle its enclosing worker. Historical
events remain replayable, but replay does not grant entity execution rights.

The existing `DispatchedJob`, dispatch guard, sealed outcome types, fold,
duplicate settlement behavior, and perform/check routing remain normative.
The Haskell surface MUST enforce the dispatch guard, job membership, outcome
fold, duplicate settlement and perform/check rules through sealed modules
and compile-time checks. Only routed native entity jobs use sealed verdicts
and delivery-only claims. Binding-created jobs use the ordinary settlement protocol
specified under [Routed jobs](#routed-jobs).

### Reactors, projections, schema, and delivery

Rust reactors remain the existing synchronous `cqrs-es` query adapters. They do
not have durable checkpoints. SQLite materialized views retain their existing
per-aggregate optimistic versions, catch-up, and rebuild behavior. The schema
registry remains the authority for projection invalidation, and dispatched-job
verdict delivery remains the existing worker orchestration.

Global journal offsets, durable reactor checkpoints, outboxes, and generic
delivery receipts do not exist in the current Rust implementation. They are not
part of the 0.4.0 binding extraction and MUST NOT be invented to satisfy an FFI
shape. Adding any of them requires its own specification and architectural
decision based on the native engine first.

## Responsibility boundary

| Concern                                            | Shared Rust engine | Language binding |
| -------------------------------------------------- | ------------------ | ---------------- |
| Event and snapshot persistence                     | MUST               | MUST NOT         |
| Optimistic concurrency                             | MUST               | MUST NOT         |
| Atomic event and job enqueue                       | MUST               | MUST NOT         |
| Job claim, lease, fencing, retry, and settlement   | MUST               | MUST NOT         |
| Schema state and materialized projection rows      | MUST               | MUST NOT         |
| Domain event and command types                     | MUST NOT           | MUST             |
| Domain payload codecs                              | MUST NOT           | MUST             |
| Pure aggregate folds and handlers                  | MUST NOT           | MUST             |
| Job `perform` and `check` bodies                   | MUST NOT           | MUST             |
| Language-native iteration and supervision adapters | MUST NOT           | MAY              |

Calling an engine operation and interpreting its typed result is binding work.
Recomputing whether a durable transition is legal is engine work and MUST NOT
appear in a binding.

## Domain protocol

### Durable jobs

Domain event and job payloads are owned by the binding. The engine treats their
serialized representation as opaque application data while retaining the
existing internal metadata and persistence representation.

Bindings MAY perform pure replay validation and effect construction. They MUST
submit all persistence and durable decisions to the engine.

## Erased engine facade

The facade MUST be obtained by extracting and generalizing current operations.
It MUST NOT be implemented by copying them into a new module or crate.

The extraction MUST provide language-neutral values for:

- stream identity and expected version;
- serialized events to append and stored events;
- command commit requests, including the existing optional durable job intent;
- snapshots and schema versions;
- job identity, payload, claim handle, attempt, schedule, and settlement;
- existing materialized-view identities, optimistic versions, and payloads.

The exact Rust module and crate layout is not contractual. These invariants are:

- the existing native `Store` lowers through the facade;
- the C ABI lowers through the facade;
- repository writes remain implemented once;
- existing transaction boundaries remain intact;
- existing Rust public behavior remains covered by compatibility tests; and
- neither caller may bypass the facade for a production write.

Where `cqrs-es` requires typed aggregate values, the extraction SHOULD adapt the
existing serialized repository boundary instead of reproducing `cqrs-es`
behavior. Where the existing repository already operates on erased serialized
values, that repository contract SHOULD be reused directly.

## C ABI

The engine ships a C-compatible library and a cbindgen-generated header. The
header is a build artifact and MUST NOT be hand-maintained.

### Deferred backend independence

The Rust 0.6 adapter split leaves the shipped SQLite C ABI unchanged. The
requirements below apply to the follow-up, not to the Rust 0.6 release.

`event-sorcery-ffi` MUST own the shared ABI contract, wire encoding, and handle
lifecycle without depending on a concrete adapter or driver. It MUST invoke the
erased engine facade. For every backend exposed through the C ABI, native Rust
and C ABI writes MUST use the same repository writer. SQLite is the only adapter
required for this split.

The code assembling the shipped SQLite binding MUST supply the adapter and own
its database configuration and connection setup outside the common FFI crate.
The shipped library MUST still export `es_open` with the same signature, request
encoding, and behavior. Opening a store MUST use the shared codec and initialize
the common handle with a SQLite-backed engine facade. The split MUST preserve
the existing SQLite capabilities, bindings, and persisted formats.

Caller-facing PostgreSQL selection is separate from the adapter split. Its
contract MUST specify which operations PostgreSQL supports through the ABI and
how callers learn that an operation is unsupported.

### Handles and buffers

The ABI uses an opaque, thread-safe store handle. Inputs remain caller-owned for
the duration of a call. Output buffers are engine-allocated and are freed
exactly once with the exported buffer-free function. Explicit close and the
binding finalizer MUST be safely idempotent together.

Starting explicit close or the binding finalizer linearizes the handle into
`closing`. Calls that acquired the handle before that transition MAY finish; new
calls MUST fail with `INVALID_STATE`. Close MUST wait for acquired calls to
drain before destroying the engine, and concurrent close/finalizer attempts MUST
join that drain and destroy the handle exactly once. A completed close leaves a
closed owner value that subsequent closes absorb without touching freed memory.

Every store call is synchronous and may block. Haskell imports for those calls
MUST use `foreign import capi safe`. Only constant-time functions such as ABI
version inspection and buffer release MAY use `unsafe` imports.

Every export MUST prevent a Rust panic from unwinding across the C boundary. A
panicked handle is poisoned and refuses subsequent data operations. Explicit
close and binding finalization remain callable and MUST follow the same
idempotent drain-and-destroy protocol for poisoned handles, destroying the
handle exactly once.

### Versioning

The ABI reports `(major << 16) | minor`. Each binding declares the minimum minor
version containing every export and encoding it uses. Before opening a store,
the binding MUST reject a mismatched major or a library minor below that
minimum. A library with the same major and a newer minor is compatible. Additive
exports increment minor; removals, changed signatures, or incompatible encodings
increment major.

### Encoding

Framework request and response values use deterministic CBOR at the ABI
boundary:

- definite-length values only;
- shortest-form integers;
- no floats in framework values;
- arrays for products and tagged sums; and
- an explicit format version for every top-level framework value.

ABI major version 0 has these normative resource limits:

| Resource                                        |            Limit |
| ----------------------------------------------- | ---------------: |
| Encoded request buffer                          |           16 MiB |
| Encoded response buffer, including error detail |           64 MiB |
| CBOR container nesting depth                    |               32 |
| One opaque domain payload                       |            1 MiB |
| Events in one commit                            |            1,024 |
| Items in one page or list response              |            4,096 |
| UTF-8 error-detail text                         |            4 KiB |
| UTF-8 identifier text                           |            4 KiB |
| SQLite `es_open` busy timeout                   | 2,147,483,647 ms |

An identifier is any caller-supplied name the store persists or matches on: an
aggregate type or id, a job id or kind, and a worker name. The busy-timeout
bound is what the SQLite driver accepts; a larger value is refused at open
rather than failing later as an infrastructure error.

Lengths and counts MUST be checked before proportional allocation or durable
work whenever the encoded shape makes that possible. Exceeding any limit MUST
return `RESOURCE_LIMIT` with no partial write. A list-producing operation MUST
page or reject before crossing the response or item limit; truncation is not
allowed. Limits are measured over encoded bytes and include opaque payloads.

Domain payload bytes remain opaque. Deterministic CBOR is an interchange
encoding, not a mandate to migrate the existing SQLite JSON event and job
representation. The engine adapter performs any required conversion at the
boundary.

Hand-written codecs are preferred for framework values so each field and tag is
auditable. The shared conformance corpus pins their encoded bytes.

### Error identity

Errors cross the ABI as `[1, code: uint, detail]`. These numeric codes are
stable for ABI major version 0:

| Code | Name                  | Canonical detail                                   |
| ---: | --------------------- | -------------------------------------------------- |
|    1 | `MALFORMED_INPUT`     | redacted UTF-8 text                                |
|    2 | `OPTIMISTIC_CONFLICT` | `[aggregate_type, aggregate_id, expected, actual]` |
|    3 | `JOB_REFUSAL`         | `[job_id, reason]`                                 |
|    4 | `STORAGE_FAILURE`     | redacted UTF-8 text                                |
|    5 | `INVALID_STATE`       | redacted UTF-8 text                                |
|    6 | `RESOURCE_LIMIT`      | `[resource, observed, limit]`                      |
|    7 | `ABI_MISMATCH`        | `abi-version-detail`                               |
|    8 | `SETTLEMENT_UNKNOWN`  | job ID as UTF-8 text                               |
|  100 | `PANIC`               | `null`                                             |

`SETTLEMENT_UNKNOWN` means a job settlement might have committed. Callers MUST
NOT automatically retry it or treat it as a definite `JOB_REFUSAL`.

```cddl
abi-version-detail = [expected_major: uint, minimum_minor: uint,
                      actual_major: uint, actual_minor: uint]
```

Text details MUST fit the encoding limit above and MUST be valid UTF-8. The
engine and bindings MUST preserve the code and canonical detail shape rather
than collapsing errors into exceptions or unstructured text. Error values and
logs MUST NOT contain opaque domain payloads, raw ABI buffers, serialized event
or job bodies, or excerpts derived from them. Decoder locations, stable metadata
identities, sizes, limits, and redacted causal categories MAY be reported.

### Required capabilities

The shipped SQLite C ABI exposes the existing engine capabilities needed by the
binding:

- open, close, ABI version, and buffer release;
- load a stream and read its current version;
- atomically commit events with the existing optional job intent;
- resolve, store, and discard snapshots;
- poll, claim, renew, acknowledge, retry, defer, and dead-letter jobs;
- access existing materialized-view and schema operations only where their typed
  repository boundary can be erased without weakening table-name or
  optimistic-concurrency guarantees.

Names and signatures are finalized in the generated header and conformance
tests. They MUST model the current engine operations rather than speculative
storage models.

## Native Rust binding

The existing Rust `EventSourced`, `Store`, `Effect`, `DispatchedJob`, worker,
reactor, and projection surfaces remain the native binding.

0.4.0 MAY make explicitly documented breaking changes, but extraction alone is
not justification to break consumers. The implementation MUST first add
facade-level characterization tests, then route the native surface through the
facade while keeping its behavioral suite green.

Starting with Rust workspace version 0.5.0, native configuration MUST be
explicit: `EventSourced` implementations MUST state `SNAPSHOT_SIZE` and
`COMPACTION_POLICY`. These public trait constants MUST NOT provide default
values. Existing implementations MUST preserve their selected values during
migration. This is a Rust source-compatibility change, not a change to persisted
data, the C ABI, or runtime choices. Test-only const-generic defaults remain
permitted.

`EventSourced::initialize` and `EventSourced::transition` MUST return
`Result<Effect<Self>, Self::Error>` synchronously. Handlers MUST use the command
and entity state to decide the outcome. They MUST NOT perform external actions.
Pass observations on the command and request durable work with `Effect::Dispatch`.
`Store::send` remains asynchronous.

The Apalis adapter and foreign bindings share the ordinary claim and
settlement operations. The facade does not yet export the additional
operations for [routed jobs](#routed-jobs).

## Haskell binding

The Haskell package lives in this monorepo and is built against the generated
header and static library from the same Nix dependency graph.

### Retained domain surface

The useful typed surface from the former Haskell repository is retained and
adapted:

- `EventSourced` with injective type families;
- strongly typed stream keys;
- `Effect` with a type-level job list and `Member` constraint;
- fallible pure replay and command folds;
- sealed dispatch outcomes with explicit test-only constructors;
- `TestHarness` for pure domain tests; and
- one-shot protocol values implemented with `LinearTypes` where ownership
  matters, including commit requests and claimed-job handles.

### Removed framework duplication

The Haskell package MUST NOT contain production memory or SQLite backends. It
MUST NOT retain decision functions that reproduce Rust persistence, snapshot,
claim, fencing, retry, schema, or projection semantics. It also MUST NOT
introduce binding-owned checkpoint or receipt semantics that the native engine
does not have.

The sole production backend is the engine handle. Pure test helpers MAY fold
domain events, but MUST NOT pretend to be a production store.

### Runtime adapters

Conduit SHOULD provide streaming iteration for journal, reactor, projection, and
worker loops. It is an orchestration adapter: it sequences engine calls and runs
Haskell domain or job code. It MUST NOT become another queue or implement
durable transition rules.

A Haskell job body executes in Haskell because it is application code. Before
and after that body, the worker uses the engine's claim handle and settlement
operations. It does not infer claim legality or rewrite the engine's retry and
fencing rules.

Every potentially blocking FFI call releases a GHC capability. The store is
owned by a `ForeignPtr`, supports explicit close, and checks ABI compatibility
when opened.

## Build and repository contract

The Nix flake is the authoritative build and check interface; devenv supports
local development. The flake consumes the shared external
`github:dataclique/but.nix` library rather than vendoring a `but.nix` file. The
development shell includes the Rust toolchain, Stack, GHC 9.14.1 via the
Stack-compatible Nix toolchain workaround, cbindgen, Fourmolu, HLint, and the
native libraries required to link the engine.

The flake pins nixpkgs and rust-overlay directly and builds Rust packages with
Crane. The devenv development shell is entered with `nix develop --impure` and
keeps its state under `.tmp/devenv/`. Standalone package and hook checks MUST
remain evaluable without impure development-shell configuration.

Local PostgreSQL integration testing uses devenv's built-in service with
isolated test databases. Pure Nix checks MUST provision a bounded database
lifecycle rather than depend on the impure developer service.

`.envrc` uses nix-direnv. Git hooks are declared with `git-hooks.nix` and run
through `prek`. Hooks include fast formatting and static file checks only;
`cargo check` and Clippy are CI checks and MUST NOT be git hooks.

Fourmolu uses the repository configuration and an 80-column limit. Source code
MUST still be written with reasonable line lengths where a formatter cannot make
a good break.

## Verification

### Characterization before extraction

Before an existing operation is moved behind the facade, a test MUST exercise
its current public path and pin the behavior being preserved. At minimum this
covers:

- aggregate load, command execution, conflict, and snapshot behavior;
- atomic event plus durable-job persistence;
- job poll, claim, renewal, fencing, retry, defer, dead-letter, and ack;
- first-execution and reconcile routing;
- sealed and duplicate dispatch settlement;
- synchronous reactor dispatch and retry behavior;
- projection catch-up, rebuild, and optimistic updates; and
- schema reconciliation.

The same tests, or equivalent facade-level tests, MUST pass after extraction.

### Cross-binding conformance

The repository contains one deterministic-CBOR corpus consumed by Rust and
Haskell. Both bindings test their public behavior against a real in-memory
SQLite engine. There is deliberately no Haskell production mock backend.

Cross-binding tests MUST prove that equivalent Rust and Haskell domain
operations produce equivalent stored behavior and error identities through the
same engine. For jobs, compare atomic enqueue, claims and settlement under the
shared ordinary protocol. When routed jobs are available through the C ABI,
also compare recovery after a crash between recording a verdict and notifying
the origin, including rejection of stale claims.

### Benchmarks

Benchmarks cover at least aggregate load/replay, command commit, job
claim/settlement, and reactor or projection catch-up. Haskell benchmarks MUST
include enough repeated work to expose laziness, allocation, FFI-copying, and GC
regressions. Benchmark results are release evidence, not git hooks.

## Release criteria

0.4.0 is releasable only when:

- the native Rust API and Haskell binding use the same extracted writer path;
- `cqrs-es`, Apalis, `sqlite-es`, SQLx, and SQLite remain the implementation
  foundations described here;
- no duplicate production backend or durable decision implementation remains in
  Haskell;
- no parallel Rust event store or job model was introduced;
- the generated header matches the linked library;
- ABI version and deterministic codec conformance pass in both languages;
- Rust and Haskell behavioral, integration, Nix, and benchmark suites pass; and
- all open pull-request feedback is addressed.
