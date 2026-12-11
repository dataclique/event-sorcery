# Committed-event reader contract

This contract specifies the shared storage boundary for
[ADR 0014](../adrs/0014-replayable-multi-aggregate-projections.md) and the
proposed history policy in
[ADR 0019](../adrs/0019-committed-feed-history-safety.md). PostgreSQL implements
it in [#142](https://github.com/dataclique/event-sorcery/issues/142); SQLite
implements it in [#143](https://github.com/dataclique/event-sorcery/issues/143).
The projection consumer in
[#135](https://github.com/dataclique/event-sorcery/issues/135) owns payload and
checkpoint persistence and rebuild publication, not the feed.

## Reader interface

```rust
pub trait CommittedEventReader {
    /// Backend-specific storage failure, preserved as a source error.
    type Error: std::error::Error + Send + Sync + 'static;

    fn committed_head(
        &self,
    ) -> impl Future<Output = Result<CommittedHead, CommittedReadError<Self::Error>>> + Send;

    fn read_committed(
        &self,
        after: Option<CommittedPosition>,
        through: CommittedPosition,
        limit: NonZeroUsize,
    ) -> impl Future<Output = Result<Vec<CommittedEventRef>, CommittedReadError<Self::Error>>> + Send;

    fn load_committed(
        &self,
        reference: &CommittedEventRef,
    ) -> impl Future<Output = Result<SerializedEvent, CommittedReadError<Self::Error>>> + Send;
}

#[non_exhaustive]
pub enum CommittedHead {
    /// The active generation has no committed events.
    Empty { generation: FeedGeneration },
    /// The last position committed in the active generation.
    At(CommittedPosition),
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

The types and signatures above are the Rust contract, not new backend code in
this delivery. `FeedGeneration` is an opaque, durably stored UUID. A position is
generation-scoped, persistable and comparable for equality; callers cannot
construct one from an offset or use arithmetic to infer coverage. Its storage
number is positive and bounded by `i64::MAX` on both backends. Check all numeric
conversions, including the page limit; reject out-of-range values without
truncation. Use the existing `StreamIdentity` and `SerializedEvent`. Typed
history faults identify the location of the failed check. `EnvelopeDecodeError`
is a typed wrapper for the validation or decoding cause, not a string message.

## Persistence and writer contract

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

### Uncertain writer commits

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

## Activation and retention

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

## Bounded replay and failure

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

The consumer's acceptance cases belong to #135: it must not reapply a durable
checkpoint, publish incomplete rebuilds, or retry uncertain writes blindly. Test
reconciliation for both committed-with-lost-acknowledgement and aborted
outcomes.

## Storage acceptance cases

Run these against real storage in #142 and #143; they are not backend changes in
this specification. Also verify these boundary cases:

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
