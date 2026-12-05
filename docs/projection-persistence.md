# Projection instances and persistence

This contract follows
[ADR 0014](../adrs/0014-replayable-multi-aggregate-projections.md) and consumes
the [committed-event reader](committed-event-reader.md) from #134. It does not
create a second feed or change activation, retention or restore policy.
PostgreSQL delivery does not depend on SQLite.

## Fold and decoding

```rust,ignore
pub trait Projection: Dependent {
    type Payload: Default + Serialize + DeserializeOwned + Send + Sync;
    type Error: std::error::Error + Send + Sync;

    fn apply(
        &self,
        current: &Self::Payload,
        event: <Self::Dependencies as EntityList>::Event,
    ) -> Result<Self::Payload, Self::Error>;
}
```

`Default` is the empty read model. The fold uses only its payload, the typed
event, and the registered immutable configuration. It must not read clocks,
query current aggregates, dispatch commands or perform I/O. Ordinary reactors
are not invoked during catch-up or rebuild. Reactor notifications may wake the
processor but never determine order.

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

## Registration and row identity

Bind each adapter handle to one event store and one registered instance.
Deployment proposes bindings, but a framework-owned registry in the event store
database is authoritative. It uniquely reserves the application routing key and
opaque `ProjectionId` (ULID), and binds them to an immutable projection kind and
qualified caller-owned table. Restart resolves the same key to the same ID.
Registration does not insert a projection row. Manifest removal does not delete
a binding. Explicit retirement prevents publication and reserves both
identifiers permanently. Only schema and configuration can change on an active
binding.

The caller owns table creation and migrations. The framework validates table
identifiers before generating SQL: an unqualified name must match
`[a-z][a-z0-9_]*_projection`, be at most 63 ASCII bytes, and resolve to the
intended table in the configured schema, not through a mutable search path.
Quote identifiers and bind values. Reject missing tables or incompatible columns
and primary key; do not create a fallback table.

Each table has one row per ID. Store the ID as canonical ULID text with a
primary key; store a schema version and a write version as positive integers
bounded by `i64::MAX`. Persist immutable configuration identity separately from
the schema version. Store the feed generation even for a null checkpoint, and
encode a non-null checkpoint as the positive signed 64-bit position alongside
its generation. A shared storage codec reconstructs #134's opaque cursor from
that pair and rejects malformed values or a generation mismatch. Ordering is
storage-only and within one generation. Restore follows #134's provenance rules;
a matching generation does not validate an external checkpoint. Store the
payload as JSON (JSONB or validated JSON text); the caller receives the typed
payload. The row's logical columns are `projection_id`, `schema_version`,
`configuration_revision`, `write_version`, `feed_generation`,
`checkpoint_position` and `payload`. Only `checkpoint_position` is nullable. A
saved default is a real row, not an absent row.

Each schema version names one interpretation of the payload, dependency set,
decoder/upcaster set and fold. The configuration identity is an immutable
revision key resolving to durable, recoverable inputs; a revision key without
its inputs is insufficient. Store those inputs in immutable versioned
configuration records or recorded events. A configuration change that affects
replay requires a new revision, never editing the inputs behind an existing
revision. If configuration changes over event time, record those changes as
events rather than consulting current settings. Check registry identity and
input availability before replay; reject missing inputs or incompatible stored
state. Catch-up cannot mix interpretations. To change schema or configuration,
rebuild from genesis using the proposed interpretation while the old
registration and row remain public. The cutover transaction installs both the
new active registration and replacement row, or neither. Rebuild validates old
row metadata without decoding its old payload. Each active registration has a
non-reusable token, distinct from configuration and write versions. Use a new
token at cutover even when returning to a previous configuration. Retirement
invalidates the token. Reject schema downgrades.

### Configuration cutover

Use `rebuild_with` on the active instance's adapter to change its schema or
configuration. It uses the same rebuild path as `rebuild`, but takes an explicit
replacement definition and can return a different payload type. Plain `rebuild`
uses the current definition and cannot change the registration. Opening a handle
never performs a cutover.

1. Make the new immutable configuration revision and its inputs durably
   available without changing the active binding. Build the replacement fold
   from those inputs and use the normal dependency decoder for its `deps!` list,
   with the upcasters for the proposed schema. The cutover has no separate
   decoder or event format.
2. Call `adapter.rebuild_with(replacement).await` on the current handle. The
   adapter verifies that the replacement belongs to the same projection kind and
   that the version and configuration are compatible with a cutover. It captures
   the active token and row fence before folding. Readers still see the old
   registration and row until publication commits both replacements.
3. On success the caller receives the new typed state. Reopen the same instance
   with the replacement definition for subsequent operations; old handles fail
   with a stale-registration error. On a confirmed failure, this call publishes
   neither change. On an unknown outcome, call `inspect_instance` on the store
   using the same routing key. Use the returned active definition's kind, schema
   and configuration to reopen with the corresponding typed definition. Start a
   new operation if needed; never reuse the candidate.

## Caller and storage contracts

```rust,ignore
pub struct ProjectionDefinition<Model: Projection> {
    /// Stable kind that must match the instance's registered kind.
    pub kind: ProjectionKind,
    /// Schema interpretation supplied by this fold and decoder.
    pub schema_version: ProjectionSchemaVersion,
    /// Revision identifying the durable inputs used to construct the fold.
    pub configuration: ProjectionConfigRevision,
    /// Deterministic fold for this definition.
    pub model: Model,
    /// Framework dependency decoder configured for this model's declared events.
    pub decoder: DependencyDecoder<Model::Dependencies>,
}

/// Store-scoped recovery read; does not require a typed projection handle.
pub trait ProjectionRegistryReader {
    /// Registration, storage or persisted-state read failures.
    type Error: std::error::Error + Send + Sync;

    async fn inspect_instance(
        &self,
        key: &ProjectionRoutingKey,
    ) -> Result<PublishedProjection, Self::Error>;
}

pub struct PublishedProjection {
    /// Active binding, including ID, kind, table, schema and configuration.
    pub registration: ActiveProjectionRegistration,
    /// Published row with a JSON payload, or None if not yet published.
    pub state: Option<ProjectionState<serde_json::Value>>,
}

pub trait ProjectionAdapter<Model: Projection> {
    type Error: std::error::Error + Send + Sync;

    async fn load(&self) -> Result<Option<ProjectionState<Model::Payload>>, Self::Error>;
    async fn catch_up(&self) -> Result<ProjectionState<Model::Payload>, Self::Error>;
    async fn rebuild(&self) -> Result<ProjectionState<Model::Payload>, Self::Error>;

    /// Rebuild from genesis and atomically publish the replacement definition and row.
    async fn rebuild_with<Replacement: Projection>(
        &self,
        replacement: ProjectionDefinition<Replacement>,
    ) -> Result<ProjectionState<Replacement::Payload>, Self::Error>;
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
    /// Last validated entry, including irrelevant entries; None means genesis.
    pub checkpoint: Option<CommittedPosition>,
    /// Published read model at the checkpoint.
    pub payload: Payload,
}
```

The shared processor owns decoding, folding, page iteration and operation
semantics. Storage reads a published row and atomically publishes a candidate
using the expected registration token and either `Absent` or the observed
`ProjectionWriteVersion`. Read registration and row consistently; check both
preconditions atomically with publication, including first insert and cutover.
Insert under the primary key for `Absent`; update only while the fence matches
otherwise. Check that generation is unchanged and the candidate checkpoint does
not precede the published checkpoint. Compare positions within the generation at
the storage boundary; `None` precedes every position. Never compare cursors by
serialized bytes or infer coverage from their numeric gaps. Insert starts at
write version 1. Updates increment once with checked arithmetic; exhaustion is
an error without publication. Check registration before the row fence. A retired
binding returns `RegistrationError::Retired`; an active binding with a different
token returns `RegistrationError::Stale`, including at publication. Only a row
fence miss under the same active token returns `Conflict`. Discard the candidate
in all three cases. Reopen with the active definition after a stale error;
retirement is terminal for that key and ID.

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
payload as JSON, not as either model's typed payload. This is a read-only
observation, not proof of commit attribution or a fence for future writes.

Return typed errors distinguishing registration and table validation, missing
configuration, incompatible state, reader/history failure, envelope or
dependency decoding, fold failure, payload encoding or decoding, numeric
exhaustion, conflict and unknown commit outcome. Preserve source errors and
identify the instance and, for event-specific failures, the position. Missing
history never becomes an empty feed or no-op.

## Catch-up and rebuild

Load the row first, then capture one `CommittedHead`. Reject a generation
mismatch or a saved checkpoint beyond that boundary, including any non-null
checkpoint against an empty head. Use `read_committed` and `load_committed` in
order through the captured boundary; validate equal nonempty bounds using #134.
Writes after capture are for a later operation.

Catch-up starts at the saved checkpoint or `Default` at genesis. Publish each
complete nonempty page atomically with its last position. A page containing only
irrelevant events still advances the checkpoint and write version. On an empty
feed with no row, publish `Default` at genesis with the captured generation. A
compatible row already at the head is returned unchanged, without a version
bump. A failed page leaves that page unpublished; earlier committed pages remain
visible and restart resumes after their checkpoint.

Rebuild folds privately from `Default` and genesis, using the same captured
head, and publishes once. On an empty feed it publishes the default, subject to
the same fence and non-regression checks. A failed rebuild leaves the old row
untouched. Keep the original fence across the entire rebuild: a newer row, even
at the same checkpoint, invalidates the candidate. Do not refresh the fence on
an old candidate. After a conflict, a new operation may reload and recapture a
head; rebuild recomputes from genesis and catch-up resumes from the durable
checkpoint. No blind retry of an already folded candidate.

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
next operation must perform the same durable reread. #134 governs uncertainty of
event-writer commits separately.

## Conformance obligations

Exercise a reread that sees old state before the original uncertain publication
wins; the new candidate must lose its fence. Race cutover against old catch-up,
first insert and equal-checkpoint rebuilds. Exercise `rebuild_with` from the old
adapter with a replacement payload type; verify its return value and that
reopening loads the replacement state while the old handle is stale. Verify
failed cutover preserves the old pair, and a stale token fails after
configuration A -> B -> A. After an uncertain cutover, inspect by routing key
without a typed handle. Verify observation of the old pair after abort and the
replacement pair after commit, never a mixed pair. Verify that retirement and
token mismatch return registration errors, even when the row fence also misses,
and that a row fence miss alone returns `Conflict`.

- #144 covers typed decode, version/upcast failure, declared versus irrelevant
  types, and synchronous fold behavior; #145 covers ordering, publication units
  and restart with a deterministic reader/storage harness.
- #146 covers real PostgreSQL first-insert races, empty and irrelevant-only
  input, bounded resume, atomic page writes, conflicts, and pre-commit
  cancellation. Exercise both possible outcomes of a lost commit acknowledgement
  and verify reread before retry.
- #147 covers real PostgreSQL rebuild with a captured head, decode/fold or
  history failure without publication, configuration changes, and a rebuild
  racing live catch-up or another rebuild. A stale candidate cannot replace a
  newer row at either an equal or greater checkpoint.
- #148 runs equivalent persistence and recovery cases against SQLite. Both
  adapters must test missing configuration, invalid row encodings and
  restore-generation mismatches. Legal cursor gaps are not failures; missing
  required references or envelopes are.
