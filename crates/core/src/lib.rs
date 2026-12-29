//! Core event-sourcing contracts, stores, projections, and reactors.
//!
//! This crate owns the driver-free, worker-free event-sourcing engine:
//! [`EventSourced`], [`Store`], [`StoreBuilder`], [`MaterializedView`],
//! [`Projection`], [`Reactor`], [`SchemaRegistry`], and [`EventBackend`].

mod dependency;
mod effect;
mod engine;
mod lifecycle;
mod persistence;
pub mod projection;
mod reactor;
mod schema;
#[cfg(any(test, feature = "test-support"))]
mod testing;
mod view;
mod wire;

pub use cqrs_es::AggregateError;
use cqrs_es::CqrsFramework;
pub use cqrs_es::DomainEvent;
use cqrs_es::EventStore;
pub use cqrs_es::persist::EventUpcaster;
use cqrs_es::persist::PersistedEventStore;
use serde::Serialize;
use serde::de::DeserializeOwned;
use std::fmt::{Debug, Display};
use std::str::FromStr;

#[doc(hidden)]
pub use dependency::Cons;
pub use dependency::Nil;
pub use dependency::{DecodeError, Dependent, EntityList, Fold, HasEntity, OneOf, SyncFold};
#[doc(hidden)]
pub use effect::fx_marker;
pub use effect::{
    Contains, DispatchNotBuffered, Effect, Fx, Here, JobDispatch, JobList, There, fx, uneventful,
};
pub use engine::{
    CheckedCommit, CommitReceipt, CommitRequest, EngineError, OpaqueCommitRequest,
    OpaqueProposedEvent, OpaqueStoredEvent, PendingJob, PreparedCommit, PreparedJob,
    PreparedSnapshot, SnapshotUpdate, StreamIdentity, decode_opaque_payload, encode_opaque_payload,
    validate_expected_version,
};
#[doc(hidden)]
pub use engine::{JobIntent, stage, with_scope};
use lifecycle::Lifecycle;
pub use lifecycle::{LifecycleError, Never};
#[doc(hidden)]
pub use lifecycle::{decode_live_lifecycle, encode_live_lifecycle};
pub use persistence::{
    EventBackend, SCHEMA_REGISTRY_ID, ViewUpdateError, guard_snapshot, reconcile_schema,
    register_schema,
};
pub use projection::{EventPosition, Projection, ProjectionId};
pub use reactor::{
    RETRY_BASE_DELAY_MS, RETRY_MAX_ATTEMPTS, RETRY_MAX_DELAY_MS, Reactor, ReactorContext,
    retry_with_backoff,
};
pub use schema::{
    ReconcileError, SchemaReconciliation, SchemaRegistry, SchemaRegistryWriter, SchemaTarget,
    validate_snapshot_history,
};
#[cfg(any(test, feature = "test-support"))]
pub use testing::{ReactorHarness, SpyReactor, TestHarness, TestResult, TestStore, replay};
pub use view::{
    Column, MaterializedView, MaterializedViewError, MaterializedViewRecoveryMode,
    MaterializedViewReplay, MaterializedViewReplayRow, SnapshotHistory,
    validate_materialized_view_recovery,
};
#[doc(hidden)]
pub use wire::load_serialized_events;
#[cfg(any(test, feature = "test-support"))]
pub use wire::test_store;
pub use wire::{StoreBuilder, load_entity, send_command};

/// The core abstraction for event-sourced domain entities.
///
/// Command handlers decide synchronously from the command and entity state. Pass observations
/// on the command and return [`Effect::Dispatch`] for external work. The store commits the
/// dispatch event and job together before a worker runs it.
pub trait EventSourced:
    Clone + Debug + Send + Sync + Sized + Serialize + DeserializeOwned + 'static
{
    /// Aggregate identity type, used as the key in the event store.
    type Id: Debug
        + Display
        + FromStr<Err: std::error::Error + Send + Sync + 'static>
        + Clone
        + Send
        + Sync;
    /// Domain error type returned by command handlers and event application.
    type Error: DomainError;
    /// Command type that drives state transitions.
    type Command: Send + Sync;
    /// Domain event type emitted by commands and applied during replay.
    type Event: DomainEvent;
    /// Whether this entity has a materialized view (`Table` or `Nil`).
    type Materialized;
    /// Type-level list of jobs this entity may dispatch (`Nil` for none).
    type Jobs: JobList;

    /// Projection table name (for `Table` entities) or `Nil`.
    const MATERIALIZED_VIEW: Self::Materialized;
    /// Schema version for migration reconciliation.
    const SCHEMA_VERSION: u64;
    /// How many events between automatic snapshot boundaries.
    const SNAPSHOT_SIZE: usize;
    /// Unique string identifying this aggregate type in the event store.
    const AGGREGATE_TYPE: &'static str;
    /// Event retention policy for this entity.
    const COMPACTION_POLICY: CompactionPolicy;

    /// Create initial state from a genesis event.
    fn originate(event: &Self::Event) -> Option<Self>;

    /// Derive new entity from an event applied to the current one.
    fn evolve(entity: &Self, event: &Self::Event) -> Result<Option<Self>, Self::Error>;

    /// Handle a command when the entity doesn't exist yet.
    fn initialize(command: Self::Command) -> Result<Effect<Self>, Self::Error>;

    /// Handle a command against existing state.
    fn transition(&self, command: Self::Command) -> Result<Effect<Self>, Self::Error>;
}

/// Type-safe command dispatch for an event-sourced entity.
pub struct Store<Entity: EventSourced, Backend: EventBackend> {
    cqrs: EsCqrs<Entity, Backend>,
    event_store: PersistedEventStore<Backend::PersistenceRepo, Lifecycle<Entity>>,
}

impl<Entity: EventSourced, Backend: EventBackend> Store<Entity, Backend> {
    pub(crate) fn new(cqrs: EsCqrs<Entity, Backend>, backend: &Backend) -> Self {
        let event_store = PersistedEventStore::new_snapshot_store(
            backend.persistence_repo(Entity::COMPACTION_POLICY),
            Entity::SNAPSHOT_SIZE,
        );
        Self { cqrs, event_store }
    }

    /// Send a command to the entity identified by `id`.
    pub async fn send(
        &self,
        id: &Entity::Id,
        command: Entity::Command,
    ) -> Result<(), SendError<Entity>> {
        // Open a pending-job scope so any job an `Effect::Dispatch` carries is
        // drained by the repository's flush in the same commit transaction.
        engine::with_scope(self.cqrs.execute(&id.to_string(), command)).await
    }

    /// Load an entity's current state directly from the event store.
    pub async fn load(&self, id: &Entity::Id) -> Result<Option<Entity>, SendError<Entity>> {
        let context = self.event_store.load_aggregate(&id.to_string()).await?;

        Ok(context.aggregate.into_result()?)
    }
}

/// A materialized view table name.
#[derive(Debug, Clone, Copy)]
pub struct Table(
    /// The table declared by the entity for its materialized view.
    pub &'static str,
);

impl std::fmt::Display for Table {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let Self(name) = self;
        formatter.write_str(name)
    }
}

/// Whether old events may be deleted after they are captured in a snapshot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompactionPolicy {
    /// Keep all events indefinitely.
    Retain,
    /// Delete events at or before the current snapshot sequence.
    CompactAfterSnapshot,
    /// Preserve a trailing sequence window independently for each aggregate type and id.
    ///
    /// Delete only events both covered by the snapshot and at or below the
    /// stream's newest sequence minus `events`. Unsnapshotted events survive
    /// even when they exceed the window. Sparse histories may retain fewer
    /// rows than the numeric window. Without a snapshot, nothing is deleted.
    RetainLast {
        /// Width of the retained sequence interval; zero keeps only unsnapshotted events.
        events: usize,
    },
}

type EsCqrs<Entity, Backend> = CqrsFramework<
    Lifecycle<Entity>,
    PersistedEventStore<<Backend as EventBackend>::PersistenceRepo, Lifecycle<Entity>>,
>;

/// Error returned by [`Store::send`] and [`Store::load`].
pub type SendError<Entity> = AggregateError<LifecycleError<Entity>>;

impl<Entity: EventSourced> From<LifecycleError<Entity>> for SendError<Entity> {
    fn from(error: LifecycleError<Entity>) -> Self {
        Self::UserError(error)
    }
}

/// Bounds required for domain error types used with [`EventSourced`].
pub trait DomainError:
    std::error::Error + Clone + Serialize + DeserializeOwned + Send + Sync
{
}

impl<T> DomainError for T where
    T: std::error::Error + Clone + Serialize + DeserializeOwned + Send + Sync
{
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::lifecycle::tests::{Counter, CounterCommand, CounterError};
    use crate::view::tests::InMemoryViewBackend;

    #[tokio::test]
    async fn sending_a_dispatch_uses_a_fresh_scope_and_restores_the_callers_scope() {
        let store = test_store::<Counter, _>(&InMemoryViewBackend);
        let id = "counter".to_owned();
        with_scope(async {
            store.send(&id, CounterCommand::Dispatch).await.unwrap();
            let (request, _) = CommitRequest::prepare_repository("Outer", &[], None).unwrap();
            let (_, _, _, _, jobs) = request.check().unwrap().into_parts();
            assert!(
                jobs.is_empty(),
                "nested dispatch leaked into the outer commit"
            );
        })
        .await;
    }

    #[tokio::test]
    async fn missing_state_is_not_a_rejected_command() {
        let store = test_store::<Counter, _>(&InMemoryViewBackend);
        let id = "counter".to_owned();
        assert_eq!(store.load(&id).await.unwrap(), None);

        let rejected = store.send(&id, CounterCommand::Fail).await;
        assert!(matches!(
            rejected,
            Err(AggregateError::UserError(LifecycleError::Apply(
                CounterError::Rejected
            )))
        ));
    }
}
