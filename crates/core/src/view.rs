//! Backend-agnostic view for loading entity state from
//! materialized views.
//!
//! Generic over an explicitly selected [`EventBackend`](crate::EventBackend).
//! Database-specific construction and recovery live in the backend integrations.

use async_trait::async_trait;
use cqrs_es::persist::{PersistenceError, ViewRepository};
use cqrs_es::{Aggregate, EventEnvelope, Query};
use std::fmt::Debug;
use std::marker::PhantomData;
use std::num::{NonZeroU64, NonZeroUsize};
use std::ops::ControlFlow;
use std::str::FromStr;
use std::sync::Arc;
use tokio::time::{Duration, sleep};
use tracing::{error, trace, warn};

use crate::dependency::{Cons, Dependent, EntityList, Nil};
use crate::lifecycle::{Lifecycle, LifecycleError, Never};
use crate::persistence::{EventBackend, ViewUpdateError};
use crate::reactor::{
    RETRY_BASE_DELAY_MS, RETRY_MAX_ATTEMPTS, RETRY_MAX_DELAY_MS, Reactor, ReactorContext,
    retry_delays,
};
use crate::{CompactionPolicy, EventSourced, StreamIdentity, Table, validate_snapshot_history};

/// Materialized view of an event-sourced entity.
///
/// Provides [`load`](Self::load) to retrieve a single entity by ID.
/// Native materialized views also provide [`load_all`](Self::load_all) and
/// [`filter`](Self::filter) for typed column queries.
/// The backend is explicit in named types: `MaterializedView<Position, Backend>`.
/// Constructed through the selected native backend during wiring or directly
/// in CLI/test code.
pub struct MaterializedView<Entity: EventSourced, Backend: EventBackend> {
    repo: Arc<Backend::ViewRepo<Lifecycle<Entity>, Lifecycle<Entity>>>,
    backend: Option<Backend>,
    table: Option<Table>,
    _entity: PhantomData<Entity>,
}

impl<Entity, Backend> MaterializedView<Entity, Backend>
where
    Entity: EventSourced<Materialized = Table>,
    Backend: EventBackend,
{
    /// Constructs a native view without applying migrations or recording schema.
    pub fn with_backend(backend: Backend) -> Self {
        let table = Entity::MATERIALIZED_VIEW;
        let repo = Arc::new(backend.view_repo::<Lifecycle<Entity>, Lifecycle<Entity>>(table));
        Self {
            repo,
            backend: Some(backend),
            table: Some(table),
            _entity: PhantomData,
        }
    }

    /// Reads all live entities through the native storage backend.
    pub async fn load_all(&self) -> Result<Vec<(Entity::Id, Entity)>, MaterializedViewError<Entity>>
    where
        <Entity::Id as FromStr>::Err: Debug,
    {
        let (backend, table) = self.native_backing()?;
        Ok(Self::parse_rows(backend.view_rows(table).await?))
    }

    /// Validates a generated column and binds its domain value with the native driver.
    pub async fn filter<Value>(
        &self,
        column: Column,
        value: &Value,
    ) -> Result<Vec<(Entity::Id, Entity)>, MaterializedViewError<Entity>>
    where
        for<'query> &'query Value: sqlx::Encode<'query, Backend::Database>,
        Value: sqlx::Type<Backend::Database> + Send + Sync,
        <Entity::Id as FromStr>::Err: Debug,
    {
        let (backend, table) = self.native_backing()?;
        let rows = backend
            .filter_view::<Entity, Value>(table, column, value)
            .await?;
        Ok(Self::parse_rows(rows))
    }

    /// Replays missing events through a captured per-stream checkpoint.
    pub async fn catch_up(&self) -> Result<(), MaterializedViewError<Entity>> {
        let (backend, _) = self.native_backing()?;
        backend
            .recover_view::<Entity>(&MaterializedViewRecoveryMode::CatchUp)
            .await
    }

    /// Rebuilds one materialized row from retained history.
    ///
    /// Refuses to replace the row if history covered by a snapshot is unproven.
    pub async fn rebuild(&self, id: &Entity::Id) -> Result<(), MaterializedViewError<Entity>> {
        let (backend, _) = self.native_backing()?;
        backend
            .recover_view::<Entity>(&MaterializedViewRecoveryMode::RebuildOne {
                aggregate_id: id.to_string(),
            })
            .await
    }

    /// Rebuilds all materialized rows from retained history.
    ///
    /// Refuses the entire rebuild if any snapshot's covered history is unproven.
    pub async fn rebuild_all(&self) -> Result<(), MaterializedViewError<Entity>> {
        let (backend, _) = self.native_backing()?;
        backend
            .recover_view::<Entity>(&MaterializedViewRecoveryMode::RebuildAll)
            .await
    }

    fn native_backing(&self) -> Result<(&Backend, Table), MaterializedViewError<Entity>> {
        let (Some(backend), Some(table)) = (&self.backend, self.table) else {
            return Err(MaterializedViewError::MissingViewTable);
        };
        Ok((backend, table))
    }

    fn parse_rows(rows: Vec<(String, String)>) -> Vec<(Entity::Id, Entity)>
    where
        <Entity::Id as FromStr>::Err: Debug,
    {
        rows.into_iter()
            .filter_map(|(view_id, payload)| {
                let id: Entity::Id = match view_id.parse() {
                    Ok(id) => id,
                    Err(error) => {
                        warn!(view_id, ?error, "Failed to parse view ID");
                        return None;
                    }
                };

                let lifecycle: Lifecycle<Entity> = match serde_json::from_str(&payload) {
                    Ok(lifecycle) => lifecycle,
                    Err(error) => {
                        warn!(%id, ?error, "Failed to deserialize view payload");
                        return None;
                    }
                };

                if let Lifecycle::Live(entity) = lifecycle {
                    Some((id, entity))
                } else {
                    warn!(%id, "Skipping non-live aggregate in view");
                    None
                }
            })
            .collect()
    }
}

impl<Entity: EventSourced, Backend: EventBackend> MaterializedView<Entity, Backend> {
    #[cfg(test)]
    fn new(repo: Arc<Backend::ViewRepo<Lifecycle<Entity>, Lifecycle<Entity>>>) -> Self {
        Self {
            repo,
            backend: None,
            table: None,
            _entity: PhantomData,
        }
    }

    /// Load a single entity by ID from the materialized view.
    ///
    /// Delegates to the underlying view repository, then unwraps
    /// the internal `Lifecycle` wrapper. Returns `None` if the
    /// entity doesn't exist or hasn't been initialized yet.
    pub async fn load(
        &self,
        id: &Entity::Id,
    ) -> Result<Option<Entity>, MaterializedViewError<Entity>> {
        let view_id = id.to_string();

        trace!(%view_id, "Loading view");

        match self.repo.load(&view_id).await {
            Ok(Some(lifecycle)) => Ok(lifecycle.into_result()?),
            Ok(None) => Ok(None),
            Err(error) => Err(error)?,
        }
    }
}

/// A column name for view table queries.
///
/// Used with [`MaterializedView::filter`] to query materialized views
/// by generated column values. Column existence is validated
/// against the table schema at query time to catch stale
/// generated columns early.
#[derive(Debug, Clone)]
pub struct Column(pub &'static str);

impl std::fmt::Display for Column {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.0)
    }
}

/// Retained history selected for a materialized-view recovery pass.
#[derive(Clone, Debug)]
pub enum MaterializedViewRecoveryMode {
    /// Replay only streams whose materialized row is missing or behind.
    CatchUp,
    /// Replay missing events for one stream without resetting its checkpoint.
    CatchUpOne {
        /// Persisted aggregate identity selected for catch-up.
        aggregate_id: String,
    },
    /// Rebuild every materialized row from retained history.
    RebuildAll,
    /// Rebuild one materialized row from its retained stream.
    RebuildOne {
        /// Aggregate identity encoded by the existing CQRS framework.
        aggregate_id: String,
    },
}

#[derive(Debug)]
struct MaterializedViewCheckpoint {
    sequence: u64,
    payload: String,
}

/// One stream selected for recovery by an events-to-views left join.
#[derive(Debug)]
pub struct MaterializedViewReplayRow {
    /// Persisted aggregate identity of the authoritative event stream.
    pub aggregate_id: String,
    checkpoint: Option<MaterializedViewCheckpoint>,
    /// Positive event maximum captured in the same query as the checkpoint.
    pub maximum_sequence: NonZeroU64,
    snapshot_sequence: Option<u64>,
}

#[derive(Debug, thiserror::Error)]
#[error("materialized view checkpoint and payload must both be present or absent")]
struct IncompleteViewCheckpoint;

impl TryFrom<(String, Option<i64>, Option<String>, i64, Option<i64>)>
    for MaterializedViewReplayRow
{
    type Error = sqlx::Error;

    fn try_from(
        (aggregate_id, sequence, payload, maximum, snapshot): (
            String,
            Option<i64>,
            Option<String>,
            i64,
            Option<i64>,
        ),
    ) -> Result<Self, Self::Error> {
        let maximum =
            u64::try_from(maximum).map_err(|source| sqlx::Error::Decode(Box::new(source)))?;

        let maximum_sequence = NonZeroU64::try_from(maximum)
            .map_err(|source| sqlx::Error::Decode(Box::new(source)))?;

        let checkpoint = match (sequence, payload) {
            (None, None) => None,
            (Some(sequence), Some(payload)) => Some(MaterializedViewCheckpoint {
                sequence: u64::try_from(sequence)
                    .map_err(|source| sqlx::Error::Decode(Box::new(source)))?,
                payload,
            }),
            (None, Some(_)) | (Some(_), None) => {
                return Err(sqlx::Error::Decode(Box::new(IncompleteViewCheckpoint)));
            }
        };

        Ok(Self {
            aggregate_id,
            checkpoint,
            maximum_sequence,
            snapshot_sequence: snapshot
                .map(u64::try_from)
                .transpose()
                .map_err(|source| sqlx::Error::Decode(Box::new(source)))?,
        })
    }
}

/// Evidence of retained events through a persisted snapshot boundary.
#[derive(Debug)]
pub struct SnapshotHistory {
    /// Persisted ID of the snapshotted aggregate.
    pub aggregate_id: String,
    /// Last event sequence included in the snapshot.
    pub covered_sequence: i64,
    /// Number of retained events in sequences 1 through `covered_sequence`.
    pub retained_events: i64,
}

impl From<(String, i64, i64)> for SnapshotHistory {
    fn from((aggregate_id, covered_sequence, retained_events): (String, i64, i64)) -> Self {
        Self {
            aggregate_id,
            covered_sequence,
            retained_events,
        }
    }
}

/// Verifies that an entity retains history and that any supplied snapshot
/// boundaries have complete retained prefixes before modifying a view.
///
/// # Errors
///
/// Rejects compactable entities and rebuilds with unproven snapshot history.
pub fn validate_materialized_view_recovery<Entity: EventSourced<Materialized = Table>>(
    histories: &[SnapshotHistory],
) -> Result<(), MaterializedViewError<Entity>> {
    use CompactionPolicy::{CompactAfterSnapshot, Retain, RetainLast};

    let aggregate_type = <Lifecycle<Entity> as Aggregate>::TYPE;
    match Entity::COMPACTION_POLICY {
        Retain => {}
        CompactAfterSnapshot | RetainLast { .. } => {
            return Err(MaterializedViewError::RequiresRetainedHistory { aggregate_type });
        }
    }

    for history in histories {
        validate_snapshot_history(
            StreamIdentity::new(aggregate_type, history.aggregate_id.clone()),
            history.covered_sequence,
            history.retained_events,
        )
        .map_err(MaterializedViewError::UnprovenSnapshotHistory)?;
    }

    Ok(())
}

/// Stateful per-stream replay helper for materialized-view recovery.
///
/// Backends construct this from one [`MaterializedViewReplayRow`] to learn
/// the event sequence to read after, fetch the ordered `(sequence, payload)`
/// rows inside their own transaction, and call [`finish`](Self::finish) to
/// verify snapshot coverage, fold events, and serialize the resulting state.
pub struct MaterializedViewReplay<Entity: EventSourced<Materialized = Table>> {
    aggregate_id: String,
    lifecycle: Lifecycle<Entity>,
    after: u64,
    snapshot_sequence: Option<u64>,
}

impl<Entity: EventSourced<Materialized = Table>> MaterializedViewReplay<Entity> {
    /// Decodes the stored checkpoint (or falls back to genesis on incompatible
    /// JSON) and returns the replay state plus the sequence to read after.
    #[must_use]
    pub fn start(stream: MaterializedViewReplayRow) -> (Self, u64) {
        let aggregate_type = <Lifecycle<Entity> as Aggregate>::TYPE;
        let MaterializedViewReplayRow {
            aggregate_id,
            checkpoint,
            snapshot_sequence,
            ..
        } = stream;

        let (lifecycle, after) = match checkpoint {
            None => (Lifecycle::<Entity>::default(), 0),
            Some(MaterializedViewCheckpoint { sequence, payload }) => {
                match serde_json::from_str(&payload) {
                    Ok(state) => (state, sequence),
                    Err(error) => {
                        warn!(
                            aggregate_type,
                            %aggregate_id,
                            %error,
                            "Replaying incompatible view payload"
                        );
                        (Lifecycle::<Entity>::default(), 0)
                    }
                }
            }
        };

        (
            Self {
                aggregate_id,
                lifecycle,
                after,
                snapshot_sequence,
            },
            after,
        )
    }

    /// Validates snapshot-covered history, folds the loaded events, and
    /// serializes the updated lifecycle payload.
    ///
    /// # Errors
    ///
    /// Preserves unproven-range, payload-decoding, lifecycle, and serialization
    /// failures.
    pub fn finish(
        mut self,
        events: Vec<(i64, String)>,
    ) -> Result<String, MaterializedViewError<Entity>> {
        let aggregate_type = <Lifecycle<Entity> as Aggregate>::TYPE;
        if let Some(covered_through) = self
            .snapshot_sequence
            .filter(|&sequence| sequence > self.after)
        {
            let boundary = i64::try_from(covered_through)
                .map_err(|source| sqlx::Error::Decode(Box::new(source)))?;

            let retained_events = u64::try_from(
                events
                    .iter()
                    .take_while(|(sequence, _)| *sequence <= boundary)
                    .count(),
            )
            .map_err(|source| sqlx::Error::Decode(Box::new(source)))?;

            if retained_events != covered_through - self.after {
                return Err(MaterializedViewError::UnprovenReplayRange {
                    stream: StreamIdentity::new(aggregate_type, self.aggregate_id),
                    after: self.after,
                    covered_through,
                    retained_events,
                });
            }
        }

        for (_, payload) in events {
            let event =
                serde_json::from_str(&payload).map_err(|source| MaterializedViewError::Serde {
                    aggregate_id: self.aggregate_id.clone(),
                    source,
                })?;

            self.lifecycle.apply(event);
        }

        self.lifecycle.clone().into_result()?;
        serde_json::to_string(&self.lifecycle).map_err(|source| MaterializedViewError::Serde {
            aggregate_id: self.aggregate_id,
            source,
        })
    }
}

impl<Entity: EventSourced, Backend: EventBackend> Clone for MaterializedView<Entity, Backend> {
    fn clone(&self) -> Self {
        Self {
            repo: Arc::clone(&self.repo),
            backend: self.backend.clone(),
            table: self.table,
            _entity: PhantomData,
        }
    }
}

impl<Entity, Backend> Dependent for MaterializedView<Entity, Backend>
where
    Entity: EventSourced + 'static,
    Backend: EventBackend,
{
    type Dependencies = Cons<Entity, Nil>;
}

/// Errors from [`MaterializedView`] query operations.
#[derive(Debug, thiserror::Error)]
pub enum MaterializedViewError<Entity: EventSourced> {
    /// Replay requires an entity configured to retain its event history.
    #[error("view recovery requires retained history for aggregate '{aggregate_type}'")]
    RequiresRetainedHistory {
        /// Entity type whose view cannot be recovered from compactable history.
        aggregate_type: &'static str,
    },
    /// A rebuild needs history covered by a snapshot that cannot be proven complete.
    #[error("cannot rebuild view: {0}")]
    UnprovenSnapshotHistory(#[source] crate::ReconcileError),
    /// Catch-up cannot prove coverage between the view and the stored snapshot.
    #[error(
        "incomplete snapshot-covered replay for {stream:?}: \
         after {after}, through {covered_through}, retained {retained_events}"
    )]
    UnprovenReplayRange {
        /// Aggregate whose view could not catch up.
        stream: crate::StreamIdentity,
        /// Last event already covered by the decoded view, or zero for replay from scratch.
        after: u64,
        /// Last event covered by the aggregate snapshot.
        covered_through: u64,
        /// Number of retained events in the required snapshot-covered range.
        retained_events: u64,
    },
    /// This operation requires a view associated with a native view table.
    #[error("operation requires a view backed by a native persistence adapter")]
    MissingViewTable,
    #[error("column '{column}' does not exist in table '{table}'")]
    ColumnNotFound { column: Column, table: String },
    #[error(
        "generated column '{column}' has all NULL values in \
         table '{table}' ({row_count} rows) - likely stale \
         JSON path in migration"
    )]
    StaleColumn {
        column: Column,
        table: String,
        row_count: i64,
    },
    #[error("serde failed for aggregate '{aggregate_id}': {source}")]
    Serde {
        aggregate_id: String,
        source: serde_json::Error,
    },
    #[error("view query failed: {0}")]
    Sqlx(#[from] sqlx::Error),
    #[error("view repository operation failed: {0}")]
    Persistence(#[from] PersistenceError),
    #[error(transparent)]
    Lifecycle(Box<LifecycleError<Entity>>),
}

impl<Entity: EventSourced> From<LifecycleError<Entity>> for MaterializedViewError<Entity> {
    fn from(error: LifecycleError<Entity>) -> Self {
        Self::Lifecycle(Box::new(error))
    }
}

enum SkippedDelivery {
    Covered,
    InvalidCheckpoint(i64),
    Gap(DeliveryGap),
}

struct DeliveryGap {
    covered: usize,
    sequence: NonZeroUsize,
}

struct GapWait(Duration);

impl GapWait {
    fn for_batch() -> Self {
        let schedule = retry_delays(RETRY_BASE_DELAY_MS, RETRY_MAX_DELAY_MS);
        Self(
            schedule
                .zip(0..RETRY_MAX_ATTEMPTS)
                .map(|(delay, _)| delay)
                .sum(),
        )
    }

    fn spend(&mut self, delay: Duration) -> bool {
        let Self(remaining) = self;
        let Some(after_sleep) = remaining.checked_sub(delay) else {
            return false;
        };
        *remaining = after_sleep;
        true
    }
}

pub(crate) struct ViewQuery<Entity: EventSourced, Backend: EventBackend> {
    /// The builder's recovered native view, shared with the caller.
    pub(crate) view: Arc<MaterializedView<Entity, Backend>>,
}

#[async_trait]
impl<Entity, Backend> Query<Lifecycle<Entity>> for ViewQuery<Entity, Backend>
where
    Entity: EventSourced<Materialized = Table> + 'static,
    Backend: EventBackend,
    <Entity::Id as FromStr>::Err: Debug,
{
    async fn dispatch(&self, aggregate_id: &str, events: &[EventEnvelope<Lifecycle<Entity>>]) {
        let Ok(id) = aggregate_id.parse::<Entity::Id>() else {
            warn!(
                aggregate_id,
                aggregate_type = Entity::AGGREGATE_TYPE,
                "Failed to parse aggregate ID in view query"
            );
            return;
        };
        let view_id = id.to_string();
        let mut gap_wait = GapWait::for_batch();
        for envelope in events {
            let Some(sequence) = NonZeroUsize::new(envelope.sequence) else {
                error!(%view_id, sequence = envelope.sequence,
                    "Persisted event has an invalid zero sequence; refusing view delivery");
                continue;
            };
            let gap = self
                .view
                .deliver(
                    &view_id,
                    &envelope.payload,
                    self.view.table.and(Some(sequence)),
                    &mut gap_wait,
                )
                .await;
            if let Some(DeliveryGap { covered, sequence }) = gap {
                let mode = MaterializedViewRecoveryMode::CatchUpOne {
                    aggregate_id: aggregate_id.to_owned(),
                };
                if let Some(backend) = &self.view.backend
                    && let Err(error) = backend.recover_view::<Entity>(&mode).await
                {
                    error!(%view_id, covered, sequence = sequence.get(), ?error,
                        "Materialized view catch-up failed after a delivery gap");
                }
                // Catch-up captures the durable events, including the rest of this batch.
                return;
            }
        }
    }
}

#[async_trait]
impl<Entity, Backend> Reactor for MaterializedView<Entity, Backend>
where
    Entity: EventSourced + 'static,
    Backend: EventBackend,
{
    type Error = Never;

    async fn react(
        &self,
        event: <Self::Dependencies as EntityList>::Event,
    ) -> Result<(), Self::Error> {
        self.react_with_context(event, ReactorContext { sequence: None })
            .await
    }

    async fn react_with_context(
        &self,
        event: <Self::Dependencies as EntityList>::Event,
        delivery: ReactorContext,
    ) -> Result<(), Self::Error> {
        let (id, event) = event.into_inner();
        let view_id = id.to_string();
        // Only native construction establishes sequence-based checkpoints.
        // Plain custom repositories retain their opaque optimistic versions.
        let sequence = self.table.and(delivery.sequence);
        if let Some(DeliveryGap { covered, sequence }) = self
            .deliver(&view_id, &event, sequence, &mut GapWait::for_batch())
            .await
        {
            error!(%view_id, covered, sequence = sequence.get(),
                "Materialized view delivery is out of order; leaving checkpoint for recovery");
        }
        Ok(())
    }
}

impl<Entity: EventSourced, Backend: EventBackend> MaterializedView<Entity, Backend> {
    async fn deliver(
        &self,
        view_id: &str,
        event: &Entity::Event,
        sequence: Option<NonZeroUsize>,
        gap_wait: &mut GapWait,
    ) -> Option<DeliveryGap> {
        // Retry with exponential backoff: 10ms, 20ms, 40ms, ... capped at 1s.
        // 10 retries gives ~4.3s of total retry budget, enough for any
        // realistic burst of concurrent writers on the same aggregate.
        let max_retries = RETRY_MAX_ATTEMPTS;
        let base_delay_ms = RETRY_BASE_DELAY_MS;
        let max_delay_ms = RETRY_MAX_DELAY_MS;

        let delays = retry_delays(base_delay_ms, max_delay_ms);
        for (attempt, delay) in (0..=max_retries).zip(delays) {
            let outcome = Backend::try_update_view(&self.repo, view_id, |stored, context| {
                if let Some(sequence) = sequence {
                    let Ok(covered) = usize::try_from(context.version) else {
                        return ControlFlow::Break(SkippedDelivery::InvalidCheckpoint(
                            context.version,
                        ));
                    };
                    if sequence.get() <= covered {
                        return ControlFlow::Break(SkippedDelivery::Covered);
                    }
                    if covered.checked_add(1) != Some(sequence.get()) {
                        return ControlFlow::Break(SkippedDelivery::Gap(DeliveryGap {
                            covered,
                            sequence,
                        }));
                    }
                }
                let mut lifecycle = stored.unwrap_or_default();
                lifecycle.apply(event.clone());
                ControlFlow::Continue(lifecycle)
            })
            .await;

            use ViewUpdateError::{Load, Write};
            match outcome {
                Ok(None | Some(SkippedDelivery::Covered)) => return None,
                Ok(Some(SkippedDelivery::InvalidCheckpoint(version))) => {
                    error!(%view_id, version,
                        "Invalid view checkpoint; refusing event delivery");
                    return None;
                }
                Ok(Some(SkippedDelivery::Gap(gap))) => {
                    if attempt < max_retries && gap_wait.spend(delay) {
                        sleep(delay).await;
                        continue;
                    }
                    return Some(gap);
                }
                Err(Load(error)) if Backend::is_retryable_view_error(&error) => {
                    if attempt < max_retries {
                        warn!(
                            %view_id, attempt = attempt + 1, max_retries, ?delay,
                            "Storage contention loading view, retrying"
                        );
                        sleep(delay).await;
                        continue;
                    }

                    error!(
                        %view_id, max_retries,
                        "View load lost: Storage contention conflict persisted after all retries"
                    );
                    return None;
                }
                Err(Load(error)) => {
                    warn!(%view_id, ?error, "Failed to load view for update");
                    return None;
                }
                Err(Write(PersistenceError::OptimisticLockError)) if attempt < max_retries => {
                    warn!(
                        %view_id, attempt = attempt + 1, max_retries, ?delay,
                        "Optimistic lock conflict, retrying view update"
                    );
                    sleep(delay).await;
                }
                Err(Write(PersistenceError::OptimisticLockError)) => {
                    error!(
                        %view_id, max_retries,
                        "View update lost: optimistic lock conflict persisted after all retries"
                    );
                    return None;
                }
                Err(Write(error)) if Backend::is_retryable_view_error(&error) => {
                    if attempt < max_retries {
                        warn!(
                            %view_id, attempt = attempt + 1, max_retries, ?delay,
                            "Storage contention, retrying view update"
                        );
                        sleep(delay).await;
                    } else {
                        error!(
                            %view_id, max_retries,
                            "View update lost: Storage contention conflict persisted after all retries"
                        );
                        return None;
                    }
                }
                Err(Write(error)) => {
                    warn!(%view_id, ?error, "Failed to save view update");
                    return None;
                }
            }
        }

        None
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use async_trait::async_trait;
    use cqrs_es::persist::{
        PersistedEventRepository, PersistenceError, ReplayStream, SerializedEvent,
        SerializedSnapshot, ViewContext, ViewRepository,
    };
    use cqrs_es::{DomainEvent, View};
    use serde::{Deserialize, Serialize};
    use std::collections::HashMap;
    use std::future::{Future, poll_fn, ready};
    use std::sync::Arc;
    use std::task::Poll;
    use tokio::sync::RwLock;

    use super::*;
    use crate::lifecycle::Never;
    use crate::{CompactionPolicy, Effect, EventPosition, Nil, uneventful};

    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    struct TestEntity {
        name: String,
    }

    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    struct TestEvent;

    impl DomainEvent for TestEvent {
        fn event_type(&self) -> String {
            "TestEvent".to_string()
        }
        fn event_version(&self) -> String {
            "1.0".to_string()
        }
    }

    #[async_trait]
    impl EventSourced for TestEntity {
        type Id = String;
        type Error = Never;
        type Command = ();
        type Event = TestEvent;
        type Materialized = Nil;
        type Jobs = Nil;

        const MATERIALIZED_VIEW: Nil = Nil;
        const SCHEMA_VERSION: u64 = 1;
        const SNAPSHOT_SIZE: usize = 10;
        const AGGREGATE_TYPE: &'static str = "TestEntity";
        const COMPACTION_POLICY: CompactionPolicy = CompactionPolicy::Retain;

        fn originate(_event: &TestEvent) -> Option<Self> {
            Some(Self {
                name: "test".to_string(),
            })
        }

        fn evolve(entity: &Self, _event: &TestEvent) -> Result<Option<Self>, Never> {
            Ok(Some(entity.clone()))
        }

        async fn initialize(_command: ()) -> Result<Effect<Self>, Never> {
            uneventful()
        }

        async fn transition(&self, _command: ()) -> Result<Effect<Self>, Never> {
            uneventful()
        }
    }

    /// In-memory view repository for testing `MaterializedView::load`.
    pub(crate) struct InMemoryRepo<View, Agg>
    where
        View: cqrs_es::View<Agg>,
        Agg: cqrs_es::Aggregate,
    {
        views: RwLock<HashMap<String, View>>,
        _phantom: PhantomData<Agg>,
    }

    impl<View, Agg> InMemoryRepo<View, Agg>
    where
        View: cqrs_es::View<Agg> + Clone,
        Agg: cqrs_es::Aggregate,
    {
        fn with(entries: Vec<(&str, View)>) -> Self {
            let views = entries
                .into_iter()
                .map(|(id, view)| (id.to_owned(), view))
                .collect();

            Self {
                views: RwLock::new(views),
                _phantom: PhantomData,
            }
        }
    }

    impl<View, Agg> ViewRepository<View, Agg> for InMemoryRepo<View, Agg>
    where
        View: cqrs_es::View<Agg> + Clone,
        Agg: cqrs_es::Aggregate,
    {
        async fn load(&self, aggregate_id: &str) -> Result<Option<View>, PersistenceError> {
            Ok(self.views.read().await.get(aggregate_id).cloned())
        }

        async fn load_with_context(
            &self,
            aggregate_id: &str,
        ) -> Result<Option<(View, ViewContext)>, PersistenceError> {
            let view = self.views.read().await.get(aggregate_id).cloned();
            Ok(view.map(|view| {
                let context = ViewContext::new(aggregate_id.to_string(), 0);
                (view, context)
            }))
        }

        async fn update_view(
            &self,
            view: View,
            context: ViewContext,
        ) -> Result<(), PersistenceError> {
            self.views
                .write()
                .await
                .insert(context.view_instance_id, view);
            Ok(())
        }
    }

    #[derive(Clone)]
    pub(crate) struct StubEventRepo(
        pub(crate) fn(&[SerializedEvent]) -> Result<(), PersistenceError>,
    );

    impl PersistedEventRepository for StubEventRepo {
        fn get_events<A: Aggregate>(
            &self,
            aggregate_id: &str,
        ) -> impl Future<Output = Result<Vec<SerializedEvent>, PersistenceError>> + Send {
            ready(if aggregate_id == "conflict" {
                Err(PersistenceError::OptimisticLockError)
            } else {
                Ok(vec![])
            })
        }

        fn get_last_events<A: Aggregate>(
            &self,
            _aggregate_id: &str,
            _last_sequence: usize,
        ) -> impl Future<Output = Result<Vec<SerializedEvent>, PersistenceError>> + Send {
            std::future::ready(Ok(vec![]))
        }

        fn get_snapshot<A: Aggregate>(
            &self,
            _aggregate_id: &str,
        ) -> impl Future<Output = Result<Option<SerializedSnapshot>, PersistenceError>> + Send
        {
            std::future::ready(Ok(None))
        }

        fn persist<A: Aggregate>(
            &self,
            events: &[SerializedEvent],
            _snapshot_update: Option<(String, serde_json::Value, usize)>,
        ) -> impl Future<Output = Result<(), PersistenceError>> + Send {
            ready((self.0)(events))
        }

        fn stream_events<A: Aggregate>(
            &self,
            _aggregate_id: &str,
        ) -> impl Future<Output = Result<ReplayStream, PersistenceError>> + Send {
            std::future::ready(Err(PersistenceError::OptimisticLockError))
        }

        fn stream_all_events<A: Aggregate>(
            &self,
        ) -> impl Future<Output = Result<ReplayStream, PersistenceError>> + Send {
            std::future::ready(Err(PersistenceError::OptimisticLockError))
        }
    }

    macro_rules! view_only_backend {
        () => {
            fn reconcile<Entity: EventSourced<Materialized = Nil> + 'static>(
                &self,
            ) -> impl Future<Output = Result<(), crate::ReconcileError>> + Send {
                ready(Ok(()))
            }

            fn reconcile_view<Entity: EventSourced<Materialized = Table> + 'static>(
                &self,
            ) -> impl Future<Output = Result<MaterializedView<Entity, Self>, crate::ReconcileError>> + Send {
                ready(Err(sqlx::Error::PoolClosed.into()))
            }
        };
    }

    #[derive(Clone)]
    pub(crate) struct InMemoryViewBackend;

    impl EventBackend for InMemoryViewBackend {
        view_only_backend!();

        type PersistenceRepo = StubEventRepo;

        type ViewRepo<ViewState, AggregateType>
            = InMemoryRepo<ViewState, AggregateType>
        where
            ViewState: View<AggregateType> + Clone + 'static,
            AggregateType: Aggregate + 'static;

        type Database = sqlx::Any;

        type BootstrapError = Never;

        fn persistence_repo(&self, _policy: CompactionPolicy) -> Self::PersistenceRepo {
            StubEventRepo(|_| Ok(()))
        }

        fn view_repo<ViewState, AggregateType>(
            &self,
            _table: Table,
        ) -> Self::ViewRepo<ViewState, AggregateType>
        where
            ViewState: View<AggregateType> + Clone + 'static,
            AggregateType: Aggregate + 'static,
        {
            InMemoryRepo::with(vec![])
        }

        fn view_rows(
            &self,
            _table: Table,
        ) -> impl Future<Output = Result<Vec<(String, String)>, sqlx::Error>> + Send {
            ready(Ok(vec![]))
        }

        fn filter_view<Entity, Value>(
            &self,
            _table: Table,
            _column: Column,
            _value: &Value,
        ) -> impl Future<Output = Result<Vec<(String, String)>, MaterializedViewError<Entity>>> + Send
        where
            Entity: EventSourced,
            for<'query> &'query Value: sqlx::Encode<'query, Self::Database>,
            Value: sqlx::Type<Self::Database> + Send + Sync,
        {
            ready(Ok(vec![]))
        }

        fn recover_view<Entity>(
            &self,
            _mode: &MaterializedViewRecoveryMode,
        ) -> impl Future<Output = Result<(), MaterializedViewError<Entity>>> + Send
        where
            Entity: EventSourced<Materialized = Table>,
        {
            ready(Ok(()))
        }

        fn bootstrap_persistence(
            &self,
        ) -> impl Future<Output = Result<(), Self::BootstrapError>> + Send {
            ready(Ok(()))
        }

        fn event_head(
            &self,
        ) -> impl Future<Output = Result<Option<EventPosition>, sqlx::Error>> + Send {
            ready(Ok(None))
        }

        fn read_events(
            &self,
            _after: Option<EventPosition>,
            _through: EventPosition,
            _limit: NonZeroUsize,
        ) -> impl Future<Output = Result<Vec<(EventPosition, SerializedEvent)>, sqlx::Error>> + Send
        {
            ready(Ok(vec![]))
        }
    }

    type TestInMemoryRepo = InMemoryRepo<Lifecycle<TestEntity>, Lifecycle<TestEntity>>;
    type TestView = MaterializedView<TestEntity, InMemoryViewBackend>;

    use std::sync::atomic::{AtomicU32, Ordering};

    use crate::dependency::OneOf;
    use crate::reactor::Reactor;

    /// In-memory view repository that returns `OptimisticLockError`
    /// a configurable number of times before succeeding.
    struct ConflictingRepo<View, Agg>
    where
        View: cqrs_es::View<Agg>,
        Agg: cqrs_es::Aggregate,
    {
        views: RwLock<HashMap<String, (View, i64)>>,
        remaining_conflicts: AtomicU32,
        _phantom: PhantomData<Agg>,
    }

    impl<View, Agg> ConflictingRepo<View, Agg>
    where
        View: cqrs_es::View<Agg>,
        Agg: cqrs_es::Aggregate,
    {
        fn new(conflicts: u32) -> Self {
            Self {
                views: RwLock::new(HashMap::new()),
                remaining_conflicts: AtomicU32::new(conflicts),
                _phantom: PhantomData,
            }
        }

        fn with_view(self, aggregate_id: &str, view: View) -> Self {
            let mut views = self.views.into_inner();
            views.insert(aggregate_id.to_string(), (view, 1));
            Self {
                views: RwLock::new(views),
                ..self
            }
        }
    }

    impl<View, Agg> ViewRepository<View, Agg> for ConflictingRepo<View, Agg>
    where
        View: cqrs_es::View<Agg> + Clone,
        Agg: cqrs_es::Aggregate,
    {
        async fn load(&self, aggregate_id: &str) -> Result<Option<View>, PersistenceError> {
            Ok(self
                .views
                .read()
                .await
                .get(aggregate_id)
                .map(|(view, _version)| view.clone()))
        }

        async fn load_with_context(
            &self,
            aggregate_id: &str,
        ) -> Result<Option<(View, ViewContext)>, PersistenceError> {
            let guard = self.views.read().await;
            Ok(guard.get(aggregate_id).map(|(view, version)| {
                let context = ViewContext::new(aggregate_id.to_string(), *version);
                (view.clone(), context)
            }))
        }

        async fn update_view(
            &self,
            view: View,
            context: ViewContext,
        ) -> Result<(), PersistenceError> {
            let remaining = self.remaining_conflicts.load(Ordering::SeqCst);

            if remaining > 0 {
                self.remaining_conflicts
                    .store(remaining - 1, Ordering::SeqCst);
                return Err(PersistenceError::OptimisticLockError);
            }

            let new_version = context.version + 1;
            self.views
                .write()
                .await
                .insert(context.view_instance_id, (view, new_version));

            Ok(())
        }
    }

    #[derive(Clone)]
    struct ConflictingViewBackend;

    impl EventBackend for ConflictingViewBackend {
        view_only_backend!();

        type PersistenceRepo = StubEventRepo;

        type ViewRepo<ViewState, AggregateType>
            = ConflictingRepo<ViewState, AggregateType>
        where
            ViewState: View<AggregateType> + Clone + 'static,
            AggregateType: Aggregate + 'static;

        type Database = sqlx::Any;

        type BootstrapError = Never;

        fn persistence_repo(&self, _policy: CompactionPolicy) -> Self::PersistenceRepo {
            StubEventRepo(|_| Ok(()))
        }

        fn view_repo<ViewState, AggregateType>(
            &self,
            _table: Table,
        ) -> Self::ViewRepo<ViewState, AggregateType>
        where
            ViewState: View<AggregateType> + Clone + 'static,
            AggregateType: Aggregate + 'static,
        {
            ConflictingRepo::new(0)
        }

        fn view_rows(
            &self,
            _table: Table,
        ) -> impl Future<Output = Result<Vec<(String, String)>, sqlx::Error>> + Send {
            ready(Ok(vec![]))
        }

        fn filter_view<Entity, Value>(
            &self,
            _table: Table,
            _column: Column,
            _value: &Value,
        ) -> impl Future<Output = Result<Vec<(String, String)>, MaterializedViewError<Entity>>> + Send
        where
            Entity: EventSourced,
            for<'query> &'query Value: sqlx::Encode<'query, Self::Database>,
            Value: sqlx::Type<Self::Database> + Send + Sync,
        {
            ready(Ok(vec![]))
        }

        fn recover_view<Entity>(
            &self,
            _mode: &MaterializedViewRecoveryMode,
        ) -> impl Future<Output = Result<(), MaterializedViewError<Entity>>> + Send
        where
            Entity: EventSourced<Materialized = Table>,
        {
            ready(Ok(()))
        }

        fn bootstrap_persistence(
            &self,
        ) -> impl Future<Output = Result<(), Self::BootstrapError>> + Send {
            ready(Ok(()))
        }

        fn event_head(
            &self,
        ) -> impl Future<Output = Result<Option<EventPosition>, sqlx::Error>> + Send {
            ready(Ok(None))
        }

        fn read_events(
            &self,
            _after: Option<EventPosition>,
            _through: EventPosition,
            _limit: NonZeroUsize,
        ) -> impl Future<Output = Result<Vec<(EventPosition, SerializedEvent)>, sqlx::Error>> + Send
        {
            ready(Ok(vec![]))
        }
    }

    type TestConflictingRepo = ConflictingRepo<Lifecycle<TestEntity>, Lifecycle<TestEntity>>;
    type TestConflictingView = MaterializedView<TestEntity, ConflictingViewBackend>;

    /// Minimal `sqlx::error::DatabaseError` impl so tests don't need real
    /// SQLite lock contention -- just a stand-in with a controllable
    /// extended result code. Mirrors `TestDatabaseError` in `reactor.rs`.
    #[derive(Debug)]
    struct TestBusyDatabaseError {
        code: String,
    }

    impl std::fmt::Display for TestBusyDatabaseError {
        fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(formatter, "test database error (code {})", self.code)
        }
    }

    impl std::error::Error for TestBusyDatabaseError {}

    impl sqlx::error::DatabaseError for TestBusyDatabaseError {
        fn message(&self) -> &'static str {
            "test database error"
        }

        fn code(&self) -> Option<std::borrow::Cow<'_, str>> {
            Some(std::borrow::Cow::Borrowed(&self.code))
        }

        fn as_error(&self) -> &(dyn std::error::Error + Send + Sync + 'static) {
            self
        }

        fn as_error_mut(&mut self) -> &mut (dyn std::error::Error + Send + Sync + 'static) {
            self
        }

        fn into_error(self: Box<Self>) -> Box<dyn std::error::Error + Send + Sync + 'static> {
            self
        }

        fn kind(&self) -> sqlx::error::ErrorKind {
            sqlx::error::ErrorKind::Other
        }
    }

    fn busy_persistence_error() -> PersistenceError {
        let boxed_sqlx_error: Box<dyn std::error::Error + Send + Sync + 'static> =
            Box::new(sqlx::Error::Database(Box::new(TestBusyDatabaseError {
                code: "5".to_string(),
            })));
        PersistenceError::ConnectionError(boxed_sqlx_error)
    }

    /// In-memory view repository that returns a busy-classified
    /// `PersistenceError::ConnectionError` a configurable number of times
    /// before succeeding. Mirrors `ConflictingRepo`, but for the SQLite-busy
    /// retry path rather than the optimistic-lock retry path.
    struct BusyRepo<View, Agg>
    where
        View: cqrs_es::View<Agg>,
        Agg: cqrs_es::Aggregate,
    {
        views: RwLock<HashMap<String, (View, i64)>>,
        remaining_busy_failures: AtomicU32,
        remaining_load_busy_failures: AtomicU32,
        recoveries: Arc<AtomicU32>,
        _phantom: PhantomData<Agg>,
    }

    impl<View, Agg> BusyRepo<View, Agg>
    where
        View: cqrs_es::View<Agg>,
        Agg: cqrs_es::Aggregate,
    {
        /// Fails `update_view` a configurable number of times before succeeding.
        fn new(busy_failures: u32) -> Self {
            Self {
                views: RwLock::new(HashMap::new()),
                remaining_busy_failures: AtomicU32::new(busy_failures),
                remaining_load_busy_failures: AtomicU32::new(0),
                recoveries: Arc::new(AtomicU32::new(0)),
                _phantom: PhantomData,
            }
        }

        /// Fails `load_with_context` a configurable number of times before
        /// succeeding, instead of `update_view`. Exercises the load-side busy
        /// retry branch in `MaterializedView::react`.
        fn new_with_load_failures(load_busy_failures: u32) -> Self {
            Self {
                views: RwLock::new(HashMap::new()),
                remaining_busy_failures: AtomicU32::new(0),
                remaining_load_busy_failures: AtomicU32::new(load_busy_failures),
                recoveries: Arc::new(AtomicU32::new(0)),
                _phantom: PhantomData,
            }
        }

        fn with_view(self, aggregate_id: &str, view: View) -> Self {
            let mut views = self.views.into_inner();
            views.insert(aggregate_id.to_string(), (view, 1));
            Self {
                views: RwLock::new(views),
                ..self
            }
        }
    }

    impl<View, Agg> ViewRepository<View, Agg> for BusyRepo<View, Agg>
    where
        View: cqrs_es::View<Agg> + Clone,
        Agg: cqrs_es::Aggregate,
    {
        async fn load(&self, aggregate_id: &str) -> Result<Option<View>, PersistenceError> {
            Ok(self
                .views
                .read()
                .await
                .get(aggregate_id)
                .map(|(view, _version)| view.clone()))
        }

        async fn load_with_context(
            &self,
            aggregate_id: &str,
        ) -> Result<Option<(View, ViewContext)>, PersistenceError> {
            let remaining = self.remaining_load_busy_failures.load(Ordering::SeqCst);

            if remaining > 0 {
                self.remaining_load_busy_failures
                    .store(remaining - 1, Ordering::SeqCst);
                return Err(busy_persistence_error());
            }

            let guard = self.views.read().await;
            Ok(guard.get(aggregate_id).map(|(view, version)| {
                let context = ViewContext::new(aggregate_id.to_string(), *version);
                (view.clone(), context)
            }))
        }

        async fn update_view(
            &self,
            view: View,
            context: ViewContext,
        ) -> Result<(), PersistenceError> {
            let remaining = self.remaining_busy_failures.load(Ordering::SeqCst);

            if remaining > 0 {
                self.remaining_busy_failures
                    .store(remaining - 1, Ordering::SeqCst);
                return Err(busy_persistence_error());
            }

            let new_version = context.version + 1;
            self.views
                .write()
                .await
                .insert(context.view_instance_id, (view, new_version));

            Ok(())
        }
    }

    #[derive(Clone)]
    struct BusyViewBackend {
        recoveries: Arc<AtomicU32>,
    }

    impl EventBackend for BusyViewBackend {
        view_only_backend!();

        type PersistenceRepo = StubEventRepo;

        type ViewRepo<ViewState, AggregateType>
            = BusyRepo<ViewState, AggregateType>
        where
            ViewState: View<AggregateType> + Clone + 'static,
            AggregateType: Aggregate + 'static;

        type Database = sqlx::Any;

        type BootstrapError = Never;

        fn persistence_repo(&self, _policy: CompactionPolicy) -> Self::PersistenceRepo {
            StubEventRepo(|_| Ok(()))
        }

        fn view_repo<ViewState, AggregateType>(
            &self,
            _table: Table,
        ) -> Self::ViewRepo<ViewState, AggregateType>
        where
            ViewState: View<AggregateType> + Clone + 'static,
            AggregateType: Aggregate + 'static,
        {
            BusyRepo {
                recoveries: Arc::clone(&self.recoveries),
                ..BusyRepo::new(0)
            }
        }

        fn view_rows(
            &self,
            _table: Table,
        ) -> impl Future<Output = Result<Vec<(String, String)>, sqlx::Error>> + Send {
            poll_fn(|_| unreachable!("gap recovery does not scan materialized views"))
        }

        fn filter_view<Entity, Value>(
            &self,
            _table: Table,
            _column: Column,
            _value: &Value,
        ) -> impl Future<Output = Result<Vec<(String, String)>, MaterializedViewError<Entity>>> + Send
        where
            Entity: EventSourced,
            for<'query> &'query Value: sqlx::Encode<'query, Self::Database>,
            Value: sqlx::Type<Self::Database> + Send + Sync,
        {
            poll_fn(|_| unreachable!("gap recovery does not filter materialized views"))
        }

        fn recover_view<Entity>(
            &self,
            mode: &MaterializedViewRecoveryMode,
        ) -> impl Future<Output = Result<(), MaterializedViewError<Entity>>> + Send
        where
            Entity: EventSourced<Materialized = Table>,
        {
            let recoveries = Arc::clone(&self.recoveries);
            let matched = matches!(
                mode,
                MaterializedViewRecoveryMode::CatchUpOne { aggregate_id } if aggregate_id == "id-1"
            );

            poll_fn(move |_| {
                assert!(matched);
                recoveries.fetch_add(1, Ordering::SeqCst);
                Poll::Ready(Err(sqlx::Error::PoolClosed.into()))
            })
        }

        fn is_retryable_view_error(error: &(dyn std::error::Error + 'static)) -> bool {
            matches!(error.downcast_ref::<PersistenceError>(), Some(PersistenceError::ConnectionError(source)) if matches!(source.downcast_ref::<sqlx::Error>(), Some(sqlx::Error::Database(database)) if database.try_downcast_ref::<TestBusyDatabaseError>().is_some()))
        }

        fn bootstrap_persistence(
            &self,
        ) -> impl Future<Output = Result<(), Self::BootstrapError>> + Send {
            ready(Ok(()))
        }

        fn event_head(
            &self,
        ) -> impl Future<Output = Result<Option<EventPosition>, sqlx::Error>> + Send {
            ready(Ok(None))
        }

        fn read_events(
            &self,
            _after: Option<EventPosition>,
            _through: EventPosition,
            _limit: NonZeroUsize,
        ) -> impl Future<Output = Result<Vec<(EventPosition, SerializedEvent)>, sqlx::Error>> + Send
        {
            ready(Ok(vec![]))
        }
    }

    type TestBusyRepo = BusyRepo<Lifecycle<TestEntity>, Lifecycle<TestEntity>>;
    type TestBusyView = MaterializedView<TestEntity, BusyViewBackend>;

    // `Counter` (defined below for the `catch_up` tests) has an `evolve` that
    // actually mutates its state, unlike `TestEntity`'s no-op `evolve`. The
    // busy-retry success tests use it so a silently dropped update (rather
    // than a genuinely retried-and-applied one) would show up as a failed
    // assertion instead of passing either way.
    type CounterBusyRepo = BusyRepo<Lifecycle<Counter>, Lifecycle<Counter>>;
    type CounterBusyView = MaterializedView<Counter, BusyViewBackend>;

    #[tokio::test]
    async fn react_retries_on_optimistic_lock_conflict() {
        let entity = TestEntity {
            name: "original".to_string(),
        };
        let repo: TestConflictingRepo =
            ConflictingRepo::new(2).with_view("id-1", Lifecycle::Live(entity));
        let view: TestConflictingView = MaterializedView::new(Arc::new(repo));

        let event: OneOf<(String, TestEvent), Never> = OneOf::Here(("id-1".to_string(), TestEvent));

        view.react(event).await.unwrap();

        // evolve clones the entity unchanged, but the update was persisted
        let result = view.load(&"id-1".to_string()).await.unwrap();
        assert_eq!(
            result,
            Some(TestEntity {
                name: "original".to_string(),
            })
        );
    }

    #[tokio::test(start_paused = true)]
    async fn react_gives_up_after_max_retries() {
        // 11 conflicts exceeds the max of 10 retries (attempts 0..=10)
        let entity = TestEntity {
            name: "original".to_string(),
        };
        let repo: Arc<TestConflictingRepo> =
            Arc::new(ConflictingRepo::new(11).with_view("id-1", Lifecycle::Live(entity.clone())));
        let view: TestConflictingView = MaterializedView::new(Arc::clone(&repo));

        let event: OneOf<(String, TestEvent), Never> = OneOf::Here(("id-1".to_string(), TestEvent));

        // Should not panic -- react swallows the error
        view.react(event).await.unwrap();

        // All 11 attempts were made (counter decremented from 11 to 0)
        assert_eq!(repo.remaining_conflicts.load(Ordering::SeqCst), 0);

        // View should still have the original entity (update never succeeded)
        let result = view.load(&"id-1".to_string()).await.unwrap();
        assert_eq!(result, Some(entity));
    }

    #[tokio::test]
    async fn react_succeeds_without_conflict() {
        let entity = TestEntity {
            name: "original".to_string(),
        };
        let repo: TestConflictingRepo =
            ConflictingRepo::new(0).with_view("id-1", Lifecycle::Live(entity));
        let view: TestConflictingView = MaterializedView::new(Arc::new(repo));

        let event: OneOf<(String, TestEvent), Never> = OneOf::Here(("id-1".to_string(), TestEvent));

        view.react(event).await.unwrap();

        let result = view.load(&"id-1".to_string()).await.unwrap();
        assert_eq!(
            result,
            Some(TestEntity {
                name: "original".to_string(),
            })
        );
    }

    #[tokio::test(start_paused = true)]
    async fn native_dispatch_waits_one_budget_and_attempts_recovery_once() {
        let id = "id-1".to_string();
        let view = Arc::new(CounterBusyView::with_backend(BusyViewBackend {
            recoveries: Arc::new(AtomicU32::new(0)),
        }));
        view.repo
            .update_view(
                Lifecycle::Live(Counter { value: 0 }),
                ViewContext::new(id.clone(), 0),
            )
            .await
            .unwrap();
        let query = ViewQuery { view: view.clone() };
        let batch = [3, 4].map(|sequence| EventEnvelope {
            aggregate_id: id.clone(),
            sequence,
            payload: CounterEvent::Incremented,
            metadata: HashMap::new(),
        });

        let started_at = tokio::time::Instant::now();
        query.dispatch(&id, &batch).await;

        assert_eq!(started_at.elapsed(), Duration::from_millis(4_270));
        assert_eq!(view.repo.recoveries.load(Ordering::SeqCst), 1);
        let (_, context) = view.repo.load_with_context(&id).await.unwrap().unwrap();
        assert_eq!(context.version, 1);
        assert_eq!(view.load(&id).await.unwrap(), Some(Counter { value: 0 }));
    }

    #[tokio::test(start_paused = true)]
    async fn a_second_gap_cannot_restart_the_batch_wait() {
        let repo: Arc<CounterBusyRepo> =
            Arc::new(BusyRepo::new(0).with_view("id-1", Lifecycle::Live(Counter { value: 0 })));
        let view: CounterBusyView = MaterializedView::new(repo);
        let event = CounterEvent::Incremented;
        let mut wait = GapWait::for_batch();
        let initial_time = tokio::time::Instant::now();
        for sequence in [3, 4] {
            let gap = view
                .deliver(
                    "id-1",
                    &event,
                    Some(sequence.try_into().unwrap()),
                    &mut wait,
                )
                .await
                .unwrap();
            assert_eq!(gap.covered, 1);
            assert_eq!(gap.sequence.get(), sequence);
            assert_eq!(initial_time.elapsed(), Duration::from_millis(4_270));
        }
        assert_eq!(
            view.load(&"id-1".to_string()).await.unwrap(),
            Some(Counter { value: 0 })
        );
    }

    #[tokio::test(start_paused = true)]
    async fn custom_repository_keeps_opaque_versions_during_sequenced_delivery() {
        let repo: Arc<CounterBusyRepo> =
            Arc::new(BusyRepo::new(0).with_view("id-1", Lifecycle::Live(Counter { value: 0 })));
        let view: CounterBusyView = MaterializedView::new(repo);
        let event: OneOf<(String, CounterEvent), Never> =
            OneOf::Here(("id-1".to_string(), CounterEvent::Incremented));
        view.react_with_context(
            event,
            ReactorContext {
                sequence: Some(3_usize.try_into().unwrap()),
            },
        )
        .await
        .unwrap();
        assert_eq!(
            view.load(&"id-1".to_string()).await.unwrap(),
            Some(Counter { value: 1 })
        );
    }

    #[tokio::test]
    async fn react_retries_on_sqlite_busy_error_then_succeeds() {
        // Succeeds on the 3rd attempt, so total sleep is 10ms + 20ms -- fast.
        let repo: Arc<CounterBusyRepo> =
            Arc::new(BusyRepo::new(2).with_view("id-1", Lifecycle::Live(Counter { value: 0 })));
        let view: CounterBusyView = MaterializedView::new(Arc::clone(&repo));

        let event: OneOf<(String, CounterEvent), Never> =
            OneOf::Here(("id-1".to_string(), CounterEvent::Incremented));

        view.react(event).await.unwrap();

        // Both busy failures were consumed by retries before the write succeeded.
        assert_eq!(repo.remaining_busy_failures.load(Ordering::SeqCst), 0);

        // Counter::evolve actually increments the value, so this only passes
        // if the retried write was truly applied -- a silently dropped update
        // (e.g. a missing/broken retry arm) would leave the view at 0.
        let result = view.load(&"id-1".to_string()).await.unwrap();
        assert_eq!(result, Some(Counter { value: 1 }));
    }

    #[tokio::test]
    async fn react_retries_on_sqlite_busy_load_error_then_succeeds() {
        // Succeeds loading on the 3rd attempt, so total sleep is 10ms + 20ms.
        let repo: Arc<CounterBusyRepo> = Arc::new(
            BusyRepo::new_with_load_failures(2)
                .with_view("id-1", Lifecycle::Live(Counter { value: 0 })),
        );
        let view: CounterBusyView = MaterializedView::new(Arc::clone(&repo));

        let event: OneOf<(String, CounterEvent), Never> =
            OneOf::Here(("id-1".to_string(), CounterEvent::Incremented));

        view.react(event).await.unwrap();

        // Both load-busy failures were consumed by retries before the load
        // succeeded.
        assert_eq!(repo.remaining_load_busy_failures.load(Ordering::SeqCst), 0);

        // Proves the retried load was followed by a real applied write, not a
        // silently dropped update.
        let result = view.load(&"id-1".to_string()).await.unwrap();
        assert_eq!(result, Some(Counter { value: 1 }));
    }

    #[tokio::test(start_paused = true)]
    async fn react_gives_up_after_sqlite_busy_load_conflict_persists() {
        // 11 load-busy failures exceeds the max of 10 retries (attempts 0..=10)
        let repo: Arc<CounterBusyRepo> = Arc::new(
            BusyRepo::new_with_load_failures(11)
                .with_view("id-1", Lifecycle::Live(Counter { value: 0 })),
        );
        let view: CounterBusyView = MaterializedView::new(Arc::clone(&repo));

        let event: OneOf<(String, CounterEvent), Never> =
            OneOf::Here(("id-1".to_string(), CounterEvent::Incremented));

        // Should not panic -- react swallows the error
        view.react(event).await.unwrap();

        // All 11 attempts were made (counter decremented from 11 to 0)
        assert_eq!(repo.remaining_load_busy_failures.load(Ordering::SeqCst), 0);

        // View should still have the original value (update never succeeded)
        let result = view.load(&"id-1".to_string()).await.unwrap();
        assert_eq!(result, Some(Counter { value: 0 }));
    }

    #[tokio::test(start_paused = true)]
    async fn react_gives_up_after_sqlite_busy_conflict_persists() {
        // 11 busy failures exceeds the max of 10 retries (attempts 0..=10)
        let entity = TestEntity {
            name: "original".to_string(),
        };
        let repo: Arc<TestBusyRepo> =
            Arc::new(BusyRepo::new(11).with_view("id-1", Lifecycle::Live(entity.clone())));
        let view: TestBusyView = MaterializedView::new(Arc::clone(&repo));

        let event: OneOf<(String, TestEvent), Never> = OneOf::Here(("id-1".to_string(), TestEvent));

        // Should not panic -- react swallows the error
        view.react(event).await.unwrap();

        // All 11 attempts were made (counter decremented from 11 to 0)
        assert_eq!(repo.remaining_busy_failures.load(Ordering::SeqCst), 0);

        // View should still have the original entity (update never succeeded)
        let result = view.load(&"id-1".to_string()).await.unwrap();
        assert_eq!(result, Some(entity));
    }

    #[tokio::test]
    async fn load_live_entity_returns_some() {
        let entity = TestEntity {
            name: "alice".to_string(),
        };
        let repo: TestInMemoryRepo =
            InMemoryRepo::with(vec![("id-1", Lifecycle::Live(entity.clone()))]);
        let view: TestView = MaterializedView::new(Arc::new(repo));

        let result = view.load(&"id-1".to_string()).await.unwrap();

        assert_eq!(result, Some(entity));
    }

    #[test]
    fn replay_rejects_half_checkpoints_and_invalid_sequence_ranges() {
        for (sequence, payload, maximum, snapshot) in [
            (Some(1), None, 2, None),
            (None, Some("{}"), 2, None),
            (Some(-1), Some("{}"), 2, None),
            (None, None, 0, None),
            (None, None, 2, Some(-1)),
        ] {
            let row = MaterializedViewReplayRow::try_from((
                "order".to_owned(),
                sequence,
                payload.map(str::to_owned),
                maximum,
                snapshot,
            ));

            assert!(matches!(row, Err(sqlx::Error::Decode(_))), "{row:?}");
        }
    }

    #[test]
    fn replay_resumes_a_live_checkpoint_but_demands_history_for_an_unreadable_one() {
        let row = |payload| {
            MaterializedViewReplayRow::try_from((
                "one".to_owned(),
                Some(2),
                Some(payload),
                2,
                Some(2),
            ))
            .unwrap()
        };

        let payload = crate::encode_live_lifecycle(&Counter { value: 4 }).unwrap();
        let (resume, after) = MaterializedViewReplay::<Counter>::start(row(payload.clone()));
        assert_eq!(after, 2);
        assert_eq!(resume.finish(vec![]).unwrap(), payload);

        let (restart, after) = MaterializedViewReplay::<Counter>::start(row("{".into()));
        assert_eq!(after, 0);
        assert!(matches!(
            restart.finish(vec![]),
            Err(MaterializedViewError::UnprovenReplayRange { after: 0, .. })
        ));
    }

    #[tokio::test]
    async fn load_missing_view_returns_none() {
        let repo: TestInMemoryRepo = InMemoryRepo::with(vec![]);
        let view: TestView = MaterializedView::new(Arc::new(repo));

        let result = view.load(&"nonexistent".to_string()).await.unwrap();

        assert_eq!(result, None);
    }

    #[tokio::test]
    async fn load_uninitialized_returns_none() {
        let repo: TestInMemoryRepo = InMemoryRepo::with(vec![("id-1", Lifecycle::Uninitialized)]);
        let view: TestView = MaterializedView::new(Arc::new(repo));

        let result = view.load(&"id-1".to_string()).await.unwrap();

        assert_eq!(result, None);
    }

    #[tokio::test]
    async fn load_failed_returns_error() {
        let error = LifecycleError::EventCantOriginate { event: TestEvent };
        let repo: TestInMemoryRepo = InMemoryRepo::with(vec![(
            "id-1",
            Lifecycle::Failed {
                error: error.clone(),
                last_valid_entity: None,
            },
        )]);
        let view: TestView = MaterializedView::new(Arc::new(repo));

        let result = view.load(&"id-1".to_string()).await;

        assert!(matches!(
            result.unwrap_err(),
            MaterializedViewError::Lifecycle(boxed)
                if matches!(*boxed, LifecycleError::EventCantOriginate { .. })
        ));
    }

    #[test]
    fn recovery_requires_complete_history_for_every_snapshot() {
        let complete = SnapshotHistory::from(("first".to_owned(), 2, 2));
        let incomplete = SnapshotHistory::from(("second".to_owned(), 3, 2));

        validate_materialized_view_recovery::<Counter>(std::slice::from_ref(&complete)).unwrap();
        let error =
            validate_materialized_view_recovery::<Counter>(&[complete, incomplete]).unwrap_err();

        assert!(
            matches!(error, MaterializedViewError::UnprovenSnapshotHistory(
            crate::ReconcileError::UnprovenSnapshotHistory { stream, covered_sequence: 3, retained_events: 2 }
        ) if stream == StreamIdentity::new("Counter", "second"))
        );
    }

    // -- catch_up tests --

    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    pub(crate) struct Counter {
        value: i64,
    }

    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    pub(crate) enum CounterEvent {
        Created { initial: i64 },
        Incremented,
    }

    impl DomainEvent for CounterEvent {
        fn event_type(&self) -> String {
            match self {
                Self::Created { .. } => "CounterEvent::Created".to_string(),
                Self::Incremented => "CounterEvent::Incremented".to_string(),
            }
        }

        fn event_version(&self) -> String {
            "1.0".to_string()
        }
    }

    #[async_trait]
    impl EventSourced for Counter {
        type Id = String;
        type Error = Never;
        type Command = ();
        type Event = CounterEvent;
        type Materialized = Table;
        type Jobs = Nil;

        const MATERIALIZED_VIEW: Table = Table("counter_view");
        const SCHEMA_VERSION: u64 = 1;
        const SNAPSHOT_SIZE: usize = 10;
        const AGGREGATE_TYPE: &'static str = "Counter";
        const COMPACTION_POLICY: CompactionPolicy = CompactionPolicy::Retain;

        fn originate(event: &CounterEvent) -> Option<Self> {
            match event {
                CounterEvent::Created { initial } => Some(Self { value: *initial }),
                CounterEvent::Incremented => None,
            }
        }

        fn evolve(entity: &Self, event: &CounterEvent) -> Result<Option<Self>, Never> {
            match event {
                CounterEvent::Created { .. } => Ok(None),
                CounterEvent::Incremented => Ok(Some(Self {
                    value: entity.value + 1,
                })),
            }
        }

        async fn initialize(_command: ()) -> Result<Effect<Self>, Never> {
            uneventful()
        }

        async fn transition(&self, _command: ()) -> Result<Effect<Self>, Never> {
            uneventful()
        }
    }
}
