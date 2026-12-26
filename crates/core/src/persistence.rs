//! Persistence capabilities for native stores, independent of worker operation.

use cqrs_es::persist::{
    PersistedEventRepository, PersistenceError, SerializedEvent, SerializedSnapshot, ViewContext,
    ViewRepository,
};
use cqrs_es::{Aggregate, View};
use std::future::Future;
use std::num::NonZeroUsize;
use std::ops::ControlFlow;
use tracing::warn;

use crate::engine::EngineError;
use crate::schema::{REGISTRY_ID, SchemaRegistryWriter};
use crate::{
    Column, CompactionPolicy, EventPosition, EventSourced, MaterializedView, MaterializedViewError,
    MaterializedViewRecoveryMode, Nil, ReconcileError, SchemaReconciliation, SchemaRegistry,
    SchemaTarget, Table,
};

/// Storage required to execute, reconcile, and reload native aggregates.
///
/// Repositories must atomically persist command events, snapshots and dispatched
/// jobs. Bootstrap applies library-owned migrations; it does not reconcile an
/// entity's schema or start workers. Callers invoke bootstrap explicitly.
///
/// ```
/// use event_sorcery_core::*;
///
/// fn persistence_only<Backend: EventBackend>(backend: Backend) {
///     let _builder = StoreBuilder::<SchemaRegistry, Backend>::with_backend(backend);
///
///     let _store: Option<Store<SchemaRegistry, Backend>> = None;
/// }
///
/// async fn bootstrap<Backend: EventBackend>(
///     backend: &Backend,
/// ) -> Result<(), Backend::BootstrapError> {
///     backend.bootstrap_persistence().await
/// }
/// ```
pub trait EventBackend: Clone + Send + Sync + 'static {
    /// The repository used by the existing cqrs-es execution path.
    type PersistenceRepo: PersistedEventRepository + Send + Sync + 'static;

    /// View repository for materialized views of `ViewState` over `AggregateType`.
    type ViewRepo<ViewState, AggregateType>: ViewRepository<ViewState, AggregateType>
        + Send
        + Sync
        + 'static
    where
        ViewState: View<AggregateType> + Clone + 'static,
        AggregateType: Aggregate + 'static;

    /// Native SQLx encoding contract accepted by typed column filters.
    type Database: sqlx::Database;

    /// Failure while applying library-owned storage migrations.
    type BootstrapError: std::error::Error + Send + Sync + 'static;

    /// Constructs a repository honoring the entity's retention policy.
    fn persistence_repo(&self, policy: CompactionPolicy) -> Self::PersistenceRepo;

    /// Constructs a view repository for `table`.
    fn view_repo<ViewState, AggregateType>(
        &self,
        table: Table,
    ) -> Self::ViewRepo<ViewState, AggregateType>
    where
        ViewState: View<AggregateType> + Clone + 'static,
        AggregateType: Aggregate + 'static;

    /// Reads serialized view rows for the typed materialized-view decoder.
    fn view_rows(
        &self,
        table: Table,
    ) -> impl Future<Output = Result<Vec<(String, String)>, sqlx::Error>> + Send;

    /// Validates a column and executes its native typed equality filter.
    fn filter_view<Entity, Value>(
        &self,
        table: Table,
        column: Column,
        value: &Value,
    ) -> impl Future<Output = Result<Vec<(String, String)>, MaterializedViewError<Entity>>> + Send
    where
        Entity: EventSourced,
        for<'query> &'query Value: sqlx::Encode<'query, Self::Database>,
        Value: sqlx::Type<Self::Database> + Send + Sync;

    /// Owns a standalone recovery transaction and replays retained history.
    fn recover_view<Entity>(
        &self,
        mode: &MaterializedViewRecoveryMode,
    ) -> impl Future<Output = Result<(), MaterializedViewError<Entity>>> + Send
    where
        Entity: EventSourced<Materialized = Table>;

    /// Runs one live delivery against the observed state and its optimistic context.
    fn try_update_view<ViewState, AggregateType, Skip>(
        repository: &Self::ViewRepo<ViewState, AggregateType>,
        view_id: &str,
        apply: impl FnOnce(Option<ViewState>, &ViewContext) -> ControlFlow<Skip, ViewState> + Send,
    ) -> impl Future<Output = Result<Option<Skip>, ViewUpdateError>> + Send
    where
        ViewState: View<AggregateType> + Clone + 'static,
        AggregateType: Aggregate + 'static,
        Skip: Send,
    {
        async move {
            let (stored, context) = match repository
                .load_with_context(view_id)
                .await
                .map_err(ViewUpdateError::Load)?
            {
                Some((stored, context)) => (Some(stored), context),
                None => (None, ViewContext::new(view_id.to_owned(), 0)),
            };

            match apply(stored, &context) {
                ControlFlow::Break(skipped) => Ok(Some(skipped)),
                ControlFlow::Continue(view) => {
                    repository
                        .update_view(view, context)
                        .await
                        .map_err(ViewUpdateError::Write)?;
                    Ok(None)
                }
            }
        }
    }

    /// Classifies storage contention that can safely retry a complete projection update.
    fn is_retryable_view_error(_error: &(dyn std::error::Error + 'static)) -> bool {
        false
    }

    /// Applies library-owned migrations without changing existing data.
    fn bootstrap_persistence(
        &self,
    ) -> impl Future<Output = Result<(), Self::BootstrapError>> + Send;

    /// Returns the highest globally visible event position, or `None` when empty.
    fn event_head(&self)
    -> impl Future<Output = Result<Option<EventPosition>, sqlx::Error>> + Send;

    /// Reads up to `limit` globally ordered events in `(after, through]`.
    fn read_events(
        &self,
        after: Option<EventPosition>,
        through: EventPosition,
        limit: NonZeroUsize,
    ) -> impl Future<Output = Result<Vec<(EventPosition, SerializedEvent)>, sqlx::Error>> + Send;

    /// Reconciles the schema of an entity without a materialized view.
    fn reconcile<Entity: EventSourced<Materialized = Nil> + 'static>(
        &self,
    ) -> impl Future<Output = Result<(), ReconcileError>> + Send;

    /// Reconciles the schema and recovers the view before exposing it to readers.
    fn reconcile_view<Entity: EventSourced<Materialized = Table> + 'static>(
        &self,
    ) -> impl Future<Output = Result<MaterializedView<Entity, Self>, ReconcileError>> + Send;
}

/// Storage phase that failed during one live projection delivery.
#[derive(Debug, thiserror::Error)]
pub enum ViewUpdateError {
    /// The previous view state could not be loaded.
    #[error("failed to load the view for update")]
    Load(#[source] PersistenceError),
    /// The new view state could not be saved.
    #[error("failed to save the view update")]
    Write(#[source] PersistenceError),
}

/// Stable identity of the singleton schema authority's event stream.
pub const SCHEMA_REGISTRY_ID: &str = REGISTRY_ID;

/// Replays schema authority and applies the shared entity compatibility policy.
pub fn reconcile_schema<Entity: EventSourced>(
    payloads: Vec<String>,
) -> Result<SchemaReconciliation, ReconcileError> {
    let registry = SchemaRegistry::from_payloads(payloads)?;
    let target = SchemaTarget::new(
        Entity::AGGREGATE_TYPE,
        Entity::SCHEMA_VERSION,
        Entity::COMPACTION_POLICY,
    );
    target.reconciliation(registry.as_ref())
}

/// Records reconciliation through the existing registry command on a caller-owned repository.
pub async fn register_schema<Entity: EventSourced, Repository: PersistedEventRepository>(
    repository: Repository,
) -> Result<(), ReconcileError> {
    let target = SchemaTarget::new(
        Entity::AGGREGATE_TYPE,
        Entity::SCHEMA_VERSION,
        Entity::COMPACTION_POLICY,
    );
    SchemaRegistryWriter::new(repository).record(&target).await
}

/// Applies the shared retention policy to a repository's decoded snapshot.
pub fn guard_snapshot<AggregateType: Aggregate>(
    snapshot: SerializedSnapshot,
    policy: CompactionPolicy,
) -> Result<SerializedSnapshot, PersistenceError> {
    // Retained history can rebuild; compacted history may exist only in this snapshot.
    match policy {
        CompactionPolicy::Retain => Ok(snapshot),
        CompactionPolicy::CompactAfterSnapshot | CompactionPolicy::RetainLast { .. } => {
            match AggregateType::deserialize(&snapshot.aggregate) {
                Ok(_) => Ok(snapshot),
                Err(source) => {
                    warn!(
                        aggregate_type = AggregateType::TYPE,
                        aggregate_id = snapshot.aggregate_id,
                        %source,
                        "Incompatible snapshot for a compactable aggregate cannot be \
                         safely rebuilt from events; surfacing error"
                    );
                    Err(EngineError::Json(source).into())
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use async_trait::async_trait;
    use cqrs_es::persist::{PersistenceError, SerializedSnapshot};
    use proptest::prelude::{Just, any, prop_assert_eq, prop_oneof, proptest};
    use serde::{Deserialize, Serialize};
    use serde_json::json;

    use super::{SCHEMA_REGISTRY_ID, guard_snapshot, reconcile_schema, register_schema};
    use crate::lifecycle::Lifecycle;
    use crate::view::tests::StubEventRepo;
    use crate::{
        CompactionPolicy, DomainEvent, Effect, EventSourced, Never, Nil, ReconcileError,
        SchemaReconciliation,
    };

    #[derive(Clone, Debug, Serialize, Deserialize)]
    struct SchemaProbe<const VERSION: u64, const COMPACT: bool> {
        value: u64,
    }

    #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
    enum ProbeEvent {
        ValueWritten { value: u64 },
    }

    impl DomainEvent for ProbeEvent {
        fn event_type(&self) -> String {
            "ValueWritten".to_string()
        }

        fn event_version(&self) -> String {
            "1".to_string()
        }
    }

    #[async_trait]
    impl<const VERSION: u64, const COMPACT: bool> EventSourced for SchemaProbe<VERSION, COMPACT> {
        type Id = String;
        type Command = u64;
        type Event = ProbeEvent;
        type Error = Never;
        type Materialized = Nil;
        type Jobs = Nil;

        const AGGREGATE_TYPE: &'static str = "PersistenceProbe";
        const SCHEMA_VERSION: u64 = VERSION;
        const SNAPSHOT_SIZE: usize = 2;
        const COMPACTION_POLICY: CompactionPolicy = if COMPACT {
            CompactionPolicy::CompactAfterSnapshot
        } else {
            CompactionPolicy::Retain
        };
        const MATERIALIZED_VIEW: Nil = Nil;

        fn originate(event: &Self::Event) -> Option<Self> {
            let ProbeEvent::ValueWritten { value } = event;
            Some(Self { value: *value })
        }

        fn evolve(_entity: &Self, event: &Self::Event) -> Result<Option<Self>, Never> {
            Ok(Self::originate(event))
        }

        async fn initialize(value: u64) -> Result<Effect<Self>, Never> {
            Ok(Effect::Events(vec![ProbeEvent::ValueWritten { value }]))
        }

        async fn transition(&self, value: u64) -> Result<Effect<Self>, Never> {
            Self::initialize(value).await
        }
    }

    #[tokio::test]
    async fn registration_records_the_entity_version_and_propagates_write_conflicts() {
        let repository = StubEventRepo(|events| {
            assert_eq!(events.len(), 1);
            assert_eq!(events[0].aggregate_id, SCHEMA_REGISTRY_ID);
            assert_eq!(
                events[0].payload,
                json!({"VersionUpdated": {"name": "PersistenceProbe", "version": 2}})
            );
            Err(PersistenceError::OptimisticLockError)
        });

        let failed = register_schema::<SchemaProbe<2, false>, _>(repository).await;
        assert!(matches!(
            failed,
            Err(ReconcileError::Aggregate {
                source: crate::AggregateError::AggregateConflict,
                ..
            })
        ));

        register_schema::<SchemaProbe<2, false>, _>(StubEventRepo(|_| Ok(())))
            .await
            .unwrap();
    }

    #[test]
    fn reconciliation_distinguishes_first_registration_restart_and_retained_upgrade() {
        let cases = [
            (vec![], SchemaReconciliation::Changed),
            (
                vec![
                    json!({"VersionUpdated": {"name": "PersistenceProbe", "version": 2}})
                        .to_string(),
                ],
                SchemaReconciliation::Unchanged,
            ),
            (
                vec![
                    json!({"VersionUpdated": {"name": "PersistenceProbe", "version": 1}})
                        .to_string(),
                ],
                SchemaReconciliation::Changed,
            ),
        ];
        for (payloads, expected) in cases {
            assert_eq!(
                reconcile_schema::<SchemaProbe<2, false>>(payloads).unwrap(),
                expected
            );
        }
        assert_eq!(
            reconcile_schema::<SchemaProbe<2, true>>(vec![]).unwrap(),
            SchemaReconciliation::Changed,
        );
    }

    #[test]
    fn reconciliation_refuses_a_registered_compactable_upgrade() {
        let error = reconcile_schema::<SchemaProbe<2, true>>(vec![
            json!({"VersionUpdated": {"name": "PersistenceProbe", "version": 1}}).to_string(),
        ])
        .unwrap_err();
        let ReconcileError::CompactedSnapshotClear {
            aggregate,
            old_version,
            new_version,
        } = error
        else {
            panic!("expected a compacted schema mismatch, got {error:?}");
        };
        assert_eq!(aggregate, "PersistenceProbe");
        assert_eq!(old_version, Some(1));
        assert_eq!(new_version, 2);
    }

    #[test]
    fn reconciliation_preserves_malformed_registry_payload_errors() {
        let error =
            reconcile_schema::<SchemaProbe<2, false>>(vec![json!({"obsolete": true}).to_string()])
                .unwrap_err();
        let ReconcileError::Json { source, .. } = error else {
            panic!("expected a registry payload error, got {error:?}");
        };
        assert_eq!(source.classify(), serde_json::error::Category::Data);
    }

    proptest! {
        #[test]
        fn snapshot_guard_preserves_valid_payload_and_independent_counters_for_each_policy(
            value in any::<u64>(),
            policy in prop_oneof![
                Just(CompactionPolicy::Retain),
                Just(CompactionPolicy::CompactAfterSnapshot),
                Just(CompactionPolicy::RetainLast { events: 2 }),
            ],
        ) {
            let snapshot = guard_snapshot::<Lifecycle<SchemaProbe<1, false>>>(
                SerializedSnapshot {
                    aggregate_id: "probe".to_string(),
                    aggregate: json!({"Live": {"value": value}}),
                    current_sequence: 6,
                    current_snapshot: 3,
                },
                policy,
            )
            .unwrap();
            prop_assert_eq!(
                (
                    snapshot.aggregate_id,
                    snapshot.aggregate,
                    snapshot.current_sequence,
                    snapshot.current_snapshot,
                ),
                ("probe".to_string(), json!({"Live": {"value": value}}), 6, 3),
            );
        }
    }

    #[test]
    fn snapshot_guard_leaves_incompatible_retained_payload_available_for_rebuild() {
        let snapshot = guard_snapshot::<Lifecycle<SchemaProbe<1, false>>>(
            SerializedSnapshot {
                aggregate_id: "probe".to_string(),
                aggregate: json!({"obsolete": true}),
                current_sequence: 6,
                current_snapshot: 3,
            },
            CompactionPolicy::Retain,
        )
        .unwrap();
        assert_eq!(snapshot.aggregate_id, "probe");
        assert_eq!(snapshot.aggregate, json!({"obsolete": true}));
        assert_eq!(snapshot.current_sequence, 6);
        assert_eq!(snapshot.current_snapshot, 3);
    }

    #[test]
    fn snapshot_guard_preserves_decode_errors_when_compacted_history_cannot_rebuild() {
        for policy in [
            CompactionPolicy::CompactAfterSnapshot,
            CompactionPolicy::RetainLast { events: 2 },
        ] {
            let error = guard_snapshot::<Lifecycle<SchemaProbe<1, false>>>(
                SerializedSnapshot {
                    aggregate_id: "probe".to_string(),
                    aggregate: json!({"obsolete": true}),
                    current_sequence: 6,
                    current_snapshot: 3,
                },
                policy,
            )
            .unwrap_err();
            let PersistenceError::DeserializationError(source) = error else {
                panic!("expected the snapshot decode failure, got {error:?}");
            };
            let source = source.downcast::<serde_json::Error>().unwrap();
            assert_eq!(source.classify(), serde_json::error::Category::Data);
        }
    }
}
