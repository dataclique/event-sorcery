//! Startup wiring for native SQLite stores.

use cqrs_es::persist::{PersistenceError, SerializedEvent};
use std::future::{Future, ready};
use std::num::NonZeroUsize;

use event_sorcery::{
    CommittedEventRef, CommittedHead, CommittedPosition, CommittedReadError, CompactionPolicy,
    EventBackend, EventSourced, MaterializedView, MaterializedViewError, Nil, PersistenceBackend,
    ReconcileError, SchemaReconciliation, Table,
};

use crate::{NativeRepository, Reconciler, SqliteBackend, SqliteJobError, SqliteViewBackend};

impl PersistenceBackend for SqliteBackend {
    type PersistenceRepo = NativeRepository;

    type BootstrapError = SqliteJobError;

    type ViewBackend = SqliteViewBackend;

    fn persistence_repo(&self, policy: CompactionPolicy) -> NativeRepository {
        self.event_repo(policy)
    }

    async fn bootstrap_persistence(&self) -> Result<(), SqliteJobError> {
        self.migrate().await
    }

    async fn reconcile_unmaterialized<Entity: EventSourced<Materialized = Nil>>(
        &self,
    ) -> Result<(), ReconcileError> {
        let reconciler = Reconciler::new(self.pool.clone());
        let _ = reconciler.reconcile::<Entity>().await?;
        reconciler.record_version::<Entity>().await
    }

    async fn reconcile_materialized<Entity>(
        &self,
    ) -> Result<MaterializedView<Entity, SqliteViewBackend>, ReconcileError>
    where
        Entity: EventSourced<Materialized = Table> + 'static,
    {
        let pool = self.pool.clone();
        let reconciler = Reconciler::new(pool.clone());
        let reconciliation = reconciler.reconcile::<Entity>().await?;

        let projection = MaterializedView::with_backend(pool);

        // A schema version change can leave stored view payloads in an
        // incompatible format. `catch_up` only revisits views that are behind
        // on event sequence, so a view that is current but incompatible (the
        // normal state after a view-schema change with no new events) would
        // never be healed. On a detected schema change, rebuild every view
        // from the event log; otherwise just replay any events the view missed
        // due to a crash between event persistence and view update. Projected
        // entities are guaranteed `CompactionPolicy::Retain` (asserted above),
        // so the full history is always available to rebuild from. Either path
        // runs before registering the projection as a reactor so no concurrent
        // writes can interfere.
        let recovery = match reconciliation {
            SchemaReconciliation::Changed => projection.rebuild_all().await,
            SchemaReconciliation::Unchanged => projection.catch_up().await,
        };
        recovery.map_err(|error| match error {
            MaterializedViewError::Sqlx(sqlx_error) => ReconcileError::from(sqlx_error),
            MaterializedViewError::Persistence(persistence_error) => {
                ReconcileError::from(persistence_error)
            }
            other => ReconcileError::Persistence(PersistenceError::UnknownError(Box::new(other))),
        })?;

        // Mark the schema version reconciled only after the snapshot clear and
        // view recovery above have durably completed. A crash before this point
        // leaves the version unadvanced, so the next startup re-runs the whole
        // reconcile -- including rebuild_all -- instead of recording a version
        // whose view rebuild never finished.
        reconciler.record_version::<Entity>().await?;

        Ok(projection)
    }

    fn committed_head(
        &self,
    ) -> impl Future<Output = Result<CommittedHead, CommittedReadError<sqlx::Error>>> + Send {
        ready(Err(CommittedReadError::Inactive))
    }

    fn read_committed(
        &self,
        _after: Option<CommittedPosition>,
        _through: CommittedPosition,
        _limit: NonZeroUsize,
    ) -> impl Future<Output = Result<Vec<CommittedEventRef>, CommittedReadError<sqlx::Error>>> + Send
    {
        ready(Err(CommittedReadError::Inactive))
    }

    fn load_committed(
        &self,
        _reference: &CommittedEventRef,
    ) -> impl Future<Output = Result<SerializedEvent, CommittedReadError<sqlx::Error>>> + Send {
        ready(Err(CommittedReadError::Inactive))
    }
}
