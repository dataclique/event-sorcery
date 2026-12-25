//! Startup wiring and persistence backend implementation for SQLite.

use cqrs_es::persist::{PersistenceError, SerializedEvent, ViewContext};
use cqrs_es::{Aggregate, View};
use sqlx::{Row, Sqlite};
use std::num::NonZeroUsize;
use std::ops::ControlFlow;

use event_sorcery::{
    Column, CompactionPolicy, EventBackend, EventPosition, EventSourced, MaterializedView,
    MaterializedViewError, MaterializedViewRecoveryMode, Nil, Reconcile, ReconcileError,
    ReconcileOutput, SchemaReconciliation, Table, ViewUpdateError,
};

use crate::{
    MIGRATOR, NativeRepository, Reconciler, SqliteBackend, SqliteJobError,
    SqliteProjectionFilterError, SqliteViewError, SqliteViewRepository,
};

impl EventBackend for SqliteBackend {
    type PersistenceRepo = NativeRepository;

    type ViewRepo<ViewState, AggregateType>
        = SqliteViewRepository<ViewState, AggregateType>
    where
        ViewState: View<AggregateType> + Clone + 'static,
        AggregateType: Aggregate + 'static;

    type Database = Sqlite;

    type BootstrapError = SqliteJobError;

    fn persistence_repo(&self, policy: CompactionPolicy) -> NativeRepository {
        NativeRepository::new(self.pool.clone(), policy)
    }

    fn view_repo<ViewState, AggregateType>(
        &self,
        Table(table): Table,
    ) -> Self::ViewRepo<ViewState, AggregateType>
    where
        ViewState: View<AggregateType> + Clone + 'static,
        AggregateType: Aggregate + 'static,
    {
        SqliteViewRepository::new(self.pool.clone(), table.to_string())
    }

    async fn view_rows(&self, Table(table): Table) -> Result<Vec<(String, String)>, sqlx::Error> {
        crate::projection_rows(&self.pool, table).await
    }

    async fn filter_view<Entity, Value>(
        &self,
        Table(table): Table,
        column: Column,
        value: &Value,
    ) -> Result<Vec<(String, String)>, MaterializedViewError<Entity>>
    where
        Entity: EventSourced,
        for<'query> &'query Value: sqlx::Encode<'query, Sqlite>,
        Value: sqlx::Type<Sqlite> + Send + Sync,
    {
        let Column(column_name) = column;
        crate::filter_projection(&self.pool, table, column_name, value)
            .await
            .map_err(|error| {
                use SqliteProjectionFilterError::{ColumnNotFound, Sql, StaleColumn};

                match error {
                    ColumnNotFound => MaterializedViewError::ColumnNotFound {
                        column,
                        table: table.to_string(),
                    },
                    StaleColumn { row_count } => MaterializedViewError::StaleColumn {
                        column,
                        table: table.to_string(),
                        row_count,
                    },
                    Sql(source) => MaterializedViewError::Sqlx(source),
                }
            })
    }

    async fn recover_view<Entity>(
        &self,
        mode: &MaterializedViewRecoveryMode,
    ) -> Result<(), MaterializedViewError<Entity>>
    where
        Entity: EventSourced<Materialized = Table>,
    {
        crate::recover_materialized_view(&self.pool, mode.clone(), |mut storage, mode| {
            Box::pin(async move { storage.recover::<Entity>(&mode).await })
        })
        .await
    }

    async fn try_update_view<ViewState, AggregateType, Skip>(
        repository: &Self::ViewRepo<ViewState, AggregateType>,
        view_id: &str,
        apply: impl FnOnce(Option<ViewState>, &ViewContext) -> ControlFlow<Skip, ViewState> + Send,
    ) -> Result<Option<Skip>, ViewUpdateError>
    where
        ViewState: View<AggregateType> + Clone + 'static,
        AggregateType: Aggregate + 'static,
        Skip: Send,
    {
        let stored = repository
            .read_version_and_payload(view_id)
            .await
            .map_err(|error| ViewUpdateError::Load(error.into()))?;

        let (view, version, payload) = match stored {
            Some((version, payload)) => {
                let view = serde_json::from_str(&payload).map_err(|error| {
                    ViewUpdateError::Load(SqliteViewError::Deserialization(error).into())
                })?;

                (Some(view), version, Some(payload))
            }
            None => (None, 0, None),
        };

        let context = ViewContext::new(view_id.to_owned(), version);
        let view = match apply(view, &context) {
            ControlFlow::Break(skipped) => return Ok(Some(skipped)),
            ControlFlow::Continue(view) => view,
        };

        repository
            .write_view(view, context, payload.as_deref())
            .await
            .map_err(|error| ViewUpdateError::Write(error.into()))?;

        Ok(None)
    }

    fn is_retryable_view_error(error: &(dyn std::error::Error + 'static)) -> bool {
        crate::is_retryable_sqlite_busy(error)
    }

    async fn bootstrap_persistence(&self) -> Result<(), SqliteJobError> {
        MIGRATOR.run(&self.pool).await.map_err(sqlx::Error::from)?;
        Ok(())
    }

    async fn event_head(&self) -> Result<Option<EventPosition>, sqlx::Error> {
        let max_rowid: Option<i64> = sqlx::query_scalar("SELECT MAX(rowid) FROM events")
            .fetch_one(&self.pool)
            .await?;

        Ok(max_rowid.and_then(|rowid| EventPosition::from_storage(0, rowid)))
    }

    async fn read_events(
        &self,
        after: Option<EventPosition>,
        through: EventPosition,
        limit: NonZeroUsize,
    ) -> Result<Vec<(EventPosition, SerializedEvent)>, sqlx::Error> {
        let start = after
            .and_then(EventPosition::into_storage)
            .map_or(0, |(_, id)| id);

        let Some((_, end)) = through.into_storage() else {
            return Ok(vec![]);
        };
        let bound = i64::try_from(limit.get()).unwrap_or(i64::MAX);

        let rows = sqlx::query(
            "SELECT rowid, aggregate_id, sequence, aggregate_type, event_type,
                    event_version, payload, metadata
             FROM events
             WHERE rowid > ?1 AND rowid <= ?2
             ORDER BY rowid ASC
             LIMIT ?3",
        )
        .bind(start)
        .bind(end)
        .bind(bound)
        .fetch_all(&self.pool)
        .await?;

        let mut events = Vec::with_capacity(rows.len());
        for row in rows {
            let rowid: i64 = row.try_get("rowid")?;
            let position = EventPosition::from_storage(0, rowid)
                .ok_or_else(|| sqlx::Error::Protocol(format!("invalid event rowid {rowid}")))?;

            let sequence: i64 = row.try_get("sequence")?;
            let sequence = usize::try_from(sequence)
                .map_err(|source| sqlx::Error::Decode(Box::new(source)))?;

            let payload_str: String = row.try_get("payload")?;
            let metadata_str: String = row.try_get("metadata")?;
            let payload = serde_json::from_str(&payload_str)
                .map_err(|source| sqlx::Error::Decode(Box::new(source)))?;

            let metadata = serde_json::from_str(&metadata_str)
                .map_err(|source| sqlx::Error::Decode(Box::new(source)))?;

            events.push((
                position,
                SerializedEvent::new(
                    row.try_get("aggregate_id")?,
                    sequence,
                    row.try_get("aggregate_type")?,
                    row.try_get("event_type")?,
                    row.try_get("event_version")?,
                    payload,
                    metadata,
                ),
            ));
        }

        Ok(events)
    }
}

impl Reconcile<Nil> for SqliteBackend {
    async fn reconcile<Entity>(
        &self,
    ) -> Result<<Nil as ReconcileOutput<Entity, Self>>::Output, ReconcileError>
    where
        Entity: EventSourced<Materialized = Nil> + 'static,
    {
        let reconciler = Reconciler::new(self.pool.clone());
        let _ = reconciler.reconcile::<Entity>().await?;
        reconciler.record_version::<Entity>().await
    }
}

impl Reconcile<Table> for SqliteBackend {
    async fn reconcile<Entity>(
        &self,
    ) -> Result<<Table as ReconcileOutput<Entity, Self>>::Output, ReconcileError>
    where
        Entity: EventSourced<Materialized = Table> + 'static,
    {
        use MaterializedViewError::{Persistence, Sqlx};

        let reconciler = Reconciler::new(self.pool.clone());
        let reconciliation = reconciler.reconcile::<Entity>().await?;
        let projection = MaterializedView::with_backend(self.clone());

        let recovery = match reconciliation {
            SchemaReconciliation::Changed => projection.rebuild_all().await,
            SchemaReconciliation::Unchanged => projection.catch_up().await,
        };

        recovery.map_err(|error| match error {
            Sqlx(sqlx_error) => ReconcileError::from(sqlx_error),
            Persistence(persistence_error) => ReconcileError::from(persistence_error),
            other => ReconcileError::from(PersistenceError::UnknownError(Box::new(other))),
        })?;

        reconciler.record_version::<Entity>().await?;

        Ok(projection)
    }
}
