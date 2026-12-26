//! Startup wiring and persistence backend implementation for SQLite.

use cqrs_es::persist::{PersistenceError, SerializedEvent, ViewContext};
use cqrs_es::{Aggregate, View};
use sqlx::{Row, Sqlite};
use std::num::NonZeroUsize;
use std::ops::ControlFlow;

use event_sorcery::{
    Column, CompactionPolicy, EventBackend, EventPosition, EventSourced, MaterializedView,
    MaterializedViewError, MaterializedViewRecoveryMode, Nil, ReconcileError, SchemaReconciliation,
    Table, ViewUpdateError,
};

use crate::view_queries::ViewFilterError;
use crate::{
    MIGRATOR, NativeRepository, Reconciler, SqliteBackend, SqliteJobError, SqliteViewError,
    SqliteViewRepository,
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
        crate::view_rows(&self.pool, table).await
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
        crate::view_queries::filter_view(&self.pool, table, column_name, value)
            .await
            .map_err(|error| {
                use ViewFilterError::{ColumnNotFound, Sql, StaleColumn};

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
        crate::view_recovery::recover_materialized_view(
            &self.pool,
            mode.clone(),
            |mut storage, mode| Box::pin(async move { storage.recover::<Entity>(&mode).await }),
        )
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
        let decode_position = |position: EventPosition| match position.into_storage() {
            Some((0, id)) => Ok(id),
            _ => Err(sqlx::Error::Protocol(format!(
                "invalid SQLite event position {position:?}"
            ))),
        };

        let start = after.map(decode_position).transpose()?.unwrap_or_default();
        let end = decode_position(through)?;
        let bound =
            i64::try_from(limit.get()).map_err(|source| sqlx::Error::Encode(Box::new(source)))?;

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

        rows.into_iter()
            .map(|row| {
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

                Ok((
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
                ))
            })
            .collect()
    }

    async fn reconcile<Entity>(&self) -> Result<(), ReconcileError>
    where
        Entity: EventSourced<Materialized = Nil> + 'static,
    {
        let reconciler = Reconciler::new(self.pool.clone());
        let _ = reconciler.reconcile::<Entity>().await?;
        reconciler.record_version::<Entity>().await
    }

    async fn reconcile_view<Entity>(&self) -> Result<MaterializedView<Entity, Self>, ReconcileError>
    where
        Entity: EventSourced<Materialized = Table> + 'static,
    {
        use MaterializedViewError::{Persistence, Sqlx};

        let reconciler = Reconciler::new(self.pool.clone());
        let reconciliation = reconciler.reconcile::<Entity>().await?;
        let view = MaterializedView::with_backend(self.clone());

        let recovery = match reconciliation {
            SchemaReconciliation::Changed => view.rebuild_all().await,
            SchemaReconciliation::Unchanged => view.catch_up().await,
        };

        recovery.map_err(|error| match error {
            Sqlx(sqlx_error) => ReconcileError::from(sqlx_error),
            Persistence(persistence_error) => ReconcileError::from(persistence_error),
            other => ReconcileError::from(PersistenceError::UnknownError(Box::new(other))),
        })?;

        reconciler.record_version::<Entity>().await?;

        Ok(view)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testing::{create_test_pool, snapshot_fixture::record};
    use crate::view_repository::tests::{TestAggregate, TestView};

    async fn initialized_view() -> SqliteViewRepository<TestView, TestAggregate> {
        let pool = create_test_pool().await.unwrap();
        sqlx::query(
            "CREATE TABLE test_view (view_id TEXT PRIMARY KEY, version INTEGER, payload TEXT)",
        )
        .execute(&pool)
        .await
        .unwrap();
        let repository =
            SqliteViewRepository::<TestView, TestAggregate>::new(pool, "test_view".into());

        let created = SqliteBackend::try_update_view(&repository, "one", |previous, context| {
            assert_eq!(previous, None);
            assert_eq!(context.version, 0);
            ControlFlow::Continue::<(), _>(TestView::default())
        })
        .await
        .unwrap();

        assert_eq!(created, None);
        repository
    }

    #[tokio::test]
    async fn skipped_updates_preserve_the_persisted_version_and_payload() {
        let repository = initialized_view().await;
        let skipped = SqliteBackend::try_update_view(&repository, "one", |previous, context| {
            assert_eq!(previous, Some(TestView::default()));
            ControlFlow::Break(context.version)
        })
        .await
        .unwrap();

        assert_eq!(skipped, Some(1));
        let row: (i64, String) =
            sqlx::query_as("SELECT version, payload FROM test_view WHERE view_id = 'one'")
                .fetch_one(repository.as_ref())
                .await
                .unwrap();

        assert_eq!(row, (1, r#"{"count":0,"values":[]}"#.to_owned()));
    }

    #[tokio::test]
    async fn corrupt_payload_prevents_application() {
        let repository = initialized_view().await;
        sqlx::query("UPDATE test_view SET payload = '{'")
            .execute(repository.as_ref())
            .await
            .unwrap();

        let result = SqliteBackend::try_update_view::<_, _, ()>(&repository, "one", |_, _| {
            panic!("invalid state must not reach the update")
        })
        .await;

        assert!(
            matches!(result, Err(ViewUpdateError::Load(PersistenceError::DeserializationError(source)))
            if source.downcast_ref::<serde_json::Error>().is_some_and(serde_json::Error::is_eof))
        );
    }

    #[tokio::test]
    async fn pages_resume_exclusively_and_stop_at_the_captured_head() {
        let pool = create_test_pool().await.unwrap();
        let backend = SqliteBackend { pool };
        assert_eq!(backend.event_head().await.unwrap(), None);
        record::<false>(&backend.pool, "first", 1).await;
        record::<true>(&backend.pool, "second", 1).await;
        let head = backend.event_head().await.unwrap().unwrap();
        record::<false>(&backend.pool, "later", 1).await;

        let first = backend
            .read_events(None, head, NonZeroUsize::MIN)
            .await
            .unwrap();
        assert_eq!(first.len(), 1);
        assert_eq!(first[0].1.aggregate_id, "first");
        assert_eq!(first[0].1.aggregate_type, "invoice");

        let next = backend
            .read_events(Some(first[0].0), head, NonZeroUsize::new(4).unwrap())
            .await
            .unwrap();
        assert_eq!(next.len(), 1);
        assert_eq!(next[0].0, head);
        assert_eq!(next[0].1.aggregate_id, "second");
        assert_eq!(next[0].1.aggregate_type, "order");
    }

    #[tokio::test]
    async fn unrepresentable_cursor_cannot_restart_the_feed_at_genesis() {
        let pool = create_test_pool().await.unwrap();
        record::<false>(&pool, "first", 1).await;
        let backend = SqliteBackend { pool };
        let head = backend.event_head().await.unwrap().unwrap();
        let cursor = EventPosition {
            tx: 0,
            id: std::num::NonZeroU64::MAX,
        };

        let result = backend
            .read_events(Some(cursor), head, NonZeroUsize::MIN)
            .await;
        assert!(matches!(result, Err(sqlx::Error::Protocol(_))));
    }
}
