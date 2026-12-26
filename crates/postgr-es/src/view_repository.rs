//! PostgreSQL materialized-view storage through the existing view contracts.

use cqrs_es::persist::{PersistenceError, ViewContext, ViewRepository};
use cqrs_es::{Aggregate, View};
use sqlx::{AssertSqlSafe, PgPool, Postgres};
use std::ops::ControlFlow;

use event_sorcery::{
    Column, EngineError, EventSourced, MaterializedViewError, MaterializedViewRecoveryMode, Table,
    ViewUpdateError,
};

use crate::event_repository::adapter_error;
use crate::{quote_identifier, storage_schema};

/// PostgreSQL storage for a materialized view and its optimistic version.
///
/// Application migrations provide `view_id TEXT PRIMARY KEY`, a positive `BIGINT`
/// `version`, and a non-null `JSONB` payload. Updates preserve other columns.
pub struct PostgresViewRepository<ViewState, AggregateType> {
    pool: PgPool,
    table: String,
    repository: postgres_es::PostgresViewRepository<ViewState, AggregateType>,
}

impl<ViewState, AggregateType> AsRef<PgPool> for PostgresViewRepository<ViewState, AggregateType> {
    fn as_ref(&self) -> &PgPool {
        &self.pool
    }
}

impl<ViewState, AggregateType> PostgresViewRepository<ViewState, AggregateType>
where
    ViewState: View<AggregateType>,
    AggregateType: Aggregate,
{
    /// Constructs storage for an application-owned projection table.
    pub fn new(pool: PgPool, table: &str) -> Self {
        let repository = postgres_es::PostgresViewRepository::new(
            AssertSqlSafe(quote_identifier(table)),
            pool.clone(),
        );
        Self {
            pool,
            table: table.to_owned(),
            repository,
        }
    }

    async fn compare_update(
        &self,
        quoted_table: &str,
        view: ViewState,
        context: ViewContext,
        observed_payload: String,
    ) -> Result<(), PersistenceError> {
        let version = next_version(context.version)?;
        let payload = serde_json::to_value(view)?;

        // Recovery can change the payload without advancing the event checkpoint.
        // Compare PostgreSQL's original JSONB text without reserializing the view
        // or letting a collation equate distinct payloads.
        let result = sqlx::query(AssertSqlSafe(format!(
            r#"UPDATE {quoted_table}
               SET payload = $1, version = $2
               WHERE view_id = $3 AND version = $4 AND payload::text COLLATE "C" = $5"#
        )))
        .bind(payload)
        .bind(version)
        .bind(context.view_instance_id)
        .bind(context.version)
        .bind(observed_payload)
        .execute(&self.pool)
        .await
        .map_err(|source| PersistenceError::ConnectionError(Box::new(source)))?;

        if result.rows_affected() == 0 {
            return Err(PersistenceError::OptimisticLockError);
        }
        Ok(())
    }
}

impl<ViewState, AggregateType> ViewRepository<ViewState, AggregateType>
    for PostgresViewRepository<ViewState, AggregateType>
where
    ViewState: View<AggregateType>,
    AggregateType: Aggregate,
{
    async fn load(&self, view_id: &str) -> Result<Option<ViewState>, PersistenceError> {
        Ok(self.load_with_context(view_id).await?.map(|(view, _)| view))
    }

    async fn load_with_context(
        &self,
        view_id: &str,
    ) -> Result<Option<(ViewState, ViewContext)>, PersistenceError> {
        let routed;
        let repository = if self.table == "job_queue_projection" {
            let table = resolved_view_table(&self.pool, &self.table)
                .await
                .map_err(EngineError::from)?;
            routed =
                postgres_es::PostgresViewRepository::new(AssertSqlSafe(table), self.pool.clone());
            &routed
        } else {
            &self.repository
        };
        let stored = repository
            .load_with_context(view_id)
            .await
            .map_err(adapter_error)?;
        if let Some((_, context)) = &stored {
            validate_stored_version(context.version)?;
        }
        Ok(stored)
    }

    async fn update_view(
        &self,
        view: ViewState,
        context: ViewContext,
    ) -> Result<(), PersistenceError> {
        next_version(context.version)?;
        let routed;
        let repository = if self.table == "job_queue_projection" {
            let table = resolved_view_table(&self.pool, &self.table)
                .await
                .map_err(EngineError::from)?;
            routed =
                postgres_es::PostgresViewRepository::new(AssertSqlSafe(table), self.pool.clone());
            &routed
        } else {
            &self.repository
        };
        repository
            .update_view(view, context)
            .await
            .map_err(adapter_error)
    }
}

/// Invalid optimistic versions rejected before accessing storage.
#[derive(Debug, thiserror::Error)]
pub enum ProjectionVersionError {
    /// A caller supplied a negative expected version.
    #[error("optimistic projection version cannot be negative: {0}")]
    Negative(i64),
    /// Advancing the expected version exceeds PostgreSQL storage range.
    #[error("optimistic projection version cannot advance beyond storage range: {0}")]
    Overflow(i64),
    /// A persisted row has an invalid optimistic checkpoint.
    #[error("stored optimistic projection version must be positive: {0}")]
    StoredNonPositive(i64),
}

pub(crate) async fn view_rows(
    source: &PgPool,
    Table(table): Table,
) -> Result<Vec<(String, String)>, sqlx::Error> {
    let table = resolved_view_table(source, table).await?;
    sqlx::query_as(AssertSqlSafe(format!(
        "SELECT view_id, payload::text
         FROM {table}
         ORDER BY view_id ASC"
    )))
    .fetch_all(source)
    .await
}

pub(crate) async fn filter_view<Entity, Value>(
    source: &PgPool,
    Table(table): Table,
    column: Column,
    value: &Value,
) -> Result<Vec<(String, String)>, MaterializedViewError<Entity>>
where
    Entity: EventSourced,
    for<'query> &'query Value: sqlx::Encode<'query, Postgres>,
    Value: sqlx::Type<Postgres> + Send + Sync,
{
    let Column(column_name) = &column;
    let mut transaction = source
        .begin_with("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
        .await?;

    let quoted_table = if table == "job_queue_projection" {
        let schema = storage_schema(&mut transaction).await?;
        crate::projection_recovery::view_table(&schema, table)
    } else {
        quote_identifier(table)
    };

    let exists: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM pg_attribute
         WHERE attrelid = to_regclass($1) AND attname = $2 AND NOT attisdropped)",
    )
    .bind(&quoted_table)
    .bind(column_name)
    .fetch_one(&mut *transaction)
    .await?;

    if !exists {
        return Err(MaterializedViewError::ColumnNotFound {
            column,
            table: table.to_string(),
        });
    }

    let quoted_column = quote_identifier(column_name);
    let has_values: bool = sqlx::query_scalar(AssertSqlSafe(format!(
        "SELECT EXISTS (SELECT 1 FROM {quoted_table} WHERE {quoted_column} IS NOT NULL)"
    )))
    .fetch_one(&mut *transaction)
    .await?;

    if !has_values {
        let row_count: i64 = sqlx::query_scalar(AssertSqlSafe(format!(
            "SELECT COUNT(*) FROM {quoted_table}"
        )))
        .fetch_one(&mut *transaction)
        .await?;

        if row_count > 0 {
            return Err(MaterializedViewError::StaleColumn {
                column,
                table: table.to_string(),
                row_count,
            });
        }
    }

    let matches = sqlx::query_as(AssertSqlSafe(format!(
        "SELECT view_id, payload::text FROM {quoted_table}
         WHERE {quoted_column} = $1 ORDER BY view_id"
    )))
    .bind(value)
    .fetch_all(&mut *transaction)
    .await?;

    transaction.commit().await?;
    Ok(matches)
}

pub(crate) async fn recover_view<Entity>(
    source: &PgPool,
    mode: &MaterializedViewRecoveryMode,
) -> Result<(), MaterializedViewError<Entity>>
where
    Entity: EventSourced<Materialized = Table>,
{
    let mut transaction = source.begin().await?;
    let schema = storage_schema(&mut transaction).await?;
    {
        let mut storage = crate::projection_recovery::PostgresMaterializedViewRecovery {
            connection: &mut transaction,
            schema: &schema,
        };
        storage.recover::<Entity>(mode).await?;
    }
    transaction.commit().await?;
    Ok(())
}

pub(crate) async fn try_update_view<ViewState, AggregateType, Skip>(
    repository: &PostgresViewRepository<ViewState, AggregateType>,
    view_id: &str,
    apply: impl FnOnce(Option<ViewState>, &ViewContext) -> ControlFlow<Skip, ViewState> + Send,
) -> Result<Option<Skip>, ViewUpdateError>
where
    ViewState: View<AggregateType> + Clone + 'static,
    AggregateType: Aggregate + 'static,
    Skip: Send,
{
    let table = resolved_view_table(&repository.pool, &repository.table)
        .await
        .map_err(|source| {
            ViewUpdateError::Load(PersistenceError::ConnectionError(Box::new(source)))
        })?;

    let stored: Option<(i64, String)> = sqlx::query_as(AssertSqlSafe(format!(
        "SELECT version, payload::text FROM {table} WHERE view_id = $1"
    )))
    .bind(view_id)
    .fetch_optional(&repository.pool)
    .await
    .map_err(|source| ViewUpdateError::Load(PersistenceError::ConnectionError(Box::new(source))))?;

    let (view, context, stored_payload) = match stored {
        Some((version, payload)) => {
            validate_stored_version(version).map_err(ViewUpdateError::Load)?;
            let view = serde_json::from_str::<serde_json::Value>(&payload)
                .and_then(serde_json::from_value)
                .map_err(|source| ViewUpdateError::Load(source.into()))?;

            (
                Some(view),
                ViewContext::new(view_id.to_owned(), version),
                Some(payload),
            )
        }
        None => (None, ViewContext::new(view_id.to_owned(), 0), None),
    };

    let updated = match apply(view, &context) {
        ControlFlow::Break(skipped) => return Ok(Some(skipped)),
        ControlFlow::Continue(updated) => updated,
    };

    match stored_payload {
        Some(payload) => {
            repository
                .compare_update(&table, updated, context, payload)
                .await
        }
        None => repository.update_view(updated, context).await,
    }
    .map_err(ViewUpdateError::Write)?;

    Ok(None)
}

pub(crate) fn is_retryable_view_error(error: &(dyn std::error::Error + 'static)) -> bool {
    use PersistenceError::{ConnectionError, UnknownError};

    // CQRS does not expose these boxed errors through Error::source.
    let sql_error = match error.downcast_ref::<PersistenceError>() {
        Some(ConnectionError(source) | UnknownError(source)) => {
            source.downcast_ref::<sqlx::Error>()
        }
        Some(_) => None,
        None => error.downcast_ref::<sqlx::Error>(),
    };

    sql_error
        .and_then(sqlx::Error::as_database_error)
        .is_some_and(|source| match source.code().as_deref() {
            Some("55P03" | "40001" | "40P01") => true,
            Some(_) | None => false,
        })
}

async fn resolved_view_table(pool: &PgPool, table: &str) -> Result<String, sqlx::Error> {
    if table != "job_queue_projection" {
        return Ok(quote_identifier(table));
    }
    let mut connection = pool.acquire().await?;
    let schema = storage_schema(&mut connection).await?;
    Ok(crate::projection_recovery::view_table(&schema, table))
}

fn validate_stored_version(version: i64) -> Result<(), PersistenceError> {
    if version <= 0 {
        return Err(PersistenceError::UnknownError(Box::new(
            ProjectionVersionError::StoredNonPositive(version),
        )));
    }
    Ok(())
}

fn next_version(version: i64) -> Result<i64, PersistenceError> {
    if version < 0 {
        return Err(PersistenceError::UnknownError(Box::new(
            ProjectionVersionError::Negative(version),
        )));
    }
    version.checked_add(1).ok_or_else(|| {
        PersistenceError::UnknownError(Box::new(ProjectionVersionError::Overflow(version)))
    })
}

#[cfg(test)]
pub(crate) mod tests {
    use cqrs_es::event_sink::EventSink;
    use cqrs_es::{DomainEvent, EventEnvelope};
    use serde::{Deserialize, Serialize};
    use serde_json::json;
    use std::convert::Infallible;

    use super::*;

    #[derive(Debug, Default, Clone, PartialEq, Serialize, Deserialize)]
    pub(crate) struct RegisteredSchemaView {
        name: String,
        schema_version: u64,
    }

    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    pub(crate) enum RegisteredSchemaEvent {
        VersionUpdated { name: String, version: u64 },
    }

    impl DomainEvent for RegisteredSchemaEvent {
        fn event_type(&self) -> String {
            "VersionUpdated".to_string()
        }
        fn event_version(&self) -> String {
            "1".to_string()
        }
    }

    impl Aggregate for RegisteredSchemaView {
        const TYPE: &'static str = "RegisteredSchema";
        type Command = RegisteredSchemaEvent;
        type Event = RegisteredSchemaEvent;
        type Error = Infallible;
        type Services = ();

        async fn handle(
            &mut self,
            event: Self::Event,
            _services: &(),
            sink: &EventSink<Self>,
        ) -> Result<(), Self::Error> {
            let mut scratch = self.clone();
            sink.write(event, &mut scratch).await;
            Ok(())
        }

        fn apply(&mut self, event: Self::Event) {
            let RegisteredSchemaEvent::VersionUpdated { name, version } = event;
            self.name = name;
            self.schema_version = version;
        }
    }

    impl View<Self> for RegisteredSchemaView {
        fn update(&mut self, event: &EventEnvelope<Self>) {
            let RegisteredSchemaEvent::VersionUpdated { name, version } = &event.payload;
            self.name.clone_from(name);
            self.schema_version = *version;
        }
    }

    #[tokio::test]
    async fn view_version_validation_precedes_storage_access() {
        let pool = PgPool::connect_lazy("postgresql://localhost/unused").unwrap();
        pool.close().await;
        let repository = PostgresViewRepository::<RegisteredSchemaView, RegisteredSchemaView>::new(
            pool,
            "schema_projection",
        );
        for version in [-1, i64::MAX] {
            let error = repository
                .update_view(
                    RegisteredSchemaView::default(),
                    ViewContext::new("schema".to_string(), version),
                )
                .await
                .unwrap_err();
            let PersistenceError::UnknownError(source) = error else {
                panic!("expected a typed optimistic-version validation failure");
            };
            let source = source.downcast::<ProjectionVersionError>().unwrap();
            match (version, *source) {
                (-1, ProjectionVersionError::Negative(-1))
                | (i64::MAX, ProjectionVersionError::Overflow(i64::MAX)) => {}
                other => panic!("unexpected version failure: {other:?}"),
            }
        }
    }

    #[sqlx::test(migrations = false)]
    async fn view_storage_round_trips_and_fences_stale_writers(pool: PgPool) {
        sqlx::query(
            "CREATE TABLE schema_projection (view_id TEXT PRIMARY KEY, \
             version BIGINT NOT NULL CHECK (version > 0), payload JSONB NOT NULL)",
        )
        .execute(&pool)
        .await
        .unwrap();
        let repository = PostgresViewRepository::<RegisteredSchemaView, RegisteredSchemaView>::new(
            pool,
            "schema_projection",
        );
        assert_eq!(repository.load("schema").await.unwrap(), None);
        repository
            .update_view(
                RegisteredSchemaView {
                    name: "Account".to_string(),
                    schema_version: 10,
                },
                ViewContext::new("schema".to_string(), 0),
            )
            .await
            .unwrap();
        let (view, context) = repository
            .load_with_context("schema")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            serde_json::to_value(&view).unwrap(),
            json!({"name": "Account", "schema_version": 10})
        );
        assert_eq!(context.version, 1);
        assert_eq!(context.view_instance_id, "schema");
        repository
            .update_view(
                RegisteredSchemaView {
                    name: "Account".to_string(),
                    schema_version: 20,
                },
                context,
            )
            .await
            .unwrap();
        let error = repository
            .update_view(
                RegisteredSchemaView {
                    name: "stale".to_string(),
                    schema_version: 99,
                },
                ViewContext::new("schema".to_string(), 1),
            )
            .await
            .unwrap_err();
        assert!(matches!(error, PersistenceError::OptimisticLockError));
        let (view, context) = repository
            .load_with_context("schema")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(view.schema_version, 20);
        assert_eq!(context.version, 2);
    }

    #[sqlx::test(migrations = false)]
    async fn competing_initial_views_have_one_optimistic_winner(pool: PgPool) {
        sqlx::query(
            "CREATE TABLE schema_projection (view_id TEXT PRIMARY KEY, \
             version BIGINT NOT NULL, payload JSONB NOT NULL)",
        )
        .execute(&pool)
        .await
        .unwrap();
        let repository = PostgresViewRepository::<RegisteredSchemaView, RegisteredSchemaView>::new(
            pool,
            "schema_projection",
        );
        let results = tokio::join!(
            repository.update_view(
                RegisteredSchemaView {
                    name: "first".to_string(),
                    schema_version: 10
                },
                ViewContext::new("schema".to_string(), 0),
            ),
            repository.update_view(
                RegisteredSchemaView {
                    name: "second".to_string(),
                    schema_version: 20
                },
                ViewContext::new("schema".to_string(), 0),
            ),
        );
        let winner = match results {
            (Ok(()), Err(PersistenceError::OptimisticLockError)) => "first",
            (Err(PersistenceError::OptimisticLockError), Ok(())) => "second",
            other => panic!("expected one optimistic winner: {other:?}"),
        };
        let (view, context) = repository
            .load_with_context("schema")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(view.name, winner);
        assert_eq!(context.version, 1);
    }

    #[sqlx::test(migrations = false)]
    async fn table_identifiers_are_quoted_as_literals(pool: PgPool) {
        sqlx::query(
            r#"CREATE TABLE "quoted""_projection" (
                view_id TEXT PRIMARY KEY, version BIGINT NOT NULL, payload JSONB NOT NULL
            )"#,
        )
        .execute(&pool)
        .await
        .unwrap();
        let repository = PostgresViewRepository::<RegisteredSchemaView, RegisteredSchemaView>::new(
            pool,
            "quoted\"_projection",
        );
        repository
            .update_view(
                RegisteredSchemaView {
                    name: "Account".to_string(),
                    schema_version: 10,
                },
                ViewContext::new("schema".to_string(), 0),
            )
            .await
            .unwrap();
        assert_eq!(
            repository.load("schema").await.unwrap().unwrap().name,
            "Account"
        );
    }

    #[sqlx::test(migrations = false)]
    async fn projection_lock_timeout_is_retryable_without_advancing_the_checkpoint(pool: PgPool) {
        sqlx::query(
            "CREATE TABLE schema_projection (view_id TEXT PRIMARY KEY, \
             version BIGINT NOT NULL, payload JSONB NOT NULL)",
        )
        .execute(&pool)
        .await
        .unwrap();
        let writer = sqlx::postgres::PgPoolOptions::new()
            .max_connections(1)
            .connect_with(pool.connect_options().as_ref().clone())
            .await
            .unwrap();
        sqlx::query("SET lock_timeout = '100ms'")
            .execute(&writer)
            .await
            .unwrap();
        let repository = PostgresViewRepository::<RegisteredSchemaView, RegisteredSchemaView>::new(
            writer,
            "schema_projection",
        );
        let view = RegisteredSchemaView {
            name: "Account".to_string(),
            schema_version: 10,
        };
        repository
            .update_view(view.clone(), ViewContext::new("schema".to_string(), 0))
            .await
            .unwrap();

        let mut blocker = pool.begin().await.unwrap();
        sqlx::query("LOCK TABLE schema_projection IN SHARE MODE")
            .execute(&mut *blocker)
            .await
            .unwrap();
        let (_, context) = repository
            .load_with_context("schema")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(context.version, 1);
        let error = repository
            .update_view(view.clone(), context)
            .await
            .unwrap_err();

        let PersistenceError::ConnectionError(source) = &error else {
            panic!("expected a SQLx lock timeout: {error:?}");
        };
        let source = source.downcast_ref::<sqlx::Error>().unwrap();
        let database = source.as_database_error().unwrap();
        assert_eq!(database.code().as_deref(), Some("55P03"));
        assert!(is_retryable_view_error(&error));

        let error = try_update_view(&repository, "schema", |stored, context| {
            assert_eq!(context.version, 1);
            ControlFlow::<(), _>::Continue(stored.unwrap())
        })
        .await
        .unwrap_err();
        let ViewUpdateError::Write(error) = error else {
            panic!("expected the live compare-and-write to fail during the write: {error:?}");
        };
        let PersistenceError::ConnectionError(source) = &error else {
            panic!("expected a typed SQLx lock timeout from the live write: {error:?}");
        };
        let source = source.downcast_ref::<sqlx::Error>().unwrap();
        assert_eq!(
            source.as_database_error().unwrap().code().as_deref(),
            Some("55P03")
        );
        assert!(is_retryable_view_error(&error));

        blocker.rollback().await.unwrap();
        let (_, context) = repository
            .load_with_context("schema")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(context.version, 1);
        repository.update_view(view, context).await.unwrap();
        let (_, context) = repository
            .load_with_context("schema")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(context.version, 2);
    }

    #[sqlx::test(migrations = false)]
    async fn unrelated_unique_failures_remain_storage_errors(pool: PgPool) {
        sqlx::query(
            "CREATE TABLE schema_projection (view_id TEXT PRIMARY KEY, \
             version BIGINT NOT NULL, payload JSONB NOT NULL)",
        )
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(
            "CREATE UNIQUE INDEX unique_schema_name ON schema_projection ((payload->>'name'))",
        )
        .execute(&pool)
        .await
        .unwrap();
        let repository = PostgresViewRepository::<RegisteredSchemaView, RegisteredSchemaView>::new(
            pool,
            "schema_projection",
        );
        let view = RegisteredSchemaView {
            name: "Account".to_string(),
            schema_version: 10,
        };
        repository
            .update_view(view.clone(), ViewContext::new("first".to_string(), 0))
            .await
            .unwrap();
        let error = repository
            .update_view(view, ViewContext::new("second".to_string(), 0))
            .await
            .unwrap_err();
        assert!(!is_retryable_view_error(&error));
        let PersistenceError::ConnectionError(source) = error else {
            panic!("expected an unrelated uniqueness failure to remain a storage error");
        };
        let source = source.downcast::<sqlx::Error>().unwrap();
        let sqlx::Error::Database(source) = *source else {
            panic!("expected a PostgreSQL constraint error");
        };
        assert_eq!(source.code().as_deref(), Some("23505"));
    }

    #[sqlx::test(migrations = false)]
    async fn incompatible_view_storage_returns_a_typed_error_without_panicking(pool: PgPool) {
        sqlx::query(
            "CREATE TABLE schema_projection \
            (view_id TEXT PRIMARY KEY, version TEXT NOT NULL, payload JSONB NOT NULL)",
        )
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query("INSERT INTO schema_projection VALUES ($1, $2, $3)")
            .bind("schema")
            .bind("not-a-version")
            .bind(json!({"name": "Account", "schema_version": 10}))
            .execute(&pool)
            .await
            .unwrap();
        let repository = PostgresViewRepository::<RegisteredSchemaView, RegisteredSchemaView>::new(
            pool,
            "schema_projection",
        );
        let Err(error) = repository.load_with_context("schema").await else {
            panic!("incompatible storage must not decode successfully");
        };
        let PersistenceError::ConnectionError(source) = error else {
            panic!("incompatible storage must return a typed SQL error: {error:?}");
        };
        assert!(matches!(
            *source.downcast::<sqlx::Error>().unwrap(),
            sqlx::Error::ColumnDecode { .. }
        ));
    }

    #[sqlx::test(migrations = false)]
    async fn malformed_projection_rows_return_typed_errors(pool: PgPool) {
        sqlx::query(
            "CREATE TABLE schema_projection (view_id TEXT PRIMARY KEY, \
             version BIGINT NOT NULL, payload JSONB NOT NULL)",
        )
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query("INSERT INTO schema_projection VALUES ($1, $2, $3)")
            .bind("invalid-version")
            .bind(0_i64)
            .bind(json!({"name": "Account", "schema_version": 10}))
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("INSERT INTO schema_projection VALUES ($1, $2, $3)")
            .bind("invalid-payload")
            .bind(1_i64)
            .bind(json!({"obsolete": true}))
            .execute(&pool)
            .await
            .unwrap();
        let repository = PostgresViewRepository::<RegisteredSchemaView, RegisteredSchemaView>::new(
            pool,
            "schema_projection",
        );
        let error = repository.load("invalid-version").await.unwrap_err();
        let PersistenceError::UnknownError(source) = error else {
            panic!("expected an invalid stored-version error");
        };
        assert!(matches!(
            *source.downcast::<ProjectionVersionError>().unwrap(),
            ProjectionVersionError::StoredNonPositive(0),
        ));
        let error = repository.load("invalid-payload").await.unwrap_err();
        assert!(matches!(error, PersistenceError::DeserializationError(_)));
    }
}
