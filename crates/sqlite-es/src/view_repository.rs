//! SQLite materialized-view storage.

use cqrs_es::persist::{PersistenceError, ViewContext, ViewRepository};
use cqrs_es::{Aggregate, View};
use sqlx::{AssertSqlSafe, Pool, Row, Sqlite};
use std::marker::PhantomData;

use crate::sql_query::SqlQueryFactory;

/// Errors that can occur during SQLite view repository operations
#[derive(Debug, thiserror::Error)]
pub enum SqliteViewError {
    /// Optimistic locking conflict - the view was modified concurrently
    #[error("Optimistic lock error: view has been modified concurrently")]
    OptimisticLock,

    /// Database connection or query error
    #[error("Database connection error: {0}")]
    Connection(#[from] sqlx::Error),

    /// View serialization error
    #[error("View serialization error: {0}")]
    Serialization(#[source] serde_json::Error),

    /// View deserialization error
    #[error("View deserialization error: {0}")]
    Deserialization(#[source] serde_json::Error),

    /// The stored version cannot be incremented.
    #[error("view version is exhausted")]
    VersionExhausted,

    /// Integer conversion error (e.g., version number overflow)
    #[error("Integer conversion error: {0}")]
    TryFromInt(#[from] std::num::TryFromIntError),
}

impl From<SqliteViewError> for PersistenceError {
    fn from(err: SqliteViewError) -> Self {
        match err {
            SqliteViewError::OptimisticLock => Self::OptimisticLockError,
            SqliteViewError::Connection(e) => Self::ConnectionError(Box::new(e)),
            SqliteViewError::Serialization(e) => Self::UnknownError(Box::new(e)),
            SqliteViewError::Deserialization(e) => Self::DeserializationError(Box::new(e)),
            SqliteViewError::TryFromInt(e) => Self::UnknownError(Box::new(e)),
            SqliteViewError::VersionExhausted => Self::UnknownError(Box::new(err)),
        }
    }
}

/// SQLite implementation of the `ViewRepository` trait
///
/// Provides view persistence backed by SQLite for use with the `GenericQuery`
/// processor in the cqrs-es framework.
///
/// # Type Parameters
///
/// * `V` - The view type that implements `View<A>`
/// * `A` - The aggregate type that the view projects from
///
/// # Example
///
/// ```ignore
/// let pool = Pool::<Sqlite>::connect("sqlite::memory:").await?;
/// let view_repo = SqliteViewRepository::<MintView, Mint>::new(
///     pool,
///     "mint_view".to_string()
/// );
/// ```
pub struct SqliteViewRepository<V, A>
where
    V: View<A>,
    A: Aggregate,
{
    pool: Pool<Sqlite>,
    view_table: String,
    _phantom: PhantomData<(V, A)>,
}

impl<ViewState, AggregateType> AsRef<Pool<Sqlite>>
    for SqliteViewRepository<ViewState, AggregateType>
where
    ViewState: View<AggregateType>,
    AggregateType: Aggregate,
{
    fn as_ref(&self) -> &Pool<Sqlite> {
        &self.pool
    }
}

impl<V, A> SqliteViewRepository<V, A>
where
    V: View<A>,
    A: Aggregate,
{
    /// Creates a new `SqliteViewRepository` for a specific view table
    ///
    /// # Arguments
    ///
    /// * `pool` - SQLite connection pool
    /// * `view_table` - Name of the table storing this view (e.g., "mint_view")
    #[must_use]
    pub const fn new(pool: Pool<Sqlite>, view_table: String) -> Self {
        Self {
            pool,
            view_table,
            _phantom: PhantomData,
        }
    }

    pub(crate) async fn read_version_and_payload(
        &self,
        view_id: &str,
    ) -> Result<Option<(i64, String)>, SqliteViewError> {
        let query = SqlQueryFactory::select_view(&self.view_table);
        let row = sqlx::query(AssertSqlSafe(query))
            .bind(view_id)
            .fetch_optional(&self.pool)
            .await?;
        row.map(|row| Ok((row.try_get("version")?, row.try_get("payload")?)))
            .transpose()
    }

    pub(crate) async fn write_view(
        &self,
        view: V,
        context: ViewContext,
        observed_payload: Option<&str>,
    ) -> Result<(), SqliteViewError> {
        let payload = serde_json::to_string(&view).map_err(SqliteViewError::Serialization)?;
        let new_version = context
            .version
            .checked_add(1)
            .ok_or(SqliteViewError::VersionExhausted)?;
        let affected = if context.version == 0 && observed_payload.is_none() {
            let insert = SqlQueryFactory::insert_view(&self.view_table);
            sqlx::query(AssertSqlSafe(insert))
                .bind(&context.view_instance_id)
                .bind(new_version)
                .bind(&payload)
                .execute(&self.pool)
                .await?
                .rows_affected()
        } else {
            let mut update = if self.view_table == "job_queue_projection" {
                "UPDATE job_queue_projection
                 SET version = ?1, payload = ?2,
                     lease_until = json_extract(?2, '$.Live.Claimed.lease_until')
                 WHERE view_id = ?3 AND version = ?4"
                    .to_owned()
            } else {
                SqlQueryFactory::update_view(&self.view_table)
            };

            if observed_payload.is_some() {
                if self.view_table == "job_queue_projection" {
                    update.push_str(" AND CAST(payload AS BLOB) = CAST(?5 AS BLOB)");
                } else {
                    update.push_str(" AND CAST(payload AS BLOB) = CAST(? AS BLOB)");
                }
            }

            let query = sqlx::query(AssertSqlSafe(update))
                .bind(new_version)
                .bind(&payload)
                .bind(&context.view_instance_id)
                .bind(context.version);
            let query = match observed_payload {
                Some(observed) => query.bind(observed),
                None => query,
            };
            query.execute(&self.pool).await?.rows_affected()
        };
        if affected == 0 {
            return Err(SqliteViewError::OptimisticLock);
        }

        Ok(())
    }
}

impl<V, A> ViewRepository<V, A> for SqliteViewRepository<V, A>
where
    V: View<A>,
    A: Aggregate,
{
    async fn load(&self, view_id: &str) -> Result<Option<V>, PersistenceError> {
        let query = SqlQueryFactory::select_view(&self.view_table);

        let row = sqlx::query(AssertSqlSafe(query))
            .bind(view_id)
            .fetch_optional(&self.pool)
            .await
            .map_err(SqliteViewError::Connection)?;

        let Some(row) = row else {
            return Ok(None);
        };

        let payload_str: String = row
            .try_get("payload")
            .map_err(SqliteViewError::Connection)?;

        let view: V =
            serde_json::from_str(&payload_str).map_err(SqliteViewError::Deserialization)?;

        Ok(Some(view))
    }

    async fn load_with_context(
        &self,
        view_id: &str,
    ) -> Result<Option<(V, ViewContext)>, PersistenceError> {
        let query = SqlQueryFactory::select_view(&self.view_table);

        let row = sqlx::query(AssertSqlSafe(query))
            .bind(view_id)
            .fetch_optional(&self.pool)
            .await
            .map_err(SqliteViewError::Connection)?;

        let Some(row) = row else {
            return Ok(None);
        };

        let view_id_str: String = row
            .try_get("view_id")
            .map_err(SqliteViewError::Connection)?;

        let version_i64: i64 = row
            .try_get("version")
            .map_err(SqliteViewError::Connection)?;

        let payload_str: String = row
            .try_get("payload")
            .map_err(SqliteViewError::Connection)?;

        let view: V =
            serde_json::from_str(&payload_str).map_err(SqliteViewError::Deserialization)?;

        let context = ViewContext::new(view_id_str, version_i64);

        Ok(Some((view, context)))
    }

    /// Optimistic locking strategy: version 0 means initial insert, subsequent
    /// updates check the current version matches the expected version. If the
    /// UPDATE affects 0 rows, it means the view was modified concurrently and
    /// an OptimisticLockError is returned.
    async fn update_view(&self, view: V, context: ViewContext) -> Result<(), PersistenceError> {
        self.write_view(view, context, None).await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use cqrs_es::event_sink::EventSink;
    use cqrs_es::{DomainEvent, EventEnvelope};
    use serde::{Deserialize, Serialize};
    use std::fmt::{self, Display};
    use std::future::{Future, ready};
    use std::ops::ControlFlow;
    use std::time::Duration;

    use event_sorcery::PersistenceBackend;

    use super::*;
    use crate::SqliteBackend;
    use crate::testing::create_test_pool;

    #[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Default)]
    struct TestAggregate;

    #[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
    enum TestEvent {
        Created,
        Updated { value: String },
    }

    impl DomainEvent for TestEvent {
        fn event_type(&self) -> String {
            match self {
                Self::Created => "Created".to_string(),
                Self::Updated { .. } => "Updated".to_string(),
            }
        }

        fn event_version(&self) -> String {
            "1.0".to_string()
        }
    }

    #[derive(Debug)]
    struct TestError;

    impl Display for TestError {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(f, "test error")
        }
    }

    impl std::error::Error for TestError {}

    impl Aggregate for TestAggregate {
        const TYPE: &'static str = "TestAggregate";
        type Command = ();
        type Event = TestEvent;
        type Error = TestError;
        type Services = ();

        fn handle(
            &mut self,
            _command: Self::Command,
            _services: &Self::Services,
            _sink: &EventSink<Self>,
        ) -> impl Future<Output = Result<(), Self::Error>> + Send {
            ready(Ok(()))
        }

        fn apply(&mut self, _event: Self::Event) {}
    }

    #[derive(Debug, Default, Clone, Serialize, Deserialize, PartialEq)]
    struct TestView {
        count: i64,
        values: Vec<String>,
    }

    impl View<TestAggregate> for TestView {
        fn update(&mut self, event: &EventEnvelope<TestAggregate>) {
            match &event.payload {
                TestEvent::Created => self.count += 1,
                TestEvent::Updated { value } => self.values.push(value.clone()),
            }
        }
    }

    #[tokio::test]
    async fn test_load_nonexistent_view() {
        let pool = create_test_pool().await.unwrap();

        sqlx::query(
            "CREATE TABLE test_view (
                view_id TEXT PRIMARY KEY,
                version BIGINT NOT NULL,
                payload JSON NOT NULL
            )",
        )
        .execute(&pool)
        .await
        .unwrap();

        let repo =
            SqliteViewRepository::<TestView, TestAggregate>::new(pool, "test_view".to_string());

        let result = repo.load("nonexistent").await.unwrap();

        assert!(result.is_none());
    }

    #[tokio::test]
    async fn test_load_view() {
        let pool = create_test_pool().await.unwrap();

        sqlx::query(
            "CREATE TABLE test_view (
                view_id TEXT PRIMARY KEY,
                version BIGINT NOT NULL,
                payload JSON NOT NULL
            )",
        )
        .execute(&pool)
        .await
        .unwrap();

        let test_view = TestView {
            count: 42,
            values: vec!["foo".to_string(), "bar".to_string()],
        };
        let payload = serde_json::to_string(&test_view).unwrap();

        sqlx::query("INSERT INTO test_view (view_id, version, payload) VALUES (?, ?, ?)")
            .bind("test-123")
            .bind(5_i64)
            .bind(&payload)
            .execute(&pool)
            .await
            .unwrap();

        let repo =
            SqliteViewRepository::<TestView, TestAggregate>::new(pool, "test_view".to_string());

        let result = repo.load("test-123").await.unwrap();

        assert!(result.is_some());
        let loaded_view = result.unwrap();
        assert_eq!(loaded_view.count, 42);
        assert_eq!(loaded_view.values, vec!["foo", "bar"]);
    }

    #[tokio::test]
    async fn test_load_with_context() {
        let pool = create_test_pool().await.unwrap();

        sqlx::query(
            "CREATE TABLE test_view (
                view_id TEXT PRIMARY KEY,
                version BIGINT NOT NULL,
                payload JSON NOT NULL
            )",
        )
        .execute(&pool)
        .await
        .unwrap();

        let test_view = TestView {
            count: 100,
            values: vec!["alpha".to_string()],
        };
        let payload = serde_json::to_string(&test_view).unwrap();

        sqlx::query("INSERT INTO test_view (view_id, version, payload) VALUES (?, ?, ?)")
            .bind("test-456")
            .bind(7_i64)
            .bind(&payload)
            .execute(&pool)
            .await
            .unwrap();

        let repo =
            SqliteViewRepository::<TestView, TestAggregate>::new(pool, "test_view".to_string());

        let result = repo.load_with_context("test-456").await.unwrap();

        assert!(result.is_some());
        let (loaded_view, context) = result.unwrap();
        assert_eq!(loaded_view.count, 100);
        assert_eq!(loaded_view.values, vec!["alpha"]);
        assert_eq!(context.view_instance_id, "test-456");
        assert_eq!(context.version, 7);
    }

    #[test]
    fn test_optimistic_lock_error_conversion() {
        let err = SqliteViewError::OptimisticLock;
        let persistence_err: PersistenceError = err.into();

        assert!(matches!(
            persistence_err,
            PersistenceError::OptimisticLockError
        ));
    }

    #[test]
    fn test_serialization_error_conversion() {
        let json_err = serde_json::from_str::<i32>("invalid").unwrap_err();
        let err = SqliteViewError::Serialization(json_err);
        let persistence_err: PersistenceError = err.into();

        assert!(matches!(persistence_err, PersistenceError::UnknownError(_)));
    }

    #[test]
    fn test_deserialization_error_conversion() {
        let json_err = serde_json::from_str::<i32>("invalid").unwrap_err();
        let err = SqliteViewError::Deserialization(json_err);
        let persistence_err: PersistenceError = err.into();

        assert!(matches!(
            persistence_err,
            PersistenceError::DeserializationError(_)
        ));
    }

    #[test]
    fn test_try_from_int_error_conversion() {
        let int_err = i64::try_from(u64::MAX).unwrap_err();
        let err = SqliteViewError::TryFromInt(int_err);
        let persistence_err: PersistenceError = err.into();

        assert!(matches!(persistence_err, PersistenceError::UnknownError(_)));
    }

    #[test]
    fn test_error_display() {
        let err = SqliteViewError::OptimisticLock;
        assert_eq!(
            err.to_string(),
            "Optimistic lock error: view has been modified concurrently"
        );

        let json_err = serde_json::from_str::<i32>("invalid").unwrap_err();
        let err = SqliteViewError::Serialization(json_err);
        assert!(err.to_string().contains("View serialization error"));

        let json_err = serde_json::from_str::<i32>("invalid").unwrap_err();
        let err = SqliteViewError::Deserialization(json_err);
        assert!(err.to_string().contains("View deserialization error"));
    }

    #[tokio::test]
    async fn test_update_view_insert() {
        let pool = create_test_pool().await.unwrap();

        sqlx::query(
            "CREATE TABLE test_view (
                view_id TEXT PRIMARY KEY,
                version BIGINT NOT NULL,
                payload JSON NOT NULL
            )",
        )
        .execute(&pool)
        .await
        .unwrap();

        let repo = SqliteViewRepository::<TestView, TestAggregate>::new(
            pool.clone(),
            "test_view".to_string(),
        );

        let test_view = TestView {
            count: 10,
            values: vec!["test".to_string()],
        };

        let context = ViewContext::new("test-insert".to_string(), 0);

        repo.update_view(test_view.clone(), context).await.unwrap();

        let loaded = repo.load("test-insert").await.unwrap();
        assert!(loaded.is_some());
        let loaded_view = loaded.unwrap();
        assert_eq!(loaded_view.count, 10);
        assert_eq!(loaded_view.values, vec!["test"]);

        let row = sqlx::query("SELECT version FROM test_view WHERE view_id = ?")
            .bind("test-insert")
            .fetch_one(&pool)
            .await
            .unwrap();
        let version: i64 = row.try_get("version").unwrap();
        assert_eq!(version, 1);
    }

    #[tokio::test]
    async fn test_update_view_increment_version() {
        let pool = create_test_pool().await.unwrap();

        sqlx::query(
            "CREATE TABLE test_view (
                view_id TEXT PRIMARY KEY,
                version BIGINT NOT NULL,
                payload JSON NOT NULL
            )",
        )
        .execute(&pool)
        .await
        .unwrap();

        let repo = SqliteViewRepository::<TestView, TestAggregate>::new(
            pool.clone(),
            "test_view".to_string(),
        );

        let initial_view = TestView {
            count: 1,
            values: vec!["first".to_string()],
        };

        let context_v0 = ViewContext::new("test-increment".to_string(), 0);
        repo.update_view(initial_view, context_v0).await.unwrap();

        let updated_view = TestView {
            count: 2,
            values: vec!["first".to_string(), "second".to_string()],
        };

        let context_v1 = ViewContext::new("test-increment".to_string(), 1);
        repo.update_view(updated_view, context_v1).await.unwrap();

        let (loaded_view, loaded_context) = repo
            .load_with_context("test-increment")
            .await
            .unwrap()
            .unwrap();

        assert_eq!(loaded_view.count, 2);
        assert_eq!(loaded_view.values, vec!["first", "second"]);
        assert_eq!(loaded_context.version, 2);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn native_update_rejects_a_rebuild_at_the_same_checkpoint() {
        let pool = create_test_pool().await.unwrap();
        sqlx::query(
            "CREATE TABLE test_view (
                view_id TEXT PRIMARY KEY,
                version BIGINT NOT NULL,
                payload JSON NOT NULL
            )",
        )
        .execute(&pool)
        .await
        .unwrap();
        let repository = SqliteViewRepository::<TestView, TestAggregate>::new(
            pool.clone(),
            "test_view".to_owned(),
        );
        repository
            .update_view(
                TestView {
                    count: 0,
                    values: vec!["stale".to_owned()],
                },
                ViewContext::new("one".to_owned(), 0),
            )
            .await
            .unwrap();

        let budget = Duration::from_secs(5);
        let (loaded, wait_for_load) = tokio::sync::oneshot::channel();
        let (replaced, wait_for_replacement) = std::sync::mpsc::sync_channel(1);
        let update = tokio::spawn(async move {
            SqliteBackend::try_update_view(&repository, "one", move |view, context| {
                assert_eq!(context.version, 1);
                let mut view = view.unwrap();
                assert_eq!(view.values, ["stale"]);
                loaded.send(()).unwrap();
                tokio::task::block_in_place(|| wait_for_replacement.recv_timeout(budget)).unwrap();
                view.values.push("later".to_owned());
                ControlFlow::<(), _>::Continue(view)
            })
            .await
        });
        tokio::time::timeout(budget, wait_for_load)
            .await
            .unwrap()
            .unwrap();
        sqlx::query("UPDATE test_view SET payload = ? WHERE view_id = 'one' AND version = 1")
            .bind(r#"{"count":1,"values":["rebuilt"]}"#)
            .execute(&pool)
            .await
            .unwrap();
        replaced.send(()).unwrap();

        let error = update.await.unwrap().unwrap_err();
        assert!(matches!(
            error,
            event_sorcery::ViewUpdateError::Write(PersistenceError::OptimisticLockError)
        ));
        let repository =
            SqliteViewRepository::<TestView, TestAggregate>::new(pool, "test_view".to_owned());
        let (view, context) = repository.load_with_context("one").await.unwrap().unwrap();
        assert_eq!(context.version, 1);
        assert_eq!(
            view,
            TestView {
                count: 1,
                values: vec!["rebuilt".to_owned()]
            }
        );
    }

    #[tokio::test]
    async fn exhausted_view_version_does_not_overwrite_the_row() {
        let pool = create_test_pool().await.unwrap();
        sqlx::query(
            "CREATE TABLE test_view (
                view_id TEXT PRIMARY KEY,
                version BIGINT NOT NULL,
                payload JSON NOT NULL
            )",
        )
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query("INSERT INTO test_view (view_id, version, payload) VALUES ('one', ?, ?)")
            .bind(i64::MAX)
            .bind(r#"{"count":1,"values":["original"]}"#)
            .execute(&pool)
            .await
            .unwrap();
        let repository =
            SqliteViewRepository::<TestView, TestAggregate>::new(pool, "test_view".to_owned());

        let error = repository
            .update_view(
                TestView::default(),
                ViewContext::new("one".to_owned(), i64::MAX),
            )
            .await
            .unwrap_err();

        let PersistenceError::UnknownError(source) = error else {
            panic!("expected version exhaustion, got {error:?}")
        };
        assert!(matches!(
            source.downcast_ref::<SqliteViewError>(),
            Some(SqliteViewError::VersionExhausted)
        ));
        let (view, context) = repository.load_with_context("one").await.unwrap().unwrap();
        assert_eq!(context.version, i64::MAX);
        assert_eq!(
            view,
            TestView {
                count: 1,
                values: vec!["original".to_owned()]
            }
        );
    }

    #[tokio::test]
    async fn test_view_serialization_roundtrip() {
        let pool = create_test_pool().await.unwrap();

        sqlx::query(
            "CREATE TABLE test_view (
                view_id TEXT PRIMARY KEY,
                version BIGINT NOT NULL,
                payload JSON NOT NULL
            )",
        )
        .execute(&pool)
        .await
        .unwrap();

        let repo =
            SqliteViewRepository::<TestView, TestAggregate>::new(pool, "test_view".to_string());

        let original_view = TestView {
            count: 42,
            values: vec!["alpha".to_string(), "beta".to_string(), "gamma".to_string()],
        };

        let context = ViewContext::new("test-roundtrip".to_string(), 0);
        repo.update_view(original_view.clone(), context)
            .await
            .unwrap();

        let loaded_view = repo.load("test-roundtrip").await.unwrap().unwrap();

        assert_eq!(loaded_view, original_view);
    }

    #[tokio::test]
    async fn test_multiple_views() {
        let pool = create_test_pool().await.unwrap();

        sqlx::query(
            "CREATE TABLE test_view (
                view_id TEXT PRIMARY KEY,
                version BIGINT NOT NULL,
                payload JSON NOT NULL
            )",
        )
        .execute(&pool)
        .await
        .unwrap();

        let repo =
            SqliteViewRepository::<TestView, TestAggregate>::new(pool, "test_view".to_string());

        let view1 = TestView {
            count: 1,
            values: vec!["one".to_string()],
        };
        let view2 = TestView {
            count: 2,
            values: vec!["two".to_string()],
        };
        let view3 = TestView {
            count: 3,
            values: vec!["three".to_string()],
        };

        let context1 = ViewContext::new("view-1".to_string(), 0);
        let context2 = ViewContext::new("view-2".to_string(), 0);
        let context3 = ViewContext::new("view-3".to_string(), 0);

        repo.update_view(view1.clone(), context1).await.unwrap();
        repo.update_view(view2.clone(), context2).await.unwrap();
        repo.update_view(view3.clone(), context3).await.unwrap();

        let loaded1 = repo.load("view-1").await.unwrap().unwrap();
        let loaded2 = repo.load("view-2").await.unwrap().unwrap();
        let loaded3 = repo.load("view-3").await.unwrap().unwrap();

        assert_eq!(loaded1, view1);
        assert_eq!(loaded2, view2);
        assert_eq!(loaded3, view3);
    }

    #[tokio::test]
    async fn initial_identity_conflicts_are_retryable_but_other_unique_failures_are_not() {
        let pool = create_test_pool().await.unwrap();
        sqlx::query(
            "CREATE TABLE test_view (
                view_id TEXT PRIMARY KEY,
                version BIGINT NOT NULL,
                payload JSON NOT NULL,
                unique_count INTEGER GENERATED ALWAYS AS (json_extract(payload, '$.count')) STORED UNIQUE
            )",
        ).execute(&pool).await.unwrap();
        let repo =
            SqliteViewRepository::<TestView, TestAggregate>::new(pool, "test_view".to_string());
        let initial = TestView {
            count: 1,
            values: vec!["winner".to_string()],
        };
        repo.update_view(initial.clone(), ViewContext::new("same".to_string(), 0))
            .await
            .unwrap();
        let rejected = TestView {
            count: 2,
            values: vec!["loser".to_string()],
        };
        let error = repo
            .update_view(rejected, ViewContext::new("same".to_string(), 0))
            .await
            .unwrap_err();
        assert!(matches!(error, PersistenceError::OptimisticLockError));
        let error = repo
            .update_view(initial.clone(), ViewContext::new("same".to_string(), 0))
            .await
            .unwrap_err();
        assert!(matches!(error, PersistenceError::OptimisticLockError));
        let error = repo
            .update_view(initial.clone(), ViewContext::new("other".to_string(), 0))
            .await
            .unwrap_err();
        let PersistenceError::ConnectionError(source) = error else {
            panic!("unrelated unique constraints must retain the database error");
        };
        let sqlx::Error::Database(source) = source.downcast_ref::<sqlx::Error>().unwrap() else {
            panic!("connection error must retain its SQLx database source");
        };
        assert_eq!(source.kind(), sqlx::error::ErrorKind::UniqueViolation);
        let (view, context) = repo.load_with_context("same").await.unwrap().unwrap();
        assert_eq!(view, initial);
        assert_eq!(context.version, 1);
        assert_eq!(repo.load("other").await.unwrap(), None);
    }

    #[tokio::test]
    async fn test_optimistic_locking() {
        let pool = create_test_pool().await.unwrap();

        sqlx::query(
            "CREATE TABLE test_view (
                view_id TEXT PRIMARY KEY,
                version BIGINT NOT NULL,
                payload JSON NOT NULL
            )",
        )
        .execute(&pool)
        .await
        .unwrap();

        let repo =
            SqliteViewRepository::<TestView, TestAggregate>::new(pool, "test_view".to_string());

        let initial_view = TestView {
            count: 1,
            values: vec!["initial".to_string()],
        };

        let context_v0 = ViewContext::new("test-lock".to_string(), 0);
        repo.update_view(initial_view, context_v0).await.unwrap();

        let updated_view = TestView {
            count: 2,
            values: vec!["updated".to_string()],
        };

        let context_v1 = ViewContext::new("test-lock".to_string(), 1);
        repo.update_view(updated_view, context_v1).await.unwrap();

        let stale_view = TestView {
            count: 99,
            values: vec!["stale".to_string()],
        };

        let stale_context_v1 = ViewContext::new("test-lock".to_string(), 1);
        let result = repo.update_view(stale_view, stale_context_v1).await;

        assert!(matches!(
            result.unwrap_err(),
            PersistenceError::OptimisticLockError
        ));

        let (loaded_view, loaded_context) =
            repo.load_with_context("test-lock").await.unwrap().unwrap();

        assert_eq!(loaded_view.count, 2);
        assert_eq!(loaded_view.values, vec!["updated"]);
        assert_eq!(loaded_context.version, 2);
    }
}
