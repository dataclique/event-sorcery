use async_trait::async_trait;
use cqrs_es::persist::{SerializedEvent, ViewContext};
use cqrs_es::{Aggregate, AggregateError, View};
use serde::{Deserialize, Serialize};
use serde_json::json;
use sqlx::{Sqlite, SqlitePool, sqlite::SqlitePoolOptions};
use std::num::NonZeroUsize;
use std::ops::ControlFlow;

use event_sorcery::{
    Column, CommitRequest, CompactionPolicy, DomainEvent, Effect, EventBackend, EventPosition,
    EventSourced, JobId, MaterializedView, MaterializedViewError, MaterializedViewRecoveryMode,
    Never, Nil, ReconcileError, SchemaRegistry, Store, StoreBuilder, StreamIdentity, Table,
    ViewUpdateError, buffer_pending_job, register_schema, with_pending_jobs,
};
use sqlite_es::{Engine, SqliteBackend, SqliteJobError, SqliteViewRepository};

#[tokio::test]
async fn event_backend_bootstrap_initializes_the_existing_sqlite_schema() {
    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect(":memory:")
        .await
        .unwrap();
    let backend = SqliteBackend { pool };
    backend.bootstrap_persistence().await.unwrap();

    let stream = StreamIdentity::new("backend-migration-test", "one");
    let event = SerializedEvent {
        aggregate_type: "backend-migration-test".to_string(),
        aggregate_id: "one".to_string(),
        sequence: 1,
        event_type: "Created".to_string(),
        event_version: "1.0".to_string(),
        payload: json!({}),
        metadata: json!({}),
    };
    let engine = Engine::new(backend.pool);
    engine
        .commit(CommitRequest::new(
            stream.clone(),
            std::slice::from_ref(&event),
        ))
        .await
        .unwrap();
    assert_eq!(engine.load_events(&stream, None).await.unwrap(), [event]);
}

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

#[derive(Clone)]
struct NarrowBackend(SqliteBackend);

impl EventBackend for NarrowBackend {
    type PersistenceRepo = <SqliteBackend as EventBackend>::PersistenceRepo;

    type ViewRepo<ViewState, AggregateType>
        = SqliteViewRepository<ViewState, AggregateType>
    where
        ViewState: View<AggregateType> + Clone + 'static,
        AggregateType: Aggregate + 'static;

    type Database = Sqlite;

    type BootstrapError = SqliteJobError;

    fn persistence_repo(&self, policy: CompactionPolicy) -> Self::PersistenceRepo {
        let Self(backend) = self;
        backend.persistence_repo(policy)
    }

    fn view_repo<ViewState, AggregateType>(
        &self,
        table: Table,
    ) -> Self::ViewRepo<ViewState, AggregateType>
    where
        ViewState: View<AggregateType> + Clone + 'static,
        AggregateType: Aggregate + 'static,
    {
        let Self(backend) = self;
        backend.view_repo(table)
    }

    async fn view_rows(&self, table: Table) -> Result<Vec<(String, String)>, sqlx::Error> {
        let Self(backend) = self;
        backend.view_rows(table).await
    }

    async fn filter_view<Entity, Value>(
        &self,
        table: Table,
        column: Column,
        value: &Value,
    ) -> Result<Vec<(String, String)>, MaterializedViewError<Entity>>
    where
        Entity: EventSourced,
        for<'query> &'query Value: sqlx::Encode<'query, Self::Database>,
        Value: sqlx::Type<Self::Database> + Send + Sync,
    {
        let Self(backend) = self;
        backend.filter_view(table, column, value).await
    }

    async fn recover_view<Entity>(
        &self,
        mode: &MaterializedViewRecoveryMode,
    ) -> Result<(), MaterializedViewError<Entity>>
    where
        Entity: EventSourced<Materialized = Table>,
    {
        let Self(backend) = self;
        backend.recover_view(mode).await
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
        SqliteBackend::try_update_view(repository, view_id, apply).await
    }

    fn is_retryable_view_error(error: &(dyn std::error::Error + 'static)) -> bool {
        SqliteBackend::is_retryable_view_error(error)
    }

    async fn bootstrap_persistence(&self) -> Result<(), Self::BootstrapError> {
        let Self(backend) = self;
        backend.bootstrap_persistence().await
    }

    async fn event_head(&self) -> Result<Option<EventPosition>, sqlx::Error> {
        let Self(backend) = self;
        backend.event_head().await
    }

    async fn read_events(
        &self,
        after: Option<EventPosition>,
        through: EventPosition,
        limit: NonZeroUsize,
    ) -> Result<Vec<(EventPosition, SerializedEvent)>, sqlx::Error> {
        let Self(backend) = self;
        backend.read_events(after, through, limit).await
    }

    async fn reconcile<Entity>(&self) -> Result<(), ReconcileError>
    where
        Entity: EventSourced<Materialized = Nil> + 'static,
    {
        let Self(backend) = self;
        backend.reconcile::<Entity>().await
    }

    async fn reconcile_view<Entity>(&self) -> Result<MaterializedView<Entity, Self>, ReconcileError>
    where
        Entity: EventSourced<Materialized = Table> + 'static,
    {
        let Self(backend) = self;
        let _ = backend.reconcile_view::<Entity>().await?;
        Ok(MaterializedView::with_backend(self.clone()))
    }
}

#[tokio::test]
async fn narrow_backend_types_do_not_require_worker_capabilities() {
    let pool = SqlitePool::connect(":memory:").await.unwrap();
    let backend = NarrowBackend(SqliteBackend { pool: pool.clone() });

    backend.bootstrap_persistence().await.unwrap();
    let _: <SqliteBackend as EventBackend>::PersistenceRepo =
        backend.persistence_repo(CompactionPolicy::Retain);
    let _: Option<Store<SchemaRegistry, NarrowBackend>> = None;

    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM events")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(count, 0);

    open_registry(backend).await;
    let registered: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM events WHERE aggregate_type = ?")
            .bind(SchemaRegistry::AGGREGATE_TYPE)
            .fetch_one(&pool)
            .await
            .unwrap();

    assert_eq!(registered, 1);
}

async fn open_registry<Backend: EventBackend>(backend: Backend) {
    StoreBuilder::<SchemaRegistry, Backend>::with_backend(backend)
        .build()
        .await
        .unwrap();
}

#[tokio::test]
async fn schema_registration_is_idempotent_and_records_each_upgrade_once() {
    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect(":memory:")
        .await
        .unwrap();
    let backend = SqliteBackend { pool: pool.clone() };
    backend.bootstrap_persistence().await.unwrap();

    register_schema::<SchemaProbe<1, false>, _>(backend.persistence_repo(CompactionPolicy::Retain))
        .await
        .unwrap();
    register_schema::<SchemaProbe<1, false>, _>(backend.persistence_repo(CompactionPolicy::Retain))
        .await
        .unwrap();
    register_schema::<SchemaProbe<2, false>, _>(backend.persistence_repo(CompactionPolicy::Retain))
        .await
        .unwrap();

    let recorded: Vec<(String, i64, String)> = sqlx::query_as(
        "SELECT aggregate_id, sequence, payload FROM events \
             WHERE aggregate_type = 'SchemaRegistry' ORDER BY sequence",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    let recorded: Vec<_> = recorded
        .into_iter()
        .map(|(identity, sequence, payload)| {
            (
                identity,
                sequence,
                serde_json::from_str::<serde_json::Value>(&payload).unwrap(),
            )
        })
        .collect();
    assert_eq!(
        recorded,
        [
            (
                "schema".to_string(),
                1,
                json!({"VersionUpdated": {"name": "PersistenceProbe", "version": 1}}),
            ),
            (
                "schema".to_string(),
                2,
                json!({"VersionUpdated": {"name": "PersistenceProbe", "version": 2}}),
            ),
        ],
    );
}

#[tokio::test]
async fn schema_registration_does_not_commit_the_callers_pending_jobs() {
    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect(":memory:")
        .await
        .unwrap();
    let backend = SqliteBackend { pool: pool.clone() };
    backend.bootstrap_persistence().await.unwrap();
    let job_id = JobId::new();

    with_pending_jobs(async {
        buffer_pending_job(
            job_id.clone(),
            "registry-isolation-probe",
            json!({"probe": "caller-dispatch"}),
        )
        .unwrap();

        Box::pin(register_schema::<SchemaProbe<1, false>, _>(
            backend.persistence_repo(CompactionPolicy::Retain),
        ))
        .await
        .unwrap();

        let committed_jobs: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM events WHERE aggregate_type = 'job'")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(committed_jobs, 0);
        let (request, _) = CommitRequest::prepare_repository("caller", &[], None).unwrap();
        let (_, _, _, _, remaining) = request.check().unwrap().into_parts();
        assert_eq!(remaining.len(), 1);
        assert_eq!(
            remaining[0].event().unwrap().aggregate_id,
            job_id.to_string()
        );
    })
    .await;
}

#[tokio::test]
async fn schema_registration_preserves_the_storage_error_chain() {
    let pool = SqlitePool::connect(":memory:").await.unwrap();
    let repository =
        (SqliteBackend { pool: pool.clone() }).persistence_repo(CompactionPolicy::Retain);
    pool.close().await;

    let error = register_schema::<SchemaProbe<1, false>, _>(repository)
        .await
        .unwrap_err();
    let ReconcileError::Aggregate {
        source: AggregateError::DatabaseConnectionError(source),
        ..
    } = error
    else {
        panic!("expected the registry storage error, got {error:?}");
    };
    let source = source.downcast::<sqlx::Error>().unwrap();
    assert!(matches!(*source, sqlx::Error::PoolClosed));
}
