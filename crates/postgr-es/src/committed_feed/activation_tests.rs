//! Provisioning, activation, runtime permissions and reopen checks.

use serde_json::json;
use sqlx::PgPool;
use sqlx::postgres::PgPoolOptions;
use std::num::NonZeroUsize;

use event_sorcery::{
    CommittedHead, CommittedReadError, EventBackend, HistoryFault, JobId, JobKind, JobSeed,
};

use super::tests::{provision_committed_job_feed, wait_for_blocker};
use crate::{MIGRATOR, PostgresBackend, PostgresEventRepository};

#[sqlx::test(migrations = false)]
async fn activation_rejects_database_access_for_unfenced_writers(pool: PgPool) {
    let db = format!("feed_{}", JobId::new());
    let role = "event_sorcery_feed_test";
    let owner = crate::provision_committed_feed(&pool, &db, role)
        .await
        .unwrap();
    let database = indexed_query::quote_identifier(&db);
    let grant = format!("GRANT CONNECT ON DATABASE {database} TO pg_write_all_data");
    sqlx::query(sqlx::AssertSqlSafe(grant))
        .execute(&owner)
        .await
        .unwrap();

    let result = crate::activate_committed_feed(&owner, role).await;
    owner.close().await;
    sqlx::query(sqlx::AssertSqlSafe(format!("DROP DATABASE {database}")))
        .execute(&pool)
        .await
        .unwrap();
    assert!(
        matches!(result, Err(crate::ActivateFeedError::IncompatibleWriter)),
        "{result:?}"
    );
}

#[sqlx::test(migrations = false)]
async fn reopen_rejects_public_execution_of_writer_routines(pool: PgPool) {
    let db = format!("feed_{}", JobId::new());
    let role = "event_sorcery_feed_test";
    let owner = crate::provision_committed_feed(&pool, &db, role)
        .await
        .unwrap();
    crate::activate_committed_feed(&owner, role).await.unwrap();
    let runtime = PgPool::connect_with(owner.connect_options().as_ref().clone().username(role))
        .await
        .unwrap();
    PostgresBackend::open_committed_feed(runtime.clone())
        .await
        .unwrap();

    sqlx::query("GRANT EXECUTE ON FUNCTION public.clear_committed_snapshots(text) TO PUBLIC")
        .execute(&owner)
        .await
        .unwrap();
    let result = PostgresBackend::open_committed_feed(runtime.clone()).await;
    runtime.close().await;
    owner.close().await;
    let database = indexed_query::quote_identifier(&db);
    sqlx::query(sqlx::AssertSqlSafe(format!("DROP DATABASE {database}")))
        .execute(&pool)
        .await
        .unwrap();
    assert!(matches!(
        result,
        Err(crate::OpenFeedError::IncompatibleWriter)
    ));
}

#[sqlx::test(migrations = false)]
async fn provisioned_runtime_activates_reopens_and_appends(pool: PgPool) {
    let role = "event_sorcery_feed_test";
    let db = format!("feed_{}", JobId::new());
    let maintenance_options = pool
        .connect_options()
        .as_ref()
        .clone()
        .options([("search_path", "pg_catalog")]);
    let maintenance = PgPoolOptions::new()
        .connect_with(maintenance_options)
        .await
        .unwrap();
    let owner = crate::provision_committed_feed(&maintenance, &db, role)
        .await
        .unwrap();
    let options = owner
        .connect_options()
        .as_ref()
        .clone()
        .username(role)
        .options([("search_path", "pg_catalog")]);
    let runtime = PgPoolOptions::new()
        .max_connections(2)
        .connect_with(options.clone())
        .await
        .unwrap();
    let backend = PostgresBackend {
        pool: runtime.clone(),
    };
    backend.verify_committed_feed_writer().await.unwrap();
    let direct_write: bool = sqlx::query_scalar(
        "SELECT has_table_privilege(current_user, 'public.events', 'INSERT,UPDATE,DELETE,TRUNCATE')",
    )
    .fetch_one(&runtime)
    .await
    .unwrap();
    assert!(!direct_write);
    let inactive = backend.verify_committed_feed().await.unwrap_err();
    assert!(
        matches!(
            inactive,
            crate::OpenFeedError::Feed(CommittedReadError::IncompleteHistory(
                HistoryFault::InvalidMetadata
            ))
        ),
        "reopen must find the framework's qualified relations: {inactive:?}"
    );
    sqlx::query("REVOKE INSERT ON public.job_queue_projection FROM event_sorcery_feed_test")
        .execute(&owner)
        .await
        .unwrap();
    let rejected = crate::activate_committed_feed(&owner, role).await;
    sqlx::query("GRANT INSERT ON public.job_queue_projection TO event_sorcery_feed_test")
        .execute(&owner)
        .await
        .unwrap();
    assert!(matches!(
        rejected,
        Err(crate::ActivateFeedError::IncompatibleWriter)
    ));

    let generation = crate::activate_committed_feed(&owner, role).await.unwrap();
    sqlx::query("REVOKE DELETE ON public.job_queue_projection FROM event_sorcery_feed_test")
        .execute(&owner)
        .await
        .unwrap();
    let reopened = PostgresBackend::open_committed_feed(runtime.clone()).await;
    sqlx::query("GRANT DELETE ON public.job_queue_projection TO event_sorcery_feed_test")
        .execute(&owner)
        .await
        .unwrap();
    assert!(matches!(
        reopened,
        Err(crate::OpenFeedError::IncompatibleWriter)
    ));

    sqlx::raw_sql("CREATE SCHEMA other_storage; GRANT USAGE ON SCHEMA other_storage TO event_sorcery_feed_test")
        .execute(&owner).await.unwrap();
    let alternate = PgPoolOptions::new()
        .connect_with(options.clone().options([("search_path", "other_storage")]))
        .await
        .unwrap();
    let rejected = PostgresBackend::open_committed_feed(alternate.clone()).await;
    assert!(matches!(
        rejected,
        Err(crate::OpenFeedError::IncompatibleWriter)
    ));
    alternate.close().await;
    let mut missing_probe = owner.begin().await.unwrap();
    sqlx::query("SET LOCAL search_path = pg_catalog")
        .execute(&mut *missing_probe)
        .await
        .unwrap();
    sqlx::query("DROP FUNCTION public.has_committed_feed_metadata()")
        .execute(&mut *missing_probe)
        .await
        .unwrap();
    let error = super::storage_schema(&mut missing_probe).await.unwrap_err();
    assert_eq!(
        error.as_database_error().unwrap().code().as_deref(),
        Some("42883")
    );
    missing_probe.rollback().await.unwrap();
    sqlx::query("REVOKE USAGE ON SCHEMA public FROM PUBLIC, event_sorcery_feed_test")
        .execute(&owner)
        .await
        .unwrap();
    let rejected = PostgresBackend::open_committed_feed(runtime.clone()).await;
    sqlx::query("GRANT USAGE ON SCHEMA public TO event_sorcery_feed_test")
        .execute(&owner)
        .await
        .unwrap();
    assert!(matches!(
        rejected,
        Err(crate::OpenFeedError::IncompatibleWriter)
    ));

    sqlx::query("GRANT UPDATE ON public.events TO pg_read_all_data")
        .execute(&owner)
        .await
        .unwrap();
    assert!(matches!(
        PostgresBackend::open_committed_feed(runtime.clone()).await,
        Err(crate::OpenFeedError::IncompatibleWriter)
    ));
    sqlx::query("REVOKE UPDATE ON public.events FROM pg_read_all_data")
        .execute(&owner)
        .await
        .unwrap();
    assert_eq!(
        backend.verify_committed_feed().await.unwrap(),
        CommittedHead::Empty { generation }
    );
    let job = JobId::new();
    let seed = JobSeed::new(job.clone(), "fixture", json!({}), 0);
    backend
        .enqueue(seed.event().unwrap(), seed.queue_payload().unwrap())
        .await
        .unwrap();
    let head = backend.verify_committed_feed().await.unwrap();
    let CommittedHead::At(position) = head else {
        panic!("enqueue must publish a position")
    };
    runtime.close().await;
    let reopened = PgPoolOptions::new()
        .connect_with(options.options([("search_path", "missing_feed_schema")]))
        .await
        .unwrap();
    assert_eq!(
        sqlx::query_scalar::<_, Option<String>>("SELECT current_schema()::text")
            .fetch_one(&reopened)
            .await
            .unwrap(),
        None
    );
    let reader = PostgresEventRepository {
        pool: reopened.clone(),
    };
    let references = reader
        .read_committed(None, position, NonZeroUsize::MIN)
        .await
        .unwrap();
    let [reference] = references.as_slice() else {
        panic!("expected exactly one committed event")
    };
    assert_eq!(reference.stream.aggregate_id, job.to_string());
    let restarted = PostgresBackend::open_committed_feed(reopened.clone())
        .await
        .unwrap();
    assert_eq!(restarted.verify_committed_feed().await.unwrap(), head);
    let jobs = event_sorcery::JobRuntime::build(restarted.clone())
        .await
        .unwrap();
    assert_eq!(
        jobs.poll_jobs(&JobKind::new("fixture"), 0, 10)
            .await
            .unwrap(),
        [job.to_string()]
    );
    let protected: bool = sqlx::query_scalar(
        "SELECT NOT has_table_privilege(current_user, 'public.snapshots', 'INSERT,UPDATE,DELETE,TRUNCATE')
            AND NOT has_table_privilege(current_user, 'public.committed_events', 'INSERT,UPDATE,DELETE,TRUNCATE')",
    )
    .fetch_one(&reopened)
    .await
    .unwrap();
    assert!(protected);

    let store =
        event_sorcery::StoreBuilder::<crate::backend::tests::Note<1>, _>::with_backend(restarted)
            .build()
            .await
            .unwrap();
    let stream = "fixture-note".to_owned();
    store.send(&stream, "first".to_owned()).await.unwrap();
    store.send(&stream, "second".to_owned()).await.unwrap();
    let snapshot: (i64, i64) = sqlx::query_as(
        "SELECT last_sequence, snapshot_version FROM public.snapshots
         WHERE aggregate_type = 'NativeNote' AND aggregate_id = $1",
    )
    .bind(&stream)
    .fetch_one(&reopened)
    .await
    .unwrap();
    assert_eq!(snapshot, (2, 1));
    let CommittedHead::At(through) = reader.committed_head().await.unwrap() else {
        panic!("expected committed command history");
    };
    let entries = reader
        .read_committed(Some(position), through, NonZeroUsize::new(4).unwrap())
        .await
        .unwrap();
    let event_types = entries
        .iter()
        .map(|entry| entry.stream.aggregate_type.as_str())
        .collect::<Vec<_>>();
    assert_eq!(
        event_types,
        [
            "SchemaRegistry",
            "SchemaRegistry",
            "NativeNote",
            "NativeNote"
        ]
    );
    drop(store);

    sqlx::query("DELETE FROM public.committed_feed_anchor")
        .execute(&owner)
        .await
        .unwrap();
    assert!(matches!(
        PostgresBackend::open_committed_feed(reopened.clone()).await,
        Err(crate::OpenFeedError::Feed(
            CommittedReadError::IncompleteHistory(HistoryFault::MissingAnchor)
        ))
    ));
    let anchors: i64 = sqlx::query_scalar("SELECT count(*) FROM public.committed_feed_anchor")
        .fetch_one(&owner)
        .await
        .unwrap();
    assert_eq!(anchors, 0);
    let mut switched = reopened.acquire().await.unwrap();
    sqlx::query("SET ROLE event_sorcery_feed_test_reader")
        .execute(&mut *switched)
        .await
        .unwrap();
    let switched_role = super::validate_runtime_feed_access(&mut switched).await;
    drop(switched);
    reopened.close().await;
    owner.close().await;
    let quoted = indexed_query::quote_identifier(&db);
    sqlx::query(sqlx::AssertSqlSafe(format!("DROP DATABASE {quoted}")))
        .execute(&pool)
        .await
        .unwrap();
    assert!(
        matches!(switched_role, Err(crate::OpenFeedError::IncompatibleWriter)),
        "{switched_role:?}"
    );
}

#[sqlx::test(migrations = false)]
async fn activation_waits_for_in_flight_legacy_queue_write(pool: PgPool) {
    MIGRATOR.run(&pool).await.unwrap();
    sqlx::query("INSERT INTO public.committed_feed_lifecycle DEFAULT VALUES")
        .execute(&pool)
        .await
        .unwrap();
    let mut legacy = pool.begin().await.unwrap();
    let legacy_pid = sqlx::query_scalar::<_, i32>("SELECT pg_backend_pid()")
        .fetch_one(&mut *legacy)
        .await
        .unwrap();
    sqlx::query(
        "INSERT INTO public.job_queue_projection (view_id, version, payload)
         VALUES ($1, 1, '{}'::jsonb)",
    )
    .bind(JobId::new().to_string())
    .execute(&mut *legacy)
    .await
    .unwrap();

    let mut activation = pool.begin().await.unwrap();
    let activation_pid = sqlx::query_scalar::<_, i32>("SELECT pg_backend_pid()")
        .fetch_one(&mut *activation)
        .await
        .unwrap();
    let (result, ()) = tokio::join!(super::activate_fresh_feed(&mut activation), async {
        wait_for_blocker(&pool, activation_pid, legacy_pid).await;
        legacy.commit().await.unwrap();
    });
    assert!(matches!(
        result.unwrap_err(),
        super::ActivateFeedError::ExistingHistory
    ));
    activation.rollback().await.unwrap();
    let repository = PostgresEventRepository { pool };
    assert!(matches!(
        repository.committed_head().await.unwrap_err(),
        CommittedReadError::Inactive
    ));
}

#[sqlx::test(migrations = false)]
async fn activation_refuses_a_marked_store_with_existing_job_history(pool: PgPool) {
    MIGRATOR.run(&pool).await.unwrap();
    sqlx::query("INSERT INTO public.committed_feed_lifecycle DEFAULT VALUES")
        .execute(&pool)
        .await
        .unwrap();
    let repository = PostgresEventRepository { pool: pool.clone() };
    let job = JobId::new();
    repository
        .enqueue(JobSeed::new(job, "legacy", json!({}), 0))
        .await
        .unwrap();

    let mut transaction = pool.begin().await.unwrap();
    assert!(matches!(
        super::activate_fresh_feed(&mut transaction)
            .await
            .unwrap_err(),
        super::ActivateFeedError::ExistingHistory
    ));
    transaction.rollback().await.unwrap();
    assert!(matches!(
        repository.committed_head().await.unwrap_err(),
        CommittedReadError::Inactive
    ));
    let counts: (i64, i64, i64) = sqlx::query_as(
        "SELECT (SELECT count(*) FROM public.events),
                (SELECT count(*) FROM public.job_queue_projection),
                (SELECT count(*) FROM public.committed_feed_anchor)",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(counts, (1, 1, 0));
}

#[sqlx::test(migrations = false)]
async fn migrated_non_feed_store_accepts_existing_application_writer(pool: PgPool) {
    MIGRATOR.run(&pool).await.unwrap();
    sqlx::raw_sql(
        "GRANT USAGE ON SCHEMA public TO event_sorcery_feed_test;
         GRANT SELECT, INSERT ON public.events TO event_sorcery_feed_test;
         GRANT SELECT, INSERT, UPDATE ON public.job_queue_projection TO event_sorcery_feed_test;",
    )
    .execute(&pool)
    .await
    .unwrap();
    let options = pool
        .connect_options()
        .as_ref()
        .clone()
        .username("event_sorcery_feed_test");
    let writer = PgPoolOptions::new()
        .max_connections(1)
        .connect_with(options)
        .await
        .unwrap();
    let repository = PostgresEventRepository {
        pool: writer.clone(),
    };
    let job = JobId::new();
    let result = repository
        .enqueue(JobSeed::new(job.clone(), "legacy-writer", json!({}), 0))
        .await;
    result.unwrap();
    let count: i64 =
        sqlx::query_scalar("SELECT count(*) FROM public.events WHERE aggregate_id = $1")
            .bind(job.to_string())
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(count, 1);
    let references: i64 = sqlx::query_scalar("SELECT count(*) FROM public.committed_events")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(references, 0);
    let activation = crate::activate_committed_feed(&pool, "event_sorcery_feed_test").await;
    // The legacy role's direct grants are incompatible with activation.
    assert!(matches!(
        activation,
        Err(crate::ActivateFeedError::IncompatibleWriter)
    ));

    // Either kind of orphaned metadata must select the private writer path.
    for (insert, cleanup) in [
        (
            "INSERT INTO public.committed_feed_anchor (generation)
             VALUES (pg_catalog.gen_random_uuid())",
            "DELETE FROM public.committed_feed_anchor",
        ),
        (
            "INSERT INTO public.committed_events
                 (generation, position, aggregate_type, aggregate_id, sequence)
             SELECT pg_catalog.gen_random_uuid(), 1, aggregate_type, aggregate_id, sequence
             FROM public.events WHERE aggregate_type = 'job'",
            "DELETE FROM public.committed_events",
        ),
    ] {
        assert_eq!(
            sqlx::query(insert)
                .execute(&pool)
                .await
                .unwrap()
                .rows_affected(),
            1
        );
        let outcome = repository
            .enqueue(JobSeed::new(JobId::new(), "legacy-writer", json!({}), 0))
            .await;
        let Err(cqrs_es::persist::PersistenceError::ConnectionError(error)) = outcome else {
            panic!("the ordinary login must not bypass the private lock: {outcome:?}");
        };
        let driver = error.downcast_ref::<sqlx::Error>().unwrap();
        assert_eq!(
            driver.as_database_error().unwrap().code().as_deref(),
            Some("42501"),
            "metadata fixture: {insert}"
        );
        sqlx::query(cleanup).execute(&pool).await.unwrap();
    }
    writer.close().await;
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM public.events")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(count, 1);
}

#[sqlx::test(migrations = false)]
async fn provisioner_cannot_attest_an_existing_database(pool: PgPool) {
    MIGRATOR.run(&pool).await.unwrap();
    let database: String = sqlx::query_scalar("SELECT current_database()::text")
        .fetch_one(&pool)
        .await
        .unwrap();
    let mut write = pool.begin().await.unwrap();
    let mode = super::FeedAppend::lock_metadata_in(&mut write, "public")
        .await
        .unwrap();
    assert!(matches!(mode, super::FeedWriteMode::Unmarked));
    let result = crate::provision_committed_feed(&pool, &database, "event_sorcery_feed_test").await;
    let Err(crate::ProvisionFeedError::Storage(error)) = result else {
        panic!("provisioning must reject the database after a negative probe: {result:?}");
    };
    assert_eq!(
        error.as_database_error().unwrap().code().as_deref(),
        Some("42P04")
    );
    let repository = PostgresEventRepository { pool: pool.clone() };
    let seed = JobSeed::new(JobId::new(), "legacy-writer", json!({}), 0);
    let event = seed.event().unwrap();
    crate::event_repository::append_events(
        &repository.official(),
        &mut write,
        None,
        &event.aggregate_type,
        std::slice::from_ref(&event),
    )
    .await
    .unwrap();
    write.commit().await.unwrap();
    let event_count: i64 = sqlx::query_scalar("SELECT count(*) FROM public.events")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(event_count, 1);
    let markers: i64 = sqlx::query_scalar("SELECT count(*) FROM public.committed_feed_lifecycle")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(markers, 0);
}

#[sqlx::test(migrations = false)]
async fn activation_requires_a_marker_and_publishes_its_anchor_atomically(pool: PgPool) {
    MIGRATOR.run(&pool).await.unwrap();
    let repository = PostgresEventRepository { pool: pool.clone() };
    let mut unmarked = pool.begin().await.unwrap();
    assert!(matches!(
        super::activate_fresh_feed(&mut unmarked).await.unwrap_err(),
        super::ActivateFeedError::UnknownProvenance
    ));
    unmarked.rollback().await.unwrap();
    sqlx::query("INSERT INTO public.committed_feed_lifecycle DEFAULT VALUES")
        .execute(&pool)
        .await
        .unwrap();

    let mut activation = pool.begin().await.unwrap();
    let generation = super::activate_fresh_feed(&mut activation).await.unwrap();
    assert!(matches!(
        repository.committed_head().await.unwrap_err(),
        CommittedReadError::Inactive
    ));
    activation.rollback().await.unwrap();
    assert!(matches!(
        repository.committed_head().await.unwrap_err(),
        CommittedReadError::Inactive
    ));

    let mut activation = pool.begin().await.unwrap();
    let retry = super::activate_fresh_feed(&mut activation).await.unwrap();
    activation.commit().await.unwrap();
    assert_ne!(retry, generation);
    assert_eq!(
        repository.committed_head().await.unwrap(),
        CommittedHead::Empty { generation: retry }
    );
}

#[sqlx::test(migrations = false)]
async fn opening_runtime_feed_rejects_owner_even_with_valid_head(pool: PgPool) {
    provision_committed_job_feed(&pool).await;
    assert!(matches!(
        PostgresBackend::open_committed_feed(pool).await,
        Err(crate::OpenFeedError::IncompatibleWriter)
    ));
}

#[sqlx::test(migrations = false)]
async fn feed_runtime_refuses_the_storage_owner(pool: PgPool) {
    provision_committed_job_feed(&pool).await;
    let backend = PostgresBackend { pool: pool.clone() };
    let head = backend.verify_committed_feed().await.unwrap();
    assert!(matches!(
        super::verify_runtime_feed_access(&pool).await.unwrap_err(),
        crate::OpenFeedError::IncompatibleWriter
    ));
    assert_eq!(backend.verify_committed_feed().await.unwrap(), head);
}

#[sqlx::test(migrations = false)]
async fn feed_reopen_checks_migrations_without_repairing_them(pool: PgPool) {
    provision_committed_job_feed(&pool).await;
    let repository = PostgresEventRepository { pool: pool.clone() };
    let initial = repository.committed_head().await.unwrap();
    assert_eq!(super::verify_open_feed(&pool).await.unwrap(), initial);

    let version = MIGRATOR.iter().last().unwrap().version;
    sqlx::query("UPDATE public._sqlx_migrations SET success = false WHERE version = $1")
        .bind(version)
        .execute(&pool)
        .await
        .unwrap();
    assert!(matches!(super::verify_open_feed(&pool).await.unwrap_err(),
        super::OpenFeedError::MigrationMismatch { version: failed } if failed == version));
    let success: bool =
        sqlx::query_scalar("SELECT success FROM public._sqlx_migrations WHERE version = $1")
            .bind(version)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert!(!success);
    assert_eq!(repository.committed_head().await.unwrap(), initial);
}

#[sqlx::test(migrations = false)]
async fn feed_reopen_refuses_missing_predecessor_uniqueness(pool: PgPool) {
    provision_committed_job_feed(&pool).await;
    let initial = super::verify_open_feed(&pool).await.unwrap();
    for ddl in [
        "ALTER TABLE public.committed_events
         DROP CONSTRAINT committed_events_generation_predecessor_key",
        "ALTER TABLE public.committed_events
         ADD UNIQUE (generation, predecessor)",
    ] {
        sqlx::query(ddl).execute(&pool).await.unwrap();
        assert!(matches!(
            super::verify_open_feed(&pool).await.unwrap_err(),
            super::OpenFeedError::PredecessorUniqueness
        ));
    }
    let repository = PostgresEventRepository { pool };
    assert_eq!(repository.committed_head().await.unwrap(), initial);
}

#[sqlx::test(migrations = false)]
async fn feed_reopen_refuses_missing_metadata_without_creating_a_generation(pool: PgPool) {
    MIGRATOR.run(&pool).await.unwrap();
    let backend = PostgresBackend { pool: pool.clone() };
    assert!(matches!(
        backend.verify_committed_feed().await.unwrap_err(),
        crate::OpenFeedError::Feed(CommittedReadError::IncompleteHistory(
            HistoryFault::InvalidMetadata
        ))
    ));
    let markers: i64 = sqlx::query_scalar("SELECT count(*) FROM committed_feed_lifecycle")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(markers, 0);
}

#[sqlx::test(migrations = false)]
async fn migration_does_not_attest_freshness(pool: PgPool) {
    MIGRATOR.run(&pool).await.unwrap();
    let rows: (i64, i64, i64) = sqlx::query_as(
        "SELECT (SELECT count(*) FROM committed_feed_lifecycle),
                (SELECT count(*) FROM committed_feed_anchor),
                (SELECT count(*) FROM committed_events)",
    )
    .fetch_one(&pool)
    .await
    .unwrap();

    assert_eq!(rows, (0, 0, 0));
}
