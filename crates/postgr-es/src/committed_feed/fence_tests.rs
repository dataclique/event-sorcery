//! Writer routine privileges, stream order and snapshot coverage.

use serde_json::json;
use sqlx::PgPool;

use event_sorcery::{CommittedHead, JobId, JobSeed};

use super::tests::provision_committed_job_feed;
use crate::{MIGRATOR, PostgresEventRepository};

#[sqlx::test(migrations = false)]
async fn fenced_snapshot_clear_requires_complete_retained_history(pool: PgPool) {
    provision_committed_job_feed(&pool).await;
    sqlx::query(
        "INSERT INTO public.snapshots (aggregate_type, aggregate_id, last_sequence, payload)
         VALUES ('job', 'missing', 1, '{}'::jsonb), ('job', 'empty', 0, '{}'::jsonb)",
    )
    .execute(&pool)
    .await
    .unwrap();
    let clear = || {
        sqlx::query_scalar::<_, i64>("SELECT public.clear_committed_snapshots($1)")
            .bind("job")
            .fetch_one(&pool)
    };
    let error = clear().await.unwrap_err();
    let source = error.as_database_error().unwrap();
    assert_eq!(source.code().as_deref(), Some("55000"));
    let remaining: i64 = sqlx::query_scalar("SELECT count(*) FROM public.snapshots")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(remaining, 2);

    let repository = PostgresEventRepository { pool: pool.clone() };
    let job = JobId::new();
    repository
        .enqueue(JobSeed::new(job.clone(), "fixture", json!({}), 0))
        .await
        .unwrap();
    sqlx::query("UPDATE public.snapshots SET aggregate_id = $1 WHERE aggregate_id = 'missing'")
        .bind(job.to_string())
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(clear().await.unwrap(), 2);
}

#[sqlx::test(migrations = false)]
async fn fenced_append_preserves_stream_order_without_requiring_dense_sequences(pool: PgPool) {
    provision_committed_job_feed(&pool).await;
    let append = |sequence: i64| {
        sqlx::query(
            "SELECT public.append_committed_event(
                'Counter', 'fixture', $1, 'Incremented', '1', '{}'::jsonb, '{}'::jsonb
             )",
        )
        .bind(sequence)
    };
    let mut transaction = pool.begin().await.unwrap();
    append(1).execute(&mut *transaction).await.unwrap();
    append(3).execute(&mut *transaction).await.unwrap();
    transaction.commit().await.unwrap();

    let reader = PostgresEventRepository { pool: pool.clone() };
    let CommittedHead::At(head) = reader.committed_head().await.unwrap() else {
        panic!("expected the committed stream boundary");
    };
    let error = append(2).execute(&pool).await.unwrap_err();
    assert_eq!(
        error.as_database_error().unwrap().code().as_deref(),
        Some("22023")
    );
    assert_eq!(
        reader.committed_head().await.unwrap(),
        CommittedHead::At(head)
    );
    let sequences: (Vec<i64>, Vec<i64>) = sqlx::query_as(
        "SELECT (SELECT array_agg(sequence ORDER BY position) FROM public.committed_events),
                (SELECT array_agg(sequence ORDER BY sequence) FROM public.events)",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(sequences, (vec![1, 3], vec![1, 3]));
}

#[sqlx::test(migrations = false)]
async fn suppressed_anchor_insert_keeps_activation_retryable(pool: PgPool) {
    MIGRATOR.run(&pool).await.unwrap();
    sqlx::raw_sql(
        "INSERT INTO public.committed_feed_lifecycle DEFAULT VALUES;
         CREATE FUNCTION skip_anchor() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN RETURN NULL; END; $$;
         CREATE TRIGGER skip_anchor BEFORE INSERT ON public.committed_feed_anchor
             FOR EACH ROW EXECUTE FUNCTION skip_anchor();",
    )
    .execute(&pool)
    .await
    .unwrap();
    let mut activation = pool.begin().await.unwrap();
    let result = super::activate_fresh_feed(&mut activation).await;
    activation.rollback().await.unwrap();
    assert!(matches!(
        result,
        Err(super::ActivateFeedError::Storage(sqlx::Error::RowNotFound))
    ));
    sqlx::query("DROP TRIGGER skip_anchor ON public.committed_feed_anchor")
        .execute(&pool)
        .await
        .unwrap();
    let mut retry = pool.begin().await.unwrap();
    let generation = super::activate_fresh_feed(&mut retry).await.unwrap();
    retry.commit().await.unwrap();
    assert_eq!(
        PostgresEventRepository { pool }
            .committed_head()
            .await
            .unwrap(),
        CommittedHead::Empty { generation }
    );
}

#[sqlx::test(migrations = false)]
async fn suppressed_anchor_update_rolls_back_enqueue(pool: PgPool) {
    provision_committed_job_feed(&pool).await;
    sqlx::raw_sql(
        "CREATE FUNCTION skip_anchor() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN RETURN NULL; END; $$;
         CREATE TRIGGER skip_anchor BEFORE UPDATE ON public.committed_feed_anchor
             FOR EACH ROW EXECUTE FUNCTION skip_anchor();",
    )
    .execute(&pool)
    .await
    .unwrap();
    let repository = PostgresEventRepository { pool: pool.clone() };
    let result = repository
        .enqueue(JobSeed::new(JobId::new(), "fixture", json!({}), 0))
        .await;
    let stored: (i64, i64, i64, Option<i64>) = sqlx::query_as(
        "SELECT (SELECT count(*) FROM public.events),
                (SELECT count(*) FROM public.committed_events),
                (SELECT count(*) FROM public.job_queue_projection),
                position FROM public.committed_feed_anchor WHERE singleton",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(stored, (0, 0, 0, None), "enqueue result: {result:?}");
    let cqrs_es::persist::PersistenceError::ConnectionError(cause) = result.unwrap_err() else {
        panic!("expected a feed append error");
    };
    let error = cause.downcast_ref::<sqlx::Error>().unwrap();
    assert_eq!(
        error.as_database_error().unwrap().code().as_deref(),
        Some("55000")
    );
}

#[sqlx::test(migrations = false)]
async fn fenced_append_rolls_back_when_storage_skips_the_reference(pool: PgPool) {
    provision_committed_job_feed(&pool).await;
    sqlx::raw_sql(
        "CREATE FUNCTION skip_feed_reference() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN RETURN NULL; END;
         $$;
         CREATE TRIGGER skip_feed_reference BEFORE INSERT ON public.committed_events
             FOR EACH ROW EXECUTE FUNCTION skip_feed_reference();",
    )
    .execute(&pool)
    .await
    .unwrap();
    let reader = PostgresEventRepository { pool: pool.clone() };
    let head = reader.committed_head().await.unwrap();
    let result = sqlx::query(
        "SELECT public.append_committed_event(
            'Counter', 'fixture', 1, 'Incremented', '1', '{}'::jsonb, '{}'::jsonb
         )",
    )
    .execute(&pool)
    .await;
    let stored: (i64, i64, Option<i64>) = sqlx::query_as(
        "SELECT (SELECT count(*) FROM public.events),
                (SELECT count(*) FROM public.committed_events),
                (SELECT position FROM public.committed_feed_anchor WHERE singleton)",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(stored, (0, 0, None), "append result: {result:?}");
    let error = result.unwrap_err();
    assert_eq!(
        error.as_database_error().unwrap().code().as_deref(),
        Some("55000")
    );
    assert_eq!(reader.committed_head().await.unwrap(), head);
}

#[sqlx::test(migrations = false)]
async fn fenced_snapshot_insert_and_update_preserve_version_checks(pool: PgPool) {
    provision_committed_job_feed(&pool).await;
    let write = |sequence: i64, version: i64| {
        sqlx::query_scalar::<_, i64>("SELECT public.write_committed_snapshot($1, $2, $3, $4, $5)")
            .bind("Counter")
            .bind("fixture")
            .bind(sequence)
            .bind(version)
            .bind(json!({"sequence": sequence}))
    };
    let append = |sequence: i64| {
        sqlx::query(
            "SELECT public.append_committed_event(\
                'Counter', 'fixture', $1, 'Incremented', '1', '{}'::jsonb, '{}'::jsonb\
             )",
        )
        .bind(sequence)
    };

    let error = write(3, 1).fetch_one(&pool).await.unwrap_err();
    assert_eq!(
        error.as_database_error().unwrap().code().as_deref(),
        Some("22023")
    );

    let mut transaction = pool.begin().await.unwrap();
    for sequence in 1..=3 {
        append(sequence).execute(&mut *transaction).await.unwrap();
    }
    assert_eq!(write(3, 1).fetch_one(&mut *transaction).await.unwrap(), 1);
    transaction.commit().await.unwrap();

    let error = write(4, 2).fetch_one(&pool).await.unwrap_err();
    assert_eq!(
        error.as_database_error().unwrap().code().as_deref(),
        Some("22023")
    );
    assert_eq!(write(3, 3).fetch_one(&pool).await.unwrap(), 0);
    assert_eq!(write(2, 2).fetch_one(&pool).await.unwrap(), 0);

    for sequence in 4..=5 {
        append(sequence).execute(&pool).await.unwrap();
    }
    assert_eq!(write(5, 2).fetch_one(&pool).await.unwrap(), 1);
    let saved: (i64, i64, serde_json::Value) =
        sqlx::query_as("SELECT last_sequence, snapshot_version, payload FROM snapshots")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(saved, (5, 2, json!({"sequence": 5})));
}

#[sqlx::test(migrations = false)]
async fn ordinary_migrations_keep_active_append_private(pool: PgPool) {
    MIGRATOR.run(&pool).await.unwrap();
    let is_private: Option<bool> = sqlx::query_scalar(
        "SELECT routine.prosecdef AND NOT EXISTS (
             SELECT 1 FROM pg_catalog.aclexplode(COALESCE(
                 routine.proacl, pg_catalog.acldefault('f', routine.proowner)
             )) acl
             WHERE acl.grantee = 0 AND acl.privilege_type = 'EXECUTE'
         )
         FROM pg_catalog.pg_proc routine
         WHERE routine.oid = pg_catalog.to_regprocedure(
             'public.append_committed_event(text,text,bigint,text,text,jsonb,jsonb)'
         )",
    )
    .fetch_optional(&pool)
    .await
    .unwrap();
    assert_eq!(is_private, Some(true));
}

#[sqlx::test(migrations = false)]
async fn ordinary_migrations_install_only_a_private_feed_lock(pool: PgPool) {
    MIGRATOR.run(&pool).await.unwrap();
    let lock: (bool, String, bool) = sqlx::query_as(
        "SELECT routine.prosecdef, routine.proconfig[1], EXISTS (
             SELECT 1 FROM pg_catalog.aclexplode(COALESCE(
                 routine.proacl, pg_catalog.acldefault('f', routine.proowner)
             )) acl
             WHERE acl.grantee = 0 AND acl.privilege_type = 'EXECUTE'
         )
         FROM pg_catalog.pg_proc routine
         WHERE routine.oid = pg_catalog.to_regprocedure('public.lock_committed_feed()')",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(
        lock,
        (true, "search_path=pg_catalog, pg_temp".into(), false)
    );
    let markers: i64 = sqlx::query_scalar("SELECT count(*) FROM committed_feed_lifecycle")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(markers, 0);
}
