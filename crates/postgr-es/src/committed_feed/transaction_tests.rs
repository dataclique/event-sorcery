//! Rollback, concurrent writers, reader isolation and cancellation.

use serde_json::json;
use sqlx::PgPool;
use sqlx::postgres::PgPoolOptions;
use std::num::NonZeroUsize;
use std::time::Duration;
use tokio::time::timeout;

use event_sorcery::{CommittedHead, CommittedReadError, HistoryFault, JobId, JobSeed};

use super::tests::{provision_committed_job_feed, wait_for_blocker};
use crate::{MIGRATOR, PostgresEventRepository};

#[sqlx::test(migrations = false)]
async fn definitive_commit_rejection_preserves_the_previous_feed_head(pool: PgPool) {
    MIGRATOR.run(&pool).await.unwrap();
    sqlx::raw_sql(
        r"
        INSERT INTO committed_feed_lifecycle (generation) VALUES (gen_random_uuid());
        INSERT INTO committed_feed_anchor (generation)
            SELECT generation FROM committed_feed_lifecycle;
        CREATE FUNCTION reject_feed_commit() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            RAISE check_violation USING MESSAGE = 'reject feed commit';
        END;
        $$;
        CREATE CONSTRAINT TRIGGER reject_feed_commit
        AFTER INSERT ON committed_events DEFERRABLE INITIALLY DEFERRED
        FOR EACH ROW EXECUTE FUNCTION reject_feed_commit();
        ",
    )
    .execute(&pool)
    .await
    .unwrap();
    let repository = PostgresEventRepository { pool: pool.clone() };
    let head = repository.committed_head().await.unwrap();
    let error = repository
        .enqueue(JobSeed::new(JobId::new(), "fixture", json!({}), 0))
        .await
        .unwrap_err();
    let cqrs_es::persist::PersistenceError::ConnectionError(source) = error else {
        panic!("expected a definitive database rejection: {error:?}");
    };
    let source = source.downcast_ref::<sqlx::Error>().unwrap();
    assert_eq!(
        source.as_database_error().unwrap().code().as_deref(),
        Some("23514")
    );
    assert_eq!(repository.committed_head().await.unwrap(), head);
    let counts: (i64, i64, i64) = sqlx::query_as(
        "SELECT (SELECT count(*) FROM events),
                (SELECT count(*) FROM committed_events),
                (SELECT count(*) FROM job_queue_projection)",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(counts, (0, 0, 0));
}

#[sqlx::test(migrations = false)]
async fn append_refuses_to_extend_an_anchor_with_missing_history(pool: PgPool) {
    MIGRATOR.run(&pool).await.unwrap();
    sqlx::raw_sql(
        "INSERT INTO committed_feed_lifecycle (generation) VALUES (gen_random_uuid());
         INSERT INTO committed_feed_anchor (generation, position)
             SELECT generation, 9 FROM committed_feed_lifecycle;",
    )
    .execute(&pool)
    .await
    .unwrap();

    let repository = PostgresEventRepository { pool: pool.clone() };
    let error = repository
        .enqueue(JobSeed::new(JobId::new(), "fixture", json!({}), 0))
        .await
        .unwrap_err();
    let cqrs_es::persist::PersistenceError::UnknownError(source) = error else {
        panic!("expected a typed history fault: {error:?}");
    };
    assert!(matches!(
        source.downcast_ref::<HistoryFault>(),
        Some(HistoryFault::MissingAnchor)
    ));
    let counts: (i64, i64, i64) = sqlx::query_as(
        "SELECT (SELECT count(*) FROM events),
                (SELECT count(*) FROM committed_events),
                (SELECT count(*) FROM job_queue_projection)",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(counts, (0, 0, 0));
}

#[sqlx::test(migrations = false)]
async fn exhausted_feed_position_rolls_back_the_next_enqueue(pool: PgPool) {
    MIGRATOR.run(&pool).await.unwrap();
    let repository = PostgresEventRepository { pool: pool.clone() };
    let existing = JobId::new();
    repository
        .enqueue(JobSeed::new(existing, "fixture", json!({}), 0))
        .await
        .unwrap();

    // A single reference at the storage ceiling is valid: positions may have gaps.
    sqlx::raw_sql(
        "INSERT INTO committed_feed_lifecycle (generation) VALUES (gen_random_uuid());
         INSERT INTO committed_events
             (generation, position, aggregate_type, aggregate_id, sequence)
             SELECT generation, 9223372036854775807, aggregate_type, aggregate_id, sequence
             FROM committed_feed_lifecycle CROSS JOIN events;
         INSERT INTO committed_feed_anchor (generation, position)
             SELECT generation, position FROM committed_events;",
    )
    .execute(&pool)
    .await
    .unwrap();
    let head = repository.committed_head().await.unwrap();
    let CommittedHead::At(position) = head else {
        panic!("expected a populated feed at the storage ceiling");
    };
    let (_, stored_position) = position.into_storage().unwrap();
    assert_eq!(stored_position, i64::MAX);

    let rejected = JobId::new();
    let error = repository
        .enqueue(JobSeed::new(rejected, "fixture", json!({}), 0))
        .await
        .unwrap_err();
    let cqrs_es::persist::PersistenceError::UnknownError(source) = error else {
        panic!("expected a typed position exhaustion error: {error:?}");
    };
    source
        .downcast_ref::<super::FeedPositionExhausted>()
        .unwrap();
    assert_eq!(repository.committed_head().await.unwrap(), head);
    let rows: (i64, i64, i64) = sqlx::query_as(
        "SELECT (SELECT count(*) FROM events),
                (SELECT count(*) FROM committed_events),
                (SELECT count(*) FROM job_queue_projection)",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(rows, (1, 1, 1));
}

#[sqlx::test(migrations = false)]
async fn concurrent_independent_enqueues_share_one_feed_fence(pool: PgPool) {
    provision_committed_job_feed(&pool).await;
    sqlx::raw_sql(
        r"
        CREATE FUNCTION slow_append() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            PERFORM pg_sleep(0.025);
            RETURN NULL;
        END;
        $$;
        CREATE TRIGGER slow_append AFTER INSERT ON committed_events
            FOR EACH ROW EXECUTE FUNCTION slow_append();
        ",
    )
    .execute(&pool)
    .await
    .unwrap();

    let mut writes = tokio::task::JoinSet::new();
    let mut expected = Vec::new();
    for _ in 0..8 {
        let (writer, _) = single_connection_writer(&pool).await;
        let job = JobId::new();
        expected.push(job.to_string());
        writes.spawn(async move {
            writer
                .enqueue(JobSeed::new(job, "burst", json!({}), 0))
                .await
        });
    }
    while let Some(result) = writes.join_next().await {
        result.unwrap().unwrap();
    }

    let reader = PostgresEventRepository { pool };
    let CommittedHead::At(head) = reader.committed_head().await.unwrap() else {
        panic!("missing committed jobs");
    };
    assert_eq!(head.into_storage().unwrap().1, 8);
    let mut actual: Vec<_> = reader
        .read_committed(None, head, NonZeroUsize::new(8).unwrap())
        .await
        .unwrap()
        .into_iter()
        .map(|reference| reference.stream.aggregate_id)
        .collect();
    expected.sort_unstable();
    actual.sort_unstable();
    assert_eq!(actual, expected);
}

#[sqlx::test(migrations = false)]
async fn reader_cannot_checkpoint_past_a_writer_paused_at_commit(pool: PgPool) {
    MIGRATOR.run(&pool).await.unwrap();
    sqlx::raw_sql(
        r"
        INSERT INTO committed_feed_lifecycle (generation) VALUES (gen_random_uuid());
        INSERT INTO committed_feed_anchor (generation)
            SELECT generation FROM committed_feed_lifecycle;
        CREATE FUNCTION pause_feed_commit() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            PERFORM pg_advisory_xact_lock(782342, 1);
            RETURN NULL;
        END;
        $$;
        CREATE CONSTRAINT TRIGGER pause_feed_commit
        AFTER INSERT ON committed_events DEFERRABLE INITIALLY DEFERRED
        FOR EACH ROW EXECUTE FUNCTION pause_feed_commit();
        ",
    )
    .execute(&pool)
    .await
    .unwrap();

    let mut gate = pool.begin().await.unwrap();
    sqlx::query("SELECT pg_advisory_xact_lock(782342, 1)")
        .execute(&mut *gate)
        .await
        .unwrap();
    let gate_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *gate)
        .await
        .unwrap();
    let (first_writer, first_pid) = single_connection_writer(&pool).await;
    let (second_writer, second_pid) = single_connection_writer(&pool).await;
    let reader = PostgresEventRepository { pool: pool.clone() };
    let empty = reader.committed_head().await.unwrap();
    let first = JobId::new();
    let second = JobId::new();
    let first_id = first.clone();
    let first_write = tokio::spawn(async move {
        first_writer
            .enqueue(JobSeed::new(first_id, "first", json!({}), 0))
            .await
    });
    wait_for_blocker(&pool, first_pid, gate_pid).await;
    let second_id = second.clone();
    let second_write = tokio::spawn(async move {
        second_writer
            .enqueue(JobSeed::new(second_id, "second", json!({}), 0))
            .await
    });
    wait_for_blocker(&pool, second_pid, first_pid).await;

    let head = timeout(Duration::from_secs(5), reader.committed_head())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(head, empty);
    gate.commit().await.unwrap();
    timeout(Duration::from_secs(5), first_write)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    timeout(Duration::from_secs(5), second_write)
        .await
        .unwrap()
        .unwrap()
        .expect("an unrelated writer should acquire a fresh fence without caller retry");
    let CommittedHead::At(second_head) = reader.committed_head().await.unwrap() else {
        panic!("expected a new boundary after the second write");
    };
    let first_page = reader
        .read_committed(None, second_head, NonZeroUsize::MIN)
        .await
        .unwrap();
    let first_head = first_page[0].position;
    let prefix = reader
        .read_committed(None, first_head, NonZeroUsize::new(2).unwrap())
        .await
        .unwrap();
    let suffix = reader
        .read_committed(Some(first_head), second_head, NonZeroUsize::MIN)
        .await
        .unwrap();
    assert_eq!(prefix.len(), 1);
    assert_eq!(suffix.len(), 1);
    assert_eq!(prefix[0].stream.aggregate_id, first.to_string());
    assert_eq!(suffix[0].stream.aggregate_id, second.to_string());

    // Inject loss of the live tail without touching the older boundary.
    let (generation, position) = second_head.into_storage().unwrap();
    let deleted = sqlx::query(
        "DELETE FROM committed_events WHERE generation = $1::text::uuid AND position = $2",
    )
    .bind(generation.to_string())
    .bind(position)
    .execute(&pool)
    .await
    .unwrap();
    assert_eq!(deleted.rows_affected(), 1);
    let error = reader
        .read_committed(Some(first_head), first_head, NonZeroUsize::MIN)
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        CommittedReadError::IncompleteHistory(HistoryFault::MissingAnchor)
    ));
}

#[sqlx::test(migrations = false)]
async fn cancelling_enqueue_before_commit_leaves_no_visible_feed_update(pool: PgPool) {
    MIGRATOR.run(&pool).await.unwrap();
    sqlx::raw_sql(
        "INSERT INTO committed_feed_lifecycle (generation) VALUES (gen_random_uuid());
         INSERT INTO committed_feed_anchor (generation)
             SELECT generation FROM committed_feed_lifecycle;",
    )
    .execute(&pool)
    .await
    .unwrap();
    let reader = PostgresEventRepository { pool: pool.clone() };
    let previous_head = reader.committed_head().await.unwrap();

    let mut gate = pool.begin().await.unwrap();
    sqlx::query("LOCK TABLE job_queue_projection IN SHARE MODE")
        .execute(&mut *gate)
        .await
        .unwrap();
    let gate_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *gate)
        .await
        .unwrap();
    let (writer, writer_pid) = single_connection_writer(&pool).await;
    let job = JobId::new();
    let cancelled = job.clone();
    let write = tokio::spawn(async move {
        writer
            .enqueue(JobSeed::new(cancelled, "cancelled", json!({}), 0))
            .await
    });
    wait_for_blocker(&pool, writer_pid, gate_pid).await;
    assert_eq!(reader.committed_head().await.unwrap(), previous_head);

    write.abort();
    assert!(write.await.unwrap_err().is_cancelled());
    gate.commit().await.unwrap();
    assert_eq!(reader.committed_head().await.unwrap(), previous_head);

    // The same identity can now be written, proving the cancelled transaction
    // did not leave an event, feed reference, or queue row behind.
    timeout(
        Duration::from_secs(5),
        reader.enqueue(JobSeed::new(job.clone(), "replacement", json!({}), 0)),
    )
    .await
    .unwrap()
    .unwrap();
    let CommittedHead::At(head) = reader.committed_head().await.unwrap() else {
        panic!("expected a committed replacement");
    };
    let page = reader
        .read_committed(None, head, NonZeroUsize::new(2).unwrap())
        .await
        .unwrap();
    let [reference] = page.as_slice() else {
        panic!("expected only the replacement reference");
    };
    assert_eq!(reference.stream.aggregate_id, job.to_string());
    let event = reader.load_committed(reference).await.unwrap();
    assert_eq!(event.payload["Enqueued"]["kind"], json!("replacement"));
}

async fn single_connection_writer(pool: &PgPool) -> (PostgresEventRepository, i32) {
    let pool = PgPoolOptions::new()
        .max_connections(1)
        .connect_with(pool.connect_options().as_ref().clone())
        .await
        .unwrap();
    let pid = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&pool)
        .await
        .unwrap();
    (PostgresEventRepository { pool }, pid)
}
