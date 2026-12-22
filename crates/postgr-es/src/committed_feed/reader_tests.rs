//! Feed boundaries, page continuity and envelope lookup.

use serde_json::json;
use sqlx::PgPool;
use std::num::NonZeroUsize;

use event_sorcery::{
    CommittedEventReader, CommittedHead, CommittedPosition, CommittedReadError, FeedGeneration,
    HistoryFault, JobId, JobSeed,
};

use crate::{MIGRATOR, PostgresEventRepository};

#[sqlx::test(migrations = false)]
async fn head_distinguishes_empty_generation_from_missing_anchor(pool: PgPool) {
    MIGRATOR.run(&pool).await.unwrap();
    let repository = PostgresEventRepository { pool: pool.clone() };
    let generation = "4647b956-0af1-47fd-89a0-6a17f81e3d4c";
    let error = repository.committed_head().await.unwrap_err();
    assert!(matches!(error, CommittedReadError::Inactive));

    // Seed storage directly to isolate the reader from writer activation.
    sqlx::query("INSERT INTO committed_feed_lifecycle (generation) VALUES ($1::text::uuid)")
        .bind(generation)
        .execute(&pool)
        .await
        .unwrap();
    let error = repository.committed_head().await.unwrap_err();
    assert!(matches!(
        error,
        CommittedReadError::IncompleteHistory(HistoryFault::MissingAnchor)
    ));

    sqlx::query("INSERT INTO committed_feed_anchor (generation) VALUES ($1::text::uuid)")
        .bind(generation)
        .execute(&pool)
        .await
        .unwrap();
    let empty_generation: FeedGeneration = serde_json::from_value(json!(generation)).unwrap();
    assert_eq!(
        repository.committed_head().await.unwrap(),
        CommittedHead::Empty {
            generation: empty_generation
        }
    );

    sqlx::query("UPDATE committed_feed_anchor SET position = 9")
        .execute(&pool)
        .await
        .unwrap();
    let error = repository.committed_head().await.unwrap_err();
    assert!(matches!(
        error,
        CommittedReadError::IncompleteHistory(HistoryFault::MissingAnchor)
    ));
}

#[sqlx::test(migrations = false)]
async fn head_uses_the_anchor_and_rejects_a_later_reference(pool: PgPool) {
    MIGRATOR.run(&pool).await.unwrap();
    let repository = PostgresEventRepository { pool: pool.clone() };
    let first = JobId::new();
    let second = JobId::new();
    for job in [first.clone(), second.clone()] {
        repository
            .enqueue(JobSeed::new(job, "fixture", json!({}), 0))
            .await
            .unwrap();
    }
    let generation = "4647b956-0af1-47fd-89a0-6a17f81e3d4c";
    sqlx::raw_sql(
        "INSERT INTO committed_feed_lifecycle (generation)
             VALUES ('4647b956-0af1-47fd-89a0-6a17f81e3d4c');
         INSERT INTO committed_feed_anchor (generation, position)
             SELECT generation, 9 FROM committed_feed_lifecycle;",
    )
    .execute(&pool)
    .await
    .unwrap();
    let insert_reference = "INSERT INTO committed_events
            (generation, position, predecessor, aggregate_type, aggregate_id, sequence)
        SELECT lifecycle.generation, $2, $3, events.aggregate_type, events.aggregate_id, events.sequence
        FROM events CROSS JOIN committed_feed_lifecycle lifecycle
        WHERE events.aggregate_id = $1";
    sqlx::query(insert_reference)
        .bind(first.to_string())
        .bind(9_i64)
        .bind(None::<i64>)
        .execute(&pool)
        .await
        .unwrap();
    let CommittedHead::At(cursor) = repository.committed_head().await.unwrap() else {
        panic!("expected a populated head");
    };
    assert_eq!(
        serde_json::to_value(cursor).unwrap(),
        json!({"generation": generation, "position": 9})
    );

    for other in [
        "00000000-0000-0000-0000-000000000000",
        "ffffffff-ffff-ffff-ffff-ffffffffffff",
    ] {
        let mut transaction = pool.begin().await.unwrap();
        sqlx::query(
            "INSERT INTO public.committed_events
                     (generation, position, aggregate_type, aggregate_id, sequence)
                     SELECT $1::text::uuid, 1, aggregate_type, aggregate_id, sequence
                     FROM public.events WHERE aggregate_id = $2",
        )
        .bind(other)
        .bind(second.to_string())
        .execute(&mut *transaction)
        .await
        .unwrap();
        assert!(matches!(
            super::read_head(&mut *transaction).await,
            Err(CommittedReadError::IncompleteHistory(
                HistoryFault::InvalidMetadata
            ))
        ));
        transaction.rollback().await.unwrap();
    }

    sqlx::query(insert_reference)
        .bind(second.to_string())
        .bind(15_i64)
        .bind(9_i64)
        .execute(&pool)
        .await
        .unwrap();
    let error = repository.committed_head().await.unwrap_err();
    assert!(matches!(
        error,
        CommittedReadError::IncompleteHistory(HistoryFault::InvalidMetadata)
    ));

    let limit = NonZeroUsize::MIN;
    let error = repository
        .read_committed(None, cursor, limit)
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        CommittedReadError::IncompleteHistory(HistoryFault::InvalidMetadata)
    ));

    sqlx::query("UPDATE committed_feed_anchor SET position = 15")
        .execute(&pool)
        .await
        .unwrap();
    let through = CommittedPosition::from_storage(generation.parse().unwrap(), 15).unwrap();
    let first_page = repository
        .read_committed(None, through, limit)
        .await
        .unwrap();
    let [reference] = first_page.as_slice() else {
        panic!("expected one first-page reference");
    };
    assert_eq!(reference.position, cursor);
    assert_eq!(reference.stream.aggregate_id, first.to_string());
    assert_eq!(reference.sequence, NonZeroUsize::MIN);
    let loaded = CommittedEventReader::load_committed(&repository, reference)
        .await
        .unwrap();
    assert_eq!(loaded.aggregate_id, first.to_string());
    assert_eq!(loaded.aggregate_type, reference.stream.aggregate_type);
    assert_eq!(loaded.sequence, 1);
    assert_eq!(loaded.payload["Enqueued"]["kind"], json!("fixture"));

    let mut changed = reference.clone();
    changed.stream.aggregate_id = second.to_string();
    let error = repository.load_committed(&changed).await.unwrap_err();
    assert!(
        matches!(error, CommittedReadError::IncompleteHistory(HistoryFault::ReferenceMismatch(position)) if position == cursor)
    );
    changed.position =
        CommittedPosition::from_storage("c5800eb4-795a-41ce-96bc-8fa5489c7a98".parse().unwrap(), 9)
            .unwrap();
    let error = repository.load_committed(&changed).await.unwrap_err();
    assert!(matches!(error, CommittedReadError::ForeignGeneration));
    let second_page = repository
        .read_committed(Some(cursor), through, limit)
        .await
        .unwrap();
    let [reference] = second_page.as_slice() else {
        panic!("expected one second-page reference");
    };
    assert_eq!(reference.position, through);
    assert_eq!(reference.stream.aggregate_id, second.to_string());
    assert_eq!(
        repository
            .read_committed(None, cursor, NonZeroUsize::new(3).unwrap())
            .await
            .unwrap(),
        first_page
    );

    verify_page_input_precedence(&repository, cursor, through, changed.position).await;

    // Model storage damage outside the supported write paths.
    sqlx::query(
        "ALTER TABLE committed_events
         DROP CONSTRAINT committed_events_aggregate_type_aggregate_id_sequence_fkey",
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query("DELETE FROM events WHERE aggregate_id = $1")
        .bind(first.to_string())
        .execute(&pool)
        .await
        .unwrap();
    let error = repository.load_committed(&first_page[0]).await.unwrap_err();
    assert!(
        matches!(error, CommittedReadError::IncompleteHistory(HistoryFault::MissingEnvelope(position)) if position == cursor)
    );

    sqlx::query("DELETE FROM committed_events WHERE position = 9")
        .execute(&pool)
        .await
        .unwrap();
    let error = repository.load_committed(&first_page[0]).await.unwrap_err();
    assert!(
        matches!(error, CommittedReadError::IncompleteHistory(HistoryFault::MissingReference(position)) if position == cursor)
    );
    let error = repository
        .read_committed(Some(cursor), through, limit)
        .await
        .unwrap_err();
    assert!(
        matches!(error, CommittedReadError::IncompleteHistory(HistoryFault::MissingBoundary(missing)) if missing == cursor)
    );
    let error = repository
        .read_committed(Some(cursor), cursor, limit)
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        CommittedReadError::IncompleteHistory(HistoryFault::MissingBoundary(missing))
            if missing == cursor
    ));
    let error = repository
        .read_committed(None, through, limit)
        .await
        .unwrap_err();
    assert!(
        matches!(error, CommittedReadError::IncompleteHistory(HistoryFault::BrokenPredecessor { expected: None, next }) if next == through)
    );
}

async fn verify_page_input_precedence(
    repository: &PostgresEventRepository,
    cursor: CommittedPosition,
    through: CommittedPosition,
    foreign: CommittedPosition,
) {
    let limit = NonZeroUsize::MIN;
    assert_eq!(
        repository
            .read_committed(Some(cursor), cursor, limit)
            .await
            .unwrap(),
        []
    );
    let error = repository
        .read_committed(Some(through), cursor, limit)
        .await
        .unwrap_err();
    assert!(matches!(error, CommittedReadError::InvalidRange));
    let (generation, _) = through.into_storage().unwrap();
    let beyond = CommittedPosition::from_storage(generation, 16).unwrap();
    let error = repository
        .read_committed(None, beyond, limit)
        .await
        .unwrap_err();
    assert!(matches!(error, CommittedReadError::InvalidRange));
    let error = repository
        .read_committed(Some(foreign), beyond, limit)
        .await
        .unwrap_err();
    assert!(matches!(error, CommittedReadError::ForeignGeneration));

    #[cfg(target_pointer_width = "64")]
    {
        let missing = CommittedPosition::from_storage(generation, 10).unwrap();
        let error = repository
            .read_committed(None, missing, NonZeroUsize::MAX)
            .await
            .unwrap_err();
        assert!(matches!(error, CommittedReadError::InvalidLimit));
    }
}

#[sqlx::test(migrations = false)]
async fn paging_rejects_missing_live_anchor_before_seeking(pool: PgPool) {
    MIGRATOR.run(&pool).await.unwrap();
    let generation = "4647b956-0af1-47fd-89a0-6a17f81e3d4c";
    sqlx::query("INSERT INTO committed_feed_lifecycle (generation) VALUES ($1::text::uuid)")
        .bind(generation)
        .execute(&pool)
        .await
        .unwrap();
    let through = CommittedPosition::from_storage(generation.parse().unwrap(), 1).unwrap();
    let repository = PostgresEventRepository { pool };
    let error = repository
        .read_committed(None, through, NonZeroUsize::MIN)
        .await
        .unwrap_err();
    assert!(
        matches!(
            error,
            CommittedReadError::IncompleteHistory(HistoryFault::MissingAnchor)
        ),
        "{error:?}"
    );
}

#[sqlx::test(migrations = false)]
async fn enqueue_advances_the_feed_only_when_the_queue_write_commits(pool: PgPool) {
    MIGRATOR.run(&pool).await.unwrap();
    sqlx::raw_sql(
        "INSERT INTO committed_feed_lifecycle (generation) VALUES (gen_random_uuid());
         INSERT INTO committed_feed_anchor (generation)
             SELECT generation FROM committed_feed_lifecycle;",
    )
    .execute(&pool)
    .await
    .unwrap();
    let repository = PostgresEventRepository { pool: pool.clone() };
    let job = JobId::new();
    repository
        .enqueue(JobSeed::new(job.clone(), "fixture", json!({}), 0))
        .await
        .unwrap();
    let CommittedHead::At(committed) = repository.committed_head().await.unwrap() else {
        panic!("successful enqueue must advance the committed head");
    };
    let page = repository
        .read_committed(None, committed, NonZeroUsize::MIN)
        .await
        .unwrap();
    assert_eq!(page.len(), 1);
    assert_eq!(page[0].stream.aggregate_id, job.to_string());

    sqlx::query("ALTER TABLE job_queue_projection ADD CHECK (kind <> 'rejected')")
        .execute(&pool)
        .await
        .unwrap();
    let rejected = JobId::new();
    let error = repository
        .enqueue(JobSeed::new(rejected.clone(), "rejected", json!({}), 0))
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        cqrs_es::persist::PersistenceError::ConnectionError(_)
    ));
    assert_eq!(
        repository.committed_head().await.unwrap(),
        CommittedHead::At(committed)
    );
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM events WHERE aggregate_id = $1")
        .bind(rejected.to_string())
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(count, 0);
}

#[sqlx::test(migrations = false)]
async fn genesis_replay_detects_missing_history_before_a_valid_resume_cursor(pool: PgPool) {
    MIGRATOR.run(&pool).await.unwrap();
    sqlx::raw_sql(
        "INSERT INTO committed_feed_lifecycle (generation) VALUES (gen_random_uuid());
         INSERT INTO committed_feed_anchor (generation)
             SELECT generation FROM committed_feed_lifecycle;",
    )
    .execute(&pool)
    .await
    .unwrap();
    let repository = PostgresEventRepository { pool: pool.clone() };
    for label in ["first", "checkpoint", "suffix"] {
        repository
            .enqueue(JobSeed::new(JobId::new(), label, json!({}), 0))
            .await
            .unwrap();
    }
    let CommittedHead::At(head) = repository.committed_head().await.unwrap() else {
        panic!("expected the boundary of three committed events");
    };
    let limit = NonZeroUsize::new(4).unwrap();
    let history = repository.read_committed(None, head, limit).await.unwrap();
    let [first, checkpoint, suffix] = history.as_slice() else {
        panic!("expected three references");
    };
    let (generation, position) = first.position.into_storage().unwrap();

    // Inject loss as the database owner, outside the supported writer path.
    let deleted = sqlx::query(
        "DELETE FROM committed_events WHERE generation = $1::text::uuid AND position = $2",
    )
    .bind(generation.to_string())
    .bind(position)
    .execute(&pool)
    .await
    .unwrap();
    assert_eq!(deleted.rows_affected(), 1);

    let reopened = PostgresEventRepository { pool };
    assert_eq!(
        reopened.committed_head().await.unwrap(),
        CommittedHead::At(head)
    );
    let page = reopened
        .read_committed(Some(checkpoint.position), head, limit)
        .await
        .unwrap();
    assert_eq!(page.as_slice(), std::slice::from_ref(suffix));
    let envelope = reopened.load_committed(suffix).await.unwrap();
    assert_eq!(envelope.payload["Enqueued"]["kind"], json!("suffix"));

    let error = reopened
        .read_committed(None, head, limit)
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        CommittedReadError::IncompleteHistory(HistoryFault::BrokenPredecessor {
            expected: None,
            next,
        }) if next == checkpoint.position
    ));
}
