//! SQLite transactions for the durable job queue.

use cqrs_es::persist::SerializedEvent;
use sqlx::{SqliteConnection, SqlitePool};

use event_sorcery::{
    ClaimDecision, ClaimOutcome, ClaimRead, JOB_AGGREGATE_TYPE, JobId, JobKind, JobPollOrder,
    JobSettlementFoldError, LeaseRenewal, PreparedJobRenewal, plan_job_renewal,
};

use crate::{SqliteAggregateError, insert_serialized_events_batch};

/// Returns up to `limit` due job IDs for `kind` at `now_ms`.
pub(super) async fn poll_due_jobs(
    pool: &SqlitePool,
    kind: &JobKind,
    now_ms: i64,
    order: JobPollOrder<'_>,
    limit: i64,
) -> Result<Vec<JobId>, SqliteJobError> {
    use JobPollOrder::{ById, Oldest};

    if limit <= 0 {
        return Ok(vec![]);
    }

    let kind = kind.as_str();
    let rows = match order {
        Oldest => {
            sqlx::query_scalar::<_, String>(
                "SELECT view_id FROM job_queue_projection
                 WHERE kind = ?1
                   AND ((status = 'pending' AND run_at <= ?2)
                     OR (status = 'claimed' AND lease_until < ?2))
                 ORDER BY run_at ASC, view_id ASC
                 LIMIT ?3",
            )
            .bind(kind)
            .bind(now_ms)
            .bind(limit)
            .fetch_all(pool)
            .await?
        }
        ById { after: None } => {
            sqlx::query_scalar::<_, String>(
                "SELECT view_id FROM job_queue_projection
                 WHERE kind = ?1
                   AND ((status = 'pending' AND run_at <= ?2)
                     OR (status = 'claimed' AND lease_until < ?2))
                 ORDER BY view_id ASC
                 LIMIT ?3",
            )
            .bind(kind)
            .bind(now_ms)
            .bind(limit)
            .fetch_all(pool)
            .await?
        }
        ById {
            after: Some(cursor),
        } => {
            sqlx::query_scalar::<_, String>(
                "SELECT view_id FROM job_queue_projection
                 WHERE kind = ?1
                   AND view_id > ?2
                   AND ((status = 'pending' AND run_at <= ?3)
                     OR (status = 'claimed' AND lease_until < ?3))
                 ORDER BY view_id ASC
                 LIMIT ?4",
            )
            .bind(kind)
            .bind(cursor.to_string())
            .bind(now_ms)
            .bind(limit)
            .fetch_all(pool)
            .await?
        }
    };

    Ok(rows
        .into_iter()
        .filter_map(|view_id| JobId::from_stream_key(&view_id).ok())
        .collect())
}

/// Reads the queue row under a write lock and applies the caller's claim decision.
pub async fn claim_job<Decide, Won>(
    pool: &SqlitePool,
    job_id: &str,
    decide: Decide,
) -> Result<ClaimOutcome<Won>, SqliteJobError>
where
    Decide: FnOnce(Option<ClaimRead>) -> ClaimDecision<Won> + Send,
    Won: Send,
{
    immediate_transaction(pool, job_id, async move |connection| {
        let outcome = claim_job_in_transaction(connection, job_id, decide).await?;
        Ok(match outcome {
            ClaimOutcome::Won(won) => TransactionOutcome::Commit(ClaimOutcome::Won(won)),
            ClaimOutcome::Abandoned => TransactionOutcome::Commit(ClaimOutcome::Abandoned),
            ClaimOutcome::Contended => TransactionOutcome::Rollback(ClaimOutcome::Contended),
            ClaimOutcome::Skip => TransactionOutcome::Rollback(ClaimOutcome::Skip),
        })
    })
    .await
}

/// Extends the lease in epoch milliseconds for the current claim, recording an event.
pub async fn renew_job(
    pool: &SqlitePool,
    job_id: &str,
    claim_seq: i64,
    new_lease_until_ms: i64,
) -> Result<LeaseRenewal, SqliteJobError> {
    immediate_transaction(pool, job_id, async move |connection| {
        let Some(checkpoint) = read_job_projection_for_claim(connection, job_id).await? else {
            return Ok(TransactionOutcome::Rollback(LeaseRenewal::Lost));
        };

        let held = sqlx::query_file_scalar!(
            "src/renewal_fence.sql",
            job_id,
            claim_seq,
            checkpoint.version
        )
        .fetch_one(&mut *connection)
        .await?;

        if !held {
            return Ok(TransactionOutcome::Rollback(LeaseRenewal::Lost));
        }

        let Some(PreparedJobRenewal { event, payload }) = plan_job_renewal(
            &event_sorcery::JobId::from_stream_key(job_id)?,
            &checkpoint,
            new_lease_until_ms,
        )?
        else {
            return Ok(TransactionOutcome::Rollback(LeaseRenewal::Held));
        };

        let Some(version) = append_job_event(connection, &event).await? else {
            return Err(SqliteJobError::InvalidClaimEvent);
        };

        write_job_projection(
            connection,
            job_id,
            version,
            &payload,
            Some(new_lease_until_ms),
        )
        .await?;

        Ok(TransactionOutcome::Commit(LeaseRenewal::Held))
    })
    .await
}

/// Appends a standalone enqueue event and seeds its queue row atomically.
pub async fn enqueue_job(
    pool: &SqlitePool,
    event: SerializedEvent,
    payload: String,
) -> Result<(), SqliteJobError> {
    let job_id = event.aggregate_id.clone();
    let mut transaction = pool.begin().await?;

    let seeded = match append_job_event(&mut transaction, &event).await? {
        Some(version) => seed_job_projection(&mut transaction, &job_id, version, &payload)
            .await
            .map_err(SqliteJobError::from),
        None => Err(SqliteJobError::DuplicateEnqueue { job_id }),
    };

    match seeded {
        Ok(()) => {
            transaction.commit().await?;
            Ok(())
        }
        Err(error) => {
            transaction.rollback().await?;
            Err(error)
        }
    }
}

/// Backend-native error for the SQLite job store.
#[derive(Debug, thiserror::Error)]
pub enum SqliteJobError {
    /// The claim decision did not target the next event of the locked job row.
    #[error("claim event must target the next sequence of the locked job stream")]
    InvalidClaimEvent,
    /// The locked queue payload could not be folded into a renewal.
    #[error(transparent)]
    Renewal(#[from] JobSettlementFoldError),
    /// A queue write did not persist the derived row.
    #[error("job projection write must affect exactly one row")]
    ProjectionCount,
    /// A direct SQL statement failed.
    #[error("job store SQL error")]
    Sql(#[from] sqlx::Error),
    /// Applying SQLite migrations failed.
    #[error("SQLite migration error")]
    Migration(#[from] sqlx::migrate::MigrateError),
    /// A compare-and-swap event append failed (other than a conflict, which is
    /// reported as [`ClaimOutcome::Contended`]).
    #[error("job event append failed")]
    Append(#[from] SqliteAggregateError),
    /// A sequence value exceeded the storable range.
    #[error("job sequence out of range")]
    Sequence(#[from] std::num::TryFromIntError),
    /// A standalone enqueue hit an existing stream for
    /// its `view_id` -- the caller reused a job id (a freshly minted id never
    /// collides).
    #[error("duplicate enqueue: job id {job_id} already has an event stream")]
    DuplicateEnqueue {
        /// The reused job id.
        job_id: String,
    },
}

enum TransactionOutcome<Output> {
    Commit(Output),
    Rollback(Output),
}

async fn immediate_transaction<Output, Operation>(
    pool: &SqlitePool,
    job_id: &str,
    operation: Operation,
) -> Result<Output, SqliteJobError>
where
    Operation:
        AsyncFnOnce(&mut SqliteConnection) -> Result<TransactionOutcome<Output>, SqliteJobError>,
{
    let mut transaction = pool.begin_with("BEGIN IMMEDIATE").await?;
    let outcome = operation(&mut transaction).await;

    match outcome {
        Ok(TransactionOutcome::Commit(output)) => {
            transaction.commit().await?;
            Ok(output)
        }
        Ok(TransactionOutcome::Rollback(output)) => {
            transaction.rollback().await?;
            Ok(output)
        }
        Err(claim_error) => {
            if let Err(error) = transaction.rollback().await {
                tracing::warn!(?error, job_id, "job claim rollback failed");
            }
            Err(claim_error)
        }
    }
}

async fn claim_job_in_transaction<Decide, Won>(
    connection: &mut SqliteConnection,
    job_id: &str,
    decide: Decide,
) -> Result<ClaimOutcome<Won>, SqliteJobError>
where
    Decide: FnOnce(Option<ClaimRead>) -> ClaimDecision<Won>,
{
    let read = read_job_projection_for_claim(connection, job_id).await?;
    let version = read.as_ref().map(|row| row.version);
    let decision = decide(read);
    let event = match &decision {
        ClaimDecision::Skip => return Ok(ClaimOutcome::Skip),
        ClaimDecision::Claim { event, .. } | ClaimDecision::Abandon { event, .. } => event,
    };
    let event_sequence = i64::try_from(event.sequence)?;
    if event.aggregate_type != JOB_AGGREGATE_TYPE
        || event.aggregate_id != job_id
        || version.and_then(|version| version.checked_add(1)) != Some(event_sequence)
    {
        return Err(SqliteJobError::InvalidClaimEvent);
    }

    match decision {
        ClaimDecision::Skip => Ok(ClaimOutcome::Skip),
        ClaimDecision::Claim {
            event,
            payload,
            lease_until_ms,
            won,
        } => match append_job_event(connection, &event).await? {
            Some(version) => {
                write_job_projection(connection, job_id, version, &payload, Some(lease_until_ms))
                    .await?;
                Ok(ClaimOutcome::Won(won))
            }
            None => Ok(ClaimOutcome::Contended),
        },
        ClaimDecision::Abandon { event, payload } => {
            match append_job_event(connection, &event).await? {
                Some(version) => {
                    write_job_projection(connection, job_id, version, &payload, None).await?;
                    Ok(ClaimOutcome::Abandoned)
                }
                None => Ok(ClaimOutcome::Contended),
            }
        }
    }
}

async fn append_job_event(
    connection: &mut SqliteConnection,
    event: &SerializedEvent,
) -> Result<Option<i64>, SqliteJobError> {
    match insert_serialized_events_batch(connection, "events", std::slice::from_ref(event)).await {
        Ok(()) => Ok(Some(i64::try_from(event.sequence)?)),
        Err(SqliteAggregateError::OptimisticLock) => Ok(None),
        Err(other) => Err(SqliteJobError::Append(other)),
    }
}

async fn read_job_projection_for_claim(
    connection: &mut SqliteConnection,
    job_id: &str,
) -> Result<Option<ClaimRead>, SqliteJobError> {
    Ok(sqlx::query_as!(
        ClaimRead,
        r#"
        SELECT version,
               payload,
               lease_until AS "lease_until_ms"
        FROM job_queue_projection
        WHERE view_id = ?1
        "#,
        job_id,
    )
    .fetch_optional(connection)
    .await?)
}

/// Inserts a new queue row without replacing an existing job projection.
pub(crate) async fn seed_job_projection(
    connection: &mut SqliteConnection,
    job_id: &str,
    version: i64,
    payload: &str,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO job_queue_projection (view_id, version, payload, lease_until)
         VALUES (?1, ?2, ?3, NULL)",
    )
    .bind(job_id)
    .bind(version)
    .bind(payload)
    .execute(connection)
    .await?;
    Ok(())
}

async fn write_job_projection(
    connection: &mut SqliteConnection,
    job_id: &str,
    version: i64,
    payload: &str,
    lease_until_ms: Option<i64>,
) -> Result<(), SqliteJobError> {
    let updated = sqlx::query!(
        r#"
        INSERT INTO job_queue_projection (
            view_id,
            version,
            payload,
            lease_until
        )
        VALUES (?1, ?2, ?3, ?4)
        ON CONFLICT(view_id) DO UPDATE SET
            version = excluded.version,
            payload = excluded.payload,
            lease_until = excluded.lease_until
        "#,
        job_id,
        version,
        payload,
        lease_until_ms,
    )
    .execute(connection)
    .await?;

    if updated.rows_affected() != 1 {
        return Err(SqliteJobError::ProjectionCount);
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use std::future::pending;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;
    use tokio::sync::Notify;

    use event_sorcery::{
        JobClaimResult, JobId, JobKind, JobLeaseResult, JobRuntime, WorkerName, pending_job,
    };

    use super::{
        ClaimDecision, SqliteJobError, TransactionOutcome, claim_job, enqueue_job,
        immediate_transaction,
    };
    use crate::testing::create_test_pool;

    #[tokio::test]
    async fn polling_includes_due_jobs_but_excludes_live_leases_and_other_kinds() {
        use event_sorcery::JobPollOrder::Oldest;

        let pool = create_test_pool().await.unwrap();
        let runtime = JobRuntime::build(
            crate::SqliteBackend::bootstrap(pool.clone(), &crate::MIGRATOR)
                .await
                .unwrap(),
        )
        .await
        .unwrap();

        let id = JobId::new();
        let kind = JobKind::new("mail");
        runtime
            .enqueue_raw(id.clone(), kind.clone(), serde_json::json!({}), 100)
            .await
            .unwrap();

        let due = |now| super::poll_due_jobs(&pool, &kind, now, Oldest, 1);
        assert_eq!(due(99).await.unwrap(), Vec::<JobId>::new());
        assert_eq!(due(100).await.unwrap(), std::slice::from_ref(&id));
        assert_eq!(
            super::poll_due_jobs(&pool, &JobKind::new("other"), 100, Oldest, 1)
                .await
                .unwrap(),
            Vec::<JobId>::new()
        );

        let result = runtime
            .claim_job(id.clone(), WorkerName::new("mail"), 100, 50, 3)
            .await
            .unwrap();
        assert!(matches!(result, JobClaimResult::Claimed(_)));
        assert_eq!(due(150).await.unwrap(), Vec::<JobId>::new());
        assert_eq!(due(151).await.unwrap(), [id]);
    }

    #[tokio::test]
    async fn nonpositive_poll_limits_do_not_acquire_a_connection() {
        use event_sorcery::JobPollOrder::Oldest;

        let pool = create_test_pool().await.unwrap();
        let kind = JobKind::new("mail");
        pool.close().await;
        for limit in [-1, 0] {
            assert_eq!(
                super::poll_due_jobs(&pool, &kind, 0, Oldest, limit)
                    .await
                    .unwrap(),
                Vec::<JobId>::new()
            );
        }

        assert!(matches!(
            super::poll_due_jobs(&pool, &kind, 0, Oldest, 1).await,
            Err(SqliteJobError::Sql(sqlx::Error::PoolClosed))
        ));
    }

    #[tokio::test]
    async fn renewal_fence_work_does_not_grow_with_heartbeat_count() {
        let pool = create_test_pool().await.unwrap();

        let runtime = JobRuntime::build(
            crate::SqliteBackend::bootstrap(pool.clone(), &crate::MIGRATOR)
                .await
                .unwrap(),
        )
        .await
        .unwrap();

        let job_id = JobId::new();

        runtime
            .enqueue_raw(
                job_id.clone(),
                JobKind::new("fixture"),
                serde_json::json!({}),
                1_000,
            )
            .await
            .unwrap();

        let JobClaimResult::Claimed(claim) = runtime
            .claim_job(job_id.clone(), WorkerName::new("worker"), 1_000, 30_000, 10)
            .await
            .unwrap()
        else {
            panic!("expected a live claim");
        };

        assert_eq!(
            runtime.renew_job(&claim.handle, 40_000).await.unwrap(),
            JobLeaseResult::Held
        );

        let baseline = fence_vm_steps(&pool, job_id.clone(), 3).await;

        for deadline in 40_001..40_129 {
            assert_eq!(
                runtime.renew_job(&claim.handle, deadline).await.unwrap(),
                JobLeaseResult::Held
            );
        }

        let after = fence_vm_steps(&pool, job_id, 131).await;

        assert!(
            after <= baseline + 16,
            "renewal fencing grew from {baseline} to {after} VM steps"
        );
    }

    async fn fence_vm_steps(pool: &sqlx::SqlitePool, job_id: JobId, version: i64) -> usize {
        let mut connection = pool.acquire().await.unwrap();
        let steps = Arc::new(AtomicUsize::new(0));
        let count = Arc::clone(&steps);

        connection
            .lock_handle()
            .await
            .unwrap()
            .set_progress_handler(1, move || {
                count.fetch_add(1, Ordering::Relaxed);
                true
            });

        let key = job_id.to_string();

        let held = sqlx::query_file_scalar!("src/renewal_fence.sql", key, 2_i64, version)
            .fetch_one(&mut *connection)
            .await
            .unwrap();

        connection
            .lock_handle()
            .await
            .unwrap()
            .remove_progress_handler();

        assert!(held);

        steps.load(Ordering::Relaxed)
    }

    #[tokio::test]
    async fn enqueue_preserves_an_existing_queue_row_without_a_job_stream() {
        let pool = create_test_pool().await.unwrap();
        let job_id = JobId::new();
        let id = job_id.to_string();
        let existing = pending_job(
            job_id.clone(),
            "fixture",
            serde_json::json!({"value": "existing"}),
            0,
        )
        .queue_payload()
        .unwrap();
        sqlx::query(
            "INSERT INTO job_queue_projection (view_id, version, payload)
             VALUES (?, 1, ?)",
        )
        .bind(&id)
        .bind(&existing)
        .execute(&pool)
        .await
        .unwrap();
        let replacement = pending_job(job_id, "fixture", serde_json::json!({"value": "new"}), 0);

        let error = enqueue_job(
            &pool,
            replacement.event().unwrap(),
            replacement.queue_payload().unwrap(),
        )
        .await
        .unwrap_err();

        let SqliteJobError::Sql(sqlx::Error::Database(source)) = error else {
            panic!("expected queue identity conflict, got {error:?}");
        };
        assert!(source.is_unique_violation());
        let stored: (i64, String) =
            sqlx::query_as("SELECT version, payload FROM job_queue_projection WHERE view_id = ?")
                .bind(&id)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(stored, (1, existing));
        let events: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM events WHERE aggregate_id = ?")
            .bind(&id)
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(events, 0);
    }

    #[tokio::test]
    async fn claim_decisions_cannot_append_to_a_different_job_or_skip_versions() {
        let pool = create_test_pool().await.unwrap();
        let target = JobId::new();
        let other = JobId::new();
        let seed = pending_job(target.clone(), "fixture", serde_json::json!({}), 0);
        let initial_event = seed.event().unwrap();
        let initial_payload = seed.queue_payload().unwrap();
        enqueue_job(&pool, initial_event.clone(), initial_payload.clone())
            .await
            .unwrap();
        let target_id = target.to_string();
        for (aggregate_type, aggregate_id, sequence) in [
            (initial_event.aggregate_type.clone(), other.to_string(), 2),
            ("other".to_owned(), target_id.clone(), 2),
            (initial_event.aggregate_type.clone(), target_id.clone(), 3),
        ] {
            let event = cqrs_es::persist::SerializedEvent {
                aggregate_type,
                aggregate_id,
                sequence,
                ..initial_event.clone()
            };
            let result = claim_job::<_, ()>(&pool, &target_id, |_| ClaimDecision::Abandon {
                event,
                payload: initial_payload.clone(),
            })
            .await;
            assert!(
                matches!(result, Err(SqliteJobError::InvalidClaimEvent)),
                "invalid claim event must be refused"
            );
            let events: Vec<(String, String, i64)> =
                sqlx::query_as("SELECT aggregate_type, aggregate_id, sequence FROM events")
                    .fetch_all(&pool)
                    .await
                    .unwrap();
            assert_eq!(
                events,
                [(initial_event.aggregate_type.clone(), target_id.clone(), 1)]
            );
            let queue: (i64, String, Option<i64>) = sqlx::query_as(
                "SELECT version, payload, lease_until FROM job_queue_projection WHERE view_id = ?",
            )
            .bind(&target_id)
            .fetch_one(&pool)
            .await
            .unwrap();
            assert_eq!(queue, (1, initial_payload.clone(), None));
        }
    }

    #[tokio::test]
    async fn cancelled_immediate_transaction_does_not_poison_the_pooled_connection() {
        let pool = create_test_pool().await.unwrap();
        let operation_started = Arc::new(Notify::new());
        let task_pool = pool.clone();
        let task_started = Arc::clone(&operation_started);

        let claim = tokio::spawn(async move {
            immediate_transaction(&task_pool, "cancelled-job", async move |_connection| {
                task_started.notify_one();
                pending::<Result<TransactionOutcome<()>, SqliteJobError>>().await
            })
            .await
        });

        tokio::time::timeout(Duration::from_secs(1), operation_started.notified())
            .await
            .expect("claim entered its transaction");
        claim.abort();
        assert!(claim.await.expect_err("claim was cancelled").is_cancelled());

        let mut connection = pool.acquire().await.expect("reacquire connection");
        sqlx::query("BEGIN IMMEDIATE")
            .execute(&mut *connection)
            .await
            .expect("cancelled transaction was rolled back before pool reuse");
        sqlx::query("ROLLBACK")
            .execute(&mut *connection)
            .await
            .expect("close verification transaction");
    }

    #[tokio::test]
    async fn rollback_failure_is_returned_to_the_caller() {
        let pool = create_test_pool().await.unwrap();

        let result = immediate_transaction(&pool, "rollback-failure", async |connection| {
            sqlx::query("ROLLBACK").execute(connection).await?;

            Ok(TransactionOutcome::Rollback(()))
        })
        .await;

        assert!(matches!(result, Err(SqliteJobError::Sql(_))));
    }
}
