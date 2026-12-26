//! SQLite implementation of the shared durable storage contract.

use cqrs_es::persist::SerializedEvent;
use sqlx::SqlitePool;

use event_sorcery::{
    ClaimDecision, ClaimOutcome, ClaimRead, JobId, JobKind, JobPollOrder, LeaseRenewal,
    PersistenceBackend,
};

use crate::job_queue::poll_due_jobs;
use crate::{SqliteJobError, claim_job, enqueue_job, renew_job};

/// SQLite backend for atomic native commands and durable job operations.
///
/// The application pool must use WAL, a busy timeout of at least 5 seconds, and full synchronous writes.
#[derive(Clone)]
pub struct SqliteBackend {
    pool: SqlitePool,
}

impl SqliteBackend {
    /// Applies `migrator` to `pool` and returns a ready SQLite backend.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteJobError`] if applying migrations fails.
    pub async fn bootstrap(
        pool: SqlitePool,
        migrator: &sqlx::migrate::Migrator,
    ) -> Result<Self, SqliteJobError> {
        migrator.run(&pool).await?;
        Ok(Self { pool })
    }

    /// Returns the underlying SQLite connection pool.
    #[must_use]
    pub const fn pool(&self) -> &SqlitePool {
        &self.pool
    }
}

impl PersistenceBackend for SqliteBackend {
    type Error = SqliteJobError;

    async fn poll_due_jobs(
        &self,
        kind: &JobKind,
        now_ms: i64,
        order: JobPollOrder<'_>,
        limit: i64,
    ) -> Result<Vec<JobId>, SqliteJobError> {
        poll_due_jobs(&self.pool, kind, now_ms, order, limit).await
    }

    async fn claim<Decide, Won>(
        &self,
        job_id: &str,
        decide: Decide,
    ) -> Result<ClaimOutcome<Won>, SqliteJobError>
    where
        Decide: FnOnce(Option<ClaimRead>) -> ClaimDecision<Won> + Send,
        Won: Send,
    {
        claim_job(&self.pool, job_id, decide).await
    }

    async fn renew(
        &self,
        job_id: &str,
        claim_seq: i64,
        new_lease_until_ms: i64,
    ) -> Result<LeaseRenewal, SqliteJobError> {
        renew_job(&self.pool, job_id, claim_seq, new_lease_until_ms).await
    }

    async fn enqueue(&self, event: SerializedEvent, payload: String) -> Result<(), SqliteJobError> {
        enqueue_job(&self.pool, event, payload).await
    }
}

#[cfg(test)]
mod tests {
    use event_sorcery::JobRuntime;

    use super::*;
    use crate::testing::create_test_pool;

    #[tokio::test]
    async fn unavailable_storage_is_not_an_empty_poll_or_a_lost_claim() {
        let backend = SqliteBackend {
            pool: create_test_pool().await.unwrap(),
        };

        backend.pool.close().await;

        let poll = backend
            .poll_due_jobs(&JobKind::new("index"), 5, JobPollOrder::Oldest, 1)
            .await;

        let claim = backend
            .claim::<_, ()>("job", |_| panic!("no claim was read"))
            .await;

        let renewal = backend.renew("job", 1, 10).await;

        assert!(matches!(
            poll,
            Err(SqliteJobError::Sql(sqlx::Error::PoolClosed))
        ));
        assert!(matches!(
            claim,
            Err(SqliteJobError::Sql(sqlx::Error::PoolClosed))
        ));
        assert!(matches!(
            renewal,
            Err(SqliteJobError::Sql(sqlx::Error::PoolClosed))
        ));
    }

    #[tokio::test]
    async fn by_id_polls_resume_after_the_last_job_even_when_due_times_tie() {
        use JobPollOrder::ById;

        let backend = SqliteBackend {
            pool: create_test_pool().await.unwrap(),
        };
        let runtime = JobRuntime::build(backend.clone()).await.unwrap();
        let kind = JobKind::new("index");
        let mut ids = [JobId::new(), JobId::new()];
        ids.sort_by_key(ToString::to_string);
        for id in ids.iter().rev() {
            runtime
                .enqueue_raw(id.clone(), kind.clone(), serde_json::json!({}), 5)
                .await
                .unwrap();
        }

        let first = backend
            .poll_due_jobs(&kind, 5, ById { after: None }, 1)
            .await
            .unwrap();
        assert_eq!(first, ids[..1]);

        let rest = backend
            .poll_due_jobs(
                &kind,
                5,
                ById {
                    after: first.first(),
                },
                2,
            )
            .await
            .unwrap();
        assert_eq!(rest, ids[1..]);
    }
}
