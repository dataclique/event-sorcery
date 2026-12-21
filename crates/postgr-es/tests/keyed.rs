//! PostgreSQL dispatch contention across independent runtimes.

#[cfg(test)]
mod tests {
    use serde::{Deserialize, Serialize};
    use sqlx::PgPool;

    use event_sorcery::{
        Dispatch, JobId, JobRuntime, JobStatus, KeyedJob, Never, PersistenceBackend,
    };
    use postgr_es::PostgresBackend;

    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct Report(JobId);

    impl KeyedJob for Report {
        const KIND: &'static str = "report";
        type Key = u64;
        type Request = u32;
        type Output = u64;
        type Error = Never;

        fn generate(_: &u64, _: &u32, _: JobId) -> Self {
            Self(JobId::new())
        }
    }

    #[sqlx::test(migrations = false)]
    async fn independent_runtimes_share_one_dispatch(pool: PgPool) {
        use Dispatch::{Created, Existing};

        let backend = PostgresBackend { pool };
        backend.bootstrap_persistence().await.unwrap();
        let left = JobRuntime::build(backend.clone()).await.unwrap();
        let right = JobRuntime::build(backend).await.unwrap();
        assert!(left.load::<Report>(&1).await.unwrap().is_none());
        assert!(right.load::<Report>(&1).await.unwrap().is_none());

        let (left_result, right_result) = tokio::join!(
            left.dispatch::<Report>(1, 10),
            right.dispatch::<Report>(1, 10)
        );

        let ((Created(winner), Existing(retry)) | (Existing(retry), Created(winner))) =
            (left_result.unwrap(), right_result.unwrap())
        else {
            panic!("expected exactly one committed job");
        };

        assert_eq!(winner.id, retry.id);
        assert_eq!(winner.payload, retry.payload);
        assert_eq!(retry.status, JobStatus::Pending);
    }
}
