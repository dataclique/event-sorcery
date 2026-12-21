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

    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct Measurement(serde_json::Value);

    impl KeyedJob for Measurement {
        const KIND: &'static str = "measurement";
        type Key = u64;
        type Request = serde_json::Value;
        type Output = ();
        type Error = Never;

        fn generate(_: &u64, request: &Self::Request, _: JobId) -> Self {
            Self(request.clone())
        }
    }

    #[sqlx::test(migrations = false)]
    async fn jsonb_numeric_normalization_cannot_reserve_an_unrecoverable_request(pool: PgPool) {
        use event_sorcery::DispatchError;

        let backend = PostgresBackend { pool: pool.clone() };
        backend.bootstrap_persistence().await.unwrap();
        let runtime = JobRuntime::build(backend).await.unwrap();
        let request = serde_json::json!({"samples": [1e18]});

        assert!(matches!(
            runtime.dispatch::<Measurement>(1, request).await,
            Err(DispatchError::LossyRequest)
        ));
        assert!(runtime.load::<Measurement>(&1).await.unwrap().is_none());
        let rows: i64 = sqlx::query_scalar("SELECT count(*) FROM job_queue_projection")
            .fetch_one(&pool)
            .await
            .unwrap();

        assert_eq!(rows, 0);
    }

    #[sqlx::test(migrations = false)]
    async fn finite_measurements_round_trip_through_json_text_and_jsonb(pool: PgPool) {
        use Dispatch::{Created, Existing};

        let backend = PostgresBackend { pool };
        backend.bootstrap_persistence().await.unwrap();
        let runtime = JobRuntime::build(backend).await.unwrap();
        let request = serde_json::json!([0.845_512_408_225_570_1_f64, f64::MIN_POSITIVE]);
        let Created(first) = runtime
            .dispatch::<Measurement>(1, request.clone())
            .await
            .unwrap()
        else {
            panic!("expected a new measurement");
        };

        let Existing(retry) = runtime
            .dispatch::<Measurement>(1, request.clone())
            .await
            .unwrap()
        else {
            panic!("expected the committed measurement");
        };

        assert_eq!(first.payload.0, request);
        assert_eq!(retry.id, first.id);
        assert_eq!(retry.payload, first.payload);
    }

    #[sqlx::test(migrations = false)]
    async fn different_kinds_recover_independently_under_the_same_key(pool: PgPool) {
        use Dispatch::Created;

        let backend = PostgresBackend { pool };
        backend.bootstrap_persistence().await.unwrap();
        let runtime = JobRuntime::build(backend).await.unwrap();
        let Created(first) = runtime.dispatch::<Report>(1, 10).await.unwrap() else {
            panic!("expected a new report");
        };

        let Created(second) = runtime
            .dispatch::<Measurement>(1, serde_json::json!(10))
            .await
            .unwrap()
        else {
            panic!("distinct kinds must reserve independently");
        };

        assert_ne!(second.id, first.id);
        assert_eq!(
            runtime.load::<Measurement>(&1).await.unwrap().unwrap().id,
            second.id
        );
        assert_eq!(
            runtime.load::<Report>(&1).await.unwrap().unwrap().id,
            first.id
        );
    }

    #[sqlx::test(migrations = false)]
    async fn independent_runtimes_share_one_dispatch(pool: PgPool) {
        use Dispatch::{Created, Existing};

        let backend = PostgresBackend { pool: pool.clone() };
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
        let counts: (i64, i64, i64) = sqlx::query_as(
            "SELECT (SELECT count(*) FROM events WHERE aggregate_type = 'job_key'), \
                    (SELECT count(*) FROM events WHERE aggregate_type = 'job'), \
                    (SELECT count(*) FROM job_queue_projection)",
        )
        .fetch_one(&pool)
        .await
        .unwrap();

        assert_eq!(counts, (1, 1, 1));
    }
}
