//! PostgreSQL dispatch contention across independent runtimes.

use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use std::time::Duration;
use tokio::time::timeout;

use event_sorcery::DispatchResult::{Created, Existing};
use event_sorcery::{
    DispatchError, DispatchStatus, Job, JobContext, JobFailure, JobId, JobOutcome, JobRuntime,
    JobStatus, Never,
};
use postgr_es::PostgresBackend;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Report(JobId);

impl Job for Report {
    const KIND: &'static str = "report";
    type Id = u64;
    type Input = ();
    type Output = u64;
    type Error = Never;

    fn perform(
        &self,
        _: &JobContext,
        _input: &Self::Input,
    ) -> impl Future<Output = Result<JobOutcome<Self::Output>, JobFailure<Never>>> + Send {
        std::future::ready(Ok(JobOutcome::Done(0)))
    }

    fn check(
        &self,
        _: &JobContext,
        _input: &Self::Input,
    ) -> impl Future<Output = Result<JobStatus<Self::Output>, JobFailure<Never>>> + Send {
        std::future::ready(Ok(JobStatus::NotStarted))
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Measurement(serde_json::Value);

impl Job for Measurement {
    const KIND: &'static str = "measurement";
    type Id = u64;
    type Input = ();
    type Output = ();
    type Error = Never;

    fn perform(
        &self,
        _: &JobContext,
        _input: &Self::Input,
    ) -> impl Future<Output = Result<JobOutcome<Self::Output>, JobFailure<Never>>> + Send {
        std::future::ready(Ok(JobOutcome::Done(())))
    }

    fn check(
        &self,
        _: &JobContext,
        _input: &Self::Input,
    ) -> impl Future<Output = Result<JobStatus<Self::Output>, JobFailure<Never>>> + Send {
        std::future::ready(Ok(JobStatus::NotStarted))
    }
}

async fn runtime(pool: PgPool) -> JobRuntime<PostgresBackend> {
    let backend = PostgresBackend::bootstrap(pool, &postgr_es::MIGRATOR)
        .await
        .unwrap();

    JobRuntime::build(backend).await.unwrap()
}

#[sqlx::test(migrations = false)]
async fn jsonb_numeric_normalization_rejects_an_unrecoverable_request(pool: PgPool) {
    let runtime = runtime(pool.clone()).await;
    let request = serde_json::json!({"samples": [1e18]});

    assert!(matches!(
        runtime.dispatch(1, Measurement(request)).await,
        Err(DispatchError::LossyPayload)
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
    let runtime = runtime(pool).await;
    let request = serde_json::json!([0.845_512_408_225_570_1_f64, f64::MIN_POSITIVE]);
    let Created(first) = runtime
        .dispatch(1, Measurement(request.clone()))
        .await
        .unwrap()
    else {
        panic!("expected a new measurement");
    };

    let Existing(retry) = runtime
        .dispatch(1, Measurement(request.clone()))
        .await
        .unwrap()
    else {
        panic!("expected the committed measurement");
    };

    assert_eq!(first.job.0, request);
    assert_eq!(retry.id, first.id);
    assert_eq!(retry.job, first.job);
}

#[sqlx::test(migrations = false)]
async fn different_kinds_recover_independently_under_the_same_id(pool: PgPool) {
    let runtime = runtime(pool).await;
    let Created(first) = runtime.dispatch(1, Report(JobId::new())).await.unwrap() else {
        panic!("expected a new report");
    };

    let Created(second) = runtime
        .dispatch(1, Measurement(serde_json::json!(10)))
        .await
        .unwrap()
    else {
        panic!("distinct kinds must dispatch independently");
    };

    assert_eq!((first.id, second.id), (1, 1));
    assert_ne!(
        JobId::for_job::<Report>(&first.id).unwrap(),
        JobId::for_job::<Measurement>(&second.id).unwrap()
    );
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
    let backend = PostgresBackend::bootstrap(pool.clone(), &postgr_es::MIGRATOR)
        .await
        .unwrap();

    let left = JobRuntime::build(backend.clone()).await.unwrap();
    let right = JobRuntime::build(backend).await.unwrap();
    assert!(left.load::<Report>(&1).await.unwrap().is_none());
    assert!(right.load::<Report>(&1).await.unwrap().is_none());

    let before: i64 = sqlx::query_scalar("SELECT count(*) FROM events")
        .fetch_one(&pool)
        .await
        .unwrap();

    // Allow both reads, but hold both inserts until they have observed an absent job.
    let mut gate = pool.begin().await.unwrap();
    sqlx::query("LOCK TABLE events IN SHARE MODE")
        .execute(&mut *gate)
        .await
        .unwrap();

    let unblock = async {
        loop {
            let writers: i64 = sqlx::query_scalar(
                "SELECT count(DISTINCT pid) FROM pg_locks
                 WHERE database = (SELECT oid FROM pg_database WHERE datname = current_database())
                   AND relation = 'events'::regclass AND mode = 'RowExclusiveLock' AND NOT granted",
            )
            .fetch_one(&mut *gate)
            .await
            .unwrap();

            if writers == 2 {
                break;
            }
            tokio::task::yield_now().await;
        }
        gate.rollback().await.unwrap();
    };

    let report = Report(JobId::new());
    let (left_result, right_result, ()) = Box::pin(timeout(Duration::from_secs(10), async {
        tokio::join!(
            left.dispatch(1, report.clone()),
            right.dispatch(1, report),
            unblock
        )
    }))
    .await
    .expect("both runtimes must contend for the same absent job and finish dispatch");

    let ((Created(winner), Existing(retry)) | (Existing(retry), Created(winner))) =
        (left_result.unwrap(), right_result.unwrap())
    else {
        panic!("expected exactly one committed job");
    };

    assert_eq!(winner.id, retry.id);
    assert_eq!(winner.job, retry.job);
    assert_eq!(retry.status, DispatchStatus::Pending);
    let counts: (i64, i64, i64) = sqlx::query_as(
        "SELECT (SELECT count(*) FROM events), \
                    (SELECT count(*) FROM events WHERE aggregate_type = 'job'), \
                    (SELECT count(*) FROM job_queue_projection)",
    )
    .fetch_one(&pool)
    .await
    .unwrap();

    assert_eq!(counts, (before + 1, 1, 1));
}
