//! Worker execution through the native PostgreSQL runtime.

use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use sqlx::postgres::PgPoolOptions;
use std::{cell::Cell, future::ready, time::Duration};
use tokio::{sync::mpsc, time::timeout};

use event_sorcery::{
    Clock, JobClaimResult, JobContext, JobFailure, JobId, JobOutcome, JobRuntime,
    JobSettlementResult, JobWorkerConfig, Label, PersistenceBackend, StandaloneJob,
    build_supervised_worker,
};
use postgr_es::PostgresBackend;

#[derive(Deserialize, Serialize)]
struct WorkerProbe {
    value: Cell<u32>,
}

impl StandaloneJob for WorkerProbe {
    type Input = mpsc::UnboundedSender<(JobId, u32)>;
    type Output = Cell<u32>;
    type Error = mpsc::error::SendError<(JobId, u32)>;

    const WORKER_NAME: &'static str = "postgres-worker-probe";
    const KIND: &'static str = "postgres-worker-probe";
    const TERMINAL_FAILURE_MSG: &'static str = "PostgreSQL worker probe failed";

    fn label(&self) -> Label {
        Label::new(Self::KIND)
    }

    fn perform(
        &self,
        context: &JobContext,
        input: &Self::Input,
    ) -> impl Future<Output = Result<JobOutcome<Self::Output>, JobFailure<Self::Error>>> + Send
    {
        let value = self.value.get();
        ready(match input.send((context.job_id(), value)) {
            Ok(()) => Ok(JobOutcome::Done(Cell::new(value))),
            Err(error) => Err(JobFailure::Terminal(error)),
        })
    }
}

#[sqlx::test(migrations = false)]
async fn native_worker_executes_and_durably_acknowledges_a_job(pool: PgPool) {
    let backend = PostgresBackend { pool: pool.clone() };
    backend.bootstrap_persistence().await.unwrap();
    let runtime = JobRuntime::build(backend).await.unwrap();
    let job_id = runtime
        .enqueue(WorkerProbe {
            value: Cell::new(7),
        })
        .await
        .unwrap();
    let job_key = job_id.to_string();
    let (sender, mut received) = mpsc::unbounded_channel::<(JobId, u32)>();

    let monitor = build_supervised_worker!(runtime, JobWorkerConfig::default(), Clock::system(), {
        WorkerProbe => sender
    });
    let stop_after_acknowledgement = async {
        loop {
            let status: String =
                sqlx::query_scalar("SELECT status FROM job_queue_projection WHERE view_id = $1")
                    .bind(&job_key)
                    .fetch_one(&pool)
                    .await
                    .unwrap();
            if status == "done" {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    };
    timeout(
        Duration::from_secs(5),
        monitor.run_with_signal(stop_after_acknowledgement),
    )
    .await
    .expect("native worker must durably acknowledge the job")
    .unwrap();

    assert_eq!(received.try_recv().unwrap(), (job_id, 7));
    assert_eq!(
        event_types(&pool, job_id).await.unwrap(),
        ["JobEnqueued", "JobClaimed", "JobSucceeded"]
    );
}

#[sqlx::test(migrations = false)]
async fn restarted_runtime_respects_durable_schedules_and_fences_stale_settlement(pool: PgPool) {
    let backend = PostgresBackend { pool: pool.clone() };
    backend.bootstrap_persistence().await.unwrap();
    let original = JobRuntime::build(backend).await.unwrap();
    let run_at = 1_700_000_000_000_i64;
    let lease_ms = 1_000;
    let job_id = JobId::new();
    original
        .enqueue_job_payload(
            job_id,
            WorkerProbe::KIND.to_owned(),
            serde_json::json!({"value": 7}),
            run_at,
        )
        .await
        .unwrap();
    let JobClaimResult::Claimed(first) = original
        .claim_job(job_id, "original", run_at, lease_ms, 10)
        .await
        .unwrap()
    else {
        panic!("expected initial claim");
    };
    let retry_at = run_at + 10_000;
    assert_eq!(
        original
            .retry_job(first.handle, retry_at, "transient".to_owned())
            .await
            .unwrap(),
        JobSettlementResult::Applied
    );
    drop(original);

    let restarted_pool = PgPoolOptions::new()
        .connect_with(pool.connect_options().as_ref().clone())
        .await
        .unwrap();
    let restarted_backend = PostgresBackend {
        pool: restarted_pool,
    };
    let restarted = JobRuntime::build(restarted_backend.clone()).await.unwrap();
    assert_eq!(
        restarted
            .poll_jobs(WorkerProbe::KIND, retry_at - 1, 10)
            .await
            .unwrap(),
        Vec::<String>::new()
    );
    assert_eq!(
        restarted
            .poll_jobs(WorkerProbe::KIND, retry_at, 10)
            .await
            .unwrap(),
        [job_id.to_string()]
    );
    let JobClaimResult::Claimed(retry) = restarted
        .claim_job(job_id, "retry", retry_at, lease_ms, 10)
        .await
        .unwrap()
    else {
        panic!("expected retry claim");
    };
    assert_eq!(retry.handle.attempt(), 1);
    let defer_until = retry_at + 10_000;
    assert_eq!(
        restarted
            .defer_job(retry.handle, defer_until)
            .await
            .unwrap(),
        JobSettlementResult::Applied
    );
    assert_eq!(
        restarted
            .poll_jobs(WorkerProbe::KIND, defer_until - 1, 10)
            .await
            .unwrap(),
        Vec::<String>::new()
    );
    let JobClaimResult::Claimed(stale) = restarted
        .claim_job(job_id, "deferred", defer_until, lease_ms, 10)
        .await
        .unwrap()
    else {
        panic!("expected deferred claim");
    };
    assert_eq!(stale.handle.attempt(), 1);

    let reclaimer = JobRuntime::build(restarted_backend.clone()).await.unwrap();
    assert_eq!(
        reclaimer
            .poll_jobs(WorkerProbe::KIND, defer_until + lease_ms, 10)
            .await
            .unwrap(),
        Vec::<String>::new()
    );
    let reclaim_at = defer_until + lease_ms + 1;
    let JobClaimResult::Claimed(current) = reclaimer
        .claim_job(job_id, "reclaimer", reclaim_at, lease_ms, 10)
        .await
        .unwrap()
    else {
        panic!("expected expired claim to be reclaimed");
    };
    assert_eq!(current.handle.attempt(), 1);
    assert_eq!(
        restarted.acknowledge_job(stale.handle).await.unwrap(),
        JobSettlementResult::Fenced
    );
    assert_eq!(
        reclaimer.acknowledge_job(current.handle).await.unwrap(),
        JobSettlementResult::Applied
    );

    let completed = JobRuntime::build(restarted_backend).await.unwrap();
    assert_eq!(
        completed
            .poll_jobs(WorkerProbe::KIND, reclaim_at + lease_ms + 1, 10)
            .await
            .unwrap(),
        Vec::<String>::new()
    );
    assert_eq!(
        event_types(&pool, job_id).await.unwrap(),
        [
            "JobEnqueued",
            "JobClaimed",
            "JobRetryScheduled",
            "JobClaimed",
            "JobRescheduled",
            "JobClaimed",
            "JobClaimed",
            "JobSucceeded"
        ]
    );
}

async fn event_types(pool: &PgPool, job_id: JobId) -> Result<Vec<String>, sqlx::Error> {
    sqlx::query_scalar(
        "SELECT event_type FROM events WHERE aggregate_type = 'job' AND aggregate_id = $1
         ORDER BY sequence",
    )
    .bind(job_id.to_string())
    .fetch_all(pool)
    .await
}
