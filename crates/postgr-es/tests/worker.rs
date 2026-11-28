//! Worker execution through the native PostgreSQL runtime.

use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use std::{cell::Cell, future::ready, time::Duration};
use tokio::{sync::mpsc, time::timeout};

use event_sorcery::{
    Clock, JobContext, JobFailure, JobId, JobOutcome, JobRuntime, JobWorkerConfig, Label,
    PersistenceBackend, StandaloneJob, build_supervised_worker,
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
    let events: Vec<String> = sqlx::query_scalar(
        "SELECT event_type FROM events WHERE aggregate_type = 'job' AND aggregate_id = $1
         ORDER BY sequence",
    )
    .bind(&job_key)
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(events, ["JobEnqueued", "JobClaimed", "JobSucceeded"]);
}
