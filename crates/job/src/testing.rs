//! Test helpers for durable-job conformance and worker integration tests.

use std::future::Future;

use event_sorcery_core::{
    DispatchNotBuffered, MaterializedViewError, Reconcile, ReconcileError, Table,
};

use crate::job::{ErasedJob, JobState, WorkerId, plan_claim};
#[cfg(feature = "test-support")]
pub use crate::worker::{process_test_task, test_job_poller};
use crate::{ClaimDecision, ClaimRead, JobId, JobKind, WorkerName};

/// Runs the library claim planner for adapter conformance tests.
///
/// Times are Unix milliseconds for `now_ms` and a duration for `lease_ms`.
/// A winning decision carries its event sequence, not the private job state.
pub fn plan_test_claim(
    job_id: &JobId,
    read: Option<ClaimRead>,
    now_ms: i64,
    lease_ms: i64,
    max_claims: u32,
) -> ClaimDecision<i64> {
    use ClaimDecision::{Abandon, Claim, Skip};

    let worker = WorkerId::new(WorkerName::new("conformance"));
    match plan_claim(job_id, read, &worker, now_ms, lease_ms, max_claims, |_| {
        true
    }) {
        Claim {
            event,
            payload,
            lease_until_ms,
            won,
        } => Claim {
            event,
            payload,
            lease_until_ms,
            won: won.claim_seq,
        },
        Abandon { event, payload } => Abandon { event, payload },
        Skip => Skip,
    }
}

/// Failures from the job queue conformance helpers.
#[derive(Debug, thiserror::Error)]
pub enum RecoveredJobQueryError {
    /// Native startup could not recover or register the queue projection.
    #[error(transparent)]
    Reconcile(#[from] ReconcileError),
    /// Reading the recovered materialized view failed; the source retains the original error.
    #[error("reading the recovered job queue failed: {0}")]
    MaterializedView(#[source] Box<dyn std::error::Error + Send + Sync>),
    /// The recovered job state could not be serialized for an assertion.
    #[error(transparent)]
    Serialize(#[from] serde_json::Error),
}

impl From<MaterializedViewError<JobState>> for RecoveredJobQueryError {
    fn from(source: MaterializedViewError<JobState>) -> Self {
        Self::MaterializedView(Box::new(source))
    }
}

/// Recovers the canonical job queue and reads one row through the typed projection.
/// The serialized state is for adapter conformance assertions, not a public job model.
pub async fn recover_job_queue_row<Backend: Reconcile<Table>>(
    backend: &Backend,
    job_id: &JobId,
) -> Result<Option<serde_json::Value>, RecoveredJobQueryError> {
    let projection = backend.reconcile::<JobState>().await?;
    let state = projection.load(job_id).await?;

    Ok(state.map(serde_json::to_value).transpose()?)
}

struct EncodedTestJob {
    kind: JobKind,
    payload: serde_json::Value,
}

impl ErasedJob for EncodedTestJob {
    fn kind(&self) -> JobKind {
        self.kind.clone()
    }

    fn encode(&self) -> Result<serde_json::Value, serde_json::Error> {
        Ok(self.payload.clone())
    }
}

/// Stages a serialized job for a repository's atomic command-write tests.
pub fn buffer_pending_job(
    job_id: JobId,
    kind: &str,
    payload: serde_json::Value,
) -> Result<(), DispatchNotBuffered> {
    let job = EncodedTestJob {
        kind: JobKind::new(kind),
        payload,
    };
    let intent = crate::job::stage_intent(job_id, Box::new(job), None);
    event_sorcery_core::stage(intent)
}

/// Runs repository conformance tests in the same command scope as `Store::send`.
pub async fn with_pending_jobs<Execution: Future>(execution: Execution) -> Execution::Output {
    event_sorcery_core::with_scope(execution).await
}
