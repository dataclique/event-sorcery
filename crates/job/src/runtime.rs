//! Durable job submission and the language-neutral claim and settlement API.

use apalis_core::error::BoxDynError;
use chrono::DateTime;
use std::sync::Arc;
use tokio::time::Instant;

use event_sorcery_core::{
    MaterializedViewError, Never, ReconcileError, SendError, Store, StoreBuilder,
};

use crate::delivery::Recipients;
use crate::job::{
    ClaimId, DeadReason, EnqueueRequest, FailureDetail, Job, JobId, JobKind, JobStoreError, Route,
    WorkerId, WorkerName, enqueue_request, enqueued_event, pending_job_payload, plan_claim,
};
use crate::lifecycle::{JobCommand, JobState};
use crate::worker::acknowledgement::{
    SETTLEMENT_TIMEOUT, SettlementDeadlineElapsed, SettlementTimeoutOutOfRange, SettlementVerdict,
    report_fenced_settlement, settled_outcome, settlement_attempt,
};
use crate::{ClaimOutcome, JobPollOrder, LeaseRenewal, PersistenceBackend};

/// The durable-jobs runtime over one [`PersistenceBackend`].
///
/// Workers share the job store and the recovered queue projection across job types.
pub struct JobRuntime<Backend: PersistenceBackend> {
    pub(crate) backend: Backend,
    pub(crate) jobs: Arc<Store<JobState, Backend>>,
    pub(crate) recipients: Arc<Recipients>,
}

impl<Backend: PersistenceBackend> JobRuntime<Backend> {
    /// Opens the job store and recovers its queue projection on an already-migrated backend.
    /// The caller owns migrations.
    pub async fn build(backend: Backend) -> Result<Self, ReconcileError> {
        let (jobs, _queue) = StoreBuilder::<JobState, _>::with_backend(backend.clone())
            .build()
            .await?;

        Ok(Self {
            backend,
            jobs,
            recipients: Arc::default(),
        })
    }
}

/// A won claim capability used by a worker adapter to renew or settle execution.
///
/// Its fields are intentionally private and the capability is deliberately not
/// serializable: accepting caller-produced claim state would allow attempts to
/// forge its fencing identity. Foreign bindings must retain it in trusted
/// process memory and expose only a binding-owned opaque token. The claim id
/// and event sequence remain the event-sourced fencing identity.
#[derive(Debug, Clone)]
pub struct JobClaimHandle {
    pub(super) route: Option<Route>,
    pub(super) job_id: JobId,
    pub(super) claim_seq: i64,
    pub(crate) claim_id: ClaimId,
    pub(super) lease_until_ms: i64,
    pub(super) attempt: u32,
}

impl JobClaimHandle {
    /// Stable identity of the claimed job.
    #[must_use]
    pub fn job_id(&self) -> JobId {
        self.job_id.clone()
    }

    /// Whether this claim was recorded later in the same job stream.
    #[must_use]
    pub fn supersedes(&self, other: &Self) -> bool {
        self.job_id == other.job_id && self.claim_seq > other.claim_seq
    }

    /// Recorded failures before this execution.
    #[must_use]
    pub fn attempt(&self) -> u32 {
        self.attempt
    }

    /// Whether no earlier execution could have reached an external system.
    #[must_use]
    pub fn is_first_execution(&self) -> bool {
        const FIRST_CLAIM_SEQUENCE: i64 = 2;
        self.claim_seq == FIRST_CLAIM_SEQUENCE
    }
}

/// A claimed job's one-shot handle and application-owned JSON payload.
#[derive(Debug)]
pub struct ClaimedJob {
    /// Opaque fencing identity consumed by settlement.
    pub handle: JobClaimHandle,
    /// Stored application payload. The engine does not interpret its shape.
    pub payload: serde_json::Value,
}

/// Result of attempting to claim one queue candidate.
#[derive(Debug)]
pub enum JobClaimResult {
    /// The caller owns this execution until its lease is lost or it settles.
    Claimed(ClaimedJob),
    /// The retained event stream was dead-lettered after exhausting its claim budget.
    Abandoned,
    /// Another worker won the compare-and-swap append.
    Contended,
    /// The candidate no longer exists or is no longer runnable.
    Skipped,
}

/// Result of requesting a durable lease extension.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JobLeaseResult {
    /// The existing claim still owns the job.
    Held,
    /// A re-claimer or settlement advanced the queue projection.
    Lost,
}

/// Result of recording a fenced job outcome.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JobSettlementResult {
    /// The event-sourced job aggregate accepted and persisted the outcome.
    Applied,
    /// A newer claim owns the job, so no outcome event was persisted.
    Fenced,
}

impl<Backend: PersistenceBackend> Clone for JobRuntime<Backend> {
    fn clone(&self) -> Self {
        Self {
            backend: self.backend.clone(),
            jobs: self.jobs.clone(),
            recipients: self.recipients.clone(),
        }
    }
}

impl<Backend: PersistenceBackend> JobRuntime<Backend> {
    /// Enqueues an ordinary job from an already encoded payload.
    ///
    /// ```
    /// use event_sorcery_job::{JobId, JobKind, JobRuntime, JobRuntimeError, PersistenceBackend};
    ///
    /// async fn submit<B: PersistenceBackend>(
    ///     runtime: &JobRuntime<B>,
    /// ) -> Result<Vec<String>, JobRuntimeError<B::Error>> {
    ///     let kind = JobKind::new("cleanup");
    ///     runtime.enqueue_raw(JobId::new(), kind.clone(), serde_json::json!({}), 0).await?;
    ///     runtime.poll_jobs(&kind, 0, 10).await
    /// }
    /// ```
    pub async fn enqueue_raw(
        &self,
        job_id: JobId,
        kind: JobKind,
        payload: serde_json::Value,
        run_at_ms: i64,
    ) -> Result<(), JobRuntimeError<Backend::Error>> {
        let request = EnqueueRequest {
            route: None,
            job_id,
            kind,
            payload,
            run_at_ms,
        };

        let event = enqueued_event(&request)?;
        let projection = pending_job_payload(&request)?;

        self.backend
            .enqueue(event, projection)
            .await
            .map_err(JobRuntimeError::Backend)
    }

    /// Finds runnable jobs of `kind` through the existing queue projection.
    pub async fn poll_jobs(
        &self,
        kind: &JobKind,
        now_ms: i64,
        limit: u32,
    ) -> Result<Vec<String>, JobRuntimeError<Backend::Error>> {
        let ids = self
            .backend
            .poll_due_jobs(kind, now_ms, JobPollOrder::Oldest, i64::from(limit))
            .await
            .map_err(JobRuntimeError::Backend)?;

        Ok(ids.into_iter().map(|id| id.to_string()).collect())
    }

    /// Claims one existing queue candidate through the canonical claim planner.
    ///
    /// Each call records a fresh worker identity derived from `name`.
    /// Routed entity and independent jobs require native settlement and are skipped.
    pub async fn claim_job(
        &self,
        job_id: JobId,
        name: WorkerName,
        now_ms: i64,
        lease_ms: i64,
        max_claims: u32,
    ) -> Result<JobClaimResult, JobRuntimeError<Backend::Error>> {
        self.claim_job_matching(job_id, None, name, now_ms, lease_ms, max_claims)
            .await
    }

    /// Claims a standalone job only if its durable kind matches the optional filter.
    /// A mismatch skips the job without consuming a claim or abandoning it.
    pub async fn claim_job_matching(
        &self,
        job_id: JobId,
        expected: Option<&JobKind>,
        name: WorkerName,
        now_ms: i64,
        lease_ms: i64,
        max_claims: u32,
    ) -> Result<JobClaimResult, JobRuntimeError<Backend::Error>> {
        let worker = WorkerId::new(name);
        if !valid_claim_deadline(now_ms, lease_ms) {
            return Err(JobRuntimeError::InvalidClaimPolicy);
        }
        self.claim_job_as(
            job_id,
            &worker,
            || now_ms,
            lease_ms,
            max_claims,
            |kind, route| {
                expected.is_none_or(|wanted| wanted == kind) && Route::for_standalone(route)
            },
        )
        .await
    }

    /// The single claim implementation, shared by the language-neutral facade
    /// and by the native worker adapter (which reuses one worker identity for
    /// the lifetime of its worker instead of minting one per claim).
    pub(super) async fn claim_job_as(
        &self,
        job_id: JobId,
        worker: &WorkerId,
        claim_time_ms: impl FnOnce() -> i64 + Send,
        lease_ms: i64,
        max_claims: u32,
        accepts: impl FnOnce(&JobKind, Option<&Route>) -> bool + Send,
    ) -> Result<JobClaimResult, JobRuntimeError<Backend::Error>> {
        use ClaimOutcome::{Abandoned, Contended, Skip, Won};

        if lease_ms <= 0 || max_claims == 0 {
            return Err(JobRuntimeError::InvalidClaimPolicy);
        }

        let job_id_text = job_id.to_string();
        let mut clock_check = Ok(());

        let outcome = self
            .backend
            .claim(&job_id_text, |read| {
                let now_ms = claim_time_ms();

                if !valid_claim_deadline(now_ms, lease_ms) {
                    clock_check = Err(JobRuntimeError::InvalidClaimPolicy);
                    return crate::ClaimDecision::Skip;
                }

                plan_claim(&job_id, read, worker, now_ms, lease_ms, max_claims, accepts)
            })
            .await
            .map_err(JobRuntimeError::Backend)?;

        clock_check?;

        Ok(match outcome {
            Won(won) => JobClaimResult::Claimed(ClaimedJob {
                handle: JobClaimHandle {
                    route: won.route,
                    job_id,
                    claim_seq: won.claim_seq,
                    claim_id: won.claim_id,
                    lease_until_ms: won.lease_until_ms,
                    attempt: won.attempt,
                },
                payload: won.args,
            }),
            Abandoned => JobClaimResult::Abandoned,
            Contended => JobClaimResult::Contended,
            Skip => JobClaimResult::Skipped,
        })
    }

    /// Records a lease extension if `claim` is still current.
    pub async fn renew_job(
        &self,
        claim: &JobClaimHandle,
        new_lease_until_ms: i64,
    ) -> Result<JobLeaseResult, JobRuntimeError<Backend::Error>> {
        self.backend
            .renew(
                &claim.job_id.to_string(),
                claim.claim_seq,
                new_lease_until_ms,
            )
            .await
            .map(|result| match result {
                LeaseRenewal::Held => JobLeaseResult::Held,
                LeaseRenewal::Lost => JobLeaseResult::Lost,
            })
            .map_err(JobRuntimeError::Backend)
    }

    /// Records a successful terminal outcome on the retained job stream.
    pub async fn acknowledge_job(
        &self,
        claim: JobClaimHandle,
    ) -> Result<JobSettlementResult, JobRuntimeError<Backend::Error>> {
        self.settle_job(
            &claim.job_id,
            JobCommand::Succeed {
                claim_id: claim.claim_id,
            },
        )
        .await
    }

    /// Records a failed attempt and schedules another execution.
    pub async fn retry_job(
        &self,
        claim: JobClaimHandle,
        run_at_ms: i64,
        error: String,
    ) -> Result<JobSettlementResult, JobRuntimeError<Backend::Error>> {
        let run_at = DateTime::from_timestamp_millis(run_at_ms)
            .ok_or(JobRuntimeError::InvalidInstant(run_at_ms))?;

        let attempt = claim
            .attempt
            .checked_add(1)
            .ok_or(JobRuntimeError::AttemptExhausted)?;

        self.settle_job(
            &claim.job_id,
            JobCommand::RetrySchedule {
                claim_id: claim.claim_id,
                run_at,
                attempt,
                error: FailureDetail::External(error),
            },
        )
        .await
    }

    /// Records a productive defer without advancing the attempt counter.
    pub async fn defer_job(
        &self,
        claim: JobClaimHandle,
        run_at_ms: i64,
    ) -> Result<JobSettlementResult, JobRuntimeError<Backend::Error>> {
        let run_at = DateTime::from_timestamp_millis(run_at_ms)
            .ok_or(JobRuntimeError::InvalidInstant(run_at_ms))?;

        self.settle_job(
            &claim.job_id,
            JobCommand::Reschedule {
                claim_id: claim.claim_id,
                run_at,
            },
        )
        .await
    }

    /// Records a terminal failure on the retained job stream.
    pub async fn dead_letter_job(
        &self,
        claim: JobClaimHandle,
        reason: DeadReason,
        error: String,
    ) -> Result<JobSettlementResult, JobRuntimeError<Backend::Error>> {
        self.settle_job(
            &claim.job_id,
            JobCommand::Kill {
                claim_id: claim.claim_id,
                reason,
                error: FailureDetail::External(error),
            },
        )
        .await
    }

    async fn settle_job(
        &self,
        job_id: &JobId,
        command: JobCommand,
    ) -> Result<JobSettlementResult, JobRuntimeError<Backend::Error>> {
        use SettlementVerdict::{Applied, Fenced, Rejected, TimedOut, Transient, Unconfirmed};

        let settled = settled_outcome(&command, None);

        let deadline = Instant::now()
            .checked_add(SETTLEMENT_TIMEOUT)
            .ok_or_else(|| JobRuntimeError::Aggregate(Box::new(SettlementTimeoutOutOfRange)))?;

        let verdict = settlement_attempt(&self.jobs, job_id, command, deadline).await?;

        match verdict {
            Applied => Ok(JobSettlementResult::Applied),
            Fenced => {
                report_fenced_settlement(job_id, settled);
                Ok(JobSettlementResult::Fenced)
            }
            Transient(error) => Err(JobRuntimeError::Aggregate(error)),
            TimedOut(elapsed) => Err(JobRuntimeError::SettlementUnknown {
                job_id: job_id.clone(),
                source: Box::new(elapsed),
            }),
            Unconfirmed(source) if Backend::settlement_outcome_unknown(source.as_ref()) => {
                Err(JobRuntimeError::SettlementUnknown {
                    job_id: job_id.clone(),
                    source,
                })
            }
            Unconfirmed(error) => Err(JobRuntimeError::SettlementRefused {
                job_id: job_id.clone(),
                source: Box::new(SendError::<JobState>::UnexpectedError(error)),
            }),
            Rejected(error) => Err(JobRuntimeError::SettlementRefused {
                job_id: job_id.clone(),
                source: Box::new(error),
            }),
        }
    }

    /// Only jobs without a caller ID can be enqueued directly.
    ///
    /// ```compile_fail,E0271
    /// use event_sorcery_job::{Job, JobRuntime, PersistenceBackend};
    /// async fn bypass<B: PersistenceBackend, J: Job<Id = u64>>(
    ///     runtime: &JobRuntime<B>,
    ///     job: J,
    /// ) {
    ///     let _ = runtime.enqueue(job).await;
    /// }
    /// ```
    ///
    /// Standalone durable enqueue (ADR-0007): append `job`'s `Enqueued` event and
    /// seed its pending `job_queue_projection` row in the backend's own transaction. This is
    /// the reactor / poller / job-chain / startup enqueue path -- there is no
    /// command commit for the job to ride. Returns the new job's id.
    ///
    /// Contrast the handler-side [`Effect::Dispatch`](event_sorcery_core::Effect::Dispatch), where
    /// the framework enqueues atomically with the `Dispatched` event. Use that
    /// for entity jobs and [`Self::dispatch`] for independent jobs. A standalone
    /// enqueue is its own transaction -- NOT atomic with whatever event or poll
    /// prompted it (that has already committed).
    pub async fn enqueue<J: Job<Id = Never>>(
        &self,
        job: J,
    ) -> Result<JobId, JobEnqueueError<Backend::Error>> {
        self.enqueue_resolved(job, None).await
    }

    /// Like [`enqueue`](Self::enqueue) but the job becomes runnable only after
    /// `delay` from now -- for self-rescheduling pollers and deferred work.
    pub async fn enqueue_with_delay<J: Job<Id = Never>>(
        &self,
        job: J,
        delay: std::time::Duration,
    ) -> Result<JobId, JobEnqueueError<Backend::Error>> {
        self.enqueue_resolved(job, Some(delay)).await
    }

    // Takes `job` by value (not `&J`): an owned `Job` is `Send` and so the future
    // is `Send`, whereas a `&J` held across the await would demand `J: Sync`.
    async fn enqueue_resolved<J: Job<Id = Never>>(
        &self,
        job: J,
        delay: Option<std::time::Duration>,
    ) -> Result<JobId, JobEnqueueError<Backend::Error>> {
        let request = enqueue_request(&job, delay)?;
        let event = enqueued_event(&request)?;
        let payload = pending_job_payload(&request)?;

        self.backend
            .enqueue(event, payload)
            .await
            .map_err(JobEnqueueError::Backend)?;

        Ok(request.job_id)
    }
}

/// An aggregate rejection that prevents a native worker from completing its claim.
#[derive(Debug, thiserror::Error)]
pub enum WorkerSettlementError {
    /// The event or queue envelope cannot be decoded after persistence.
    #[error("job {job_id} produced an unreadable verdict: {source}")]
    InvalidVerdict {
        /// Job whose verdict was rejected.
        job_id: JobId,
        /// Original aggregate rejection.
        #[source]
        source: BoxDynError,
    },
    /// The aggregate refused a different non-fencing settlement command.
    #[error("job {job_id} refused settlement: {source}")]
    Rejected {
        /// Job whose settlement was refused.
        job_id: JobId,
        /// Original aggregate rejection.
        #[source]
        source: BoxDynError,
    },
}

/// Infrastructure failures from the language-neutral job facade.
#[derive(Debug, thiserror::Error)]
pub enum JobRuntimeError<BackendError> {
    /// The backend claim or renewal transaction failed.
    #[error("job backend operation failed")]
    Backend(#[source] BackendError),
    /// The rebuildable queue materialized view could not be queried.
    #[error("job queue materialized view failed: {0}")]
    MaterializedView(#[source] Box<dyn std::error::Error + Send + Sync>),
    /// cqrs-es could not load or persist the job aggregate.
    #[error("job aggregate operation failed: {0}")]
    Aggregate(#[source] Box<dyn std::error::Error + Send + Sync>),
    /// The settlement may have committed. Do not retry it automatically.
    #[error("job {job_id} settlement outcome is unknown: {source}")]
    SettlementUnknown {
        /// Job whose outcome could not be confirmed.
        job_id: JobId,
        /// Timeout or backend failure while awaiting commit acknowledgement.
        #[source]
        source: Box<dyn std::error::Error + Send + Sync>,
    },
    /// The job aggregate refused the settlement, so resending it cannot help.
    ///
    /// Distinct from [`Self::Aggregate`], which carries the infrastructure
    /// failures a caller may retry. A refusal is terminal for this claim: the
    /// caller must stop settling and surface the job as unsettleable.
    #[error("job {job_id} refused the settlement: {source}")]
    SettlementRefused {
        /// Identity of the job whose settlement the aggregate refused.
        job_id: JobId,
        /// Why the aggregate refused the command.
        #[source]
        source: Box<dyn std::error::Error + Send + Sync>,
    },
    /// A millisecond instant was outside chrono's supported range.
    #[error("job instant is out of range: {0}")]
    InvalidInstant(i64),
    /// Another failure cannot be represented by the persisted attempt counter.
    #[error("job attempt counter exhausted")]
    AttemptExhausted,
    /// The requested lease or claim budget cannot produce a valid claim.
    #[error("invalid job claim policy")]
    InvalidClaimPolicy,
}

impl<BackendError> From<SettlementDeadlineElapsed> for JobRuntimeError<BackendError> {
    fn from(error: SettlementDeadlineElapsed) -> Self {
        Self::Aggregate(Box::new(error))
    }
}

impl<BackendError> From<JobStoreError> for JobRuntimeError<BackendError> {
    fn from(error: JobStoreError) -> Self {
        match error {
            JobStoreError::InvalidInstant(millis) => Self::InvalidInstant(millis),
            other => Self::Aggregate(Box::new(other)),
        }
    }
}

impl<BackendError> From<MaterializedViewError<JobState>> for JobRuntimeError<BackendError> {
    fn from(error: MaterializedViewError<JobState>) -> Self {
        Self::MaterializedView(Box::new(error))
    }
}

/// Why a standalone [`JobRuntime::enqueue`] failed.
#[derive(Debug, thiserror::Error)]
pub enum JobEnqueueError<BackendError> {
    /// The `Enqueued` event or seed payload could not be built (es-side encoding).
    #[error("failed to build the job enqueue payload")]
    Build(#[from] JobStoreError),
    /// The backend rejected the append + seed transaction (e.g. a reused job id).
    #[error("the job backend rejected the enqueue")]
    Backend(#[source] BackendError),
}

fn valid_claim_deadline(now_ms: i64, lease_ms: i64) -> bool {
    now_ms
        .checked_add(lease_ms)
        .is_some_and(|millis| DateTime::from_timestamp_millis(millis).is_some())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::job::ClaimId;

    #[test]
    fn reclaim_after_a_crash_is_not_a_first_execution_even_without_a_recorded_failure() {
        let first = JobClaimHandle {
            route: None,
            job_id: JobId::new(),
            claim_seq: 2,
            claim_id: ClaimId::new(),
            lease_until_ms: 100,
            attempt: 0,
        };

        assert!(first.is_first_execution());
        let replacement = JobClaimHandle {
            claim_seq: 3,
            claim_id: ClaimId::new(),
            lease_until_ms: 200,
            ..first
        };

        assert!(!replacement.is_first_execution());
    }

    #[test]
    fn runtime_preserves_the_invalid_instant_without_misclassifying_delay_overflow() {
        use JobRuntimeError::{Aggregate, InvalidInstant};

        let invalid = JobRuntimeError::<Never>::from(JobStoreError::InvalidInstant(i64::MAX));
        let overflow = JobRuntimeError::<Never>::from(JobStoreError::DelayOverflow);

        assert!(matches!(invalid, InvalidInstant(i64::MAX)));
        assert!(matches!(overflow, Aggregate(source)
            if matches!(source.downcast_ref::<JobStoreError>(), Some(JobStoreError::DelayOverflow))));
    }

    #[test]
    fn a_claim_deadline_must_fit_both_the_clock_and_persisted_integer() {
        let last = chrono::DateTime::<chrono::Utc>::MAX_UTC.timestamp_millis();
        assert!(valid_claim_deadline(last - 1, 1));
        assert!(!valid_claim_deadline(last, 1));
        assert!(!valid_claim_deadline(i64::MAX, 1));
    }
}
