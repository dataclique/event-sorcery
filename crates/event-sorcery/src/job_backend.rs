//! Worker-side durable-job execution: a generic [`apalis_core::Backend`].
//!
//! [`JobRuntime`] turns one [`EventBackend`] into the whole durable-jobs
//! capability -- the job [`Store`] (cqrs/es) and the `job_queue_projection` [`MaterializedView`],
//! auto-wired by [`StoreBuilder`](crate::StoreBuilder). [`EventStoreBackend`] polls that projection
//! for runnable jobs, claims each via [`EventBackend::claim`], runs it through an
//! apalis worker, and durably records the outcome as a [`JobCommand`] fenced on
//! the claim's [`ClaimId`]. See [ADR-0006](../../adrs/0006-cqrs-native-durable-jobs.md).
//!
//! Deployment is single-process, multiple in-process workers, one database.

use std::future::{Future, ready};
use std::marker::PhantomData;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll};
use std::time::Duration;

use apalis_core::backend::finalize::Ephemeral;
use apalis_core::backend::{Backend as ApalisBackend, BackendConfig};
use apalis_core::error::BoxDynError;
use apalis_core::monitor::Monitor;
use apalis_core::task::Task;
use apalis_core::task::builder::TaskBuilder;
use apalis_core::task::data::{Data, MissingDataError};
use apalis_core::task::from_request::FromRequest;
use apalis_core::task::task_id::TaskId;
use apalis_core::worker::builder::WorkerBuilder;
use apalis_core::worker::context::WorkerContext;
use backon::{BackoffBuilder, ExponentialBuilder};
use chrono::{DateTime, TimeDelta, Utc};
use cqrs_es::AggregateError;
use futures_util::future::BoxFuture;
use futures_util::stream::{self, BoxStream};
use futures_util::{FutureExt, StreamExt};
use serde::de::DeserializeOwned;
use tokio::time::{Instant, sleep, timeout, timeout_at};
use tokio_util::sync::CancellationToken;
use tower::limit::ConcurrencyLimitLayer;
use tower::util::MapResponse;
use tower_layer::{Layer, Stack};
use tower_service::Service;
use tracing::{error, warn};

use indexed_query::{Cmp, Order, Predicate, Term, Value};

use crate::dispatch::DeliveryPolicy;
use crate::job::{
    DeadReason, EnqueueRequest, JobCommand, JobContext, JobError, JobFailure, JobId, JobKind,
    JobOutcome, JobState, JobStoreError, Route, StandaloneJob, WorkerId, enqueue_request,
    enqueued_event, pending_seed_payload, plan_claim,
};
use crate::job_store::{ClaimOutcome, EventBackend, LeaseRenewal};
use crate::keyed::Reservation;
use crate::projection::MaterializedView;
use crate::view_backend::ViewBackend;
use crate::{
    LifecycleError, MaterializedStoreBackend, MaterializedViewError, ReconcileError, SendError,
    Store,
};

/// The durable-jobs runtime over one [`EventBackend`].
///
/// Holds the job [`Store`] (cqrs/es) and the `job_queue_projection` [`MaterializedView`], built
/// once per process. Cheap to clone (the store and projection are `Arc`); one
/// runtime is shared by every job type's worker.
pub struct JobRuntime<Backend: EventBackend> {
    pub(crate) backend: Backend,
    jobs: Arc<Store<JobState, Backend>>,
    queue: Arc<dyn JobQueueIndex>,
    pub(crate) reservations: Arc<tokio::sync::OnceCell<Arc<Store<Reservation, Backend>>>>,
}

impl<Backend: EventBackend + MaterializedStoreBackend> JobRuntime<Backend> {
    /// Opens the job store and recovers its queue projection on an already-migrated backend.
    /// The caller owns migrations.
    pub async fn build(backend: Backend) -> Result<Self, ReconcileError> {
        let (jobs, queue) = crate::StoreBuilder::<JobState, _>::with_backend(backend.clone())
            .build()
            .await?;

        Ok(Self {
            backend,
            jobs,
            queue,
            reservations: Arc::default(),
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
    route: Option<Route>,
    job_id: JobId,
    claim_seq: i64,
    claim_id: crate::job::ClaimId,
    lease_until_ms: i64,
    attempt: u32,
}

impl JobClaimHandle {
    /// Stable identity of the claimed job.
    #[must_use]
    pub fn job_id(&self) -> JobId {
        self.job_id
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
        /// Backend failure while awaiting commit acknowledgement.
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

trait JobQueueIndex: Send + Sync {
    fn find<'query>(
        &'query self,
        predicate: &'query Predicate,
        order: Option<&'query Order>,
        limit: i64,
    ) -> BoxFuture<'query, Result<Vec<String>, MaterializedViewError<JobState>>>;
}

impl<Backend: ViewBackend> JobQueueIndex for MaterializedView<JobState, Backend> {
    fn find<'query>(
        &'query self,
        predicate: &'query Predicate,
        order: Option<&'query Order>,
        limit: i64,
    ) -> BoxFuture<'query, Result<Vec<String>, MaterializedViewError<JobState>>> {
        Box::pin(Self::find(self, predicate, order, limit))
    }
}

fn runtime_job_error<BackendError>(error: JobStoreError) -> JobRuntimeError<BackendError> {
    match error {
        JobStoreError::InvalidInstant(millis) => JobRuntimeError::InvalidInstant(millis),
        other => JobRuntimeError::Aggregate(Box::new(other)),
    }
}

impl<Backend: EventBackend> Clone for JobRuntime<Backend> {
    fn clone(&self) -> Self {
        Self {
            backend: self.backend.clone(),
            jobs: self.jobs.clone(),
            queue: self.queue.clone(),
            reservations: self.reservations.clone(),
        }
    }
}

impl<Backend: EventBackend> JobRuntime<Backend> {
    /// Enqueues an erased application payload through the existing job aggregate.
    pub async fn enqueue_job_payload(
        &self,
        job_id: JobId,
        kind: String,
        payload: serde_json::Value,
        run_at_ms: i64,
    ) -> Result<(), JobRuntimeError<Backend::Error>> {
        let request = EnqueueRequest {
            route: None,
            job_id,
            kind: JobKind::new(kind),
            payload,
            run_at_ms,
        };
        let event = enqueued_event(&request).map_err(runtime_job_error)?;
        let projection = pending_seed_payload(&request).map_err(runtime_job_error)?;
        self.backend
            .enqueue(event, projection)
            .await
            .map_err(JobRuntimeError::Backend)
    }

    /// Finds runnable jobs of `kind` through the existing queue projection.
    pub async fn poll_jobs(
        &self,
        kind: &str,
        now_ms: i64,
        limit: u32,
    ) -> Result<Vec<String>, JobRuntimeError<Backend::Error>> {
        self.queue
            .find(
                &poll_predicate(kind, now_ms),
                Some(&poll_order()),
                i64::from(limit),
            )
            .await
            .map_err(|error| JobRuntimeError::MaterializedView(Box::new(error)))
    }

    /// Claims one existing queue candidate through the canonical claim planner.
    ///
    /// Each call records a fresh worker identity derived from `worker_name`.
    /// Routed entity and keyed jobs require native settlement and are skipped.
    pub async fn claim_job(
        &self,
        job_id: JobId,
        worker_name: &str,
        now_ms: i64,
        lease_ms: i64,
        max_claims: u32,
    ) -> Result<JobClaimResult, JobRuntimeError<Backend::Error>> {
        let worker = WorkerId::new(worker_name);
        if !valid_claim_deadline(now_ms, lease_ms) {
            return Err(JobRuntimeError::InvalidClaimPolicy);
        }
        self.claim_job_as(
            job_id,
            &worker,
            || now_ms,
            lease_ms,
            max_claims,
            Route::for_standalone,
        )
        .await
    }

    /// The single claim implementation, shared by the language-neutral facade
    /// and by the native worker adapter (which reuses one worker identity for
    /// the lifetime of its worker instead of minting one per claim).
    async fn claim_job_as(
        &self,
        job_id: JobId,
        worker: &WorkerId,
        claim_time_ms: impl FnOnce() -> i64 + Send,
        lease_ms: i64,
        max_claims: u32,
        accepts: fn(Option<&Route>) -> bool,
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

                plan_claim(job_id, read, worker, now_ms, lease_ms, max_claims, accepts)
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
                error,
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
                error,
            },
        )
        .await
    }

    async fn settle_job(
        &self,
        job_id: &JobId,
        command: JobCommand,
    ) -> Result<JobSettlementResult, JobRuntimeError<Backend::Error>> {
        use SettlementVerdict::{Applied, Fenced, Rejected, Transient, Unconfirmed};

        let settled = settled_outcome(&command, None);

        let deadline = Instant::now()
            .checked_add(SETTLEMENT_TIMEOUT)
            .ok_or_else(|| JobRuntimeError::Aggregate(Box::new(SettlementTimeoutOutOfRange)))?;

        let verdict = settlement_attempt(&self.jobs, job_id, command, deadline)
            .await
            .map_err(|elapsed| JobRuntimeError::Aggregate(Box::new(elapsed)))?;

        match verdict {
            Applied => Ok(JobSettlementResult::Applied),
            Fenced => {
                report_fenced_settlement(*job_id, settled);
                Ok(JobSettlementResult::Fenced)
            }
            Transient(error) => Err(JobRuntimeError::Aggregate(error)),
            Unconfirmed(source) if Backend::settlement_outcome_unknown(source.as_ref()) => {
                Err(JobRuntimeError::SettlementUnknown {
                    job_id: *job_id,
                    source,
                })
            }
            Unconfirmed(error) => Err(JobRuntimeError::SettlementRefused {
                job_id: *job_id,
                source: Box::new(SendError::<JobState>::UnexpectedError(error)),
            }),
            Rejected(error) => Err(JobRuntimeError::SettlementRefused {
                job_id: *job_id,
                source: Box::new(error),
            }),
        }
    }

    /// Standalone durable enqueue (ADR-0007): append `job`'s `Enqueued` event and
    /// seed its pending `job_queue_projection` row in the backend's own transaction. This is
    /// the reactor / poller / job-chain / startup enqueue path -- there is no
    /// command commit for the job to ride. Returns the new job's id.
    ///
    /// Contrast the handler-side [`Effect::Dispatch`](crate::Effect), where
    /// the framework enqueues atomically with the `Dispatched` event. Use that
    /// for entity jobs and [`Self::dispatch`] for keyed jobs. A standalone
    /// enqueue is its own transaction -- NOT atomic with whatever event or poll
    /// prompted it (that has already committed).
    pub async fn enqueue<J: StandaloneJob>(
        &self,
        job: J,
    ) -> Result<JobId, JobEnqueueError<Backend::Error>> {
        self.enqueue_resolved(job, None).await
    }

    /// Like [`enqueue`](Self::enqueue) but the job becomes runnable only after
    /// `delay` from now -- for self-rescheduling pollers and deferred work.
    pub async fn enqueue_with_delay<J: StandaloneJob>(
        &self,
        job: J,
        delay: std::time::Duration,
    ) -> Result<JobId, JobEnqueueError<Backend::Error>> {
        self.enqueue_resolved(job, Some(delay)).await
    }

    // Takes `job` by value (not `&J`): an owned `Job` is `Send` and so the future
    // is `Send`, whereas a `&J` held across the await would demand `J: Sync`.
    async fn enqueue_resolved<J: StandaloneJob>(
        &self,
        job: J,
        delay: Option<std::time::Duration>,
    ) -> Result<JobId, JobEnqueueError<Backend::Error>> {
        let request = enqueue_request(&job, delay)?;
        let event = enqueued_event(&request)?;
        let payload = pending_seed_payload(&request)?;
        self.backend
            .enqueue(event, payload)
            .await
            .map_err(JobEnqueueError::Backend)?;
        Ok(request.job_id)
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

/// Registration infers `Mode` from the job implementation. This trait lives in
/// a private module so applications cannot provide their own claim predicates.
pub trait WorkerJob<Mode>: DeserializeOwned + Send + 'static {
    type Input: Send + Sync + 'static;
    type Output: Send + 'static;
    type Error: std::error::Error + Send + Sync + 'static;

    const WORKER_NAME: &'static str;
    const KIND: &'static str;

    fn accepts(route: Option<&Route>) -> bool;

    fn execute(
        self,
        ctx: JobContext,
        input: Arc<Self::Input>,
    ) -> impl Future<Output = Result<JobOutcome<Self::Output>, JobFailure<Self::Error>>> + Send;
}

impl<J: StandaloneJob> WorkerJob<()> for J {
    type Input = J::Input;
    type Output = J::Output;
    type Error = J::Error;

    const WORKER_NAME: &'static str = J::WORKER_NAME;
    const KIND: &'static str = J::KIND;

    fn accepts(route: Option<&Route>) -> bool {
        Route::for_standalone(route)
    }

    async fn execute(
        self,
        ctx: JobContext,
        input: Arc<J::Input>,
    ) -> Result<JobOutcome<J::Output>, JobFailure<J::Error>> {
        run_job(self, ctx, Data::new(input)).await
    }
}

/// The event-sourced job backend for a single job type `J` over an
/// [`EventBackend`].
pub struct EventStoreBackend<J: WorkerJob<Mode>, Backend: EventBackend, Mode: 'static = ()> {
    registration: PhantomData<fn() -> Mode>,
    runtime: JobRuntime<Backend>,
    config: JobWorkerConfig,
    clock: Clock,
    tasks: BoxStream<'static, Task<J>>,
}

impl<J: WorkerJob<Mode>, Backend: EventBackend, Mode: 'static> EventStoreBackend<J, Backend, Mode> {
    /// Builds a worker for job type `J` over `runtime`.
    #[must_use]
    pub fn new(
        runtime: JobRuntime<Backend>,
        worker_name: &str,
        config: JobWorkerConfig,
        clock: Clock,
    ) -> Self {
        let poller = JobPoller {
            runtime: runtime.clone(),
            worker_id: WorkerId::new(worker_name),
            config: config.clone(),
            clock: clock.clone(),
        };
        Self {
            runtime,
            config,
            clock,
            tasks: poll_jobs::<J, Backend, Mode>(poller),
            registration: PhantomData,
        }
    }
}

struct JobPoller<Backend: EventBackend> {
    runtime: JobRuntime<Backend>,
    worker_id: WorkerId,
    config: JobWorkerConfig,
    clock: Clock,
}

impl<Backend: EventBackend> JobPoller<Backend> {
    /// Claims one candidate through the shared facade claim, reusing this
    /// worker's stable identity rather than minting one per attempt.
    async fn claim_one<J: WorkerJob<Mode>, Mode>(
        &self,
        job_id: JobId,
    ) -> Result<JobClaimResult, JobRuntimeError<Backend::Error>> {
        let result = self
            .runtime
            .claim_job_as(
                job_id,
                &self.worker_id,
                || self.clock.now().timestamp_millis(),
                lease_millis(self.config.lease_duration),
                self.config.max_claims,
                J::accepts,
            )
            .await?;
        match result {
            JobClaimResult::Claimed(claimed)
                if claimed.handle.lease_until_ms < self.clock.now().timestamp_millis() =>
            {
                // The committed claim remains reclaimable; do not execute under an expired lease.
                warn!(%job_id, "job lease expired before dispatch");
                Ok(JobClaimResult::Skipped)
            }
            other => Ok(other),
        }
    }
}

/// Decodes a claimed job into an apalis task, or `None` if the stored args no
/// longer deserialize into `J` (a poison row the worker skips).
fn build_task<J: DeserializeOwned>(
    claimed: ClaimedJob,
    config: &JobWorkerConfig,
) -> Option<Task<J>> {
    let ClaimedJob { handle, payload } = claimed;
    let job_id = handle.job_id;
    let job: J = match serde_json::from_value(payload) {
        Ok(job) => job,
        Err(error) => {
            error!(?error, %job_id, "claimed job failed to decode; skipping");
            return None;
        }
    };
    let task = TaskBuilder::new(job)
        .data(InitialLeaseDeadline(handle.lease_until_ms))
        .data(JobContext {
            route: handle.route,
            verdict: Arc::default(),
            job_id,
            claim_seq: handle.claim_seq,
            claim_id: handle.claim_id,
            attempt: handle.attempt,
            max_attempts: config.max_attempts,
            delivery: config.delivery,
        })
        .task_id(TaskId::from_string(job_id.to_string()))
        .build();
    Some(task)
}

/// The apalis task handler: run a decoded job against its injected input.
///
/// The worker's middleware (claim, lease renewal, fenced ack) wraps this; the
/// handler itself only performs the side effect. Used by
/// [`build_supervised_worker!`](crate::build_supervised_worker).
pub async fn run_job<J: StandaloneJob>(
    job: J,
    ctx: JobContext,
    input: Data<Arc<J::Input>>,
) -> Result<JobOutcome<J::Output>, JobFailure<J::Error>> {
    job.perform(&ctx.handler_context(), &input).await
}

/// Extracts the claim-time [`JobContext`] into the task handler, so `perform`
/// receives the job's durable identity alongside its input.
impl<Args> FromRequest<Task<Args>> for JobContext {
    type Error = MissingDataError;

    fn from_request(task: &Task<Args>) -> impl Future<Output = Result<Self, Self::Error>> + Send {
        ready(task.data().get_checked::<Self>().cloned())
    }
}

/// Owned dependency extraction without requiring the task's job to be `Sync`.
#[doc(hidden)]
pub struct JobInput<Input>(pub Arc<Input>);

impl<Args, Input: Send + Sync + 'static> FromRequest<Task<Args>> for JobInput<Input> {
    type Error = MissingDataError;

    fn from_request(task: &Task<Args>) -> impl Future<Output = Result<Self, Self::Error>> + Send {
        ready(task.data().get_checked::<Arc<Input>>().cloned().map(Self))
    }
}

impl<J: WorkerJob<Mode>, Backend: EventBackend, Mode: 'static> ApalisBackend
    for EventStoreBackend<J, Backend, Mode>
{
    type Task = Task<J>;
    type Error = JobScheduleError;

    fn poll_ready(
        &mut self,
        _cx: &mut Context<'_>,
        _worker: &WorkerContext,
    ) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(self.config.backoff.validate())
    }

    fn poll_next(
        &mut self,
        cx: &mut Context<'_>,
        _worker: &WorkerContext,
    ) -> Poll<Option<Result<Self::Task, Self::Error>>> {
        if let Err(error) = self.config.backoff.validate() {
            return Poll::Ready(Some(Err(error)));
        }
        self.tasks.poll_next_unpin(cx).map(|task| task.map(Ok))
    }

    fn poll_close(
        &mut self,
        _cx: &mut Context<'_>,
        _worker: &WorkerContext,
    ) -> Poll<Result<(), Self::Error>> {
        self.tasks = stream::empty().boxed();
        Poll::Ready(Ok(()))
    }
}

impl<J: WorkerJob<Mode>, Backend: EventBackend, Mode: 'static> BackendConfig
    for EventStoreBackend<J, Backend, Mode>
{
    type Args = J;
    type Id = String;
    // Tasks are already decoded; the event store and AckLayer own durability.
    type Kind = Ephemeral;
    type Config = JobWorkerConfig;
    type Layer = Stack<AckLayer<J, Backend, Mode>, ConcurrencyLimitLayer>;

    fn config(&self) -> &Self::Config {
        &self.config
    }

    fn middleware(&mut self, _worker: &mut WorkerContext) -> Self::Layer {
        Stack::new(
            AckLayer {
                jobs: self.runtime.jobs.clone(),
                backend: self.runtime.backend.clone(),
                config: self.config.clone(),
                clock: self.clock.clone(),
                _job: PhantomData,
            },
            ConcurrencyLimitLayer::new(self.config.max_concurrency),
        )
    }
}

/// Preserve the exact ordering key even when a queue id is malformed.
struct QueueCursor(String);

/// Prefer the oldest due work. If a full page yields no task, walk the eligible
/// rows by unique id so an incompatible prefix cannot hide other routes.
enum PollPage {
    Oldest,
    ById { after: Option<QueueCursor> },
}

fn poll_jobs<J: WorkerJob<Mode>, Backend: EventBackend, Mode: 'static>(
    poller: JobPoller<Backend>,
) -> BoxStream<'static, Task<J>> {
    use PollPage::{ById, Oldest};

    stream::unfold((poller, Oldest), |(backend, page)| async move {
        let now_ms = backend.clock.now().timestamp_millis();
        let mut predicate = poll_predicate(J::KIND, now_ms);
        let order = match &page {
            Oldest => poll_order(),
            ById { after } => {
                if let Some(QueueCursor(id)) = after {
                    for group in &mut predicate.any_of {
                        group.push(Term {
                            column: "view_id".to_owned(),
                            cmp: Cmp::Gt,
                            value: Some(Value::Text(id.clone())),
                        });
                    }
                }
                Order {
                    column: "view_id".to_owned(),
                    ascending: true,
                }
            }
        };

        let candidates = match backend
            .runtime
            .queue
            .find(&predicate, Some(&order), backend.config.scan_limit)
            .await
        {
            Ok(ids) => ids,
            Err(error) => {
                warn!(?error, kind = J::KIND, "job poll failed; idling");
                sleep(backend.config.poll_interval).await;
                return Some((None, (backend, page)));
            }
        };

        let next = if !candidates.is_empty()
            && i64::try_from(candidates.len()) == Ok(backend.config.scan_limit)
        {
            match page {
                Oldest => ById { after: None },
                ById { .. } => ById {
                    after: candidates.last().cloned().map(QueueCursor),
                },
            }
        } else {
            Oldest
        };

        for view_id in candidates {
            let job_id = match view_id.parse::<JobId>() {
                Ok(job_id) => job_id,
                Err(error) => {
                    error!(
                        ?error,
                        view_id, "queue candidate has a malformed id; skipping"
                    );
                    continue;
                }
            };
            match backend.claim_one::<J, Mode>(job_id).await {
                Ok(JobClaimResult::Claimed(claimed)) => {
                    if let Some(task) = build_task::<J>(claimed, &backend.config) {
                        return Some((Some(task), (backend, Oldest)));
                    }
                }
                // An abandoned dead-letter freed the slot; contended/skip move on.
                Ok(
                    JobClaimResult::Abandoned | JobClaimResult::Contended | JobClaimResult::Skipped,
                ) => {}
                Err(error) => {
                    warn!(?error, "job claim error; idling");
                    break;
                }
            }
        }

        sleep(backend.config.poll_interval).await;
        Some((None, (backend, next)))
    })
    .filter_map(|task| async move { task })
    .boxed()
}

/// Tuning for a job worker. Defaults target a single-host bot with sub-second
/// pickup; see the spec for the rationale behind each bound.
#[derive(Clone, Debug)]
pub struct JobWorkerConfig {
    /// Idle poll cadence.
    pub poll_interval: Duration,
    /// Candidates examined per poll tick.
    pub scan_limit: i64,
    /// Max jobs executing at once (mandatory backpressure that gates claiming).
    pub max_concurrency: usize,
    /// How long a claim is valid before another worker may steal it.
    pub lease_duration: Duration,
    /// How often a live worker renews its lease (well below `lease_duration`).
    pub renew_interval: Duration,
    /// Hard cap on a single `perform` invocation.
    pub execution_timeout: Duration,
    /// Total elapsed-time budget for native settlement, including retries and backoff.
    pub settlement_timeout: Duration,
    /// Recorded-failure budget before a job is dead-lettered.
    pub max_attempts: u32,
    /// Lifetime-claim ceiling (much larger than `max_attempts`) bounding a
    /// crash/hang loop that never records an outcome.
    pub max_claims: u32,
    /// Exponential backoff for retries.
    pub backoff: Backoff,
    /// Deferrals after a failed verdict delivery to the origin entity.
    pub delivery: DeliveryPolicy,
}

impl Default for JobWorkerConfig {
    fn default() -> Self {
        Self {
            poll_interval: Duration::from_millis(250),
            scan_limit: 16,
            max_concurrency: 8,
            lease_duration: Duration::from_secs(30),
            renew_interval: Duration::from_secs(10),
            execution_timeout: Duration::from_mins(5),
            settlement_timeout: SETTLEMENT_TIMEOUT,
            max_attempts: 5,
            max_claims: 50,
            backoff: Backoff::default(),
            delivery: DeliveryPolicy::default(),
        }
    }
}

/// Exponential backoff with a cap, indexed on the failed-attempt count.
#[derive(Clone, Debug)]
pub struct Backoff {
    /// Delay for the first retry.
    pub base: Duration,
    /// Finite, unitless per-attempt multiplier, at least one.
    pub factor: f32,
    /// Maximum delay.
    pub cap: Duration,
}

impl Default for Backoff {
    fn default() -> Self {
        Self {
            base: Duration::from_secs(1),
            factor: 2.0,
            cap: Duration::from_mins(5),
        }
    }
}

impl Backoff {
    const MAX_RETRY_INDEX: u32 = 32;

    /// Checks that delay generation fits the durable scheduling contract.
    pub fn validate(&self) -> Result<(), JobScheduleError> {
        if !self.factor.is_finite() || self.factor < 1.0 {
            return Err(JobScheduleError::InvalidFactor {
                factor: self.factor,
            });
        }
        let _maximum_delta = TimeDelta::from_std(self.cap)?;
        let minimum = self.base.min(self.cap);
        if self.factor <= 1.0 || minimum.is_zero() || minimum == self.cap {
            return Ok(());
        }

        let mut delays = self.delays();
        for _ in 0..Self::MAX_RETRY_INDEX {
            let current = delays.next().ok_or(JobScheduleError::Exhausted)?;
            if current >= self.cap {
                break;
            }
            // backon saturates overflow before applying the configured cap.
            // Check only the multiplications it can actually perform.
            Duration::try_from_secs_f32(current.as_secs_f32() * self.factor)
                .map_err(JobScheduleError::BackoffScale)?;
        }
        Ok(())
    }

    fn delay(&self, attempt: u32) -> Result<Duration, JobScheduleError> {
        self.validate()?;
        if self.factor <= 1.0 {
            return Ok(self.base.min(self.cap));
        }
        let index = usize::try_from(attempt.min(Self::MAX_RETRY_INDEX))?;
        self.delays().nth(index).ok_or(JobScheduleError::Exhausted)
    }

    fn delays(&self) -> impl Iterator<Item = Duration> {
        ExponentialBuilder::default()
            .with_min_delay(self.base.min(self.cap))
            .with_max_delay(self.cap)
            .with_factor(self.factor)
            .without_max_times()
            .build()
    }
}

/// Configuration or arithmetic failure while preparing a durable job schedule.
#[derive(Debug, thiserror::Error)]
pub enum JobScheduleError {
    /// The configured multiplier cannot define a finite, nondecreasing schedule.
    #[error("invalid exponential backoff factor: {factor}")]
    InvalidFactor {
        /// Configured unitless retry multiplier.
        factor: f32,
    },
    /// Scaling a delay would exceed the supported duration range.
    #[error("exponential backoff scaling is outside the duration range")]
    BackoffScale(#[source] std::time::TryFromFloatSecsError),
    /// A delay cannot be represented by the persisted timestamp arithmetic.
    #[error("job delay is outside the timestamp duration range")]
    DelayOutOfRange(#[from] chrono::OutOfRangeError),
    /// The bounded retry index cannot be represented on this platform.
    #[error("job retry index is outside the platform range")]
    RetryIndex(#[from] std::num::TryFromIntError),
    /// The configured delay iterator ended before the selected retry index.
    #[error("job retry schedule exhausted before its selected attempt")]
    Exhausted,
    /// Adding a valid delay would exceed the timestamp range.
    #[error("job retry timestamp is outside the supported range")]
    TimestampOverflow,
    /// Another recorded failure cannot be represented by the attempt counter.
    #[error("job failure counter is exhausted")]
    AttemptOverflow,
}

/// Injectable timestamp source for job eligibility, lease and retry decisions.
#[derive(Clone)]
pub struct Clock(Arc<dyn Fn() -> DateTime<Utc> + Send + Sync>);

impl Clock {
    /// The real system clock.
    #[must_use]
    pub fn system() -> Self {
        Self(Arc::new(Utc::now))
    }

    /// A fixed-function clock for tests.
    #[must_use]
    pub fn from_fn(now: impl Fn() -> DateTime<Utc> + Send + Sync + 'static) -> Self {
        Self(Arc::new(now))
    }

    fn now(&self) -> DateTime<Utc> {
        let Self(now) = self;
        now()
    }
}

impl std::fmt::Debug for Clock {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("Clock")
    }
}

fn poll_predicate(kind: &str, now_ms: i64) -> Predicate {
    let kind_eq = || Term {
        column: "kind".to_string(),
        cmp: Cmp::Eq,
        value: Some(Value::Text(kind.to_string())),
    };
    let status_eq = |status: &str| Term {
        column: "status".to_string(),
        cmp: Cmp::Eq,
        value: Some(Value::Text(status.to_string())),
    };
    Predicate {
        any_of: vec![
            // Pending and due.
            vec![
                kind_eq(),
                status_eq("pending"),
                Term {
                    column: "run_at".to_string(),
                    cmp: Cmp::Le,
                    value: Some(Value::Int(now_ms)),
                },
            ],
            // Claimed with an expired lease.
            vec![
                kind_eq(),
                status_eq("claimed"),
                Term {
                    column: "lease_until".to_string(),
                    cmp: Cmp::Lt,
                    value: Some(Value::Int(now_ms)),
                },
            ],
        ],
    }
}

fn poll_order() -> Order {
    Order {
        column: "run_at".to_string(),
        ascending: true,
    }
}

/// Layer that wraps the worker's execution service to durably record each job's
/// outcome and hold its lease for the duration of the run.
///
/// [`AckService`] retains the job's output through settlement. Only its completed
/// response is mapped to a unit output for Apalis, whose monitor requires `Sync`
/// responses even though [`StandaloneJob::Output`] requires only `Send`.
pub struct AckLayer<J: WorkerJob<Mode>, Backend: EventBackend, Mode: 'static> {
    jobs: Arc<Store<JobState, Backend>>,
    backend: Backend,
    config: JobWorkerConfig,
    clock: Clock,
    _job: PhantomData<fn() -> (J, Mode)>,
}

impl<S, J: WorkerJob<Mode>, Backend: EventBackend, Mode: 'static> Layer<S>
    for AckLayer<J, Backend, Mode>
{
    type Service =
        MapResponse<AckService<S, J, Backend, Mode>, fn(JobOutcome<J::Output>) -> JobOutcome<()>>;

    fn layer(&self, inner: S) -> Self::Service {
        MapResponse::new(
            AckService {
                inner,
                jobs: self.jobs.clone(),
                backend: self.backend.clone(),
                config: self.config.clone(),
                clock: self.clock.clone(),
                _job: PhantomData,
            },
            settled_worker_outcome::<J::Output> as fn(JobOutcome<J::Output>) -> JobOutcome<()>,
        )
    }
}

fn settled_worker_outcome<Output>(outcome: JobOutcome<Output>) -> JobOutcome<()> {
    use JobOutcome::{Defer, Done};
    match outcome {
        Done(output) => {
            drop(output);
            Done(())
        }
        Defer(delay) => Defer(delay),
    }
}

#[derive(Clone, Copy)]
struct InitialLeaseDeadline(i64);

#[derive(Debug, thiserror::Error)]
#[error("job lease expired before execution")]
struct LeaseExpiredBeforeExecution;

/// See [`AckLayer`].
pub struct AckService<S, J: WorkerJob<Mode>, Backend: EventBackend, Mode: 'static> {
    inner: S,
    jobs: Arc<Store<JobState, Backend>>,
    backend: Backend,
    config: JobWorkerConfig,
    clock: Clock,
    _job: PhantomData<fn() -> (J, Mode)>,
}

impl<S, J, Backend, Mode: 'static> Service<Task<J>> for AckService<S, J, Backend, Mode>
where
    J: WorkerJob<Mode>,
    Backend: EventBackend,
    S: Service<Task<J>, Response = JobOutcome<J::Output>>,
    S::Error: Into<BoxDynError> + Send + Sync + 'static,
    S::Future: Send + 'static,
{
    type Response = JobOutcome<J::Output>;
    type Error = BoxDynError;
    type Future = BoxFuture<'static, Result<JobOutcome<J::Output>, BoxDynError>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx).map_err(Into::into)
    }

    fn call(&mut self, task: Task<J>) -> Self::Future {
        let ctx = match task.data().get_checked::<JobContext>().cloned() {
            Ok(ctx) => ctx,
            Err(error) => {
                error!(?error, "job task is missing its claim context");
                return async move { Err(Box::new(error) as BoxDynError) }.boxed();
            }
        };
        if let Err(error) = self.config.backoff.validate() {
            error!(
                ?error,
                "Invalid retry configuration; refusing job execution"
            );
            return async move { Err(Box::new(error) as BoxDynError) }.boxed();
        }
        let InitialLeaseDeadline(lease_until_ms) = match task.data().get_checked().copied() {
            Ok(deadline) => deadline,
            Err(error) => {
                error!(?error, "job task is missing its initial lease deadline");
                return async move { Err(Box::new(error) as BoxDynError) }.boxed();
            }
        };
        if lease_until_ms < self.clock.now().timestamp_millis() {
            warn!(job_id = %ctx.job_id, "job lease expired before execution");
            return async { Err(Box::new(LeaseExpiredBeforeExecution) as BoxDynError) }.boxed();
        }
        let jobs = self.jobs.clone();
        let backend = self.backend.clone();
        let config = self.config.clone();
        let clock = self.clock.clone();
        let run = self.inner.call(task);

        async move {
            if lease_until_ms < clock.now().timestamp_millis() {
                warn!(job_id = %ctx.job_id, "job lease expired before polling the handler");
                return Err(Box::new(LeaseExpiredBeforeExecution) as BoxDynError);
            }
            let lost = Arc::new(AtomicBool::new(false));
            let cancel = CancellationToken::new();
            // A dropped worker future must not keep its claim alive.
            let _cancel_on_drop = cancel.drop_guard_ref();
            let renew = tokio::spawn(renew_loop(
                backend,
                config.clone(),
                clock.clone(),
                ctx.clone(),
                cancel.clone(),
                lost.clone(),
            ));

            // Normalize to a single boxed-error result up front (the inner stack's
            // error type is apalis's BoxDynError, not a concrete Error), so the
            // ack and the returned future share one type.
            let result: Result<JobOutcome<J::Output>, BoxDynError> =
                match timeout(config.execution_timeout, run).await {
                    Ok(Ok(outcome)) => Ok(outcome),
                    Ok(Err(error)) => Err(error.into()),
                    Err(_elapsed) => Err(format!(
                        "job execution exceeded {:?}",
                        config.execution_timeout
                    )
                    .into()),
                };
            let plan = ack_plan::<J, Mode>(&result);

            let settlement = if lost.load(Ordering::Relaxed) {
                warn!(job_id = %ctx.job_id, "lease lost during execution; re-claimer owns the outcome");
                Ok(())
            } else {
                ack(&jobs, &config, &clock, &ctx, plan).await
            };

            cancel.cancel();
            let _ = renew.await;
            settlement?;

            result
        }
        .boxed()
    }
}

/// What the worker decided to record for a finished attempt.
enum AckPlan {
    /// Ran to success -> `Succeed`.
    Succeeded,
    /// Deferred (success): re-run after the delay -> `Reschedule`, no attempt.
    Deferred(Duration),
    /// Failed transiently with this error chain -> `RetrySchedule` or `Kill`.
    Failed(String),
    /// Failed terminally ([`JobFailure::Terminal`]) -> immediate `Kill`, no
    /// retries.
    Rejected(String),
}

/// Maps an execution result to its ack, recovering the [`JobFailure`]
/// classification from the type-erased tower error. An error that is not a
/// `JobFailure` (the execution timeout, middleware failures) is treated as
/// transient: only an explicit `Terminal` return skips the retry budget.
fn ack_plan<J: WorkerJob<Mode>, Mode>(
    result: &Result<JobOutcome<J::Output>, BoxDynError>,
) -> AckPlan {
    match result {
        Ok(JobOutcome::Done(_)) => AckPlan::Succeeded,
        Ok(JobOutcome::Defer(delay)) => AckPlan::Deferred(*delay),
        Err(error) => match error.downcast_ref::<JobFailure<J::Error>>() {
            Some(JobFailure::Terminal(_)) => AckPlan::Rejected(error_chain(&**error)),
            Some(JobFailure::Transient(_)) | None => AckPlan::Failed(error_chain(&**error)),
        },
    }
}

pub(crate) fn error_chain(error: &(dyn std::error::Error + 'static)) -> String {
    let mut message = error.to_string();
    let mut source = error.source();
    while let Some(cause) = source {
        message.push_str(": ");
        message.push_str(&cause.to_string());
        source = cause.source();
    }
    message
}

/// Records lease extensions for the same claim until it is cancelled, replaced,
/// or settled. Renewal advances the stream but not the claim sequence.
async fn renew_loop<Backend: EventBackend>(
    backend: Backend,
    config: JobWorkerConfig,
    clock: Clock,
    ctx: JobContext,
    cancel: CancellationToken,
    lost: Arc<AtomicBool>,
) {
    let job_id = ctx.job_id.to_string();
    loop {
        tokio::select! {
            biased;
            () = cancel.cancelled() => break,
            () = sleep(config.renew_interval) => {},
        }

        let new_lease = clock.now() + lease_delta(config.lease_duration);
        // This cancels a pending pool wait, not necessarily a write already sent to the database.
        let renewal = tokio::select! {
            biased;
            () = cancel.cancelled() => break,
            renewal = backend.renew(&job_id, ctx.claim_seq, new_lease.timestamp_millis()) => renewal,
        };
        match renewal {
            Ok(LeaseRenewal::Lost) => {
                error!(job_id = %ctx.job_id, claim_seq = ctx.claim_seq, "lease lost; stopping renewal");
                lost.store(true, Ordering::Relaxed);
                break;
            }
            Ok(LeaseRenewal::Held) => {}
            Err(error) => {
                warn!(?error, "lease renewal transient error");
            }
        }
    }
}

const SETTLEMENT_TIMEOUT: Duration = Duration::from_secs(5);
const SETTLEMENT_RETRY_DELAY: Duration = Duration::from_millis(50);

#[derive(Debug, thiserror::Error)]
#[error("job settlement timeout exceeds the monotonic clock range")]
struct SettlementTimeoutOutOfRange;

#[derive(Debug, thiserror::Error)]
#[error("job settlement deadline elapsed")]
struct SettlementDeadlineElapsed;

#[derive(Debug, thiserror::Error)]
#[error("could not encode verdict for job {job_id}")]
struct VerdictEncodingError {
    job_id: JobId,
    #[source]
    source: Arc<serde_json::Error>,
}

/// Sends a fenced [`JobCommand`] and retries within the configured settlement
/// budget. The command's claim ID rejects a replacement claim. A concurrent
/// renewal can advance the stream without changing ownership, so a version
/// conflict re-evaluates the command.
async fn ack<Backend: EventBackend>(
    jobs: &Store<JobState, Backend>,
    config: &JobWorkerConfig,
    clock: &Clock,
    ctx: &JobContext,
    plan: AckPlan,
) -> Result<(), BoxDynError> {
    let command = match ctx.verdict.get() {
        Some(Ok(verdict)) => JobCommand::Record {
            claim_id: ctx.claim_id.clone(),
            verdict: verdict.clone(),
        },
        Some(Err(source)) => {
            return Err(VerdictEncodingError {
                job_id: ctx.job_id,
                source: Arc::clone(source),
            }
            .into());
        }
        None => ack_command(config, clock, ctx, plan)?,
    };

    let settled = settled_outcome(&command, ctx.route.as_ref());

    let deadline = Instant::now()
        .checked_add(config.settlement_timeout)
        .ok_or(SettlementTimeoutOutOfRange)?;

    retry_settlement(deadline, ctx.job_id, settled, || {
        let command = command.clone();
        settlement_attempt(jobs, &ctx.job_id, command, deadline)
    })
    .await
}

async fn retry_settlement<Attempt>(
    deadline: Instant,
    job_id: JobId,
    settled: SettledOutcome,
    mut send: impl FnMut() -> Attempt + Send,
) -> Result<(), BoxDynError>
where
    Attempt: Future<Output = Result<SettlementVerdict, SettlementDeadlineElapsed>> + Send,
{
    loop {
        use SettlementVerdict::{Applied, Fenced, Rejected, Transient, Unconfirmed};

        match send().await? {
            Applied => return Ok(()),
            Fenced => {
                report_fenced_settlement(job_id, settled);
                return Ok(());
            }
            Transient(error) => {
                if timeout_at(deadline, sleep(SETTLEMENT_RETRY_DELAY))
                    .await
                    .is_err()
                    || Instant::now() >= deadline
                {
                    return Err(error);
                }

                warn!(?error, %job_id, "ack transient error; retrying settlement");
            }
            Unconfirmed(error) => return Err(error),
            Rejected(error) => {
                use WorkerSettlementError::InvalidVerdict;

                let refusal = match error {
                    AggregateError::UserError(LifecycleError::Apply(JobError::InvalidVerdict(
                        _,
                    ))) => InvalidVerdict {
                        job_id,
                        source: Box::new(error),
                    },
                    _ => WorkerSettlementError::Rejected {
                        job_id,
                        source: Box::new(error),
                    },
                };

                return Err(Box::new(refusal));
            }
        }
    }
}

/// How one settlement attempt against the job aggregate resolved.
///
/// Both the native worker's ack and the language-neutral facade classify their
/// settlement through this single mapping, so the fence -- the event-sourced
/// evidence that a re-claimer owns the outcome -- can never mean one thing on
/// one path and something else on the other.
enum SettlementVerdict {
    /// The outcome event was persisted.
    Applied,
    /// A newer claim owns the job, so no outcome event was persisted.
    Fenced,
    /// The transaction failed for a reason that resending can still resolve.
    Transient(Box<dyn std::error::Error + Send + Sync>),
    /// Persistence returned an unexpected error; the result cannot be confirmed.
    Unconfirmed(BoxDynError),
    /// The aggregate refused the command; resending cannot help.
    Rejected(SendError<JobState>),
}

/// Whether the settlement being fenced would mean the job ran twice.
#[derive(Clone, Copy)]
enum SettledOutcome {
    /// The job ran to success, so a re-claimer will execute it again.
    Succeeded,
    /// The job did not succeed, so a re-claimer repeating it is expected.
    Unsuccessful,
    /// Another claim owns delivery of an already durable decision.
    Delivery,
}

async fn settlement_attempt<Backend: EventBackend>(
    jobs: &Store<JobState, Backend>,
    job_id: &JobId,
    command: JobCommand,
    deadline: Instant,
) -> Result<SettlementVerdict, SettlementDeadlineElapsed> {
    retry_settlement_conflicts(deadline, || jobs.send(job_id, command.clone())).await
}

async fn retry_settlement_conflicts<Attempt>(
    deadline: Instant,
    mut send: impl FnMut() -> Attempt + Send,
) -> Result<SettlementVerdict, SettlementDeadlineElapsed>
where
    Attempt: Future<Output = Result<(), SendError<JobState>>> + Send,
{
    loop {
        use AggregateError::{
            AggregateConflict, DatabaseConnectionError, UnexpectedError, UserError,
        };

        if Instant::now() >= deadline {
            return Err(SettlementDeadlineElapsed);
        }

        match timeout_at(deadline, send())
            .await
            .map_err(|_| SettlementDeadlineElapsed)?
        {
            Ok(()) => return Ok(SettlementVerdict::Applied),
            Err(UserError(LifecycleError::Apply(JobError::Fenced))) => {
                return Ok(SettlementVerdict::Fenced);
            }
            Err(AggregateConflict) => {
                timeout_at(deadline, sleep(SETTLEMENT_RETRY_DELAY))
                    .await
                    .map_err(|_| SettlementDeadlineElapsed)?;
            }
            Err(DatabaseConnectionError(error)) => {
                return Ok(SettlementVerdict::Transient(error));
            }
            Err(UnexpectedError(error)) => return Ok(SettlementVerdict::Unconfirmed(error)),
            Err(error) => return Ok(SettlementVerdict::Rejected(error)),
        }
    }
}

fn settled_outcome(command: &JobCommand, route: Option<&Route>) -> SettledOutcome {
    use crate::job::Verdict::Success;
    use JobCommand::{Kill, Record, Reschedule, RetrySchedule, Succeed};
    use SettledOutcome::{Delivery, Succeeded, Unsuccessful};

    if matches!(route, Some(Route::Delivery(_))) {
        return Delivery;
    }
    match command {
        Succeed { .. }
        | Record {
            verdict: Success(_),
            ..
        } => Succeeded,
        Record { .. } | RetrySchedule { .. } | Reschedule { .. } | Kill { .. } => Unsuccessful,
    }
}

fn report_fenced_settlement(job_id: JobId, settled: SettledOutcome) {
    use SettledOutcome::{Delivery, Succeeded, Unsuccessful};

    match settled {
        Delivery => {
            warn!(%job_id, "delivery fenced; a re-claimer owns the sealed verdict");
        }
        Succeeded => {
            error!(%job_id, "DOUBLE-EXECUTION RISK: job succeeded but a re-claimer owns the outcome");
        }
        Unsuccessful => {
            warn!(%job_id, "settlement fenced; a re-claimer owns the outcome");
        }
    }
}

fn ack_command(
    config: &JobWorkerConfig,
    clock: &Clock,
    ctx: &JobContext,
    plan: AckPlan,
) -> Result<JobCommand, JobScheduleError> {
    if matches!(ctx.route, Some(Route::Delivery(_))) && matches!(plan, AckPlan::Failed(_)) {
        return Ok(JobCommand::Reschedule {
            claim_id: ctx.claim_id.clone(),
            run_at: schedule_time(clock, ctx.delivery.retry_delay)?,
        });
    }

    let error_text = match plan {
        AckPlan::Succeeded => {
            return Ok(JobCommand::Succeed {
                claim_id: ctx.claim_id.clone(),
            });
        }
        AckPlan::Deferred(delay) => {
            return Ok(JobCommand::Reschedule {
                claim_id: ctx.claim_id.clone(),
                run_at: schedule_time(clock, delay)?,
            });
        }
        AckPlan::Rejected(error_text) => {
            return Ok(JobCommand::Kill {
                claim_id: ctx.claim_id.clone(),
                reason: DeadReason::Rejected,
                error: error_text,
            });
        }
        AckPlan::Failed(error_text) => error_text,
    };
    let failed = ctx
        .attempt
        .checked_add(1)
        .ok_or(JobScheduleError::AttemptOverflow)?;
    if failed >= config.max_attempts {
        return Ok(JobCommand::Kill {
            claim_id: ctx.claim_id.clone(),
            reason: DeadReason::RetriesExhausted,
            error: error_text,
        });
    }
    let run_at = schedule_time(clock, config.backoff.delay(ctx.attempt)?)?;
    Ok(JobCommand::RetrySchedule {
        claim_id: ctx.claim_id.clone(),
        run_at,
        attempt: failed,
        error: error_text,
    })
}

fn schedule_time(clock: &Clock, delay: Duration) -> Result<DateTime<Utc>, JobScheduleError> {
    let delta = TimeDelta::from_std(delay)?;
    clock
        .now()
        .checked_add_signed(delta)
        .ok_or(JobScheduleError::TimestampOverflow)
}

fn valid_claim_deadline(now_ms: i64, lease_ms: i64) -> bool {
    now_ms
        .checked_add(lease_ms)
        .is_some_and(|millis| DateTime::from_timestamp_millis(millis).is_some())
}

fn lease_delta(duration: Duration) -> TimeDelta {
    TimeDelta::from_std(duration).unwrap_or_else(|_| TimeDelta::seconds(30))
}

fn lease_millis(duration: Duration) -> i64 {
    i64::try_from(duration.as_millis()).unwrap_or(30_000)
}

/// Register a job using the execution path inferred from its implementation.
#[doc(hidden)]
pub fn register<J: WorkerJob<Mode>, Mode: 'static, Backend: EventBackend + Unpin>(
    monitor: Monitor,
    runtime: JobRuntime<Backend>,
    config: JobWorkerConfig,
    clock: Clock,
    input: J::Input,
) -> Monitor {
    let input = Arc::new(input);

    monitor.register(move |index| {
        let name = format!("{}-{index}", J::WORKER_NAME);
        let backend = EventStoreBackend::<J, _, Mode>::new(
            runtime.clone(),
            &name,
            config.clone(),
            clock.clone(),
        );

        WorkerBuilder::new(name)
            .backend(backend)
            .data(input.clone())
            .build(|job: J, context, input: JobInput<J::Input>| job.execute(context, input.0))
    })
}

/// Wire a supervised apalis [`Monitor`](crate::__worker::Monitor) with one worker
/// per job type over a shared [`JobRuntime`].
///
/// Use `J => input` for a [`StandaloneJob`], `J => JobInput::new(input, origin)`
/// for an entity [`crate::Job`], or `Registered<J, Handler> => handler` for a
/// [`crate::KeyedJob`]. The macro builds an [`EventStoreBackend`]
/// per job (named `"{WORKER_NAME}-{index}"`, supervised/restartable) and returns
/// the `Monitor`; call `.run().await` to start processing.
///
/// ```ignore
/// let runtime = JobRuntime::build(backend).await?;
/// let monitor = build_supervised_worker!(runtime, JobWorkerConfig::default(), Clock::system(), {
///     SendEmail => email_client.clone(),
///     ChargeCard => billing_client.clone(),
/// });
/// monitor.run().await?;
/// ```
#[macro_export]
macro_rules! build_supervised_worker {
    ($runtime:expr, $config:expr, $clock:expr, { $($job:ty => $input:expr),+ $(,)? }) => {{
        let runtime = $runtime;
        let config = $config;
        let clock = $clock;
        let monitor = $crate::__worker::Monitor::new();
        $(
            let monitor = $crate::__worker::register::<$job, _, _>(
                monitor,
                ::std::clone::Clone::clone(&runtime),
                ::std::clone::Clone::clone(&config),
                ::std::clone::Clone::clone(&clock),
                $input,
            );
        )+
        monitor
    }};
}

#[cfg(test)]
mod tests {
    use serde::{Deserialize, Serialize};
    use std::future::ready;
    use std::task::Poll;
    use tokio::time::advance;

    use super::*;
    use crate::job::Label;

    #[test]
    #[tracing_test::traced_test]
    fn fenced_diagnostics_distinguish_execution_from_delivery() {
        use crate::job::ClaimId;
        use crate::job::JobCommand::{Record, Succeed};
        use crate::job::Route::{Delivery, Entity};
        use crate::job::Verdict::{Rejected, Success};

        let record = |verdict| Record {
            claim_id: ClaimId::new(),
            verdict,
        };

        let success = Success(serde_json::Value::Null);
        let rejection = Rejected(serde_json::Value::Null);
        let ack = Succeed {
            claim_id: ClaimId::new(),
        };

        for (command, route, level, message) in [
            (record(success), Entity, "ERROR", "DOUBLE-EXECUTION RISK"),
            (
                record(rejection.clone()),
                Entity,
                "WARN",
                "settlement fenced",
            ),
            (ack, Delivery(rejection), "WARN", "delivery fenced"),
        ] {
            let id = JobId::new();
            report_fenced_settlement(id, settled_outcome(&command, Some(&route)));
            logs_assert(|lines| {
                let field = format!("job_id={id}");
                if lines.iter().any(|line| {
                    line.contains(level) && line.contains(message) && line.contains(&field)
                }) {
                    Ok(())
                } else {
                    Err(format!("expected {level} {message} for {field}: {lines:?}"))
                }
            });
        }
    }

    #[tokio::test(start_paused = true)]
    async fn settlement_does_not_retry_if_worker_resumes_past_deadline() {
        let deadline = Instant::now() + Duration::from_millis(100);
        let mut attempts = 0;
        let settlement =
            retry_settlement(deadline, JobId::new(), SettledOutcome::Succeeded, || {
                attempts += 1;
                ready(Ok(if attempts == 1 {
                    SettlementVerdict::Transient(std::io::Error::other("first attempt").into())
                } else {
                    SettlementVerdict::Applied
                }))
            });
        tokio::pin!(settlement);
        assert!(futures_util::poll!(&mut settlement).is_pending());
        advance(Duration::from_millis(101)).await;
        let Poll::Ready(Err(error)) = futures_util::poll!(&mut settlement) else {
            panic!("expired settlement must return its last transient failure");
        };
        assert_eq!(
            error.downcast_ref::<std::io::Error>().unwrap().to_string(),
            "first attempt"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn unexpected_settlement_error_is_returned_without_retry() {
        let deadline = Instant::now() + Duration::from_millis(100);
        let mut attempts = 0;
        let error = retry_settlement(deadline, JobId::new(), SettledOutcome::Succeeded, || {
            attempts += 1;
            retry_settlement_conflicts(deadline, || {
                ready(Err(AggregateError::UnexpectedError(
                    std::io::Error::from(std::io::ErrorKind::ConnectionReset).into(),
                )))
            })
        })
        .await
        .unwrap_err();
        assert_eq!(attempts, 1);
        assert_eq!(
            error.downcast_ref::<std::io::Error>().unwrap().kind(),
            std::io::ErrorKind::ConnectionReset
        );
    }

    #[tokio::test(start_paused = true)]
    async fn settlement_retries_after_backoff_with_budget_remaining() {
        let deadline = Instant::now() + Duration::from_millis(100);
        let mut attempts = 0;
        retry_settlement(deadline, JobId::new(), SettledOutcome::Succeeded, || {
            attempts += 1;
            ready(Ok(if attempts == 1 {
                SettlementVerdict::Transient(std::io::Error::other("first attempt").into())
            } else {
                SettlementVerdict::Applied
            }))
        })
        .await
        .unwrap();
        assert_eq!(attempts, 2);
    }

    #[tokio::test(start_paused = true)]
    async fn settlement_conflict_does_not_retry_after_deadline() {
        let deadline = Instant::now() + Duration::from_millis(100);
        let mut attempts = 0;

        let settlement = retry_settlement_conflicts(deadline, || {
            attempts += 1;

            ready(if attempts == 1 {
                Err(AggregateError::AggregateConflict)
            } else {
                Ok(())
            })
        });

        tokio::pin!(settlement);

        assert!(futures_util::poll!(&mut settlement).is_pending());

        advance(Duration::from_millis(101)).await;

        assert!(matches!(
            futures_util::poll!(&mut settlement),
            Poll::Ready(Err(SettlementDeadlineElapsed))
        ));
    }

    #[test]
    fn invalid_backoff_configuration_is_rejected() {
        for factor in [f32::NAN, f32::INFINITY, f32::NEG_INFINITY, -1.0, 0.5] {
            let backoff = Backoff {
                factor,
                ..Backoff::default()
            };
            let error = backoff.validate().unwrap_err();
            assert!(matches!(error, JobScheduleError::InvalidFactor { .. }));
        }
    }

    #[test]
    fn durable_backoff_preserves_the_bounded_index_and_cap() {
        let backoff = Backoff {
            base: Duration::from_secs(1),
            factor: 2.0,
            cap: Duration::from_mins(572_662_306),
        };
        for (attempt, seconds) in [
            (0, 1),
            (1, 2),
            (32, 4_294_967_296),
            (33, 4_294_967_296),
            (u32::MAX, 4_294_967_296),
        ] {
            assert_eq!(
                backoff.delay(attempt).unwrap(),
                Duration::from_secs(seconds)
            );
        }
        let custom = Backoff {
            base: Duration::from_secs(2),
            factor: 1.5,
            cap: Duration::from_secs(6),
        };
        for (attempt, millis) in [(0, 2_000), (1, 3_000), (2, 4_500), (3, 6_000), (32, 6_000)] {
            assert_eq!(
                custom.delay(attempt).unwrap(),
                Duration::from_millis(millis)
            );
        }
    }

    #[test]
    fn durable_backoff_allows_scaling_that_reaches_the_cap_without_overflow() {
        let backoff = Backoff {
            base: Duration::from_nanos(1),
            factor: 1e20,
            cap: Duration::from_secs(1),
        };
        backoff.validate().unwrap();
        assert_eq!(backoff.delay(0).unwrap(), Duration::from_nanos(1));
        assert_eq!(backoff.delay(1).unwrap(), Duration::from_secs(1));
        assert_eq!(backoff.delay(32).unwrap(), Duration::from_secs(1));
    }

    #[test]
    fn a_unit_backoff_factor_preserves_the_exact_delay() {
        let base = Duration::from_millis(65_536_003);
        let backoff = Backoff {
            base,
            factor: 1.0,
            cap: Duration::from_hours(24),
        };
        for attempt in [0, 1, 32, u32::MAX] {
            assert_eq!(backoff.delay(attempt).unwrap(), base);
        }
    }

    #[test]
    fn durable_backoff_validates_ranges_and_normalizes_the_initial_cap() {
        let unrepresentable = Backoff {
            cap: Duration::MAX,
            ..Backoff::default()
        };
        assert!(matches!(
            unrepresentable.validate().unwrap_err(),
            JobScheduleError::DelayOutOfRange(_)
        ));
        let overflow = Backoff {
            base: Duration::from_nanos(1),
            factor: f32::MAX,
            cap: Duration::from_secs(2),
        };
        assert!(matches!(
            overflow.validate().unwrap_err(),
            JobScheduleError::BackoffScale(_)
        ));
        let capped = Backoff {
            base: Duration::from_secs(5),
            cap: Duration::from_secs(1),
            ..Backoff::default()
        };
        assert_eq!(capped.delay(0).unwrap(), Duration::from_secs(1));
        assert_eq!(capped.delay(1).unwrap(), Duration::from_secs(1));
        let zero = Backoff {
            base: Duration::ZERO,
            factor: f32::MAX,
            cap: Duration::from_secs(1),
        };
        assert_eq!(zero.delay(u32::MAX).unwrap(), Duration::ZERO);
    }

    #[derive(Debug, thiserror::Error)]
    #[error("external system said no")]
    struct TestPerformError;

    #[derive(Serialize, Deserialize)]
    struct FallibleJob;

    impl StandaloneJob for FallibleJob {
        type Input = ();
        type Output = ();
        type Error = TestPerformError;

        const WORKER_NAME: &'static str = "fallible-worker";
        const KIND: &'static str = "fallible-job";
        const TERMINAL_FAILURE_MSG: &'static str = "Job failed after retries";

        fn label(&self) -> Label {
            Label::new("fallible")
        }

        fn perform(
            &self,
            _ctx: &JobContext,
            _input: &(),
        ) -> impl Future<Output = Result<JobOutcome<()>, JobFailure<TestPerformError>>> + Send
        {
            ready(Err(JobFailure::Terminal(TestPerformError)))
        }
    }

    #[test]
    fn ack_plan_maps_failure_classification() {
        let terminal: Result<JobOutcome<()>, BoxDynError> =
            Err(Box::new(JobFailure::Terminal(TestPerformError)));
        assert!(matches!(
            ack_plan::<FallibleJob, ()>(&terminal),
            AckPlan::Rejected(_)
        ));

        let transient: Result<JobOutcome<()>, BoxDynError> =
            Err(Box::new(JobFailure::Transient(TestPerformError)));
        assert!(matches!(
            ack_plan::<FallibleJob, ()>(&transient),
            AckPlan::Failed(_)
        ));

        // An error that carries no classification (the execution timeout, a
        // middleware failure) must default to the retry path, never to an
        // immediate dead-letter.
        let unclassified: Result<JobOutcome<()>, BoxDynError> = Err("execution timed out".into());
        assert!(matches!(
            ack_plan::<FallibleJob, ()>(&unclassified),
            AckPlan::Failed(_)
        ));
    }
}
