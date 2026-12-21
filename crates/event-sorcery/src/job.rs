//! Durable, retryable jobs for command side effects.
//!
//! Command handlers stay pure `(state, command) -> Vec<Event>` and enqueue side
//! effects as [`Job`]s. The framework flushes pending jobs inside the same
//! transaction that commits the triggering events, so a job is enqueued iff its
//! events commit -- closing the crash window between a side effect and the event
//! meant to record it.
//!
//! A job is its own event stream (`aggregate_type = "job"`): [`JobState`] is an
//! [`EventSourced`] aggregate, so the claim/ack lifecycle rides cqrs-es. The
//! claim itself is a backend transaction ([`crate::EventBackend::claim`]) so
//! the queue decision and event append use the same locked checkpoint. The ack
//! (succeed / retry / dead) is fenced on the [`ClaimId`] of the claim that ran it.
//!
//! [ADR-0006]: ../../adrs/0006-cqrs-native-durable-jobs.md

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use cqrs_es::DomainEvent;
use cqrs_es::persist::SerializedEvent;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use std::cell::RefCell;
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tracing::error;
use ulid::Ulid;

use event_sorcery_core::JOB_AGGREGATE_TYPE;

use crate::dependency::Nil;
use crate::dispatch::DeliveryPolicy;
use crate::job_store::{ClaimDecision, ClaimRead};
use crate::lifecycle::Lifecycle;
use crate::{CompactionPolicy, EventSourced, Table};

const JOB_EVENT_VERSION: &str = "1.0";

/// A durable, retryable worker job with no origin entity.
///
/// This is the ADR-0007 standalone path: reactors, pollers, job chains, and
/// startup recovery enqueue these directly on [`crate::JobRuntime`] -- there
/// is no command commit to ride and no entity waiting on the outcome. A job
/// an ENTITY kicks off implements [`crate::Job`] instead (submit/reconcile +
/// verdict delivery) and is dispatched from a command handler.
///
/// Ordinary implementations cannot select the entity settlement protocol.
/// ```compile_fail
/// use event_sorcery::ClaimAdapter;
/// const ADAPTER: ClaimAdapter = ClaimAdapter::Entity;
/// ```
pub trait StandaloneJob: Serialize + DeserializeOwned + Send + 'static {
    /// Dependency bundle injected into [`perform`](StandaloneJob::perform).
    type Input: Send + Sync + 'static;

    /// Value produced on successful completion.
    type Output: Send + 'static;

    /// Error returned when [`perform`](StandaloneJob::perform) fails.
    type Error: std::error::Error + Send + Sync + 'static;

    /// Worker name prefix; the registered worker name is
    /// `format!("{WORKER_NAME}-{index}")`.
    const WORKER_NAME: &'static str;

    /// Stable identifier for this job kind, recorded on the `Enqueued` event and
    /// used to route a job to the worker that runs it.
    const KIND: &'static str;

    /// Settlement protocol supported by this worker. Ordinary jobs need no override.
    #[doc(hidden)]
    const CLAIM_ADAPTER: ClaimAdapter = ClaimAdapter::Ordinary;

    /// Message for reporting exhausted retries, selected explicitly by the implementation.
    const TERMINAL_FAILURE_MSG: &'static str;

    /// Human-readable label for structured logging.
    fn label(&self) -> Label;

    /// Execute this job against the injected input.
    ///
    /// Return [`JobOutcome::Done`] when finished, or [`JobOutcome::Defer`] to
    /// re-run later without counting an attempt (a poll-while-pending or
    /// external-wait snooze). Failures state their retry class explicitly at
    /// the return site: [`JobFailure::Transient`] counts an attempt and is
    /// retried with backoff; [`JobFailure::Terminal`] dead-letters immediately.
    ///
    /// `ctx` carries the job's durable identity: derive external-boundary
    /// idempotency keys from [`JobContext::job_id`] (never from the attempt
    /// number, which changes across retries) so every retry presents the same
    /// key and the external system deduplicates.
    fn perform(
        &self,
        ctx: &JobContext,
        input: &Self::Input,
    ) -> impl Future<Output = Result<JobOutcome<Self::Output>, JobFailure<Self::Error>>> + Send;
}

/// Identity of a durable job -- a ULID minted at enqueue time.
///
/// Stable across every retry and re-claim of the job, so it is the correct
/// root for external-boundary idempotency keys. Converted to a string only at
/// the storage boundary (the job's aggregate id and `job_queue_projection` view id).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct JobId(Ulid);

impl JobId {
    /// Reads an exact stream key without redirecting writes to a normalized spelling.
    #[doc(hidden)]
    pub fn from_stream_key(key: &str) -> Result<Self, JobSettlementFoldError> {
        let id: Self = key
            .parse()
            .map_err(|_| JobSettlementFoldError::InvalidJobId)?;

        if id.to_string() != key {
            return Err(JobSettlementFoldError::InvalidJobId);
        }

        Ok(id)
    }

    /// Mints a fresh job id. The framework mints one per dispatch/enqueue;
    /// public so tests and interop code can fabricate identities.
    #[must_use]
    pub fn new() -> Self {
        Self(Ulid::new())
    }
}

impl std::fmt::Display for JobId {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let Self(ulid) = self;
        std::fmt::Display::fmt(ulid, formatter)
    }
}

impl std::str::FromStr for JobId {
    type Err = ulid::DecodeError;

    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        raw.parse().map(Self)
    }
}

/// Durable execution context a worker hands to [`StandaloneJob::perform`], captured at
/// claim time; the ack reads it from the task's `parts.ctx`.
#[derive(Clone, Default)]
pub struct JobContext {
    pub(crate) job_id: JobId,
    /// Sequence of the `Claimed` event this worker appended; the renew keys on it.
    pub(crate) claim_seq: i64,
    /// Identity of the claim that produced this run; the ack fences on it.
    pub(crate) claim_id: ClaimId,
    /// Recorded failures so far (0 on first run), from the fold.
    pub(crate) attempt: u32,
    /// The worker's retry budget ([`crate::JobWorkerConfig::max_attempts`]),
    /// captured at claim time; 0 when unknown (a context built outside a
    /// worker).
    pub(crate) max_attempts: u32,
    /// The worker's verdict-delivery deferrals
    /// ([`crate::JobWorkerConfig::delivery`]), captured at claim time.
    pub(crate) delivery: DeliveryPolicy,
    /// Execution or delivery authorized by the current claim.
    pub(crate) route: Option<Route>,
    /// Handler result passed to the fenced acknowledgement layer.
    pub(crate) verdict: Arc<std::sync::OnceLock<Result<Verdict, Arc<serde_json::Error>>>>,
}

/// Compare both storage representations before publishing a typed value. PostgreSQL
/// JSONB expands exponent notation, which can turn a float into an integer.
pub(crate) fn survives_storage<T: DeserializeOwned + PartialEq>(
    value: &T,
    encoded: &serde_json::Value,
) -> serde_json::Result<bool> {
    use serde_json::Value::{Array, Bool, Null, Number, Object, String};

    fn expand_exponents(json: &mut serde_json::Value) -> serde_json::Result<()> {
        match json {
            Array(items) => items.iter_mut().try_for_each(expand_exponents)?,
            Object(fields) => fields.values_mut().try_for_each(expand_exponents)?,
            Number(number) if number.is_f64() && number.to_string().contains('e') => {
                let float = serde_json::from_value::<f64>(Number(number.clone()))?;
                *json = serde_json::from_str(&float.to_string())?;
            }
            Null | Bool(_) | Number(_) | String(_) => {}
        }
        Ok(())
    }

    let mut stored: serde_json::Value = serde_json::from_slice(&serde_json::to_vec(encoded)?)?;
    if stored != *encoded || serde_json::from_value::<T>(stored.clone())? != *value {
        return Ok(false);
    }

    expand_exponents(&mut stored)?;
    Ok(stored == *encoded || serde_json::from_value::<T>(stored)? == *value)
}

impl JobContext {
    /// Application code may call another job with this context. Never give it the
    /// acknowledgement slot shared by the worker and the top-level adapter.
    pub(crate) fn handler_context(&self) -> Self {
        Self {
            verdict: Arc::default(),
            ..self.clone()
        }
    }

    /// Transfer a typed decision to the claim's acknowledgement layer.
    pub(crate) fn record<
        Output: PartialEq + Serialize + DeserializeOwned,
        Error: PartialEq + Serialize + DeserializeOwned,
    >(
        &self,
        outcome: Result<JobOutcome<Output>, JobFailure<Error>>,
    ) -> Result<JobOutcome<()>, JobFailure<Error>> {
        use JobFailure::{Terminal, Transient};
        use JobOutcome::{Defer, Done};
        use Verdict::{Rejected, Success};

        fn encode<T: PartialEq + Serialize + DeserializeOwned>(
            value: &T,
        ) -> serde_json::Result<serde_json::Value> {
            let encoded = serde_json::to_value(value)?;
            if !survives_storage(value, &encoded)? {
                return Err(serde::ser::Error::custom(
                    "verdict changed during serialization",
                ));
            }
            Ok(encoded)
        }

        let encoded = match outcome {
            Ok(Done(output)) => encode(&output).map(Success),
            Err(Terminal(error)) => encode(&error).map(Rejected),
            Ok(Defer(delay)) => return Ok(Defer(delay)),
            Err(Transient(error)) => return Err(Transient(error)),
        };

        if self.verdict.set(encoded.map_err(Arc::new)).is_err() {
            error!(job_id = %self.job_id, "attempted to replace a recorded job verdict");
        }

        Ok(Done(()))
    }

    /// Stable identifier of the job being executed -- the same across every
    /// retry and re-claim of this job, so it is the correct root for
    /// external-boundary idempotency keys.
    pub fn job_id(&self) -> JobId {
        self.job_id
    }

    /// Durably recorded failures before this run: `0` on the first execution,
    /// `n` after `n` failed attempts. Deferred runs do not advance it.
    pub fn attempt(&self) -> u32 {
        self.attempt
    }

    /// Whether this run is the job's FIRST execution ever -- no earlier run can
    /// have reached an external system.
    ///
    /// Derived from the durable event stream: the first claim is always the
    /// event after `Enqueued`, and every later run (retry, defer, lease-expired
    /// reclaim) claims at a higher sequence because the first `Claimed` event is
    /// permanent. This over-approximates submissions in the safe direction: a
    /// crash after the claim but before the external call still reports `false`
    /// on the next run.
    pub fn is_first_execution(&self) -> bool {
        const FIRST_CLAIM_SEQ: i64 = 2;
        self.claim_seq == FIRST_CLAIM_SEQ
    }

    /// Whether a failure recorded for this run would exhaust the retry budget,
    /// so the worker dead-letters instead of rescheduling. `false` when the
    /// budget is unknown (a context built outside a worker).
    pub fn is_final_attempt(&self) -> bool {
        self.max_attempts > 0 && self.attempt + 1 >= self.max_attempts
    }
}

/// What a [`StandaloneJob::perform`] reports back to the worker (ADR-0007).
#[derive(Debug)]
pub enum JobOutcome<Output> {
    /// The job finished; the worker records success and acks it (terminal).
    Done(Output),
    /// The job is not done but did not fail -- re-run it after this delay WITHOUT
    /// counting an attempt or recording a failure (distinct from a retry). The
    /// claim budget resets on a defer, so a poller may defer indefinitely; the
    /// job keeps its id, attempt, and payload across the snooze.
    Defer(Duration),
}

/// How a failed [`StandaloneJob::perform`] must be treated -- chosen explicitly at every
/// failure return (ADR-0008).
///
/// There is deliberately NO `From<Error>` impl: `?` cannot silently classify a
/// failure, because silent conversion ergonomics are exactly how unexpected
/// retries (or missing ones) happen. Wrap the error at the return site --
/// `Err(JobFailure::Transient(error))` / `Err(JobFailure::Terminal(error))` --
/// so every failure site states its retry class.
#[derive(Debug, thiserror::Error)]
pub enum JobFailure<PerformError> {
    /// Worth retrying (timeout, rate limit, connection loss): the worker
    /// reschedules with backoff, counting an attempt, and dead-letters as
    /// `RetriesExhausted` once attempts run out.
    #[error("transient job failure")]
    Transient(#[source] PerformError),
    /// A definitive rejection that retrying can never fix (validation failure,
    /// insufficient funds, permanently rejected order): the worker dead-letters
    /// immediately -- no retries.
    #[error("terminal job failure")]
    Terminal(#[source] PerformError),
}

/// Human-readable identifier for a job instance, used in logs.
#[derive(Debug, Clone)]
pub struct Label(String);

impl Label {
    /// Wraps a string-like value as a label.
    pub fn new(label: impl Into<String>) -> Self {
        Self(label.into())
    }
}

impl std::fmt::Display for Label {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.0)
    }
}

/// Stable identifier for a job kind -- the [`Job::KIND`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct JobKind(String);

impl JobKind {
    pub(crate) fn new(kind: impl Into<String>) -> Self {
        Self(kind.into())
    }
}

/// Identifier of the worker holding a claim, recorded on `Claimed` for diagnostics.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct WorkerId(String);

impl WorkerId {
    /// A process-run-unique worker id: the name plus a fresh ULID.
    pub(crate) fn new(name: &str) -> Self {
        Self(format!("{name}:{}", Ulid::new()))
    }
}

/// Identity of a single claim attempt -- a fresh ULID minted per claim (never per
/// worker), so an ack fences against the exact claim that produced it. A
/// re-claim mints a new `ClaimId`, so the prior runner's ack is rejected.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct ClaimId(String);

impl ClaimId {
    pub(crate) fn new() -> Self {
        Self(Ulid::new().to_string())
    }
}

/// Why a job was dead-lettered.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum DeadReason {
    /// Every retry attempt failed.
    RetriesExhausted,
    /// The job failed with [`JobFailure::Terminal`] -- a definitive rejection
    /// retrying can never fix, dead-lettered on first occurrence.
    Rejected,
    /// The stored payload no longer deserializes into the job type.
    Undecodable,
    /// The job was claimed too many times without recording an outcome
    /// (a crash/hang loop), exceeding the claim budget.
    Abandoned,
}

/// A transition in a durable job's lifecycle, appended to the job's event stream.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(crate) enum JobEvent {
    /// Entity verdict ready for delivery.
    VerdictSealed { verdict: Verdict },
    /// Terminal keyed result.
    Completed { verdict: Verdict },
    /// Job created and runnable at `run_at`.
    Enqueued {
        #[serde(skip_serializing_if = "Option::is_none")]
        route: Option<Route>,
        kind: JobKind,
        payload: serde_json::Value,
        #[serde(with = "chrono::serde::ts_milliseconds")]
        run_at: DateTime<Utc>,
    },
    /// A worker took the job under claim `claim_id`, leased until `lease_until`.
    Claimed {
        #[serde(skip_serializing_if = "Option::is_none")]
        exhaustion: Option<DeadReason>,
        worker: WorkerId,
        claim_id: ClaimId,
        #[serde(with = "chrono::serde::ts_milliseconds")]
        lease_until: DateTime<Utc>,
    },
    /// The current claim extended its deadline.
    LeaseRenewed {
        claim_id: ClaimId,
        #[serde(with = "chrono::serde::ts_milliseconds")]
        lease_until: DateTime<Utc>,
    },
    /// The job ran to success (terminal).
    Succeeded,
    /// An attempt failed with `error`; the job runs again as `attempt` at `run_at`.
    RetryScheduled {
        #[serde(with = "chrono::serde::ts_milliseconds")]
        run_at: DateTime<Utc>,
        attempt: u32,
        error: String,
    },
    /// A successful defer: the job runs again at `run_at` without counting an
    /// attempt or recording a failure (ADR-0007). The claim budget resets.
    Rescheduled {
        #[serde(with = "chrono::serde::ts_milliseconds")]
        run_at: DateTime<Utc>,
    },
    /// An attempt failed terminally (terminal).
    Dead { reason: DeadReason, error: String },
}

/// Stable kind and caller key encoded together for the reservation stream.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(crate) struct DispatchKey(pub(crate) String);

/// Persisted worker authorization, absent for historical and lightweight jobs.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(crate) enum Route {
    Keyed {
        key: DispatchKey,
        request: serde_json::Value,
    },
    Entity,
    Delivery(Verdict),
}

/// A final operation result, independent of origin delivery.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(crate) enum Verdict {
    Success(serde_json::Value),
    Rejected(serde_json::Value),
    Exhausted { reason: DeadReason, detail: String },
}

impl JobEvent {
    fn type_name(&self) -> &'static str {
        use JobEvent::{
            Claimed, Completed, Dead, Enqueued, LeaseRenewed, Rescheduled, RetryScheduled,
            Succeeded, VerdictSealed,
        };

        match self {
            VerdictSealed { .. } => "JobVerdictSealed",
            Completed { .. } => "JobCompleted",
            Enqueued { .. } => "JobEnqueued",
            Claimed { .. } => "JobClaimed",
            LeaseRenewed { .. } => "JobLeaseRenewed",
            Succeeded => "JobSucceeded",
            RetryScheduled { .. } => "JobRetryScheduled",
            Rescheduled { .. } => "JobRescheduled",
            Dead { .. } => "JobDead",
        }
    }

    /// Serializes this event for the given job stream at `sequence`.
    pub(crate) fn serialized(
        &self,
        job_id: JobId,
        sequence: usize,
    ) -> Result<SerializedEvent, serde_json::Error> {
        Ok(SerializedEvent {
            aggregate_id: job_id.to_string(),
            sequence,
            aggregate_type: JOB_AGGREGATE_TYPE.to_string(),
            event_type: self.type_name().to_string(),
            event_version: self.event_version(),
            payload: serde_json::to_value(self)?,
            metadata: serde_json::Value::Object(serde_json::Map::new()),
        })
    }
}

impl DomainEvent for JobEvent {
    fn event_type(&self) -> String {
        self.type_name().to_string()
    }

    fn event_version(&self) -> String {
        use JobEvent::{
            Claimed, Completed, Dead, Enqueued, LeaseRenewed, Rescheduled, RetryScheduled,
            Succeeded, VerdictSealed,
        };

        match self {
            Enqueued { route: Some(_), .. }
            | Claimed {
                exhaustion: Some(_),
                ..
            }
            | VerdictSealed { .. }
            | Completed { .. } => "2.0",
            Enqueued { .. }
            | Claimed { .. }
            | LeaseRenewed { .. }
            | Succeeded
            | RetryScheduled { .. }
            | Rescheduled { .. }
            | Dead { .. } => JOB_EVENT_VERSION,
        }
        .to_owned()
    }
}

/// The folded state of a durable job -- the [`EventSourced`] entity.
///
/// A claim deadline comes from the durable job stream. `claims` counts claim
/// attempts, independently of the number of completed failures.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(crate) enum JobState {
    /// Runnable at `run_at`; `attempt` counts attempts that have already failed.
    Pending {
        #[serde(skip_serializing_if = "Option::is_none")]
        route: Option<Route>,
        kind: JobKind,
        payload: serde_json::Value,
        #[serde(with = "chrono::serde::ts_milliseconds")]
        run_at: DateTime<Utc>,
        attempt: u32,
        claims: u32,
    },
    /// Held under claim `claim_id` by `worker`.
    Claimed {
        #[serde(skip_serializing_if = "Option::is_none")]
        route: Option<Route>,
        kind: JobKind,
        payload: serde_json::Value,
        worker: WorkerId,
        claim_id: ClaimId,
        #[serde(with = "chrono::serde::ts_milliseconds")]
        lease_until: DateTime<Utc>,
        #[serde(with = "chrono::serde::ts_milliseconds")]
        run_at: DateTime<Utc>,
        attempt: u32,
        claims: u32,
    },
    /// Completed successfully (terminal). Keeps the job's kind so
    /// terminal queue rows stay attributable -- a board reading the
    /// projection can say WHICH work finished, not just that something
    /// did.
    Done { kind: JobKind },
    /// Dead-lettered (terminal). Keeps the job's kind so dead rows can
    /// be explained instead of counted: thousands of unlabeled dead
    /// jobs are noise, the same thousands labeled by kind are a
    /// diagnosis.
    Dead { kind: JobKind, reason: DeadReason },
}

/// A command against a claimed job: the ack of the claim `claim_id` ran. The
/// claim itself is not a command -- it is [`crate::EventBackend::claim`].
#[derive(Debug, Clone)]
pub(crate) enum JobCommand {
    /// Persist the handler result before any delivery.
    Record { claim_id: ClaimId, verdict: Verdict },
    /// The job ran to success.
    Succeed { claim_id: ClaimId },
    /// The attempt failed; reschedule as `attempt` at `run_at`.
    RetrySchedule {
        claim_id: ClaimId,
        run_at: DateTime<Utc>,
        attempt: u32,
        error: String,
    },
    /// The attempt deferred (success): re-run at `run_at` without counting an
    /// attempt or recording a failure.
    Reschedule {
        claim_id: ClaimId,
        run_at: DateTime<Utc>,
    },
    /// The attempt failed terminally; dead-letter it.
    Kill {
        claim_id: ClaimId,
        reason: DeadReason,
        error: String,
    },
}

impl JobCommand {
    fn claim_id(&self) -> &ClaimId {
        use JobCommand::{Kill, Record, Reschedule, RetrySchedule, Succeed};

        match self {
            Record { claim_id, .. }
            | Succeed { claim_id }
            | RetrySchedule { claim_id, .. }
            | Reschedule { claim_id, .. }
            | Kill { claim_id, .. } => claim_id,
        }
    }
}

/// Domain error from a [`JobCommand`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
pub(crate) enum JobError {
    /// The ack's claim does not own the job -- a re-claimer took it. The ack is
    /// rejected before any event is written.
    #[error("job ack fenced: the claim no longer owns the job")]
    Fenced,
    /// The claim is current but cannot settle this stage with the given command.
    #[error("unsupported settlement for the current job stage")]
    UnsupportedSettlement,
    /// The verdict cannot be read back from the durable event or queue row.
    #[error("invalid persisted verdict: {0}")]
    InvalidVerdict(String),
    /// No further execution claims fit the persisted counter.
    #[error("job claim counter overflow")]
    ClaimOverflow,
}

impl JobState {
    fn accepts_dead_letter(&self, reason: &DeadReason) -> bool {
        use DeadReason::{Abandoned, RetriesExhausted};
        use JobState::{Claimed, Pending};
        use Route::{Delivery, Keyed};
        use Verdict::{Exhausted, Rejected};

        match (self, reason) {
            (Pending { route: None, .. } | Claimed { route: None, .. }, _)
            | (
                Claimed {
                    route: Some(Keyed { .. }),
                    ..
                },
                RetriesExhausted,
            )
            | (
                Claimed {
                    route: Some(Delivery(Rejected(_))),
                    ..
                },
                DeadReason::Rejected,
            ) => true,
            (
                Pending {
                    route: Some(Keyed { .. }),
                    claims,
                    ..
                }
                | Claimed {
                    route: Some(Keyed { .. }),
                    claims,
                    ..
                },
                Abandoned,
            ) => *claims > 0,
            (
                Claimed {
                    route: Some(Delivery(Exhausted { reason: sealed, .. })),
                    ..
                },
                _,
            ) => sealed == reason,
            _ => false,
        }
    }
}

#[async_trait]
impl EventSourced for JobState {
    type Id = JobId;
    type Error = JobError;
    type Command = JobCommand;
    type Event = JobEvent;
    type Materialized = Table;
    type Jobs = Nil;

    const MATERIALIZED_VIEW: Table = Table("job_queue_projection");
    // Rebuild legacy checkpoints before routing claims by their persisted delivery stage.
    const SCHEMA_VERSION: u64 = 4;
    const AGGREGATE_TYPE: &'static str = JOB_AGGREGATE_TYPE;
    const COMPACTION_POLICY: CompactionPolicy = CompactionPolicy::Retain;
    const SNAPSHOT_SIZE: usize = 10;

    fn originate(event: &JobEvent) -> Option<Self> {
        match event {
            JobEvent::Enqueued {
                route,
                kind,
                payload,
                run_at,
            } if !matches!(route, Some(Route::Delivery(_))) => Some(Self::Pending {
                route: route.clone(),
                kind: kind.clone(),
                payload: payload.clone(),
                run_at: *run_at,
                attempt: 0,
                claims: 0,
            }),
            _ => None,
        }
    }

    fn evolve(entity: &Self, event: &JobEvent) -> Result<Option<Self>, JobError> {
        use JobEvent::{
            Completed, LeaseRenewed, Rescheduled, RetryScheduled, Succeeded, VerdictSealed,
        };
        use JobState::{Claimed, Dead, Done, Pending};
        use Route::{Delivery, Entity, Keyed};
        use Verdict::{Exhausted, Rejected, Success};

        let next = match (entity, event) {
            // Claim or lease-expiry re-claim: adopt the new claim, count it, keep
            // the attempt: a crash is not a failed attempt.
            (
                Pending {
                    route,
                    kind,
                    payload,
                    run_at,
                    attempt,
                    claims,
                }
                | Claimed {
                    route,
                    kind,
                    payload,
                    run_at,
                    attempt,
                    claims,
                    ..
                },
                JobEvent::Claimed {
                    exhaustion,
                    worker,
                    claim_id,
                    lease_until,
                },
            ) => Claimed {
                route: match (route, exhaustion) {
                    (Some(Entity), Some(DeadReason::Abandoned)) if *claims > 0 => {
                        Some(Delivery(Exhausted {
                            reason: DeadReason::Abandoned,
                            detail: "claim budget exhausted".to_owned(),
                        }))
                    }
                    (_, None) => route.clone(),
                    (_, Some(_)) => return Ok(None),
                },
                kind: kind.clone(),
                payload: payload.clone(),
                worker: worker.clone(),
                claim_id: claim_id.clone(),
                lease_until: *lease_until,
                run_at: *run_at,
                attempt: *attempt,
                claims: if exhaustion.is_some() || matches!(route, Some(Delivery(_))) {
                    *claims
                } else {
                    claims.checked_add(1).ok_or(JobError::ClaimOverflow)?
                },
            },
            (
                Claimed {
                    route,
                    kind,
                    payload,
                    worker,
                    claim_id: owner,
                    lease_until: current_deadline,
                    run_at,
                    attempt,
                    claims,
                },
                LeaseRenewed {
                    claim_id,
                    lease_until,
                },
            ) if owner == claim_id && current_deadline < lease_until => Claimed {
                route: route.clone(),
                kind: kind.clone(),
                payload: payload.clone(),
                worker: worker.clone(),
                claim_id: owner.clone(),
                lease_until: *lease_until,
                run_at: *run_at,
                attempt: *attempt,
                claims: *claims,
            },
            (
                Claimed {
                    kind,
                    payload,
                    route: Some(Entity),
                    run_at,
                    attempt,
                    ..
                },
                VerdictSealed { verdict },
            ) => Pending {
                route: Some(Delivery(verdict.clone())),
                kind: kind.clone(),
                payload: payload.clone(),
                run_at: *run_at,
                attempt: *attempt,
                claims: 0,
            },
            (
                Claimed {
                    kind,
                    route: Some(Keyed { .. }),
                    ..
                },
                Completed {
                    verdict: Success(_),
                },
            )
            | (
                Claimed {
                    kind,
                    route: None | Some(Delivery(Success(_))),
                    ..
                },
                Succeeded,
            ) => Done { kind: kind.clone() },
            (
                Claimed {
                    kind,
                    route: Some(Keyed { .. }),
                    ..
                },
                Completed {
                    verdict: Rejected(_),
                },
            ) => Dead {
                kind: kind.clone(),
                reason: DeadReason::Rejected,
            },
            (
                Claimed {
                    kind,
                    payload,
                    route,
                    claims,
                    attempt: previous,
                    ..
                },
                RetryScheduled {
                    run_at, attempt, ..
                },
            ) if match route {
                None => true,
                Some(Entity | Keyed { .. }) => previous.checked_add(1) == Some(*attempt),
                Some(Delivery(_)) => false,
            } =>
            {
                Pending {
                    route: route.clone(),
                    kind: kind.clone(),
                    payload: payload.clone(),
                    run_at: *run_at,
                    attempt: *attempt,
                    claims: *claims,
                }
            }
            // A defer is a productive checkpoint, not a failure: keep the attempt,
            // re-arm run_at, and reset the claim budget so a poller may defer
            // indefinitely (the budget only catches claims with no outcome).
            (
                Claimed {
                    kind,
                    payload,
                    route,
                    attempt,
                    ..
                },
                Rescheduled { run_at },
            ) => Pending {
                route: route.clone(),
                kind: kind.clone(),
                payload: payload.clone(),
                run_at: *run_at,
                attempt: *attempt,
                claims: 0,
            },
            (Pending { kind, .. } | Claimed { kind, .. }, JobEvent::Dead { reason, .. })
                if entity.accepts_dead_letter(reason) =>
            {
                Dead {
                    kind: kind.clone(),
                    reason: reason.clone(),
                }
            }
            // Any other event for this state is a corrupt stream; surface it
            // loudly rather than silently no-op.
            _ => return Ok(None),
        };

        Ok(Some(next))
    }

    async fn initialize(_command: JobCommand) -> Result<crate::Effect<Self>, JobError> {
        // Jobs are born from the enqueue flush (a raw `Enqueued` append), never a
        // command. An ack of a vanished job is a harmless no-op.
        crate::dispatch::uneventful()
    }

    async fn transition(&self, command: JobCommand) -> Result<crate::Effect<Self>, JobError> {
        use DeadReason::RetriesExhausted;
        use JobCommand::{Kill, Record, Reschedule, RetrySchedule, Succeed};
        use JobEvent::{Completed, Dead, Rescheduled, RetryScheduled, Succeeded, VerdictSealed};
        use Route::{Delivery, Entity, Keyed};
        use Verdict::{Exhausted, Rejected, Success};

        let Self::Claimed {
            claim_id: held,
            route,
            ..
        } = self
        else {
            return Err(JobError::Fenced);
        };
        if held != command.claim_id() {
            return Err(JobError::Fenced);
        }
        let event = match (route, command) {
            (Some(Entity), Record { verdict, .. }) => VerdictSealed { verdict },
            (
                Some(Keyed { .. }),
                Record {
                    verdict: verdict @ (Success(_) | Rejected(_)),
                    ..
                },
            ) => Completed { verdict },
            (_, Reschedule { run_at, .. }) => Rescheduled { run_at },
            (Some(Delivery(Rejected(_))), Succeed { .. }) => Dead {
                reason: DeadReason::Rejected,
                error: "operation rejected".to_owned(),
            },
            (Some(Delivery(Exhausted { reason, detail })), Succeed { .. }) => Dead {
                reason: reason.clone(),
                error: detail.clone(),
            },
            (None | Some(Delivery(Success(_))), Succeed { .. }) => Succeeded,
            (
                Some(Entity),
                Kill {
                    reason: RetriesExhausted,
                    error,
                    ..
                },
            ) => VerdictSealed {
                verdict: Exhausted {
                    reason: RetriesExhausted,
                    detail: error,
                },
            },
            (
                None | Some(Keyed { .. }),
                Kill {
                    reason: RetriesExhausted,
                    error,
                    ..
                },
            ) => Dead {
                reason: RetriesExhausted,
                error,
            },
            (None, Kill { reason, error, .. }) => Dead { reason, error },
            (
                None | Some(Entity | Keyed { .. }),
                RetrySchedule {
                    run_at,
                    attempt,
                    error,
                    ..
                },
            ) => RetryScheduled {
                run_at,
                attempt,
                error,
            },
            _ => return Err(JobError::UnsupportedSettlement),
        };

        if let Completed { verdict } | VerdictSealed { verdict } = &event {
            let has_nul = match verdict {
                Success(value) | Rejected(value) => contains_nul(value),
                Exhausted { detail, .. } => detail.contains('\0'),
            };

            if has_nul {
                return Err(JobError::InvalidVerdict(
                    "PostgreSQL JSONB cannot store U+0000".to_owned(),
                ));
            }

            let invalid = |error: serde_json::Error| JobError::InvalidVerdict(error.to_string());
            checked_json(&event).map_err(invalid)?;
            if matches!(event, VerdictSealed { .. }) {
                let next = Self::evolve(self, &event)?.ok_or(JobError::UnsupportedSettlement)?;
                checked_json(&Lifecycle::Live(next)).map_err(invalid)?;
            }
        }

        Ok(crate::Effect::Events(vec![event]))
    }
}

/// Check the full envelope: the JSON text decoder counts the enclosing objects
/// against its recursion limit, unlike deserialization from an in-memory value.
fn checked_json<T: Serialize>(value: &T) -> serde_json::Result<String> {
    let text = serde_json::to_string(value)?;
    serde_json::from_str::<serde_json::Value>(&text)?;
    Ok(text)
}

// Inspect decoded strings so a literal backslash followed by u0000 remains valid.
fn contains_nul(json: &serde_json::Value) -> bool {
    use serde_json::Value::{Array, Bool, Null, Number, Object, String};

    match json {
        Array(items) => items.iter().any(contains_nul),
        Object(fields) => fields
            .iter()
            .any(|(key, value)| key.contains('\0') || contains_nul(value)),
        String(text) => text.contains('\0'),
        Null | Bool(_) | Number(_) => false,
    }
}

/// The strongly-typed success payload of a claim, handed back to the worker (and
/// carried opaquely through [`crate::EventBackend::claim`] as its `Won`).
pub(crate) struct WonClaim {
    /// Sequence of the appended `Claimed` event; the renew/ack key.
    pub(crate) claim_seq: i64,
    /// This claim attempt's id; the ack fence key.
    pub(crate) claim_id: ClaimId,
    /// Initial operational lease deadline, in Unix milliseconds.
    pub(crate) lease_until_ms: i64,
    /// Recorded failures so far.
    pub(crate) attempt: u32,
    /// The job arguments, folded from state.
    pub(crate) args: serde_json::Value,
    /// Persisted stage authorized for the worker.
    pub(crate) route: Option<Route>,
}

/// A fully-resolved enqueue (id + run_at computed), drained from the per-command
/// buffer and flushed by the event repository in the commit transaction.
pub(crate) struct EnqueueRequest {
    /// Record the protocol selected by dispatch, if any.
    pub(crate) route: Option<Route>,
    /// The new job's id (a fresh ULID).
    pub(crate) job_id: JobId,
    /// The job kind.
    pub(crate) kind: JobKind,
    /// The job arguments.
    pub(crate) payload: serde_json::Value,
    /// When the job becomes runnable (Unix epoch milliseconds).
    pub(crate) run_at_ms: i64,
}

/// Pure es-side errors building enqueue/claim payloads (no backend specifics).
#[derive(Debug, thiserror::Error)]
pub enum JobStoreError {
    /// A job event/state could not be JSON-encoded.
    #[error("failed to encode a job payload")]
    Encode(#[from] serde_json::Error),
    /// A requested delay exceeds the representable range.
    #[error("job delay exceeds the representable range")]
    DelayOverflow,
    /// A millisecond instant cannot be represented by the durable job event.
    #[error("job instant is out of range: {0}")]
    InvalidInstant(i64),
}

/// Serialized renewal and its derived queue payload for one atomic write.
#[doc(hidden)]
pub struct PreparedJobRenewal {
    /// Canonical lease extension at the next stream sequence.
    pub event: SerializedEvent,
    /// Folded queue payload after applying the renewal.
    pub payload: String,
}

/// Plans an extension from the folded checkpoint of a verified current claim.
/// Returns no event when the deadline already covers the requested instant.
#[doc(hidden)]
pub fn plan_job_renewal(
    job_id: JobId,
    checkpoint: &ClaimRead,
    deadline_ms: i64,
) -> Result<Option<PreparedJobRenewal>, JobSettlementFoldError> {
    let state: Lifecycle<JobState> = serde_json::from_str(&checkpoint.payload)?;

    let Lifecycle::Live(
        ref claimed @ JobState::Claimed {
            ref claim_id,
            lease_until,
            ..
        },
    ) = state
    else {
        return Err(JobSettlementFoldError::NotClaimed);
    };

    if deadline_ms <= lease_until.timestamp_millis() {
        return Ok(None);
    }

    let deadline =
        DateTime::from_timestamp_millis(deadline_ms).ok_or(JobSettlementFoldError::InvalidEvent)?;

    let sequence = checkpoint
        .version
        .checked_add(1)
        .and_then(|version| usize::try_from(version).ok())
        .filter(|sequence| *sequence > 0)
        .ok_or(JobSettlementFoldError::InvalidEvent)?;

    let renewal = JobEvent::LeaseRenewed {
        claim_id: claim_id.clone(),
        lease_until: deadline,
    };

    let next = JobState::evolve(claimed, &renewal)?.ok_or(JobSettlementFoldError::InvalidEvent)?;

    Ok(Some(PreparedJobRenewal {
        event: renewal.serialized(job_id, sequence)?,
        payload: serde_json::to_string(&Lifecycle::Live(next))?,
    }))
}

/// A canonical job outcome to apply to an encoded queue checkpoint.
#[doc(hidden)]
pub struct JobSettlement(JobEvent);

impl JobSettlement {
    /// Identifies a settlement command's outcome, excluding enqueue and claim events.
    pub fn from_events(events: &[SerializedEvent]) -> Result<Option<Self>, JobSettlementFoldError> {
        use JobEvent::{
            Claimed, Completed, Dead, Enqueued, LeaseRenewed, Rescheduled, RetryScheduled,
            Succeeded, VerdictSealed,
        };

        let Some(first) = events
            .first()
            .filter(|event| event.aggregate_type == JOB_AGGREGATE_TYPE)
        else {
            return Ok(None);
        };

        if events.len() != 1 {
            return Err(JobSettlementFoldError::InvalidEvent);
        }

        let event: JobEvent = serde_json::from_value(first.payload.clone())?;

        if first.event_type != event.type_name() || first.event_version != event.event_version() {
            return Err(JobSettlementFoldError::InvalidEvent);
        }

        match event {
            Enqueued { .. } | Claimed { .. } | LeaseRenewed { .. } => Ok(None),
            VerdictSealed { .. }
            | Completed { .. }
            | Succeeded
            | RetryScheduled { .. }
            | Rescheduled { .. }
            | Dead { .. } => Ok(Some(Self(event))),
        }
    }

    /// Folds the outcome into the current live claim using the existing job transitions.
    pub fn fold(self, checkpoint: &str) -> Result<String, JobSettlementFoldError> {
        let state: Lifecycle<JobState> = serde_json::from_str(checkpoint)?;

        let Lifecycle::Live(claim @ JobState::Claimed { .. }) = state else {
            return Err(JobSettlementFoldError::NotClaimed);
        };

        let next =
            JobState::evolve(&claim, &self.0)?.ok_or(JobSettlementFoldError::InvalidEvent)?;

        Ok(serde_json::to_string(&Lifecycle::Live(next))?)
    }
}

/// An invalid settlement event or encoded queue checkpoint.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
#[doc(hidden)]
pub enum JobSettlementFoldError {
    /// The storage key is not a canonical job identifier.
    #[error("invalid job stream identifier")]
    InvalidJobId,
    /// The batch is not one canonical job outcome event.
    #[error("invalid job settlement event")]
    InvalidEvent,
    /// The queue checkpoint does not contain a live claim.
    #[error("job settlement requires a claimed queue checkpoint")]
    NotClaimed,
    /// Encoding or decoding the durable job data failed.
    #[error("invalid job settlement JSON")]
    Json(#[from] serde_json::Error),
    /// The job transition rejected the outcome.
    #[error("cannot apply job settlement")]
    Apply(#[source] Box<dyn std::error::Error + Send + Sync>),
}

impl From<JobError> for JobSettlementFoldError {
    fn from(source: JobError) -> Self {
        Self::Apply(Box::new(source))
    }
}

impl From<JobSettlementFoldError> for cqrs_es::persist::PersistenceError {
    fn from(source: JobSettlementFoldError) -> Self {
        Self::UnknownError(Box::new(source))
    }
}

/// Selects the durable stages a worker can settle before it acquires a lease.
#[doc(hidden)]
#[derive(Clone, Copy)]
pub enum ClaimAdapter {
    /// Lightweight standalone jobs and language-neutral consumers.
    Ordinary,
    /// Native entity execution and delivery-only claims.
    Entity,
    /// Native registered handlers with a reserved operation key.
    Keyed,
}

impl ClaimAdapter {
    pub(crate) fn accepts(self, route: Option<&Route>) -> bool {
        use ClaimAdapter::{Entity, Keyed, Ordinary};

        matches!(
            (self, route),
            (Ordinary, None)
                | (Entity, Some(Route::Entity | Route::Delivery(_)))
                | (Keyed, Some(Route::Keyed { .. }))
        )
    }
}

/// Decides what a claim transaction should do, given the row it re-read in-txn.
///
/// The runnable check uses the event-derived deadline in the locked checkpoint.
pub(crate) fn plan_claim(
    job_id: JobId,
    read: Option<ClaimRead>,
    worker: &WorkerId,
    now_ms: i64,
    lease_ms: i64,
    max_claims: u32,
    accepts: impl FnOnce(Option<&Route>) -> bool,
) -> ClaimDecision<WonClaim> {
    use JobState::{Claimed, Dead, Done, Pending};

    let Some(read) = read else {
        return ClaimDecision::Skip;
    };

    let lifecycle: Lifecycle<JobState> = match serde_json::from_str(&read.payload) {
        Ok(lifecycle) => lifecycle,
        Err(error) => {
            error!(
                %job_id,
                ?error,
                "job_queue_projection payload undecodable; needs rebuild"
            );
            return ClaimDecision::Skip;
        }
    };

    let Lifecycle::Live(state) = lifecycle else {
        return ClaimDecision::Skip;
    };

    let runnable = match &state {
        Pending { run_at, .. } => run_at.timestamp_millis() <= now_ms,
        Claimed { lease_until, .. } => lease_until.timestamp_millis() < now_ms,
        Done { .. } | Dead { .. } => false,
    };

    if !runnable {
        return ClaimDecision::Skip;
    }

    let (kind, route, claims) = match &state {
        Pending {
            kind,
            route,
            claims,
            ..
        }
        | Claimed {
            kind,
            route,
            claims,
            ..
        } => (kind, route, *claims),
        Done { .. } | Dead { .. } => return ClaimDecision::Skip,
    };

    if !accepts(route.as_ref()) {
        return ClaimDecision::Skip;
    }

    let Some(claim_seq) = read.version.checked_add(1) else {
        error!(%job_id, "job claim sequence overflow");
        return ClaimDecision::Skip;
    };

    let Ok(claim_seq_usize) = usize::try_from(claim_seq) else {
        error!(%job_id, claim_seq, "job claim sequence out of range");
        return ClaimDecision::Skip;
    };

    use Route::{Delivery, Entity, Keyed};

    let exhaustion = match route {
        Some(Entity) if claims >= max_claims => Some(DeadReason::Abandoned),
        None | Some(Keyed { .. }) if claims >= max_claims => {
            return plan_abandon(job_id, kind, claim_seq_usize);
        }
        None | Some(Entity | Keyed { .. } | Delivery(_)) => None,
    };

    let Some(lease_until_ms) = now_ms.checked_add(lease_ms) else {
        error!(%job_id, now_ms, lease_ms, "job lease instant out of range");
        return ClaimDecision::Skip;
    };

    let Ok(lease_until) = instant_from_millis(lease_until_ms) else {
        error!(%job_id, lease_until_ms, "job lease instant out of range");
        return ClaimDecision::Skip;
    };

    let claim_id = ClaimId::new();

    let claimed = JobEvent::Claimed {
        exhaustion,
        worker: worker.clone(),
        claim_id: claim_id.clone(),
        lease_until,
    };

    let Ok(Some(new_state)) = JobState::evolve(&state, &claimed) else {
        error!(%job_id, "invalid job claim transition");
        return ClaimDecision::Skip;
    };

    let (Ok(event), Ok(payload_str)) = (
        claimed.serialized(job_id, claim_seq_usize),
        serde_json::to_string(&Lifecycle::Live(new_state.clone())),
    ) else {
        error!(%job_id, "failed to encode Claimed");
        return ClaimDecision::Skip;
    };

    let Claimed {
        payload,
        attempt,
        route,
        ..
    } = new_state
    else {
        return ClaimDecision::Skip;
    };

    ClaimDecision::Claim {
        event,
        payload: payload_str,
        lease_until_ms,
        won: WonClaim {
            claim_seq,
            claim_id,
            lease_until_ms,
            attempt,
            args: payload,
            route,
        },
    }
}

fn plan_abandon(job_id: JobId, kind: &JobKind, claim_seq_usize: usize) -> ClaimDecision<WonClaim> {
    let dead = JobEvent::Dead {
        reason: DeadReason::Abandoned,
        error: "claim budget exhausted".to_string(),
    };

    let (Ok(event), Ok(payload_str)) = (
        dead.serialized(job_id, claim_seq_usize),
        serde_json::to_string(&Lifecycle::<JobState>::Live(JobState::Dead {
            kind: kind.clone(),
            reason: DeadReason::Abandoned,
        })),
    ) else {
        error!(%job_id, "failed to encode Dead{{Abandoned}}");
        return ClaimDecision::Skip;
    };
    ClaimDecision::Abandon {
        event,
        payload: payload_str,
    }
}

fn instant_from_millis(millis: i64) -> Result<DateTime<Utc>, JobStoreError> {
    DateTime::from_timestamp_millis(millis).ok_or(JobStoreError::InvalidInstant(millis))
}

/// Builds the `Enqueued` event (sequence 1) for an [`EnqueueRequest`].
pub(crate) fn enqueued_event(request: &EnqueueRequest) -> Result<SerializedEvent, JobStoreError> {
    Ok(JobEvent::Enqueued {
        route: request.route.clone(),
        kind: request.kind.clone(),
        payload: request.payload.clone(),
        run_at: instant_from_millis(request.run_at_ms)?,
    }
    .serialized(request.job_id, 1)?)
}

/// Builds the seed `job_queue_projection` projection payload (version 1) for an enqueue:
/// `Lifecycle::Live(Pending)`.
pub(crate) fn pending_seed_payload(request: &EnqueueRequest) -> Result<String, JobStoreError> {
    Ok(checked_json(&Lifecycle::Live(JobState::Pending {
        route: request.route.clone(),
        kind: request.kind.clone(),
        payload: request.payload.clone(),
        run_at: instant_from_millis(request.run_at_ms)?,
        attempt: 0,
        claims: 0,
    }))?)
}

/// A dispatched job awaiting flush at the next commit, produced only by
/// [`crate::DispatchedJob::dispatch`] and buffered only by the framework
/// (`Lifecycle::handle`).
pub(crate) struct PendingPush {
    pub(crate) job_id: JobId,
    pub(crate) job: Box<dyn ErasedJob>,
    pub(crate) delay: Option<Duration>,
}

/// Receipt for a batch of prepared jobs.
///
/// Call [`Self::mark_committed`] only after the transaction that wrote these
/// jobs commits. On failure, drop the receipt so the original entries remain
/// eligible for preparation.
pub struct PreparedPendingJobs {
    requests: Vec<EnqueueRequest>,
    acknowledgements: Vec<Arc<AtomicBool>>,
}

struct PendingBufferEntry {
    push: PendingPush,
    committed: Arc<AtomicBool>,
}

/// Type erasure over a dispatched [`crate::Job`] so the pending buffer can
/// hold heterogeneous job types; the flush needs only the routing kind and
/// the encoded payload.
pub(crate) trait ErasedJob: Send {
    /// Native dispatches carry an origin unless explicitly keyed.
    fn route(&self) -> Route {
        Route::Entity
    }

    fn kind(&self) -> JobKind;
    fn encode(&self) -> Result<serde_json::Value, serde_json::Error>;
}

impl<J: crate::Job> ErasedJob for J {
    fn kind(&self) -> JobKind {
        JobKind::new(<J as crate::Job>::KIND)
    }

    fn encode(&self) -> Result<serde_json::Value, serde_json::Error> {
        serde_json::to_value(self)
    }
}

impl PreparedPendingJobs {
    /// Moves the encoded requests into an engine commit while retaining their source buffer.
    pub(crate) fn take_requests(&mut self) -> Vec<EnqueueRequest> {
        std::mem::take(&mut self.requests)
    }

    /// Marks the committed pushes so the next preparation prunes them from the buffer.
    pub fn mark_committed(self) {
        for acknowledgement in self.acknowledgements {
            acknowledgement.store(true, Ordering::Release);
        }
    }
}

tokio::task_local! {
    /// Per-command buffer whose entries are acknowledged only after a successful commit.
    static PENDING_JOBS: RefCell<Vec<PendingBufferEntry>>;
}

/// Runs `command_execution` with a fresh pending-job scope active, so the
/// framework's [`buffer`] of a [`crate::Effect::Dispatch`] lands where the
/// repository's [`prepare_pending`] can prepare it for the event transaction.
/// After the transaction succeeds, [`PreparedPendingJobs::mark_committed`]
/// acknowledges only the prepared entries.
pub(crate) async fn with_pending_scope<Output>(
    command_execution: impl Future<Output = Output>,
) -> Output {
    PENDING_JOBS
        .scope(RefCell::new(Vec::new()), command_execution)
        .await
}

/// Buffers a dispatched job onto the active pending scope. Called only by
/// `Lifecycle::handle` while `Store::send` holds the scope open; an inactive
/// scope is a framework bug, and the error MUST fail the command so the
/// `Dispatched` event is never committed without its enqueue.
pub(crate) fn buffer(push: PendingPush) -> Result<(), DispatchNotBuffered> {
    PENDING_JOBS
        .try_with(|pending| {
            pending.borrow_mut().push(PendingBufferEntry {
                push,
                committed: Arc::new(AtomicBool::new(false)),
            });
        })
        .map_err(|_| DispatchNotBuffered)
}

/// A job dispatch could not be buffered because no command scope was active.
/// Surfacing this fails the command, preserving the ADR-0009 invariant that a
/// `Dispatched` event and its enqueue commit together or not at all.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
#[error("job dispatch buffered outside a command scope")]
pub struct DispatchNotBuffered;

/// Prepares the pending jobs without clearing their task-local buffer. The
/// caller marks the batch committed only after its database transaction
/// succeeds, leaving the original pushes available after any failure.
pub(crate) fn prepare_pending() -> Result<PreparedPendingJobs, JobStoreError> {
    let prepared = PENDING_JOBS.try_with(|pending| {
        let mut pending = pending.borrow_mut();
        pending.retain(|entry| !entry.committed.load(Ordering::Acquire));
        let requests = pending
            .iter()
            .map(|entry| {
                let push = &entry.push;
                Ok(EnqueueRequest {
                    route: Some(push.job.route()),
                    job_id: push.job_id,
                    kind: push.job.kind(),
                    payload: push.job.encode()?,
                    run_at_ms: resolve_run_at_ms(push.delay)?,
                })
            })
            .collect::<Result<Vec<_>, JobStoreError>>()?;
        let acknowledgements = pending
            .iter()
            .map(|entry| Arc::clone(&entry.committed))
            .collect();
        Ok::<_, JobStoreError>(PreparedPendingJobs {
            requests,
            acknowledgements,
        })
    });
    prepared.unwrap_or_else(|_| {
        Ok(PreparedPendingJobs {
            requests: Vec::new(),
            acknowledgements: Vec::new(),
        })
    })
}

/// Drains the per-command pending-job buffer into [`EnqueueRequest`]s for tests
/// and non-transactional inspection. Production commits use [`prepare_pending`]
/// so a failed transaction cannot lose buffered jobs.
#[cfg(test)]
pub(crate) fn take_pending() -> Result<Vec<EnqueueRequest>, JobStoreError> {
    let mut pending = prepare_pending()?;
    let requests = pending.take_requests();
    pending.mark_committed();
    Ok(requests)
}

/// Builds a standalone [`EnqueueRequest`] (fresh ULID, resolved `run_at`) for one
/// `job` -- the reactor / poller / job-chain enqueue path, without the
/// command-scope buffer [`prepare_pending`] flushes.
pub(crate) fn enqueue_request<J: StandaloneJob>(
    job: &J,
    delay: Option<Duration>,
) -> Result<EnqueueRequest, JobStoreError> {
    Ok(EnqueueRequest {
        route: None,
        job_id: JobId::new(),
        kind: JobKind::new(J::KIND),
        payload: serde_json::to_value(job)?,
        run_at_ms: resolve_run_at_ms(delay)?,
    })
}

/// Resolves a job's `run_at` (epoch millis) from an optional delay-from-now.
fn resolve_run_at_ms(delay: Option<Duration>) -> Result<i64, JobStoreError> {
    let run_at = match delay {
        None => Utc::now(),
        Some(delay) => {
            Utc::now()
                + chrono::Duration::from_std(delay).map_err(|_| JobStoreError::DelayOverflow)?
        }
    };
    Ok(run_at.timestamp_millis())
}

#[cfg(test)]
mod tests {
    use std::convert::Infallible;
    use std::future::ready;

    use proptest::prelude::*;
    use serde::{Deserialize, Serialize};

    use super::*;

    #[test]
    fn write_only_verdicts_cannot_enter_settlement() {
        #[derive(Debug, PartialEq, Serialize, Deserialize)]
        enum Response {
            Readable,
            #[serde(skip_deserializing)]
            WriteOnly,
        }

        for outcome in [
            Ok(JobOutcome::Done(Response::WriteOnly)),
            Err(JobFailure::Terminal(Response::WriteOnly)),
        ] {
            let ctx = JobContext::default();
            ctx.record(outcome).unwrap();
            assert!(matches!(ctx.verdict.get(), Some(Err(_))));
        }
    }

    #[test]
    fn verdicts_requiring_borrowed_json_cannot_enter_settlement() {
        #[derive(Debug, PartialEq, Serialize)]
        struct Response(String);

        impl<'de> Deserialize<'de> for Response {
            fn deserialize<D: serde::Deserializer<'de>>(decoder: D) -> Result<Self, D::Error> {
                <&str>::deserialize(decoder).map(|text| Self(text.to_owned()))
            }
        }

        for outcome in [
            Ok(JobOutcome::Done(Response("ok".to_owned()))),
            Err(JobFailure::Terminal(Response("rejected".to_owned()))),
        ] {
            let ctx = JobContext::default();
            ctx.record(outcome).unwrap();
            assert!(matches!(ctx.verdict.get(), Some(Err(error)) if error.is_data()));
        }
    }

    #[test]
    fn jsonb_normalization_cannot_change_a_sealed_verdict() {
        let ctx = JobContext::default();
        let value = serde_json::json!({"samples": [1e18]});
        ctx.record::<_, ()>(Ok(JobOutcome::Done(value))).unwrap();

        assert!(matches!(ctx.verdict.get(), Some(Err(error)) if error.is_data()));
    }

    #[test]
    fn lossy_verdicts_cannot_enter_settlement() {
        let value: Option<Option<u32>> = Some(None);
        for outcome in [
            Ok(JobOutcome::Done(value)),
            Err(JobFailure::Terminal(value)),
        ] {
            let ctx = JobContext::default();
            ctx.record(outcome).unwrap();
            assert!(matches!(ctx.verdict.get(), Some(Err(_))));
        }
    }

    #[test]
    fn replay_cannot_start_with_delivery_or_abandonment() {
        use JobEvent::{Claimed, Enqueued};
        use Route::{Delivery, Entity};

        let enqueue = |route| Enqueued {
            route: Some(route),
            kind: JobKind::new("receipt"),
            payload: serde_json::Value::Null,
            run_at: at(0),
        };

        let pending = JobState::originate(&enqueue(Entity)).unwrap();
        let abandonment = Claimed {
            exhaustion: Some(DeadReason::Abandoned),
            worker: WorkerId::new("worker"),
            claim_id: ClaimId::new(),
            lease_until: at(10),
        };

        assert!(JobState::evolve(&pending, &abandonment).unwrap().is_none());
        let delivery = Delivery(Verdict::Success(serde_json::Value::Null));
        assert!(JobState::originate(&enqueue(delivery)).is_none());
    }

    fn deep_value() -> serde_json::Value {
        use serde_json::Value::{Array, Null};

        (0..126).fold(Null, |value, _| Array(vec![value]))
    }

    #[test]
    fn enqueue_rejects_unreadable_json_envelopes() {
        use serde_json::Value::Null;

        for (request, payload) in [(deep_value(), Null), (Null, deep_value())] {
            let seed = EnqueueRequest {
                route: Some(Route::Keyed {
                    key: DispatchKey("receipt".to_owned()),
                    request,
                }),
                job_id: JobId::new(),
                kind: JobKind::new("receipt"),
                payload,
                run_at_ms: 0,
            };

            assert!(matches!(
                pending_seed_payload(&seed),
                Err(JobStoreError::Encode(_))
            ));
        }
    }

    #[tokio::test]
    async fn unreadable_verdict_envelopes_cannot_settle_a_claim() {
        use Route::{Entity, Keyed};

        for stage in [
            Entity,
            Keyed {
                key: DispatchKey("receipt".to_owned()),
                request: serde_json::Value::Null,
            },
        ] {
            let mut state = claimed("worker", 1);
            let JobState::Claimed { route, .. } = &mut state else {
                panic!("expected a claim");
            };

            *route = Some(stage);
            let record = JobCommand::Record {
                claim_id: ClaimId("worker".to_owned()),
                verdict: Verdict::Success(deep_value()),
            };

            assert!(matches!(
                state.transition(record).await,
                Err(JobError::InvalidVerdict(_))
            ));
        }
    }

    #[test]
    fn replay_rejects_dead_letters_without_a_matching_execution() {
        use DeadReason::{Abandoned, Rejected, RetriesExhausted};
        use JobState::{Claimed, Pending};
        use Route::{Delivery, Keyed};

        let pending = Pending {
            route: Some(Keyed {
                key: DispatchKey("receipt".to_owned()),
                request: serde_json::Value::Null,
            }),
            kind: JobKind::new("receipt"),
            payload: serde_json::Value::Null,
            run_at: at(0),
            attempt: 0,
            claims: 0,
        };

        let mut delivery = claimed("worker", 1);
        let Claimed { route, .. } = &mut delivery else {
            panic!("expected a claim");
        };

        *route = Some(Delivery(Verdict::Success(serde_json::Value::Null)));
        for (state, reason) in [
            (&pending, Abandoned),
            (&pending, RetriesExhausted),
            (&delivery, Rejected),
        ] {
            let event = JobEvent::Dead {
                reason,
                error: "unexpected".to_owned(),
            };

            assert!(JobState::evolve(state, &event).unwrap().is_none());
        }
    }

    #[test]
    fn settlement_rejects_job_batches_starting_with_enqueue_or_claim() {
        let job_id = JobId::new();
        let instant = DateTime::UNIX_EPOCH;
        for first in [
            JobEvent::Enqueued {
                route: None,
                kind: JobKind::new("example"),
                payload: serde_json::Value::Null,
                run_at: instant,
            },
            JobEvent::Claimed {
                exhaustion: None,
                worker: WorkerId::new("worker"),
                claim_id: ClaimId::new(),
                lease_until: instant,
            },
        ] {
            let first = first.serialized(job_id, 1).unwrap();
            let outcome = JobEvent::Succeeded.serialized(job_id, 2).unwrap();
            assert!(matches!(
                JobSettlement::from_events(&[first, outcome]),
                Err(JobSettlementFoldError::InvalidEvent)
            ));
        }
    }

    #[derive(Debug, Serialize, Deserialize)]
    enum SendEmail {
        Welcome { address: String },
        Reminder { address: String },
    }

    struct TestPendingJob;

    impl ErasedJob for TestPendingJob {
        fn kind(&self) -> JobKind {
            JobKind::new("test-pending")
        }

        fn encode(&self) -> Result<serde_json::Value, serde_json::Error> {
            Ok(serde_json::json!({ "payload": "test" }))
        }
    }

    impl StandaloneJob for SendEmail {
        type Input = ();
        type Output = ();
        type Error = Infallible;

        const WORKER_NAME: &'static str = "send-email";
        const KIND: &'static str = "send-email";
        const TERMINAL_FAILURE_MSG: &'static str = "Job failed after retries";

        fn label(&self) -> Label {
            match self {
                Self::Welcome { address } => Label::new(format!("welcome:{address}")),
                Self::Reminder { address } => Label::new(format!("reminder:{address}")),
            }
        }

        fn perform(
            &self,
            _ctx: &JobContext,
            _input: &(),
        ) -> impl Future<Output = Result<JobOutcome<()>, JobFailure<Infallible>>> + Send {
            ready(Ok(JobOutcome::Done(())))
        }
    }

    fn at(secs: i64) -> DateTime<Utc> {
        DateTime::from_timestamp(secs, 0).expect("valid timestamp")
    }

    fn claimed(claim_id: &str, claims: u32) -> JobState {
        JobState::Claimed {
            route: None,
            kind: JobKind::new("send-email"),
            payload: serde_json::json!({}),
            worker: WorkerId::new("w"),
            claim_id: ClaimId(claim_id.to_string()),
            lease_until: at(100),
            run_at: at(0),
            attempt: 0,
            claims,
        }
    }

    #[tokio::test]
    async fn committed_batch_preserves_jobs_buffered_after_prepare() {
        with_pending_scope(async {
            let committed_job_id = JobId::new();
            buffer(PendingPush {
                job_id: committed_job_id,
                job: Box::new(TestPendingJob),
                delay: None,
            })
            .unwrap();

            let mut prepared = prepare_pending().unwrap();
            let committed = prepared.take_requests();
            assert_eq!(committed.len(), 1);
            assert_eq!(committed[0].job_id, committed_job_id);

            let later_job_id = JobId::new();
            tokio::task::yield_now().await;
            buffer(PendingPush {
                job_id: later_job_id,
                job: Box::new(TestPendingJob),
                delay: None,
            })
            .unwrap();

            prepared.mark_committed();

            let remaining = take_pending().unwrap();
            assert_eq!(remaining.len(), 1);
            assert_eq!(remaining[0].job_id, later_job_id);
        })
        .await;
    }

    #[tokio::test]
    async fn commit_receipt_acknowledges_its_original_scope_inside_another_scope() {
        with_pending_scope(async {
            buffer(PendingPush {
                job_id: JobId::new(),
                job: Box::new(TestPendingJob),
                delay: None,
            })
            .unwrap();
            let prepared = prepare_pending().unwrap();
            let inner_id = JobId::new();

            with_pending_scope(async {
                buffer(PendingPush {
                    job_id: inner_id,
                    job: Box::new(TestPendingJob),
                    delay: None,
                })
                .unwrap();
                prepared.mark_committed();
                let remaining = take_pending().unwrap();
                assert_eq!(remaining.len(), 1);
                assert_eq!(remaining[0].job_id, inner_id);
            })
            .await;

            assert_eq!(take_pending().unwrap().len(), 0);
        })
        .await;
    }

    #[tokio::test]
    async fn commit_receipt_can_complete_after_its_command_scope_ends() {
        let prepared = with_pending_scope(async {
            buffer(PendingPush {
                job_id: JobId::new(),
                job: Box::new(TestPendingJob),
                delay: None,
            })
            .unwrap();
            prepare_pending().unwrap()
        })
        .await;

        prepared.mark_committed();
        assert_eq!(take_pending().unwrap().len(), 0);
    }

    #[test]
    fn label_reflects_variant_and_renders_via_display() {
        let welcome = SendEmail::Welcome {
            address: "a@example.com".to_string(),
        };
        let reminder = SendEmail::Reminder {
            address: "b@example.com".to_string(),
        };

        assert_eq!(welcome.label().to_string(), "welcome:a@example.com");
        assert_eq!(reminder.label().to_string(), "reminder:b@example.com");
    }

    #[tokio::test]
    async fn transition_fences_a_foreign_claim_and_succeeds_for_the_owner() {
        let state = claimed("claim-a", 1);

        let fenced = state
            .transition(JobCommand::Succeed {
                claim_id: ClaimId("claim-b".to_string()),
            })
            .await;
        assert!(matches!(fenced, Err(JobError::Fenced)));

        let owned = state
            .transition(JobCommand::Succeed {
                claim_id: ClaimId("claim-a".to_string()),
            })
            .await
            .unwrap();
        let crate::Effect::Events(events) = owned else {
            panic!("expected events");
        };
        assert_eq!(events, vec![JobEvent::Succeeded]);
    }

    #[test]
    fn only_ordinary_workers_can_reclaim_an_unrouted_job() {
        use ClaimAdapter::{Entity, Ordinary};
        use ClaimDecision::{Claim, Skip};

        let id = JobId::new();
        let payload = serde_json::to_string(&Lifecycle::Live(claimed("first", 1))).unwrap();
        let reclaim = |adapter: ClaimAdapter| {
            let read = ClaimRead {
                version: 2,
                payload: payload.clone(),
                lease_until_ms: None,
            };

            plan_claim(
                id,
                Some(read),
                &WorkerId::new("replacement"),
                101_000,
                1,
                2,
                |route| adapter.accepts(route),
            )
        };

        assert!(matches!(reclaim(Entity), Skip));
        assert!(matches!(reclaim(Ordinary), Claim { .. }));
    }

    #[tokio::test]
    async fn exhausted_entity_claims_only_deliver_the_same_abandonment() {
        use JobState::Claimed;
        use Route::{Delivery, Entity};

        let mut state = claimed("first", 1);
        let Claimed { route, .. } = &mut state else {
            panic!("expected active claim")
        };
        *route = Some(Entity);

        let id = JobId::new();
        let mut payload = serde_json::to_string(&Lifecycle::Live(state)).unwrap();
        for version in 2..=4 {
            use Verdict::{Exhausted, Success};

            let read = ClaimRead {
                version,
                payload,
                lease_until_ms: None,
            };
            let ClaimDecision::Claim {
                won,
                payload: checkpoint,
                ..
            } = plan_claim(
                id,
                Some(read),
                &WorkerId::new("replacement"),
                101_000 + version * 10,
                1,
                1,
                |route| ClaimAdapter::Entity.accepts(route),
            )
            else {
                panic!("delivery remains runnable past the execution cap");
            };

            assert!(matches!(
                won.route,
                Some(Delivery(Exhausted {
                    reason: DeadReason::Abandoned,
                    ..
                }))
            ));

            let Lifecycle::Live(current) =
                serde_json::from_str::<Lifecycle<JobState>>(&checkpoint).unwrap()
            else {
                panic!("expected a live delivery claim");
            };

            let contradictory = JobCommand::Record {
                claim_id: won.claim_id,
                verdict: Success(serde_json::Value::Null),
            };
            assert!(matches!(
                current.transition(contradictory).await,
                Err(JobError::UnsupportedSettlement)
            ));
            payload = checkpoint;
        }
    }

    #[test]
    fn evolve_claim_increments_claims_and_retains_the_recorded_lease() {
        let pending = JobState::Pending {
            route: None,
            kind: JobKind::new("send-email"),
            payload: serde_json::json!({}),
            run_at: at(0),
            attempt: 0,
            claims: 0,
        };
        let event = JobEvent::Claimed {
            exhaustion: None,
            worker: WorkerId::new("w"),
            claim_id: ClaimId("c".to_string()),
            lease_until: at(100),
        };

        let next = JobState::evolve(&pending, &event).unwrap().unwrap();
        let encoded = serde_json::to_value(&next).unwrap();

        assert_eq!(
            encoded["Claimed"]["lease_until"],
            serde_json::json!(100_000)
        );

        let JobState::Claimed {
            claims, claim_id, ..
        } = next
        else {
            panic!("expected Claimed");
        };
        assert_eq!(claims, 1);
        assert_eq!(claim_id, ClaimId("c".to_string()));
    }

    #[test]
    fn renewal_requires_the_exact_job_stream_key() {
        let key = "01HF7YAT000000000000000001";
        let job_id = JobId::from_stream_key(key).unwrap();

        assert_eq!(job_id.to_string(), key);

        for invalid in ["not-a-job", &key.to_ascii_lowercase()] {
            assert!(matches!(
                JobId::from_stream_key(invalid),
                Err(JobSettlementFoldError::InvalidJobId)
            ));
        }
    }

    #[test]
    fn lease_renewal_advances_only_the_deadline_of_the_current_claim() {
        let state = claimed("current", 3);

        let renewal = JobEvent::LeaseRenewed {
            claim_id: ClaimId("current".to_owned()),
            lease_until: at(200),
        };

        let mut expected = state.clone();

        let JobState::Claimed { lease_until, .. } = &mut expected else {
            panic!("expected claimed state");
        };
        *lease_until = at(200);

        assert_eq!(JobState::evolve(&state, &renewal).unwrap(), Some(expected));

        let foreign_renewal = JobEvent::LeaseRenewed {
            claim_id: ClaimId("previous".to_owned()),
            lease_until: at(200),
        };

        assert_eq!(JobState::evolve(&state, &foreign_renewal).unwrap(), None);

        let shortened = JobEvent::LeaseRenewed {
            claim_id: ClaimId("current".to_owned()),
            lease_until: at(99),
        };

        assert_eq!(JobState::evolve(&state, &shortened).unwrap(), None);
    }

    #[test]
    fn routed_retries_require_one_more_failed_attempt() {
        use JobState::{Claimed, Pending};
        use Route::{Entity, Keyed};

        for execution in [
            Entity,
            Keyed {
                key: DispatchKey("receipt".to_owned()),
                request: serde_json::Value::Null,
            },
        ] {
            let pending = Pending {
                route: Some(execution.clone()),
                kind: JobKind::new("send-email"),
                payload: serde_json::json!({}),
                run_at: at(50),
                attempt: 2,
                claims: 1,
            };

            for (previous, recorded, expected) in [
                (0, 0, None),
                (1, 3, None),
                (u32::MAX, 0, None),
                (1, 2, Some(pending)),
            ] {
                let mut state = claimed("worker", 1);
                let Claimed { route, attempt, .. } = &mut state else {
                    panic!("expected a claim");
                };

                *route = Some(execution.clone());
                *attempt = previous;
                let event = JobEvent::RetryScheduled {
                    run_at: at(50),
                    attempt: recorded,
                    error: "transient".to_owned(),
                };

                assert_eq!(
                    JobState::evolve(&state, &event).unwrap(),
                    expected,
                    "{execution:?}: {previous} -> {recorded}"
                );
            }
        }
    }

    #[test]
    fn evolve_retry_preserves_claims_and_returns_to_pending() {
        let state = claimed("c", 3);
        let event = JobEvent::RetryScheduled {
            run_at: at(50),
            attempt: 1,
            error: "boom".to_string(),
        };

        let next = JobState::evolve(&state, &event).unwrap().unwrap();
        let JobState::Pending {
            claims, attempt, ..
        } = next
        else {
            panic!("expected Pending");
        };
        assert_eq!(claims, 3);
        assert_eq!(attempt, 1);
    }

    proptest! {
        #[test]
        fn claiming_preserves_attempt_and_increments_claims(
            attempt in any::<u32>(),
            claims in 0..u32::MAX,
            payload in any::<i64>(),
        ) {
            let pending = JobState::Pending {
                route: None,
                kind: JobKind::new("property-job"),
                payload: serde_json::json!(payload),
                run_at: at(0),
                attempt,
                claims,
            };
            let event = JobEvent::Claimed {
                exhaustion: None,
                worker: WorkerId::new("property-worker"),
                claim_id: ClaimId("property-claim".to_string()),
                lease_until: at(100),
            };

            let evolved = JobState::evolve(&pending, &event);

            match evolved {
                Ok(Some(JobState::Claimed {
                    payload: next_payload,
                    attempt: next_attempt,
                    claims: next_claims,
                    ..
                })) => {
                    prop_assert_eq!(next_payload, serde_json::json!(payload));
                    prop_assert_eq!(next_attempt, attempt);
                    prop_assert_eq!(next_claims, claims + 1);
                }
                other => prop_assert!(false, "expected claimed state, got {other:?}"),
            }
        }

        #[test]
        fn retry_preserves_claim_budget_and_records_attempt(
            claims in any::<u32>(),
            next_attempt in any::<u32>(),
            run_at in -1_000_i64..1_000_i64,
        ) {
            let state = claimed("property-claim", claims);
            let event = JobEvent::RetryScheduled {
                run_at: at(run_at),
                attempt: next_attempt,
                error: "transient".to_string(),
            };

            let evolved = JobState::evolve(&state, &event);

            match evolved {
                Ok(Some(JobState::Pending {
                    attempt,
                    claims: next_claims,
                    ..
                })) => {
                    prop_assert_eq!(attempt, next_attempt);
                    prop_assert_eq!(next_claims, claims);
                }
                other => prop_assert!(false, "expected pending state, got {other:?}"),
            }
        }

        #[test]
        fn defer_resets_claim_budget_without_counting_attempt(
            claims in any::<u32>(),
            attempt in any::<u32>(),
            run_at in -1_000_i64..1_000_i64,
        ) {
            let state = JobState::Claimed {
                route: None,
                kind: JobKind::new("property-job"),
                payload: serde_json::json!({}),
                worker: WorkerId::new("property-worker"),
                claim_id: ClaimId("property-claim".to_string()),
                lease_until: at(100),
                run_at: at(0),
                attempt,
                claims,
            };
            let event = JobEvent::Rescheduled { run_at: at(run_at) };

            let evolved = JobState::evolve(&state, &event);

            match evolved {
                Ok(Some(JobState::Pending {
                    attempt: next_attempt,
                    claims: next_claims,
                    ..
                })) => {
                    prop_assert_eq!(next_attempt, attempt);
                    prop_assert_eq!(next_claims, 0);
                }
                other => prop_assert!(false, "expected pending state, got {other:?}"),
            }
        }
    }
}
