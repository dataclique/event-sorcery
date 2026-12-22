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

pub(crate) mod delivery;
mod lifecycle;
pub(super) mod recovery;
pub(super) mod runtime;
pub(super) mod store;
pub(super) mod worker;

use chrono::{DateTime, Utc};
use cqrs_es::DomainEvent;
use cqrs_es::persist::SerializedEvent;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use std::cell::RefCell;
use std::fmt::Debug;
use std::future::Future;
use std::io::{self, Write};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tracing::error;
use ulid::Ulid;

use event_sorcery_core::JOB_AGGREGATE_TYPE;

use crate::EventSourced;
use crate::dispatch::DeliveryPolicy;
use crate::lifecycle::Lifecycle;
use store::{ClaimDecision, ClaimRead};

pub(crate) use lifecycle::{JobCommand, JobError, JobEvent, JobState};

/// A persisted operation. The worker checks uncertain earlier attempts before repeating it.
pub trait Job: Clone + Debug + PartialEq + Serialize + DeserializeOwned + Send + 'static {
    /// Dependency bundle injected into [`perform`](Self::perform) and
    /// [`check`](Self::check).
    type Input: Send + Sync + 'static;

    /// Result of a successful operation. For independent and entity dispatches,
    /// this must round-trip through owned JSON and fit PostgreSQL JSONB.
    /// A failed round trip leaves the execution unsettled. The next worker calls
    /// [`check`](Self::check) unless the execution claim budget is exhausted.
    type Output: Clone + Debug + PartialEq + Serialize + DeserializeOwned + Send + 'static;

    /// A definitive business rejection. The same storage requirements as
    /// [`Output`](Self::Output) apply. A codec error is not a rejection.
    type Error: std::error::Error
        + Clone
        + Debug
        + PartialEq
        + Serialize
        + DeserializeOwned
        + Send
        + Sync
        + 'static;

    /// Caller ID within this kind. Its display must be stable and injective.
    /// Use [`crate::Never`] for jobs enqueued without a caller ID.
    type Id: Clone + std::fmt::Display + Sync + Send + 'static;

    /// Stable identifier for this job kind, recorded on the `Enqueued` event
    /// and used to route a job to the worker that runs it.
    const KIND: &'static str;

    /// Make the external call for the FIRST time. Only ever invoked when no
    /// prior execution of this job can have reached the external system.
    ///
    /// Return [`JobOutcome::Done`] when the outcome is known immediately, or
    /// [`JobOutcome::Defer`] when the call was submitted and the outcome must
    /// be polled ([`check`](Self::check) runs next). Derive the
    /// external-boundary idempotency key from [`JobContext::job_id`], never
    /// the attempt number.
    fn perform(
        &self,
        ctx: &JobContext,
        input: &Self::Input,
    ) -> impl Future<Output = Result<JobOutcome<Self::Output>, JobFailure<Self::Error>>> + Send;

    /// Determine the fate of an earlier execution -- typically by querying the
    /// external system with the idempotency key. Invoked instead of
    /// [`perform`](Self::perform) whenever a prior execution might have reached
    /// the external system.
    fn check(
        &self,
        ctx: &JobContext,
        input: &Self::Input,
    ) -> impl Future<Output = Result<JobStatus<Self::Output>, JobFailure<Self::Error>>> + Send;
}

/// The verdict of [`Job::check`]: what happened to the earlier execution
/// whose fate was unknown.
#[derive(Debug)]
pub enum JobStatus<Output> {
    /// The earlier submission landed; this is its outcome.
    Completed(Output),
    /// The earlier execution provably never reached the external system; the
    /// framework authorizes a fresh [`perform`](Job::perform).
    NotStarted,
    /// Cannot tell yet -- re-run reconciliation after this delay, without
    /// counting an attempt (maps onto [`JobOutcome::Defer`]).
    Unknown(Duration),
}

/// Canonical job stream identity: a kind and caller ID, or a generated ULID.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize)]
#[serde(transparent)]
pub struct JobId(Arc<str>);

impl JobId {
    /// Encode a caller ID in the namespace of its job kind.
    pub fn for_job<J: Job>(id: &J::Id) -> serde_json::Result<Self> {
        serde_json::to_string(&(J::KIND, id.to_string())).map(|text| Self(text.into()))
    }

    /// Reject noncanonical stream names rather than redirecting a write.
    #[doc(hidden)]
    pub fn from_stream_key(key: &str) -> Result<Self, JobSettlementFoldError> {
        key.parse()
    }

    /// Mint an identity for work without a caller-supplied ID.
    #[must_use]
    pub fn new() -> Self {
        Self(Ulid::new().to_string().into())
    }
}

impl Default for JobId {
    fn default() -> Self {
        Self::new()
    }
}

impl std::fmt::Display for JobId {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl std::str::FromStr for JobId {
    type Err = JobSettlementFoldError;

    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        use JobSettlementFoldError::InvalidJobId;

        if raw.starts_with('[') {
            let pair: (String, String) = serde_json::from_str(raw).map_err(|_| InvalidJobId)?;
            if serde_json::to_string(&pair)? != raw {
                return Err(InvalidJobId);
            }
        } else if raw.parse::<Ulid>()?.to_string() != raw {
            return Err(InvalidJobId);
        }

        Ok(Self(raw.into()))
    }
}

impl<'de> Deserialize<'de> for JobId {
    fn deserialize<D: serde::Deserializer<'de>>(decoder: D) -> Result<Self, D::Error> {
        String::deserialize(decoder)?
            .parse()
            .map_err(serde::de::Error::custom)
    }
}

/// Durable execution context a worker hands to [`Job::perform`], captured at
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
    pub(crate) stream: Option<crate::StreamIdentity>,
    /// Handler result passed to the fenced acknowledgement layer.
    pub(crate) verdict: Arc<std::sync::OnceLock<Result<Verdict, Arc<VerdictCodecError>>>>,
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum VerdictCodecError {
    #[error(transparent)]
    Json(#[from] serde_json::Error),
    #[error("verdict changed during serialization")]
    Lossy,
}

/// JSONB prints decimals in fixed notation and preserves explicit fractional zeros.
struct JsonbNumbers;

impl serde_json::ser::Formatter for JsonbNumbers {
    fn write_f64<W: Write + ?Sized>(&mut self, writer: &mut W, value: f64) -> io::Result<()> {
        let text = serde_json::to_string(&value)?;
        if text.ends_with(".0") {
            writer.write_all(text.as_bytes())
        } else {
            write!(writer, "{value}")
        }
    }
}

/// Validate both the owned recovery decoder and the JSON text a backend returns.
pub(crate) fn survives_storage<T: DeserializeOwned + PartialEq>(
    value: &T,
    encoded: &serde_json::Value,
) -> serde_json::Result<bool> {
    let stored: serde_json::Value = serde_json::from_slice(&serde_json::to_vec(encoded)?)?;
    if stored != *encoded || serde_json::from_value::<T>(stored)? != *value {
        return Ok(false);
    }

    let mut jsonb = serde_json::Serializer::with_formatter(Vec::new(), JsonbNumbers);
    encoded.serialize(&mut jsonb)?;
    let recovered = serde_json::from_slice(&jsonb.into_inner())?;

    Ok(recovered == *encoded || serde_json::from_value::<T>(recovered)? == *value)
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
        ) -> Result<serde_json::Value, VerdictCodecError> {
            let encoded = serde_json::to_value(value)?;
            if !survives_storage(value, &encoded)? {
                return Err(VerdictCodecError::Lossy);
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
        self.job_id.clone()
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

/// What a [`Job::perform`] reports back to the worker (ADR-0007).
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

/// How a failed [`Job::perform`] must be treated -- chosen explicitly at every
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

/// Stable identifier for a job kind -- the [`Job::KIND`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct JobKind(String);

impl JobKind {
    /// Use the same stable name as the worker's [`Job::KIND`].
    pub fn new(kind: impl Into<String>) -> Self {
        Self(kind.into())
    }
}

/// Application name for a worker, distinct from the unique identity of a running instance.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerName(String);

impl WorkerName {
    /// Name the worker that will claim a job.
    pub fn new(name: impl Into<String>) -> Self {
        Self(name.into())
    }
}

/// Identifier of the worker holding a claim, recorded on `Claimed` for diagnostics.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct WorkerId(String);

impl WorkerId {
    /// A process-run-unique worker id: the name plus a fresh ULID.
    pub(crate) fn new(name: WorkerName) -> Self {
        let mut id = name.0;
        id.push(':');
        id.push_str(&Ulid::new().to_string());
        Self(id)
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

/// Diagnostic attached to a retry or dead letter. Only external errors are free-form.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
#[serde(tag = "kind")]
pub enum FailureDetail {
    /// The worker could not confirm an outcome within the claim budget.
    #[error("claim budget exhausted")]
    ClaimBudgetExhausted,
    /// The origin received a sealed business rejection.
    #[error("operation rejected")]
    OperationRejected,
    /// The handler exceeded its execution deadline.
    #[error("job execution exceeded {limit:?}")]
    ExecutionTimeout {
        /// Configured time allowed for this execution.
        limit: Duration,
    },
    /// Application, binding or middleware diagnostic, including historical text-only errors.
    #[serde(untagged)]
    #[error("{0}")]
    External(String),
}

/// Persisted worker authorization, absent for historical and lightweight jobs.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum Route {
    Independent,
    Entity,
    Delivery(Verdict),
}

impl Route {
    pub(crate) fn for_standalone(route: Option<&Self>) -> bool {
        route.is_none()
    }

    pub(crate) fn for_entity(route: Option<&Self>) -> bool {
        matches!(route, Some(Self::Entity | Self::Delivery(_)))
    }
}

/// A final operation result, independent of origin delivery.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum Verdict {
    Success(serde_json::Value),
    Rejected(serde_json::Value),
    Exhausted {
        reason: DeadReason,
        detail: FailureDetail,
    },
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

#[derive(Serialize, Deserialize)]
pub(super) struct EntityEnvelope {
    pub(super) stream: crate::StreamIdentity,
    pub(super) job: serde_json::Value,
}

impl EnqueueRequest {
    pub(crate) fn for_stream(self, stream: &crate::StreamIdentity) -> Result<Self, JobStoreError> {
        if !matches!(self.route, Some(Route::Entity)) {
            return Ok(self);
        }

        let payload = serde_json::to_value(EntityEnvelope {
            stream: stream.clone(),
            job: self.payload,
        })?;

        Ok(Self { payload, ..self })
    }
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

impl From<chrono::OutOfRangeError> for JobStoreError {
    fn from(_: chrono::OutOfRangeError) -> Self {
        Self::DelayOverflow
    }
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
    job_id: &JobId,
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

impl From<ulid::DecodeError> for JobSettlementFoldError {
    fn from(_: ulid::DecodeError) -> Self {
        Self::InvalidJobId
    }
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

/// Decides what a claim transaction should do, given the row it re-read in-txn.
///
/// The runnable check uses the event-derived deadline in the locked checkpoint.
pub(crate) fn plan_claim(
    job_id: &JobId,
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

    use Route::{Delivery, Entity, Independent};

    let exhaustion = match route {
        Some(Entity) if claims >= max_claims => Some(DeadReason::Abandoned),
        None | Some(Independent) if claims >= max_claims => {
            return plan_abandon(job_id, kind, claim_seq_usize);
        }
        None | Some(Entity | Independent | Delivery(_)) => None,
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

fn plan_abandon(job_id: &JobId, kind: &JobKind, claim_seq_usize: usize) -> ClaimDecision<WonClaim> {
    let dead = JobEvent::Dead {
        reason: DeadReason::Abandoned,
        error: FailureDetail::ClaimBudgetExhausted,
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
    .serialized(&request.job_id, 1)?)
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
    /// Native dispatches carry an origin unless dispatched independently.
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
                    job_id: push.job_id.clone(),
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
pub(crate) fn enqueue_request<J: Job>(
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
        Some(delay) => Utc::now()
            .checked_add_signed(chrono::Duration::from_std(delay)?)
            .ok_or(JobStoreError::DelayOverflow)?,
    };

    Ok(run_at.timestamp_millis())
}

#[cfg(test)]
mod tests {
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
            assert!(matches!(ctx.verdict.get(), Some(Err(error))
                if matches!(error.as_ref(), VerdictCodecError::Json(source) if source.is_data())));
        }
    }

    #[test]
    fn jsonb_normalization_cannot_change_a_sealed_verdict() {
        let ctx = JobContext::default();
        let value = serde_json::json!({"samples": [1e18]});
        ctx.record::<_, ()>(Ok(JobOutcome::Done(value))).unwrap();

        assert!(matches!(ctx.verdict.get(), Some(Err(error))
            if matches!(error.as_ref(), VerdictCodecError::Lossy)));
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
            worker: WorkerId::new(WorkerName::new("worker")),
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
        let payload = deep_value();
        {
            let seed = EnqueueRequest {
                route: Some(Route::Independent),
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
        use Route::{Entity, Independent};

        for stage in [Entity, Independent] {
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
        use Route::{Delivery, Independent};

        let pending = Pending {
            route: Some(Independent),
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
                error: FailureDetail::External("unexpected".to_owned()),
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
                worker: WorkerId::new(WorkerName::new("worker")),
                claim_id: ClaimId::new(),
                lease_until: instant,
            },
        ] {
            let first = first.serialized(&job_id, 1).unwrap();
            let outcome = JobEvent::Succeeded.serialized(&job_id, 2).unwrap();
            assert!(matches!(
                JobSettlement::from_events(&[first, outcome]),
                Err(JobSettlementFoldError::InvalidEvent)
            ));
        }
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

    fn at(secs: i64) -> DateTime<Utc> {
        DateTime::from_timestamp(secs, 0).expect("valid timestamp")
    }

    fn claimed(claim_id: &str, claims: u32) -> JobState {
        JobState::Claimed {
            route: None,
            kind: JobKind::new("send-email"),
            payload: serde_json::json!({}),
            worker: WorkerId::new(WorkerName::new("w")),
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
                job_id: committed_job_id.clone(),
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
                job_id: later_job_id.clone(),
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
                    job_id: inner_id.clone(),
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
        use ClaimDecision::{Claim, Skip};

        let id = JobId::new();
        let payload = serde_json::to_string(&Lifecycle::Live(claimed("first", 1))).unwrap();
        let reclaim = |accepts: fn(Option<&Route>) -> bool| {
            let read = ClaimRead {
                version: 2,
                payload: payload.clone(),
                lease_until_ms: None,
            };

            plan_claim(
                &id,
                Some(read),
                &WorkerId::new(WorkerName::new("replacement")),
                101_000,
                1,
                2,
                accepts,
            )
        };

        assert!(matches!(reclaim(Route::for_entity), Skip));
        assert!(matches!(reclaim(Route::for_standalone), Claim { .. }));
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
                &id,
                Some(read),
                &WorkerId::new(WorkerName::new("replacement")),
                101_000 + version * 10,
                1,
                1,
                Route::for_entity,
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
            worker: WorkerId::new(WorkerName::new("w")),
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
        use Route::{Entity, Independent};

        for execution in [Entity, Independent] {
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
                    error: FailureDetail::External("transient".to_owned()),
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
            error: FailureDetail::External("boom".to_string()),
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
                worker: WorkerId::new(WorkerName::new("property-worker")),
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
                error: FailureDetail::External("transient".to_string()),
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
                worker: WorkerId::new(WorkerName::new("property-worker")),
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
