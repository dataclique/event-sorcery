//! Durable, retryable jobs for event-sourced command side effects.
//!
//! `event-sorcery-job` owns [`Job`], [`JobRuntime`], [`PersistenceBackend`],
//! [`DispatchedJob`], the Apalis worker builder, and durable settlement
//! delivery back to originating entities.

pub(crate) mod delivery;
mod dispatch;
mod job;
mod lifecycle;
mod recovery;
mod runtime;
#[cfg(feature = "test-support")]
mod testing;
mod worker;

use cqrs_es::persist::SerializedEvent;
use std::future::Future;

use event_sorcery_core::{EventBackend, PreparedJob, StreamIdentity};

pub use dispatch::{
    DeliveryPolicy, DispatchEvent, DispatchFailure, DispatchOutcome, DispatchRefused,
    DispatchReplay, DispatchedJob, Fx, OriginDeliveryError, Settled, SettledFailure, fx, fx_marker,
    kickoff,
};
pub use job::{
    DeadReason, FailureDetail, Job, JobContext, JobFailure, JobId, JobKind, JobOutcome,
    JobSettlement, JobSettlementFoldError, JobStatus, JobStoreError, PreparedJobRenewal,
    WorkerName, plan_job_renewal,
};
pub use recovery::{Dispatch, DispatchError, DispatchResult, DispatchStatus, LoadError};
pub use runtime::{
    ClaimedJob, JobClaimHandle, JobClaimResult, JobEnqueueError, JobLeaseResult, JobRuntime,
    JobRuntimeError, JobSettlementResult, WorkerSettlementError,
};
#[cfg(feature = "test-support")]
pub use testing::{
    RecoveredJobQueryError, buffer_pending_job, plan_test_claim, recover_job_queue_row,
    with_pending_jobs,
};
pub use worker::{Backoff, Clock, JobScheduleError, WorkerConfig};
#[cfg(feature = "test-support")]
pub use worker::{process_test_task, test_job_poller};

#[doc(hidden)]
pub mod __worker {
    pub use apalis_core::monitor::Monitor;

    pub use crate::worker::register;
}

/// Persisted aggregate type shared by job events and queue adapters.
pub const JOB_AGGREGATE_TYPE: &str = "job";

/// Full persistence contract: event and view storage ([`EventBackend`]) plus
/// durable job queue operations.
pub trait PersistenceBackend: EventBackend {
    /// Backend-native error.
    type Error: std::error::Error + Send + Sync + 'static;

    /// Whether an unexpected settlement failure carries a lost commit
    /// acknowledgement.
    fn settlement_outcome_unknown(_source: &(dyn std::error::Error + 'static)) -> bool {
        false
    }

    /// Returns up to `limit` due job IDs for `kind` at `now_ms`.
    fn poll_due_jobs(
        &self,
        kind: &JobKind,
        now_ms: i64,
        order: JobPollOrder<'_>,
        limit: i64,
    ) -> impl Future<Output = Result<Vec<JobId>, Self::Error>> + Send;

    /// Claims one job in a single write-locked transaction.
    fn claim<Decide, Won>(
        &self,
        job_id: &str,
        decide: Decide,
    ) -> impl Future<Output = Result<ClaimOutcome<Won>, Self::Error>> + Send
    where
        Decide: FnOnce(Option<ClaimRead>) -> ClaimDecision<Won> + Send,
        Won: Send;

    /// Extends the current claim in Unix milliseconds atomically.
    fn renew(
        &self,
        job_id: &str,
        claim_seq: i64,
        new_lease_until_ms: i64,
    ) -> impl Future<Output = Result<LeaseRenewal, Self::Error>> + Send;

    /// Standalone durable enqueue: append the `Enqueued` event and seed its
    /// `job_queue_projection` row in the backend's own transaction.
    fn enqueue(
        &self,
        event: SerializedEvent,
        payload: String,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send;
}

/// Builds a language-neutral [`event_sorcery_core::PendingJob`] for the canonical
/// event-sourced job aggregate.
#[must_use]
pub fn pending_job(
    job_id: JobId,
    kind: impl Into<String>,
    payload: serde_json::Value,
    run_at_ms: i64,
) -> event_sorcery_core::PendingJob {
    let stream = StreamIdentity::new(JOB_AGGREGATE_TYPE, job_id.to_string());
    let request = job::EnqueueRequest {
        route: None,
        job_id,
        kind: JobKind::new(kind),
        payload,
        run_at_ms,
    };

    event_sorcery_core::PendingJob::from_builder(stream, move || {
        Ok(PreparedJob::new(
            job::enqueued_event(&request)?,
            job::pending_job_payload(&request)?,
        ))
    })
}

/// Ordering and cursor for polling due jobs from `job_queue_projection`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JobPollOrder<'a> {
    /// Oldest due jobs first (`run_at ASC, view_id ASC`).
    Oldest,
    /// Walk due jobs by `view_id ASC`, optionally strictly after a cursor.
    ById {
        /// Exclusive `view_id` cursor when continuing a scan.
        after: Option<&'a JobId>,
    },
}

/// The `job_queue_projection` row as the claim transaction re-reads it, raw.
pub struct ClaimRead {
    /// The last applied event sequence (the view version).
    pub version: i64,
    /// The serialized `Lifecycle<JobState>` projection payload.
    pub payload: String,
    /// Indexed copy of the event-derived deadline, in Unix milliseconds.
    pub lease_until_ms: Option<i64>,
}

/// What the crate's `plan_claim` decided after re-reading the row
/// in-transaction. `Won` is the crate's strongly-typed success payload, opaque
/// to the backend.
pub enum ClaimDecision<Won> {
    /// Win the claim: append `event` (a `Claimed`) at `event.sequence` (a
    /// uniqueness violation -> [`ClaimOutcome::Contended`]); then write the row
    /// `(version = event.sequence, payload, lease_until_ms)` ->
    /// [`ClaimOutcome::Won`].
    Claim {
        /// The `Claimed` event to compare-and-swap-append.
        event: SerializedEvent,
        /// The new `Lifecycle<JobState>` projection payload.
        payload: String,
        /// The lease to write on the projection row.
        lease_until_ms: i64,
        /// The strongly-typed result handed back on success.
        won: Won,
    },
    /// Dead-letter as abandoned (claim budget exhausted): append `event` (a
    /// `Dead`) then write the terminal row -> [`ClaimOutcome::Abandoned`].
    Abandon {
        /// The `Dead` event to append.
        event: SerializedEvent,
        /// The new `Lifecycle<JobState>` (Dead) projection payload.
        payload: String,
    },
    /// Gone, not runnable, or undecodable: roll back -> [`ClaimOutcome::Skip`].
    Skip,
}

/// Outcome of the claim transaction, carrying the crate's strongly-typed `Won`.
pub enum ClaimOutcome<Won> {
    /// Claimed; run it.
    Won(Won),
    /// Dead-lettered as abandoned; the slot is freed.
    Abandoned,
    /// A concurrent worker won the compare-and-swap.
    Contended,
    /// No longer runnable (terminated, re-claimed with a live lease, or gone).
    Skip,
}

/// Outcome of the lease renewal write.
pub enum LeaseRenewal {
    /// The same claim remains current and its deadline covers the requested instant.
    Held,
    /// The job was settled or the claim was replaced.
    Lost,
}

#[doc(hidden)]
pub mod __reexports {
    pub use event_sorcery_core::{Cons, Nil};
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use event_sorcery_core::{EngineError, EventSourced, decode_live_lifecycle};

    use super::*;
    use crate::lifecycle::{JobEvent, JobState};

    #[test]
    fn pending_job_queue_matches_the_state_derived_from_the_enqueue_event() {
        let id = JobId::new();
        let job = pending_job(id.clone(), "email", json!({"to": "customer"}), 1234);
        let prepared = job.prepare().unwrap();
        assert_eq!(
            job.stream(),
            StreamIdentity::new(JOB_AGGREGATE_TYPE, id.to_string())
        );
        assert_eq!(prepared.event.aggregate_id, id.to_string());
        assert_eq!(prepared.event.aggregate_type, JOB_AGGREGATE_TYPE);

        let event: JobEvent = serde_json::from_value(prepared.event.payload).unwrap();
        let queue = decode_live_lifecycle::<JobState>(&prepared.queue_payload).unwrap();
        assert_eq!(queue, JobState::originate(&event));
        assert!(
            matches!(queue, Some(JobState::Pending { route: None, kind, payload, run_at, attempt: 0, claims: 0 })
            if kind.as_str() == "email" && payload == json!({"to": "customer"}) && run_at.timestamp_millis() == 1234)
        );
    }

    #[test]
    fn invalid_enqueue_time_is_reported_at_preparation_with_its_original_value() {
        let job = pending_job(JobId::new(), "email", json!(null), i64::MAX);
        assert!(matches!(job.prepare(), Err(EngineError::JobFlush(source))
            if matches!(source.downcast_ref::<JobStoreError>(), Some(JobStoreError::InvalidInstant(i64::MAX)))));
    }
}
