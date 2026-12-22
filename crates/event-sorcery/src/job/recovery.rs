//! Recoverable standalone jobs. Registration supplies the handler, not the persisted payload.

use std::fmt::{self, Display};
use std::future::Future;
use std::marker::PhantomData;
use std::str::FromStr;
use std::sync::Arc;

use async_trait::async_trait;
use cqrs_es::persist::{PersistedEventRepository, PersistenceError, SerializedEvent};
use cqrs_es::{AggregateError, DomainEvent};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use crate::job::worker::WorkerJob;
use crate::job::{
    DispatchKey, ErasedJob, JobEvent, JobKind, JobState, PendingPush, Route, Verdict,
    survives_storage,
};
use crate::{
    CompactionPolicy, Effect, EventSourced, JobDispatch, Lifecycle, Never, Nil, ReconcileError,
    Store, StoreBuilder,
};
use crate::{
    DeadReason, EventBackend, JobContext, JobFailure, JobId, JobOutcome, JobRuntime, JobStatus,
    UnmaterializedStoreBackend,
};

/// An immutable payload generated for a caller-owned operation key.
pub trait KeyedJob: PartialEq + Serialize + DeserializeOwned + Send + Sync + 'static {
    /// Stable, globally unique worker routing name.
    const KIND: &'static str;
    /// Display must be stable and injective within this kind.
    type Key: Display + Sync;
    /// Immutable terms compared on every replay.
    type Request: Serialize + DeserializeOwned + Eq + Send;
    /// Successful result retained in job history. Must round-trip through JSON and fit JSONB.
    type Output: PartialEq + Serialize + DeserializeOwned + Send;
    /// A definitive business rejection. Must round-trip through JSON and fit JSONB.
    type Error: std::error::Error + PartialEq + Serialize + DeserializeOwned + Send + Sync + 'static;

    /// Generate a candidate without external effects. A concurrent winner may supersede it.
    fn generate(key: &Self::Key, request: &Self::Request, id: JobId) -> Self;
}

/// Worker dependencies for one persisted job type.
pub trait JobHandler<J: KeyedJob>: Send + Sync + 'static {
    /// Start the external operation using the durable job ID for idempotency.
    fn submit(
        &self,
        job: &J,
        ctx: &JobContext,
    ) -> impl Future<Output = Result<JobOutcome<J::Output>, JobFailure<J::Error>>> + Send;

    /// Resolve a possible prior submission before permitting another.
    fn reconcile(
        &self,
        job: &J,
        ctx: &JobContext,
    ) -> impl Future<Output = Result<JobStatus<J::Output>, JobFailure<J::Error>>> + Send;
}

/// Register as `Registered<Payload, Handler> => handler` in `build_supervised_worker!`.
/// Registration cannot bypass the key reservation by scheduling a standalone job.
///
/// ```compile_fail,E0277
/// use event_sorcery::{EventBackend, JobHandler, JobRuntime, KeyedJob, Registered};
/// async fn bypass<Backend: EventBackend, Payload: KeyedJob, Handler: JobHandler<Payload>>(
///     runtime: &JobRuntime<Backend>, job: Registered<Payload, Handler>,
/// ) {
///     let _ = runtime.enqueue_with_delay(job, std::time::Duration::ZERO).await;
/// }
/// ```
#[derive(Serialize, Deserialize)]
#[serde(transparent, bound = "Payload: KeyedJob")]
pub struct Registered<Payload, Handler>(Payload, #[serde(skip)] PhantomData<fn() -> Handler>);

/// The committed job, regardless of which caller won the reservation.
pub enum Dispatch<J: KeyedJob> {
    /// This request created the job.
    Created(RecoveredJob<J>),
    /// A previous or competing request created the job.
    Existing(RecoveredJob<J>),
}

/// One dispatch reconstructed from retained events.
#[derive(Debug)]
pub struct RecoveredJob<J: KeyedJob> {
    /// Durable identity shared by all retries.
    pub id: JobId,
    /// Original generated arguments.
    pub payload: J,
    /// Latest recorded state.
    pub status: DispatchStatus<J::Output, J::Error>,
}

/// A typed interpretation of job history.
#[derive(Debug, PartialEq, Eq)]
pub enum DispatchStatus<Output, Error> {
    /// No final result yet.
    Pending,
    /// Successfully completed, including unit and nullable outputs.
    Succeeded(Output),
    /// The handler definitively rejected the request.
    Rejected(Error),
    /// The execution budget ran out without a business verdict.
    Exhausted(DeadReason),
}

/// A failed lookup never implies absence.
#[derive(Debug, thiserror::Error)]
pub enum LoadError {
    /// The key index could not be opened.
    #[error(transparent)]
    Schema(#[from] ReconcileError),
    /// The reservation could not be read.
    #[error("dispatch reservation read failed")]
    Reservation(#[source] Box<dyn std::error::Error + Send + Sync>),
    /// Reading the retained job stream failed.
    #[error(transparent)]
    Storage(#[from] PersistenceError),
    /// The lookup key could not be encoded.
    #[error("could not encode dispatch key")]
    EncodeKey(#[from] serde_json::Error),
    /// Unreadable lifecycle envelope.
    #[error("job {0} could not decode event at sequence {1}")]
    DecodeEvent(JobId, usize, #[source] serde_json::Error),
    /// Unreadable caller terms.
    #[error("job {0} could not decode request at sequence 1")]
    DecodeRequest(JobId, #[source] serde_json::Error),
    /// Unreadable generated job.
    #[error("job {0} could not decode payload at sequence 1")]
    DecodePayload(JobId, #[source] serde_json::Error),
    /// Unreadable successful result.
    #[error("job {0} could not decode success at sequence {1}")]
    DecodeSuccess(JobId, usize, #[source] serde_json::Error),
    /// Unreadable business rejection.
    #[error("job {0} could not decode rejection at sequence {1}")]
    DecodeRejection(JobId, usize, #[source] serde_json::Error),
    /// The retained stream skipped a required event.
    #[error("job {id} expected event {expected}, found {actual}")]
    SequenceGap {
        /// Reserved job.
        id: JobId,
        /// Next contiguous sequence.
        expected: usize,
        /// Observed sequence.
        actual: usize,
    },
    /// The reservation was absent after the dispatch transaction.
    #[error("no reservation found after dispatch attempt for job {0}")]
    MissingReservation(JobId),
    /// The reservation points to an empty stream.
    #[error("reserved job {0} has no retained events")]
    MissingEvents(JobId),
    /// The event envelope disagrees with the requested stream or decoded event.
    #[error("job {0} has inconsistent event metadata at sequence {1}")]
    InvalidMetadata(JobId, usize),
    /// The initial event does not create a runnable job.
    #[error("job {0} has an invalid initial event at sequence 1")]
    InvalidOrigin(JobId),
    /// The enqueue route, key or kind disagrees with the reservation.
    #[error("job {0} does not match its reservation at sequence 1")]
    ReservationMismatch(JobId),
    /// The event is not legal in the preceding state.
    #[error("job {0} has an invalid transition at sequence {1}")]
    InvalidTransition(JobId, usize),
    /// Applying a retained event failed.
    #[error("job {0} failed to apply event at sequence {1}: {2}")]
    Apply(
        JobId,
        usize,
        #[source] Box<dyn std::error::Error + Send + Sync>,
    ),
    /// A business rejection was recorded without its typed verdict.
    #[error("job {0} lacks a rejection verdict at sequence {1}")]
    MissingVerdict(JobId, usize),
}

/// Failure to create or recover a dispatch.
#[derive(Debug, thiserror::Error)]
pub enum DispatchError {
    /// The immutable request cannot be decoded during recovery.
    #[error("encoded request cannot be decoded")]
    InvalidRequest(#[source] serde_json::Error),
    /// Encoding cannot preserve the immutable request.
    #[error("request changed during serialization")]
    LossyRequest,
    /// Encoding changes the generated arguments.
    #[error("generated payload changed during serialization")]
    LossyPayload,
    /// The candidate cannot be decoded by the registered worker.
    #[error("generated payload cannot be decoded")]
    InvalidPayload(#[source] serde_json::Error),
    /// Candidate data could not be persisted as JSON.
    #[error(transparent)]
    Encode(#[from] serde_json::Error),
    /// The atomic reservation and enqueue could not be confirmed.
    #[error("dispatch commit failed")]
    Commit(#[source] Box<dyn std::error::Error + Send + Sync>),
    /// A key cannot identify two different requests.
    #[error("dispatch key already reserved with different terms")]
    Conflict,
    /// Could not establish the committed dispatch.
    #[error(transparent)]
    Load(#[from] LoadError),
}

/// The single retained mapping event for a kind-scoped key. No operation state lives here.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(super) struct Reservation(JobId);

impl DomainEvent for Reservation {
    fn event_type(&self) -> String {
        "JobKeyReserved".to_owned()
    }

    fn event_version(&self) -> String {
        "1.0".to_owned()
    }
}

impl Display for DispatchKey {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl FromStr for DispatchKey {
    type Err = std::convert::Infallible;

    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        Ok(Self(raw.to_owned()))
    }
}

/// Only the winning command is buffered for atomic enqueue.
pub(super) struct Candidate {
    id: JobId,
    kind: JobKind,
    key: DispatchKey,
    request: serde_json::Value,
    payload: serde_json::Value,
}

impl ErasedJob for Candidate {
    fn route(&self) -> Route {
        Route::Keyed {
            key: self.key.clone(),
            request: self.request.clone(),
        }
    }

    fn kind(&self) -> JobKind {
        self.kind.clone()
    }

    fn encode(&self) -> Result<serde_json::Value, serde_json::Error> {
        Ok(self.payload.clone())
    }
}

#[async_trait]
impl EventSourced for Reservation {
    type Id = DispatchKey;
    type Error = Never;
    type Command = Candidate;
    type Event = Self;
    type Materialized = Nil;
    type Jobs = Nil;

    const MATERIALIZED_VIEW: Nil = Nil;
    const SCHEMA_VERSION: u64 = 1;
    const SNAPSHOT_SIZE: usize = 10;
    const AGGREGATE_TYPE: &'static str = "job_key";
    const COMPACTION_POLICY: CompactionPolicy = CompactionPolicy::Retain;

    fn originate(event: &Self) -> Option<Self> {
        Some(event.clone())
    }

    fn evolve(_: &Self, _: &Self) -> Result<Option<Self>, Never> {
        Ok(None)
    }

    async fn initialize(candidate: Candidate) -> Result<Effect<Self>, Never> {
        Ok(Effect::Dispatch(JobDispatch {
            event: Self(candidate.id),
            pending: PendingPush {
                job_id: candidate.id,
                job: Box::new(candidate),
                delay: None,
            },
        }))
    }

    async fn transition(&self, _: Candidate) -> Result<Effect<Self>, Never> {
        Ok(Effect::Events(Vec::new()))
    }
}

impl<Backend: EventBackend + UnmaterializedStoreBackend> JobRuntime<Backend> {
    /// Atomically reserve a kind-scoped key or return the original dispatch.
    pub async fn dispatch<J: KeyedJob>(
        &self,
        key: J::Key,
        request: J::Request,
    ) -> Result<Dispatch<J>, DispatchError> {
        use Dispatch::{Created, Existing};
        use DispatchError::{
            Commit, Conflict, InvalidPayload, InvalidRequest, LossyPayload, LossyRequest,
        };

        let index = dispatch_key::<J>(&key)?;
        if let Some((job, terms)) = self.recover::<J>(&index).await? {
            return if terms == request {
                Ok(Existing(job))
            } else {
                Err(Conflict)
            };
        }

        let terms = serde_json::to_value(&request)?;
        if !survives_storage(&request, &terms).map_err(InvalidRequest)? {
            return Err(LossyRequest);
        }

        let id = JobId::new();
        let generated = J::generate(&key, &request, id);
        let payload = serde_json::to_value(&generated)?;
        if !survives_storage(&generated, &payload).map_err(InvalidPayload)? {
            return Err(LossyPayload);
        }

        let candidate = Candidate {
            id,
            key: index.clone(),
            kind: JobKind::new(J::KIND),
            request: terms,
            payload,
        };

        match self
            .reservation_store()
            .await?
            .send(&index, candidate)
            .await
        {
            Ok(()) | Err(AggregateError::AggregateConflict) => {}
            Err(error) => return Err(Commit(Box::new(error))),
        }

        let (job, terms) = self
            .recover::<J>(&index)
            .await?
            .ok_or(LoadError::MissingReservation(id))?;
        if terms != request {
            return Err(Conflict);
        }

        Ok(if job.id == id {
            Created(job)
        } else {
            Existing(job)
        })
    }

    /// Recover the committed payload and result without consulting the polling row.
    pub async fn load<J: KeyedJob>(
        &self,
        key: &J::Key,
    ) -> Result<Option<RecoveredJob<J>>, LoadError> {
        let index = dispatch_key::<J>(key)?;
        Ok(self.recover::<J>(&index).await?.map(|(job, _)| job))
    }

    async fn reservation_store(&self) -> Result<&Store<Reservation, Backend>, LoadError> {
        let store = self
            .reservations
            .get_or_try_init(|| async {
                let open =
                    || StoreBuilder::<Reservation, _>::with_backend(self.backend.clone()).build();

                // A competing runtime may have registered the same schema after our read.
                match open().await {
                    Err(ReconcileError::Aggregate(AggregateError::AggregateConflict)) => {
                        open().await
                    }
                    result => result,
                }
            })
            .await?;

        Ok(store)
    }

    async fn recover<J: KeyedJob>(
        &self,
        key: &DispatchKey,
    ) -> Result<Option<(RecoveredJob<J>, J::Request)>, LoadError> {
        let Some(Reservation(id)) = self
            .reservation_store()
            .await?
            .load(key)
            .await
            .map_err(|error| LoadError::Reservation(Box::new(error)))?
        else {
            return Ok(None);
        };

        let events = self
            .backend
            .event_repo(CompactionPolicy::Retain)
            .get_events::<Lifecycle<JobState>>(&id.to_string())
            .await?;

        decode_history::<J>(key, id, events).map(Some)
    }
}

fn dispatch_key<J: KeyedJob>(key: &J::Key) -> Result<DispatchKey, serde_json::Error> {
    serde_json::to_string(&(J::KIND, key.to_string())).map(DispatchKey)
}

fn decode_event(id: JobId, expected: usize, row: SerializedEvent) -> Result<JobEvent, LoadError> {
    use LoadError::{DecodeEvent, InvalidMetadata, SequenceGap};

    if row.sequence != expected {
        return Err(SequenceGap {
            id,
            expected,
            actual: row.sequence,
        });
    }

    let event: JobEvent =
        serde_json::from_value(row.payload).map_err(|source| DecodeEvent(id, expected, source))?;

    if row.aggregate_id != id.to_string()
        || row.aggregate_type != JobState::AGGREGATE_TYPE
        || row.event_type != event.event_type()
        || row.event_version != event.event_version()
    {
        return Err(InvalidMetadata(id, expected));
    }

    Ok(event)
}

fn decode_history<J: KeyedJob>(
    key: &DispatchKey,
    id: JobId,
    events: Vec<SerializedEvent>,
) -> Result<(RecoveredJob<J>, J::Request), LoadError> {
    use LoadError::{
        Apply, DecodePayload, DecodeRequest, InvalidOrigin, InvalidTransition, MissingEvents,
        ReservationMismatch,
    };

    let mut rows = events.into_iter();
    let first = decode_event(id, 1, rows.next().ok_or(MissingEvents(id))?)?;
    let initial = JobState::originate(&first).ok_or(InvalidOrigin(id))?;
    let JobEvent::Enqueued {
        kind,
        payload,
        route: Some(Route::Keyed {
            key: stored,
            request,
        }),
        ..
    } = first
    else {
        return Err(ReservationMismatch(id));
    };

    if stored != *key || kind != JobKind::new(J::KIND) {
        return Err(ReservationMismatch(id));
    }

    let (_, last) = (2..)
        .zip(rows)
        .try_fold((initial, None), |(state, _), (sequence, row)| {
            let event = decode_event(id, sequence, row)?;
            let next = JobState::evolve(&state, &event)
                .map_err(|source| Apply(id, sequence, Box::new(source)))?
                .ok_or(InvalidTransition(id, sequence))?;

            Ok::<_, LoadError>((next, Some((sequence, event))))
        })?;

    let status = match last {
        None => DispatchStatus::Pending,
        Some((sequence, event)) => decode_status::<J>(id, sequence, event)?,
    };

    Ok((
        RecoveredJob {
            id,
            payload: serde_json::from_value(payload).map_err(|source| DecodePayload(id, source))?,
            status,
        },
        serde_json::from_value(request).map_err(|source| DecodeRequest(id, source))?,
    ))
}

fn decode_status<J: KeyedJob>(
    id: JobId,
    sequence: usize,
    event: JobEvent,
) -> Result<DispatchStatus<J::Output, J::Error>, LoadError> {
    use DispatchStatus::{Exhausted, Pending, Rejected, Succeeded};
    use JobEvent::{
        Claimed, Completed, Dead, Enqueued, LeaseRenewed, Rescheduled, RetryScheduled,
        VerdictSealed,
    };
    use LoadError::{DecodeRejection, DecodeSuccess, InvalidTransition, MissingVerdict};
    use Verdict::Success;

    Ok(match event {
        Completed {
            verdict: Success(value),
        } => Succeeded(
            serde_json::from_value(value).map_err(|source| DecodeSuccess(id, sequence, source))?,
        ),
        Completed {
            verdict: Verdict::Rejected(value),
        } => Rejected(
            serde_json::from_value(value)
                .map_err(|source| DecodeRejection(id, sequence, source))?,
        ),
        Dead {
            reason: DeadReason::Rejected,
            ..
        } => return Err(MissingVerdict(id, sequence)),
        Dead { reason, .. } => Exhausted(reason),
        Claimed { .. } | LeaseRenewed { .. } | Rescheduled { .. } | RetryScheduled { .. } => {
            Pending
        }
        Enqueued { .. }
        | JobEvent::Succeeded
        | VerdictSealed { .. }
        | Completed {
            verdict: Verdict::Exhausted { .. },
        } => return Err(InvalidTransition(id, sequence)),
    })
}

impl<Payload: KeyedJob, Handler: JobHandler<Payload>> WorkerJob<Self>
    for Registered<Payload, Handler>
{
    type Input = Handler;
    type Output = ();
    type Error = Payload::Error;

    const KIND: &'static str = Payload::KIND;
    const WORKER_NAME: &'static str = Payload::KIND;

    fn accepts(route: Option<&Route>) -> bool {
        matches!(route, Some(Route::Keyed { .. }))
    }

    async fn execute(
        self,
        ctx: JobContext,
        handler: Arc<Handler>,
    ) -> Result<JobOutcome<()>, JobFailure<Self::Error>> {
        use JobOutcome::{Defer, Done};
        use JobStatus::{Completed, NotStarted, Unknown};

        let execution = ctx.handler_context();
        let outcome = if ctx.is_first_execution() {
            handler.submit(&self.0, &execution).await
        } else {
            match handler.reconcile(&self.0, &execution).await {
                Ok(Completed(output)) => Ok(Done(output)),
                Ok(Unknown(delay)) => Ok(Defer(delay)),
                Ok(NotStarted) => handler.submit(&self.0, &execution).await,
                Err(error) => Err(error),
            }
        };

        ctx.record(outcome)
    }
}

#[cfg(test)]
mod tests {
    use chrono::DateTime;
    use serde_json::json;

    use super::*;
    use crate::job::{ClaimId, WorkerId};

    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct Export(u64);

    #[derive(Debug, PartialEq, Serialize, Deserialize, thiserror::Error)]
    #[error("invalid period")]
    struct InvalidPeriod;

    impl KeyedJob for Export {
        const KIND: &'static str = "export";
        type Key = u64;
        type Request = u32;
        type Output = String;
        type Error = InvalidPeriod;

        fn generate(key: &u64, _: &u32, _: JobId) -> Self {
            Self(*key)
        }
    }

    fn history(id: JobId, verdict: Verdict) -> Vec<SerializedEvent> {
        let events = [
            JobEvent::Enqueued {
                kind: JobKind::new(Export::KIND),
                payload: json!(23),
                route: Some(Route::Keyed {
                    key: dispatch_key::<Export>(&23).unwrap(),
                    request: json!(7),
                }),
                run_at: DateTime::UNIX_EPOCH,
            },
            JobEvent::Claimed {
                worker: WorkerId::new("export"),
                claim_id: ClaimId::new(),
                lease_until: DateTime::from_timestamp(60, 0).unwrap(),
                exhaustion: None,
            },
            JobEvent::Completed { verdict },
        ];

        (1..)
            .zip(events)
            .map(|(sequence, event)| event.serialized(id, sequence).unwrap())
            .collect()
    }

    #[test]
    fn replay_distinguishes_an_empty_result_from_an_unfinished_export() {
        let id = JobId::new();
        let key = dispatch_key::<Export>(&23).unwrap();
        let events = history(id, Verdict::Success(json!("")));
        let (pending, _) = decode_history::<Export>(&key, id, events[..2].to_vec()).unwrap();
        let (complete, request) = decode_history::<Export>(&key, id, events).unwrap();

        assert_eq!(pending.status, DispatchStatus::Pending);
        assert_eq!(complete.status, DispatchStatus::Succeeded(String::new()));
        assert_eq!(
            (complete.id, complete.payload, request),
            (id, Export(23), 7)
        );
    }

    #[test]
    fn replay_rejects_a_different_key_and_identifies_a_malformed_rejection() {
        let id = JobId::new();
        let events = history(id, Verdict::Rejected(json!(false)));
        let other = dispatch_key::<Export>(&24).unwrap();
        let key = dispatch_key::<Export>(&23).unwrap();

        assert!(matches!(
            decode_history::<Export>(&other, id, events.clone()),
            Err(LoadError::ReservationMismatch(found)) if found == id
        ));
        assert!(matches!(
            decode_history::<Export>(&key, id, events),
            Err(LoadError::DecodeRejection(found, 3, source)) if found == id && source.is_data()
        ));
    }
}
