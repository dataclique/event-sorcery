//! Typed dispatch and recovery from retained job events.

use cqrs_es::DomainEvent;
use cqrs_es::persist::{PersistedEventRepository, PersistenceError, SerializedEvent};

use super::{
    DispatchKey, EnqueueRequest, Job, JobEvent, JobKind, JobState, Route, Verdict, enqueued_event,
    pending_seed_payload, resolve_run_at_ms, survives_storage,
};
use crate::{
    CompactionPolicy, DeadReason, EventBackend, EventSourced, JobId, JobRuntime,
    JobSettlementFoldError, JobStoreError, Lifecycle,
};

/// The committed job, regardless of which caller won the reservation.
pub enum DispatchResult<J: Job> {
    /// This request created the job.
    Created(Dispatch<J>),
    /// A previous or competing request created the job.
    Existing(Dispatch<J>),
}

/// One dispatch reconstructed from retained events.
#[derive(Debug)]
pub struct Dispatch<J: Job> {
    /// Durable identity shared by all retries.
    pub id: JobId,
    /// Original job arguments.
    pub job: J,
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
    /// The backend could not look up the first event.
    #[error("dispatch lookup failed")]
    Lookup(#[source] Box<dyn std::error::Error + Send + Sync>),
    /// The indexed stream has a malformed ID.
    #[error(transparent)]
    InvalidId(#[from] JobSettlementFoldError),
    /// Reading the retained job stream failed.
    #[error(transparent)]
    Storage(#[from] PersistenceError),
    /// The lookup key could not be encoded.
    #[error("could not encode dispatch key")]
    EncodeKey(#[from] serde_json::Error),
    /// Unreadable lifecycle envelope.
    #[error("job {0} could not decode event at sequence {1}")]
    DecodeEvent(JobId, usize, #[source] serde_json::Error),
    /// Unreadable committed job.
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
    /// Encoding changes the job arguments.
    #[error("job payload changed during serialization")]
    LossyPayload,
    /// The candidate cannot be decoded by the registered worker.
    #[error("job payload cannot be decoded")]
    InvalidPayload(#[source] serde_json::Error),
    /// Candidate data could not be persisted as JSON.
    #[error(transparent)]
    Encode(#[from] serde_json::Error),
    /// The enqueue event or queue row could not be encoded.
    #[error(transparent)]
    Build(#[from] JobStoreError),
    /// The atomic enqueue could not be confirmed.
    #[error("dispatch commit failed")]
    Commit(#[source] Box<dyn std::error::Error + Send + Sync>),
    /// A key cannot identify two different requests.
    #[error("dispatch key already reserved with different terms")]
    Conflict,
    /// Could not establish the committed dispatch.
    #[error(transparent)]
    Load(#[from] LoadError),
}

impl<Backend: EventBackend> JobRuntime<Backend> {
    /// Atomically reserve a kind-scoped key or return the original dispatch.
    pub async fn dispatch<J: Job>(
        &self,
        key: J::Key,
        job: J,
    ) -> Result<DispatchResult<J>, DispatchError> {
        use DispatchError::{Commit, Conflict, InvalidPayload, LossyPayload};
        use DispatchResult::{Created, Existing};

        let index = dispatch_key::<J>(&key)?;
        let payload = serde_json::to_value(&job)?;

        if !survives_storage(&job, &payload).map_err(InvalidPayload)? {
            return Err(LossyPayload);
        }

        if let Some(existing) = self.recover::<J>(&index).await? {
            return if existing.job == job {
                Ok(Existing(existing))
            } else {
                Err(Conflict)
            };
        }

        let id = JobId::new();
        let request = EnqueueRequest {
            job_id: id,
            route: Some(Route::Keyed(index.clone())),
            kind: JobKind::new(J::KIND),
            run_at_ms: resolve_run_at_ms(None)?,
            payload,
        };

        let event = enqueued_event(&request)?;
        let seed = pending_seed_payload(&request)?;
        let result = self.backend.enqueue(event, seed).await;

        // A competing enqueue or a lost acknowledgement can leave a committed winner.
        let Some(committed) = self.recover::<J>(&index).await? else {
            result.map_err(|error| Commit(Box::new(error)))?;
            return Err(LoadError::MissingReservation(id).into());
        };

        if committed.job != job {
            return Err(Conflict);
        }

        Ok(if committed.id == id {
            Created(committed)
        } else {
            Existing(committed)
        })
    }

    /// Recover the committed payload and result without consulting the polling row.
    pub async fn load<J: Job>(&self, key: &J::Key) -> Result<Option<Dispatch<J>>, LoadError> {
        let index = dispatch_key::<J>(key)?;
        self.recover::<J>(&index).await
    }

    async fn recover<J: Job>(&self, key: &DispatchKey) -> Result<Option<Dispatch<J>>, LoadError> {
        let Some(stream) = self
            .backend
            .dispatched_job(key)
            .await
            .map_err(|error| LoadError::Lookup(Box::new(error)))?
        else {
            return Ok(None);
        };

        let id = JobId::from_stream_key(&stream)?;
        let events = self
            .backend
            .event_repo(CompactionPolicy::Retain)
            .get_events::<Lifecycle<JobState>>(&stream)
            .await?;

        decode_history::<J>(key, id, events).map(Some)
    }
}

fn dispatch_key<J: Job>(key: &J::Key) -> Result<DispatchKey, serde_json::Error> {
    DispatchKey::for_kind(J::KIND, key)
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

fn decode_history<J: Job>(
    key: &DispatchKey,
    id: JobId,
    events: Vec<SerializedEvent>,
) -> Result<Dispatch<J>, LoadError> {
    use LoadError::{
        Apply, DecodePayload, InvalidOrigin, InvalidTransition, MissingEvents, ReservationMismatch,
    };

    let mut rows = events.into_iter();
    let first = decode_event(id, 1, rows.next().ok_or(MissingEvents(id))?)?;
    let initial = JobState::originate(&first).ok_or(InvalidOrigin(id))?;
    let JobEvent::Enqueued {
        kind,
        payload,
        route: Some(Route::Keyed(stored)),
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

    Ok(Dispatch {
        id,
        job: serde_json::from_value(payload).map_err(|source| DecodePayload(id, source))?,
        status,
    })
}

fn decode_status<J: Job>(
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

#[cfg(test)]
mod tests {
    use chrono::DateTime;
    use serde::{Deserialize, Serialize};
    use serde_json::json;

    use super::*;
    use crate::job::{ClaimId, WorkerId};

    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    struct Export(u64);

    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize, thiserror::Error)]
    #[error("invalid period")]
    struct InvalidPeriod;

    impl Job for Export {
        const KIND: &'static str = "export";
        type Key = u64;
        type Input = ();
        type Output = String;
        type Error = InvalidPeriod;

        fn perform(
            &self,
            _: &crate::JobContext,
            _input: &Self::Input,
        ) -> impl Future<
            Output = Result<crate::JobOutcome<String>, crate::JobFailure<InvalidPeriod>>,
        > + Send {
            std::future::ready(Ok(crate::JobOutcome::Done(String::new())))
        }

        fn check(
            &self,
            _: &crate::JobContext,
            _input: &Self::Input,
        ) -> impl Future<
            Output = Result<crate::JobStatus<String>, crate::JobFailure<InvalidPeriod>>,
        > + Send {
            std::future::ready(Ok(crate::JobStatus::NotStarted))
        }
    }

    fn history(id: JobId, verdict: Verdict) -> Vec<SerializedEvent> {
        let events = [
            JobEvent::Enqueued {
                kind: JobKind::new(Export::KIND),
                payload: json!(23),
                route: Some(Route::Keyed(dispatch_key::<Export>(&23).unwrap())),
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
        let pending = decode_history::<Export>(&key, id, events[..2].to_vec()).unwrap();
        let complete = decode_history::<Export>(&key, id, events).unwrap();

        assert_eq!(pending.status, DispatchStatus::Pending);
        assert_eq!(complete.status, DispatchStatus::Succeeded(String::new()));
        assert_eq!((complete.id, complete.job), (id, Export(23)));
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
