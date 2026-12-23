//! Typed dispatch and recovery from retained job events.

use cqrs_es::DomainEvent;
use cqrs_es::persist::{PersistedEventRepository, PersistenceError, SerializedEvent};

use super::{
    EnqueueRequest, Job, JobEvent, JobKind, JobState, Route, Verdict, enqueued_event,
    pending_seed_payload, resolve_run_at_ms, survives_storage,
};
use crate::{
    CompactionPolicy, DeadReason, EventBackend, EventSourced, JobId, JobRuntime, JobStoreError,
    Lifecycle, PersistenceBackend,
};

/// The committed job, regardless of which caller won the dispatch.
pub enum DispatchResult<J: Job> {
    /// This request created the job.
    Created(Dispatch<J>),
    /// Recovered a committed job, including after a lost commit acknowledgement.
    Existing(Dispatch<J>),
}

/// One dispatch reconstructed from retained events.
#[derive(Debug)]
pub struct Dispatch<J: Job> {
    /// Durable identity shared by all retries.
    pub id: J::Id,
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
    /// Reading the retained job stream failed.
    #[error(transparent)]
    Storage(#[from] PersistenceError),
    /// The caller ID could not be encoded.
    #[error("could not encode dispatch ID")]
    EncodeId(#[from] serde_json::Error),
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
        /// Job stream.
        id: JobId,
        /// Next contiguous sequence.
        expected: usize,
        /// Observed sequence.
        actual: usize,
    },
    /// The dispatch was absent after the dispatch transaction.
    #[error("no dispatch found after dispatch attempt for job {0}")]
    MissingDispatch(JobId),
    /// The dispatch points to an empty stream.
    #[error("job {0} has no retained events")]
    MissingEvents(JobId),
    /// The event envelope disagrees with the requested stream or decoded event.
    #[error("job {0} has inconsistent event metadata at sequence {1}")]
    InvalidMetadata(JobId, usize),
    /// The initial event does not create a runnable job.
    #[error("job {0} has an invalid initial event at sequence 1")]
    InvalidOrigin(JobId),
    /// The enqueue route or kind disagrees with the dispatch.
    #[error("job {0} does not match its dispatch at sequence 1")]
    IdentityMismatch(JobId),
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
    /// An ID cannot identify two different requests.
    #[error("dispatch ID already used for a different job")]
    Conflict,
    /// Could not establish the committed dispatch.
    #[error(transparent)]
    Load(#[from] LoadError),
}

impl<Backend: EventBackend + PersistenceBackend> JobRuntime<Backend> {
    /// Commit one job per kind and caller ID. Equal retries recover the original job.
    pub async fn dispatch<J: Job>(
        &self,
        id: J::Id,
        job: J,
    ) -> Result<DispatchResult<J>, DispatchError> {
        use DispatchError::{Commit, Conflict, InvalidPayload, LossyPayload};
        use DispatchResult::{Created, Existing};

        let stream = JobId::for_job::<J>(&id)?;
        let payload = serde_json::to_value(&job)?;

        if !survives_storage(&job, &payload).map_err(InvalidPayload)? {
            return Err(LossyPayload);
        }

        if let Some(existing) = self.recover::<J>(&id, &stream).await? {
            return if existing.job == job {
                Ok(Existing(existing))
            } else {
                Err(Conflict)
            };
        }

        let request = EnqueueRequest {
            job_id: stream.clone(),
            route: Some(Route::Independent),
            kind: JobKind::new(J::KIND),
            run_at_ms: resolve_run_at_ms(None)?,
            payload,
        };

        let event = enqueued_event(&request)?;
        let seed = pending_seed_payload(&request)?;
        let result = self.backend.enqueue(event, seed).await;

        // Both a competing append and a lost acknowledgement can leave a committed job.
        let Some(committed) = self.recover::<J>(&id, &stream).await? else {
            result.map_err(|error| Commit(Box::new(error)))?;
            return Err(LoadError::MissingDispatch(stream).into());
        };

        if committed.job != job {
            return Err(Conflict);
        }

        Ok(if result.is_ok() {
            Created(committed)
        } else {
            Existing(committed)
        })
    }

    /// Read retained events directly, even after removal of the queue row.
    pub async fn load<J: Job>(&self, id: &J::Id) -> Result<Option<Dispatch<J>>, LoadError> {
        let stream = JobId::for_job::<J>(id)?;
        self.recover::<J>(id, &stream).await
    }

    async fn recover<J: Job>(
        &self,
        id: &J::Id,
        stream: &JobId,
    ) -> Result<Option<Dispatch<J>>, LoadError> {
        let events = self
            .backend
            .event_repo(CompactionPolicy::Retain)
            .get_events::<Lifecycle<JobState>>(&stream.to_string())
            .await?;

        if events.is_empty() {
            return Ok(None);
        }

        decode_history::<J>(id, stream, events).map(Some)
    }
}

fn decode_event(id: &JobId, expected: usize, row: SerializedEvent) -> Result<JobEvent, LoadError> {
    use LoadError::{DecodeEvent, InvalidMetadata, SequenceGap};

    if row.sequence != expected {
        return Err(SequenceGap {
            id: id.clone(),
            expected,
            actual: row.sequence,
        });
    }

    let event: JobEvent = serde_json::from_value(row.payload)
        .map_err(|source| DecodeEvent(id.clone(), expected, source))?;

    if row.aggregate_id != id.to_string()
        || row.aggregate_type != JobState::AGGREGATE_TYPE
        || row.event_type != event.event_type()
        || row.event_version != event.event_version()
    {
        return Err(InvalidMetadata(id.clone(), expected));
    }

    Ok(event)
}

fn decode_history<J: Job>(
    caller_id: &J::Id,
    id: &JobId,
    events: Vec<SerializedEvent>,
) -> Result<Dispatch<J>, LoadError> {
    use LoadError::{
        Apply, DecodePayload, IdentityMismatch, InvalidOrigin, InvalidTransition, MissingEvents,
    };

    let mut rows = events.into_iter();
    let first = decode_event(id, 1, rows.next().ok_or(MissingEvents(id.clone()))?)?;
    let initial = JobState::originate(&first).ok_or(InvalidOrigin(id.clone()))?;
    let JobEvent::Enqueued {
        kind,
        payload,
        route: Some(Route::Independent),
        ..
    } = first
    else {
        return Err(IdentityMismatch(id.clone()));
    };

    if kind != JobKind::new(J::KIND) {
        return Err(IdentityMismatch(id.clone()));
    }

    let (_, last) = (2..)
        .zip(rows)
        .try_fold((initial, None), |(state, _), (sequence, row)| {
            let event = decode_event(id, sequence, row)?;
            let next = JobState::evolve(&state, &event)
                .map_err(|source| Apply(id.clone(), sequence, Box::new(source)))?
                .ok_or(InvalidTransition(id.clone(), sequence))?;

            Ok::<_, LoadError>((next, Some((sequence, event))))
        })?;

    let status = match last {
        None => DispatchStatus::Pending,
        Some((sequence, event)) => decode_status::<J>(id.clone(), sequence, event)?,
    };

    Ok(Dispatch {
        id: caller_id.clone(),
        job: serde_json::from_value(payload).map_err(|source| DecodePayload(id.clone(), source))?,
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
    use crate::job::{ClaimId, WorkerId, WorkerName};

    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    struct Export(u64);

    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize, thiserror::Error)]
    #[error("invalid period")]
    struct InvalidPeriod;

    impl Job for Export {
        const KIND: &'static str = "export";
        type Id = u64;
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

    #[test]
    fn caller_identity_has_one_canonical_stream_spelling() {
        let id = JobId::for_job::<Export>(&23).unwrap();
        let canonical = r#"["export","23"]"#;

        assert_eq!(id.to_string(), canonical);
        assert_eq!(JobId::from_stream_key(canonical).unwrap(), id);
        assert_eq!(
            serde_json::from_value::<JobId>(json!(canonical)).unwrap(),
            id
        );

        for invalid in [
            "23",
            r#"["export",23]"#,
            r#"["export", "23"]"#,
            r#"["export","23","extra"]"#,
        ] {
            assert!(matches!(
                JobId::from_stream_key(invalid),
                Err(crate::JobSettlementFoldError::InvalidJobId)
            ));
            assert!(
                serde_json::from_value::<JobId>(json!(invalid))
                    .unwrap_err()
                    .is_data()
            );
        }
    }

    fn history(id: &JobId, verdict: Verdict) -> Vec<SerializedEvent> {
        let events = [
            JobEvent::Enqueued {
                kind: JobKind::new(Export::KIND),
                payload: json!(23),
                route: Some(Route::Independent),
                run_at: DateTime::UNIX_EPOCH,
            },
            JobEvent::Claimed {
                worker: WorkerId::new(WorkerName::new("export")),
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
        let id = JobId::for_job::<Export>(&23).unwrap();
        let caller_id = 23;
        let events = history(&id, Verdict::Success(json!("")));
        let pending = decode_history::<Export>(&caller_id, &id, events[..2].to_vec()).unwrap();
        let complete = decode_history::<Export>(&caller_id, &id, events).unwrap();

        assert_eq!(pending.status, DispatchStatus::Pending);
        assert_eq!(complete.status, DispatchStatus::Succeeded(String::new()));
        assert_eq!((complete.id, complete.job), (23, Export(23)));
    }

    #[test]
    fn replay_rejects_a_different_stream_and_identifies_a_malformed_rejection() {
        let id = JobId::for_job::<Export>(&23).unwrap();
        let events = history(&id, Verdict::Rejected(json!(false)));
        let other = JobId::for_job::<Export>(&24).unwrap();
        let caller_id = 23;

        assert!(matches!(
            decode_history::<Export>(&24, &other, events.clone()),
            Err(LoadError::InvalidMetadata(found, 1)) if found == other
        ));
        assert!(matches!(
            decode_history::<Export>(&caller_id, &id, events),
            Err(LoadError::DecodeRejection(found, 3, source)) if found == id && source.is_data()
        ));
    }
}
