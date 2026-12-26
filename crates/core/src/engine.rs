//! Serialized persistence contracts, payload codecs and validated commit data.

use cqrs_es::persist::{PersistenceError, SerializedEvent, SerializedSnapshot};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::cell::RefCell;
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use crate::effect::DispatchNotBuffered;
use crate::schema::ReconcileError;

const ENGINE_PAYLOAD_PROVENANCE_KEY: &str = "$event-sorcery-engine-owned";
const ENGINE_PAYLOAD_PROVENANCE: &str = "opaque-v1";

/// Identifies one serialized aggregate event stream at the storage boundary.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StreamIdentity {
    /// Aggregate type namespace stored with each event.
    pub aggregate_type: String,
    /// Aggregate identifier within that namespace.
    pub aggregate_id: String,
}

/// Constructs and compares storage-boundary stream identities.
impl StreamIdentity {
    /// Creates a storage-boundary identity from serialized aggregate values.
    pub fn new(aggregate_type: impl Into<String>, aggregate_id: impl Into<String>) -> Self {
        Self {
            aggregate_type: aggregate_type.into(),
            aggregate_id: aggregate_id.into(),
        }
    }

    fn matches(&self, event: &SerializedEvent) -> bool {
        self.aggregate_type == event.aggregate_type && self.aggregate_id == event.aggregate_id
    }

    fn from_event(event: &SerializedEvent) -> Self {
        Self::new(&event.aggregate_type, &event.aggregate_id)
    }
}

/// One binding-owned event payload proposed at the erased engine boundary.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OpaqueProposedEvent {
    event_type: String,
    event_version: String,
    payload: Vec<u8>,
}

impl OpaqueProposedEvent {
    /// Creates an event whose payload remains opaque to the engine.
    pub fn new(
        event_type: impl Into<String>,
        event_version: impl Into<String>,
        payload: Vec<u8>,
    ) -> Self {
        Self {
            event_type: event_type.into(),
            event_version: event_version.into(),
            payload,
        }
    }
}

/// One atomic opaque-payload commit for a single stream version.
pub struct OpaqueCommitRequest<'events> {
    stream: StreamIdentity,
    expected_version: usize,
    events: &'events [OpaqueProposedEvent],
    jobs: Vec<PendingJob>,
}

impl<'events> OpaqueCommitRequest<'events> {
    /// Creates an opaque commit guarded by the exact current stream version.
    pub fn new(
        stream: StreamIdentity,
        expected_version: usize,
        events: &'events [OpaqueProposedEvent],
    ) -> Self {
        Self {
            stream,
            expected_version,
            events,
            jobs: vec![],
        }
    }

    /// Includes one durable job intent in the same event-store transaction.
    ///
    /// The job's `Enqueued` event and its queue row are written by the
    /// transaction that appends these events, so a binding never observes a
    /// committed event whose job never reached the queue.
    #[must_use]
    pub fn with_job(mut self, job: PendingJob) -> Self {
        self.jobs.push(job);
        self
    }

    /// Writes a checked batch whose payload provenance is owned by the binding.
    pub async fn write_with(
        self,
        write: impl for<'batch> AsyncFnOnce(CheckedCommit<'batch>) -> Result<(), EngineError>,
    ) -> Result<(), EngineError> {
        let Self {
            stream,
            expected_version,
            events,
            jobs,
        } = self;
        let metadata = serde_json::json!({
            (ENGINE_PAYLOAD_PROVENANCE_KEY): ENGINE_PAYLOAD_PROVENANCE,
        });
        let serialized = events
            .iter()
            .enumerate()
            .map(|(index, event)| {
                let sequence = expected_version
                    .checked_add(index)
                    .and_then(|sequence| sequence.checked_add(1))
                    .ok_or(EngineError::OptimisticLock)?;
                Ok(SerializedEvent {
                    aggregate_type: stream.aggregate_type.clone(),
                    aggregate_id: stream.aggregate_id.clone(),
                    sequence,
                    event_type: event.event_type.clone(),
                    event_version: event.event_version.clone(),
                    payload: encode_opaque_payload(event.payload.clone())?,
                    metadata: metadata.clone(),
                })
            })
            .collect::<Result<Vec<_>, EngineError>>()?;
        let commit = CommitRequest::new(stream, &serialized)
            .at_expected_version(expected_version)
            .with_jobs(jobs)
            .check_stream()?;

        write(commit).await
    }
}

/// One stored event returned through the erased opaque-payload facade.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OpaqueStoredEvent {
    sequence: usize,
    event_type: String,
    event_version: String,
    payload: Vec<u8>,
}

impl OpaqueStoredEvent {
    /// Creates a stored-event value for adapters and conformance fixtures.
    pub fn new(
        sequence: usize,
        event_type: impl Into<String>,
        event_version: impl Into<String>,
        payload: Vec<u8>,
    ) -> Self {
        Self {
            sequence,
            event_type: event_type.into(),
            event_version: event_version.into(),
            payload,
        }
    }

    /// Consumes the event into its stable storage-boundary fields.
    pub fn into_parts(self) -> (usize, String, String, Vec<u8>) {
        (
            self.sequence,
            self.event_type,
            self.event_version,
            self.payload,
        )
    }
}

enum SnapshotCoverage {
    BatchEnd,
    Through(usize),
}

/// Snapshot payload written atomically with the events it covers.
pub struct SnapshotUpdate {
    /// Serialized aggregate state proposed for the snapshot.
    pub(crate) aggregate: Value,
    /// Snapshot write counter, independent of covered event sequence.
    pub(crate) snapshot_version: usize,
    coverage: SnapshotCoverage,
}

impl SnapshotUpdate {
    /// Creates a snapshot update covering the batch at its snapshot-version counter.
    pub fn new(aggregate: Value, snapshot_version: usize) -> Self {
        Self {
            aggregate,
            snapshot_version,
            coverage: SnapshotCoverage::BatchEnd,
        }
    }

    /// Preserves the snapshot's covered sequence at a repository boundary.
    pub fn from_serialized(snapshot: SerializedSnapshot) -> (String, Self) {
        let SerializedSnapshot {
            aggregate_id,
            aggregate,
            current_sequence,
            current_snapshot,
        } = snapshot;
        (
            aggregate_id,
            Self {
                aggregate,
                snapshot_version: current_snapshot,
                coverage: SnapshotCoverage::Through(current_sequence),
            },
        )
    }

    /// Resolves the snapshot's coverage against the events in the committed batch.
    pub fn prepare(self, events: &[SerializedEvent]) -> Result<PreparedSnapshot, EngineError> {
        let last_sequence = self.sequence_for(events)?;
        Ok(PreparedSnapshot {
            aggregate: self.aggregate,
            snapshot_version: self.snapshot_version,
            last_sequence,
        })
    }

    fn sequence_for(&self, events: &[SerializedEvent]) -> Result<usize, EngineError> {
        let current = events
            .last()
            .ok_or(EngineError::EmptySnapshotUpdate)?
            .sequence;
        match self.coverage {
            SnapshotCoverage::BatchEnd => Ok(current),
            SnapshotCoverage::Through(sequence) if sequence <= current => Ok(sequence),
            SnapshotCoverage::Through(sequence) => Err(EngineError::SnapshotBeyondCurrentVersion {
                proposed: sequence,
                current,
            }),
        }
    }
}

/// One atomic event-store commit, including optional snapshot and job intent.
pub struct CommitRequest<'events> {
    /// Identity shared by all events in this atomic write.
    pub(crate) stream: StreamIdentity,
    /// Optional caller-supplied stream version guard.
    pub(crate) expected_version: Option<usize>,
    /// Borrowed batch of proposed serialized events.
    pub(crate) events: &'events [SerializedEvent],
    /// Aggregate snapshot to commit alongside the events, when supplied.
    pub(crate) snapshot: Option<SnapshotUpdate>,
    /// Durable job intents committed in the same transaction.
    pub(crate) jobs: Vec<PendingJob>,
}

/// Validated batch whose snapshot and jobs are prepared at their write steps.
pub struct CheckedCommit<'events> {
    stream: StreamIdentity,
    expected_version: Option<usize>,
    events: &'events [SerializedEvent],
    snapshot: Option<SnapshotUpdate>,
    jobs: Vec<PendingJob>,
}

impl<'events> CheckedCommit<'events> {
    /// Consumes the checked batch at the write boundary. The writer checks the
    /// expected version, appends the events, then prepares the snapshot and jobs.
    pub fn into_parts(
        self,
    ) -> (
        StreamIdentity,
        Option<usize>,
        &'events [SerializedEvent],
        Option<SnapshotUpdate>,
        Vec<PendingJob>,
    ) {
        (
            self.stream,
            self.expected_version,
            self.events,
            self.snapshot,
            self.jobs,
        )
    }
}

/// Validated storage data consumed by a concrete database writer.
pub struct PreparedCommit<'events> {
    stream: StreamIdentity,
    expected_version: Option<usize>,
    events: &'events [SerializedEvent],
    snapshot: Option<PreparedSnapshot>,
    jobs: Vec<PreparedJob>,
}

impl<'events> PreparedCommit<'events> {
    /// Consumes the prepared batch at the write boundary. The writer checks the
    /// expected version and writes the events, snapshot, and jobs atomically.
    pub fn into_parts(
        self,
    ) -> (
        StreamIdentity,
        Option<usize>,
        &'events [SerializedEvent],
        Option<PreparedSnapshot>,
        Vec<PreparedJob>,
    ) {
        (
            self.stream,
            self.expected_version,
            self.events,
            self.snapshot,
            self.jobs,
        )
    }
}

/// Snapshot data with its independently validated coverage and counter.
#[non_exhaustive]
pub struct PreparedSnapshot {
    /// Serialized aggregate state at the covered event sequence.
    pub aggregate: Value,
    /// Snapshot write counter, not an event sequence.
    pub snapshot_version: usize,
    /// Highest event sequence represented by the aggregate state.
    pub last_sequence: usize,
}

/// Canonical job event and derived queue payload for one atomic write.
#[non_exhaustive]
pub struct PreparedJob {
    /// Canonical enqueue event appended to the job's event stream.
    pub event: SerializedEvent,
    /// Serialized initial job state for the derived queue row.
    pub queue_payload: String,
}

impl PreparedJob {
    /// Constructs a prepared job from its serialized enqueue event and queue row.
    #[doc(hidden)]
    #[must_use]
    pub fn new(event: SerializedEvent, queue_payload: String) -> Self {
        Self {
            event,
            queue_payload,
        }
    }
}

/// Failures produced by serialized engine operations.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum EngineError {
    #[error("optimistic lock error: aggregate has been modified concurrently")]
    OptimisticLock,
    #[error("snapshot update was requested without persisted events")]
    EmptySnapshotUpdate,
    #[error("snapshot sequence {proposed} is beyond the current stream version {current}")]
    SnapshotBeyondCurrentVersion { proposed: usize, current: usize },
    #[error("snapshot version is exhausted")]
    SnapshotVersionExhausted,
    #[error("commit event stream {actual:?} does not match requested stream {expected:?}")]
    StreamIdentityMismatch {
        expected: StreamIdentity,
        actual: StreamIdentity,
    },
    #[error("event page storage bytes {observed} exceed limit {limit}")]
    EventPageTooLarge { observed: usize, limit: usize },
    #[error("event metadata uses reserved engine key {key}")]
    ReservedMetadata { key: &'static str },
    #[error("unsupported opaque payload envelope version {actual}")]
    OpaquePayloadVersion { actual: u8 },
    #[error(transparent)]
    Sql(#[from] sqlx::Error),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
    #[error(transparent)]
    Integer(#[from] std::num::TryFromIntError),
    #[error(transparent)]
    JobFlush(#[from] Box<dyn std::error::Error + Send + Sync>),
    #[error(transparent)]
    Schema(#[from] ReconcileError),
}

type PendingJobBuilder =
    Box<dyn Fn() -> Result<PreparedJob, Box<dyn std::error::Error + Send + Sync>> + Send>;

type JobResolver = Box<
    dyn Fn(&StreamIdentity) -> Result<PendingJob, Box<dyn std::error::Error + Send + Sync>> + Send,
>;

/// An erased job intent staged during command execution and bound to the
/// originating entity's stream when preparing the commit.
#[doc(hidden)]
pub struct JobIntent {
    resolve: JobResolver,
}

impl JobIntent {
    /// Constructs a job intent from a resolver that binds the originating stream.
    #[doc(hidden)]
    pub fn new(
        resolve: impl Fn(
            &StreamIdentity,
        ) -> Result<PendingJob, Box<dyn std::error::Error + Send + Sync>>
        + Send
        + 'static,
    ) -> Self {
        Self {
            resolve: Box::new(resolve),
        }
    }

    fn resolve(
        &self,
        origin: &StreamIdentity,
    ) -> Result<PendingJob, Box<dyn std::error::Error + Send + Sync>> {
        (self.resolve)(origin)
    }
}

/// Receipt for a batch of staged jobs.
///
/// Call [`Self::mark_committed`] only after the transaction that wrote these
/// jobs commits. On failure, drop the receipt so the original entries remain
/// eligible for preparation.
pub struct CommitReceipt {
    jobs: Vec<PendingJob>,
    acknowledgements: Vec<Arc<AtomicBool>>,
}

impl CommitReceipt {
    pub(crate) fn take_jobs(&mut self) -> Vec<PendingJob> {
        std::mem::take(&mut self.jobs)
    }

    /// Marks the committed entries so the next preparation prunes them.
    pub fn mark_committed(self) {
        for acknowledgement in self.acknowledgements {
            acknowledgement.store(true, Ordering::Release);
        }
    }
}

struct ScopeEntry {
    intent: JobIntent,
    committed: Arc<AtomicBool>,
}

tokio::task_local! {
    static COMMIT_SCOPE: RefCell<Vec<ScopeEntry>>;
}

/// Runs `command_execution` with a fresh commit scope active.
#[doc(hidden)]
pub async fn with_scope<Output>(command_execution: impl Future<Output = Output>) -> Output {
    COMMIT_SCOPE
        .scope(RefCell::new(Vec::new()), command_execution)
        .await
}

/// Stages a job intent onto the active commit scope.
#[doc(hidden)]
pub fn stage(intent: JobIntent) -> Result<(), DispatchNotBuffered> {
    COMMIT_SCOPE
        .try_with(|scope| {
            scope.borrow_mut().push(ScopeEntry {
                intent,
                committed: Arc::new(AtomicBool::new(false)),
            });
        })
        .map_err(|_| DispatchNotBuffered)
}

fn prepare_scope(
    origin: &StreamIdentity,
) -> Result<CommitReceipt, Box<dyn std::error::Error + Send + Sync>> {
    let prepared = COMMIT_SCOPE.try_with(|scope| {
        let mut scope = scope.borrow_mut();
        scope.retain(|entry| !entry.committed.load(Ordering::Acquire));

        let jobs = scope
            .iter()
            .map(|entry| entry.intent.resolve(origin))
            .collect::<Result<Vec<_>, _>>()?;

        let acknowledgements = scope
            .iter()
            .map(|entry| Arc::clone(&entry.committed))
            .collect();

        Ok::<_, Box<dyn std::error::Error + Send + Sync>>(CommitReceipt {
            jobs,
            acknowledgements,
        })
    });

    prepared.unwrap_or_else(|_| {
        Ok(CommitReceipt {
            jobs: Vec::new(),
            acknowledgements: Vec::new(),
        })
    })
}

/// An erased durable-job intent committed atomically with domain events.
pub struct PendingJob {
    stream: StreamIdentity,
    prepare: PendingJobBuilder,
}

impl PendingJob {
    /// Constructs a pending job from its stream identity and lazy serializer.
    #[doc(hidden)]
    pub fn from_builder(
        stream: StreamIdentity,
        prepare: impl Fn() -> Result<PreparedJob, Box<dyn std::error::Error + Send + Sync>>
        + Send
        + 'static,
    ) -> Self {
        Self {
            stream,
            prepare: Box::new(prepare),
        }
    }

    /// Stream identity of the standalone job aggregate.
    #[must_use]
    pub fn stream(&self) -> StreamIdentity {
        self.stream.clone()
    }

    /// Serializes the enqueue event and initial queue row for this job.
    pub fn prepare(&self) -> Result<PreparedJob, EngineError> {
        (self.prepare)().map_err(EngineError::JobFlush)
    }

    /// Serializes the enqueue event that starts this job's durable stream.
    pub fn event(&self) -> Result<SerializedEvent, EngineError> {
        Ok(self.prepare()?.event)
    }

    /// Serializes the initial queue row for the same job.
    pub fn queue_payload(&self) -> Result<String, EngineError> {
        Ok(self.prepare()?.queue_payload)
    }
}

impl<'events> CommitRequest<'events> {
    /// Starts a commit for one stream and its proposed events.
    pub fn new(stream: StreamIdentity, events: &'events [SerializedEvent]) -> Self {
        Self {
            stream,
            expected_version: None,
            events,
            snapshot: None,
            jobs: vec![],
        }
    }

    /// Requires this version to still be current when the commit is written.
    #[must_use]
    pub fn at_expected_version(mut self, expected_version: usize) -> Self {
        self.expected_version = Some(expected_version);
        self
    }

    /// Attaches the snapshot covered by this commit's events.
    ///
    /// # Errors
    ///
    /// Returns [`EngineError::EmptySnapshotUpdate`] when this request has no
    /// events to persist.
    pub fn with_snapshot(mut self, snapshot: SnapshotUpdate) -> Result<Self, EngineError> {
        if self.events.is_empty() {
            return Err(EngineError::EmptySnapshotUpdate);
        }
        self.snapshot = Some(snapshot);
        Ok(self)
    }

    #[must_use]
    /// Attaches durable jobs that must commit atomically with the events.
    pub(crate) fn with_jobs(mut self, jobs: Vec<PendingJob>) -> Self {
        self.jobs = jobs;
        self
    }

    /// Includes one durable job intent in the same event-store transaction.
    #[must_use]
    pub fn with_job(mut self, job: PendingJob) -> Self {
        self.jobs.push(job);
        self
    }

    /// Prepares a standalone job for the same atomic storage path as commands.
    pub fn for_job(job: PendingJob) -> Self {
        let stream = job.stream();
        Self::new(stream, &[]).with_jobs(vec![job])
    }

    /// Captures command-scoped jobs without clearing them before database commit.
    pub fn prepare_repository(
        aggregate_type: &str,
        events: &'events [SerializedEvent],
        snapshot_update: Option<(String, SnapshotUpdate)>,
    ) -> Result<(Self, CommitReceipt), EngineError> {
        let aggregate_id = snapshot_update
            .as_ref()
            .map_or_else(
                || events.first().map(|event| event.aggregate_id.as_str()),
                |update| Some(update.0.as_str()),
            )
            .unwrap_or_default();
        let stream = StreamIdentity::new(aggregate_type, aggregate_id);
        let mut receipt = prepare_scope(&stream)?;
        let jobs = receipt.take_jobs();

        let request = Self::new(stream, events).with_jobs(jobs);
        let request = match events.first() {
            Some(first) => request.at_expected_version(
                first
                    .sequence
                    .checked_sub(1)
                    .ok_or(EngineError::OptimisticLock)?,
            ),
            None => request,
        };

        let request = match snapshot_update {
            Some((_, snapshot)) => request.with_snapshot(snapshot)?,
            None => request,
        };

        Ok((request, receipt))
    }

    /// Checks typed metadata and stream identity without preparing snapshot or job writes.
    pub fn check(self) -> Result<CheckedCommit<'events>, EngineError> {
        self.validate_metadata()?;
        self.check_stream()
    }

    fn check_stream(self) -> Result<CheckedCommit<'events>, EngineError> {
        self.validate_stream()?;

        Ok(CheckedCommit {
            stream: self.stream,
            expected_version: self.expected_version,
            events: self.events,
            snapshot: self.snapshot,
            jobs: self.jobs,
        })
    }

    /// Validates and serializes shared domain decisions before database-specific SQL.
    pub fn prepare(self) -> Result<PreparedCommit<'events>, EngineError> {
        let CheckedCommit {
            stream,
            expected_version,
            events,
            snapshot,
            jobs,
        } = self.check()?;
        let snapshot = snapshot
            .map(|snapshot| snapshot.prepare(events))
            .transpose()?;
        let jobs = jobs
            .iter()
            .map(PendingJob::prepare)
            .collect::<Result<Vec<_>, _>>()?;
        Ok(PreparedCommit {
            stream,
            expected_version,
            events,
            snapshot,
            jobs,
        })
    }

    pub(crate) fn validate_metadata(&self) -> Result<(), EngineError> {
        if self
            .events
            .iter()
            .any(|event| reserves_engine_payload(&event.metadata))
        {
            return Err(EngineError::ReservedMetadata {
                key: ENGINE_PAYLOAD_PROVENANCE_KEY,
            });
        }

        Ok(())
    }

    pub(crate) fn validate_stream(&self) -> Result<(), EngineError> {
        validate_event_stream(&self.stream, self.events)?;
        if self
            .events
            .windows(2)
            .any(|events| events[0].sequence.checked_add(1) != Some(events[1].sequence))
        {
            return Err(EngineError::OptimisticLock);
        }

        if self
            .expected_version
            .is_some_and(|expected| !events_follow_version(self.events, expected))
        {
            return Err(EngineError::OptimisticLock);
        }

        Ok(())
    }
}

impl From<EngineError> for PersistenceError {
    fn from(error: EngineError) -> Self {
        use EngineError::*;
        match error {
            OptimisticLock => Self::OptimisticLockError,
            EmptySnapshotUpdate
            | StreamIdentityMismatch { .. }
            | EventPageTooLarge { .. }
            | ReservedMetadata { .. }
            | OpaquePayloadVersion { .. }
            | SnapshotBeyondCurrentVersion { .. }
            | SnapshotVersionExhausted => Self::UnknownError(Box::new(error)),
            Sql(source) => Self::ConnectionError(Box::new(source)),
            Json(source) => Self::DeserializationError(Box::new(source)),
            Integer(source) => Self::UnknownError(Box::new(source)),
            JobFlush(source) => Self::UnknownError(source),
            Schema(source) => Self::UnknownError(Box::new(source)),
        }
    }
}

pub fn validate_expected_version(expected: usize, actual: usize) -> Result<(), EngineError> {
    if actual != expected {
        return Err(EngineError::OptimisticLock);
    }

    Ok(())
}

fn validate_event_stream(
    stream: &StreamIdentity,
    events: &[SerializedEvent],
) -> Result<(), EngineError> {
    events
        .iter()
        .find(|event| !stream.matches(event))
        .map_or_else(
            || Ok(()),
            |event| {
                Err(EngineError::StreamIdentityMismatch {
                    expected: stream.clone(),
                    actual: StreamIdentity::from_event(event),
                })
            },
        )
}

fn events_follow_version(events: &[SerializedEvent], expected: usize) -> bool {
    events.iter().enumerate().all(|(index, event)| {
        expected
            .checked_add(index)
            .and_then(|sequence| sequence.checked_add(1))
            == Some(event.sequence)
    })
}

#[derive(Deserialize, Serialize)]
struct EnginePayloadEnvelope {
    #[serde(rename = "$event-sorcery-engine-payload")]
    opaque: EngineOpaquePayload,
}

#[derive(Deserialize, Serialize)]
struct EngineOpaquePayload {
    version: u8,
    bytes: Vec<u8>,
}

/// Wraps binding-owned bytes in the envelope the engine stores them under.
///
/// Every erased payload the engine owns -- event or snapshot -- is stored
/// through this envelope, so one reader understands all of them.
pub fn encode_opaque_payload(payload: Vec<u8>) -> Result<Value, EngineError> {
    Ok(serde_json::to_value(EnginePayloadEnvelope {
        opaque: EngineOpaquePayload {
            version: 1,
            bytes: payload,
        },
    })?)
}

/// Reads binding-owned bytes back out of the envelope they were stored under.
///
/// # Errors
///
/// Returns [`EngineError::Json`] when the stored value is not an engine-owned
/// envelope -- the shape a native consumer's own JSON has -- and
/// [`EngineError::OpaquePayloadVersion`] when the envelope is one this engine
/// cannot read.
pub fn decode_opaque_payload(payload: Value) -> Result<Vec<u8>, EngineError> {
    let envelope: EnginePayloadEnvelope = serde_json::from_value(payload)?;
    if envelope.opaque.version != 1 {
        return Err(EngineError::OpaquePayloadVersion {
            actual: envelope.opaque.version,
        });
    }

    Ok(envelope.opaque.bytes)
}

fn reserves_engine_payload(metadata: &Value) -> bool {
    match metadata {
        Value::Object(object) => object.contains_key(ENGINE_PAYLOAD_PROVENANCE_KEY),
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) | Value::Array(_) => {
            false
        }
    }
}

fn has_engine_payload_provenance(metadata: &Value) -> bool {
    match metadata {
        Value::Object(object) if object.len() == 1 => {
            match object.get(ENGINE_PAYLOAD_PROVENANCE_KEY) {
                Some(Value::String(provenance)) => provenance == ENGINE_PAYLOAD_PROVENANCE,
                None
                | Some(
                    Value::Null
                    | Value::Bool(_)
                    | Value::Number(_)
                    | Value::Array(_)
                    | Value::Object(_),
                ) => false,
            }
        }
        Value::Object(_)
        | Value::Null
        | Value::Bool(_)
        | Value::Number(_)
        | Value::String(_)
        | Value::Array(_) => false,
    }
}

impl TryFrom<SerializedEvent> for OpaqueStoredEvent {
    type Error = EngineError;

    fn try_from(event: SerializedEvent) -> Result<Self, Self::Error> {
        let SerializedEvent {
            sequence,
            event_type,
            event_version,
            payload,
            metadata,
            ..
        } = event;
        let payload = if has_engine_payload_provenance(&metadata) {
            decode_opaque_payload(payload)?
        } else {
            serde_json::to_vec(&payload)?
        };

        Ok(Self {
            sequence,
            event_type,
            event_version,
            payload,
        })
    }
}

#[cfg(test)]
mod tests {
    //! Commit preparation validates batches independently of database version guards.

    use cqrs_es::persist::SerializedEvent;
    use serde_json::json;

    use super::{
        CommitRequest, EngineError, JobIntent, PendingJob, StreamIdentity, stage, with_scope,
    };

    #[tokio::test]
    async fn staged_jobs_survive_rollback_and_are_removed_only_after_commit() {
        with_scope(async {
            stage(JobIntent::new(|origin| {
                assert_eq!(origin.aggregate_type, "Order");
                Ok(PendingJob::from_builder(
                    StreamIdentity::new("job", "send"),
                    || panic!("checking a batch must not serialize the job"),
                ))
            }))
            .unwrap();

            let prepare = || {
                let (request, receipt) =
                    CommitRequest::prepare_repository("Order", &[], None).unwrap();
                let (_, _, _, _, jobs) = request.check().unwrap().into_parts();
                (jobs, receipt)
            };

            let (first, rollback) = prepare();
            assert_eq!(first.len(), 1);
            drop(rollback);
            let (retry, receipt) = prepare();
            assert_eq!(retry.len(), 1);
            assert_eq!(retry[0].stream(), StreamIdentity::new("job", "send"));
            receipt.mark_committed();
            assert!(prepare().0.is_empty());
        })
        .await;
    }

    #[test]
    fn job_serialization_failure_prevents_commit_preparation() {
        let job = PendingJob::from_builder(StreamIdentity::new("job", "send"), || {
            Err("cannot encode queue payload".into())
        });

        assert!(matches!(
            CommitRequest::for_job(job).prepare(),
            Err(EngineError::JobFlush(source)) if source.to_string() == "cannot encode queue payload"
        ));
    }

    #[test]
    fn unguarded_commit_rejects_noncontiguous_event_batches() {
        for sequences in [[1, 3], [2, 1], [1, 1], [usize::MAX, 0]] {
            let events: Vec<_> = sequences
                .into_iter()
                .map(|sequence| SerializedEvent {
                    aggregate_type: "CommitProbe".to_string(),
                    aggregate_id: "probe".to_string(),
                    sequence,
                    event_type: "Updated".to_string(),
                    event_version: "1".to_string(),
                    payload: json!({"value": sequence}),
                    metadata: json!({}),
                })
                .collect();
            let result =
                CommitRequest::new(StreamIdentity::new("CommitProbe", "probe"), &events).prepare();
            assert!(matches!(result, Err(EngineError::OptimisticLock)));
        }
    }

    #[test]
    fn unguarded_commit_preserves_contiguous_and_empty_batches() {
        for sequences in [vec![], vec![7], vec![7, 8, 9]] {
            let events: Vec<_> = sequences
                .into_iter()
                .map(|sequence| SerializedEvent {
                    aggregate_type: "CommitProbe".to_string(),
                    aggregate_id: "probe".to_string(),
                    sequence,
                    event_type: "Updated".to_string(),
                    event_version: "1".to_string(),
                    payload: json!({"value": sequence}),
                    metadata: json!({}),
                })
                .collect();
            let prepared = CommitRequest::new(StreamIdentity::new("CommitProbe", "probe"), &events)
                .prepare()
                .unwrap();
            assert_eq!(prepared.events.len(), events.len());
            assert_eq!(prepared.expected_version, None);
        }
    }
}
