//! Shared replay and publication for deterministic projections.

use serde_json::Value;
use std::future::Future;
use std::num::{NonZeroU64, NonZeroUsize};
use thiserror::Error;
use ulid::Ulid;

pub use crate::dependency_decoder::DecodeDependencies;
use crate::{
    CommittedEventReader, CommittedEventRef, CommittedHead, CommittedPosition, CommittedReadError,
    DependencyDecodeError, DependencyDecoder, FeedGeneration, HistoryFault, Projection,
};

/// Failure while reading, decoding, or applying committed events.
#[derive(Debug, Error)]
pub enum ReplayError<ReaderError, FoldError> {
    /// A committed page could not be read.
    #[error("cannot read committed page through {through:?}")]
    Page {
        /// Inclusive boundary captured for this operation.
        through: CommittedPosition,
        /// Reader or history failure.
        #[source]
        source: CommittedReadError<ReaderError>,
    },
    /// An event envelope could not be loaded.
    #[error("cannot load committed envelope at {position:?}")]
    Envelope {
        /// Position of the missing or unreadable envelope.
        position: CommittedPosition,
        /// Reader or history failure.
        #[source]
        source: CommittedReadError<ReaderError>,
    },
    /// A declared dependency event did not decode.
    #[error("cannot decode projection input at {position:?}")]
    Decode {
        /// Position of the undecodable event.
        position: CommittedPosition,
        /// Dependency decoder failure.
        #[source]
        source: Box<DependencyDecodeError>,
    },
    /// The projection rejected a decoded event.
    #[error("cannot fold projection input at {position:?}")]
    Fold {
        /// Position of the rejected event.
        position: CommittedPosition,
        /// Model-specific fold failure.
        #[source]
        source: FoldError,
    },
}

/// Opaque identity of a registered projection instance.
///
/// Stored as canonical ULID text at the persistence boundary.
#[derive(
    Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, serde::Serialize, serde::Deserialize,
)]
pub struct ProjectionId(Ulid);

impl ProjectionId {
    /// Mints a fresh projection identity.
    #[must_use]
    pub fn generate() -> Self {
        Self(Ulid::new())
    }
}

impl std::fmt::Display for ProjectionId {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let Self(ulid) = self;
        std::fmt::Display::fmt(ulid, formatter)
    }
}

impl std::str::FromStr for ProjectionId {
    type Err = ulid::DecodeError;

    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        raw.parse().map(Self)
    }
}

/// Non-reusable token identifying one active registration revision.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RegistrationToken(
    /// Token persisted by the adapter's instance registry.
    pub Ulid,
);

/// Optimistic version of a published row, not a feed position.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WriteVersion(
    /// Positive persisted version, starting at one.
    pub NonZeroU64,
);

/// Compare-and-set condition for the projection row within an active registration.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RowFence {
    /// Insert only if no row exists.
    Absent,
    /// Update only if the durable row still has this version.
    At(WriteVersion),
}

/// Payload and checkpoint that must become durable together.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Candidate {
    /// Identity of the feed, including when the checkpoint is genesis.
    pub generation: FeedGeneration,
    /// Last validated position, including irrelevant events; `None` means genesis.
    pub checkpoint: Option<CommittedPosition>,
    /// JSON state after consuming the checkpoint.
    pub payload: Value,
}

/// Durable state of the registered projection instance.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PublishedRow {
    /// Version to fence the next publication.
    pub version: WriteVersion,
    /// State and checkpoint published together at this version.
    pub state: Candidate,
}

/// Durable checkpoint metadata needed to fence rebuild without reading its payload.
#[derive(Clone, Copy, Debug)]
pub struct PublishedCheckpoint {
    /// Version of the row observed before replay.
    pub version: WriteVersion,
    /// Feed generation to which the durable row belongs.
    pub generation: FeedGeneration,
    /// Last position covered by the durable row; `None` means genesis.
    pub checkpoint: Option<CommittedPosition>,
}

impl From<&PublishedRow> for PublishedCheckpoint {
    fn from(row: &PublishedRow) -> Self {
        Self {
            version: row.version,
            generation: row.state.generation,
            checkpoint: row.state.checkpoint,
        }
    }
}

/// Storage bound to one registered instance.
///
/// Reads validate the registration before the row. The adapter must bind the
/// executable definition to the registered schema version and configuration revision.
/// Publication atomically checks the token, row fence, active feed generation and
/// checkpoint non-regression before writing. Matching the saved row's generation
/// alone cannot detect a replaced feed.
pub trait CatchUpStorage: Sync {
    /// Adapter-specific registration, storage, or publication failure.
    type Error: std::error::Error + Send + Sync;

    /// Read the active registration and its row consistently; `None` means no row.
    fn load(
        &self,
        token: RegistrationToken,
    ) -> impl Future<Output = Result<Option<PublishedRow>, Self::Error>> + Send;

    /// Read the same registration and row metadata as `load`, without requiring
    /// rebuild to use the old payload. `None` means no row. Implementations may
    /// override this default to skip decoding the payload.
    fn load_checkpoint(
        &self,
        token: RegistrationToken,
    ) -> impl Future<Output = Result<Option<PublishedCheckpoint>, Self::Error>> + Send {
        async move {
            Ok(self
                .load(token)
                .await?
                .as_ref()
                .map(PublishedCheckpoint::from))
        }
    }

    /// Publish one complete catch-up page or rebuild candidate atomically.
    ///
    /// Every committed publication must persist a fresh write version, even if its
    /// acknowledgement is lost or its checkpoint is unchanged. Return the new
    /// version only after confirming the commit.
    /// Report an unknown commit outcome separately from a rejection or conflict.
    /// Dropping this future before commit must leave the row unchanged. Dropping
    /// it during commit may leave the full publication durable; reread before retrying.
    fn publish(
        &self,
        token: RegistrationToken,
        fence: RowFence,
        candidate: Candidate,
    ) -> impl Future<Output = Result<WriteVersion, Self::Error>> + Send;
}

/// Failure of an adapter's bounded catch-up or rebuild operation.
#[derive(Debug, Error)]
pub enum CatchUpError<ReaderError, StorageError, FoldError> {
    /// Loading registration metadata, durable inputs, or saved state failed.
    #[error("cannot load projection state")]
    Load(#[source] StorageError),
    /// Reading the committed feed head failed.
    #[error("cannot capture committed head")]
    Head(#[from] CommittedReadError<ReaderError>),
    /// The saved checkpoint does not match the captured feed generation or boundary.
    #[error("published checkpoint is incompatible with the captured feed")]
    IncompatibleCheckpoint,
    /// The saved payload JSON could not be decoded into `Model::Payload`.
    #[error("cannot decode projection payload")]
    DecodePayload(#[source] serde_json::Error),
    /// The candidate payload could not be serialized to or reloaded from JSON.
    #[error("cannot serialize or reload candidate projection payload")]
    EncodePayload(#[source] serde_json::Error),
    /// Serializing and reloading the candidate payload produced an unequal value.
    #[error("projection payload changed after a JSON round trip")]
    LossyPayload,
    /// Reading, decoding, or folding a committed page failed.
    #[error("projection page replay failed")]
    Replay(#[from] ReplayError<ReaderError, FoldError>),
    /// Publishing the candidate checkpoint and payload failed.
    #[error("cannot publish projection state")]
    Publish(#[source] StorageError),
}

/// Resume a registered instance through one captured feed boundary.
///
/// The adapter must verify that `model` and `decoder` match the schema version
/// and configuration revision identified by `token`. This function does not
/// verify that binding.
///
/// Each complete page is published separately; a failure stops the operation without
/// retrying an unconfirmed publication. Invoke again to reread durable state.
/// Each published page must end in a payload that round-trips through JSON.
/// Changing the page limit changes which prefixes must satisfy this check.
/// Payload equality must include all state observable by future folds.
pub async fn catch_up<Reader, Store, Model>(
    reader: &Reader,
    storage: &Store,
    token: RegistrationToken,
    model: &Model,
    decoder: &DependencyDecoder<Model::Dependencies>,
    limit: NonZeroUsize,
) -> Result<PublishedRow, CatchUpError<Reader::Error, Store::Error, Model::Error>>
where
    Reader: CommittedEventReader + Sync,
    Store: CatchUpStorage,
    Model: Projection,
    Model::Dependencies: DecodeDependencies,
    Model::Payload: PartialEq,
{
    let mut row = storage.load(token).await.map_err(CatchUpError::Load)?;
    let head = reader.committed_head().await?;
    let ReplayBoundary {
        generation,
        through,
    } = ReplayBoundary::new(head, row.as_ref().map(PublishedCheckpoint::from))
        .ok_or(CatchUpError::IncompatibleCheckpoint)?;

    let mut checkpoint = row.as_ref().and_then(|row| row.state.checkpoint);
    let mut payload = row
        .as_ref()
        .map_or_else(
            || Ok(Model::Payload::default()),
            |row| serde_json::from_value(row.state.payload.clone()),
        )
        .map_err(CatchUpError::DecodePayload)?;

    loop {
        if let Some(through) = through {
            let page =
                replay_page(reader, model, decoder, checkpoint, through, limit, payload).await?;
            let Some(page) = page else {
                return row.ok_or(CatchUpError::IncompatibleCheckpoint);
            };
            checkpoint = Some(page.checkpoint);
            payload = page.payload;
        } else if let Some(row) = row {
            return Ok(row);
        }

        let state = Candidate {
            generation,
            checkpoint,
            payload: encode_reloadable_payload(&payload)?,
        };

        let fence = row
            .as_ref()
            .map_or(RowFence::Absent, |row| RowFence::At(row.version));

        let version = storage
            .publish(token, fence, state.clone())
            .await
            .map_err(CatchUpError::Publish)?;

        let published = PublishedRow { version, state };
        if checkpoint == through {
            return Ok(published);
        }
        row = Some(published);
    }
}

/// Rebuild from genesis through one captured feed boundary, starting at the default payload.
///
/// The adapter must verify that `model` and `decoder` match the schema version
/// and configuration revision identified by `token`. This function does not
/// verify that binding.
///
/// Replay does not change the published row. Publish the complete payload and
/// checkpoint once, using the row fence read before replay. On an unknown commit
/// outcome, stop; a new operation rereads durable state and captures a new head.
/// An unchanged row on reread does not prove that the original write rolled back.
///
/// The entry point is available to adapter crates in normal builds:
///
/// ```
/// use event_sorcery::projection_processor::rebuild;
/// ```
///
/// # Errors
///
/// Returns a typed failure from loading, reading, decoding, folding, encoding,
/// or publishing. Publication errors preserve the adapter's error as their source.
/// Only the final payload must round-trip through JSON; intermediate states
/// are not published. Payload equality must include all state observable by
/// future folds.
pub async fn rebuild<Reader, Store, Model>(
    reader: &Reader,
    storage: &Store,
    token: RegistrationToken,
    model: &Model,
    decoder: &DependencyDecoder<Model::Dependencies>,
    limit: NonZeroUsize,
) -> Result<PublishedRow, CatchUpError<Reader::Error, Store::Error, Model::Error>>
where
    Reader: CommittedEventReader + Sync,
    Store: CatchUpStorage,
    Model: Projection,
    Model::Dependencies: DecodeDependencies,
    Model::Payload: PartialEq,
{
    let original = storage
        .load_checkpoint(token)
        .await
        .map_err(CatchUpError::Load)?;

    let head = reader.committed_head().await?;
    let ReplayBoundary {
        generation,
        through,
    } = ReplayBoundary::new(head, original).ok_or(CatchUpError::IncompatibleCheckpoint)?;

    let fence = original.map_or(RowFence::Absent, |row| RowFence::At(row.version));

    let mut payload = Model::Payload::default();
    if let Some(through) = through {
        let mut checkpoint = None;
        while checkpoint != Some(through) {
            let page = replay_page(reader, model, decoder, checkpoint, through, limit, payload)
                .await?
                .ok_or(CatchUpError::IncompatibleCheckpoint)?;

            checkpoint = Some(page.checkpoint);
            payload = page.payload;
        }
    }

    let state = Candidate {
        generation,
        checkpoint: through,
        payload: encode_reloadable_payload(&payload)?,
    };

    let version = storage
        .publish(token, fence, state.clone())
        .await
        .map_err(CatchUpError::Publish)?;

    Ok(PublishedRow { version, state })
}

fn encode_reloadable_payload<Payload, ReaderError, StorageError, FoldError>(
    payload: &Payload,
) -> Result<Value, CatchUpError<ReaderError, StorageError, FoldError>>
where
    Payload: PartialEq + serde::Serialize + serde::de::DeserializeOwned,
{
    let encoded = serde_json::to_value(payload).map_err(CatchUpError::EncodePayload)?;
    let restored =
        serde_json::from_value::<Payload>(encoded.clone()).map_err(CatchUpError::EncodePayload)?;
    if &restored != payload {
        return Err(CatchUpError::LossyPayload);
    }
    Ok(encoded)
}

struct ReplayBoundary {
    generation: FeedGeneration,
    through: Option<CommittedPosition>,
}

impl ReplayBoundary {
    fn new(head: CommittedHead, row: Option<PublishedCheckpoint>) -> Option<Self> {
        use CommittedHead::{At, Empty};

        let generation = head.generation();
        let through = match head {
            Empty { .. } => None,
            At(position) => Some(position),
        };

        if let Some(row) = row {
            if row.generation != generation {
                return None;
            }
            if let Some(saved) = row.checkpoint
                && !saved.is_at_or_before(through?)
            {
                return None;
            }
        }
        Some(Self {
            generation,
            through,
        })
    }
}

#[derive(Debug)]
struct FoldedPage<Payload> {
    checkpoint: CommittedPosition,
    payload: Payload,
}

async fn replay_page<Reader, Model>(
    reader: &Reader,
    model: &Model,
    decoder: &DependencyDecoder<Model::Dependencies>,
    after: Option<CommittedPosition>,
    through: CommittedPosition,
    limit: NonZeroUsize,
    payload: Model::Payload,
) -> Result<Option<FoldedPage<Model::Payload>>, ReplayError<Reader::Error, Model::Error>>
where
    Reader: CommittedEventReader + Sync,
    Model: Projection,
    Model::Dependencies: DecodeDependencies,
{
    let page = reader
        .read_committed(after, through, limit)
        .await
        .map_err(|source| ReplayError::Page { through, source })?;

    let Some(last) = page.last() else {
        return if after == Some(through) {
            Ok(None)
        } else {
            Err(ReplayError::Page {
                through,
                source: HistoryFault::MissingReference(through).into(),
            })
        };
    };

    let mut previous = after;
    for reference in &page {
        let position = reference.position;
        if !position.is_at_or_before(through)
            || previous.is_some_and(|prior| prior == position || !prior.is_at_or_before(position))
        {
            return Err(ReplayError::Page {
                through,
                source: HistoryFault::InvalidMetadata.into(),
            });
        }
        previous = Some(position);
    }

    let checkpoint = last.position;
    let payload = fold_page(reader, model, decoder, &page, payload).await?;
    Ok(Some(FoldedPage {
        checkpoint,
        payload,
    }))
}

async fn fold_page<Reader, Model>(
    reader: &Reader,
    model: &Model,
    decoder: &DependencyDecoder<Model::Dependencies>,
    page: &[CommittedEventRef],
    mut payload: Model::Payload,
) -> Result<Model::Payload, ReplayError<Reader::Error, Model::Error>>
where
    Reader: CommittedEventReader + Sync,
    Model: Projection,
    Model::Dependencies: DecodeDependencies,
{
    for reference in page {
        let position = reference.position;
        let stored = reader
            .load_committed(reference)
            .await
            .map_err(|source| ReplayError::Envelope { position, source })?;
        let event = decoder
            .decode(stored)
            .map_err(|source| ReplayError::Decode {
                position,
                source: Box::new(source),
            })?;
        if let Some(event) = event {
            payload = model
                .apply(payload, event)
                .map_err(|source| ReplayError::Fold { position, source })?;
        }
    }
    Ok(payload)
}

#[cfg(test)]
mod tests {
    //! Exercise replay through the shared reader and decoder contracts.

    use cqrs_es::persist::SerializedEvent;
    use serde_json::json;
    use std::future::{Future, ready};
    use std::num::{NonZeroU64, NonZeroUsize};
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::sync::Notify;
    use ulid::Ulid;

    use super::{
        Candidate, CatchUpError, CatchUpStorage, ProjectionId, PublishedRow, RegistrationToken,
        ReplayError, RowFence, WriteVersion, catch_up, fold_page, rebuild, replay_page,
    };
    use crate::{
        CommittedEventReader, CommittedEventRef, CommittedHead, CommittedPosition,
        CommittedReadError, DependencyDecoder, Dependent, EntityList, FeedGeneration, HistoryFault,
        Never, Nil, Projection, StreamIdentity,
    };

    struct MissingEnvelope;

    impl CommittedEventReader for MissingEnvelope {
        type Error = Never;

        fn committed_head(
            &self,
        ) -> impl Future<Output = Result<CommittedHead, CommittedReadError<Never>>> {
            ready(Err(CommittedReadError::Inactive))
        }

        fn read_committed(
            &self,
            _: Option<CommittedPosition>,
            _: CommittedPosition,
            _: NonZeroUsize,
        ) -> impl Future<Output = Result<Vec<CommittedEventRef>, CommittedReadError<Never>>>
        {
            ready(Err(CommittedReadError::Inactive))
        }

        fn load_committed(
            &self,
            reference: &CommittedEventRef,
        ) -> impl Future<Output = Result<SerializedEvent, CommittedReadError<Never>>> {
            ready(Err(HistoryFault::MissingEnvelope(reference.position).into()))
        }
    }

    struct IrrelevantPage(CommittedEventRef);

    impl CommittedEventReader for IrrelevantPage {
        type Error = Never;

        fn committed_head(
            &self,
        ) -> impl Future<Output = Result<CommittedHead, CommittedReadError<Never>>> {
            ready(Ok(CommittedHead::At(self.0.position)))
        }

        fn read_committed(
            &self,
            after: Option<CommittedPosition>,
            through: CommittedPosition,
            limit: NonZeroUsize,
        ) -> impl Future<Output = Result<Vec<CommittedEventRef>, CommittedReadError<Never>>>
        {
            assert_eq!(through, self.0.position);
            assert_eq!(limit, NonZeroUsize::MIN);
            ready(Ok(after.map_or_else(
                || vec![self.0.clone()],
                |checkpoint| {
                    assert_eq!(checkpoint, through);
                    vec![]
                },
            )))
        }

        fn load_committed(
            &self,
            reference: &CommittedEventRef,
        ) -> impl Future<Output = Result<SerializedEvent, CommittedReadError<Never>>> {
            assert_eq!(reference, &self.0);
            Self::load_envelope(reference)
        }
    }

    impl IrrelevantPage {
        fn load_envelope(
            reference: &CommittedEventRef,
        ) -> std::future::Ready<Result<SerializedEvent, CommittedReadError<Never>>> {
            ready(Ok(SerializedEvent::new(
                reference.stream.aggregate_id.clone(),
                reference.sequence.get(),
                reference.stream.aggregate_type.clone(),
                "UnrelatedEvent".into(),
                "1".into(),
                json!({}),
                json!({}),
            )))
        }
    }

    struct GrowingFeed {
        references: [CommittedEventRef; 3],
        head_reads: AtomicUsize,
        page_reads: Mutex<Vec<(Option<CommittedPosition>, NonZeroUsize)>>,
    }

    impl CommittedEventReader for GrowingFeed {
        type Error = Never;

        fn committed_head(
            &self,
        ) -> impl Future<Output = Result<CommittedHead, CommittedReadError<Never>>> {
            let calls = self.head_reads.fetch_add(1, Ordering::Relaxed);
            let boundary = if calls == 0 {
                &self.references[1]
            } else {
                &self.references[2]
            };
            ready(Ok(CommittedHead::At(boundary.position)))
        }

        fn read_committed(
            &self,
            after: Option<CommittedPosition>,
            through: CommittedPosition,
            limit: NonZeroUsize,
        ) -> impl Future<Output = Result<Vec<CommittedEventRef>, CommittedReadError<Never>>>
        {
            let start = after.map_or(0, |cursor| {
                self.references
                    .iter()
                    .position(|reference| reference.position == cursor)
                    .unwrap()
                    + 1
            });
            let end = self
                .references
                .iter()
                .position(|reference| reference.position == through)
                .unwrap()
                + 1;
            let expected_boundary = if self.head_reads.load(Ordering::Relaxed) == 1 {
                self.references[1].position
            } else {
                self.references[2].position
            };
            assert_eq!(through, expected_boundary);
            self.page_reads.lock().unwrap().push((after, limit));
            ready(Ok(self.references[start..end]
                .iter()
                .take(limit.get())
                .cloned()
                .collect()))
        }

        fn load_committed(
            &self,
            reference: &CommittedEventRef,
        ) -> impl Future<Output = Result<SerializedEvent, CommittedReadError<Never>>> {
            assert!(self.references.contains(reference));
            if reference.stream.aggregate_type == "Counter" {
                return ready(Ok(SerializedEvent::new(
                    reference.stream.aggregate_id.clone(),
                    reference.sequence.get(),
                    "Counter".into(),
                    "Counted".into(),
                    if reference.stream.aggregate_id == "unsupported" {
                        "0"
                    } else {
                        "1"
                    }
                    .into(),
                    json!(null),
                    json!({}),
                )));
            }
            IrrelevantPage::load_envelope(reference)
        }
    }

    struct MemoryRow {
        token: RegistrationToken,
        row: Mutex<Option<PublishedRow>>,
    }

    #[derive(Debug, PartialEq, Eq, thiserror::Error)]
    enum MemoryError {
        #[error("stale registration")]
        Stale,
        #[error("changed row fence")]
        Conflict,
        #[error("publication outcome is unknown")]
        UnknownCommit,
        #[error("storage rejected the publication")]
        Rejected,
    }

    impl CatchUpStorage for MemoryRow {
        type Error = MemoryError;

        fn load(
            &self,
            token: RegistrationToken,
        ) -> impl Future<Output = Result<Option<PublishedRow>, MemoryError>> + Send {
            ready(if token == self.token {
                Ok(self.row.lock().unwrap().clone())
            } else {
                Err(MemoryError::Stale)
            })
        }

        fn publish(
            &self,
            token: RegistrationToken,
            fence: RowFence,
            candidate: Candidate,
        ) -> impl Future<Output = Result<WriteVersion, MemoryError>> + Send {
            ready((|| {
                if token != self.token {
                    return Err(MemoryError::Stale);
                }
                let mut row = self.row.lock().unwrap();
                let expected = row
                    .as_ref()
                    .map_or(RowFence::Absent, |row| RowFence::At(row.version));
                if fence != expected {
                    return Err(MemoryError::Conflict);
                }
                let version = row
                    .as_ref()
                    .map_or(NonZeroU64::MIN, |row| row.version.0.checked_add(1).unwrap());
                let version = WriteVersion(version);
                *row = Some(PublishedRow {
                    version,
                    state: candidate,
                });
                drop(row);
                Ok(version)
            })())
        }
    }

    #[tokio::test]
    async fn catch_up_publishes_irrelevant_page_once_and_resumes_without_rewriting() {
        let generation = "4647b956-0af1-47fd-89a0-6a17f81e3d4c".parse().unwrap();
        let position = CommittedPosition::from_storage(generation, 9).unwrap();
        let reader = IrrelevantPage(CommittedEventRef {
            position,
            stream: StreamIdentity::new("Undeclared", "example"),
            sequence: NonZeroUsize::MIN,
        });
        let token = RegistrationToken(Ulid::new());
        let store = MemoryRow {
            token,
            row: Mutex::new(None),
        };
        let decoder = DependencyDecoder::new(vec![]).unwrap();
        let expected = PublishedRow {
            version: WriteVersion(NonZeroU64::MIN),
            state: Candidate {
                generation: FeedGeneration::from_storage(generation),
                checkpoint: Some(position),
                payload: json!(null),
            },
        };

        let first = catch_up(
            &reader,
            &store,
            token,
            &NoDependencies,
            &decoder,
            NonZeroUsize::MIN,
        )
        .await;
        assert_eq!(first.unwrap(), expected);
        assert_eq!(store.load(token).await.unwrap(), Some(expected.clone()));

        let resumed = catch_up(
            &reader,
            &store,
            token,
            &NoDependencies,
            &decoder,
            NonZeroUsize::MIN,
        )
        .await;
        assert_eq!(resumed.unwrap(), expected);
        assert_eq!(store.load(token).await.unwrap(), Some(expected));
    }

    #[tokio::test]
    async fn catch_up_rejects_a_stale_registration_before_capturing_the_head() {
        let (reader, store, expected) = rebuild_fixture();
        let decoder = DependencyDecoder::new(vec![]).unwrap();
        let stale = RegistrationToken(Ulid::new());

        let error = catch_up(
            &reader,
            &store,
            stale,
            &NoDependencies,
            &decoder,
            NonZeroUsize::MIN,
        )
        .await
        .unwrap_err();
        assert!(matches!(error, CatchUpError::Load(MemoryError::Stale)));
        assert_eq!(reader.head_reads.load(Ordering::Relaxed), 0);
        assert_eq!(store.load(store.token).await.unwrap(), Some(expected));
    }

    #[tokio::test]
    async fn catch_up_keeps_one_boundary_across_gaps_and_resumes_on_the_next_run() {
        let generation = "4647b956-0af1-47fd-89a0-6a17f81e3d4c".parse().unwrap();
        let [first, captured, later] = [2, 9, 21]
            .map(|position| CommittedPosition::from_storage(generation, position).unwrap());
        let reader = GrowingFeed {
            references: [first, captured, later].map(|position| CommittedEventRef {
                position,
                stream: StreamIdentity::new("Undeclared", "example"),
                sequence: NonZeroUsize::MIN,
            }),
            head_reads: AtomicUsize::new(0),
            page_reads: Mutex::default(),
        };
        let token = RegistrationToken(Ulid::new());
        let store = MemoryRow {
            token,
            row: Mutex::new(None),
        };
        let decoder = DependencyDecoder::new(vec![]).unwrap();

        for (boundary, version, head_reads) in [(captured, 2, 1), (later, 3, 2)] {
            let row = catch_up(
                &reader,
                &store,
                token,
                &NoDependencies,
                &decoder,
                NonZeroUsize::MIN,
            )
            .await
            .unwrap();
            assert_eq!(row.state.checkpoint, Some(boundary));
            assert_eq!(row.version.0.get(), version);
            assert_eq!(store.load(token).await.unwrap(), Some(row));
            assert_eq!(reader.head_reads.load(Ordering::Relaxed), head_reads);
        }
    }

    #[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
    struct Counted;

    impl cqrs_es::DomainEvent for Counted {
        fn event_type(&self) -> String {
            "Counted".into()
        }

        fn event_version(&self) -> String {
            "1".into()
        }
    }

    #[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
    struct Counter;

    #[async_trait::async_trait]
    impl crate::EventSourced for Counter {
        type Id = String;
        type Error = Never;
        type Command = ();
        type Event = Counted;
        type Materialized = Nil;
        type Jobs = Nil;

        const MATERIALIZED_VIEW: Nil = Nil;
        const SCHEMA_VERSION: u64 = 1;
        const SNAPSHOT_SIZE: usize = 10;
        const AGGREGATE_TYPE: &'static str = "Counter";
        const COMPACTION_POLICY: crate::CompactionPolicy = crate::CompactionPolicy::Retain;

        fn originate(_: &Counted) -> Option<Self> {
            Some(Self)
        }

        fn evolve(_: &Self, _: &Counted) -> Result<Option<Self>, Never> {
            Ok(None)
        }

        async fn initialize((): ()) -> Result<crate::Effect<Self>, Never> {
            Ok(crate::Effect::Events(vec![Counted]))
        }

        async fn transition(&self, (): ()) -> Result<crate::Effect<Self>, Never> {
            crate::uneventful()
        }
    }

    struct OrderedCounters;

    crate::deps!(OrderedCounters, [Counter]);

    impl Projection for OrderedCounters {
        type Payload = Vec<String>;
        type Error = Never;

        fn apply(
            &self,
            payload: Self::Payload,
            event: <Self::Dependencies as EntityList>::Event,
        ) -> Result<Self::Payload, Never> {
            event
                .sync()
                .on(|id, Counted| {
                    let mut ordered = payload;
                    ordered.push(id);
                    Ok(ordered)
                })
                .exhaustive()
        }
    }

    #[tokio::test]
    async fn replay_preserves_fold_order_across_page_sizes() {
        let (mut feed, _, _) = rebuild_fixture();
        for (reference, id) in feed.references.iter_mut().zip(["third", "first", "last"]) {
            reference.stream = StreamIdentity::new("Counter", id);
        }
        let head = feed.references[1].position;
        let decoder = DependencyDecoder::new(vec![]).unwrap();

        for (case, use_rebuild, page_size, expected_version) in [
            ("catch up in one page", false, 2, 1),
            ("rebuild in one page", true, 2, 1),
            ("catch up across pages", false, 1, 2),
            ("rebuild across pages", true, 1, 1),
        ] {
            let limit = NonZeroUsize::new(page_size).unwrap();
            feed.head_reads.store(0, Ordering::Relaxed);
            feed.page_reads.lock().unwrap().clear();
            let store = MemoryRow {
                token: RegistrationToken(Ulid::new()),
                row: Mutex::new(None),
            };
            let published = if use_rebuild {
                rebuild(
                    &feed,
                    &store,
                    store.token,
                    &OrderedCounters,
                    &decoder,
                    limit,
                )
                .await
            } else {
                catch_up(
                    &feed,
                    &store,
                    store.token,
                    &OrderedCounters,
                    &decoder,
                    limit,
                )
                .await
            }
            .unwrap_or_else(|error| panic!("{case}: {error:?}"));

            let mut expected_reads = vec![(None, limit)];
            if limit == NonZeroUsize::MIN {
                expected_reads.push((Some(feed.references[0].position), limit));
            }
            assert_eq!(*feed.page_reads.lock().unwrap(), expected_reads, "{case}");
            assert_eq!(
                published.version,
                WriteVersion(NonZeroU64::new(expected_version).unwrap()),
                "{case}"
            );
            assert_eq!(published.state.checkpoint, Some(head), "{case}");
            assert_eq!(published.state.payload, json!(["third", "first"]), "{case}");
            assert_eq!(
                store.load(store.token).await.unwrap(),
                Some(published),
                "{case}"
            );
        }
    }

    struct Total;

    crate::deps!(Total, [Counter]);

    impl Projection for Total {
        type Payload = u64;
        type Error = Never;

        fn apply(
            &self,
            payload: u64,
            event: <Self::Dependencies as EntityList>::Event,
        ) -> Result<u64, Never> {
            event
                .sync()
                .on(|_, Counted| Ok(payload.checked_add(1).unwrap()))
                .exhaustive()
        }
    }

    #[tokio::test]
    async fn catch_up_resumes_folding_from_the_last_durable_payload() {
        let (mut feed, _, _) = rebuild_fixture();
        for reference in &mut feed.references {
            reference.stream.aggregate_type = "Counter".into();
        }
        let [first, second, last] = feed
            .references
            .each_ref()
            .map(|reference| reference.position);
        let token = RegistrationToken(Ulid::new());
        let store = MemoryRow {
            token,
            row: Mutex::new(None),
        };
        let decoder = DependencyDecoder::new(vec![]).unwrap();
        let blocked = LaterPage {
            feed,
            before_envelope: |position| async move {
                Err(HistoryFault::MissingEnvelope(position).into())
            },
        };

        let error = catch_up(&blocked, &store, token, &Total, &decoder, NonZeroUsize::MIN)
            .await
            .unwrap_err();
        assert!(
            matches!(error, CatchUpError::Replay(ReplayError::Envelope { position, .. })
            if position == second)
        );
        let saved = store.load(token).await.unwrap().unwrap();
        assert_eq!(saved.state.checkpoint, Some(first));
        assert_eq!(saved.state.payload, json!(1));

        let resumed = catch_up(
            &blocked.feed,
            &store,
            token,
            &Total,
            &decoder,
            NonZeroUsize::MIN,
        )
        .await
        .unwrap();
        assert_eq!(resumed.state.checkpoint, Some(last));
        assert_eq!(resumed.state.payload, json!(3));
        assert_eq!(resumed.version.0.get(), 3);
        assert_eq!(store.load(token).await.unwrap(), Some(resumed));
    }

    #[derive(Debug, PartialEq, Eq, thiserror::Error)]
    #[error("counter rejected its input")]
    struct RejectedCounter;

    struct RejectingCounters<'observed>(&'observed AtomicUsize);

    crate::deps!(RejectingCounters<'_>, [Counter]);

    impl Projection for RejectingCounters<'_> {
        type Payload = Vec<String>;
        type Error = RejectedCounter;

        fn apply(
            &self,
            payload: Self::Payload,
            event: <Self::Dependencies as EntityList>::Event,
        ) -> Result<Self::Payload, Self::Error> {
            event
                .sync()
                .on(|id, Counted| {
                    if id == "rejected" {
                        return Err(RejectedCounter);
                    }
                    let mut updated = payload;
                    updated.push(id);
                    self.0.fetch_add(1, Ordering::Relaxed);
                    Ok(updated)
                })
                .exhaustive()
        }
    }

    #[tokio::test]
    async fn replay_keeps_only_completed_publications_after_decode_or_fold_failure() {
        let decoder = DependencyDecoder::new(vec![]).unwrap();
        for (page_size, use_rebuild, rejected_id) in [1, 2].into_iter().flat_map(|size| {
            [
                (false, "rejected"),
                (true, "rejected"),
                (false, "unsupported"),
                (true, "unsupported"),
            ]
            .map(|(rebuild, id)| (size, rebuild, id))
        }) {
            let (mut feed, store, mut original) = rebuild_fixture();
            feed.references[0].stream = StreamIdentity::new("Counter", "accepted");
            feed.references[1].stream = StreamIdentity::new("Counter", rejected_id);
            original.state.payload = json!(["saved"]);
            *store.row.lock().unwrap() = Some(original.clone());
            let completed_folds = AtomicUsize::new(0);
            let model = RejectingCounters(&completed_folds);
            let limit = NonZeroUsize::new(page_size).unwrap();

            let result = if use_rebuild {
                rebuild(&feed, &store, store.token, &model, &decoder, limit).await
            } else {
                catch_up(&feed, &store, store.token, &model, &decoder, limit).await
            };

            let rejected = &feed.references[1];
            match result.unwrap_err() {
                CatchUpError::Replay(ReplayError::Fold {
                    position,
                    source: RejectedCounter,
                }) => {
                    assert_eq!(rejected_id, "rejected");
                    assert_eq!(position, rejected.position);
                }
                CatchUpError::Replay(ReplayError::Decode { position, source }) => {
                    assert_eq!(rejected_id, "unsupported");
                    assert_eq!(position, rejected.position);
                    assert!(matches!(
                        *source,
                        crate::DependencyDecodeError::UnsupportedVersion {
                            stream, sequence: 1, event_type, version,
                        } if stream == rejected.stream && event_type == "Counted" && version == "0"
                    ));
                }
                error => panic!("expected positioned replay failure: {error:?}"),
            }
            assert_eq!(completed_folds.load(Ordering::Relaxed), 1);
            let expected = if !use_rebuild && page_size == 1 {
                PublishedRow {
                    version: WriteVersion(NonZeroU64::new(2).unwrap()),
                    state: Candidate {
                        checkpoint: Some(feed.references[0].position),
                        payload: json!(["saved", "accepted"]),
                        ..original.state
                    },
                }
            } else {
                original
            };
            assert_eq!(store.load(store.token).await.unwrap(), Some(expected));
        }
    }

    #[tokio::test]
    async fn catch_up_refuses_unreadable_saved_payload_without_publishing() {
        let (feed, store, original) = rebuild_fixture();
        let decoder = DependencyDecoder::new(vec![]).unwrap();

        let error = catch_up(
            &feed,
            &store,
            store.token,
            &OrderedCounters,
            &decoder,
            NonZeroUsize::MIN,
        )
        .await
        .unwrap_err();

        let CatchUpError::DecodePayload(source) = error else {
            panic!("expected an unreadable saved payload: {error:?}");
        };
        assert_eq!(source.classify(), serde_json::error::Category::Data);
        assert_eq!(store.load(store.token).await.unwrap(), Some(original));
    }

    struct LaterPage<BeforeEnvelope> {
        feed: GrowingFeed,
        before_envelope: BeforeEnvelope,
    }

    impl<BeforeEnvelope, Wait> CommittedEventReader for LaterPage<BeforeEnvelope>
    where
        BeforeEnvelope: Fn(CommittedPosition) -> Wait + Sync,
        Wait: Future<Output = Result<(), CommittedReadError<Never>>> + Send,
    {
        type Error = Never;

        fn committed_head(
            &self,
        ) -> impl Future<Output = Result<CommittedHead, CommittedReadError<Never>>> {
            self.feed.committed_head()
        }

        fn read_committed(
            &self,
            after: Option<CommittedPosition>,
            through: CommittedPosition,
            limit: NonZeroUsize,
        ) -> impl Future<Output = Result<Vec<CommittedEventRef>, CommittedReadError<Never>>>
        {
            self.feed.read_committed(after, through, limit)
        }

        async fn load_committed(
            &self,
            reference: &CommittedEventRef,
        ) -> Result<SerializedEvent, CommittedReadError<Never>> {
            if reference == &self.feed.references[1] {
                (self.before_envelope)(reference.position).await?;
            }
            self.feed.load_committed(reference).await
        }
    }

    fn rebuild_fixture() -> (GrowingFeed, MemoryRow, PublishedRow) {
        let generation = "4647b956-0af1-47fd-89a0-6a17f81e3d4c".parse().unwrap();
        let feed = GrowingFeed {
            references: [2, 9, 21].map(|position| CommittedEventRef {
                position: CommittedPosition::from_storage(generation, position).unwrap(),
                stream: StreamIdentity::new("Undeclared", position.to_string()),
                sequence: NonZeroUsize::MIN,
            }),
            head_reads: AtomicUsize::new(0),
            page_reads: Mutex::default(),
        };
        let original = PublishedRow {
            version: WriteVersion(NonZeroU64::MIN),
            state: Candidate {
                generation: FeedGeneration::from_storage(generation),
                checkpoint: None,
                payload: json!(null),
            },
        };
        let store = MemoryRow {
            token: RegistrationToken(Ulid::new()),
            row: Mutex::new(Some(original.clone())),
        };
        (feed, store, original)
    }

    #[tokio::test]
    async fn catch_up_rejects_out_of_range_references_before_publishing() {
        let foreign = "4647b956-0af1-47fd-89a0-6a17f81e3d4d".parse().unwrap();
        for invalid in [
            rebuild_fixture().0.references[2].position,
            CommittedPosition::from_storage(foreign, 1).unwrap(),
        ] {
            let (mut feed, store, original) = rebuild_fixture();
            feed.references[0].position = invalid;
            let boundary = feed.references[1].position;
            let result = catch_up(
                &feed,
                &store,
                store.token,
                &NoDependencies,
                &DependencyDecoder::new(vec![]).unwrap(),
                NonZeroUsize::new(2).unwrap(),
            )
            .await;
            assert!(
                matches!(result, Err(CatchUpError::Replay(ReplayError::Page {
                through, source: CommittedReadError::IncompleteHistory(HistoryFault::InvalidMetadata),
            })) if through == boundary),
                "{result:?}"
            );
            assert_eq!(store.load(store.token).await.unwrap(), Some(original));
        }
    }

    #[tokio::test]
    async fn rebuild_later_page_failure_preserves_the_published_row() {
        let (feed, store, original) = rebuild_fixture();
        let missing = feed.references[1].position;
        let reader = LaterPage {
            feed,
            before_envelope: |position| ready(Err(HistoryFault::MissingEnvelope(position).into())),
        };
        let decoder = DependencyDecoder::new(vec![]).unwrap();
        let error = rebuild(
            &reader,
            &store,
            store.token,
            &NoDependencies,
            &decoder,
            NonZeroUsize::MIN,
        )
        .await
        .unwrap_err();

        assert!(matches!(
            error,
            CatchUpError::Replay(ReplayError::Envelope { position, .. }) if position == missing
        ));
        assert_eq!(store.load(store.token).await.unwrap(), Some(original));
    }

    struct PausedPublication<'fixture> {
        store: &'fixture MemoryRow,
        pause_at: RowFence,
        paused: &'fixture Notify,
    }

    impl CatchUpStorage for PausedPublication<'_> {
        type Error = MemoryError;

        async fn load(
            &self,
            token: RegistrationToken,
        ) -> Result<Option<PublishedRow>, MemoryError> {
            self.store.load(token).await
        }

        async fn publish(
            &self,
            token: RegistrationToken,
            fence: RowFence,
            candidate: Candidate,
        ) -> Result<WriteVersion, MemoryError> {
            if fence == self.pause_at {
                self.paused.notify_one();
                std::future::pending().await
            } else {
                self.store.publish(token, fence, candidate).await
            }
        }
    }

    #[tokio::test]
    async fn cancelling_pending_publication_keeps_only_completed_pages() {
        for use_rebuild in [false, true] {
            let (mut feed, store, mut original) = rebuild_fixture();
            feed.references[0].stream = StreamIdentity::new("Counter", "first");
            original.state.payload = json!([]);
            *store.row.lock().unwrap() = Some(original.clone());
            let first = feed.references[0].position;
            let paused = Notify::new();
            let pause_version = if use_rebuild {
                original.version
            } else {
                WriteVersion(NonZeroU64::new(2).unwrap())
            };
            let storage = PausedPublication {
                store: &store,
                pause_at: RowFence::At(pause_version),
                paused: &paused,
            };
            let decoder = DependencyDecoder::new(vec![]).unwrap();
            let run = async {
                if use_rebuild {
                    rebuild(
                        &feed,
                        &storage,
                        store.token,
                        &OrderedCounters,
                        &decoder,
                        NonZeroUsize::MIN,
                    )
                    .await
                } else {
                    catch_up(
                        &feed,
                        &storage,
                        store.token,
                        &OrderedCounters,
                        &decoder,
                        NonZeroUsize::MIN,
                    )
                    .await
                }
            };
            let mut run = Box::pin(run);
            tokio::select! {
                result = &mut run => panic!("replay returned before cancellation: {result:?}"),
                result = tokio::time::timeout(std::time::Duration::from_secs(5), paused.notified()) => {
                    result.expect("replay did not reach the pending publication");
                }
            }
            drop(run);

            let expected = if use_rebuild {
                original
            } else {
                PublishedRow {
                    version: WriteVersion(NonZeroU64::new(2).unwrap()),
                    state: Candidate {
                        checkpoint: Some(first),
                        payload: json!(["first"]),
                        ..original.state
                    },
                }
            };
            assert_eq!(store.load(store.token).await.unwrap(), Some(expected));
        }
    }

    #[tokio::test]
    async fn rebuild_loses_its_original_fence_when_catch_up_publishes_first() {
        for (case, has_row) in [("first publication", false), ("existing row", true)] {
            let (feed, store, original) = rebuild_fixture();
            let original_row = has_row.then_some(original);
            if !has_row {
                *store.row.lock().unwrap() = None;
            }
            let waiting = Notify::new();
            let resume = Notify::new();
            let catch_up_reader = GrowingFeed {
                references: feed.references.clone(),
                head_reads: AtomicUsize::new(1),
                page_reads: Mutex::default(),
            };
            let newer_position = catch_up_reader.references[2].position;
            let reader = LaterPage {
                feed,
                before_envelope: |_| async {
                    waiting.notify_one();
                    resume.notified().await;
                    Ok(())
                },
            };
            let decoder = DependencyDecoder::new(vec![]).unwrap();
            let (rebuild_result, newer) = tokio::join!(
                rebuild(
                    &reader,
                    &store,
                    store.token,
                    &NoDependencies,
                    &decoder,
                    NonZeroUsize::MIN,
                ),
                async {
                    tokio::time::timeout(std::time::Duration::from_secs(5), waiting.notified())
                        .await
                        .expect("rebuild did not reach the second envelope");
                    assert_eq!(store.load(store.token).await.unwrap(), original_row);
                    let newer = catch_up(
                        &catch_up_reader,
                        &store,
                        store.token,
                        &NoDependencies,
                        &decoder,
                        NonZeroUsize::MIN,
                    )
                    .await
                    .unwrap();
                    resume.notify_one();
                    newer
                }
            );

            assert!(
                matches!(
                    rebuild_result,
                    Err(CatchUpError::Publish(MemoryError::Conflict))
                ),
                "{case}: {rebuild_result:?}"
            );
            assert_eq!(newer.state.checkpoint, Some(newer_position), "{case}");
            assert_eq!(
                store.load(store.token).await.unwrap(),
                Some(newer),
                "{case}"
            );
        }
    }

    struct RejectSecondPublication<'fixture> {
        store: &'fixture MemoryRow,
        attempts: AtomicUsize,
    }

    impl CatchUpStorage for RejectSecondPublication<'_> {
        type Error = MemoryError;

        async fn load(
            &self,
            token: RegistrationToken,
        ) -> Result<Option<PublishedRow>, MemoryError> {
            self.store.load(token).await
        }

        async fn publish(
            &self,
            token: RegistrationToken,
            fence: RowFence,
            candidate: Candidate,
        ) -> Result<WriteVersion, MemoryError> {
            if self.attempts.fetch_add(1, Ordering::Relaxed) == 1 {
                return Err(MemoryError::Rejected);
            }
            self.store.publish(token, fence, candidate).await
        }
    }

    #[tokio::test]
    async fn catch_up_stops_after_a_definitive_publication_rejection() {
        let (mut feed, store, original) = rebuild_fixture();
        for (reference, id) in feed.references.iter_mut().zip(["first", "second", "third"]) {
            reference.stream = StreamIdentity::new("Counter", id);
        }
        feed.head_reads.store(1, Ordering::Relaxed);
        *store.row.lock().unwrap() = None;
        let storage = RejectSecondPublication {
            store: &store,
            attempts: AtomicUsize::new(0),
        };
        let decoder = DependencyDecoder::new(vec![]).unwrap();

        let result = catch_up(
            &feed,
            &storage,
            store.token,
            &OrderedCounters,
            &decoder,
            NonZeroUsize::MIN,
        )
        .await;

        assert!(matches!(
            result,
            Err(CatchUpError::Publish(MemoryError::Rejected))
        ));
        assert_eq!(storage.attempts.load(Ordering::Relaxed), 2);
        let first = feed.references[0].position;
        assert_eq!(
            *feed.page_reads.lock().unwrap(),
            [(None, NonZeroUsize::MIN), (Some(first), NonZeroUsize::MIN)]
        );
        assert_eq!(
            store.load(store.token).await.unwrap(),
            Some(PublishedRow {
                version: WriteVersion(NonZeroU64::MIN),
                state: Candidate {
                    checkpoint: Some(first),
                    payload: json!(["first"]),
                    ..original.state
                },
            })
        );
    }

    struct ReplaceableRegistration(tokio::sync::Mutex<MemoryRow>);

    impl CatchUpStorage for ReplaceableRegistration {
        type Error = MemoryError;

        async fn load(
            &self,
            token: RegistrationToken,
        ) -> Result<Option<PublishedRow>, MemoryError> {
            self.0.lock().await.load(token).await
        }

        async fn publish(
            &self,
            token: RegistrationToken,
            fence: RowFence,
            candidate: Candidate,
        ) -> Result<WriteVersion, MemoryError> {
            self.0.lock().await.publish(token, fence, candidate).await
        }
    }

    #[tokio::test]
    async fn rebuild_cannot_publish_after_its_registration_is_replaced() {
        let (mut feed, store, original) = rebuild_fixture();
        feed.references[0].stream = StreamIdentity::new("Counter", "first");
        let old_token = store.token;
        let new_token = RegistrationToken(Ulid::new());
        let storage = ReplaceableRegistration(tokio::sync::Mutex::new(store));
        let waiting = Notify::new();
        let resume = Notify::new();
        let reader = LaterPage {
            feed,
            before_envelope: |_| async {
                waiting.notify_one();
                resume.notified().await;
                Ok(())
            },
        };
        let decoder = DependencyDecoder::new(vec![]).unwrap();

        let (result, ()) = tokio::join!(
            rebuild(
                &reader,
                &storage,
                old_token,
                &OrderedCounters,
                &decoder,
                NonZeroUsize::MIN,
            ),
            async {
                tokio::time::timeout(std::time::Duration::from_secs(5), waiting.notified())
                    .await
                    .expect("rebuild did not load its original registration and start replay");
                storage.0.lock().await.token = new_token;
                resume.notify_one();
            }
        );

        assert!(matches!(
            result.unwrap_err(),
            CatchUpError::Publish(MemoryError::Stale)
        ));
        assert_eq!(storage.load(new_token).await.unwrap(), Some(original));
    }

    enum UnacknowledgedPublication {
        Abort,
        Commit,
        InFlight,
    }

    struct UncertainStore {
        durable: MemoryRow,
        first_outcome: Mutex<Option<UnacknowledgedPublication>>,
        pending: Mutex<Option<(RowFence, Candidate)>>,
        attempts: Mutex<Vec<RowFence>>,
        loads: Mutex<Vec<WriteVersion>>,
    }

    impl UncertainStore {
        fn new(durable: MemoryRow, outcome: UnacknowledgedPublication) -> Self {
            Self {
                durable,
                first_outcome: Mutex::new(Some(outcome)),
                pending: Mutex::new(None),
                attempts: Mutex::new(Vec::new()),
                loads: Mutex::new(Vec::new()),
            }
        }

        async fn commit_pending(&self) -> Result<WriteVersion, MemoryError> {
            let (fence, candidate) = self.pending.lock().unwrap().take().unwrap();
            self.durable
                .publish(self.durable.token, fence, candidate)
                .await
        }
    }

    impl CatchUpStorage for UncertainStore {
        type Error = MemoryError;

        async fn load(
            &self,
            token: RegistrationToken,
        ) -> Result<Option<PublishedRow>, MemoryError> {
            let row = self.durable.load(token).await?;
            if let Some(row) = &row {
                self.loads.lock().unwrap().push(row.version);
            }
            Ok(row)
        }

        async fn publish(
            &self,
            token: RegistrationToken,
            fence: RowFence,
            candidate: Candidate,
        ) -> Result<WriteVersion, MemoryError> {
            self.attempts.lock().unwrap().push(fence);
            let outcome = self.first_outcome.lock().unwrap().take();
            use UnacknowledgedPublication::{Abort, Commit, InFlight};

            match outcome {
                Some(Abort) => Err(MemoryError::UnknownCommit),
                Some(Commit) => {
                    self.durable.publish(token, fence, candidate).await?;
                    Err(MemoryError::UnknownCommit)
                }
                Some(InFlight) => {
                    *self.pending.lock().unwrap() = Some((fence, candidate));
                    Err(MemoryError::UnknownCommit)
                }
                None => self.durable.publish(token, fence, candidate).await,
            }
        }
    }

    fn uncertain_fixture(
        outcome: UnacknowledgedPublication,
    ) -> (GrowingFeed, UncertainStore, PublishedRow) {
        let (reader, durable, mut original) = rebuild_fixture();
        original.state.checkpoint = Some(reader.references[1].position);
        original.state.payload = json!(41);
        *durable.row.lock().unwrap() = Some(original.clone());
        (reader, UncertainStore::new(durable, outcome), original)
    }

    #[tokio::test]
    async fn rebuild_after_unconfirmed_abort_rereads_and_captures_a_fresh_head() {
        let (reader, store, original) = uncertain_fixture(UnacknowledgedPublication::Abort);
        let token = store.durable.token;
        let decoder = DependencyDecoder::new(vec![]).unwrap();
        let run = || {
            rebuild(
                &reader,
                &store,
                token,
                &NoDependencies,
                &decoder,
                NonZeroUsize::MIN,
            )
        };
        let fence = RowFence::At(original.version);

        assert!(matches!(
            run().await.unwrap_err(),
            CatchUpError::Publish(MemoryError::UnknownCommit)
        ));
        assert_eq!(*store.attempts.lock().unwrap(), [fence]);
        assert_eq!(
            store.durable.load(token).await.unwrap(),
            Some(original.clone())
        );

        let expected = PublishedRow {
            version: WriteVersion(NonZeroU64::new(2).unwrap()),
            state: Candidate {
                checkpoint: Some(reader.references[2].position),
                payload: json!(null),
                ..original.state
            },
        };
        assert_eq!(run().await.unwrap(), expected);
        assert_eq!(reader.head_reads.load(Ordering::Relaxed), 2);
        assert_eq!(*store.attempts.lock().unwrap(), [fence, fence]);
        assert_eq!(
            *store.loads.lock().unwrap(),
            [original.version, original.version]
        );
        assert_eq!(store.durable.load(token).await.unwrap(), Some(expected));
    }

    #[tokio::test]
    async fn catch_up_restarts_from_its_own_unacknowledged_page() {
        let (mut feed, durable, mut original) = rebuild_fixture();
        for (reference, id) in feed.references.iter_mut().zip(["first", "second", "third"]) {
            reference.stream = StreamIdentity::new("Counter", id);
        }
        original.state.payload = json!([]);
        *durable.row.lock().unwrap() = Some(original.clone());
        let store = UncertainStore::new(durable, UnacknowledgedPublication::Commit);
        let token = store.durable.token;
        let decoder = DependencyDecoder::new(vec![]).unwrap();
        let run = || {
            catch_up(
                &feed,
                &store,
                token,
                &OrderedCounters,
                &decoder,
                NonZeroUsize::MIN,
            )
        };
        let first_fence = RowFence::At(original.version);

        assert!(matches!(
            run().await.unwrap_err(),
            CatchUpError::Publish(MemoryError::UnknownCommit)
        ));
        assert_eq!(feed.head_reads.load(Ordering::Relaxed), 1);
        assert_eq!(*store.attempts.lock().unwrap(), [first_fence]);
        let first_page = PublishedRow {
            version: WriteVersion(NonZeroU64::new(2).unwrap()),
            state: Candidate {
                checkpoint: Some(feed.references[0].position),
                payload: json!(["first"]),
                ..original.state
            },
        };
        assert_eq!(
            store.durable.load(token).await.unwrap(),
            Some(first_page.clone())
        );

        let resumed = run().await.unwrap();
        let expected = PublishedRow {
            version: WriteVersion(NonZeroU64::new(4).unwrap()),
            state: Candidate {
                checkpoint: Some(feed.references[2].position),
                payload: json!(["first", "second", "third"]),
                ..original.state
            },
        };
        assert_eq!(resumed, expected);
        assert_eq!(store.durable.load(token).await.unwrap(), Some(expected));
        assert_eq!(feed.head_reads.load(Ordering::Relaxed), 2);
        assert_eq!(
            *store.loads.lock().unwrap(),
            [original.version, first_page.version]
        );
        assert_eq!(
            *store.attempts.lock().unwrap(),
            [
                first_fence,
                RowFence::At(first_page.version),
                RowFence::At(WriteVersion(NonZeroU64::new(3).unwrap()))
            ]
        );
    }

    #[tokio::test]
    async fn catch_up_after_unacknowledged_rebuild_commit_keeps_the_durable_row() {
        let (reader, store, original) = uncertain_fixture(UnacknowledgedPublication::Commit);
        let token = store.durable.token;
        let decoder = DependencyDecoder::new(vec![]).unwrap();
        let fence = RowFence::At(original.version);
        let result = rebuild(
            &reader,
            &store,
            token,
            &NoDependencies,
            &decoder,
            NonZeroUsize::MIN,
        )
        .await;
        assert!(matches!(
            result.unwrap_err(),
            CatchUpError::Publish(MemoryError::UnknownCommit)
        ));
        assert_eq!(*store.attempts.lock().unwrap(), [fence]);

        let expected = PublishedRow {
            version: WriteVersion(NonZeroU64::new(2).unwrap()),
            state: Candidate {
                payload: json!(null),
                ..original.state
            },
        };
        assert_eq!(
            store.durable.load(token).await.unwrap(),
            Some(expected.clone())
        );
        let reader = GrowingFeed {
            head_reads: AtomicUsize::new(0),
            ..reader
        };
        let resumed = catch_up(
            &reader,
            &store,
            token,
            &NoDependencies,
            &decoder,
            NonZeroUsize::MIN,
        )
        .await;
        assert_eq!(resumed.unwrap(), expected);
        assert_eq!(*store.attempts.lock().unwrap(), [fence]);
        assert_eq!(
            *store.loads.lock().unwrap(),
            [original.version, expected.version]
        );
        assert_eq!(store.durable.load(token).await.unwrap(), Some(expected));
    }

    #[tokio::test]
    async fn rebuild_recovery_loses_its_reread_fence_to_a_late_original_commit() {
        let (reader, store, original) = uncertain_fixture(UnacknowledgedPublication::InFlight);
        let token = store.durable.token;
        let decoder = DependencyDecoder::new(vec![]).unwrap();
        let fence = RowFence::At(original.version);
        let result = rebuild(
            &reader,
            &store,
            token,
            &NoDependencies,
            &decoder,
            NonZeroUsize::MIN,
        )
        .await;
        assert!(matches!(
            result.unwrap_err(),
            CatchUpError::Publish(MemoryError::UnknownCommit)
        ));
        assert_eq!(*store.attempts.lock().unwrap(), [fence]);

        let expected = PublishedRow {
            version: WriteVersion(NonZeroU64::new(2).unwrap()),
            state: Candidate {
                payload: json!(null),
                ..original.state.clone()
            },
        };
        let recovery = LaterPage {
            feed: GrowingFeed {
                head_reads: AtomicUsize::new(0),
                ..reader
            },
            before_envelope: |_| async {
                assert_eq!(
                    *store.loads.lock().unwrap(),
                    [original.version, original.version]
                );
                assert_eq!(
                    store.durable.load(token).await.unwrap(),
                    Some(original.clone())
                );
                assert_eq!(store.commit_pending().await, Ok(expected.version));
                Ok(())
            },
        };
        let result = rebuild(
            &recovery,
            &store,
            token,
            &NoDependencies,
            &decoder,
            NonZeroUsize::MIN,
        )
        .await;
        assert!(matches!(
            result.unwrap_err(),
            CatchUpError::Publish(MemoryError::Conflict)
        ));
        assert_eq!(*store.attempts.lock().unwrap(), [fence, fence]);
        assert_eq!(
            *store.loads.lock().unwrap(),
            [original.version, original.version]
        );
        assert_eq!(store.durable.load(token).await.unwrap(), Some(expected));
    }

    #[tokio::test]
    async fn late_unacknowledged_publication_loses_to_newer_rebuild() {
        let (reader, store, original) = uncertain_fixture(UnacknowledgedPublication::InFlight);
        let token = store.durable.token;
        let decoder = DependencyDecoder::new(vec![]).unwrap();
        let run = || {
            rebuild(
                &reader,
                &store,
                token,
                &NoDependencies,
                &decoder,
                NonZeroUsize::MIN,
            )
        };

        assert!(matches!(
            run().await.unwrap_err(),
            CatchUpError::Publish(MemoryError::UnknownCommit)
        ));
        assert_eq!(
            store.durable.load(token).await.unwrap(),
            Some(original.clone())
        );

        let expected = PublishedRow {
            version: WriteVersion(NonZeroU64::new(2).unwrap()),
            state: Candidate {
                checkpoint: Some(reader.references[2].position),
                payload: json!(null),
                ..original.state
            },
        };
        assert_eq!(run().await.unwrap(), expected);
        assert_eq!(store.commit_pending().await, Err(MemoryError::Conflict));
        assert_eq!(
            *store.attempts.lock().unwrap(),
            [
                RowFence::At(original.version),
                RowFence::At(original.version)
            ]
        );
        assert_eq!(store.durable.load(token).await.unwrap(), Some(expected));
    }

    struct EmptyFeed(FeedGeneration);

    impl CommittedEventReader for EmptyFeed {
        type Error = Never;

        fn committed_head(
            &self,
        ) -> impl Future<Output = Result<CommittedHead, CommittedReadError<Never>>> {
            ready(Ok(CommittedHead::Empty { generation: self.0 }))
        }

        fn read_committed(
            &self,
            _: Option<CommittedPosition>,
            _: CommittedPosition,
            _: NonZeroUsize,
        ) -> impl Future<Output = Result<Vec<CommittedEventRef>, CommittedReadError<Never>>>
        {
            ready(Err(CommittedReadError::InvalidRange))
        }

        fn load_committed(
            &self,
            _: &CommittedEventRef,
        ) -> impl Future<Output = Result<SerializedEvent, CommittedReadError<Never>>> {
            ready(Err(CommittedReadError::InvalidRange))
        }
    }

    #[tokio::test]
    async fn empty_feed_publishes_default_once() {
        let generation = "4647b956-0af1-47fd-89a0-6a17f81e3d4c".parse().unwrap();
        let reader = EmptyFeed(FeedGeneration::from_storage(generation));
        let token = RegistrationToken(Ulid::new());
        let store = MemoryRow {
            token,
            row: Mutex::new(None),
        };
        let decoder = DependencyDecoder::new(vec![]).unwrap();
        let expected = PublishedRow {
            version: WriteVersion(NonZeroU64::MIN),
            state: Candidate {
                generation: reader.0,
                checkpoint: None,
                payload: json!(null),
            },
        };

        for _ in 0..2 {
            let result = catch_up(
                &reader,
                &store,
                token,
                &NoDependencies,
                &decoder,
                NonZeroUsize::MIN,
            )
            .await
            .unwrap();
            assert_eq!(result, expected);
            assert_eq!(store.load(token).await.unwrap(), Some(expected.clone()));
        }
    }

    #[tokio::test]
    async fn empty_feed_rejects_incompatible_saved_state() {
        let generation = "4647b956-0af1-47fd-89a0-6a17f81e3d4c".parse().unwrap();
        let reader = EmptyFeed(FeedGeneration::from_storage(generation));
        let decoder = DependencyDecoder::new(vec![]).unwrap();
        let token = RegistrationToken(Ulid::new());
        let foreign = "c5800eb4-795a-41ce-96bc-8fa5489c7a98".parse().unwrap();

        for (case, saved_generation, checkpoint) in [
            (
                "foreign generation",
                FeedGeneration::from_storage(foreign),
                None,
            ),
            (
                "checkpoint against an empty head",
                reader.0,
                Some(CommittedPosition::from_storage(generation, 9).unwrap()),
            ),
        ] {
            let incompatible = PublishedRow {
                version: WriteVersion(NonZeroU64::MIN),
                state: Candidate {
                    generation: saved_generation,
                    checkpoint,
                    payload: json!(null),
                },
            };
            let store = MemoryRow {
                token,
                row: Mutex::new(Some(incompatible.clone())),
            };

            let error = catch_up(
                &reader,
                &store,
                token,
                &NoDependencies,
                &decoder,
                NonZeroUsize::MIN,
            )
            .await
            .unwrap_err();
            assert!(
                matches!(error, CatchUpError::IncompatibleCheckpoint),
                "{case}: {error:?}"
            );
            assert_eq!(
                store.load(token).await.unwrap(),
                Some(incompatible),
                "{case}"
            );
        }
    }

    struct UnreloadableDefault;

    #[derive(PartialEq, serde::Serialize, serde::Deserialize)]
    struct Ratio(f64);

    impl Default for Ratio {
        fn default() -> Self {
            Self(f64::NAN)
        }
    }

    impl Dependent for UnreloadableDefault {
        type Dependencies = Nil;
    }

    impl Projection for UnreloadableDefault {
        type Payload = Ratio;
        type Error = Never;

        fn apply(&self, _payload: Ratio, event: Never) -> Result<Ratio, Never> {
            match event {}
        }
    }

    #[tokio::test]
    async fn catch_up_and_rebuild_refuse_to_publish_unreloadable_payloads() {
        let generation = "4647b956-0af1-47fd-89a0-6a17f81e3d4c".parse().unwrap();
        let reader = EmptyFeed(FeedGeneration::from_storage(generation));
        let token = RegistrationToken(Ulid::new());
        let decoder = DependencyDecoder::new(vec![]).unwrap();
        for rebuilding in [false, true] {
            let store = MemoryRow {
                token,
                row: Mutex::new(None),
            };
            let result = if rebuilding {
                rebuild(
                    &reader,
                    &store,
                    token,
                    &UnreloadableDefault,
                    &decoder,
                    NonZeroUsize::MIN,
                )
                .await
            } else {
                catch_up(
                    &reader,
                    &store,
                    token,
                    &UnreloadableDefault,
                    &decoder,
                    NonZeroUsize::MIN,
                )
                .await
            };
            assert!(matches!(result, Err(CatchUpError::EncodePayload(source)) if source.is_data()));
            assert_eq!(store.load(token).await.unwrap(), None);
        }
    }

    struct OwnedStringDefault;

    #[derive(PartialEq, serde::Serialize)]
    struct OwnedString(String);

    impl Default for OwnedString {
        fn default() -> Self {
            Self("ready".to_owned())
        }
    }

    impl<'de> serde::Deserialize<'de> for OwnedString {
        fn deserialize<Decoder: serde::Deserializer<'de>>(
            decoder: Decoder,
        ) -> Result<Self, Decoder::Error> {
            struct OwnedVisitor;

            impl serde::de::Visitor<'_> for OwnedVisitor {
                type Value = OwnedString;

                fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                    formatter.write_str("an owned checkpoint string")
                }

                fn visit_str<Failure: serde::de::Error>(
                    self,
                    value: &str,
                ) -> Result<Self::Value, Failure> {
                    Ok(OwnedString(value.to_owned()))
                }

                fn visit_string<Failure: serde::de::Error>(
                    self,
                    value: String,
                ) -> Result<Self::Value, Failure> {
                    Ok(OwnedString(value))
                }

                fn visit_borrowed_str<Failure: serde::de::Error>(
                    self,
                    value: &str,
                ) -> Result<Self::Value, Failure> {
                    Err(Failure::invalid_type(
                        serde::de::Unexpected::Str(value),
                        &self,
                    ))
                }
            }

            decoder.deserialize_string(OwnedVisitor)
        }
    }

    impl Dependent for OwnedStringDefault {
        type Dependencies = crate::deps![Counter];
    }

    impl Projection for OwnedStringDefault {
        type Payload = OwnedString;
        type Error = Never;

        fn apply(
            &self,
            payload: OwnedString,
            event: <Self::Dependencies as EntityList>::Event,
        ) -> Result<OwnedString, Never> {
            let OwnedString(saved) = payload;
            event
                .sync()
                .on(|id, Counted| Ok(OwnedString(format!("{saved}/{id}"))))
                .exhaustive()
        }
    }

    #[tokio::test]
    async fn checkpoint_guard_accepts_the_same_owned_string_as_resume() {
        let reader = EmptyFeed(FeedGeneration::from_storage(
            "4647b956-0af1-47fd-89a0-6a17f81e3d4c".parse().unwrap(),
        ));
        let store = MemoryRow {
            token: RegistrationToken(Ulid::new()),
            row: Mutex::new(None),
        };
        let decoder = DependencyDecoder::new(vec![]).unwrap();
        let published = rebuild(
            &reader,
            &store,
            store.token,
            &OwnedStringDefault,
            &decoder,
            NonZeroUsize::MIN,
        )
        .await
        .unwrap();
        assert_eq!(published.state.payload, json!("ready"));
        let saved = PublishedRow {
            state: Candidate {
                payload: json!("persisted"),
                ..published.state
            },
            ..published
        };
        *store.row.lock().unwrap() = Some(saved);
        let (mut feed, _, _) = rebuild_fixture();
        feed.references[1].stream = StreamIdentity::new("Counter", "next");

        let resumed = catch_up(
            &feed,
            &store,
            store.token,
            &OwnedStringDefault,
            &decoder,
            NonZeroUsize::MIN,
        )
        .await
        .unwrap();
        assert_eq!(resumed.state.payload, json!("persisted/next"));
        assert_eq!(resumed.state.checkpoint, Some(feed.references[1].position));
        assert_eq!(store.load(store.token).await.unwrap(), Some(resumed));
    }

    struct PendingProjection<const START_PENDING: bool>;

    #[derive(PartialEq, serde::Serialize, serde::Deserialize)]
    struct LossyPayload<const START_PENDING: bool> {
        #[serde(skip)]
        pending: bool,
    }

    impl<const START_PENDING: bool> Default for LossyPayload<START_PENDING> {
        fn default() -> Self {
            Self {
                pending: START_PENDING,
            }
        }
    }

    impl<const START_PENDING: bool> Dependent for PendingProjection<START_PENDING> {
        type Dependencies = crate::deps![Counter];
    }

    impl<const START_PENDING: bool> Projection for PendingProjection<START_PENDING> {
        type Payload = LossyPayload<START_PENDING>;
        type Error = Never;

        fn apply(
            &self,
            _payload: Self::Payload,
            event: <Self::Dependencies as EntityList>::Event,
        ) -> Result<Self::Payload, Never> {
            event
                .sync()
                .on(|id, Counted| {
                    Ok(LossyPayload {
                        pending: id == "pending",
                    })
                })
                .exhaustive()
        }
    }

    #[tokio::test]
    async fn only_published_prefixes_must_round_trip() {
        let (mut feed, store, original) = rebuild_fixture();
        feed.references[0].stream = StreamIdentity::new("Counter", "pending");
        feed.references[1].stream = StreamIdentity::new("Counter", "settled");
        let decoder = DependencyDecoder::new(vec![]).unwrap();
        let token = store.token;
        *store.row.lock().unwrap() = None;

        let result = catch_up(
            &feed,
            &store,
            token,
            &PendingProjection::<false>,
            &decoder,
            NonZeroUsize::MIN,
        )
        .await;
        assert!(matches!(result, Err(CatchUpError::LossyPayload)));
        assert_eq!(store.load(token).await.unwrap(), None);

        let expected = PublishedRow {
            version: WriteVersion(NonZeroU64::MIN),
            state: Candidate {
                checkpoint: Some(feed.references[1].position),
                payload: json!({}),
                ..original.state
            },
        };
        for use_rebuild in [false, true] {
            feed.head_reads.store(0, Ordering::Relaxed);
            *store.row.lock().unwrap() = None;
            let published = if use_rebuild {
                rebuild(
                    &feed,
                    &store,
                    token,
                    &PendingProjection::<false>,
                    &decoder,
                    NonZeroUsize::MIN,
                )
                .await
            } else {
                let two = NonZeroUsize::new(2).unwrap();
                catch_up(
                    &feed,
                    &store,
                    token,
                    &PendingProjection::<false>,
                    &decoder,
                    two,
                )
                .await
            }
            .unwrap();
            assert_eq!(published, expected);
            assert_eq!(store.load(token).await.unwrap(), Some(expected.clone()));
        }
    }

    #[tokio::test]
    async fn catch_up_and_rebuild_reject_lossy_checkpoints() {
        let reader = EmptyFeed(FeedGeneration::from_storage(
            "4647b956-0af1-47fd-89a0-6a17f81e3d4c".parse().unwrap(),
        ));
        let decoder = DependencyDecoder::new(vec![]).unwrap();
        for (case, use_rebuild) in [("catch up", false), ("rebuild", true)] {
            let token = RegistrationToken(Ulid::new());
            let store = MemoryRow {
                token,
                row: Mutex::new(None),
            };
            let result = if use_rebuild {
                rebuild(
                    &reader,
                    &store,
                    token,
                    &PendingProjection::<true>,
                    &decoder,
                    NonZeroUsize::MIN,
                )
                .await
            } else {
                catch_up(
                    &reader,
                    &store,
                    token,
                    &PendingProjection::<true>,
                    &decoder,
                    NonZeroUsize::MIN,
                )
                .await
            };
            assert!(
                matches!(result, Err(CatchUpError::LossyPayload)),
                "{case}: {result:?}"
            );
            assert_eq!(store.load(token).await.unwrap(), None, "{case}");
        }
    }

    struct NoDependencies;

    impl Dependent for NoDependencies {
        type Dependencies = Nil;
    }

    impl Projection for NoDependencies {
        type Payload = ();
        type Error = Never;

        fn apply(&self, (): (), event: Never) -> Result<(), Never> {
            match event {}
        }
    }

    #[tokio::test]
    async fn irrelevant_only_page_advances_to_its_checkpoint() {
        let position = CommittedPosition::from_storage(
            "4647b956-0af1-47fd-89a0-6a17f81e3d4c".parse().unwrap(),
            9,
        )
        .unwrap();
        let reader = IrrelevantPage(CommittedEventRef {
            position,
            stream: StreamIdentity::new("Undeclared", "example"),
            sequence: NonZeroUsize::MIN,
        });
        let decoder = DependencyDecoder::new(vec![]).unwrap();
        let page = replay_page(
            &reader,
            &NoDependencies,
            &decoder,
            None,
            position,
            NonZeroUsize::MIN,
            (),
        )
        .await
        .unwrap()
        .expect("a consumed page must provide a checkpoint even when no events fold");
        assert_eq!(page.checkpoint, position);
        let () = page.payload;

        let exhausted = replay_page(
            &reader,
            &NoDependencies,
            &decoder,
            Some(position),
            position,
            NonZeroUsize::MIN,
            (),
        )
        .await
        .unwrap();
        assert!(exhausted.is_none());
    }

    #[tokio::test]
    async fn missing_envelope_is_not_skipped_for_an_undeclared_type() {
        let position = CommittedPosition::from_storage(
            "4647b956-0af1-47fd-89a0-6a17f81e3d4c".parse().unwrap(),
            9,
        )
        .unwrap();
        let reference = CommittedEventRef {
            position,
            stream: StreamIdentity::new("Undeclared", "example"),
            sequence: NonZeroUsize::MIN,
        };
        let decoder = DependencyDecoder::new(vec![]).unwrap();
        let error = fold_page(
            &MissingEnvelope,
            &NoDependencies,
            &decoder,
            &[reference],
            (),
        )
        .await
        .unwrap_err();
        assert!(matches!(
            error,
            ReplayError::Envelope {
                position: failed_position,
                source: CommittedReadError::IncompleteHistory(HistoryFault::MissingEnvelope(cursor)),
            } if failed_position == position && cursor == position
        ));
    }

    #[test]
    fn projection_id_round_trips_canonical_ulid_and_rejects_invalid_text() {
        let raw = "01ARZ3NDEKTSV4RRFFQ69G5FAV";
        let parsed: ProjectionId = raw.parse().unwrap();
        assert_eq!(parsed.to_string(), raw);

        let minted = ProjectionId::generate();
        assert_eq!(minted.to_string().parse::<ProjectionId>().unwrap(), minted);

        assert_eq!(
            "not-a-ulid".parse::<ProjectionId>().unwrap_err(),
            ulid::DecodeError::InvalidLength
        );
        assert_eq!(
            "".parse::<ProjectionId>().unwrap_err(),
            ulid::DecodeError::InvalidLength
        );
    }
}
