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
mod tests;
