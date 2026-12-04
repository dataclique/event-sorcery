//! Shared replay and publication for deterministic projections.

use serde_json::Value;
use std::future::Future;
use std::num::{NonZeroU64, NonZeroUsize};
use thiserror::Error;
use ulid::Ulid;

use crate::dependency_decoder::DecodeDependencies;
use crate::{
    CommittedEventReader, CommittedEventRef, CommittedHead, CommittedPosition, CommittedReadError,
    DependencyDecodeError, DependencyDecoder, FeedGeneration, HistoryFault, Projection,
};

#[derive(Debug, Error)]
enum ReplayError<ReaderError, FoldError> {
    #[error("cannot read committed page through {through:?}")]
    Page {
        through: CommittedPosition,
        #[source]
        source: CommittedReadError<ReaderError>,
    },
    #[error("cannot load committed envelope at {position:?}")]
    Envelope {
        position: CommittedPosition,
        #[source]
        source: CommittedReadError<ReaderError>,
    },
    #[error("cannot decode projection input at {position:?}")]
    Decode {
        position: CommittedPosition,
        #[source]
        source: DependencyDecodeError,
    },
    #[error("cannot fold projection input at {position:?}")]
    Fold {
        position: CommittedPosition,
        #[source]
        source: FoldError,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct RegistrationToken(Ulid);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct WriteVersion(NonZeroU64);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RowFence {
    Absent,
    At(WriteVersion),
}

#[derive(Clone, Debug, PartialEq)]
struct Candidate {
    generation: FeedGeneration,
    checkpoint: Option<CommittedPosition>,
    payload: Value,
}

#[derive(Clone, Debug, PartialEq)]
struct PublishedRow {
    version: WriteVersion,
    state: Candidate,
}

// Bound to one registered instance. Reads validate the registration before the
// row; publication checks the token and row fence atomically before writing.
trait CatchUpStorage: Sync {
    type Error: std::error::Error + Send + Sync;

    fn load(
        &self,
        token: RegistrationToken,
    ) -> impl Future<Output = Result<Option<PublishedRow>, Self::Error>> + Send;

    fn publish(
        &self,
        token: RegistrationToken,
        fence: RowFence,
        candidate: Candidate,
    ) -> impl Future<Output = Result<WriteVersion, Self::Error>> + Send;
}

#[derive(Debug, Error)]
enum CatchUpError<ReaderError, StorageError, FoldError> {
    #[error("cannot load projection state")]
    Load(#[source] StorageError),
    #[error("cannot capture committed head")]
    Head(#[source] CommittedReadError<ReaderError>),
    #[error("published checkpoint is incompatible with the captured feed")]
    IncompatibleCheckpoint,
    #[error("cannot decode projection payload")]
    DecodePayload(#[source] serde_json::Error),
    #[error("cannot encode projection payload")]
    EncodePayload(#[source] serde_json::Error),
    #[error("projection page replay failed")]
    Replay(#[from] ReplayError<ReaderError, FoldError>),
    #[error("cannot publish projection state")]
    Publish(#[source] StorageError),
}

async fn catch_up<Reader, Store, Model>(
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
{
    let mut row = storage.load(token).await.map_err(CatchUpError::Load)?;
    let head = reader.committed_head().await.map_err(CatchUpError::Head)?;
    let ReplayBoundary {
        generation,
        through,
    } = ReplayBoundary::new(head, row.as_ref()).ok_or(CatchUpError::IncompatibleCheckpoint)?;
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
            payload: serde_json::to_value(&payload).map_err(CatchUpError::EncodePayload)?,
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

async fn rebuild<Reader, Store, Model>(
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
{
    let original = storage.load(token).await.map_err(CatchUpError::Load)?;
    let head = reader.committed_head().await.map_err(CatchUpError::Head)?;
    let ReplayBoundary {
        generation,
        through,
    } = ReplayBoundary::new(head, original.as_ref()).ok_or(CatchUpError::IncompatibleCheckpoint)?;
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
        payload: serde_json::to_value(&payload).map_err(CatchUpError::EncodePayload)?,
    };
    let version = storage
        .publish(token, fence, state.clone())
        .await
        .map_err(CatchUpError::Publish)?;
    Ok(PublishedRow { version, state })
}

struct ReplayBoundary {
    generation: FeedGeneration,
    through: Option<CommittedPosition>,
}

impl ReplayBoundary {
    fn new(head: CommittedHead, row: Option<&PublishedRow>) -> Option<Self> {
        let (generation, through) = match head {
            CommittedHead::Empty { generation } => (generation, None),
            CommittedHead::At(position) => {
                let (generation, _) = position.into_storage().ok()?;
                (FeedGeneration::from_storage(generation), Some(position))
            }
        };
        if let Some(row) = row {
            if row.state.generation != generation {
                return None;
            }
            if let Some(saved) = row.state.checkpoint {
                let (saved_generation, saved_position) = saved.into_storage().ok()?;
                let (head_generation, head_position) = through?.into_storage().ok()?;
                if saved_generation != head_generation || saved_position > head_position {
                    return None;
                }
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
            .map_err(|source| ReplayError::Decode { position, source })?;
        if let Some(event) = event {
            payload = model
                .apply(&payload, event)
                .map_err(|source| ReplayError::Fold { position, source })?;
        }
    }
    Ok(payload)
}

#[cfg(test)]
mod tests;
