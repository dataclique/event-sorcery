//! Shared replay and publication for deterministic projections.

use std::num::NonZeroUsize;
use thiserror::Error;

use crate::dependency_decoder::DecodeDependencies;
use crate::{
    CommittedEventReader, CommittedEventRef, CommittedPosition, CommittedReadError,
    DependencyDecodeError, DependencyDecoder, HistoryFault, Projection,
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
