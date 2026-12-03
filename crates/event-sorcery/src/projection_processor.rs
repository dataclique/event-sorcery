//! Shared replay and publication for deterministic projections.

use thiserror::Error;

use crate::dependency_decoder::DecodeDependencies;
use crate::{
    CommittedEventReader, CommittedEventRef, CommittedPosition, CommittedReadError,
    DependencyDecodeError, DependencyDecoder, Projection,
};

#[derive(Debug, Error)]
enum ReplayError<ReaderError, FoldError> {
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

async fn fold_page<Reader, Model>(
    reader: &Reader,
    model: &Model,
    decoder: &DependencyDecoder<Model::Dependencies>,
    page: &[CommittedEventRef],
    mut payload: Model::Payload,
) -> Result<Model::Payload, ReplayError<Reader::Error, Model::Error>>
where
    Reader: CommittedEventReader,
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
