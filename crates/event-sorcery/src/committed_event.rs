//! Durable cursors for ordered cross-aggregate event replay.

use cqrs_es::persist::SerializedEvent;
use serde::{Deserialize, Serialize};
use std::future::Future;
use std::num::{NonZeroU64, NonZeroUsize};
use uuid::Uuid;

use crate::StreamIdentity;

/// Reads an append-only, generation-scoped feed of committed events.
///
/// Each call validates the requested data in one consistent storage read.
/// Page reads validate the requested range, not the history before the cursor.
pub trait CommittedEventReader {
    /// Backend-specific storage failure preserved as a source error.
    type Error: std::error::Error + Send + Sync + 'static;

    /// Capture the latest committed boundary, or identify an active empty feed.
    fn committed_head(
        &self,
    ) -> impl Future<Output = Result<CommittedHead, CommittedReadError<Self::Error>>> + Send;

    /// Read at most `limit` references in `(after, through]`, starting at genesis
    /// when `after` is absent. Never return partial results after validation fails.
    fn read_committed(
        &self,
        after: Option<CommittedPosition>,
        through: CommittedPosition,
        limit: NonZeroUsize,
    ) -> impl Future<Output = Result<Vec<CommittedEventRef>, CommittedReadError<Self::Error>>> + Send;

    /// Revalidate the reference and load its original serialized envelope.
    fn load_committed(
        &self,
        reference: &CommittedEventRef,
    ) -> impl Future<Output = Result<SerializedEvent, CommittedReadError<Self::Error>>> + Send;
}

/// Head of the active committed feed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum CommittedHead {
    /// The active generation has no committed events.
    Empty {
        /// Generation to which an empty checkpoint belongs.
        generation: FeedGeneration,
    },
    /// Last committed position in the active generation.
    At(CommittedPosition),
}

impl CommittedHead {
    /// Identifies the active feed even before its first committed event.
    pub fn generation(&self) -> FeedGeneration {
        use CommittedHead::{At, Empty};

        match self {
            Empty { generation } => *generation,
            At(position) => position.generation,
        }
    }
}

/// Reference to a stored event in the committed feed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommittedEventRef {
    /// Feed cursor that resumes after this reference, not the stream sequence.
    pub position: CommittedPosition,
    /// Aggregate type and ID of the referenced event.
    pub stream: StreamIdentity,
    /// Sequence of this event within its aggregate stream.
    pub sequence: NonZeroUsize,
}

/// Failure to read a validated committed feed.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum CommittedReadError<StorageError> {
    /// The store has not activated a committed feed.
    #[error("committed event feed is inactive")]
    Inactive,
    /// A cursor or reference belongs to a different generation.
    #[error("committed feed cursor belongs to another generation")]
    ForeignGeneration,
    /// The range is reversed or extends beyond the live anchor.
    #[error("invalid committed feed range")]
    InvalidRange,
    /// The requested limit cannot be represented by the storage backend.
    #[error("committed feed page limit exceeds the storage range")]
    InvalidLimit,
    /// Required history could not be validated.
    #[error(transparent)]
    IncompleteHistory(#[from] HistoryFault),
    /// An underlying storage operation failed.
    #[error("failed to read committed feed: {0}")]
    Storage(#[source] StorageError),
}

/// Location and cause of incomplete or invalid committed history.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum HistoryFault {
    /// The active anchor record or the reference it points to is absent.
    #[error("committed feed anchor is missing")]
    MissingAnchor,
    /// Stored feed or lifecycle metadata violates the feed invariant.
    #[error("invalid committed feed metadata")]
    InvalidMetadata,
    /// A requested in-range endpoint has no reference.
    #[error("committed feed boundary {0:?} is missing")]
    MissingBoundary(CommittedPosition),
    /// The next reference does not link to the expected predecessor.
    #[error("committed feed reference {next:?} does not link to {expected:?}")]
    BrokenPredecessor {
        /// Expected predecessor, or `None` at genesis.
        expected: Option<CommittedPosition>,
        /// Reference whose stored predecessor did not match.
        next: CommittedPosition,
    },
    /// A required reference is missing.
    #[error("committed feed reference {0:?} is missing")]
    MissingReference(CommittedPosition),
    /// The stored event key differs from the supplied reference.
    #[error("committed feed reference {0:?} does not match the stored event key")]
    ReferenceMismatch(CommittedPosition),
    /// The stored event referenced by the feed is absent.
    #[error("event envelope at committed feed position {0:?} is missing")]
    MissingEnvelope(CommittedPosition),
    /// The stored event envelope could not be decoded.
    #[error("invalid event envelope at committed feed position {position:?}: {source}")]
    InvalidEnvelope {
        /// Feed position of the malformed envelope.
        position: CommittedPosition,
        /// Underlying validation or decoding failure.
        #[source]
        source: EnvelopeDecodeError,
    },
}

/// Failure decoding the serialized storage envelope, before domain decoding.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum EnvelopeDecodeError {
    /// The database driver could not decode a stored envelope field.
    #[error(transparent)]
    Storage(#[from] sqlx::Error),
    /// An adapter detected an invalid envelope without a SQLx decoding error.
    #[error("could not decode stored event envelope: {0}")]
    Decode(#[source] Box<dyn std::error::Error + Send + Sync>),
}

/// Durable identity of an explicitly activated committed feed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct FeedGeneration(Uuid);

impl FeedGeneration {
    /// Decode a UUID read from an adapter's generation record.
    #[doc(hidden)]
    pub fn from_storage(generation: Uuid) -> Self {
        Self(generation)
    }
}

/// Opaque, persistable position within one committed feed generation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "StoredPosition")]
pub struct CommittedPosition {
    generation: FeedGeneration,
    position: NonZeroU64,
}

/// A persisted position does not fit in the signed storage representation.
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
#[error("committed feed position exceeds the storage range")]
pub struct PositionOutOfRange;

#[derive(Deserialize)]
struct StoredPosition {
    generation: FeedGeneration,
    position: NonZeroU64,
}

impl CommittedPosition {
    /// Compare replay bounds internally without exposing cursor ordering to callers.
    pub(crate) fn is_at_or_before(self, boundary: Self) -> bool {
        self.generation == boundary.generation && self.position <= boundary.position
    }

    /// Decode the generation and signed position read by a storage adapter.
    #[doc(hidden)]
    pub fn from_storage(generation: Uuid, position: i64) -> Result<Self, HistoryFault> {
        let position = u64::try_from(position)
            .ok()
            .and_then(NonZeroU64::new)
            .ok_or(HistoryFault::InvalidMetadata)?;
        Ok(Self {
            generation: FeedGeneration(generation),
            position,
        })
    }

    /// Encode this cursor for storage queries, not for consumer arithmetic.
    #[doc(hidden)]
    pub fn into_storage(self) -> Result<(Uuid, i64), HistoryFault> {
        let FeedGeneration(generation) = self.generation;
        let position =
            i64::try_from(self.position.get()).map_err(|_| HistoryFault::InvalidMetadata)?;
        Ok((generation, position))
    }
}

impl TryFrom<StoredPosition> for CommittedPosition {
    type Error = PositionOutOfRange;

    fn try_from(stored: StoredPosition) -> Result<Self, Self::Error> {
        i64::try_from(stored.position.get()).map_err(|_| PositionOutOfRange)?;
        Ok(Self {
            generation: stored.generation,
            position: stored.position,
        })
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::{
        CommittedHead, CommittedPosition, EnvelopeDecodeError, FeedGeneration, HistoryFault,
    };

    const GENERATION: &str = "4647b956-0af1-47fd-89a0-6a17f81e3d4c";

    #[test]
    fn invalid_envelope_preserves_a_non_sqlx_decode_cause() {
        let position = CommittedPosition::from_storage(GENERATION.parse().unwrap(), 7).unwrap();
        let source = serde_json::from_str::<serde_json::Value>("{").unwrap_err();
        let fault = HistoryFault::InvalidEnvelope {
            position,
            source: EnvelopeDecodeError::Decode(Box::new(source)),
        };
        let HistoryFault::InvalidEnvelope {
            position: found,
            source,
        } = fault
        else {
            panic!("expected an invalid envelope fault");
        };
        assert_eq!(found, position);
        let cause = std::error::Error::source(&source)
            .and_then(|cause| cause.downcast_ref::<serde_json::Error>())
            .unwrap();
        assert_eq!(cause.classify(), serde_json::error::Category::Eof);
    }

    #[test]
    fn head_preserves_the_feed_generation_before_and_after_the_first_append() {
        use CommittedHead::{At, Empty};

        let identity = GENERATION.parse().unwrap();
        let generation = FeedGeneration::from_storage(identity);
        let first = CommittedPosition::from_storage(identity, 1).unwrap();

        assert_eq!(Empty { generation }.generation(), generation);
        assert_eq!(At(first).generation(), generation);
    }

    #[test]
    fn storage_cursor_preserves_generation_and_positive_position() {
        let generation = GENERATION.parse().unwrap();
        let cursor = CommittedPosition::from_storage(generation, i64::MAX).unwrap();
        assert_eq!(
            serde_json::to_value(cursor).unwrap(),
            json!({"generation": GENERATION, "position": i64::MAX})
        );
        for invalid in [i64::MIN, -1, 0] {
            let error = CommittedPosition::from_storage(generation, invalid).unwrap_err();
            assert!(matches!(error, HistoryFault::InvalidMetadata));
        }
    }

    #[test]
    fn cursor_round_trips_the_storage_ceiling() {
        let stored = json!({"generation": GENERATION, "position": i64::MAX});
        let cursor = serde_json::from_value::<CommittedPosition>(stored.clone()).unwrap();
        assert_eq!(serde_json::to_value(cursor).unwrap(), stored);
    }

    #[test]
    fn cursor_refuses_a_position_above_the_storage_ceiling() {
        let error = serde_json::from_value::<CommittedPosition>(
            json!({"generation": GENERATION, "position": u64::MAX}),
        )
        .unwrap_err();
        assert_eq!(
            error.to_string(),
            "committed feed position exceeds the storage range"
        );
    }

    #[test]
    fn cursor_refuses_zero_positions_and_malformed_generations() {
        for stored in [
            json!({"generation": GENERATION, "position": 0}),
            json!({"generation": "malformed", "position": 1}),
        ] {
            let error = serde_json::from_value::<CommittedPosition>(stored).unwrap_err();
            assert_eq!(error.classify(), serde_json::error::Category::Data);
        }
    }
}
