//! Durable cursors for ordered cross-aggregate event replay.

use serde::{Deserialize, Serialize};
use std::num::NonZeroU64;
use uuid::Uuid;

/// Durable identity of an explicitly activated committed feed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct FeedGeneration(Uuid);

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

    use super::CommittedPosition;

    const GENERATION: &str = "4647b956-0af1-47fd-89a0-6a17f81e3d4c";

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
