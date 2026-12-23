//! Pure validation and replay helpers for materialized-view recovery.

use cqrs_es::Aggregate;
use tracing::warn;

use event_sorcery_core::{MaterializedViewCheckpoint, MaterializedViewReplayRow, SnapshotHistory};

use crate::lifecycle::Lifecycle;
use crate::{
    CompactionPolicy, EventSourced, MaterializedViewError, StreamIdentity, Table,
    validate_snapshot_history,
};

/// Verifies that an entity retains history and that any supplied snapshot
/// boundaries have complete retained prefixes before modifying a view.
///
/// # Errors
///
/// Rejects compactable entities and rebuilds with unproven snapshot history.
pub fn validate_materialized_view_recovery<Entity: EventSourced<Materialized = Table>>(
    histories: &[SnapshotHistory],
) -> Result<(), MaterializedViewError<Entity>> {
    use CompactionPolicy::{CompactAfterSnapshot, Retain, RetainLast};

    let aggregate_type = <Lifecycle<Entity> as Aggregate>::TYPE;
    match Entity::COMPACTION_POLICY {
        Retain => {}
        CompactAfterSnapshot | RetainLast { .. } => {
            return Err(MaterializedViewError::RequiresRetainedHistory { aggregate_type });
        }
    }

    for history in histories {
        validate_snapshot_history(
            StreamIdentity::new(aggregate_type, history.aggregate_id.clone()),
            history.covered_sequence,
            history.retained_events,
        )
        .map_err(MaterializedViewError::UnprovenSnapshotHistory)?;
    }

    Ok(())
}

/// Stateful per-stream replay helper for materialized-view recovery.
///
/// Backends construct this from one [`MaterializedViewReplayRow`] to learn
/// the event sequence to read after, fetch the ordered `(sequence, payload)`
/// rows inside their own transaction, and call [`finish`](Self::finish) to
/// verify snapshot coverage, fold events, and serialize the resulting state.
pub struct MaterializedViewReplay<Entity: EventSourced<Materialized = Table>> {
    aggregate_id: String,
    lifecycle: Lifecycle<Entity>,
    after: u64,
    snapshot_sequence: Option<u64>,
}

impl<Entity: EventSourced<Materialized = Table>> MaterializedViewReplay<Entity> {
    /// Decodes the stored checkpoint (or falls back to genesis on incompatible
    /// JSON) and returns the replay state plus the sequence to read after.
    #[must_use]
    pub fn start(stream: MaterializedViewReplayRow) -> (Self, u64) {
        let aggregate_type = <Lifecycle<Entity> as Aggregate>::TYPE;
        let MaterializedViewReplayRow {
            aggregate_id,
            checkpoint,
            snapshot_sequence,
            ..
        } = stream;

        let (lifecycle, after) = match checkpoint {
            None => (Lifecycle::<Entity>::default(), 0),
            Some(MaterializedViewCheckpoint { sequence, payload }) => {
                match serde_json::from_str(&payload) {
                    Ok(state) => (state, sequence),
                    Err(error) => {
                        warn!(
                            aggregate_type,
                            %aggregate_id,
                            %error,
                            "Replaying incompatible view payload"
                        );
                        (Lifecycle::<Entity>::default(), 0)
                    }
                }
            }
        };

        (
            Self {
                aggregate_id,
                lifecycle,
                after,
                snapshot_sequence,
            },
            after,
        )
    }

    /// Validates snapshot-covered history, folds the loaded events, and
    /// serializes the updated lifecycle payload.
    ///
    /// # Errors
    ///
    /// Preserves unproven-range, payload-decoding, lifecycle, and serialization
    /// failures.
    pub fn finish(
        mut self,
        events: Vec<(i64, String)>,
    ) -> Result<String, MaterializedViewError<Entity>> {
        let aggregate_type = <Lifecycle<Entity> as Aggregate>::TYPE;
        if let Some(covered_through) = self
            .snapshot_sequence
            .filter(|&sequence| sequence > self.after)
        {
            let boundary = i64::try_from(covered_through)
                .map_err(|source| sqlx::Error::Decode(Box::new(source)))?;

            let retained_events = u64::try_from(
                events
                    .iter()
                    .take_while(|(sequence, _)| *sequence <= boundary)
                    .count(),
            )
            .map_err(|source| sqlx::Error::Decode(Box::new(source)))?;

            if retained_events != covered_through - self.after {
                return Err(MaterializedViewError::UnprovenReplayRange {
                    stream: StreamIdentity::new(aggregate_type, self.aggregate_id),
                    after: self.after,
                    covered_through,
                    retained_events,
                });
            }
        }

        for (_, payload) in events {
            let event =
                serde_json::from_str(&payload).map_err(|source| MaterializedViewError::Serde {
                    aggregate_id: self.aggregate_id.clone(),
                    source,
                })?;

            self.lifecycle.apply(event);
        }

        self.lifecycle.clone().into_result()?;
        serde_json::to_string(&self.lifecycle).map_err(|source| MaterializedViewError::Serde {
            aggregate_id: self.aggregate_id,
            source,
        })
    }
}
