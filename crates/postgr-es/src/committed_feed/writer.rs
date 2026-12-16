//! Hold the database writer fence across validation and all appends in a transaction.

use cqrs_es::persist::{PersistenceError, SerializedEvent};
use sqlx::PgConnection;

use event_sorcery::{CommittedHead, CommittedReadError, HistoryFault};

use super::read_head;
use crate::event_repository::WriteContext;

pub(crate) struct FeedAppend {
    position: Option<i64>,
}

pub(crate) enum FeedWriteMode {
    Unmarked,
    Marked(Option<String>),
}

impl FeedAppend {
    pub(crate) async fn lock_in(
        connection: &mut PgConnection,
        schema: &str,
        context: WriteContext,
    ) -> Result<Option<Self>, PersistenceError> {
        let mode = Self::lock_metadata_in(connection, schema)
            .await
            .map_err(|error| context.persistence_error(error))?;
        Self::read_locked(connection, mode, context).await
    }

    pub(crate) async fn lock_metadata_in(
        connection: &mut PgConnection,
        schema: &str,
    ) -> Result<FeedWriteMode, sqlx::Error> {
        if schema != "public" {
            return Ok(FeedWriteMode::Unmarked);
        }
        let has_metadata: bool = sqlx::query_scalar("SELECT public.has_committed_feed_metadata()")
            .fetch_one(&mut *connection)
            .await?;
        if !has_metadata {
            return Ok(FeedWriteMode::Unmarked);
        }
        // Lock lifecycle and anchor without granting the feed writer direct updates.
        let generation = sqlx::query_scalar("SELECT public.lock_committed_feed()::text")
            .fetch_one(connection)
            .await?;
        Ok(FeedWriteMode::Marked(generation))
    }

    pub(crate) async fn read_locked(
        connection: &mut PgConnection,
        mode: FeedWriteMode,
        write_context: WriteContext,
    ) -> Result<Option<Self>, PersistenceError> {
        let FeedWriteMode::Marked(generation) = mode else {
            return Ok(None);
        };
        let position = match read_head(connection).await {
            Ok(CommittedHead::Empty { .. }) => None,
            Ok(CommittedHead::At(anchor)) => {
                Some(anchor.into_storage().map_err(history_write_error)?.1)
            }
            Ok(_) => return Err(history_write_error(HistoryFault::InvalidMetadata)),
            Err(CommittedReadError::Inactive) => return Ok(None),
            Err(CommittedReadError::Storage(source)) => {
                return Err(write_context.persistence_error(source));
            }
            Err(CommittedReadError::IncompleteHistory(fault)) => {
                return Err(history_write_error(fault));
            }
            Err(source) => return Err(PersistenceError::UnknownError(Box::new(source))),
        };
        generation.ok_or_else(|| history_write_error(HistoryFault::InvalidMetadata))?;
        Ok(Some(Self { position }))
    }

    pub(crate) async fn append(
        &mut self,
        connection: &mut PgConnection,
        event: &SerializedEvent,
    ) -> Result<(), PersistenceError> {
        let position = self
            .position
            .map_or(Some(1), |position| position.checked_add(1))
            .ok_or_else(|| PersistenceError::UnknownError(Box::new(FeedPositionExhausted)))?;
        let sequence = i64::try_from(event.sequence).map_err(event_sorcery::EngineError::from)?;
        sqlx::query("SELECT public.append_committed_event($1, $2, $3, $4, $5, $6, $7)")
            .bind(&event.aggregate_type)
            .bind(&event.aggregate_id)
            .bind(sequence)
            .bind(&event.event_type)
            .bind(&event.event_version)
            .bind(&event.payload)
            .bind(&event.metadata)
            .execute(connection)
            .await
            .map_err(|error| PersistenceError::UnknownError(Box::new(error)))?;
        self.position = Some(position);
        Ok(())
    }
}

fn history_write_error(fault: HistoryFault) -> PersistenceError {
    PersistenceError::UnknownError(Box::new(fault))
}

#[derive(Debug, thiserror::Error)]
#[error("committed feed position space exhausted")]
pub(super) struct FeedPositionExhausted;
