//! Validate the independently stored feed head before extending or consuming history.

use sqlx::PgExecutor;

use event_sorcery::{
    CommittedHead, CommittedPosition, CommittedReadError, FeedGeneration, HistoryFault,
};

/// Read lifecycle, anchor and reference evidence in one PostgreSQL snapshot.
pub(crate) async fn read_head<'connection>(
    executor: impl PgExecutor<'connection>,
) -> Result<CommittedHead, CommittedReadError<sqlx::Error>> {
    let row = sqlx::query_file_as!(HeadEvidence, "src/committed_feed/read_head.sql")
        .fetch_one(executor)
        .await
        .map_err(CommittedReadError::Storage)?;

    row.validate()
}

struct HeadEvidence {
    generation: Option<String>,
    anchor_generation: Option<String>,
    position: Option<i64>,
    target_exists: bool,
    beyond_head: bool,
    foreign_history: bool,
}

impl HeadEvidence {
    fn validate(self) -> Result<CommittedHead, CommittedReadError<sqlx::Error>> {
        use HistoryFault::{InvalidMetadata, MissingAnchor};

        let extra_rows = self.beyond_head || self.foreign_history;
        let generation = match (self.generation, self.anchor_generation) {
            (None, None) if !extra_rows => return Err(CommittedReadError::Inactive),
            (Some(_), None) => return Err(MissingAnchor.into()),
            (Some(active), Some(anchor)) if active == anchor => active,
            _ => return Err(InvalidMetadata.into()),
        };

        if self.position.is_some() && !self.target_exists {
            return Err(MissingAnchor.into());
        }
        if extra_rows {
            return Err(InvalidMetadata.into());
        }

        let generation = generation.parse().map_err(|_| InvalidMetadata)?;
        match self.position {
            None => Ok(CommittedHead::Empty {
                generation: FeedGeneration::from_storage(generation),
            }),
            Some(position) => Ok(CommittedHead::At(CommittedPosition::from_storage(
                generation, position,
            )?)),
        }
    }
}
