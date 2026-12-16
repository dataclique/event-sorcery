//! Read bounded pages and envelopes against a single repeatable-read snapshot.

use cqrs_es::persist::SerializedEvent;
use sqlx::{PgConnection, Postgres, Transaction};
use std::num::NonZeroUsize;

use event_sorcery::{
    CommittedEventReader, CommittedEventRef, CommittedHead, CommittedPosition, CommittedReadError,
    EnvelopeDecodeError, FeedGeneration, HistoryFault, StreamIdentity,
};

use super::read_head;
use crate::PostgresEventRepository;

impl PostgresEventRepository {
    /// Load the envelope at a previously read committed reference.
    pub async fn load_committed(
        &self,
        reference: &CommittedEventRef,
    ) -> Result<SerializedEvent, CommittedReadError<sqlx::Error>> {
        let mut transaction = self.read_snapshot().await?;
        let head = read_head(&mut *transaction).await?;
        let active = head.generation();
        let cursor = reference.position;
        let (generation, position) = cursor.into_storage()?;
        if active != FeedGeneration::from_storage(generation) {
            return Err(CommittedReadError::ForeignGeneration);
        }

        let (aggregate_type, aggregate_id, sequence): (String, String, i64) = sqlx::query_as(
            "SELECT aggregate_type, aggregate_id, sequence FROM public.committed_events
             WHERE generation = $1::text::uuid AND position = $2",
        )
        .bind(generation.to_string())
        .bind(position)
        .fetch_optional(&mut *transaction)
        .await
        .map_err(CommittedReadError::Storage)?
        .ok_or(HistoryFault::MissingReference(cursor))?;
        if aggregate_type != reference.stream.aggregate_type
            || aggregate_id != reference.stream.aggregate_id
            || usize::try_from(sequence).ok() != Some(reference.sequence.get())
        {
            return Err(HistoryFault::ReferenceMismatch(cursor).into());
        }

        let (event_type, event_version, payload, metadata) = sqlx::query_as(
            "SELECT event_type, event_version, payload, metadata FROM public.events
             WHERE aggregate_type = $1 AND aggregate_id = $2 AND sequence = $3",
        )
        .bind(&aggregate_type)
        .bind(&aggregate_id)
        .bind(sequence)
        .fetch_optional(&mut *transaction)
        .await
        .map_err(|source| match source {
            source @ sqlx::Error::ColumnDecode { .. } => HistoryFault::InvalidEnvelope {
                position: cursor,
                source: EnvelopeDecodeError::from(source),
            }
            .into(),
            source => CommittedReadError::Storage(source),
        })?
        .ok_or(HistoryFault::MissingEnvelope(cursor))?;

        transaction
            .commit()
            .await
            .map_err(CommittedReadError::Storage)?;
        Ok(SerializedEvent::new(
            aggregate_id,
            reference.sequence.get(),
            aggregate_type,
            event_type,
            event_version,
            payload,
            metadata,
        ))
    }

    /// Read a bounded page of committed event references.
    pub async fn read_committed(
        &self,
        after: Option<CommittedPosition>,
        through: CommittedPosition,
        limit: NonZeroUsize,
    ) -> Result<Vec<CommittedEventRef>, CommittedReadError<sqlx::Error>> {
        let mut transaction = self.read_snapshot().await?;
        let head = read_head(&mut *transaction).await?;
        let (generation, end) = through.into_storage()?;
        let start = after.map(CommittedPosition::into_storage).transpose()?;

        // Reject foreign cursors before comparing their numeric positions.
        if head.generation() != FeedGeneration::from_storage(generation)
            || start.is_some_and(|(candidate, _)| candidate != generation)
        {
            return Err(CommittedReadError::ForeignGeneration);
        }

        let anchor = match head {
            CommittedHead::At(anchor) => anchor.into_storage()?.1,
            CommittedHead::Empty { .. } => return Err(CommittedReadError::InvalidRange),
            _ => return Err(HistoryFault::InvalidMetadata.into()),
        };
        let start = start.map(|(_, position)| position);
        if end > anchor || start.is_some_and(|position| position > end) {
            return Err(CommittedReadError::InvalidRange);
        }
        let bound = i64::try_from(limit.get()).map_err(|_| CommittedReadError::InvalidLimit)?;
        let generation_text = generation.to_string();
        validate_endpoints(&mut transaction, &generation_text, after, through).await?;

        let rows: Vec<StoredReference> = sqlx::query_as(
            "SELECT position, predecessor, aggregate_type, aggregate_id, sequence
             FROM public.committed_events
             WHERE generation = $1::text::uuid AND position > $2 AND position <= $3
             ORDER BY position LIMIT $4",
        )
        .bind(generation_text)
        .bind(start.unwrap_or(0))
        .bind(end)
        .bind(bound)
        .fetch_all(&mut *transaction)
        .await
        .map_err(CommittedReadError::Storage)?;

        let mut preceding = after;
        let mut references = Vec::with_capacity(rows.len());
        // A valid page is a chain, not just a sorted set of references.
        for StoredReference {
            position,
            predecessor,
            aggregate_type,
            aggregate_id,
            sequence,
        } in rows
        {
            let cursor = CommittedPosition::from_storage(generation, position)?;
            let predecessor = predecessor
                .map(|value| CommittedPosition::from_storage(generation, value))
                .transpose()?;
            if predecessor != preceding {
                return Err(HistoryFault::BrokenPredecessor {
                    expected: preceding,
                    next: cursor,
                }
                .into());
            }
            let sequence = usize::try_from(sequence)
                .ok()
                .and_then(NonZeroUsize::new)
                .ok_or(HistoryFault::InvalidMetadata)?;
            references.push(CommittedEventRef {
                position: cursor,
                stream: StreamIdentity::new(aggregate_type, aggregate_id),
                sequence,
            });
            preceding = Some(cursor);
        }
        if references.len() < limit.get() && preceding != Some(through) {
            return Err(HistoryFault::MissingReference(through).into());
        }
        transaction
            .commit()
            .await
            .map_err(CommittedReadError::Storage)?;
        Ok(references)
    }

    /// Capture the active feed's independently recorded committed boundary.
    pub async fn committed_head(&self) -> Result<CommittedHead, CommittedReadError<sqlx::Error>> {
        read_head(&self.pool).await
    }

    pub(super) async fn read_snapshot(
        &self,
    ) -> Result<Transaction<'static, Postgres>, CommittedReadError<sqlx::Error>> {
        let mut transaction = self
            .pool
            .begin()
            .await
            .map_err(CommittedReadError::Storage)?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            .execute(&mut *transaction)
            .await
            .map_err(CommittedReadError::Storage)?;
        Ok(transaction)
    }
}

impl CommittedEventReader for PostgresEventRepository {
    type Error = sqlx::Error;

    async fn committed_head(&self) -> Result<CommittedHead, CommittedReadError<Self::Error>> {
        Self::committed_head(self).await
    }

    async fn read_committed(
        &self,
        after: Option<CommittedPosition>,
        through: CommittedPosition,
        limit: NonZeroUsize,
    ) -> Result<Vec<CommittedEventRef>, CommittedReadError<Self::Error>> {
        Self::read_committed(self, after, through, limit).await
    }

    async fn load_committed(
        &self,
        reference: &CommittedEventRef,
    ) -> Result<SerializedEvent, CommittedReadError<Self::Error>> {
        Self::load_committed(self, reference).await
    }
}

#[derive(sqlx::FromRow)]
struct StoredReference {
    position: i64,
    predecessor: Option<i64>,
    aggregate_type: String,
    aggregate_id: String,
    sequence: i64,
}

async fn validate_endpoints(
    connection: &mut PgConnection,
    generation: &str,
    after: Option<CommittedPosition>,
    through: CommittedPosition,
) -> Result<(), CommittedReadError<sqlx::Error>> {
    for endpoint in after.into_iter().chain([through]) {
        let (_, position) = endpoint.into_storage()?;
        let exists: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM public.committed_events
                            WHERE generation = $1::text::uuid AND position = $2)",
        )
        .bind(generation)
        .bind(position)
        .fetch_one(&mut *connection)
        .await
        .map_err(CommittedReadError::Storage)?;
        if !exists {
            return Err(HistoryFault::MissingBoundary(endpoint).into());
        }
    }
    Ok(())
}
