//! Snapshot-bounded SQLite event compaction.

use std::num::NonZeroUsize;

use futures_util::TryStreamExt;
use sqlx::SqlitePool;

use event_sorcery_core::CompactionPolicy;

/// Durable SQLite selection to publish to an archive.
#[derive(Debug, PartialEq, Eq)]
pub struct CompactionArchiveBatch {
    /// Stable ID for immutable publication and retries.
    pub id: String,
    /// Exact serialized event envelopes; persist these bytes without modification.
    pub manifest: Vec<u8>,
}

/// Failure to durably select an archive batch.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum PrepareCompactionArchiveError {
    /// Archive-required mode has not been enabled for the aggregate type.
    #[error("compaction archive requirement is not enabled")]
    NotRequired,
    /// The next envelope or the existing pending batch exceeds the supplied byte limit.
    #[error("compaction archive exceeds the byte limit")]
    ByteLimit,
    /// A limit or retention window cannot be represented in SQLite.
    #[error("compaction archive limit exceeds the SQLite integer range")]
    IntegerRange(#[from] std::num::TryFromIntError),
    /// SQLite could not read or persist the batch.
    #[error(transparent)]
    Storage(#[from] sqlx::Error),
}

/// Select or resume an archive batch without deleting any events.
///
/// A pending batch takes precedence over new selection limits and policy, but
/// is not returned if it exceeds `max_bytes`. Deletion must revalidate eligibility.
///
/// # Errors
///
/// Fails if archival is not required, a batch cannot fit, a numeric bound
/// exceeds SQLite's integer range, or SQLite cannot read or persist the batch.
pub async fn prepare_compaction_archive(
    pool: &SqlitePool,
    aggregate_type: &str,
    policy: CompactionPolicy,
    max_events: NonZeroUsize,
    max_bytes: NonZeroUsize,
) -> Result<Option<CompactionArchiveBatch>, PrepareCompactionArchiveError> {
    let mut transaction = pool.begin_with("BEGIN IMMEDIATE").await?;
    let required: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM archive_required_compaction WHERE aggregate_type = ?1)",
    )
    .bind(aggregate_type)
    .fetch_one(&mut *transaction)
    .await?;
    if !required {
        return Err(PrepareCompactionArchiveError::NotRequired);
    }
    let pending: Option<(String, Option<Vec<u8>>)> = sqlx::query_as(
        "SELECT batch_id, CASE WHEN length(manifest) <= ?2 THEN manifest END
         FROM compaction_archive_batches WHERE aggregate_type = ?1",
    )
    .bind(aggregate_type)
    .bind(i64::try_from(max_bytes.get())?)
    .fetch_optional(&mut *transaction)
    .await?;
    if let Some((id, manifest)) = pending {
        let manifest = manifest.ok_or(PrepareCompactionArchiveError::ByteLimit)?;
        transaction.commit().await?;
        return Ok(Some(CompactionArchiveBatch { id, manifest }));
    }

    let window = match policy {
        CompactionPolicy::Retain => return Ok(None),
        CompactionPolicy::CompactAfterSnapshot => None,
        CompactionPolicy::RetainLast { events } => Some(i64::try_from(events)?),
    };
    let manifest = select_archive_manifest(
        &mut transaction,
        aggregate_type,
        window,
        i64::try_from(max_events.get())?,
        max_bytes.get(),
    )
    .await?;
    let Some(manifest) = manifest else {
        return Ok(None);
    };
    let id = sqlx::query_scalar(
        "INSERT INTO compaction_archive_batches (batch_id, aggregate_type, manifest)
         VALUES (lower(hex(randomblob(16))), ?1, ?2) RETURNING batch_id",
    )
    .bind(aggregate_type)
    .bind(&manifest)
    .fetch_one(&mut *transaction)
    .await?;
    transaction.commit().await?;
    Ok(Some(CompactionArchiveBatch { id, manifest }))
}

async fn select_archive_manifest(
    connection: &mut sqlx::SqliteConnection,
    aggregate_type: &str,
    window: Option<i64>,
    max_events: i64,
    max_bytes: usize,
) -> Result<Option<Vec<u8>>, PrepareCompactionArchiveError> {
    const PREFIX: &[u8] = br#"{"version":1,"events":["#;
    const SUFFIX: &[u8] = b"]}";

    let mut rows = sqlx::query_scalar::<_, String>(
        "SELECT json_object('aggregate_type', event.aggregate_type,
                            'aggregate_id', event.aggregate_id, 'sequence', event.sequence,
                            'event_type', event.event_type, 'event_version', event.event_version,
                            'payload', CAST(event.payload AS TEXT),
                            'metadata', CAST(event.metadata AS TEXT))
         FROM events event JOIN snapshots snapshot USING (aggregate_type, aggregate_id)
         WHERE event.aggregate_type = ?1 AND event.sequence <= snapshot.last_sequence
           AND (?2 IS NULL OR event.sequence <= (
               SELECT max(newest.sequence) FROM events newest
               WHERE newest.aggregate_type = event.aggregate_type
                 AND newest.aggregate_id = event.aggregate_id
           ) - ?2)
         ORDER BY event.aggregate_id, event.sequence LIMIT ?3",
    )
    .bind(aggregate_type)
    .bind(window)
    .bind(max_events)
    .fetch(connection);
    let mut manifest = PREFIX.to_vec();
    while let Some(envelope) = rows.try_next().await? {
        let separator = usize::from(manifest.len() != PREFIX.len());
        let size = manifest
            .len()
            .checked_add(separator)
            .and_then(|size| size.checked_add(envelope.len()))
            .and_then(|size| size.checked_add(SUFFIX.len()));
        if !size.is_some_and(|size| size <= max_bytes) {
            if separator == 0 {
                return Err(PrepareCompactionArchiveError::ByteLimit);
            }
            break;
        }
        if separator != 0 {
            manifest.push(b',');
        }
        manifest.extend_from_slice(envelope.as_bytes());
    }
    if manifest.len() == PREFIX.len() {
        return Ok(None);
    }
    manifest.extend_from_slice(SUFFIX);
    Ok(Some(manifest))
}

/// Delete compactable events that are already represented by snapshots.
///
/// This is a no-op for [`CompactionPolicy::Retain`].
/// [`CompactionPolicy::CompactAfterSnapshot`] removes snapshot-covered events;
/// [`CompactionPolicy::RetainLast`] additionally preserves the trailing sequence
/// window for each aggregate type and id. Neither policy deletes unsnapshotted
/// events or events from streams without snapshots. Ordinary compaction also
/// leaves archive-required aggregate types untouched.
///
/// # Errors
///
/// Returns database errors from the delete query or an encoding error when the
/// retention window cannot be represented as a SQLite integer.
pub async fn compact_events(
    pool: &SqlitePool,
    aggregate_type: &str,
    policy: CompactionPolicy,
) -> Result<u64, sqlx::Error> {
    let result = match policy {
        CompactionPolicy::Retain => return Ok(0),
        CompactionPolicy::CompactAfterSnapshot => {
            sqlx::query(
                "DELETE FROM events \
                 WHERE aggregate_type = ?1 \
                   AND NOT EXISTS ( \
                       SELECT 1 FROM archive_required_compaction WHERE aggregate_type = ?1 \
                   ) \
                   AND sequence <= ( \
                       SELECT last_sequence FROM snapshots \
                       WHERE snapshots.aggregate_type = events.aggregate_type \
                         AND snapshots.aggregate_id = events.aggregate_id \
                   )",
            )
            .bind(aggregate_type)
            .execute(pool)
            .await?
        }
        CompactionPolicy::RetainLast { events } => {
            let window =
                i64::try_from(events).map_err(|source| sqlx::Error::Encode(Box::new(source)))?;

            sqlx::query(
                "DELETE FROM events \
                 WHERE aggregate_type = ?1 \
                   AND NOT EXISTS ( \
                       SELECT 1 FROM archive_required_compaction WHERE aggregate_type = ?1 \
                   ) \
                   AND sequence <= ( \
                       SELECT last_sequence FROM snapshots \
                       WHERE snapshots.aggregate_type = events.aggregate_type \
                         AND snapshots.aggregate_id = events.aggregate_id \
                   ) \
                   AND sequence <= ( \
                       SELECT MAX(newest.sequence) FROM events newest \
                       WHERE newest.aggregate_type = events.aggregate_type \
                         AND newest.aggregate_id = events.aggregate_id \
                   ) - ?2",
            )
            .bind(aggregate_type)
            .bind(window)
            .execute(pool)
            .await?
        }
    };

    Ok(result.rows_affected())
}

/// Persist the requirement to archive events of this aggregate type before compaction.
///
/// Repeated calls leave the requirement in place. Stop or upgrade older compaction
/// writers before calling this function; they do not check the requirement.
///
/// # Errors
///
/// Returns a database error if the requirement could not be recorded.
pub async fn require_compaction_archive(
    pool: &SqlitePool,
    aggregate_type: &str,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO archive_required_compaction (aggregate_type) VALUES (?1)
         ON CONFLICT (aggregate_type) DO NOTHING",
    )
    .bind(aggregate_type)
    .execute(pool)
    .await?;
    Ok(())
}
