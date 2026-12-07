//! Snapshot-bounded SQLite event compaction.

use sqlx::SqlitePool;

use event_sorcery_core::CompactionPolicy;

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
