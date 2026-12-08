//! Snapshot-bounded SQLite event compaction.

use std::num::NonZeroUsize;

use futures_util::TryStreamExt;
use sqlx::SqlitePool;

use event_sorcery_core::CompactionPolicy;

/// Durable SQLite selection to publish to an archive.
#[derive(Debug, PartialEq, Eq)]
pub struct CompactionArchiveBatch {
    id: String,
    manifest: Vec<u8>,
}

impl CompactionArchiveBatch {
    /// Stable ID for immutable publication and retries.
    #[must_use]
    pub fn id(&self) -> &str {
        &self.id
    }

    /// Exact serialized event envelopes; persist these bytes without modification.
    #[must_use]
    pub fn manifest(&self) -> &[u8] {
        &self.manifest
    }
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
    /// A payload or metadata value cannot be preserved by the archive format.
    #[error("compaction archive cannot preserve this SQLite JSON storage class")]
    UnsupportedJsonStorage,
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
/// Fails if archival is not required, a batch cannot fit, a JSON value uses an
/// unsupported storage class, or SQLite cannot read or persist the batch.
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
         FROM compaction_archive_batches WHERE aggregate_type = ?1
           AND deleted_count IS NULL AND abandoned = 0",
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

fn archive_candidates(
    aggregate_type: &str,
    window: Option<i64>,
    max_events: i64,
    max_bytes: i64,
) -> sqlx::query::QueryAs<'_, sqlx::Sqlite, (bool, Option<String>), sqlx::sqlite::SqliteArguments> {
    sqlx::query_as::<_, (bool, Option<String>)>(
        "SELECT typeof(event.payload) IN ('text', 'integer')
                AND typeof(event.metadata) IN ('text', 'integer'),
                CASE WHEN typeof(event.payload) IN ('text', 'integer')
                      AND typeof(event.metadata) IN ('text', 'integer')
                      AND octet_length(event.payload) <= ?4
                      AND octet_length(event.metadata) <= ?4
                      AND octet_length(event.aggregate_type) <= ?4
                      AND octet_length(event.aggregate_id) <= ?4
                      AND octet_length(event.event_type) <= ?4
                      AND octet_length(event.event_version) <= ?4
                THEN json_object('aggregate_type', event.aggregate_type,
                            'aggregate_id', event.aggregate_id, 'sequence', event.sequence,
                            'event_type', event.event_type, 'event_version', event.event_version,
                            'payload', CAST(event.payload AS TEXT),
                            'metadata', CAST(event.metadata AS TEXT)) END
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
    .bind(max_bytes)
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

    let encoding: String = sqlx::query_scalar("PRAGMA encoding")
        .fetch_one(&mut *connection)
        .await?;
    let max_bytes_sql = i64::try_from(max_bytes)?;
    // UTF-16 can use twice as many bytes as UTF-8. Retain the exact manifest check.
    let storage_byte_ceiling = if encoding == "UTF-8" {
        max_bytes_sql
    } else {
        max_bytes_sql.saturating_mul(2)
    };
    let mut rows = archive_candidates(aggregate_type, window, max_events, storage_byte_ceiling)
        .fetch(connection);
    let mut manifest = PREFIX.to_vec();
    while let Some((supported, envelope)) = rows.try_next().await? {
        let separator = usize::from(manifest.len() != PREFIX.len());
        if !supported {
            if separator == 0 {
                return Err(PrepareCompactionArchiveError::UnsupportedJsonStorage);
            }
            break;
        }
        let Some(envelope) = envelope else {
            if separator == 0 {
                return Err(PrepareCompactionArchiveError::ByteLimit);
            }
            break;
        };
        let size = manifest
            .len()
            .checked_add(separator)
            .and_then(|size| size.checked_add(envelope.len()))
            .and_then(|size| size.checked_add(SUFFIX.len()));
        if size.is_none_or(|size| size > max_bytes) {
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

/// Status of a persisted archive batch, independent of external storage acknowledgements.
#[derive(Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum CompactionArchiveStatus {
    /// Source events have not been deleted for this batch.
    Pending,
    /// The exact verified batch was deleted; contains the number of events removed.
    Applied(u64),
    /// The batch was retired without deleting events.
    Abandoned,
}

/// Read the durable outcome of a batch, including after an unacknowledged commit.
///
/// # Errors
///
/// Returns a storage error if the outcome cannot be loaded.
pub async fn compaction_archive_status(
    pool: &SqlitePool,
    id: &str,
) -> Result<Option<CompactionArchiveStatus>, ApplyCompactionArchiveError> {
    let row: Option<(Option<i64>, bool)> = sqlx::query_as(
        "SELECT deleted_count, abandoned FROM compaction_archive_batches WHERE batch_id = ?1",
    )
    .bind(id)
    .fetch_optional(pool)
    .await?;
    row.map(|(count, abandoned)| match (count, abandoned) {
        (None, false) => Ok(CompactionArchiveStatus::Pending),
        (None, true) => Ok(CompactionArchiveStatus::Abandoned),
        (Some(count), false) if count > 0 => {
            Ok(CompactionArchiveStatus::Applied(u64::try_from(count)?))
        }
        (Some(_), _) => Err(ApplyCompactionArchiveError::Stale),
    })
    .transpose()
}

/// Retire a pending batch without deleting any source events.
///
/// # Errors
///
/// Returns an error if the batch does not exist or cannot be retired.
pub async fn abandon_compaction_archive(
    pool: &SqlitePool,
    id: &str,
) -> Result<(), ApplyCompactionArchiveError> {
    let changed = sqlx::query(
        "UPDATE compaction_archive_batches SET abandoned = 1, manifest = X''
         WHERE batch_id = ?1 AND deleted_count IS NULL",
    )
    .bind(id)
    .execute(pool)
    .await?
    .rows_affected();
    if changed == 1 {
        return Ok(());
    }
    match compaction_archive_status(pool, id).await? {
        None => Err(ApplyCompactionArchiveError::Missing),
        Some(CompactionArchiveStatus::Applied(_)) => {
            Err(ApplyCompactionArchiveError::AlreadyApplied)
        }
        Some(CompactionArchiveStatus::Abandoned) => Ok(()),
        Some(CompactionArchiveStatus::Pending) => Err(ApplyCompactionArchiveError::Stale),
    }
}

/// Protect full replay history for an aggregate type that has never been written.
///
/// The provisioner must establish this before calling: empty tables alone do not
/// prove that a previously used database retains complete history.
///
/// # Errors
///
/// Refuses a type whose prior history cannot be established or a failed database operation.
pub async fn protect_compaction_replay(
    pool: &SqlitePool,
    aggregate_type: &str,
) -> Result<(), ApplyCompactionArchiveError> {
    let mut transaction = pool.begin_with("BEGIN IMMEDIATE").await?;
    let (registered, prior_state): (bool, bool) = sqlx::query_as(
        "SELECT EXISTS (SELECT 1 FROM compaction_archive_replay_requirements
                        WHERE aggregate_type = ?1),
                EXISTS (SELECT 1 FROM events WHERE aggregate_type = ?1)
                OR EXISTS (SELECT 1 FROM snapshots WHERE aggregate_type = ?1)
                OR EXISTS (SELECT 1 FROM compaction_archive_batches WHERE aggregate_type = ?1)
                OR EXISTS (SELECT 1 FROM compaction_deleted_history WHERE aggregate_type = ?1)",
    )
    .bind(aggregate_type)
    .fetch_one(&mut *transaction)
    .await?;
    if registered {
        return Ok(());
    }
    if prior_state {
        return Err(ApplyCompactionArchiveError::UnprovenReplayHistory);
    }
    record_archive_requirement(&mut *transaction, aggregate_type).await?;
    sqlx::query("INSERT INTO compaction_archive_replay_requirements (aggregate_type) VALUES (?1)")
        .bind(aggregate_type)
        .execute(&mut *transaction)
        .await?;
    transaction.commit().await?;
    Ok(())
}

/// Failure to verify or apply archive-backed deletion.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ApplyCompactionArchiveError {
    /// The requested batch does not exist in this store.
    #[error("unknown compaction archive batch")]
    Missing,
    /// The batch was retired without deletion.
    #[error("compaction archive batch was abandoned")]
    Abandoned,
    /// The batch already deleted its selected events and cannot be abandoned.
    #[error("compaction archive batch was already applied")]
    AlreadyApplied,
    /// The complete archive readback did not match the persisted batch.
    #[error("compaction archive readback does not match the selected events")]
    ReadbackMismatch,
    /// One or more events no longer match the selection or deletion policy.
    #[error("compaction archive selection is no longer eligible")]
    Stale,
    /// A registered replay consumer needs this type's history.
    #[error("compaction archive deletion would remove required replay history")]
    ReplayRequired,
    /// Existing history prevents registration as a fresh replay source.
    #[error("cannot establish full replay history for an existing aggregate type")]
    UnprovenReplayHistory,
    /// A count or retention window cannot be represented.
    #[error("compaction archive count or window exceeds the integer range")]
    IntegerRange(#[from] std::num::TryFromIntError),
    /// The stored archive manifest could not be decoded as an exact event selection.
    #[error("invalid compaction archive manifest")]
    Manifest(#[from] serde_json::Error),
    /// SQLite could not read or apply the batch.
    #[error(transparent)]
    Storage(#[from] sqlx::Error),
}

/// Failure to publish, verify or apply the selected archive batch.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum PublishCompactionArchiveError<ArchiveError> {
    /// The archive adapter could not publish or read back the batch.
    #[error("archive publication or readback failed")]
    Archive(#[source] ArchiveError),
    /// SQLite refused or could not complete deletion of the batch.
    #[error(transparent)]
    Apply(#[from] ApplyCompactionArchiveError),
}

/// Publish the selected batch and verify its full durable readback before deletion.
///
/// The callback runs outside the write transaction. It must publish idempotently
/// by batch ID and return bytes read from the durable destination, not the input
/// bytes or a write acknowledgment. The caller must coordinate retention policy
/// changes with compaction and supply the current policy.
///
/// # Errors
///
/// Returns the callback's error or a typed verification or deletion error.
pub async fn publish_compaction_archive<ArchiveError>(
    pool: &SqlitePool,
    batch: &CompactionArchiveBatch,
    policy: CompactionPolicy,
    publish_and_read: impl AsyncFnOnce(&CompactionArchiveBatch) -> Result<Vec<u8>, ArchiveError>,
) -> Result<u64, PublishCompactionArchiveError<ArchiveError>> {
    if let Some(deleted) = completed_archive_or_verify_pending(pool, batch).await? {
        return Ok(deleted);
    }
    let readback = publish_and_read(batch)
        .await
        .map_err(PublishCompactionArchiveError::Archive)?;
    Ok(apply_compaction_archive(pool, &batch.id, policy, &readback).await?)
}

async fn completed_archive_or_verify_pending(
    pool: &SqlitePool,
    batch: &CompactionArchiveBatch,
) -> Result<Option<u64>, ApplyCompactionArchiveError> {
    let (matches, deleted, abandoned, replay_required): (bool, Option<i64>, bool, bool) =
        sqlx::query_as(
            "SELECT manifest = ?2, deleted_count, abandoned,
                EXISTS (SELECT 1 FROM compaction_archive_replay_requirements AS replay
                        WHERE replay.aggregate_type = batch.aggregate_type)
         FROM compaction_archive_batches AS batch WHERE batch_id = ?1",
        )
        .bind(batch.id())
        .bind(batch.manifest())
        .fetch_optional(pool)
        .await?
        .ok_or(ApplyCompactionArchiveError::Missing)?;
    if abandoned {
        return Err(ApplyCompactionArchiveError::Abandoned);
    }
    if let Some(count) = deleted {
        return Ok(Some(u64::try_from(count)?));
    }
    if !matches {
        return Err(ApplyCompactionArchiveError::ReadbackMismatch);
    }
    if replay_required {
        return Err(ApplyCompactionArchiveError::ReplayRequired);
    }
    Ok(None)
}

pub(crate) async fn apply_compaction_archive(
    pool: &SqlitePool,
    id: &str,
    policy: CompactionPolicy,
    durable_readback: &[u8],
) -> Result<u64, ApplyCompactionArchiveError> {
    use ApplyCompactionArchiveError::{
        Abandoned, Missing, ReadbackMismatch, ReplayRequired, Stale,
    };

    let mut transaction = pool.begin_with("BEGIN IMMEDIATE").await?;
    let (aggregate_type, matches, deleted, abandoned): (String, bool, Option<i64>, bool) =
        sqlx::query_as(
            "SELECT aggregate_type, manifest = ?2, deleted_count, abandoned
             FROM compaction_archive_batches WHERE batch_id = ?1",
        )
        .bind(id)
        .bind(durable_readback)
        .fetch_optional(&mut *transaction)
        .await?
        .ok_or(Missing)?;
    if abandoned {
        return Err(Abandoned);
    }
    if let Some(count) = deleted {
        return Ok(u64::try_from(count)?);
    }
    if !matches {
        return Err(ReadbackMismatch);
    }

    let window = match policy {
        CompactionPolicy::Retain => return Err(Stale),
        CompactionPolicy::CompactAfterSnapshot => None,
        CompactionPolicy::RetainLast { events } => Some(i64::try_from(events)?),
    };
    let replay_required: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM compaction_archive_replay_requirements WHERE aggregate_type = ?1)",
    )
    .bind(&aggregate_type)
    .fetch_one(&mut *transaction)
    .await?;
    if replay_required {
        return Err(ReplayRequired);
    }
    let deleted = delete_archived_selection(
        &mut transaction,
        id,
        &aggregate_type,
        window,
        durable_readback,
    )
    .await?;
    transaction.commit().await?;
    Ok(deleted)
}

async fn delete_archived_selection(
    connection: &mut sqlx::SqliteConnection,
    id: &str,
    aggregate_type: &str,
    window: Option<i64>,
    bytes: &[u8],
) -> Result<u64, ApplyCompactionArchiveError> {
    let manifest: ArchiveManifest = serde_json::from_slice(bytes)?;
    if manifest.version != 1 || manifest.events.is_empty() {
        return Err(ApplyCompactionArchiveError::Stale);
    }
    let expected = i64::try_from(manifest.events.len())?;
    for selected in manifest.events {
        if selected.aggregate_type != aggregate_type || selected.sequence < 0 {
            return Err(ApplyCompactionArchiveError::Stale);
        }
        let deleted = sqlx::query(
            "DELETE FROM events AS event
             WHERE event.aggregate_type = ?1 AND event.aggregate_id = ?2 AND event.sequence = ?3
               AND event.event_type = ?4 AND event.event_version = ?5
               AND typeof(event.payload) IN ('text', 'integer')
               AND typeof(event.metadata) IN ('text', 'integer')
               AND CAST(event.payload AS TEXT) = ?6 AND CAST(event.metadata AS TEXT) = ?7
               AND event.sequence <= (SELECT snapshot.last_sequence FROM snapshots snapshot
                   WHERE snapshot.aggregate_type = ?1 AND snapshot.aggregate_id = ?2)
               AND (?8 IS NULL OR event.sequence <= (SELECT max(newest.sequence) FROM events newest
                   WHERE newest.aggregate_type = ?1 AND newest.aggregate_id = ?2) - ?8)",
        )
        .bind(aggregate_type)
        .bind(selected.aggregate_id)
        .bind(selected.sequence)
        .bind(selected.event_type)
        .bind(selected.event_version)
        .bind(selected.payload)
        .bind(selected.metadata)
        .bind(window)
        .execute(&mut *connection)
        .await?
        .rows_affected();
        if deleted != 1 {
            return Err(ApplyCompactionArchiveError::Stale);
        }
    }
    let updated = sqlx::query(
        "UPDATE compaction_archive_batches SET deleted_count = ?2, manifest = X''
             WHERE batch_id = ?1",
    )
    .bind(id)
    .bind(expected)
    .execute(connection)
    .await?
    .rows_affected();
    if updated != 1 {
        return Err(ApplyCompactionArchiveError::Stale);
    }
    Ok(u64::try_from(expected)?)
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct ArchiveManifest<'archive> {
    version: u64,
    #[serde(borrow)]
    events: Vec<ArchiveEnvelope<'archive>>,
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct ArchiveEnvelope<'archive> {
    #[serde(borrow)]
    aggregate_type: std::borrow::Cow<'archive, str>,
    #[serde(borrow)]
    aggregate_id: std::borrow::Cow<'archive, str>,
    sequence: i64,
    #[serde(borrow)]
    event_type: std::borrow::Cow<'archive, str>,
    #[serde(borrow)]
    event_version: std::borrow::Cow<'archive, str>,
    #[serde(borrow)]
    payload: std::borrow::Cow<'archive, str>,
    #[serde(borrow)]
    metadata: std::borrow::Cow<'archive, str>,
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
    record_archive_requirement(pool, aggregate_type).await
}

async fn record_archive_requirement(
    executor: impl sqlx::SqliteExecutor<'_>,
    aggregate_type: &str,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO archive_required_compaction (aggregate_type) VALUES (?1)
         ON CONFLICT (aggregate_type) DO NOTHING",
    )
    .bind(aggregate_type)
    .execute(executor)
    .await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use cqrs_es::persist::SerializedEvent;
    use serde_json::json;

    use event_sorcery::{CommitRequest, SnapshotUpdate, StreamIdentity};

    use super::*;
    use crate::engine::Engine;
    use crate::testing::create_test_pool;

    #[tokio::test]
    async fn archive_budget_uses_utf8_manifest_bytes_on_utf16_storage() {
        let pool = sqlx::sqlite::SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        sqlx::query("PRAGMA encoding = 'UTF-16le'")
            .execute(&pool)
            .await
            .unwrap();
        crate::MIGRATOR.run(&pool).await.unwrap();
        let stream = StreamIdentity::new("utf16-archive", "one");
        let event = SerializedEvent {
            aggregate_type: stream.aggregate_type.clone(),
            aggregate_id: stream.aggregate_id.clone(),
            sequence: 1,
            event_type: "Recorded".to_owned(),
            event_version: "1".to_owned(),
            payload: json!("a".repeat(3072)),
            metadata: json!({}),
        };
        Engine::new(pool.clone())
            .commit(
                CommitRequest::new(stream.clone(), &[event])
                    .with_snapshot(SnapshotUpdate::new(json!({}), 1))
                    .unwrap(),
            )
            .await
            .unwrap();
        let encoding: String = sqlx::query_scalar("PRAGMA encoding")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(encoding, "UTF-16le");
        let mut connection = pool.acquire().await.unwrap();
        let bytes = select_archive_manifest(&mut connection, &stream.aggregate_type, None, 1, 4096)
            .await
            .unwrap()
            .unwrap();
        assert!(bytes.len() < 4096);
    }

    #[tokio::test]
    async fn archive_keeps_the_fitting_prefix_before_an_unsupported_row() {
        let pool = create_test_pool().await.unwrap();
        let stream = StreamIdentity::new("unsupported-tail", "one");
        let events = [json!({}), json!(1.25)]
            .into_iter()
            .enumerate()
            .map(|(index, payload)| SerializedEvent {
                aggregate_type: stream.aggregate_type.clone(),
                aggregate_id: stream.aggregate_id.clone(),
                sequence: index + 1,
                event_type: "Recorded".to_owned(),
                event_version: "1".to_owned(),
                payload,
                metadata: json!({}),
            })
            .collect::<Vec<_>>();
        Engine::new(pool.clone())
            .commit(
                CommitRequest::new(stream.clone(), &events)
                    .with_snapshot(SnapshotUpdate::new(json!({}), 1))
                    .unwrap(),
            )
            .await
            .unwrap();
        let mut connection = pool.acquire().await.unwrap();
        let bytes = select_archive_manifest(&mut connection, &stream.aggregate_type, None, 2, 4096)
            .await
            .unwrap()
            .unwrap();
        let manifest: ArchiveManifest = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(
            manifest
                .events
                .iter()
                .map(|row| row.sequence)
                .collect::<Vec<_>>(),
            [1]
        );
    }

    #[tokio::test]
    async fn archive_budget_stops_at_an_oversized_candidate_without_fetching_its_json() {
        let pool = create_test_pool().await.unwrap();
        let engine = Engine::new(pool.clone());
        let stream = StreamIdentity::new("archive-budget", "one");
        let events = [json!({}), json!("\\\"".repeat(8192)), json!({})]
            .into_iter()
            .enumerate()
            .map(|(index, payload)| SerializedEvent {
                aggregate_type: stream.aggregate_type.clone(),
                aggregate_id: stream.aggregate_id.clone(),
                sequence: index + 1,
                event_type: "Recorded".to_owned(),
                event_version: "1".to_owned(),
                payload,
                metadata: json!({}),
            })
            .collect::<Vec<_>>();
        engine
            .commit(
                CommitRequest::new(stream.clone(), &events)
                    .with_snapshot(SnapshotUpdate::new(json!({}), 1))
                    .unwrap(),
            )
            .await
            .unwrap();
        let candidates = archive_candidates(&stream.aggregate_type, None, 3, 4096)
            .fetch_all(&pool)
            .await
            .unwrap();
        assert_eq!(candidates.len(), 3);
        assert!(matches!(
            &candidates[..],
            [(true, Some(_)), (true, None), (true, Some(_))]
        ));
        let mut connection = pool.acquire().await.unwrap();
        assert!(matches!(
            select_archive_manifest(&mut connection, &stream.aggregate_type, None, 3, 1).await,
            Err(PrepareCompactionArchiveError::ByteLimit)
        ));
        let bytes = select_archive_manifest(&mut connection, &stream.aggregate_type, None, 3, 4096)
            .await
            .unwrap()
            .unwrap();
        let manifest: ArchiveManifest = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(
            manifest
                .events
                .iter()
                .map(|row| row.sequence)
                .collect::<Vec<_>>(),
            [1]
        );
    }
}
