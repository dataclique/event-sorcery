//! PostgreSQL persistence through the shared CQRS repository contracts.

use cqrs_es::Aggregate;
use cqrs_es::persist::{
    PersistedEventRepository, PersistenceError, ReplayStream, SerializedEvent, SerializedSnapshot,
};
use serde_json::Value;
use sqlx::{AssertSqlSafe, Row};
use std::num::NonZeroUsize;

use event_sorcery::{
    ClaimDecision, ClaimOutcome, ClaimRead, CommitRequest, EngineError, EventPosition, JobId,
    JobKind, JobPollOrder, JobSettlement, JobSettlementFoldError, LeaseRenewal, PendingJob,
    PreparedJobRenewal, SnapshotUpdate, StreamIdentity, plan_job_renewal,
    validate_expected_version,
};

use crate::{UnknownCommitOutcome, quote_identifier, storage_schema};

/// Pool-backed PostgreSQL repository for the CQRS persistence contract.
///
/// Use it through [`cqrs_es::persist::PersistedEventStore`]. For native entity
/// snapshot-policy enforcement, use [`crate::PostgresBackend`]'s persistence factory.
pub struct PostgresEventRepository {
    /// Application-provisioned PostgreSQL connection pool.
    pub pool: sqlx::PgPool,
}

pub(crate) const LEGACY_BOOTSTRAP_VERSION: i64 = 20_261_112_032_541;

/// Framework-owned PostgreSQL schema migrations.
///
/// Applications apply these migrations to their PostgreSQL pool before using
/// framework persistence. Existing SQLite migrations remain in `sqlite-es`.
pub static MIGRATOR: sqlx::migrate::Migrator = sqlx::migrate!("./migrations");

pub(crate) fn storage_table(schema: &str, table: &str) -> String {
    if schema == "public" {
        return format!("public.{table}");
    }
    let schema = quote_identifier(schema);
    format!("{schema}.{table}")
}

impl PersistedEventRepository for PostgresEventRepository {
    async fn get_events<A: Aggregate>(
        &self,
        aggregate_id: &str,
    ) -> Result<Vec<SerializedEvent>, PersistenceError> {
        Box::pin(self.read_repository())
            .await?
            .get_events::<A>(aggregate_id)
            .await
    }

    async fn get_last_events<A: Aggregate>(
        &self,
        aggregate_id: &str,
        last_sequence: usize,
    ) -> Result<Vec<SerializedEvent>, PersistenceError> {
        Box::pin(self.read_repository())
            .await?
            .get_last_events::<A>(aggregate_id, last_sequence)
            .await
    }

    async fn get_snapshot<A: Aggregate>(
        &self,
        aggregate_id: &str,
    ) -> Result<Option<SerializedSnapshot>, PersistenceError> {
        Box::pin(self.read_repository())
            .await?
            .get_snapshot::<A>(aggregate_id)
            .await
    }

    async fn persist<A: Aggregate>(
        &self,
        events: &[SerializedEvent],
        snapshot_update: Option<(String, Value, usize)>,
    ) -> Result<(), PersistenceError> {
        let snapshot_update = snapshot_update.map(|(aggregate_id, aggregate, snapshot_version)| {
            (
                aggregate_id,
                SnapshotUpdate::new(aggregate, snapshot_version),
            )
        });
        self.persist_updates::<A>(events, snapshot_update).await
    }

    async fn persist_with_snapshot<A: Aggregate>(
        &self,
        events: &[SerializedEvent],
        snapshot_update: Option<SerializedSnapshot>,
    ) -> Result<(), PersistenceError> {
        self.persist_updates::<A>(events, snapshot_update.map(SnapshotUpdate::from_serialized))
            .await
    }

    async fn stream_events<A: Aggregate>(
        &self,
        aggregate_id: &str,
    ) -> Result<ReplayStream, PersistenceError> {
        match Box::pin(self.read_repository()).await {
            Ok(repository) => repository.stream_events::<A>(aggregate_id).await,
            Err(error) => Ok(replay_read_error(error).await),
        }
    }

    async fn stream_all_events<A: Aggregate>(&self) -> Result<ReplayStream, PersistenceError> {
        match Box::pin(self.read_repository()).await {
            Ok(repository) => repository.stream_all_events::<A>().await,
            Err(error) => Ok(replay_read_error(error).await),
        }
    }
}

async fn replay_read_error(error: PersistenceError) -> ReplayStream {
    let (mut feed, stream) = ReplayStream::new(1);
    let _ = feed.push(Err(error)).await;
    stream
}

impl PostgresEventRepository {
    #[cfg(test)]
    pub(crate) fn official(&self) -> postgres_es::PostgresEventRepository {
        self.repository_for("public")
    }

    async fn read_repository(
        &self,
    ) -> Result<postgres_es::PostgresEventRepository, PersistenceError> {
        let mut connection = self.pool.acquire().await.map_err(write_error)?;
        let schema = Box::pin(storage_schema(&mut connection))
            .await
            .map_err(write_error)?;
        Ok(self.repository_for(&schema))
    }

    pub(crate) fn repository_for(&self, schema: &str) -> postgres_es::PostgresEventRepository {
        let repository = postgres_es::PostgresEventRepository::new(self.pool.clone());
        repository.with_tables_and_snapshot_counter(
            AssertSqlSafe(storage_table(schema, "events")),
            AssertSqlSafe(storage_table(schema, "snapshots")),
            "snapshot_version",
        )
    }

    /// Returns the highest globally visible event position below `pg_snapshot_xmin`.
    pub async fn event_head(&self) -> Result<Option<EventPosition>, sqlx::Error> {
        let mut connection = self.pool.acquire().await?;
        let schema = storage_schema(&mut connection).await?;
        let events_table = storage_table(&schema, "events");
        let row: Option<(String, i64)> = sqlx::query_as(AssertSqlSafe(format!(
            "SELECT txid::text, id FROM {events_table}
             WHERE txid < pg_snapshot_xmin(pg_current_snapshot())
             ORDER BY txid DESC, id DESC
             LIMIT 1"
        )))
        .fetch_optional(&mut *connection)
        .await?;

        row.map(|(tx_text, id)| {
            let tx: i64 = tx_text
                .parse()
                .map_err(|source| sqlx::Error::Decode(Box::new(source)))?;

            EventPosition::from_storage(tx, id).ok_or_else(|| {
                sqlx::Error::Protocol(format!("invalid event position ({tx}, {id})"))
            })
        })
        .transpose()
    }

    /// Reads up to `limit` globally ordered events in `(after, through]` below `pg_snapshot_xmin`.
    pub async fn read_events(
        &self,
        after: Option<EventPosition>,
        through: EventPosition,
        limit: NonZeroUsize,
    ) -> Result<Vec<(EventPosition, SerializedEvent)>, sqlx::Error> {
        let storage = |position: EventPosition| {
            position.into_storage().ok_or_else(|| {
                sqlx::Error::Protocol(format!("invalid PostgreSQL event position {position:?}"))
            })
        };

        let (after_tx, after_id) = after.map(storage).transpose()?.unwrap_or_default();
        let (through_tx, through_id) = storage(through)?;
        let bound =
            i64::try_from(limit.get()).map_err(|source| sqlx::Error::Encode(Box::new(source)))?;
        let mut connection = self.pool.acquire().await?;
        let schema = storage_schema(&mut connection).await?;
        let events_table = storage_table(&schema, "events");

        let rows = sqlx::query(AssertSqlSafe(format!(
            "SELECT txid::text AS txid_text, id, aggregate_id, sequence, aggregate_type,
                    event_type, event_version, payload, metadata
             FROM {events_table}
             WHERE txid < pg_snapshot_xmin(pg_current_snapshot())
               AND (txid, id) > ($1::text::xid8, $2)
               AND (txid, id) <= ($3::text::xid8, $4)
             ORDER BY txid ASC, id ASC
             LIMIT $5"
        )))
        .bind(after_tx.to_string())
        .bind(after_id)
        .bind(through_tx.to_string())
        .bind(through_id)
        .bind(bound)
        .fetch_all(&mut *connection)
        .await?;

        rows.into_iter()
            .map(|row| {
                let tx_text: String = row.try_get("txid_text")?;
                let tx: i64 = tx_text
                    .parse()
                    .map_err(|source| sqlx::Error::Decode(Box::new(source)))?;

                let id: i64 = row.try_get("id")?;
                let position = EventPosition::from_storage(tx, id).ok_or_else(|| {
                    sqlx::Error::Protocol(format!("invalid event position ({tx}, {id})"))
                })?;

                let sequence: i64 = row.try_get("sequence")?;
                let sequence = usize::try_from(sequence)
                    .map_err(|source| sqlx::Error::Decode(Box::new(source)))?;

                Ok((
                    position,
                    SerializedEvent::new(
                        row.try_get("aggregate_id")?,
                        sequence,
                        row.try_get("aggregate_type")?,
                        row.try_get("event_type")?,
                        row.try_get("event_version")?,
                        row.try_get("payload")?,
                        row.try_get("metadata")?,
                    ),
                ))
            })
            .collect()
    }

    pub(crate) async fn poll_due_jobs(
        &self,
        kind: &JobKind,
        now_ms: i64,
        order: JobPollOrder<'_>,
        limit: i64,
    ) -> Result<Vec<JobId>, PostgresBackendError> {
        use JobPollOrder::{ById, Oldest};

        if limit <= 0 {
            return Ok(vec![]);
        }

        let mut connection = self.pool.acquire().await?;
        let schema = storage_schema(&mut connection).await?;
        let queue = storage_table(&schema, "job_queue_projection");
        let kind = kind.as_str();

        let rows = match order {
            Oldest => {
                sqlx::query_scalar::<_, String>(AssertSqlSafe(format!(
                    "SELECT view_id FROM {queue}
                     WHERE kind = $1
                       AND ((status = 'pending' AND run_at <= $2)
                         OR (status = 'claimed' AND lease_until < $2))
                     ORDER BY run_at ASC, view_id ASC
                     LIMIT $3"
                )))
                .bind(kind)
                .bind(now_ms)
                .bind(limit)
                .fetch_all(&mut *connection)
                .await?
            }
            ById { after: None } => {
                sqlx::query_scalar::<_, String>(AssertSqlSafe(format!(
                    "SELECT view_id FROM {queue}
                     WHERE kind = $1
                       AND ((status = 'pending' AND run_at <= $2)
                         OR (status = 'claimed' AND lease_until < $2))
                     ORDER BY view_id ASC
                     LIMIT $3"
                )))
                .bind(kind)
                .bind(now_ms)
                .bind(limit)
                .fetch_all(&mut *connection)
                .await?
            }
            ById {
                after: Some(cursor),
            } => {
                sqlx::query_scalar::<_, String>(AssertSqlSafe(format!(
                    "SELECT view_id FROM {queue}
                     WHERE kind = $1
                       AND view_id > $2
                       AND ((status = 'pending' AND run_at <= $3)
                         OR (status = 'claimed' AND lease_until < $3))
                     ORDER BY view_id ASC
                     LIMIT $4"
                )))
                .bind(kind)
                .bind(cursor.to_string())
                .bind(now_ms)
                .bind(limit)
                .fetch_all(&mut *connection)
                .await?
            }
        };

        Ok(rows
            .into_iter()
            .filter_map(|view_id| JobId::from_stream_key(&view_id).ok())
            .collect())
    }

    pub(crate) async fn claim_job<Decide, Won>(
        &self,
        job_id: &str,
        decide: Decide,
    ) -> Result<ClaimOutcome<Won>, PostgresBackendError>
    where
        Decide: FnOnce(Option<ClaimRead>) -> ClaimDecision<Won> + Send,
        Won: Send,
    {
        let mut transaction = self.pool.begin().await?;
        let schema = Box::pin(storage_schema(&mut transaction)).await?;
        let queue = storage_table(&schema, "job_queue_projection");
        // Rebuild takes its table lock before touching rows. Avoid a lock upgrade
        // after acquiring a row that rebuild may need to delete.
        sqlx::query(AssertSqlSafe(format!(
            "LOCK TABLE {queue} IN ROW EXCLUSIVE MODE"
        )))
        .execute(&mut *transaction)
        .await?;
        let row = sqlx::query_as::<_, (i64, String, Option<i64>)>(AssertSqlSafe(format!(
            "SELECT version, payload::text, lease_until
             FROM {queue} WHERE view_id = $1 FOR UPDATE",
        )))
        .bind(job_id)
        .fetch_optional(&mut *transaction)
        .await?
        .map(|(version, payload, lease_until_ms)| ClaimRead {
            version,
            payload,
            lease_until_ms,
        });
        let previous_version = row.as_ref().map(|row| row.version);
        let (event, payload, lease, outcome) = match decide(row) {
            ClaimDecision::Skip => {
                transaction.rollback().await?;
                return Ok(ClaimOutcome::Skip);
            }
            ClaimDecision::Claim {
                event,
                payload,
                lease_until_ms,
                won,
            } => (event, payload, Some(lease_until_ms), ClaimOutcome::Won(won)),
            ClaimDecision::Abandon { event, payload } => {
                (event, payload, None, ClaimOutcome::Abandoned)
            }
        };
        let sequence = i64::try_from(event.sequence)?;
        if event.aggregate_type != "job"
            || event.aggregate_id != job_id
            || previous_version.and_then(|version| version.checked_add(1)) != Some(sequence)
        {
            return Err(PostgresBackendError::InvalidEvent);
        }

        let append = append_events(
            &self.repository_for(&schema),
            &mut transaction,
            "job",
            std::slice::from_ref(&event),
        )
        .await;
        match append {
            Ok(()) => {}
            Err(error) => match adapter_error(error) {
                PersistenceError::OptimisticLockError => {
                    transaction.rollback().await?;
                    return Ok(ClaimOutcome::Contended);
                }
                other => return Err(other.into()),
            },
        }
        let updated = sqlx::query(AssertSqlSafe(format!(
            "UPDATE {queue} SET version = $2, payload = $3::jsonb, lease_until = $4
             WHERE view_id = $1"
        )))
        .bind(job_id)
        .bind(sequence)
        .bind(payload)
        .bind(lease)
        .execute(&mut *transaction)
        .await?;
        if updated.rows_affected() != 1 {
            return Err(PostgresBackendError::ProjectionCount);
        }
        if let Err(error) = transaction.commit().await {
            let rejected = UnknownCommitOutcome::classify(error).map_err(PersistenceError::from)?;
            return Err(rejected.into());
        }
        Ok(outcome)
    }

    pub(crate) async fn renew_job(
        &self,
        job_id: &str,
        claim_seq: i64,
        new_lease_until_ms: i64,
    ) -> Result<LeaseRenewal, PostgresBackendError> {
        let mut transaction = self.pool.begin().await?;

        let schema = Box::pin(storage_schema(&mut transaction)).await?;
        let row = match lock_settlement_checkpoint(&mut transaction, &schema, job_id).await {
            Ok(row) => row,
            Err(error) => return Err(PersistenceError::from(error).into()),
        };

        let Some((version, payload)) = row else {
            transaction.rollback().await?;
            return Ok(LeaseRenewal::Lost);
        };

        // Keep the checked renewal queries on the same store as the locked queue row.
        sqlx::query("SELECT pg_catalog.set_config('search_path', pg_catalog.quote_ident($1) || ', pg_temp', true)")
            .bind(&schema)
            .execute(&mut *transaction)
            .await?;
        let held = sqlx::query_file_scalar!("src/renewal_fence.sql", job_id, claim_seq, version)
            .fetch_one(&mut *transaction)
            .await?;

        if !held {
            transaction.rollback().await?;
            return Ok(LeaseRenewal::Lost);
        }

        let checkpoint = ClaimRead {
            version,
            payload,
            lease_until_ms: None,
        };

        let Some(PreparedJobRenewal { event, payload }) = plan_job_renewal(
            &event_sorcery::JobId::from_stream_key(job_id)?,
            &checkpoint,
            new_lease_until_ms,
        )?
        else {
            transaction.rollback().await?;
            return Ok(LeaseRenewal::Held);
        };

        append_events(
            &self.repository_for(&schema),
            &mut transaction,
            "job",
            std::slice::from_ref(&event),
        )
        .await
        .map_err(adapter_error)?;

        let updated = sqlx::query!(
            "UPDATE job_queue_projection
             SET version = $2, payload = $3::text::jsonb, lease_until = $4
             WHERE view_id = $1",
            job_id,
            i64::try_from(event.sequence)?,
            payload,
            new_lease_until_ms,
        )
        .execute(&mut *transaction)
        .await?;

        if updated.rows_affected() != 1 {
            return Err(PostgresBackendError::ProjectionCount);
        }

        if let Err(error) = transaction.commit().await {
            let rejected = UnknownCommitOutcome::classify(error).map_err(PersistenceError::from)?;
            return Err(rejected.into());
        }
        Ok(LeaseRenewal::Held)
    }

    /// Atomically persists a standalone job's event and queue seed.
    ///
    /// # Errors
    ///
    /// Returns typed persistence errors for invalid jobs, duplicate identities,
    /// and storage failures without committing a partial enqueue.
    pub async fn enqueue(&self, job: PendingJob) -> Result<(), PersistenceError> {
        Box::pin(self.commit(CommitRequest::for_job(job))).await?;
        Ok(())
    }

    pub(crate) async fn enqueue_encoded(
        &self,
        event: SerializedEvent,
        payload: String,
    ) -> Result<(), PersistenceError> {
        let mut transaction = self.pool.begin().await.map_err(write_error)?;
        let schema = Box::pin(storage_schema(&mut transaction))
            .await
            .map_err(write_error)?;
        append_and_seed_job(
            &self.repository_for(&schema),
            &schema,
            &mut transaction,
            &event,
            || Ok(payload),
        )
        .await?;
        if let Err(error) = transaction.commit().await {
            return Err(write_error(UnknownCommitOutcome::classify(error)?).into());
        }
        Ok(())
    }

    async fn persist_updates<A: Aggregate>(
        &self,
        events: &[SerializedEvent],
        snapshot_update: Option<(String, SnapshotUpdate)>,
    ) -> Result<(), PersistenceError> {
        let (request, pending_jobs) =
            CommitRequest::prepare_repository(A::TYPE, events, snapshot_update)?;
        Box::pin(self.commit(request)).await?;
        pending_jobs.mark_committed();
        Ok(())
    }

    async fn commit(&self, request: CommitRequest<'_>) -> Result<(), PersistenceError> {
        let (stream, expected_version, events, snapshot, jobs) = request.check()?.into_parts();
        let settlement = JobSettlement::from_events(events)?;
        let StreamIdentity {
            aggregate_type,
            aggregate_id,
        } = stream;
        let write_context = if settlement.is_some() {
            WriteContext::Settlement
        } else {
            WriteContext::Ordinary
        };
        let (mut transaction, schema) = Box::pin(begin_write(&self.pool, write_context)).await?;
        let events_table = storage_table(&schema, "events");
        let snapshots = storage_table(&schema, "snapshots");
        let locked_settlement = if let Some(settlement) = settlement {
            let row =
                match lock_settlement_checkpoint(&mut transaction, &schema, &aggregate_id).await {
                    // A concurrent renewal can invalidate the serializable snapshot while
                    // locking the queue row. Retry the claim check, not the handler.
                    Err(SettlementCheckpointError::Sql(error))
                        if error
                            .as_database_error()
                            .and_then(sqlx::error::DatabaseError::code)
                            .as_deref()
                            == Some("40001") =>
                    {
                        return Err(PersistenceError::OptimisticLockError);
                    }
                    result => result?,
                };
            Some((settlement, row))
        } else {
            None
        };

        if let Some(expected_version) = expected_version {
            let actual = match sqlx::query_scalar::<_, i64>(AssertSqlSafe(format!(
                r"
                SELECT GREATEST(
                    COALESCE((SELECT MAX(sequence) FROM {events_table}
                              WHERE aggregate_type = $1 AND aggregate_id = $2), 0),
                    COALESCE((SELECT last_sequence FROM {snapshots}
                              WHERE aggregate_type = $1 AND aggregate_id = $2), 0)
                )
                ",
            )))
            .bind(&aggregate_type)
            .bind(&aggregate_id)
            .fetch_one(&mut *transaction)
            .await
            {
                Ok(actual) => actual,
                Err(error) => return Err(write_context.persistence_error(error)),
            };
            validate_expected_version(
                expected_version,
                usize::try_from(actual).map_err(EngineError::from)?,
            )?;
        }

        let settlement_payload = if let Some((settlement, row)) = locked_settlement {
            let expected = expected_version.ok_or(SettlementCheckpointError::MissingPredecessor)?;
            Some(prepare_settlement_checkpoint(expected, row, settlement)?)
        } else {
            None
        };

        let repository = self.repository_for(&schema);
        append_events(&repository, &mut transaction, &aggregate_type, events)
            .await
            .map_err(|error| write_context.adapter_error(error))?;
        if let Some(snapshot) = snapshot {
            let snapshot = snapshot.prepare(events)?;
            let previous = repository
                .get_snapshot_in(&mut transaction, &aggregate_type, &aggregate_id)
                .await?;
            if previous.is_some_and(|previous| previous.current_sequence >= snapshot.last_sequence)
            {
                return Err(EngineError::OptimisticLock.into());
            }
            let snapshot = SerializedSnapshot {
                aggregate_id: aggregate_id.clone(),
                aggregate: snapshot.aggregate,
                current_sequence: snapshot.last_sequence,
                current_snapshot: snapshot.snapshot_version,
            };
            persist_snapshot(
                &repository,
                &snapshots,
                &mut transaction,
                &aggregate_type,
                &snapshot,
            )
            .await
            .map_err(|error| write_context.adapter_error(error))?;
        }

        if let Some(payload) = settlement_payload {
            update_settlement_checkpoint(&mut transaction, &schema, &aggregate_id, payload).await?;
        }

        for job in jobs {
            let event = job.event()?;
            append_and_seed_job(&repository, &schema, &mut transaction, &event, move || {
                Ok(job.queue_payload()?)
            })
            .await?;
        }

        match transaction.commit().await {
            Ok(()) => Ok(()),
            Err(error) => {
                Err(write_context.persistence_error(UnknownCommitOutcome::classify(error)?))
            }
        }
    }
}

async fn begin_write(
    pool: &sqlx::PgPool,
    context: WriteContext,
) -> Result<(sqlx::Transaction<'static, sqlx::Postgres>, String), PersistenceError> {
    let mut transaction = pool.begin().await.map_err(EngineError::from)?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE")
        .execute(&mut *transaction)
        .await
        .map_err(EngineError::from)?;
    let schema = Box::pin(storage_schema(&mut transaction))
        .await
        .map_err(|error| context.persistence_error(error))?;
    Ok((transaction, schema))
}

async fn persist_snapshot(
    repository: &postgres_es::PostgresEventRepository,
    snapshots: &str,
    transaction: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    aggregate_type: &str,
    snapshot: &SerializedSnapshot,
) -> Result<(), PersistenceError> {
    let rows = repository
        .persist_snapshot_in(transaction, aggregate_type, snapshot)
        .await?;
    if rows != 1 {
        return Err(EngineError::OptimisticLock.into());
    }
    sqlx::query(AssertSqlSafe(format!(
        "UPDATE {snapshots} SET timestamp = CURRENT_TIMESTAMP \
            WHERE aggregate_type = $1 AND aggregate_id = $2",
    )))
    .bind(aggregate_type)
    .bind(&snapshot.aggregate_id)
    .execute(&mut **transaction)
    .await
    .map_err(|error| PersistenceError::UnknownError(Box::new(error)))?;
    Ok(())
}

async fn lock_settlement_checkpoint(
    transaction: &mut sqlx::PgConnection,
    schema: &str,
    job_id: &str,
) -> Result<Option<(i64, String)>, SettlementCheckpointError> {
    let queue = storage_table(schema, "job_queue_projection");
    // Follow claim and recovery's table-before-row order before appending.
    sqlx::query(AssertSqlSafe(format!(
        "LOCK TABLE {queue} IN ROW EXCLUSIVE MODE"
    )))
    .execute(&mut *transaction)
    .await?;

    let row = sqlx::query_as(AssertSqlSafe(format!(
        "SELECT version, payload::text FROM {queue} WHERE view_id = $1 FOR UPDATE"
    )))
    .bind(job_id)
    .fetch_optional(transaction)
    .await?;

    Ok(row)
}

fn prepare_settlement_checkpoint(
    expected: usize,
    row: Option<(i64, String)>,
    settlement: JobSettlement,
) -> Result<String, SettlementCheckpointError> {
    let expected = i64::try_from(expected)?;
    let (version, checkpoint) = row.ok_or(SettlementCheckpointError::MissingQueueRow)?;
    if version != expected {
        return Err(SettlementCheckpointError::Version { version, expected });
    }
    Ok(settlement.fold(&checkpoint)?)
}

async fn update_settlement_checkpoint(
    transaction: &mut sqlx::PgConnection,
    schema: &str,
    job_id: &str,
    payload: String,
) -> Result<(), SettlementCheckpointError> {
    let queue = storage_table(schema, "job_queue_projection");
    let updated = sqlx::query(AssertSqlSafe(format!(
        "UPDATE {queue}
         SET version = version + 1, payload = $2::jsonb, lease_until = NULL
         WHERE view_id = $1"
    )))
    .bind(job_id)
    .bind(payload)
    .execute(transaction)
    .await?;
    if updated.rows_affected() != 1 {
        return Err(SettlementCheckpointError::UpdateSuppressed);
    }
    Ok(())
}

#[derive(Debug, thiserror::Error)]
enum SettlementCheckpointError {
    #[error("job settlement has no event predecessor")]
    MissingPredecessor,
    #[error("job settlement has no queue row")]
    MissingQueueRow,
    #[error("job queue checkpoint is at {version}, expected {expected}")]
    Version { version: i64, expected: i64 },
    #[error("job settlement did not update its locked queue row")]
    UpdateSuppressed,
    #[error(transparent)]
    Sql(#[from] sqlx::Error),
    #[error(transparent)]
    Sequence(#[from] std::num::TryFromIntError),
    #[error(transparent)]
    Fold(#[from] JobSettlementFoldError),
}

impl From<SettlementCheckpointError> for PersistenceError {
    fn from(source: SettlementCheckpointError) -> Self {
        match source {
            SettlementCheckpointError::Sql(error) => {
                WriteContext::Settlement.persistence_error(error)
            }
            other => Self::UnknownError(Box::new(other)),
        }
    }
}

#[derive(Debug, thiserror::Error)]
#[error("job queue seed must insert one row, inserted {0}")]
struct QueueSeedRowCount(u64);

pub(crate) async fn append_events(
    repository: &postgres_es::PostgresEventRepository,
    transaction: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    aggregate_type: &str,
    events: &[SerializedEvent],
) -> Result<(), PersistenceError> {
    repository
        .append_serialized_events_in(transaction, aggregate_type, events)
        .await?;
    Ok(())
}

async fn append_and_seed_job(
    repository: &postgres_es::PostgresEventRepository,
    schema: &str,
    transaction: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    event: &SerializedEvent,
    encode_queue_payload: impl FnOnce() -> Result<String, PersistenceError> + Send,
) -> Result<(), PersistenceError> {
    append_events(
        repository,
        transaction,
        &event.aggregate_type,
        std::slice::from_ref(event),
    )
    .await
    .map_err(adapter_error)?;
    let queue = storage_table(schema, "job_queue_projection");
    let inserted = sqlx::query(AssertSqlSafe(format!(
        "INSERT INTO {queue} (view_id, version, payload, lease_until)
         VALUES ($1, 1, $2::JSONB, NULL)"
    )))
    .bind(&event.aggregate_id)
    .bind(encode_queue_payload()?)
    .execute(&mut **transaction)
    .await
    .map_err(write_error)?;
    let count = inserted.rows_affected();
    if count != 1 {
        return Err(PersistenceError::UnknownError(Box::new(QueueSeedRowCount(
            count,
        ))));
    }
    Ok(())
}

/// Failure from PostgreSQL backend bootstrap or durable job operations.
#[derive(Debug, thiserror::Error)]
pub enum PostgresBackendError {
    /// The locked queue checkpoint could not be folded into a renewal.
    #[error(transparent)]
    Renewal(#[from] JobSettlementFoldError),
    /// The claim decision did not identify the next event in the locked stream.
    #[error("claim event must target the next sequence of the locked job stream")]
    InvalidEvent,
    /// PostgreSQL did not update the locked queue row.
    #[error("claim must update exactly one projection row")]
    ProjectionCount,
    /// Acquiring the migration connection or applying the schema failed.
    #[error("PostgreSQL bootstrap failed: {0}")]
    Migration(#[from] sqlx::migrate::MigrateError),
    /// A direct job queue SQL operation failed.
    #[error("PostgreSQL job queue operation failed: {0}")]
    Sql(#[from] sqlx::Error),
    /// The claim event sequence exceeded the supported database range.
    #[error("job sequence out of range: {0}")]
    Sequence(#[from] std::num::TryFromIntError),
    /// Persisting the job event or the initial queue row failed.
    #[error("PostgreSQL job persistence failed: {0}")]
    Persistence(#[from] PersistenceError),
}

pub(crate) fn adapter_error(error: PersistenceError) -> PersistenceError {
    WriteContext::Ordinary.adapter_error(error)
}

fn write_error(error: sqlx::Error) -> EngineError {
    WriteContext::Ordinary.sql_error(error)
}

#[derive(Clone, Copy)]
enum WriteContext {
    Ordinary,
    Settlement,
}

impl WriteContext {
    fn adapter_error(self, error: PersistenceError) -> PersistenceError {
        match error {
            PersistenceError::UnknownError(source) => match source.downcast::<sqlx::Error>() {
                Ok(source) => self.persistence_error(*source),
                Err(source) => PersistenceError::UnknownError(source),
            },
            other => other,
        }
    }

    fn persistence_error(self, error: sqlx::Error) -> PersistenceError {
        use WriteContext::{Ordinary, Settlement};

        match (self, self.sql_error(error)) {
            (Settlement, EngineError::Sql(error))
                if error
                    .as_database_error()
                    .and_then(sqlx::error::DatabaseError::code)
                    .is_some_and(|code| code.starts_with("23")) =>
            {
                PersistenceError::UnknownError(Box::new(error))
            }
            (Ordinary | Settlement, classified) => classified.into(),
        }
    }

    fn sql_error(self, error: sqlx::Error) -> EngineError {
        use EngineError::{OptimisticLock, Sql};

        match error.as_database_error() {
            Some(source) if matches!(source.code().as_deref(), Some("40001" | "40P01")) => {
                match self {
                    Self::Ordinary => OptimisticLock,
                    // A transaction abort does not establish that another claim won.
                    Self::Settlement => Sql(error),
                }
            }
            Some(source) if source.is_unique_violation() => {
                match (source.table(), source.constraint()) {
                    (Some("events"), Some("events_pkey"))
                    | (Some("snapshots"), Some("snapshots_pkey"))
                    | (Some("job_queue_projection"), Some("job_queue_projection_pkey")) => {
                        OptimisticLock
                    }
                    _ => Sql(error),
                }
            }
            Some(_) | None => Sql(error),
        }
    }
}

#[cfg(test)]
mod tests {
    use async_trait::async_trait;
    use cqrs_es::event_sink::EventSink;
    use cqrs_es::persist::{
        PersistedEventRepository, PersistedEventStore, PersistenceError, SerializedEvent,
    };
    use cqrs_es::{Aggregate, AggregateError, CqrsFramework, DomainEvent, EventStore};
    use serde::{Deserialize, Serialize};
    use serde_json::{Value, json};
    use sqlx::PgPool;
    use sqlx::postgres::PgPoolOptions;
    use std::collections::HashMap;
    use std::convert::Infallible;
    use std::num::NonZeroUsize;
    use std::time::Duration;
    use tokio::time::timeout;

    use event_sorcery::{
        CompactionPolicy, Effect, EventBackend, EventSourced, JobClaimResult, JobId, JobKind,
        JobLeaseResult, JobRuntime, JobSettlementResult, Never, Nil, PersistenceBackend,
        SchemaRegistryWriter, SchemaTarget, StoreBuilder, WorkerName, buffer_pending_job,
        pending_job, plan_test_claim, recover_job_queue_row, with_pending_jobs,
    };

    use super::{MIGRATOR, PostgresEventRepository};
    use crate::PostgresBackend;

    #[sqlx::test(migrations = false)]
    async fn an_older_open_transaction_holds_back_the_visible_event_head(pool: PgPool) {
        apply_migrations(&pool).await;
        let repository = PostgresEventRepository { pool: pool.clone() };
        let mut older = pool.begin().await.unwrap();
        sqlx::query("SELECT pg_current_xact_id()")
            .execute(&mut *older)
            .await
            .unwrap();

        let id = JobId::new();
        repository
            .enqueue(pending_job(id.clone(), "note", json!({}), 0))
            .await
            .unwrap();
        assert_eq!(repository.event_head().await.unwrap(), None);

        older.rollback().await.unwrap();
        let head = repository.event_head().await.unwrap().unwrap();
        let page = repository
            .read_events(None, head, NonZeroUsize::MIN)
            .await
            .unwrap();

        assert_eq!(page.len(), 1);
        assert_eq!(page[0].0, head);
        assert_eq!(page[0].1.aggregate_id, id.to_string());
    }

    #[sqlx::test(migrations = false)]
    async fn event_pages_exclude_later_commits_and_the_resume_position(pool: PgPool) {
        apply_migrations(&pool).await;
        let repository = PostgresEventRepository { pool };
        assert_eq!(repository.event_head().await.unwrap(), None);
        let first = JobId::new();
        let second = JobId::new();
        for id in [first.clone(), second.clone()] {
            repository
                .enqueue(pending_job(id, "note", json!({}), 0))
                .await
                .unwrap();
        }

        let head = repository.event_head().await.unwrap().unwrap();
        repository
            .enqueue(pending_job(JobId::new(), "later", json!({}), 0))
            .await
            .unwrap();
        let page = repository
            .read_events(None, head, NonZeroUsize::MIN)
            .await
            .unwrap();
        assert_eq!(page.len(), 1);
        assert_eq!(page[0].1.aggregate_id, first.to_string());

        let rest = repository
            .read_events(Some(page[0].0), head, NonZeroUsize::new(4).unwrap())
            .await
            .unwrap();
        assert_eq!(rest.len(), 1);
        assert_eq!(rest[0].0, head);
        assert_eq!(rest[0].1.aggregate_id, second.to_string());
    }

    #[sqlx::test(migrations = false)]
    async fn invalid_position_is_not_a_missing_checkpoint(pool: PgPool) {
        apply_migrations(&pool).await;
        let repository = PostgresEventRepository { pool };
        let head = event_sorcery::EventPosition::from_storage(1, 1).unwrap();
        let cursor = event_sorcery::EventPosition {
            tx: u64::MAX,
            ..head
        };

        let result = repository
            .read_events(Some(cursor), head, NonZeroUsize::MIN)
            .await;
        assert!(matches!(result, Err(sqlx::Error::Protocol(_))));
    }

    #[derive(Default, Debug, Clone, Serialize, Deserialize)]
    struct RecordedValues {
        values: Vec<String>,
    }

    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    enum ValueEvent {
        Recorded { value: String },
    }

    impl DomainEvent for ValueEvent {
        fn event_type(&self) -> String {
            "Recorded".to_string()
        }

        fn event_version(&self) -> String {
            "1".to_string()
        }
    }

    impl Aggregate for RecordedValues {
        const TYPE: &'static str = "RecordedValues";
        type Command = String;
        type Event = ValueEvent;
        type Error = Infallible;
        type Services = Option<JobId>;

        async fn handle(
            &mut self,
            value: String,
            services: &Option<JobId>,
            sink: &EventSink<Self>,
        ) -> Result<(), Infallible> {
            let mut scratch = self.clone();
            sink.write(ValueEvent::Recorded { value }, &mut scratch)
                .await;
            if let Some(job_id) = services {
                buffer_pending_job(job_id.clone(), "recorded-value", json!({"value": "work"}))
                    .unwrap();
            }
            Ok(())
        }

        fn apply(&mut self, event: ValueEvent) {
            let ValueEvent::Recorded { value } = event;
            self.values.push(value);
        }
    }

    #[async_trait]
    impl EventSourced for RecordedValues {
        type Id = String;
        type Command = String;
        type Event = ValueEvent;
        type Error = Never;
        type Materialized = Nil;
        type Jobs = Nil;

        const AGGREGATE_TYPE: &'static str = "RecordedValues";
        const SCHEMA_VERSION: u64 = 1;
        const SNAPSHOT_SIZE: usize = 1;
        const COMPACTION_POLICY: CompactionPolicy = CompactionPolicy::CompactAfterSnapshot;
        const MATERIALIZED_VIEW: Nil = Nil;

        fn originate(event: &ValueEvent) -> Option<Self> {
            let ValueEvent::Recorded { value } = event;
            Some(Self {
                values: vec![value.clone()],
            })
        }

        fn evolve(entity: &Self, event: &ValueEvent) -> Result<Option<Self>, Never> {
            let ValueEvent::Recorded { value } = event;
            let mut next = entity.clone();
            next.values.push(value.clone());
            Ok(Some(next))
        }

        async fn initialize(value: String) -> Result<Effect<Self>, Never> {
            Ok(Effect::Events(vec![ValueEvent::Recorded { value }]))
        }

        async fn transition(&self, value: String) -> Result<Effect<Self>, Never> {
            Self::initialize(value).await
        }
    }

    #[sqlx::test(migrations = false)]
    async fn unrelated_events_index_does_not_redirect_bootstrap(pool: PgPool) {
        sqlx::raw_sql(
            "CREATE SCHEMA tenant;
                       CREATE SCHEMA reporting;
                       CREATE TABLE reporting.activity (id bigint);
                       CREATE INDEX events ON reporting.activity (id);",
        )
        .execute(&pool)
        .await
        .unwrap();
        let tenant = sqlx::postgres::PgPoolOptions::new()
            .connect_with(
                pool.connect_options()
                    .as_ref()
                    .clone()
                    .options([("search_path", "tenant,reporting")]),
            )
            .await
            .unwrap();
        let backend = PostgresBackend { pool: tenant };
        backend.bootstrap_persistence().await.unwrap();
        let store = StoreBuilder::<RecordedValues, _>::with_backend(backend)
            .build()
            .await
            .unwrap();
        store
            .send(&"fixture".to_owned(), "tenant event".to_owned())
            .await
            .unwrap();
        let stored: (i64, bool) = sqlx::query_as(
            "SELECT (SELECT count(*) FROM tenant.events WHERE aggregate_id = 'fixture'),
            to_regclass('reporting._sqlx_migrations') IS NOT NULL",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(stored, (1, false));
    }

    #[sqlx::test(migrations = false)]
    async fn empty_search_path_schema_does_not_hide_an_existing_store(pool: PgPool) {
        MIGRATOR.run(&pool).await.unwrap();
        let id = "existing".to_owned();
        let store =
            StoreBuilder::<RecordedValues, _>::with_backend(PostgresBackend { pool: pool.clone() })
                .build()
                .await
                .unwrap();
        store.send(&id, "first".to_owned()).await.unwrap();
        sqlx::query("CREATE SCHEMA empty_first")
            .execute(&pool)
            .await
            .unwrap();
        let alternate = sqlx::postgres::PgPoolOptions::new()
            .connect_with(
                pool.connect_options()
                    .as_ref()
                    .clone()
                    .options([("search_path", "empty_first,public")]),
            )
            .await
            .unwrap();
        let backend = PostgresBackend { pool: alternate };
        backend.bootstrap_persistence().await.unwrap();
        let parallel: bool = sqlx::query_scalar("SELECT to_regclass('empty_first.events') IS NOT NULL OR to_regclass('empty_first._sqlx_migrations') IS NOT NULL")
            .fetch_one(&pool).await.unwrap();
        assert!(!parallel);
        let restarted = StoreBuilder::<RecordedValues, _>::with_backend(backend)
            .build()
            .await
            .unwrap();
        assert_eq!(
            restarted.load(&id).await.unwrap().unwrap().values,
            ["first"]
        );
        restarted.send(&id, "second".to_owned()).await.unwrap();
        assert_eq!(
            store.load(&id).await.unwrap().unwrap().values,
            ["first", "second"]
        );
    }

    #[sqlx::test(migrations = false)]
    async fn non_feed_store_preserves_the_configured_schema(pool: PgPool) {
        MIGRATOR.run(&pool).await.unwrap();
        sqlx::raw_sql(
            "CREATE SCHEMA tenant_fixture;
             GRANT USAGE, CREATE ON SCHEMA tenant_fixture TO event_sorcery_feed_test;
             REVOKE USAGE ON SCHEMA public FROM PUBLIC, event_sorcery_feed_test;",
        )
        .execute(&pool)
        .await
        .unwrap();
        let options = pool
            .connect_options()
            .as_ref()
            .clone()
            .username("event_sorcery_feed_test")
            .options([("search_path", "pg_catalog,tenant_fixture,public")]);
        let tenant = sqlx::postgres::PgPoolOptions::new()
            .connect_with(options)
            .await
            .unwrap();
        let backend = PostgresBackend {
            pool: tenant.clone(),
        };
        backend.bootstrap_persistence().await.unwrap();
        sqlx::query("GRANT SELECT ON ALL TABLES IN SCHEMA tenant_fixture TO PUBLIC")
            .execute(&tenant)
            .await
            .unwrap();
        let tenant_versions: Vec<i64> = sqlx::query_scalar(
            "SELECT version FROM tenant_fixture._sqlx_migrations ORDER BY version",
        )
        .fetch_all(&pool)
        .await
        .unwrap();
        assert_eq!(tenant_versions, [super::LEGACY_BOOTSTRAP_VERSION]);
        let public_versions: Vec<i64> =
            sqlx::query_scalar("SELECT version FROM public._sqlx_migrations ORDER BY version")
                .fetch_all(&pool)
                .await
                .unwrap();
        assert_eq!(
            public_versions,
            MIGRATOR
                .iter()
                .map(|migration| migration.version)
                .collect::<Vec<_>>()
        );
        let store = StoreBuilder::<RecordedValues, PostgresBackend>::with_backend(backend)
            .build()
            .await
            .unwrap();
        let id = "schema-bound".to_owned();
        store
            .send(&id, "stored in tenant".to_owned())
            .await
            .unwrap();
        assert_eq!(
            store.load(&id).await.unwrap().unwrap().values,
            ["stored in tenant"]
        );
        let count: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM tenant_fixture.events WHERE aggregate_id = $1",
        )
        .bind(&id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(count, 1);
        let repository = PostgresEventRepository {
            pool: tenant.clone(),
        };
        let job = JobId::new();
        repository
            .enqueue(pending_job(job.clone(), "tenant-job", json!({}), 0))
            .await
            .unwrap();
        let version: i64 = sqlx::query_scalar(
            "SELECT version FROM tenant_fixture.job_queue_projection WHERE view_id = $1",
        )
        .bind(job.to_string())
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(version, 1);
        tenant.close().await;
    }

    #[sqlx::test(migrations = false)]
    async fn first_native_registration_preserves_a_preregistry_snapshot(pool: PgPool) {
        MIGRATOR.run(&pool).await.unwrap();
        let backend = PostgresBackend { pool: pool.clone() };
        let event_store = PersistedEventStore::<_, RecordedValues>::new_snapshot_store(
            backend.persistence_repo(CompactionPolicy::CompactAfterSnapshot),
            1,
        );
        let framework = CqrsFramework::new(event_store, vec![], None);
        framework
            .execute("legacy", "first".to_string())
            .await
            .unwrap();
        let snapshot_sql = "SELECT last_sequence, snapshot_version, payload FROM snapshots \
                            WHERE aggregate_type = 'RecordedValues' AND aggregate_id = 'legacy'";
        let before: (i64, i64, Value) =
            sqlx::query_as(snapshot_sql).fetch_one(&pool).await.unwrap();
        let registry_count: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM events WHERE aggregate_type = 'SchemaRegistry'",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(registry_count, 0);

        let store = StoreBuilder::<RecordedValues, PostgresBackend>::with_backend(backend)
            .build()
            .await
            .unwrap();

        let after: (i64, i64, Value) = sqlx::query_as(snapshot_sql).fetch_one(&pool).await.unwrap();
        assert_eq!(after, before);
        let fresh = "fresh".to_string();
        store.send(&fresh, "new".to_string()).await.unwrap();
        assert_eq!(store.load(&fresh).await.unwrap().unwrap().values, ["new"]);
    }

    #[sqlx::test(migrations = false)]
    async fn native_factory_guards_compactable_snapshots_without_mutation(pool: PgPool) {
        MIGRATOR.run(&pool).await.unwrap();
        let backend = PostgresBackend { pool: pool.clone() };
        let store = PersistedEventStore::<_, RecordedValues>::new_snapshot_store(
            backend.persistence_repo(CompactionPolicy::Retain),
            1,
        );
        let framework = CqrsFramework::new(store, vec![], None);
        framework
            .execute("guarded", "first".to_string())
            .await
            .unwrap();
        for policy in [
            CompactionPolicy::CompactAfterSnapshot,
            CompactionPolicy::RetainLast { events: 10 },
        ] {
            let repository = backend.persistence_repo(policy);
            let snapshot = repository
                .get_snapshot::<RecordedValues>("guarded")
                .await
                .unwrap()
                .unwrap();
            assert_eq!(snapshot.aggregate, json!({"values": ["first"]}));
            assert_eq!(snapshot.current_sequence, 1);
            assert_eq!(snapshot.current_snapshot, 1);
            let missing = repository
                .get_snapshot::<RecordedValues>("missing")
                .await
                .unwrap();
            assert_eq!(missing.map(|snapshot| snapshot.current_sequence), None);
        }

        let incompatible = json!({"obsolete_values": ["first"]});
        sqlx::query("UPDATE snapshots SET payload = $1 WHERE aggregate_id = $2")
            .bind(&incompatible)
            .bind("guarded")
            .execute(&pool)
            .await
            .unwrap();

        for policy in [
            CompactionPolicy::CompactAfterSnapshot,
            CompactionPolicy::RetainLast { events: 10 },
        ] {
            let repository = backend.persistence_repo(policy);
            let error = repository
                .get_snapshot::<RecordedValues>("guarded")
                .await
                .unwrap_err();
            let PersistenceError::DeserializationError(source) = error else {
                panic!("expected an incompatible compactable snapshot to fail");
            };
            let source = source.downcast::<serde_json::Error>().unwrap();
            assert_eq!(source.classify(), serde_json::error::Category::Data);
        }

        let repository = backend.persistence_repo(CompactionPolicy::Retain);
        let snapshot = repository
            .get_snapshot::<RecordedValues>("guarded")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(snapshot.aggregate, incompatible);
        let store = PersistedEventStore::<_, RecordedValues>::new_snapshot_store(repository, 1);
        let loaded = store.load_aggregate("guarded").await.unwrap();
        assert_eq!(loaded.aggregate.values, ["first"]);
        assert_eq!(loaded.current_sequence, 1);
        let stored: Value =
            sqlx::query_scalar("SELECT payload FROM snapshots WHERE aggregate_id = $1")
                .bind("guarded")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(stored, incompatible);

        let framework = CqrsFramework::new(store, vec![], None);
        framework
            .execute("guarded", "second".to_string())
            .await
            .unwrap();
        let repository = backend.persistence_repo(CompactionPolicy::Retain);
        let snapshot = repository
            .get_snapshot::<RecordedValues>("guarded")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(snapshot.current_sequence, 2);
        assert_eq!(snapshot.current_snapshot, 2);
        assert_eq!(snapshot.aggregate, json!({"values": ["first", "second"]}));
        let store = PersistedEventStore::<_, RecordedValues>::new_snapshot_store(repository, 1);
        let reloaded = store.load_aggregate("guarded").await.unwrap();
        assert_eq!(reloaded.aggregate.values, ["first", "second"]);
        assert_eq!(reloaded.current_sequence, 2);
    }

    #[sqlx::test(migrations = false)]
    async fn repository_rejects_gapped_appends_without_writing(pool: PgPool) {
        MIGRATOR.run(&pool).await.unwrap();
        let repository = PostgresEventRepository { pool };
        let mut event = SerializedEvent {
            aggregate_type: RecordedValues::TYPE.to_string(),
            aggregate_id: "version-guard".to_string(),
            sequence: 1,
            event_type: "Recorded".to_string(),
            event_version: "1".to_string(),
            payload: json!({"Recorded": {"value": "first"}}),
            metadata: json!({}),
        };
        for sequence in [2, 0] {
            event.sequence = sequence;
            let result = repository
                .persist::<RecordedValues>(&[event.clone()], None)
                .await;
            assert!(
                matches!(result, Err(PersistenceError::OptimisticLockError)),
                "{result:?}"
            );
            let events = repository
                .get_events::<RecordedValues>("version-guard")
                .await
                .unwrap();
            assert_eq!(events.len(), 0, "{events:?}");
        }

        event.sequence = 1;
        repository
            .persist::<RecordedValues>(&[event.clone()], None)
            .await
            .unwrap();
        let before = repository
            .get_events::<RecordedValues>("version-guard")
            .await
            .unwrap();
        for sequence in [1, 3] {
            event.sequence = sequence;
            let result = repository
                .persist::<RecordedValues>(&[event.clone()], None)
                .await;
            assert!(
                matches!(result, Err(PersistenceError::OptimisticLockError)),
                "{result:?}"
            );
            assert_eq!(
                repository
                    .get_events::<RecordedValues>("version-guard")
                    .await
                    .unwrap(),
                before
            );
        }
        event.sequence = 2;
        let mut skipped = event.clone();
        skipped.sequence = 4;
        let result = repository
            .persist::<RecordedValues>(&[event.clone(), skipped], None)
            .await;
        assert!(
            matches!(result, Err(PersistenceError::OptimisticLockError)),
            "{result:?}"
        );
        assert_eq!(
            repository
                .get_events::<RecordedValues>("version-guard")
                .await
                .unwrap(),
            before
        );
        repository
            .persist::<RecordedValues>(&[event], None)
            .await
            .unwrap();
        assert_eq!(
            repository
                .get_events::<RecordedValues>("version-guard")
                .await
                .unwrap()
                .len(),
            2
        );
    }

    #[sqlx::test(migrations = false)]
    async fn repository_reloads_commands_through_the_generic_cqrs_store(pool: PgPool) {
        MIGRATOR.run(&pool).await.unwrap();
        let repository = PostgresEventRepository { pool: pool.clone() };
        let store = PersistedEventStore::<_, RecordedValues>::new_event_store(repository);
        let framework = CqrsFramework::new(store, vec![], None);
        framework
            .execute("stream", "first".to_string())
            .await
            .unwrap();
        framework
            .execute("stream", "second".to_string())
            .await
            .unwrap();
        framework
            .execute("other", "isolated".to_string())
            .await
            .unwrap();

        let repository = PostgresEventRepository { pool };
        let store = PersistedEventStore::<_, RecordedValues>::new_event_store(repository);
        let restored = store.load_aggregate("stream").await.unwrap();
        assert_eq!(restored.aggregate.values, ["first", "second"]);
        assert_eq!(restored.current_sequence, 2);
        assert_eq!(restored.current_snapshot, None);

        let other = store.load_aggregate("other").await.unwrap();
        assert_eq!(other.aggregate.values, ["isolated"]);
        assert_eq!(other.current_sequence, 1);
    }

    #[sqlx::test(migrations = false)]
    async fn repository_restores_snapshot_and_suffix_with_distinct_counters(pool: PgPool) {
        MIGRATOR.run(&pool).await.unwrap();
        let repository = PostgresEventRepository { pool: pool.clone() };
        let store = PersistedEventStore::<_, RecordedValues>::new_snapshot_store(repository, 2);
        let framework = CqrsFramework::new(store, vec![], None);
        for value in ["first", "second", "third", "fourth", "fifth"] {
            framework
                .execute("stream", value.to_string())
                .await
                .unwrap();
        }

        let repository = PostgresEventRepository { pool };
        let snapshot = repository
            .get_snapshot::<RecordedValues>("stream")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(snapshot.current_sequence, 4);
        assert_eq!(snapshot.current_snapshot, 2);
        assert_eq!(
            snapshot.aggregate,
            json!({"values": ["first", "second", "third", "fourth"]})
        );
        let suffix = repository
            .get_last_events::<RecordedValues>("stream", 4)
            .await
            .unwrap();
        assert_eq!(suffix.len(), 1);
        assert_eq!(suffix[0].sequence, 5);
        assert_eq!(suffix[0].payload, json!({"Recorded": {"value": "fifth"}}));

        let store = PersistedEventStore::<_, RecordedValues>::new_snapshot_store(repository, 2);
        let restored = store.load_aggregate("stream").await.unwrap();
        assert_eq!(
            restored.aggregate.values,
            ["first", "second", "third", "fourth", "fifth"]
        );
        assert_eq!(restored.current_sequence, 5);
        assert_eq!(restored.current_snapshot, Some(2));
    }

    #[sqlx::test(migrations = false)]
    async fn replay_preserves_stream_order_and_aggregate_isolation(pool: PgPool) {
        MIGRATOR.run(&pool).await.unwrap();
        let repository = PostgresEventRepository { pool: pool.clone() };
        let store = PersistedEventStore::<_, RecordedValues>::new_event_store(repository);
        let framework = CqrsFramework::new(store, vec![], None);
        for (stream, value) in [
            ("stream", "first"),
            ("other", "isolated"),
            ("stream", "second"),
        ] {
            framework.execute(stream, value.to_string()).await.unwrap();
        }
        let repository = PostgresEventRepository { pool };
        let mut replay = repository
            .stream_events::<RecordedValues>("stream")
            .await
            .unwrap();
        let mut values = Vec::new();
        while let Some(event) = replay.next::<RecordedValues>(&[]).await {
            let event = event.unwrap();
            values.push((event.aggregate_id, event.sequence, event.payload));
        }
        assert_eq!(
            values,
            [
                (
                    "stream".to_string(),
                    1,
                    ValueEvent::Recorded {
                        value: "first".to_string()
                    }
                ),
                (
                    "stream".to_string(),
                    2,
                    ValueEvent::Recorded {
                        value: "second".to_string()
                    }
                ),
            ]
        );
        let mut replay = repository
            .stream_all_events::<RecordedValues>()
            .await
            .unwrap();
        let mut identities = Vec::new();
        while let Some(event) = replay.next::<RecordedValues>(&[]).await {
            let event = event.unwrap();
            identities.push((event.aggregate_id, event.sequence));
        }
        identities.sort();
        assert_eq!(
            identities,
            [
                ("other".to_string(), 1),
                ("stream".to_string(), 1),
                ("stream".to_string(), 2),
            ]
        );
    }

    #[sqlx::test(migrations = false)]
    async fn competing_commands_preserve_one_winning_snapshot(pool: PgPool) {
        assert_one_winning_snapshot(pool, &["seed"]).await;
    }

    #[sqlx::test(migrations = false)]
    async fn competing_first_commands_preserve_one_winning_snapshot(pool: PgPool) {
        assert_one_winning_snapshot(pool, &[]).await;
    }

    async fn assert_one_winning_snapshot(pool: PgPool, prefix: &[&str]) {
        MIGRATOR.run(&pool).await.unwrap();
        let repository = PostgresEventRepository { pool: pool.clone() };
        let store = PersistedEventStore::<_, RecordedValues>::new_snapshot_store(repository, 1);
        let framework = CqrsFramework::new(store, vec![], None);
        for value in prefix {
            framework
                .execute("stream", (*value).to_owned())
                .await
                .unwrap();
        }

        let left = PersistedEventStore::<_, RecordedValues>::new_snapshot_store(
            PostgresEventRepository { pool: pool.clone() },
            1,
        );
        let right = PersistedEventStore::<_, RecordedValues>::new_snapshot_store(
            PostgresEventRepository { pool: pool.clone() },
            1,
        );
        let left_context = left.load_aggregate("stream").await.unwrap();
        let right_context = right.load_aggregate("stream").await.unwrap();
        let (left_result, right_result) = tokio::join!(
            left.commit(
                vec![ValueEvent::Recorded {
                    value: "left".to_string()
                }],
                left_context,
                HashMap::new()
            ),
            right.commit(
                vec![ValueEvent::Recorded {
                    value: "right".to_string()
                }],
                right_context,
                HashMap::new()
            ),
        );
        let winner = match (left_result, right_result) {
            (Ok(_), Err(AggregateError::AggregateConflict)) => "left",
            (Err(AggregateError::AggregateConflict), Ok(_)) => "right",
            results => panic!("expected one durable winner and one conflict, got {results:?}"),
        };
        let restored = left.load_aggregate("stream").await.unwrap();
        let expected: Vec<_> = prefix
            .iter()
            .copied()
            .chain(std::iter::once(winner))
            .collect();
        let sequence = expected.len();
        assert_eq!(restored.aggregate.values, expected);
        assert_eq!(restored.current_sequence, sequence);
        assert_eq!(restored.current_snapshot, Some(sequence));
        let events = PostgresEventRepository { pool }
            .get_events::<RecordedValues>("stream")
            .await
            .unwrap();
        assert_eq!(
            events
                .iter()
                .map(|event| event.sequence)
                .collect::<Vec<_>>(),
            (1..=sequence).collect::<Vec<_>>()
        );
        assert_eq!(
            events
                .into_iter()
                .map(|event| event.payload)
                .collect::<Vec<_>>(),
            expected
                .into_iter()
                .map(|value| serde_json::json!({"Recorded": {"value": value}}))
                .collect::<Vec<_>>()
        );
    }

    #[sqlx::test(migrations = false)]
    async fn unavailable_pool_surfaces_read_and_replay_errors(pool: PgPool) {
        MIGRATOR.run(&pool).await.unwrap();
        pool.close().await;
        let repository = PostgresEventRepository { pool };
        let error = repository
            .get_events::<RecordedValues>("stream")
            .await
            .unwrap_err();
        let PersistenceError::ConnectionError(source) = error else {
            panic!("expected a connection failure");
        };
        assert!(matches!(
            source.downcast_ref::<sqlx::Error>().unwrap(),
            sqlx::Error::PoolClosed
        ));
        let mut replay = repository
            .stream_all_events::<RecordedValues>()
            .await
            .unwrap();
        let error = replay
            .next::<RecordedValues>(&[])
            .await
            .unwrap()
            .unwrap_err();
        let PersistenceError::ConnectionError(source) = error else {
            panic!("expected a replay connection failure");
        };
        assert!(matches!(
            source.downcast_ref::<sqlx::Error>().unwrap(),
            sqlx::Error::PoolClosed
        ));
        assert_eq!(
            replay
                .next::<RecordedValues>(&[])
                .await
                .map(|event| event.unwrap().sequence),
            None
        );
    }

    #[sqlx::test(migrations = false)]
    async fn stale_version_takes_precedence_over_invalid_snapshot_coverage(pool: PgPool) {
        MIGRATOR.run(&pool).await.unwrap();
        let store =
            PersistedEventStore::<_, RecordedValues>::new_event_store(PostgresEventRepository {
                pool: pool.clone(),
            });
        let repository = PostgresEventRepository { pool };
        let framework = CqrsFramework::new(store, vec![], None);
        framework
            .execute("stream", "first".to_owned())
            .await
            .unwrap();
        let mut event = repository
            .get_events::<RecordedValues>("stream")
            .await
            .unwrap()
            .remove(0);
        event.sequence = 2;
        let invalid_snapshot = || cqrs_es::persist::SerializedSnapshot {
            aggregate_id: "stream".to_owned(),
            aggregate: json!({"values": ["first", "second", "third"]}),
            current_sequence: 3,
            current_snapshot: 1,
        };

        let error = repository
            .persist_with_snapshot::<RecordedValues>(
                std::slice::from_ref(&event),
                Some(invalid_snapshot()),
            )
            .await
            .unwrap_err();
        let PersistenceError::UnknownError(source) = error else {
            panic!("expected invalid snapshot coverage, got {error:?}");
        };
        assert!(matches!(
            source.downcast_ref::<event_sorcery::EngineError>(),
            Some(event_sorcery::EngineError::SnapshotBeyondCurrentVersion {
                proposed: 3,
                current: 2
            })
        ));
        let events = repository
            .get_events::<RecordedValues>("stream")
            .await
            .unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].sequence, 1);
        assert!(
            repository
                .get_snapshot::<RecordedValues>("stream")
                .await
                .unwrap()
                .is_none()
        );

        framework
            .execute("stream", "winner".to_owned())
            .await
            .unwrap();
        let before = repository
            .get_events::<RecordedValues>("stream")
            .await
            .unwrap();
        assert_eq!(before[1].payload, json!({"Recorded": {"value": "winner"}}));
        let error = repository
            .persist_with_snapshot::<RecordedValues>(
                std::slice::from_ref(&event),
                Some(invalid_snapshot()),
            )
            .await
            .unwrap_err();
        assert!(
            matches!(error, PersistenceError::OptimisticLockError),
            "{error:?}"
        );
        assert_eq!(
            repository
                .get_events::<RecordedValues>("stream")
                .await
                .unwrap(),
            before
        );
        assert!(
            repository
                .get_snapshot::<RecordedValues>("stream")
                .await
                .unwrap()
                .is_none()
        );
    }

    #[sqlx::test(migrations = false)]
    async fn snapshot_mid_batch_reloads_every_committed_event(pool: PgPool) {
        MIGRATOR.run(&pool).await.unwrap();
        let repository = PostgresEventRepository { pool: pool.clone() };
        let store = PersistedEventStore::<_, RecordedValues>::new_snapshot_store(repository, 2);
        let context = store.load_aggregate("stream").await.unwrap();
        let events = ["first", "second", "third"]
            .into_iter()
            .map(|value| ValueEvent::Recorded {
                value: value.to_string(),
            })
            .collect();
        store.commit(events, context, HashMap::new()).await.unwrap();
        let repository = PostgresEventRepository { pool };
        let persisted = repository
            .get_events::<RecordedValues>("stream")
            .await
            .unwrap();
        assert_eq!(
            persisted
                .iter()
                .map(|event| event.sequence)
                .collect::<Vec<_>>(),
            [1, 2, 3]
        );
        let snapshot = repository
            .get_snapshot::<RecordedValues>("stream")
            .await
            .unwrap()
            .unwrap();
        let restored = store.load_aggregate("stream").await.unwrap();
        assert_eq!(
            restored.aggregate.values,
            ["first", "second", "third"],
            "snapshot reports sequence {} with payload {}",
            snapshot.current_sequence,
            snapshot.aggregate,
        );
        assert_eq!(restored.current_sequence, 3);
        let suffix = repository
            .get_last_events::<RecordedValues>("stream", snapshot.current_sequence)
            .await
            .unwrap();
        assert_eq!(snapshot.current_sequence, 2);
        assert_eq!(snapshot.current_snapshot, 1);
        assert_eq!(snapshot.aggregate, json!({"values": ["first", "second"]}));
        assert_eq!(suffix.len(), 1);
        assert_eq!(suffix[0].sequence, 3);

        let mut next_event = persisted[0].clone();
        next_event.sequence = 4;
        let error = repository
            .persist_with_snapshot::<RecordedValues>(
                &[next_event],
                Some(cqrs_es::persist::SerializedSnapshot {
                    current_sequence: 5,
                    current_snapshot: snapshot.current_snapshot + 1,
                    ..snapshot
                }),
            )
            .await
            .unwrap_err();
        let PersistenceError::UnknownError(source) = error else {
            panic!("expected a typed excessive-coverage error");
        };
        assert!(matches!(
            source.downcast_ref::<event_sorcery::EngineError>().unwrap(),
            event_sorcery::EngineError::SnapshotBeyondCurrentVersion {
                proposed: 5,
                current: 4
            }
        ));
        let after = repository
            .get_events::<RecordedValues>("stream")
            .await
            .unwrap();
        assert_eq!(after, persisted);
        let snapshot = repository
            .get_snapshot::<RecordedValues>("stream")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(snapshot.current_sequence, 2);
        assert_eq!(snapshot.current_snapshot, 1);
        assert_eq!(snapshot.aggregate, json!({"values": ["first", "second"]}));

        for (current_sequence, aggregate) in [
            (1, json!({"values": ["first"]})),
            (2, json!({"values": ["first", "second"]})),
        ] {
            let mut next = persisted[0].clone();
            next.sequence = 4;
            let result = repository
                .persist_with_snapshot::<RecordedValues>(
                    &[next],
                    Some(cqrs_es::persist::SerializedSnapshot {
                        aggregate_id: "stream".to_string(),
                        aggregate,
                        current_sequence,
                        current_snapshot: 2,
                    }),
                )
                .await;
            assert!(
                matches!(result, Err(PersistenceError::OptimisticLockError)),
                "{result:?}"
            );
            assert_eq!(
                repository
                    .get_events::<RecordedValues>("stream")
                    .await
                    .unwrap(),
                persisted
            );
            let snapshot = repository
                .get_snapshot::<RecordedValues>("stream")
                .await
                .unwrap()
                .unwrap();
            assert_eq!(snapshot.current_sequence, 2);
            assert_eq!(snapshot.current_snapshot, 1);
            assert_eq!(snapshot.aggregate, json!({"values": ["first", "second"]}));
        }
    }

    #[sqlx::test(migrations = false)]
    async fn dispatched_job_and_snapshot_commit_with_the_domain_event(pool: PgPool) {
        MIGRATOR.run(&pool).await.unwrap();
        let job_id = JobId::new();
        let repository = PostgresEventRepository { pool: pool.clone() };
        let store = PersistedEventStore::<_, RecordedValues>::new_snapshot_store(repository, 1);
        let framework = CqrsFramework::new(store, vec![], Some(job_id.clone()));
        with_pending_jobs(async {
            framework
                .execute("stream", "first".to_string())
                .await
                .unwrap();
        })
        .await;

        let repository = PostgresEventRepository { pool: pool.clone() };
        let events = repository
            .get_events::<RecordedValues>("stream")
            .await
            .unwrap();

        assert_eq!(events.len(), 1);
        assert_eq!(events[0].payload, json!({"Recorded": {"value": "first"}}));

        let snapshot = repository
            .get_snapshot::<RecordedValues>("stream")
            .await
            .unwrap()
            .unwrap();

        assert_eq!(snapshot.current_sequence, 1);
        assert_eq!(snapshot.current_snapshot, 1);
        assert_eq!(snapshot.aggregate, json!({"values": ["first"]}));

        let (version, payload, status): (i64, Value, String) = sqlx::query_as(
            "SELECT version, payload, status FROM job_queue_projection WHERE view_id = $1",
        )
        .bind(job_id.to_string())
        .fetch_one(&pool)
        .await
        .unwrap();

        let expected_payload = json!({
            "stream": {"aggregate_type": "RecordedValues", "aggregate_id": "stream"},
            "job": {"value": "work"}
        });

        assert_eq!(version, 1);
        assert_eq!(status, "pending");
        assert_eq!(payload["Live"]["Pending"]["kind"], json!("recorded-value"));
        assert_eq!(payload["Live"]["Pending"]["payload"], expected_payload);

        let event_payload: Value = sqlx::query_scalar(
            r"
            SELECT payload FROM events
            WHERE aggregate_type = 'job' AND aggregate_id = $1 AND sequence = 1
            ",
        )
        .bind(job_id.to_string())
        .fetch_one(&pool)
        .await
        .unwrap();

        assert_eq!(event_payload["Enqueued"]["kind"], json!("recorded-value"));
        assert_eq!(event_payload["Enqueued"]["payload"], expected_payload);
        assert_eq!(
            event_payload["Enqueued"]["run_at"],
            payload["Live"]["Pending"]["run_at"]
        );

        let ordered: Vec<(String, String)> =
            sqlx::query_as("SELECT aggregate_type, aggregate_id FROM events ORDER BY txid, id")
                .fetch_all(&pool)
                .await
                .unwrap();

        assert_eq!(
            ordered,
            [
                ("RecordedValues".into(), "stream".into()),
                ("job".into(), job_id.to_string()),
            ]
        );
    }

    #[sqlx::test(migrations = false)]
    async fn duplicate_dispatch_rolls_back_domain_event_and_snapshot(pool: PgPool) {
        MIGRATOR.run(&pool).await.unwrap();
        let job_id = JobId::new();
        let repository = PostgresEventRepository { pool: pool.clone() };
        let store = PersistedEventStore::<_, RecordedValues>::new_snapshot_store(repository, 1);
        let framework = CqrsFramework::new(store, vec![], Some(job_id.clone()));
        with_pending_jobs(async {
            framework
                .execute("stream", "first".to_string())
                .await
                .unwrap();
        })
        .await;
        let error =
            with_pending_jobs(async { framework.execute("stream", "second".to_string()).await })
                .await
                .unwrap_err();
        assert!(matches!(error, AggregateError::AggregateConflict));

        let repository = PostgresEventRepository { pool: pool.clone() };
        let snapshot = repository
            .get_snapshot::<RecordedValues>("stream")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(snapshot.aggregate, json!({"values": ["first"]}));
        assert_eq!(snapshot.current_sequence, 1);
        assert_eq!(snapshot.current_snapshot, 1);
        let events = repository
            .get_events::<RecordedValues>("stream")
            .await
            .unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].sequence, 1);
        let version: i64 =
            sqlx::query_scalar("SELECT version FROM job_queue_projection WHERE view_id = $1")
                .bind(job_id.to_string())
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(version, 1);
    }

    #[sqlx::test(migrations = false)]
    async fn cancelled_command_rolls_back_and_releases_its_pooled_connection(pool: PgPool) {
        MIGRATOR.run(&pool).await.unwrap();
        let command_pool = PgPoolOptions::new()
            .max_connections(1)
            .connect_with(pool.connect_options().as_ref().clone())
            .await
            .unwrap();
        let mut blocker = pool.begin().await.unwrap();
        sqlx::query("LOCK TABLE job_queue_projection IN ACCESS EXCLUSIVE MODE")
            .execute(&mut *blocker)
            .await
            .unwrap();
        let job_id = JobId::new();
        let repository = PostgresEventRepository {
            pool: command_pool.clone(),
        };
        let store = PersistedEventStore::<_, RecordedValues>::new_snapshot_store(repository, 1);
        let framework = CqrsFramework::new(store, vec![], Some(job_id.clone()));
        let command = tokio::spawn(with_pending_jobs(async move {
            framework.execute("cancelled", "before".to_string()).await
        }));
        timeout(Duration::from_secs(10), async {
            loop {
                let waiting: bool = sqlx::query_scalar(
                    r"
                    SELECT EXISTS (
                        SELECT 1 FROM pg_locks
                        WHERE database = (SELECT oid FROM pg_database
                                          WHERE datname = current_database())
                          AND relation = 'job_queue_projection'::REGCLASS
                          AND NOT granted
                    )
                    ",
                )
                .fetch_one(&pool)
                .await
                .unwrap();
                if waiting {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("command must reach the blocked queue write");
        command.abort();
        assert!(command.await.unwrap_err().is_cancelled());
        blocker.rollback().await.unwrap();

        let rows: (i64, i64, i64, i64) = timeout(
            Duration::from_secs(10),
            sqlx::query_as(
                r"
                SELECT (
                    SELECT COUNT(*) FROM events
                    WHERE aggregate_type = 'RecordedValues' AND aggregate_id = 'cancelled'
                ), (
                    SELECT COUNT(*) FROM snapshots
                    WHERE aggregate_type = 'RecordedValues' AND aggregate_id = 'cancelled'
                ), (
                    SELECT COUNT(*) FROM events WHERE aggregate_type = 'job' AND aggregate_id = $1
                ), (
                    SELECT COUNT(*) FROM job_queue_projection WHERE view_id = $1
                )
                ",
            )
            .bind(job_id.to_string())
            .fetch_one(&command_pool),
        )
        .await
        .expect("cancelled transaction must release the only connection")
        .unwrap();
        assert_eq!(rows, (0, 0, 0, 0));

        let repository = PostgresEventRepository {
            pool: command_pool.clone(),
        };
        let store = PersistedEventStore::<_, RecordedValues>::new_snapshot_store(repository, 1);
        let framework = CqrsFramework::new(store, vec![], Some(job_id));
        with_pending_jobs(async {
            framework
                .execute("cancelled", "after".to_string())
                .await
                .unwrap();
        })
        .await;
        let repository = PostgresEventRepository {
            pool: command_pool.clone(),
        };
        let events = repository
            .get_events::<RecordedValues>("cancelled")
            .await
            .unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].sequence, 1);
        assert_eq!(events[0].payload, json!({"Recorded": {"value": "after"}}));
        command_pool.close().await;
    }

    #[sqlx::test(migrations = false)]
    async fn cancelled_enqueue_rolls_back_and_reuses_its_connection(pool: PgPool) {
        MIGRATOR.run(&pool).await.unwrap();
        let singleton = PgPoolOptions::new()
            .max_connections(1)
            .connect_with((*pool.connect_options()).clone())
            .await
            .unwrap();
        let writer_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&singleton)
            .await
            .unwrap();
        let mut blocker = pool.begin().await.unwrap();
        sqlx::query("LOCK TABLE job_queue_projection IN ACCESS EXCLUSIVE MODE")
            .execute(&mut *blocker)
            .await
            .unwrap();

        let job_id = JobId::new();
        let writer_pool = singleton.clone();
        let pending_id = job_id.clone();
        let pending = tokio::spawn(async move {
            let repository = PostgresEventRepository { pool: writer_pool };
            repository
                .enqueue(pending_job(
                    pending_id,
                    "cancel-probe",
                    json!({"value": "work"}),
                    1_700_000_000_000,
                ))
                .await
        });
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let waiting: bool = sqlx::query_scalar(
                    "SELECT EXISTS (SELECT 1 FROM pg_stat_activity \
                     WHERE pid = $1 AND wait_event_type = 'Lock' \
                     AND query LIKE '%INSERT INTO public.job_queue_projection%')",
                )
                .bind(writer_pid)
                .fetch_one(&pool)
                .await
                .unwrap();
                if waiting {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();

        pending.abort();
        assert!(pending.await.unwrap_err().is_cancelled());
        blocker.rollback().await.unwrap();
        let mut connection = tokio::time::timeout(Duration::from_secs(5), singleton.acquire())
            .await
            .unwrap()
            .unwrap();
        let ready: i32 = sqlx::query_scalar("SELECT 1")
            .fetch_one(&mut *connection)
            .await
            .unwrap();
        assert_eq!(ready, 1);
        let counts: (i64, i64) = sqlx::query_as(
            "SELECT \
             (SELECT COUNT(*) FROM events WHERE aggregate_type = 'job' AND aggregate_id = $1), \
             (SELECT COUNT(*) FROM job_queue_projection WHERE view_id = $1)",
        )
        .bind(job_id.to_string())
        .fetch_one(&mut *connection)
        .await
        .unwrap();
        assert_eq!(counts, (0, 0));
        drop(connection);
        singleton.close().await;
    }

    #[sqlx::test(migrations = false)]
    async fn queue_write_failure_rolls_back_standalone_event(pool: PgPool) {
        MIGRATOR.run(&pool).await.unwrap();
        sqlx::query("ALTER TABLE job_queue_projection ADD CONSTRAINT reject_seed CHECK (FALSE)")
            .execute(&pool)
            .await
            .unwrap();
        let job_id = JobId::new();
        let repository = PostgresEventRepository { pool: pool.clone() };
        let error = repository
            .enqueue(pending_job(
                job_id.clone(),
                "rollback-probe",
                json!({"value": "work"}),
                1_700_000_000_000,
            ))
            .await
            .unwrap_err();
        let PersistenceError::ConnectionError(source) = error else {
            panic!("expected the injected queue constraint failure");
        };
        let database = source
            .downcast_ref::<sqlx::Error>()
            .unwrap()
            .as_database_error()
            .unwrap();
        assert_eq!(database.code().as_deref(), Some("23514"));
        assert_eq!(database.constraint(), Some("reject_seed"));

        let counts: (i64, i64) = sqlx::query_as(
            "SELECT \
             (SELECT COUNT(*) FROM events WHERE aggregate_type = 'job' AND aggregate_id = $1), \
             (SELECT COUNT(*) FROM job_queue_projection WHERE view_id = $1)",
        )
        .bind(job_id.to_string())
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(counts, (0, 0));
    }

    #[sqlx::test(migrations = false)]
    async fn postgres_backend_enqueues_claims_and_renews(pool: PgPool) {
        let backend = PostgresBackend { pool };
        backend.bootstrap_persistence().await.unwrap();
        let job_id = JobId::new();
        let job_key = job_id.to_string();
        let run_at = 1_700_000_000_000;
        let seed = pending_job(job_id.clone(), "standalone", json!({}), run_at);
        backend
            .enqueue(seed.event().unwrap(), seed.queue_payload().unwrap())
            .await
            .unwrap();

        let claim = backend
            .claim(&job_key, |read| {
                plan_test_claim(&job_id, read, run_at, 1_000, 2)
            })
            .await
            .unwrap();
        let event_sorcery::ClaimOutcome::Won(sequence) = claim else {
            panic!("expected the job enqueued through EventBackend to be claimable");
        };
        assert_eq!(sequence, 2);
        assert!(matches!(
            backend
                .renew(&job_key, sequence, run_at + 2_000)
                .await
                .unwrap(),
            event_sorcery::LeaseRenewal::Held
        ));

        let recorded = sqlx::query!(
            "SELECT e.event_type, q.version, q.lease_until
             FROM events e JOIN job_queue_projection q ON q.view_id = e.aggregate_id
             WHERE e.aggregate_type = 'job' AND e.aggregate_id = $1
             ORDER BY e.sequence DESC LIMIT 1",
            job_key,
        )
        .fetch_one(&backend.pool)
        .await
        .unwrap();

        assert_eq!(recorded.event_type, "JobLeaseRenewed");
        assert_eq!(recorded.version, 3);
        assert_eq!(recorded.lease_until, Some(run_at + 2_000));

        sqlx::query!(
            "DELETE FROM job_queue_projection WHERE view_id = $1",
            job_key
        )
        .execute(&backend.pool)
        .await
        .unwrap();

        recover_job_queue_row(&backend, &job_id)
            .await
            .unwrap()
            .unwrap();

        let restored = sqlx::query!(
            "SELECT version, lease_until FROM job_queue_projection WHERE view_id = $1",
            job_key,
        )
        .fetch_one(&backend.pool)
        .await
        .unwrap();

        assert_eq!(
            (restored.version, restored.lease_until),
            (3, Some(run_at + 2_000))
        );

        sqlx::query!("ALTER TABLE job_queue_projection ADD CHECK (version < 4)")
            .execute(&backend.pool)
            .await
            .unwrap();

        let Err(super::PostgresBackendError::Sql(error)) =
            backend.renew(&job_key, sequence, run_at + 3_000).await
        else {
            panic!("expected a SQL constraint rejection");
        };

        assert_eq!(
            error.as_database_error().unwrap().code().as_deref(),
            Some("23514")
        );

        let unchanged = sqlx::query!(
            "SELECT (SELECT MAX(sequence) FROM events WHERE aggregate_type = 'job'
                     AND aggregate_id = $1) AS tail, version, lease_until
             FROM job_queue_projection WHERE view_id = $1",
            job_key,
        )
        .fetch_one(&backend.pool)
        .await
        .unwrap();

        assert_eq!(unchanged.tail, Some(3));
        assert_eq!(
            (unchanged.version, unchanged.lease_until),
            (3, Some(run_at + 2_000))
        );
    }

    #[sqlx::test(migrations = false)]
    async fn settlement_rechecks_the_claim_after_a_same_owner_renewal(pool: PgPool) {
        let writer_pool = PgPoolOptions::new()
            .max_connections(1)
            .connect_with(pool.connect_options().as_ref().clone())
            .await
            .unwrap();

        let backend = PostgresBackend {
            pool: writer_pool.clone(),
        };

        backend.bootstrap_persistence().await.unwrap();
        let runtime = JobRuntime::build(backend).await.unwrap();
        let job_id = JobId::new();
        let job_key = job_id.to_string();

        runtime
            .enqueue_raw(job_id.clone(), JobKind::new("standalone"), json!({}), 1_000)
            .await
            .unwrap();

        let JobClaimResult::Claimed(claim) = runtime
            .claim_job(job_id.clone(), WorkerName::new("worker"), 1_000, 30_000, 10)
            .await
            .unwrap()
        else {
            panic!("expected a live claim");
        };

        let writer_pid = sqlx::query_scalar!(r#"SELECT pg_backend_pid() AS "pid!""#)
            .fetch_one(&writer_pool)
            .await
            .unwrap();

        let mut blocker = pool.begin().await.unwrap();

        let blocker_pid = sqlx::query_scalar!(r#"SELECT pg_backend_pid() AS "pid!""#)
            .fetch_one(&mut *blocker)
            .await
            .unwrap();

        sqlx::query!("LOCK TABLE job_queue_projection IN SHARE ROW EXCLUSIVE MODE")
            .execute(&mut *blocker)
            .await
            .unwrap();

        let handle = claim.handle.clone();
        let progress = runtime.clone();
        let mut ack = tokio::spawn(async move { progress.acknowledge_job(handle).await });

        timeout(Duration::from_secs(5), async {
            tokio::select! {
                () = Box::pin(wait_for_blocker(
                    &pool,
                    writer_pid,
                    blocker_pid,
                    "LOCK TABLE public.job_queue_projection%",
                )) => {},
                result = &mut ack => panic!("settlement did not reach the queue lock: {result:?}"),
            }
        })
        .await
        .unwrap();

        let checkpoint = super::ClaimRead {
            version: 2,
            payload: sqlx::query_scalar!(
                r#"SELECT payload::text AS "payload!" FROM job_queue_projection WHERE view_id = $1"#,
                job_key,
            )
            .fetch_one(&mut *blocker)
            .await
            .unwrap(),
            lease_until_ms: Some(31_000),
        };

        let renewal = super::plan_job_renewal(&job_id, &checkpoint, 60_000)
            .unwrap()
            .unwrap();

        PostgresEventRepository { pool: pool.clone() }
            .official()
            .append_serialized_events_in(&mut blocker, "job", &[renewal.event])
            .await
            .unwrap();

        sqlx::query!(
            "UPDATE job_queue_projection SET version = 3, payload = $2::text::jsonb, lease_until = 60000
             WHERE view_id = $1",
            job_key, renewal.payload,
        )
        .execute(&mut *blocker)
        .await
        .unwrap();

        blocker.commit().await.unwrap();

        assert_eq!(ack.await.unwrap().unwrap(), JobSettlementResult::Applied);
        assert_eq!(
            runtime.acknowledge_job(claim.handle).await.unwrap(),
            JobSettlementResult::Fenced
        );

        let events: Vec<String> = sqlx::query_scalar!(
            "SELECT event_type FROM events
             WHERE aggregate_type = 'job' AND aggregate_id = $1 ORDER BY sequence",
            job_key,
        )
        .fetch_all(&pool)
        .await
        .unwrap();

        assert_eq!(
            events,
            [
                "JobEnqueued",
                "JobClaimed",
                "JobLeaseRenewed",
                "JobSucceeded"
            ]
        );
    }

    async fn apply_migrations(pool: &PgPool) {
        MIGRATOR.run(pool).await.unwrap();
    }

    #[sqlx::test(migrations = false)]
    async fn encoded_enqueue_commits_event_and_seed_together(pool: PgPool) {
        apply_migrations(&pool).await;
        let repository = PostgresEventRepository { pool: pool.clone() };
        let job_id = JobId::new();
        let seed = pending_job(
            job_id.clone(),
            "standalone",
            json!({"value": 1}),
            1_700_000_000_000,
        );

        sqlx::query(
            "ALTER TABLE job_queue_projection ADD CONSTRAINT reject_encoded_seed CHECK (FALSE)",
        )
        .execute(&pool)
        .await
        .unwrap();
        let failure = repository
            .enqueue_encoded(seed.event().unwrap(), seed.queue_payload().unwrap())
            .await;
        let PersistenceError::ConnectionError(source) = failure.unwrap_err() else {
            panic!("expected queue seed constraint error");
        };
        let database = source
            .downcast_ref::<sqlx::Error>()
            .unwrap()
            .as_database_error()
            .unwrap();
        assert_eq!(database.constraint(), Some("reject_encoded_seed"));
        let count: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM events WHERE aggregate_type = 'job' AND aggregate_id = $1",
        )
        .bind(job_id.to_string())
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(count, 0);
        sqlx::query("ALTER TABLE job_queue_projection DROP CONSTRAINT reject_encoded_seed")
            .execute(&pool)
            .await
            .unwrap();

        repository
            .enqueue_encoded(seed.event().unwrap(), seed.queue_payload().unwrap())
            .await
            .unwrap();
        let stored: (i64, String, i64, String, Option<i64>) = sqlx::query_as(
            "SELECT events.sequence, events.event_type, queue.version, queue.status, queue.lease_until
             FROM events JOIN job_queue_projection queue ON queue.view_id = events.aggregate_id
             WHERE events.aggregate_type = 'job' AND events.aggregate_id = $1",
        ).bind(job_id.to_string()).fetch_one(&pool).await.unwrap();
        assert_eq!(
            stored,
            (1, "JobEnqueued".to_owned(), 1, "pending".to_owned(), None)
        );
        assert_eq!(
            committed_job_events(&repository, &job_id.to_string()).await,
            [(1, "JobEnqueued".to_owned())]
        );
    }

    async fn committed_job_events(
        repository: &PostgresEventRepository,
        job_key: &str,
    ) -> Vec<(usize, String)> {
        let rows: Vec<(i64, String)> = sqlx::query_as(
            "SELECT sequence, event_type
             FROM events
             WHERE aggregate_type = 'job' AND aggregate_id = $1
             ORDER BY txid ASC, id ASC",
        )
        .bind(job_key)
        .fetch_all(&repository.pool)
        .await
        .unwrap();

        rows.into_iter()
            .map(|(sequence, event_type)| (usize::try_from(sequence).unwrap(), event_type))
            .collect()
    }

    #[sqlx::test(migrations = false)]
    async fn direct_job_commits_distinguish_rejection_from_disconnect(pool: PgPool) {
        apply_migrations(&pool).await;
        let repository = PostgresEventRepository { pool: pool.clone() };
        let job = JobId::new();
        let job_key = job.to_string();
        let run_at = 1_700_000_000_000;
        let seed = pending_job(job.clone(), "fixture", json!({}), run_at);
        let event = seed.event().unwrap();
        let queue_payload = seed.queue_payload().unwrap();
        let enqueue = || repository.enqueue_encoded(event.clone(), queue_payload.clone());
        let claim = || {
            repository.claim_job(&job_key, |read| {
                plan_test_claim(&job, read, run_at, 1_000, 2)
            })
        };

        for claiming in [false, true] {
            for disconnect in [false, true] {
                sqlx::raw_sql(if disconnect {
                    "CREATE OR REPLACE FUNCTION fail_job_commit() RETURNS trigger LANGUAGE plpgsql AS $$
                       BEGIN PERFORM pg_terminate_backend(pg_backend_pid()); RETURN NULL; END; $$;"
                } else {
                    "CREATE OR REPLACE FUNCTION fail_job_commit() RETURNS trigger LANGUAGE plpgsql AS $$
                       BEGIN RAISE EXCEPTION 'job commit rejected'; END; $$;"
                }).execute(&pool).await.unwrap();
                sqlx::query(
                    "CREATE CONSTRAINT TRIGGER fail_job_commit AFTER INSERT ON events
                     DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION fail_job_commit()",
                )
                .execute(&pool)
                .await
                .unwrap();

                let unknown = if claiming {
                    let Err(error) = claim().await else {
                        panic!("expected claim commit to fail");
                    };
                    match error {
                        super::PostgresBackendError::Persistence(
                            PersistenceError::UnknownError(source),
                        ) => {
                            assert!(source.is::<crate::UnknownCommitOutcome>());
                            true
                        }
                        super::PostgresBackendError::Sql(sqlx::Error::Database(source)) => {
                            assert_eq!(source.code().as_deref(), Some("P0001"));
                            false
                        }
                        other => panic!("unexpected claim failure: {other:?}"),
                    }
                } else {
                    let error = enqueue().await.unwrap_err();
                    match error {
                        PersistenceError::UnknownError(source) => {
                            assert!(source.is::<crate::UnknownCommitOutcome>());
                            true
                        }
                        PersistenceError::ConnectionError(source) => {
                            let sql = source.downcast_ref::<sqlx::Error>().unwrap();
                            assert_eq!(
                                sql.as_database_error().unwrap().code().as_deref(),
                                Some("P0001")
                            );
                            false
                        }
                        other => panic!("unexpected encoded enqueue failure: {other:?}"),
                    }
                };
                assert_eq!(unknown, disconnect);
                let counts: (i64, i64) = sqlx::query_as(
                    "SELECT (SELECT count(*) FROM events),
                            (SELECT COALESCE(max(version), 0) FROM job_queue_projection)",
                )
                .fetch_one(&pool)
                .await
                .unwrap();
                let original = i64::from(claiming);
                assert_eq!(counts, (original, original));
                sqlx::query("DROP TRIGGER fail_job_commit ON events")
                    .execute(&pool)
                    .await
                    .unwrap();
            }
            if !claiming {
                enqueue().await.unwrap();
            }
        }
        assert!(matches!(
            claim().await.unwrap(),
            event_sorcery::ClaimOutcome::Won(2)
        ));
        assert_eq!(
            committed_job_events(&repository, &job_key).await,
            [(1, "JobEnqueued".to_owned()), (2, "JobClaimed".to_owned())]
        );
    }

    #[sqlx::test(migrations = false)]
    async fn suppressed_queue_seed_rolls_back_the_enqueue_event(pool: PgPool) {
        MIGRATOR.run(&pool).await.unwrap();
        sqlx::raw_sql(
            "CREATE FUNCTION suppress_queue_seed() RETURNS trigger LANGUAGE plpgsql AS $$
             BEGIN RETURN NULL; END;
             $$;
             CREATE TRIGGER suppress_queue_seed BEFORE INSERT ON job_queue_projection
             FOR EACH ROW EXECUTE FUNCTION suppress_queue_seed();",
        )
        .execute(&pool)
        .await
        .unwrap();
        let repository = PostgresEventRepository { pool: pool.clone() };
        let encoded = pending_job(JobId::new(), "fixture", json!({}), 0);
        let standalone = pending_job(JobId::new(), "fixture", json!({}), 0);
        for result in [
            repository
                .enqueue_encoded(encoded.event().unwrap(), encoded.queue_payload().unwrap())
                .await,
            repository.enqueue(standalone).await,
        ] {
            let PersistenceError::UnknownError(source) = result.unwrap_err() else {
                panic!("expected a queue seed row count failure");
            };
            let super::QueueSeedRowCount(rows) =
                source.downcast_ref::<super::QueueSeedRowCount>().unwrap();
            assert_eq!(*rows, 0);
        }
        let counts: (i64, i64) = sqlx::query_as(
            "SELECT (SELECT count(*) FROM events), (SELECT count(*) FROM job_queue_projection)",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(counts, (0, 0));
    }

    #[sqlx::test(migrations = false)]
    async fn queue_recovers_a_missing_pending_job_without_workers(pool: PgPool) {
        MIGRATOR.run(&pool).await.unwrap();
        let job_id = JobId::new();
        let repository = PostgresEventRepository { pool: pool.clone() };
        let backend = PostgresBackend { pool: pool.clone() };
        repository
            .enqueue(pending_job(
                job_id.clone(),
                "standalone",
                json!({"value": "first"}),
                1_700_000_000_000,
            ))
            .await
            .unwrap();

        let deleted = sqlx::query("DELETE FROM job_queue_projection WHERE view_id = $1")
            .bind(job_id.to_string())
            .execute(&pool)
            .await
            .unwrap();
        assert_eq!(deleted.rows_affected(), 1);

        let pending = json!({"Pending": {
            "kind": "standalone", "payload": {"value": "first"},
            "run_at": 1_700_000_000_000_i64, "attempt": 0, "claims": 0
        }});
        for _ in 0..2 {
            assert_eq!(
                recover_job_queue_row(&backend, &job_id).await.unwrap(),
                Some(pending.clone())
            );
        }

        let (checkpoint, lease): (i64, Option<i64>) = sqlx::query_as(
            "SELECT version, lease_until FROM job_queue_projection WHERE view_id = $1",
        )
        .bind(job_id.to_string())
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!((checkpoint, lease), (1, None));
    }

    #[sqlx::test(migrations = false)]
    async fn renewal_fence_reads_only_the_claim_and_stream_tail(pool: PgPool) {
        let backend = PostgresBackend { pool: pool.clone() };
        backend.bootstrap_persistence().await.unwrap();
        let runtime = JobRuntime::build(backend).await.unwrap();
        let job_id = JobId::new();

        runtime
            .enqueue_raw(job_id.clone(), JobKind::new("standalone"), json!({}), 1_000)
            .await
            .unwrap();

        let JobClaimResult::Claimed(claim) = runtime
            .claim_job(job_id.clone(), WorkerName::new("worker"), 1_000, 30_000, 10)
            .await
            .unwrap()
        else {
            panic!("expected a live claim");
        };

        for deadline in 40_000..40_032 {
            assert_eq!(
                runtime.renew_job(&claim.handle, deadline).await.unwrap(),
                JobLeaseResult::Held
            );
        }

        let mut transaction = pool.begin().await.unwrap();

        sqlx::query!("SET LOCAL enable_seqscan = off")
            .execute(&mut *transaction)
            .await
            .unwrap();

        sqlx::query!("SET LOCAL enable_bitmapscan = off")
            .execute(&mut *transaction)
            .await
            .unwrap();

        let explain = format!(
            "EXPLAIN (ANALYZE, FORMAT JSON) {}",
            include_str!("renewal_fence.sql")
        );

        let plan: Value = sqlx::query_scalar(sqlx::AssertSqlSafe(explain))
            .bind(job_id.to_string())
            .bind(2_i64)
            .bind(34_i64)
            .fetch_one(&mut *transaction)
            .await
            .unwrap();

        let mut nodes = vec![&plan[0]["Plan"]];
        let mut visited = 0.0;

        while let Some(node) = nodes.pop() {
            if node["Relation Name"] == "events" {
                let returned = node["Actual Rows"].as_f64().unwrap();
                let filtered = node["Rows Removed by Filter"].as_f64().unwrap_or_default();
                let loops = node["Actual Loops"].as_f64().unwrap();

                visited = loops.mul_add(returned + filtered, visited);
            }

            if let Some(children) = node["Plans"].as_array() {
                nodes.extend(children);
            }
        }

        assert!(
            visited <= 2.0,
            "only the claim and stream tail should be read: {plan}"
        );
    }

    #[sqlx::test(migrations = false)]
    async fn competing_claims_commit_one_event_and_lease(pool: PgPool) {
        MIGRATOR.run(&pool).await.unwrap();
        let job_id = JobId::new();
        let job_key = job_id.to_string();
        let run_at = 1_700_000_000_000_i64;
        let lease_until_ms = run_at + 10_000;
        PostgresEventRepository { pool: pool.clone() }
            .enqueue(pending_job(job_id, "standalone", json!({}), run_at))
            .await
            .unwrap();

        let options = pool.connect_options();
        let (first_pool, second_pool) = tokio::try_join!(
            PgPoolOptions::new()
                .max_connections(1)
                .connect_with((*options).clone()),
            PgPoolOptions::new()
                .max_connections(1)
                .connect_with((*options).clone()),
        )
        .unwrap();
        let first = PostgresEventRepository { pool: first_pool };
        let second = PostgresEventRepository { pool: second_pool };
        let decide = move |job_key: &str, read: Option<event_sorcery::ClaimRead>| {
            let read = read.unwrap();
            if read.lease_until_ms.is_some() {
                return event_sorcery::ClaimDecision::Skip;
            }
            assert_eq!(read.version, 1);
            let worker = "worker:01HF7YAT000000000000000001";
            let claim_id = "01HF7YAT000000000000000002";
            event_sorcery::ClaimDecision::Claim {
                event: SerializedEvent {
                    aggregate_id: job_key.to_owned(),
                    sequence: 2,
                    aggregate_type: "job".to_owned(),
                    event_type: "JobClaimed".to_owned(),
                    event_version: "1.0".to_owned(),
                    payload: json!({"Claimed": {"worker": worker, "claim_id": claim_id,
                        "lease_until": lease_until_ms}}),
                    metadata: json!({}),
                },
                payload: json!({"Live": {"Claimed": {"kind": "standalone", "payload": {},
                    "worker": worker, "claim_id": claim_id, "run_at": run_at,
                    "lease_until": lease_until_ms,
                    "attempt": 0, "claims": 1}}})
                .to_string(),
                lease_until_ms,
                won: lease_until_ms,
            }
        };
        sqlx::raw_sql(
            "CREATE FUNCTION reject_claim_projection() RETURNS trigger LANGUAGE plpgsql AS $$
             BEGIN
                 IF EXISTS (SELECT 1 FROM events WHERE aggregate_type = 'job'
                            AND aggregate_id = NEW.view_id AND sequence = NEW.version
                            AND event_type = 'JobClaimed') THEN
                     RAISE EXCEPTION 'injected projection failure after claim append';
                 END IF;
                 RETURN NEW;
             END;
             $$;
             CREATE TRIGGER reject_claim_projection BEFORE UPDATE ON job_queue_projection
             FOR EACH ROW EXECUTE FUNCTION reject_claim_projection();",
        )
        .execute(&pool)
        .await
        .unwrap();
        let Err(super::PostgresBackendError::Sql(sqlx::Error::Database(error))) = first
            .claim_job(&job_key, |read| decide(&job_key, read))
            .await
        else {
            panic!("expected the injected projection write failure");
        };
        assert_eq!(
            error.message(),
            "injected projection failure after claim append"
        );

        assert_unclaimed(&pool, &job_key).await;
        verify_suppressed_claim_update(&pool, &first, &job_key, decide).await;
        sqlx::query("DROP TRIGGER reject_claim_projection ON job_queue_projection")
            .execute(&pool)
            .await
            .unwrap();

        verify_claim_cancellation(&pool, &first.pool, &job_key, decide).await;
        verify_competing_claims(&pool, &first, &second, &job_key, lease_until_ms, decide).await;
        verify_stale_projection_claim(&first, run_at, decide).await;
    }

    async fn verify_suppressed_claim_update(
        pool: &PgPool,
        writer: &PostgresEventRepository,
        job_key: &str,
        decide: impl FnOnce(&str, Option<event_sorcery::ClaimRead>) -> event_sorcery::ClaimDecision<i64>
        + Send,
    ) {
        sqlx::query(
            "CREATE OR REPLACE FUNCTION reject_claim_projection() RETURNS trigger LANGUAGE plpgsql AS $$
             BEGIN
                 IF NOT EXISTS (SELECT 1 FROM events WHERE aggregate_type = 'job'
                                AND aggregate_id = NEW.view_id AND sequence = NEW.version
                                AND event_type = 'JobClaimed') THEN
                     RAISE EXCEPTION 'claim must append before updating its projection';
                 END IF;
                 RETURN NULL;
             END;
             $$",
        )
        .execute(pool)
        .await
        .unwrap();
        let claim = writer
            .claim_job(job_key, |read| decide(job_key, read))
            .await;
        assert!(matches!(
            claim,
            Err(super::PostgresBackendError::ProjectionCount)
        ));
        assert_unclaimed(pool, job_key).await;
    }

    async fn assert_unclaimed(pool: &PgPool, job_key: &str) {
        let unchanged: (i64, Option<i64>, i64) = sqlx::query_as(
            "SELECT version, lease_until,
                    (SELECT count(*) FROM events WHERE aggregate_type = 'job' AND aggregate_id = $1)
             FROM job_queue_projection WHERE view_id = $1",
        )
        .bind(job_key)
        .fetch_one(pool)
        .await
        .unwrap();
        assert_eq!(unchanged, (1, None, 1));
    }

    async fn verify_stale_projection_claim(
        repository: &PostgresEventRepository,
        run_at: i64,
        decide: impl Fn(&str, Option<event_sorcery::ClaimRead>) -> event_sorcery::ClaimDecision<i64>
        + Sync,
    ) {
        use event_sorcery::ClaimDecision::Claim;

        let job_id = JobId::new();
        let job_key = job_id.to_string();
        repository
            .enqueue(pending_job(job_id, "standalone", json!({}), run_at))
            .await
            .unwrap();

        let wrong_key = JobId::new().to_string();
        let wrong_stream = repository
            .claim_job(&job_key, |read| decide(&wrong_key, read))
            .await;
        assert!(matches!(
            wrong_stream,
            Err(super::PostgresBackendError::InvalidEvent)
        ));
        let skipped_sequence = repository
            .claim_job(&job_key, |read| {
                let Claim {
                    mut event,
                    payload,
                    lease_until_ms,
                    won,
                } = decide(&job_key, read)
                else {
                    panic!("expected pending job to be claimable")
                };
                event.sequence = 3;
                Claim {
                    event,
                    payload,
                    lease_until_ms,
                    won,
                }
            })
            .await;
        assert!(matches!(
            skipped_sequence,
            Err(super::PostgresBackendError::InvalidEvent)
        ));

        // The authoritative stream can be ahead of the queue until replay catches up.
        let mut transaction = repository.pool.begin().await.unwrap();
        let Claim { event, .. } = decide(
            &job_key,
            Some(event_sorcery::ClaimRead {
                version: 1,
                payload: sqlx::query_scalar(
                    "SELECT payload::text FROM job_queue_projection WHERE view_id = $1",
                )
                .bind(&job_key)
                .fetch_one(&mut *transaction)
                .await
                .unwrap(),
                lease_until_ms: None,
            }),
        ) else {
            panic!("expected a claim fixture")
        };
        repository
            .official()
            .append_serialized_events_in(&mut transaction, "job", &[event])
            .await
            .unwrap();
        transaction.commit().await.unwrap();

        let result = repository
            .claim_job(&job_key, |read| decide(&job_key, read))
            .await
            .unwrap();
        assert!(matches!(result, event_sorcery::ClaimOutcome::Contended));
        let row: (i64, Option<i64>) = sqlx::query_as(
            "SELECT version, lease_until FROM job_queue_projection WHERE view_id = $1",
        )
        .bind(&job_key)
        .fetch_one(&repository.pool)
        .await
        .unwrap();
        assert_eq!(row, (1, None));
        let sequences: Vec<i64> = sqlx::query_scalar(
            "SELECT sequence FROM events WHERE aggregate_type = 'job' AND aggregate_id = $1
             ORDER BY sequence",
        )
        .bind(&job_key)
        .fetch_all(&repository.pool)
        .await
        .unwrap();
        assert_eq!(sequences, [1, 2]);
        let stray_events: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM events WHERE aggregate_type = 'job' AND aggregate_id = $1",
        )
        .bind(wrong_key)
        .fetch_one(&repository.pool)
        .await
        .unwrap();
        assert_eq!(stray_events, 0);
    }

    async fn verify_claim_cancellation(
        pool: &PgPool,
        writer_pool: &PgPool,
        job_key: &str,
        decide: impl FnOnce(&str, Option<event_sorcery::ClaimRead>) -> event_sorcery::ClaimDecision<i64>
        + Send
        + 'static,
    ) {
        sqlx::raw_sql(
            "CREATE FUNCTION block_claim_projection() RETURNS trigger LANGUAGE plpgsql AS $$
             BEGIN
                 IF NOT EXISTS (SELECT 1 FROM events WHERE aggregate_type = 'job'
                                AND aggregate_id = NEW.view_id AND sequence = NEW.version
                                AND event_type = 'JobClaimed') THEN
                     RAISE EXCEPTION 'claim must append before updating its projection';
                 END IF;
                 PERFORM pg_advisory_xact_lock(782341, 10);
                 RETURN NEW;
             END;
             $$;
             CREATE TRIGGER block_claim_projection BEFORE UPDATE ON job_queue_projection
             FOR EACH ROW EXECUTE FUNCTION block_claim_projection();",
        )
        .execute(pool)
        .await
        .unwrap();
        let writer_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(writer_pool)
            .await
            .unwrap();
        let mut blocker = pool.begin().await.unwrap();
        sqlx::query("SELECT pg_advisory_xact_lock(782341, 10)")
            .execute(&mut *blocker)
            .await
            .unwrap();
        let writer = PostgresEventRepository {
            pool: writer_pool.clone(),
        };
        let writer_job_key = job_key.to_owned();
        let pending = tokio::spawn(async move {
            writer
                .claim_job(&writer_job_key, |read| decide(&writer_job_key, read))
                .await
        });
        timeout(Duration::from_secs(5), async {
            loop {
                let waiting: bool = sqlx::query_scalar(
                    "SELECT EXISTS (SELECT 1 FROM pg_locks
                     WHERE pid = $1 AND locktype = 'advisory' AND NOT granted)",
                )
                .bind(writer_pid)
                .fetch_one(pool)
                .await
                .unwrap();
                if waiting {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        pending.abort();
        assert!(matches!(pending.await, Err(error) if error.is_cancelled()));
        blocker.rollback().await.unwrap();

        timeout(
            Duration::from_secs(5),
            assert_unclaimed(writer_pool, job_key),
        )
        .await
        .unwrap();
    }

    async fn verify_competing_claims(
        pool: &PgPool,
        first: &PostgresEventRepository,
        second: &PostgresEventRepository,
        job_key: &str,
        lease_until_ms: i64,
        decide: impl Fn(&str, Option<event_sorcery::ClaimRead>) -> event_sorcery::ClaimDecision<i64>
        + Sync,
    ) {
        let (left, right) = run_overlapping_claims(pool, first, second, job_key, decide).await;
        use event_sorcery::ClaimOutcome::{Skip, Won};
        assert!(matches!(left, Won(deadline) if deadline == lease_until_ms));
        assert!(matches!(right, Skip));
        sqlx::query("DROP TRIGGER block_claim_projection ON job_queue_projection")
            .execute(pool)
            .await
            .unwrap();
        let renewed_deadline = lease_until_ms + 10_000;
        use event_sorcery::LeaseRenewal::{Held, Lost};
        assert!(matches!(
            first.renew_job(job_key, 2, renewed_deadline).await.unwrap(),
            Held
        ));
        assert!(matches!(
            second.renew_job(job_key, 1, lease_until_ms).await.unwrap(),
            Lost
        ));
        assert!(matches!(
            second.renew_job(job_key, 2, i64::MIN).await.unwrap(),
            Held
        ));
        let row: (i64, String, i64) = sqlx::query_as(
            "SELECT version, status, lease_until FROM job_queue_projection WHERE view_id = $1",
        )
        .bind(job_key)
        .fetch_one(pool)
        .await
        .unwrap();
        assert_eq!(row, (3, "claimed".to_owned(), renewed_deadline));
        let claims: Vec<(i64, i64)> = sqlx::query_as(
            "SELECT sequence, (payload #>> '{Claimed,lease_until}')::BIGINT FROM events
             WHERE aggregate_type = 'job' AND aggregate_id = $1 AND event_type = 'JobClaimed'",
        )
        .bind(job_key)
        .fetch_all(pool)
        .await
        .unwrap();
        assert_eq!(claims, vec![(2, lease_until_ms)]);
    }

    async fn run_overlapping_claims(
        pool: &PgPool,
        first: &PostgresEventRepository,
        second: &PostgresEventRepository,
        job_key: &str,
        decide: impl Fn(&str, Option<event_sorcery::ClaimRead>) -> event_sorcery::ClaimDecision<i64>
        + Sync,
    ) -> (
        event_sorcery::ClaimOutcome<i64>,
        event_sorcery::ClaimOutcome<i64>,
    ) {
        let (first_pid, second_pid): (i32, i32) = tokio::try_join!(
            sqlx::query_scalar("SELECT pg_backend_pid()").fetch_one(&first.pool),
            sqlx::query_scalar("SELECT pg_backend_pid()").fetch_one(&second.pool),
        )
        .unwrap();
        let mut blocker = pool.begin().await.unwrap();
        let blocker_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *blocker)
            .await
            .unwrap();
        sqlx::query("SELECT pg_advisory_xact_lock(782341, 10)")
            .execute(&mut *blocker)
            .await
            .unwrap();

        let (left, right, ()) = timeout(Duration::from_secs(5), async {
            tokio::join!(
                Box::pin(first.claim_job(job_key, |read| decide(job_key, read))),
                async {
                    wait_for_blocker(
                        pool,
                        first_pid,
                        blocker_pid,
                        "%UPDATE public.job_queue_projection%",
                    )
                    .await;
                    Box::pin(second.claim_job(job_key, |read| decide(job_key, read))).await
                },
                async {
                    wait_for_blocker(pool, second_pid, first_pid, "%FOR UPDATE").await;
                    let has_write_lock: bool = sqlx::query_scalar(
                        "SELECT EXISTS (SELECT 1 FROM pg_locks WHERE pid = $1
                         AND relation = 'job_queue_projection'::regclass
                         AND mode = 'RowExclusiveLock' AND granted)",
                    )
                    .bind(second_pid)
                    .fetch_one(pool)
                    .await
                    .unwrap();
                    assert!(
                        has_write_lock,
                        "claim must acquire its table write lock before waiting for the row"
                    );
                    blocker.rollback().await.unwrap();
                },
            )
        })
        .await
        .expect("first claim must hold the row lock while the second waits");
        (left.unwrap(), right.unwrap())
    }

    async fn wait_for_blocker(pool: &PgPool, waiting_pid: i32, blocking_pid: i32, statement: &str) {
        loop {
            let blocked: bool = sqlx::query_scalar(
                "SELECT EXISTS (SELECT 1 FROM pg_stat_activity
                 WHERE pid = $1 AND query LIKE $3 AND $2 = ANY(pg_blocking_pids(pid)))",
            )
            .bind(waiting_pid)
            .bind(blocking_pid)
            .bind(statement)
            .fetch_one(pool)
            .await
            .unwrap();
            if blocked {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    #[sqlx::test(migrations = false)]
    async fn expired_claims_are_reclaimed_then_abandoned_at_the_claim_budget(pool: PgPool) {
        use event_sorcery::ClaimOutcome::{Abandoned, Skip, Won};
        use event_sorcery::LeaseRenewal::{Held, Lost};

        apply_migrations(&pool).await;
        let repository = PostgresEventRepository { pool: pool.clone() };
        let job_id = JobId::new();
        let job_key = job_id.to_string();
        let run_at = 1_700_000_000_000;
        let lease_ms = 1_000;
        let max_claims = 2;
        repository
            .enqueue(pending_job(job_id.clone(), "standalone", json!({}), run_at))
            .await
            .unwrap();

        let claim_at = |now_ms| {
            let job_id = job_id.clone();
            let job_key = job_key.as_str();
            repository.claim_job(job_key, move |read| {
                plan_test_claim(&job_id, read, now_ms, lease_ms, max_claims)
            })
        };
        assert!(matches!(claim_at(run_at).await.unwrap(), Won(2)));
        let first_deadline = run_at + 2 * lease_ms;
        assert!(matches!(
            repository
                .renew_job(&job_key, 2, first_deadline)
                .await
                .unwrap(),
            Held
        ));
        // The original event deadline has elapsed, but the renewed lease has not.
        assert!(matches!(claim_at(first_deadline).await.unwrap(), Skip));
        let reclaim_at = first_deadline + 1;
        assert!(matches!(claim_at(reclaim_at).await.unwrap(), Won(4)));
        let second_deadline = reclaim_at + lease_ms;
        assert!(matches!(
            repository
                .renew_job(&job_key, 2, second_deadline + 1)
                .await
                .unwrap(),
            Lost
        ));
        assert!(matches!(claim_at(second_deadline).await.unwrap(), Skip));
        assert!(matches!(
            claim_at(second_deadline + 1).await.unwrap(),
            Abandoned
        ));

        for sequence in [4, 5] {
            assert!(matches!(
                repository
                    .renew_job(&job_key, sequence, second_deadline + 2)
                    .await
                    .unwrap(),
                Lost
            ));
        }
        let terminal: (i64, String, Option<i64>, Value) = sqlx::query_as(
            "SELECT version, status, lease_until, payload FROM job_queue_projection
             WHERE view_id = $1",
        )
        .bind(&job_key)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(
            terminal,
            (
                5,
                "dead".to_owned(),
                None,
                json!({"Live": {"Dead": {"kind": "standalone", "reason": "Abandoned"}}})
            )
        );
        let events: Vec<(i64, String)> = sqlx::query_as(
            "SELECT sequence, event_type FROM events
             WHERE aggregate_type = 'job' AND aggregate_id = $1 ORDER BY sequence",
        )
        .bind(&job_key)
        .fetch_all(&pool)
        .await
        .unwrap();
        let observed: Vec<_> = events
            .iter()
            .map(|(seq, name)| (*seq, name.as_str()))
            .collect();
        assert_eq!(
            observed,
            [
                (1, "JobEnqueued"),
                (2, "JobClaimed"),
                (3, "JobLeaseRenewed"),
                (4, "JobClaimed"),
                (5, "JobDead")
            ]
        );
        assert_eq!(
            committed_job_events(&repository, &job_key).await,
            [
                (1, "JobEnqueued"),
                (2, "JobClaimed"),
                (3, "JobLeaseRenewed"),
                (4, "JobClaimed"),
                (5, "JobDead")
            ]
            .map(|(sequence, name)| (sequence, name.to_owned()))
        );
    }

    #[sqlx::test(migrations = false)]
    async fn staged_queue_rebuild_restores_the_renewed_lease(pool: PgPool) {
        apply_migrations(&pool).await;
        let backend = PostgresBackend { pool: pool.clone() };
        let runtime = JobRuntime::build(backend.clone()).await.unwrap();
        let job = JobId::new();
        runtime
            .enqueue_raw(job.clone(), JobKind::new("fixture"), json!({}), 0)
            .await
            .unwrap();
        let JobClaimResult::Claimed(claim) = runtime
            .claim_job(job.clone(), WorkerName::new("fixture"), 0, 1000, 3)
            .await
            .unwrap()
        else {
            panic!("expected a live claim");
        };
        assert_eq!(
            runtime.renew_job(&claim.handle, 7000).await.unwrap(),
            JobLeaseResult::Held
        );

        SchemaRegistryWriter::new(backend.persistence_repo(CompactionPolicy::Retain))
            .record(&SchemaTarget::new("job", 2, CompactionPolicy::Retain))
            .await
            .unwrap();
        JobRuntime::build(backend).await.unwrap();

        let row = sqlx::query!(
            "SELECT version, lease_until FROM job_queue_projection WHERE view_id = $1",
            job.to_string(),
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!((row.version, row.lease_until), (3, Some(7000)));
    }

    #[sqlx::test(migrations = false)]
    async fn upgrade_rebuilds_a_current_version_legacy_queue_row(pool: PgPool) {
        let backend = PostgresBackend { pool: pool.clone() };
        backend.bootstrap_persistence().await.unwrap();
        let runtime = JobRuntime::build(backend.clone()).await.unwrap();
        let job_id = JobId::new();

        runtime
            .enqueue_raw(job_id.clone(), JobKind::new("legacy"), json!({}), 1_000)
            .await
            .unwrap();

        let JobClaimResult::Claimed(claim) = runtime
            .claim_job(job_id.clone(), WorkerName::new("legacy"), 1_000, 30_000, 50)
            .await
            .unwrap()
        else {
            panic!("expected a live claim");
        };

        drop(runtime);

        SchemaRegistryWriter::new(backend.persistence_repo(CompactionPolicy::Retain))
            .record(&SchemaTarget::new("job", 2, CompactionPolicy::Retain))
            .await
            .unwrap();

        sqlx::query!(
            "UPDATE job_queue_projection SET payload = payload #- '{Live,Claimed,lease_until}',
                 lease_until = 60000 WHERE view_id = $1",
            job_id.to_string(),
        )
        .execute(&pool)
        .await
        .unwrap();

        let upgraded = JobRuntime::build(backend).await.unwrap();

        assert_eq!(
            upgraded
                .poll_jobs(&JobKind::new("legacy"), 31_001, 10)
                .await
                .unwrap(),
            [job_id.to_string()]
        );
        assert_eq!(
            upgraded.renew_job(&claim.handle, 70_000).await.unwrap(),
            JobLeaseResult::Held
        );

        let row = sqlx::query!(
            "SELECT version, lease_until FROM job_queue_projection WHERE view_id = $1",
            job_id.to_string(),
        )
        .fetch_one(&pool)
        .await
        .unwrap();

        assert_eq!((row.version, row.lease_until), (3, Some(70_000)));
    }

    #[sqlx::test(migrations = false)]
    async fn replay_restores_the_recorded_claim_deadline_not_the_legacy_sidecar(pool: PgPool) {
        MIGRATOR.run(&pool).await.unwrap();
        let job_id = JobId::new();
        let repository = PostgresEventRepository { pool: pool.clone() };
        let backend = PostgresBackend { pool: pool.clone() };
        let run_at = 1_700_000_000_000_i64;
        let audit_deadline = run_at + 10_000;
        let renewed_deadline = run_at + 20_000;
        let payload = json!({"value": "first"});
        repository
            .enqueue(pending_job(
                job_id.clone(),
                "standalone",
                payload.clone(),
                run_at,
            ))
            .await
            .unwrap();
        assert_eq!(
            recover_job_queue_row(&backend, &job_id).await.unwrap(),
            Some(json!({"Pending": {
                "kind": "standalone", "payload": payload,
                "run_at": run_at, "attempt": 0, "claims": 0
            }}))
        );

        let claim = SerializedEvent {
            aggregate_id: job_id.to_string(),
            sequence: 2,
            aggregate_type: "job".to_string(),
            event_type: "JobClaimed".to_string(),
            event_version: "1.0".to_string(),
            payload: json!({"Claimed": {
                "worker": "worker:01HF7YAT000000000000000001",
                "claim_id": "01HF7YAT000000000000000002",
                "lease_until": audit_deadline
            }}),
            metadata: json!({}),
        };
        let mut transaction = pool.begin().await.unwrap();
        repository
            .official()
            .append_serialized_events_in(&mut transaction, "job", std::slice::from_ref(&claim))
            .await
            .unwrap();
        let updated = sqlx::query(
            "UPDATE job_queue_projection SET lease_until = $2 WHERE view_id = $1 AND version = 1",
        )
        .bind(job_id.to_string())
        .bind(renewed_deadline)
        .execute(&mut *transaction)
        .await
        .unwrap();
        assert_eq!(updated.rows_affected(), 1);
        transaction.commit().await.unwrap();

        let claimed = json!({"Claimed": {
            "kind": "standalone", "payload": payload, "run_at": run_at,
            "worker": "worker:01HF7YAT000000000000000001",
            "claim_id": "01HF7YAT000000000000000002", "attempt": 0, "claims": 1,
            "lease_until": audit_deadline
        }});

        for rebuild in [false, false, true] {
            if rebuild {
                let deleted = sqlx::query("DELETE FROM job_queue_projection WHERE view_id = $1")
                    .bind(job_id.to_string())
                    .execute(&pool)
                    .await
                    .unwrap();
                assert_eq!(deleted.rows_affected(), 1);
            }
            assert_eq!(
                recover_job_queue_row(&backend, &job_id).await.unwrap(),
                Some(claimed.clone())
            );
            let row: (i64, Option<i64>) = sqlx::query_as(
                "SELECT version, lease_until FROM job_queue_projection WHERE view_id = $1",
            )
            .bind(job_id.to_string())
            .fetch_one(&pool)
            .await
            .unwrap();
            assert_eq!(row, (2, Some(audit_deadline)));
        }

        // Each decoy differs from the match in exactly one queried column.
        for (schedule, is_claimed, lease) in [
            (run_at, false, None),
            (run_at + 1, true, None),
            (run_at, true, Some(renewed_deadline)),
        ] {
            let decoy = JobId::new();
            repository
                .enqueue(pending_job(
                    decoy.clone(),
                    "standalone",
                    payload.clone(),
                    schedule,
                ))
                .await
                .unwrap();
            if is_claimed {
                let mut transaction = pool.begin().await.unwrap();
                let decoy_claim = SerializedEvent {
                    aggregate_id: decoy.to_string(),
                    ..claim.clone()
                };
                repository
                    .official()
                    .append_serialized_events_in(&mut transaction, "job", &[decoy_claim])
                    .await
                    .unwrap();
                transaction.commit().await.unwrap();
                recover_job_queue_row(&backend, &decoy)
                    .await
                    .unwrap()
                    .unwrap();
            }
            if let Some(deadline) = lease {
                let updated = sqlx::query(
                    "UPDATE job_queue_projection SET lease_until = $2 WHERE view_id = $1",
                )
                .bind(decoy.to_string())
                .bind(deadline)
                .execute(&pool)
                .await
                .unwrap();
                assert_eq!(updated.rows_affected(), 1);
            }
        }

        let recovered: Vec<String> = sqlx::query_scalar(
            "SELECT view_id FROM job_queue_projection
             WHERE status = 'claimed' AND run_at = $1 AND lease_until = $2
             ORDER BY view_id",
        )
        .bind(run_at)
        .bind(audit_deadline)
        .fetch_all(&pool)
        .await
        .unwrap();

        assert_eq!(recovered, [job_id.to_string()]);
    }

    #[sqlx::test(migrations = false)]
    async fn queue_reconstructs_retried_deferred_and_terminal_jobs(pool: PgPool) {
        MIGRATOR.run(&pool).await.unwrap();
        let repository = PostgresEventRepository { pool: pool.clone() };
        let backend = PostgresBackend { pool: pool.clone() };
        let run_at = 1_700_000_000_000_i64;
        let retry_at = run_at + 30_000;
        let defer_at = retry_at + 60_000;
        let retry = json!({"RetryScheduled": {
            "run_at": retry_at, "attempt": 1, "error": "temporary"
        }});
        let mut jobs = Vec::new();
        for (outcomes, expected) in [
            (
                vec![("JobRetryScheduled", retry.clone())],
                json!({"Pending": {
                    "kind": "standalone", "payload": {"value": "original"},
                    "run_at": retry_at, "attempt": 1, "claims": 1
                }}),
            ),
            (
                vec![
                    ("JobRetryScheduled", retry),
                    (
                        "JobRescheduled",
                        json!({"Rescheduled": {"run_at": defer_at}}),
                    ),
                ],
                json!({"Pending": {
                    "kind": "standalone", "payload": {"value": "original"},
                    "run_at": defer_at, "attempt": 1, "claims": 0
                }}),
            ),
            (
                vec![("JobSucceeded", json!("Succeeded"))],
                json!({"Done": {"kind": "standalone"}}),
            ),
            (
                vec![(
                    "JobDead",
                    json!({"Dead": {"reason": "Rejected", "error": "terminal"}}),
                )],
                json!({"Dead": {"kind": "standalone", "reason": "Rejected"}}),
            ),
        ] {
            let job_id = JobId::new();
            repository
                .enqueue(pending_job(
                    job_id.clone(),
                    "standalone",
                    json!({"value": "original"}),
                    run_at,
                ))
                .await
                .unwrap();
            let mut events = Vec::new();
            for (index, (event_type, payload)) in outcomes.into_iter().enumerate() {
                let sequence = 2 + 2 * index;
                let claim = json!({"Claimed": {
                    "worker": "worker:01HF7YAT000000000000000001",
                    "claim_id": format!("01HF7YAT00000000000000000{}", index + 2),
                    "lease_until": defer_at + 10_000
                }});
                for (sequence, event_type, payload) in [
                    (sequence, "JobClaimed", claim),
                    (sequence + 1, event_type, payload),
                ] {
                    events.push(SerializedEvent {
                        aggregate_id: job_id.to_string(),
                        sequence,
                        aggregate_type: "job".to_string(),
                        event_type: event_type.to_string(),
                        event_version: "1.0".to_string(),
                        payload,
                        metadata: json!({}),
                    });
                }
            }
            let checkpoint = i64::try_from(events.len()).unwrap() + 1;
            let mut transaction = pool.begin().await.unwrap();
            repository
                .official()
                .append_serialized_events_in(&mut transaction, "job", &events)
                .await
                .unwrap();
            transaction.commit().await.unwrap();
            jobs.push((job_id, checkpoint, expected));
        }

        let deleted = sqlx::query("DELETE FROM job_queue_projection")
            .execute(&pool)
            .await
            .unwrap();
        assert_eq!(deleted.rows_affected(), 4);
        for (job_id, checkpoint, expected) in jobs {
            assert_eq!(
                recover_job_queue_row(&backend, &job_id).await.unwrap(),
                Some(expected)
            );
            let row: (i64, Option<i64>) = sqlx::query_as(
                "SELECT version, lease_until FROM job_queue_projection WHERE view_id = $1",
            )
            .bind(job_id.to_string())
            .fetch_one(&pool)
            .await
            .unwrap();
            assert_eq!(row, (checkpoint, None));
        }
    }

    #[sqlx::test(migrations = false)]
    async fn recovered_success_rejects_renewal_even_at_the_current_version(pool: PgPool) {
        use event_sorcery::ClaimOutcome::Won;
        use event_sorcery::LeaseRenewal::Lost;

        MIGRATOR.run(&pool).await.unwrap();
        let repository = PostgresEventRepository { pool: pool.clone() };
        let backend = PostgresBackend { pool: pool.clone() };
        let job_id = JobId::new();
        let job_key = job_id.to_string();
        let run_at = 1_700_000_000_000_i64;
        let lease_ms = 1_000;
        repository
            .enqueue(pending_job(job_id.clone(), "standalone", json!({}), run_at))
            .await
            .unwrap();
        assert_eq!(
            recover_job_queue_row(&backend, &job_id).await.unwrap(),
            Some(json!({"Pending": {"kind": "standalone", "payload": {},
                "run_at": run_at, "attempt": 0, "claims": 0}}))
        );
        let Won(claim_sequence) = repository
            .claim_job(&job_key, |read| {
                plan_test_claim(&job_id, read, run_at, lease_ms, 2)
            })
            .await
            .unwrap()
        else {
            panic!("expected the pending job to be claimed");
        };
        assert_eq!(claim_sequence, 2);

        // Seed the committed success for native replay; worker settlement is tested separately.
        let success = SerializedEvent {
            aggregate_id: job_key.clone(),
            sequence: 3,
            aggregate_type: "job".to_owned(),
            event_type: "JobSucceeded".to_owned(),
            event_version: "1.0".to_owned(),
            payload: json!("Succeeded"),
            metadata: json!({}),
        };
        let mut transaction = pool.begin().await.unwrap();
        repository
            .official()
            .append_serialized_events_in(&mut transaction, "job", &[success])
            .await
            .unwrap();
        transaction.commit().await.unwrap();
        assert!(matches!(
            repository
                .renew_job(&job_key, claim_sequence, run_at + 20_000)
                .await
                .unwrap(),
            event_sorcery::LeaseRenewal::Lost
        ));
        assert_eq!(
            recover_job_queue_row(&backend, &job_id).await.unwrap(),
            Some(json!({"Done": {"kind": "standalone"}}))
        );

        for sequence in [claim_sequence, 3] {
            assert!(matches!(
                repository
                    .renew_job(&job_key, sequence, run_at + 2 * lease_ms)
                    .await
                    .unwrap(),
                Lost
            ));
        }
        let row: (i64, String, Option<i64>) = sqlx::query_as(
            "SELECT version, status, lease_until FROM job_queue_projection WHERE view_id = $1",
        )
        .bind(&job_key)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(row, (3, "done".to_owned(), None));
    }

    #[sqlx::test(migrations = false)]
    async fn queue_recovery_rolls_back_when_schema_registration_fails(pool: PgPool) {
        MIGRATOR.run(&pool).await.unwrap();
        let repository = PostgresEventRepository { pool: pool.clone() };
        let backend = PostgresBackend { pool: pool.clone() };
        let job_id = JobId::new();
        let run_at = 1_700_000_000_000_i64;
        repository
            .enqueue(pending_job(
                job_id.clone(),
                "standalone",
                json!({"value": 1}),
                run_at,
            ))
            .await
            .unwrap();

        sqlx::query("DELETE FROM job_queue_projection WHERE view_id = $1")
            .bind(job_id.to_string())
            .execute(&pool)
            .await
            .unwrap();
        sqlx::raw_sql(
            "CREATE FUNCTION reject_queue_registration() RETURNS trigger LANGUAGE plpgsql AS $$
             BEGIN
                 IF EXISTS (SELECT 1 FROM job_queue_projection WHERE version = 1
                            AND status = 'pending' AND kind = 'standalone') THEN
                     RAISE EXCEPTION 'injected registration failure after queue replay';
                 END IF;
                 RAISE EXCEPTION 'registration reached before queue replay';
             END;
             $$;
             CREATE TRIGGER reject_queue_registration BEFORE INSERT ON events
             FOR EACH ROW WHEN (NEW.aggregate_type = 'SchemaRegistry')
             EXECUTE FUNCTION reject_queue_registration();",
        )
        .execute(&pool)
        .await
        .unwrap();

        let error = recover_job_queue_row(&backend, &job_id).await.unwrap_err();
        assert!(matches!(
            error,
            event_sorcery::RecoveredJobQueryError::Reconcile(
                event_sorcery::ReconcileError::Aggregate { .. }
            )
        ));
        assert!(
            error
                .to_string()
                .contains("injected registration failure after queue replay")
        );
        let counts: (i64, i64, i64) = sqlx::query_as(
            "SELECT (SELECT COUNT(*) FROM job_queue_projection),
                    (SELECT COUNT(*) FROM events WHERE aggregate_type = 'SchemaRegistry'),
                    (SELECT COUNT(*) FROM events WHERE aggregate_type = 'job' AND aggregate_id = $1)",
        )
        .bind(job_id.to_string())
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(counts, (0, 0, 1));

        sqlx::query("DROP TRIGGER reject_queue_registration ON events")
            .execute(&pool)
            .await
            .unwrap();
        assert_eq!(
            recover_job_queue_row(&backend, &job_id).await.unwrap(),
            Some(json!({"Pending": {
                "kind": "standalone", "payload": {"value": 1},
                "run_at": run_at, "attempt": 0, "claims": 0
            }}))
        );
    }

    #[sqlx::test(migrations = false)]
    async fn cancelling_queue_recovery_before_registration_rolls_back_replay(pool: PgPool) {
        MIGRATOR.run(&pool).await.unwrap();
        let job_id = JobId::new();
        PostgresEventRepository { pool: pool.clone() }
            .enqueue(pending_job(
                job_id.clone(),
                "standalone",
                json!({"value": 1}),
                1_700_000_000_000,
            ))
            .await
            .unwrap();
        let deleted = sqlx::query("DELETE FROM job_queue_projection WHERE view_id = $1")
            .bind(job_id.to_string())
            .execute(&pool)
            .await
            .unwrap();
        assert_eq!(deleted.rows_affected(), 1);

        // Registration follows replay. Block its insert without locking out replay reads.
        sqlx::raw_sql(
            "CREATE FUNCTION wait_for_queue_registration() RETURNS trigger LANGUAGE plpgsql AS $$
             BEGIN
                 IF NOT EXISTS (SELECT 1 FROM job_queue_projection WHERE version = 1
                                AND status = 'pending' AND kind = 'standalone') THEN
                     RAISE EXCEPTION 'registration reached before queue replay';
                 END IF;
                 PERFORM pg_advisory_xact_lock(782341, 9);
                 RETURN NEW;
             END;
             $$;
             CREATE TRIGGER wait_for_queue_registration BEFORE INSERT ON events
             FOR EACH ROW WHEN (NEW.aggregate_type = 'SchemaRegistry')
             EXECUTE FUNCTION wait_for_queue_registration();",
        )
        .execute(&pool)
        .await
        .unwrap();
        let singleton = PgPoolOptions::new()
            .max_connections(1)
            .connect_with((*pool.connect_options()).clone())
            .await
            .unwrap();
        let recovery_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&singleton)
            .await
            .unwrap();
        let mut blocker = pool.begin().await.unwrap();
        sqlx::query("SELECT pg_advisory_xact_lock(782341, 9)")
            .execute(&mut *blocker)
            .await
            .unwrap();
        let backend = PostgresBackend { pool: singleton };
        let recovering = backend.pool.clone();
        let recovering_id = job_id.clone();
        let recovery = tokio::spawn(async move {
            recover_job_queue_row(&PostgresBackend { pool: recovering }, &recovering_id).await
        });
        timeout(Duration::from_secs(5), async {
            loop {
                let waiting: bool = sqlx::query_scalar(
                    "SELECT EXISTS (SELECT 1 FROM pg_locks
                     WHERE pid = $1 AND locktype = 'advisory' AND NOT granted
                       AND classid = 782341 AND objid = 9 AND objsubid = 2)",
                )
                .bind(recovery_pid)
                .fetch_one(&pool)
                .await
                .unwrap();
                if waiting {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("recovery must reach registration after writing the queue row");
        recovery.abort();
        assert!(recovery.await.unwrap_err().is_cancelled());
        blocker.rollback().await.unwrap();

        let counts: (i64, i64, i64) = timeout(
            Duration::from_secs(5),
            sqlx::query_as(
                "SELECT (SELECT COUNT(*) FROM job_queue_projection),
                        (SELECT COUNT(*) FROM events WHERE aggregate_type = 'SchemaRegistry'),
                        (SELECT COUNT(*) FROM events WHERE aggregate_type = 'job' AND aggregate_id = $1)",
            )
            .bind(job_id.to_string())
            .fetch_one(&backend.pool),
        )
        .await
        .expect("cancellation must release the recovery connection")
        .unwrap();
        assert_eq!(counts, (0, 0, 1));
        assert_eq!(
            recover_job_queue_row(&backend, &job_id).await.unwrap(),
            Some(json!({"Pending": {
                "kind": "standalone", "payload": {"value": 1},
                "run_at": 1_700_000_000_000_i64, "attempt": 0, "claims": 0
            }}))
        );
    }

    #[sqlx::test(migrations = false)]
    async fn standalone_enqueue_preserves_first_event_and_queue_row_on_duplicate(pool: PgPool) {
        MIGRATOR.run(&pool).await.unwrap();
        let job_id = JobId::new();
        let repository = PostgresEventRepository { pool: pool.clone() };
        repository
            .enqueue(pending_job(
                job_id.clone(),
                "standalone",
                json!({"value": "first"}),
                1_700_000_000_000,
            ))
            .await
            .unwrap();
        let error = repository
            .enqueue(pending_job(
                job_id.clone(),
                "standalone",
                json!({"value": "replacement"}),
                1_700_000_030_000,
            ))
            .await
            .unwrap_err();
        assert!(matches!(error, PersistenceError::OptimisticLockError));
        let (version, payload, lease): (i64, Value, Option<i64>) = sqlx::query_as(
            "SELECT version, payload, lease_until FROM job_queue_projection WHERE view_id = $1",
        )
        .bind(job_id.to_string())
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(version, 1);
        assert_eq!(lease, None);
        assert_eq!(
            payload,
            json!({"Live": {"Pending": {
                "kind": "standalone", "payload": {"value": "first"},
                "run_at": 1_700_000_000_000_i64, "attempt": 0, "claims": 0,
            }}})
        );
        let events: Vec<(i64, Value, Value)> = sqlx::query_as(
            r"
            SELECT sequence, payload, metadata FROM events
            WHERE aggregate_type = 'job' AND aggregate_id = $1 ORDER BY sequence
            ",
        )
        .bind(job_id.to_string())
        .fetch_all(&pool)
        .await
        .unwrap();
        assert_eq!(
            events,
            [(
                1,
                json!({"Enqueued": {
                    "kind": "standalone", "payload": {"value": "first"},
                    "run_at": 1_700_000_000_000_i64,
                }}),
                json!({})
            )]
        );
    }

    #[sqlx::test(migrations = false)]
    async fn snapshot_constraint_failure_keeps_database_identity_and_rolls_back(pool: PgPool) {
        MIGRATOR.run(&pool).await.unwrap();
        sqlx::query("CREATE UNIQUE INDEX unique_snapshot_payload ON snapshots (payload)")
            .execute(&pool)
            .await
            .unwrap();
        let repository = PostgresEventRepository { pool: pool.clone() };
        let store = PersistedEventStore::<_, RecordedValues>::new_snapshot_store(repository, 1);
        let framework = CqrsFramework::new(store, vec![], None);
        framework.execute("first", "same".to_owned()).await.unwrap();

        let error = framework
            .execute("second", "same".to_owned())
            .await
            .unwrap_err();
        let AggregateError::DatabaseConnectionError(source) = error else {
            panic!("expected the database constraint error: {error:?}");
        };
        let database = source
            .downcast_ref::<sqlx::Error>()
            .unwrap()
            .as_database_error()
            .unwrap();
        assert_eq!(database.code().as_deref(), Some("23505"));
        assert_eq!(database.constraint(), Some("unique_snapshot_payload"));
        let repository = PostgresEventRepository { pool };
        assert_eq!(
            repository
                .get_events::<RecordedValues>("second")
                .await
                .unwrap(),
            []
        );
        assert_eq!(
            repository
                .get_snapshot::<RecordedValues>("second")
                .await
                .unwrap(),
            None
        );
    }

    #[sqlx::test(migrations = false)]
    async fn zero_snapshot_counter_preserves_reload_and_the_next_snapshot(pool: PgPool) {
        MIGRATOR.run(&pool).await.unwrap();
        let repository = PostgresEventRepository { pool: pool.clone() };
        let store = PersistedEventStore::<_, RecordedValues>::new_snapshot_store(repository, 2);
        let framework = CqrsFramework::new(store, vec![], None);
        for value in ["first", "second", "third"] {
            framework.execute("stream", value.to_owned()).await.unwrap();
        }
        sqlx::query(
            "UPDATE snapshots SET snapshot_version = DEFAULT WHERE aggregate_id = 'stream'",
        )
        .execute(&pool)
        .await
        .unwrap();
        let repository = PostgresEventRepository { pool };
        let snapshot = repository
            .get_snapshot::<RecordedValues>("stream")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            (snapshot.current_sequence, snapshot.current_snapshot),
            (2, 0)
        );
        assert_eq!(snapshot.aggregate, json!({"values": ["first", "second"]}));

        framework
            .execute("stream", "fourth".to_owned())
            .await
            .unwrap();
        let updated = repository
            .get_snapshot::<RecordedValues>("stream")
            .await
            .unwrap()
            .unwrap();
        assert_eq!((updated.current_sequence, updated.current_snapshot), (4, 1));
        assert_eq!(
            updated.aggregate,
            json!({"values": ["first", "second", "third", "fourth"]})
        );
    }

    #[sqlx::test(migrations = false)]
    async fn repository_preserves_unknown_commit_outcome(pool: PgPool) {
        MIGRATOR.run(&pool).await.unwrap();
        sqlx::raw_sql(
            r"
            CREATE FUNCTION reject_commit() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
                RAISE SQLSTATE '40003';
            END;
            $$;
            CREATE CONSTRAINT TRIGGER reject_commit
            AFTER INSERT ON events DEFERRABLE INITIALLY DEFERRED
            FOR EACH ROW EXECUTE FUNCTION reject_commit();
            ",
        )
        .execute(&pool)
        .await
        .unwrap();

        let repository = PostgresEventRepository { pool };
        let store = PersistedEventStore::<_, RecordedValues>::new_event_store(repository);
        let framework = CqrsFramework::new(store, vec![], None);
        let error = framework
            .execute("stream", "value".into())
            .await
            .unwrap_err();
        let AggregateError::UnexpectedError(source) = error else {
            panic!("expected an unknown outcome, got {error:?}");
        };
        let outcome = source
            .downcast_ref::<crate::UnknownCommitOutcome>()
            .unwrap();
        assert_eq!(
            outcome.0.as_database_error().unwrap().code().as_deref(),
            Some("40003")
        );
    }

    #[sqlx::test(migrations = false)]
    async fn disconnected_commit_is_not_attributed_to_an_identical_later_write(pool: PgPool) {
        MIGRATOR.run(&pool).await.unwrap();
        sqlx::raw_sql(
            r"
            CREATE SEQUENCE commit_attempts;
            CREATE FUNCTION disconnect_commit() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
                PERFORM nextval('commit_attempts');
                PERFORM pg_terminate_backend(pg_backend_pid());
                RETURN NULL;
            END;
            $$;
            CREATE CONSTRAINT TRIGGER disconnect_commit
            AFTER INSERT ON events DEFERRABLE INITIALLY DEFERRED
            FOR EACH ROW EXECUTE FUNCTION disconnect_commit();
            ",
        )
        .execute(&pool)
        .await
        .unwrap();

        let repository = PostgresEventRepository { pool: pool.clone() };
        let store = PersistedEventStore::<_, RecordedValues>::new_event_store(repository);
        let framework = CqrsFramework::new(store, vec![], None);
        let error = framework
            .execute("stream", "value".into())
            .await
            .unwrap_err();
        let AggregateError::UnexpectedError(source) = error else {
            panic!("expected an unknown outcome, got {error:?}");
        };
        source
            .downcast_ref::<crate::UnknownCommitOutcome>()
            .unwrap();

        let attempts: (i64, bool) =
            sqlx::query_as("SELECT last_value, is_called FROM commit_attempts")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(attempts, (1, true));
        let count: i64 = sqlx::query_scalar("SELECT count(*) FROM events")
            .fetch_one(&pool)
            .await
            .unwrap();

        assert_eq!(count, 0);

        sqlx::query("DROP TRIGGER disconnect_commit ON events")
            .execute(&pool)
            .await
            .unwrap();
        let competing = PostgresEventRepository { pool: pool.clone() };
        let store = PersistedEventStore::<_, RecordedValues>::new_event_store(competing);
        let competing = CqrsFramework::new(store, vec![], None);
        competing.execute("stream", "value".into()).await.unwrap();

        let rows: Vec<(String, i64, Value)> = sqlx::query_as(
            "SELECT aggregate_id, sequence, payload FROM events ORDER BY txid ASC, id ASC",
        )
        .fetch_all(&pool)
        .await
        .unwrap();

        assert_eq!(
            rows,
            [(
                "stream".to_owned(),
                1,
                json!({"Recorded": {"value": "value"}})
            )]
        );

        let repository = PostgresEventRepository { pool };
        let events = repository
            .get_events::<RecordedValues>("stream")
            .await
            .unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].sequence, 1);
        assert_eq!(events[0].payload, json!({"Recorded": {"value": "value"}}));
    }

    #[sqlx::test(migrations = false)]
    async fn append_preserves_application_unique_constraint_identity(pool: PgPool) {
        MIGRATOR.run(&pool).await.unwrap();
        sqlx::query(
            "CREATE UNIQUE INDEX one_event_per_type ON events (aggregate_type, event_type)",
        )
        .execute(&pool)
        .await
        .unwrap();
        let repository = PostgresEventRepository { pool: pool.clone() };
        let store = PersistedEventStore::<_, RecordedValues>::new_event_store(repository);
        let framework = CqrsFramework::new(store, vec![], None);
        framework
            .execute("first", "saved".to_string())
            .await
            .unwrap();
        let error = framework
            .execute("second", "rejected".to_string())
            .await
            .unwrap_err();
        let AggregateError::DatabaseConnectionError(source) = error else {
            panic!("expected the application constraint to remain a storage error: {error:?}");
        };
        let source = source.downcast_ref::<sqlx::Error>().unwrap();
        let source = source.as_database_error().unwrap();
        assert_eq!(source.code().as_deref(), Some("23505"));
        assert_eq!(source.table(), Some("events"));
        assert_eq!(source.constraint(), Some("one_event_per_type"));
        let persisted: Vec<String> = sqlx::query_scalar("SELECT aggregate_id FROM events")
            .fetch_all(&pool)
            .await
            .unwrap();
        assert_eq!(persisted, ["first"]);
    }

    #[sqlx::test(migrations = false)]
    async fn unrelated_unique_constraint_is_not_an_optimistic_conflict(pool: PgPool) {
        MIGRATOR.run(&pool).await.unwrap();
        let repository = PostgresEventRepository { pool: pool.clone() };
        let retained = JobId::new();
        let rejected = JobId::new();
        repository
            .enqueue(pending_job(
                retained.clone(),
                "unique-kind",
                json!({"value": "retained"}),
                1_700_000_000_000,
            ))
            .await
            .unwrap();
        sqlx::query("CREATE UNIQUE INDEX one_job_per_kind ON job_queue_projection (kind)")
            .execute(&pool)
            .await
            .unwrap();

        let error = repository
            .enqueue(pending_job(
                rejected.clone(),
                "unique-kind",
                json!({"value": "rejected"}),
                1_700_000_000_000,
            ))
            .await
            .unwrap_err();
        let PersistenceError::ConnectionError(source) = error else {
            panic!("expected the unrelated unique constraint to remain a storage error: {error:?}");
        };
        let source = source.downcast_ref::<sqlx::Error>().unwrap();
        let source = source.as_database_error().unwrap();
        assert_eq!(source.code().as_deref(), Some("23505"));
        assert_eq!(source.table(), Some("job_queue_projection"));
        assert_eq!(source.constraint(), Some("one_job_per_kind"));
        let mut transaction = pool.begin().await.unwrap();
        let rejected_events = repository
            .official()
            .get_serialized_events_in(&mut transaction, "job", &rejected.to_string())
            .await
            .unwrap();
        assert_eq!(rejected_events.len(), 0, "{rejected_events:?}");
        assert_eq!(
            repository
                .official()
                .get_serialized_events_in(&mut transaction, "job", &retained.to_string())
                .await
                .unwrap()
                .len(),
            1
        );
        transaction.rollback().await.unwrap();
        let rows: Vec<(String, Value)> =
            sqlx::query_as("SELECT view_id, payload FROM job_queue_projection")
                .fetch_all(&pool)
                .await
                .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].0, retained.to_string());
        assert_eq!(
            rows[0].1["Live"]["Pending"]["payload"],
            json!({"value": "retained"})
        );
    }

    #[sqlx::test(migrations = false)]
    async fn invalid_enqueue_instant_leaves_no_event_or_queue_row(pool: PgPool) {
        MIGRATOR.run(&pool).await.unwrap();
        let job_id = JobId::new();
        let repository = PostgresEventRepository { pool: pool.clone() };
        let error = repository
            .enqueue(pending_job(
                job_id.clone(),
                "standalone",
                json!({"value": "work"}),
                i64::MAX,
            ))
            .await
            .unwrap_err();
        let PersistenceError::UnknownError(source) = error else {
            panic!("expected the invalid scheduling instant to fail");
        };
        assert!(matches!(
            source
                .downcast_ref::<event_sorcery::JobStoreError>()
                .unwrap(),
            event_sorcery::JobStoreError::InvalidInstant(i64::MAX)
        ));
        let rows: (i64, i64) = sqlx::query_as(
            r"
            SELECT (
                SELECT COUNT(*) FROM events
                WHERE aggregate_type = 'job' AND aggregate_id = $1
            ), (
                SELECT COUNT(*) FROM job_queue_projection WHERE view_id = $1
            )
            ",
        )
        .bind(job_id.to_string())
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(rows, (0, 0));
    }

    #[sqlx::test(migrations = false)]
    async fn bootstrap_preserves_job_rows_and_generated_poll_columns(pool: PgPool) {
        MIGRATOR.run(&pool).await.unwrap();

        let pending = json!({"Live": {"Pending": {
            "kind": "bootstrap-job", "payload": {"opaque": true},
            "run_at": 1_700_000_000_000_i64, "attempt": 0, "claims": 0,
        }}});
        let claimed = json!({"Live": {"Claimed": {
            "kind": "bootstrap-job", "payload": {"opaque": true},
            "worker": "bootstrap-worker", "claim_id": JobId::new().to_string(),
            "run_at": 1_700_000_000_000_i64, "attempt": 0, "claims": 1,
        }}});
        let done = json!({"Live": {"Done": {"kind": "bootstrap-job"}}});
        let dead = json!({"Live": {"Dead": {
            "kind": "bootstrap-job", "reason": "Rejected",
        }}});
        let cases = [
            (pending, "pending", Some(1_700_000_000_000_i64), 1_i64, None),
            (
                claimed,
                "claimed",
                Some(1_700_000_000_000),
                2,
                Some(1_700_000_030_000),
            ),
            (done, "done", None, 3, Some(1_700_000_030_000)),
            (dead, "dead", None, 3, Some(1_700_000_030_000)),
        ];

        for (state, expected_status, expected_run_at, expected_version, expected_lease_until) in
            cases
        {
            let view_id = JobId::new().to_string();
            let payload = state;
            sqlx::query(
                r"
                INSERT INTO job_queue_projection (view_id, version, payload, lease_until)
                VALUES ($1, $2, $3, $4)
                ",
            )
            .bind(&view_id)
            .bind(expected_version)
            .bind(payload.clone())
            .bind(expected_lease_until)
            .execute(&pool)
            .await
            .unwrap();

            MIGRATOR.run(&pool).await.unwrap();

            let (stored_kind, status, stored_run_at, stored_version, stored_payload, stored_lease):
                (String, String, Option<i64>, i64, Value, Option<i64>) = sqlx::query_as(
                    r"
                    SELECT kind, status, run_at, version, payload, lease_until
                    FROM job_queue_projection
                    WHERE view_id = $1
                    ",
                )
                .bind(&view_id)
                .fetch_one(&pool)
                .await
                .unwrap();

            assert_eq!(
                (stored_kind.as_str(), status.as_str(), stored_run_at),
                ("bootstrap-job", expected_status, expected_run_at),
            );
            assert_eq!(stored_version, expected_version);
            assert_eq!(stored_payload, payload);
            assert_eq!(stored_lease, expected_lease_until);
        }
    }

    #[sqlx::test(migrations = false)]
    async fn queue_rejects_nonpositive_projection_versions(pool: PgPool) {
        MIGRATOR.run(&pool).await.unwrap();

        for version in [0_i64, -1] {
            let view_id = JobId::new().to_string();
            let payload = json!({"Live": {"Pending": {
                "kind": "bootstrap-job", "payload": {"opaque": true},
                "run_at": 1_700_000_000_000_i64, "attempt": 0, "claims": 0,
            }}});
            let error = sqlx::query(
                "INSERT INTO job_queue_projection (view_id, version, payload) VALUES ($1, $2, $3)",
            )
            .bind(&view_id)
            .bind(version)
            .bind(payload)
            .execute(&pool)
            .await
            .unwrap_err();

            let sqlx::Error::Database(error) = error else {
                panic!("expected a database constraint failure");
            };
            assert_eq!(error.code().as_deref(), Some("23514"));
        }

        let rows: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM job_queue_projection")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(rows, 0);
    }
}
