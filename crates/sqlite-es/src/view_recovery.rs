//! SQLite storage operations for materialized view recovery.

use futures_util::future::BoxFuture;
use sqlx::{AssertSqlSafe, SqliteConnection, SqlitePool};
use std::num::NonZeroU64;

use event_sorcery::{
    EventSourced, MaterializedViewError, MaterializedViewReplay,
    validate_materialized_view_recovery,
};
use event_sorcery_core::{
    MaterializedViewRecoveryMode, MaterializedViewReplayRow, SnapshotHistory, Table,
};

/// SQLite materialized view recovery over a borrowed connection.
pub(super) struct SqliteMaterializedViewRecovery<'connection> {
    /// Connection borrowed from the caller-owned recovery transaction.
    connection: &'connection mut SqliteConnection,
}

/// Runs a replay and publishes its writes in one SQLite transaction.
pub(super) async fn recover_materialized_view<Error>(
    pool: &SqlitePool,
    mode: MaterializedViewRecoveryMode,
    replay: impl for<'connection> FnOnce(
        SqliteMaterializedViewRecovery<'connection>,
        MaterializedViewRecoveryMode,
    ) -> BoxFuture<'connection, Result<(), Error>>
    + Send,
) -> Result<(), Error>
where
    Error: From<sqlx::Error> + Send,
{
    // Reserve the writer before taking a snapshot that recovery will write from.
    let mut transaction = pool.begin_with("BEGIN IMMEDIATE").await?;
    let storage = SqliteMaterializedViewRecovery {
        connection: &mut transaction,
    };
    replay(storage, mode).await?;
    transaction.commit().await?;
    Ok(())
}

impl SqliteMaterializedViewRecovery<'_> {
    /// Replays materialized state on this borrowed connection without committing.
    ///
    /// # Errors
    ///
    /// Rejects compactable entities and rebuilds with unproven snapshot history
    /// before modifying the view. Preserves database, payload-decoding, and
    /// lifecycle failures.
    pub(super) async fn recover<Entity: EventSourced<Materialized = Table>>(
        &mut self,
        mode: &MaterializedViewRecoveryMode,
    ) -> Result<(), MaterializedViewError<Entity>> {
        use MaterializedViewRecoveryMode::{CatchUp, CatchUpOne, RebuildAll, RebuildOne};

        let aggregate_type = Entity::AGGREGATE_TYPE;
        let histories = match mode {
            RebuildAll => self.snapshot_histories(aggregate_type, None).await?,
            RebuildOne { aggregate_id } => {
                self.snapshot_histories(aggregate_type, Some(aggregate_id))
                    .await?
            }
            CatchUp | CatchUpOne { .. } => Vec::new(),
        };

        validate_materialized_view_recovery::<Entity>(&histories)?;

        let table = Entity::MATERIALIZED_VIEW;
        self.reset(table, mode).await?;
        let streams = self.streams(table, aggregate_type, mode).await?;

        for stream in streams {
            let aggregate_id = stream.aggregate_id.clone();
            let maximum_sequence = stream.maximum_sequence;
            let (replay, after) = MaterializedViewReplay::<Entity>::start(stream);
            let events = self
                .events(aggregate_type, &aggregate_id, after, maximum_sequence)
                .await?;

            let payload = replay.finish(events)?;
            self.save(table, &aggregate_id, maximum_sequence, &payload)
                .await?;
        }

        Ok(())
    }

    async fn snapshot_histories(
        &mut self,
        aggregate_type: &str,
        aggregate_id: Option<&str>,
    ) -> Result<Vec<SnapshotHistory>, sqlx::Error> {
        crate::snapshot::snapshot_histories(self.connection, aggregate_type, aggregate_id).await
    }

    async fn reset(
        &mut self,
        Table(table): Table,
        mode: &MaterializedViewRecoveryMode,
    ) -> Result<(), sqlx::Error> {
        use MaterializedViewRecoveryMode::{CatchUp, CatchUpOne, RebuildAll, RebuildOne};

        match mode {
            CatchUp | CatchUpOne { .. } => {}
            RebuildAll => {
                sqlx::query(AssertSqlSafe(format!("DELETE FROM {table}")))
                    .execute(&mut *self.connection)
                    .await?;
            }
            RebuildOne { aggregate_id } => {
                sqlx::query(AssertSqlSafe(format!(
                    "DELETE FROM {table} WHERE view_id = ?1"
                )))
                .bind(aggregate_id)
                .execute(&mut *self.connection)
                .await?;
            }
        }
        Ok(())
    }

    async fn streams(
        &mut self,
        Table(table): Table,
        aggregate_type: &str,
        mode: &MaterializedViewRecoveryMode,
    ) -> Result<Vec<MaterializedViewReplayRow>, sqlx::Error> {
        use MaterializedViewRecoveryMode::{CatchUp, CatchUpOne, RebuildAll, RebuildOne};

        let selection = match mode {
            CatchUp => "v.version IS NULL OR e.max_seq > v.version",
            CatchUpOne { .. } => {
                "e.aggregate_id = ?2 AND (v.version IS NULL OR e.max_seq > v.version)"
            }
            RebuildAll => "1 = 1",
            RebuildOne { .. } => "e.aggregate_id = ?2",
        };
        let sql = format!(
            "SELECT e.aggregate_id, v.version, v.payload, e.max_seq, e.snapshot_seq
             FROM (
                SELECT aggregate_id, MAX(sequence) AS max_seq, MAX(snapshot_seq) AS snapshot_seq
                FROM (
                    SELECT aggregate_id, sequence, NULL AS snapshot_seq FROM events
                    WHERE aggregate_type = ?1
                    UNION ALL
                    SELECT aggregate_id, last_sequence, last_sequence FROM snapshots
                    WHERE aggregate_type = ?1 AND last_sequence > 0
                ) history GROUP BY aggregate_id
             ) e LEFT JOIN {table} v ON v.view_id = e.aggregate_id
             WHERE {selection} ORDER BY e.aggregate_id"
        );
        let query = sqlx::query_as::<_, (String, Option<i64>, Option<String>, i64, Option<i64>)>(
            AssertSqlSafe(sql),
        )
        .bind(aggregate_type);

        match mode {
            CatchUpOne { aggregate_id } | RebuildOne { aggregate_id } => query.bind(aggregate_id),
            CatchUp | RebuildAll => query,
        }
        .fetch_all(&mut *self.connection)
        .await?
        .into_iter()
        .map(MaterializedViewReplayRow::try_from)
        .collect()
    }

    async fn events(
        &mut self,
        aggregate_type: &str,
        aggregate_id: &str,
        after: u64,
        through: NonZeroU64,
    ) -> Result<Vec<(i64, String)>, sqlx::Error> {
        let after = i64::try_from(after).map_err(|source| sqlx::Error::Encode(Box::new(source)))?;
        let through =
            i64::try_from(through.get()).map_err(|source| sqlx::Error::Encode(Box::new(source)))?;
        sqlx::query_as(
            "SELECT sequence, payload FROM events WHERE aggregate_type = ?1 AND aggregate_id = ?2
             AND sequence > ?3 AND sequence <= ?4 ORDER BY sequence",
        )
        .bind(aggregate_type)
        .bind(aggregate_id)
        .bind(after)
        .bind(through)
        .fetch_all(&mut *self.connection)
        .await
    }

    async fn save(
        &mut self,
        Table(table): Table,
        aggregate_id: &str,
        sequence: NonZeroU64,
        payload: &str,
    ) -> Result<(), sqlx::Error> {
        let sequence = i64::try_from(sequence.get())
            .map_err(|source| sqlx::Error::Encode(Box::new(source)))?;

        let upsert = if table == "job_queue_projection" {
            format!(
                "INSERT INTO {table} (view_id, version, payload, lease_until)
                 VALUES (?1, ?2, ?3, json_extract(?3, '$.Live.Claimed.lease_until'))
                 ON CONFLICT(view_id) DO UPDATE SET version = excluded.version,
                     payload = excluded.payload, lease_until = excluded.lease_until"
            )
        } else {
            format!(
                "INSERT INTO {table} (view_id, version, payload) VALUES (?1, ?2, ?3)
                 ON CONFLICT(view_id) DO UPDATE SET version = ?2, payload = ?3"
            )
        };

        sqlx::query(AssertSqlSafe(upsert))
            .bind(aggregate_id)
            .bind(sequence)
            .bind(payload)
            .execute(&mut *self.connection)
            .await?;

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use sqlx::Connection;
    use sqlx::sqlite::{SqliteConnectOptions, SqlitePoolOptions};
    use std::time::Duration;

    use event_sorcery::{JobId, JobKind, JobRuntime, ReconcileError};

    use super::*;
    use crate::SqliteBackend;

    #[tokio::test]
    async fn reopening_retries_a_rejected_queue_replay_from_retained_events() {
        let pool = crate::testing::create_test_pool().await.unwrap();
        let backend = SqliteBackend::bootstrap(pool.clone(), &crate::MIGRATOR)
            .await
            .unwrap();

        let runtime = JobRuntime::build(backend.clone()).await.unwrap();
        let id = JobId::new();
        let kind = JobKind::new("report");
        runtime
            .enqueue_raw(id.clone(), kind.clone(), serde_json::json!({}), 10)
            .await
            .unwrap();
        sqlx::query("DELETE FROM job_queue_projection")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query(
            "CREATE TRIGGER reject_replay BEFORE INSERT ON job_queue_projection
                     BEGIN SELECT RAISE(ABORT, 'rejected replay'); END",
        )
        .execute(&pool)
        .await
        .unwrap();

        let failed = JobRuntime::build(backend.clone()).await;
        assert!(
            matches!(failed, Err(ReconcileError::Sqlx { source: sqlx::Error::Database(error), .. })
            if error.message() == "rejected replay")
        );

        sqlx::query("DROP TRIGGER reject_replay")
            .execute(&pool)
            .await
            .unwrap();
        let reopened = JobRuntime::build(backend).await.unwrap();

        assert_eq!(
            reopened.poll_jobs(&kind, 10, 2).await.unwrap(),
            [id.to_string()]
        );
    }

    #[tokio::test]
    async fn failed_recovery_keeps_the_previous_view_and_retry_publishes_once() {
        let pool = crate::testing::create_test_pool().await.unwrap();
        sqlx::query("CREATE TABLE probe_view AS SELECT 7 AS total")
            .execute(&pool)
            .await
            .unwrap();

        let recover = |increment| {
            recover_materialized_view::<sqlx::Error>(
                &pool,
                MaterializedViewRecoveryMode::CatchUp,
                move |storage, _| {
                    Box::pin(async move {
                        sqlx::query("UPDATE probe_view SET total = total + ?")
                            .bind(increment)
                            .execute(&mut *storage.connection)
                            .await?;
                        if increment < 0 {
                            return Err(sqlx::Error::Protocol("replay failed".into()));
                        }

                        Ok(())
                    })
                },
            )
        };

        let read = || sqlx::query_scalar::<_, i64>("SELECT total FROM probe_view").fetch_one(&pool);
        assert!(
            matches!(recover(-1_i64).await, Err(sqlx::Error::Protocol(message)) if message == "replay failed")
        );
        assert_eq!(read().await.unwrap(), 7);

        recover(3).await.unwrap();
        assert_eq!(read().await.unwrap(), 10);
    }

    #[tokio::test]
    async fn recovery_reserves_the_writer_before_reading() {
        let options = "sqlite::memory:"
            .parse::<SqliteConnectOptions>()
            .unwrap()
            .busy_timeout(Duration::ZERO);
        let pool = SqlitePoolOptions::new()
            .max_connections(2)
            .connect_with(options)
            .await
            .unwrap();
        let mut competitor = pool.acquire().await.unwrap();
        let (started, wait_for_start) = tokio::sync::oneshot::channel();
        let (executing, wait_for_execution) = tokio::sync::oneshot::channel();
        let (finished, mut wait_for_finish) = tokio::sync::oneshot::channel();
        let writer = tokio::spawn(async move {
            wait_for_start.await.unwrap();
            // Observe SQLite executing the competing BEGIN, not just the task being scheduled.
            let mut executing = Some(executing);
            competitor
                .lock_handle()
                .await
                .unwrap()
                .set_progress_handler(1, move || {
                    if let Some(signal) = executing.take() {
                        let _ = signal.send(());
                    }
                    true
                });
            let transaction = competitor.begin_with("BEGIN IMMEDIATE").await.unwrap();
            let _ = finished.send(());
            transaction.rollback().await.unwrap();
        });

        recover_materialized_view::<sqlx::Error>(
            &pool,
            MaterializedViewRecoveryMode::CatchUp,
            |_, _| {
                Box::pin(async move {
                    started.send(()).unwrap();
                    tokio::time::timeout(Duration::from_secs(5), wait_for_execution)
                        .await
                        .expect("SQLite never started the competing transaction")
                        .unwrap();
                    let pending_writer =
                        tokio::time::timeout(Duration::from_millis(200), &mut wait_for_finish)
                            .await;
                    pending_writer.expect_err("competing writer must wait for recovery to finish");
                    Ok(())
                })
            },
        )
        .await
        .unwrap();

        tokio::time::timeout(Duration::from_secs(5), writer)
            .await
            .unwrap()
            .unwrap();
    }
}
