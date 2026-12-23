//! PostgreSQL I/O for the shared materialized-view replay algorithm.

use sqlx::{AssertSqlSafe, PgConnection};
use std::num::NonZeroU64;

use event_sorcery::{
    EventSourced, MaterializedViewError, MaterializedViewRecoveryMode, MaterializedViewReplay,
    MaterializedViewReplayRow, SnapshotHistory, Table, validate_materialized_view_recovery,
};
use indexed_query::quote_identifier;

use crate::event_repository::storage_table;

pub(crate) struct PostgresMaterializedViewRecovery<'connection> {
    /// Connection borrowed from the transaction that also owns schema registration.
    pub(crate) connection: &'connection mut PgConnection,
    /// Storage schema selected for the lifetime of the recovery transaction.
    pub(crate) schema: &'connection str,
}

pub(crate) struct StagedProjection<'connection> {
    /// Transaction holding the private replacement until publication.
    pub(crate) source: PostgresMaterializedViewRecovery<'connection>,
}

impl StagedProjection<'_> {
    pub(crate) async fn recover<Entity: EventSourced<Materialized = Table>>(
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
        self.source
            .snapshot_histories(aggregate_type, aggregate_id)
            .await
    }

    async fn reset(
        &mut self,
        _table: Table,
        _mode: &MaterializedViewRecoveryMode,
    ) -> Result<(), sqlx::Error> {
        sqlx::query(
            "CREATE TEMP TABLE es_staged_projection (
            view_id text PRIMARY KEY, version bigint NOT NULL, payload jsonb NOT NULL
        ) ON COMMIT DROP",
        )
        .execute(&mut *self.source.connection)
        .await?;
        Ok(())
    }

    async fn streams(
        &mut self,
        _table: Table,
        aggregate_type: &str,
        _mode: &MaterializedViewRecoveryMode,
    ) -> Result<Vec<MaterializedViewReplayRow>, sqlx::Error> {
        let events = storage_table(self.source.schema, "events");
        sqlx::query_as::<_, (String, Option<i64>, Option<String>, i64, Option<i64>)>(
            AssertSqlSafe(format!(
                "SELECT aggregate_id, NULL::bigint, NULL::text, MAX(sequence), NULL::bigint
                 FROM {events} WHERE aggregate_type = $1 GROUP BY aggregate_id ORDER BY aggregate_id"
            )),
        )
        .bind(aggregate_type)
        .fetch_all(&mut *self.source.connection)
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
        self.source
            .events(aggregate_type, aggregate_id, after, through)
            .await
    }

    async fn save(
        &mut self,
        _table: Table,
        aggregate_id: &str,
        sequence: NonZeroU64,
        payload: &str,
    ) -> Result<(), sqlx::Error> {
        let version = i64::try_from(sequence.get())
            .map_err(|source| sqlx::Error::Encode(Box::new(source)))?;
        sqlx::query(
            "INSERT INTO pg_temp.es_staged_projection (view_id, version, payload)
                     VALUES ($1, $2, $3::jsonb)",
        )
        .bind(aggregate_id)
        .bind(version)
        .bind(payload)
        .execute(&mut *self.source.connection)
        .await?;
        Ok(())
    }
}

pub(crate) fn view_table(schema: &str, table: &str) -> String {
    if table == "job_queue_projection" {
        storage_table(schema, "job_queue_projection")
    } else {
        quote_identifier(table)
    }
}

pub(crate) async fn snapshot_histories(
    connection: &mut PgConnection,
    schema: &str,
    aggregate_type: &str,
    aggregate_id: Option<&str>,
) -> Result<Vec<SnapshotHistory>, sqlx::Error> {
    let events = storage_table(schema, "events");
    let snapshots = storage_table(schema, "snapshots");
    let rows: Vec<(String, i64, i64)> = sqlx::query_as(AssertSqlSafe(format!(
        include_str!("projection_recovery/snapshot_histories.sql"),
        events = events,
        snapshots = snapshots,
    )))
    .bind(aggregate_type)
    .bind(aggregate_id)
    .fetch_all(connection)
    .await?;
    Ok(rows.into_iter().map(SnapshotHistory::from).collect())
}

impl PostgresMaterializedViewRecovery<'_> {
    pub(crate) async fn recover<Entity: EventSourced<Materialized = Table>>(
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
        snapshot_histories(self.connection, self.schema, aggregate_type, aggregate_id).await
    }

    async fn reset(
        &mut self,
        Table(table): Table,
        mode: &MaterializedViewRecoveryMode,
    ) -> Result<(), sqlx::Error> {
        use MaterializedViewRecoveryMode::{CatchUp, CatchUpOne, RebuildAll, RebuildOne};

        let table = view_table(self.schema, table);
        sqlx::query(AssertSqlSafe(format!(
            "LOCK TABLE {table} IN SHARE ROW EXCLUSIVE MODE"
        )))
        .execute(&mut *self.connection)
        .await?;
        match mode {
            CatchUp | CatchUpOne { .. } => {}
            RebuildAll => {
                sqlx::query(AssertSqlSafe(format!("DELETE FROM {table}")))
                    .execute(&mut *self.connection)
                    .await?;
            }
            RebuildOne { aggregate_id } => {
                sqlx::query(AssertSqlSafe(format!(
                    "DELETE FROM {table} WHERE view_id = $1"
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

        let table = view_table(self.schema, table);
        let selection = match mode {
            CatchUp => "v.version IS NULL OR e.max_seq > v.version",
            CatchUpOne { .. } => {
                "e.aggregate_id = $2 AND (v.version IS NULL OR e.max_seq > v.version)"
            }
            RebuildAll => "TRUE",
            RebuildOne { .. } => "e.aggregate_id = $2",
        };
        let events = storage_table(self.schema, "events");
        let snapshots = storage_table(self.schema, "snapshots");
        let sql = format!(
            include_str!("projection_recovery/replay_candidates.sql"),
            events = events,
            snapshots = snapshots,
            table = table,
            selection = selection,
        );
        let mut query =
            sqlx::query_as::<_, (String, Option<i64>, Option<String>, i64, Option<i64>)>(
                AssertSqlSafe(sql),
            )
            .bind(aggregate_type);
        if let CatchUpOne { aggregate_id } | RebuildOne { aggregate_id } = mode {
            query = query.bind(aggregate_id);
        }
        query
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
        let events = storage_table(self.schema, "events");
        sqlx::query_as(AssertSqlSafe(format!(
            "SELECT sequence, payload::text FROM {events}
             WHERE aggregate_type = $1 AND aggregate_id = $2
               AND sequence > $3 AND sequence <= $4 ORDER BY sequence",
        )))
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
        let job_queue = table == "job_queue_projection";
        let table = view_table(self.schema, table);

        let sequence = i64::try_from(sequence.get())
            .map_err(|source| sqlx::Error::Encode(Box::new(source)))?;

        let upsert = if job_queue {
            format!(
                "INSERT INTO {table} (view_id, version, payload, lease_until)
                 VALUES ($1, $2, $3::jsonb, ($3::jsonb #>> '{{Live,Claimed,lease_until}}')::bigint)
                 ON CONFLICT(view_id) DO UPDATE SET version = excluded.version,
                     payload = excluded.payload, lease_until = excluded.lease_until"
            )
        } else {
            format!(
                "INSERT INTO {table} (view_id, version, payload) VALUES ($1, $2, $3::jsonb)
                 ON CONFLICT(view_id) DO UPDATE SET version = $2, payload = $3::jsonb"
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
