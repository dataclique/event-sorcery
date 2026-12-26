//! Load, catch up, and rebuild a deterministic [`Projection`] using a
//! rebuildable PostgreSQL checkpoint table.
//!
//! The event store (`events`) is the sole source of truth. Each projection owns
//! one rebuildable `_projection` table declared in the application's SQL
//! migrations:
//!
//! ```sql
//! CREATE TABLE totals_projection (
//!     projection_id TEXT PRIMARY KEY,
//!     schema_version BIGINT NOT NULL CHECK (schema_version > 0),
//!     write_version BIGINT NOT NULL CHECK (write_version > 0),
//!     checkpoint_tx BIGINT,
//!     checkpoint_id BIGINT,
//!     payload JSONB NOT NULL
//! );
//! ```

use cqrs_es::persist::EventUpcaster;
use serde_json::Value;
use sqlx::{AssertSqlSafe, PgPool, Row};
use std::num::{NonZeroU64, NonZeroUsize};
use thiserror::Error;

use event_sorcery::projection::{
    Candidate, CatchUpError, EventPosition, ProjectionId, PublishedCheckpoint, PublishedRow,
    ReplayDriver, ReplayError, ReplayStep, RowFence, WriteVersion,
};
use event_sorcery::{Projection, Table};

use crate::{PostgresBackend, PostgresEventRepository, quote_identifier};

/// Storage failures while reading or publishing a projection checkpoint row.
#[derive(Debug, Error)]
pub enum PublishError {
    /// Another writer updated the checkpoint row concurrently.
    #[error("concurrent checkpoint write conflict")]
    ConcurrentWrite,
    /// Stored row has a different `schema_version` than the running projection.
    #[error("checkpoint schema version {actual} does not match expected {expected}")]
    SchemaVersionMismatch {
        /// Schema version expected by the running projection definition.
        expected: NonZeroU64,
        /// Schema version found in the stored checkpoint row.
        actual: i64,
    },
    /// Stored row violates checkpoint invariants (null half-position or nonpositive version).
    #[error("corrupt checkpoint row in projection table")]
    CorruptCheckpoint,
    /// Underlying PostgreSQL failure.
    #[error(transparent)]
    Database(#[from] sqlx::Error),
}

/// Catch-up and rebuild adapter for one deterministic [`Projection`] backed by
/// a rebuildable PostgreSQL checkpoint table.
pub struct PostgresProjectionAdapter<Model: Projection> {
    pool: PgPool,
    table: Table,
    projection_id: ProjectionId,
    schema_version: NonZeroU64,
    model: Model,
    upcasters: Vec<Box<dyn EventUpcaster>>,
    limit: NonZeroUsize,
}

impl<Model: Projection> PostgresProjectionAdapter<Model> {
    /// Creates an adapter bound to `table` for `projection_id` at
    /// `schema_version`, reading committed events from `backend`.
    #[must_use]
    pub fn new(
        backend: &PostgresBackend,
        table: Table,
        projection_id: ProjectionId,
        schema_version: NonZeroU64,
        model: Model,
        limit: NonZeroUsize,
    ) -> Self {
        Self {
            pool: backend.pool().clone(),
            table,
            projection_id,
            schema_version,
            model,
            upcasters: Vec::new(),
            limit,
        }
    }

    /// Attaches event upcasters applied during replay before folding into
    /// `Model`.
    #[must_use]
    pub fn with_upcasters(mut self, upcasters: Vec<Box<dyn EventUpcaster>>) -> Self {
        self.upcasters = upcasters;
        self
    }

    /// Loads the latest published checkpoint row for this projection, or
    /// `None` when it has never been published.
    ///
    /// # Errors
    ///
    /// Returns [`PublishError`] on schema mismatch, corrupt checkpoint fields,
    /// or database failure.
    pub async fn load(&self) -> Result<Option<PublishedRow>, PublishError> {
        let table = quote_identifier(self.table.0);
        let sql = format!(
            "SELECT schema_version, write_version, checkpoint_tx, checkpoint_id, payload
            FROM {table}
            WHERE projection_id = $1"
        );
        let row = sqlx::query(AssertSqlSafe(sql))
            .bind(self.projection_id.to_string())
            .fetch_optional(&self.pool)
            .await?;

        row.map(|row| decode_published_row(&row, self.schema_version))
            .transpose()
    }

    /// Catches up the projection from its persisted checkpoint through the
    /// current committed-event head, publishing each bounded page atomically.
    ///
    /// # Errors
    ///
    /// Returns [`CatchUpError`] on load, event-feed, fold, or publication
    /// failure.
    pub async fn catch_up(
        &self,
    ) -> Result<PublishedRow, CatchUpError<sqlx::Error, PublishError, Model::Error>>
    where
        Model::Payload: PartialEq,
    {
        let reader = PostgresEventRepository {
            pool: self.pool.clone(),
        };
        let row = self.load().await.map_err(CatchUpError::Load)?;
        let head = reader.event_head().await.map_err(CatchUpError::Head)?;
        let driver = ReplayDriver::catch_up(row, head, &self.model, &self.upcasters, self.limit)?;

        self.drive(driver, &reader).await
    }

    /// Rebuilds the projection from genesis through the current committed-event
    /// head without decoding the prior payload, fencing replacement against the
    /// existing checkpoint's write version.
    ///
    /// # Errors
    ///
    /// Returns [`CatchUpError`] on load, event-feed, fold, or publication
    /// failure.
    pub async fn rebuild(
        &self,
    ) -> Result<PublishedRow, CatchUpError<sqlx::Error, PublishError, Model::Error>>
    where
        Model::Payload: PartialEq,
    {
        let reader = PostgresEventRepository {
            pool: self.pool.clone(),
        };
        let original = self.load_checkpoint().await.map_err(CatchUpError::Load)?;
        let head = reader.event_head().await.map_err(CatchUpError::Head)?;
        let driver =
            ReplayDriver::rebuild(original, head, &self.model, &self.upcasters, self.limit)?;

        self.drive(driver, &reader).await
    }

    async fn load_checkpoint(&self) -> Result<Option<PublishedCheckpoint>, PublishError> {
        let table = quote_identifier(self.table.0);
        let sql = format!(
            "SELECT write_version, checkpoint_tx, checkpoint_id
            FROM {table}
            WHERE projection_id = $1"
        );
        let row = sqlx::query(AssertSqlSafe(sql))
            .bind(self.projection_id.to_string())
            .fetch_optional(&self.pool)
            .await?;

        row.map(|row| decode_checkpoint(&row)).transpose()
    }

    async fn drive(
        &self,
        mut driver: ReplayDriver<'_, Model>,
        reader: &PostgresEventRepository,
    ) -> Result<PublishedRow, CatchUpError<sqlx::Error, PublishError, Model::Error>>
    where
        Model::Payload: PartialEq,
    {
        loop {
            match driver.next_step()? {
                ReplayStep::ReadPage(request) => {
                    let events = reader
                        .read_events(request.after, request.through, request.limit)
                        .await
                        .map_err(|source| ReplayError::Page {
                            through: request.through,
                            source,
                        })?;
                    driver.apply_page(request, events)?;
                }
                ReplayStep::Publish { fence, candidate } => {
                    let version = self
                        .publish(fence, &candidate)
                        .await
                        .map_err(CatchUpError::Publish)?;
                    driver.confirm_published(version);
                }
                ReplayStep::Complete(published) => return Ok(published),
            }
        }
    }

    async fn publish(
        &self,
        fence: RowFence,
        candidate: &Candidate,
    ) -> Result<WriteVersion, PublishError> {
        let table = quote_identifier(self.table.0);
        let schema_version = i64::try_from(self.schema_version.get())
            .map_err(|_| PublishError::CorruptCheckpoint)?;
        let (checkpoint_tx, checkpoint_id) = match candidate.checkpoint {
            Some(position) => {
                let (tx, id) = position
                    .into_storage()
                    .ok_or(PublishError::CorruptCheckpoint)?;
                (Some(tx), Some(id))
            }
            None => (None, None),
        };

        match fence {
            RowFence::Absent => {
                let sql = format!(
                    "INSERT INTO {table} (
                        projection_id,
                        schema_version,
                        write_version,
                        checkpoint_tx,
                        checkpoint_id,
                        payload
                    )
                    VALUES ($1, $2, 1, $3, $4, $5)
                    ON CONFLICT (projection_id) DO NOTHING"
                );
                let result = sqlx::query(AssertSqlSafe(sql))
                    .bind(self.projection_id.to_string())
                    .bind(schema_version)
                    .bind(checkpoint_tx)
                    .bind(checkpoint_id)
                    .bind(&candidate.payload)
                    .execute(&self.pool)
                    .await?;

                if result.rows_affected() != 1 {
                    return Err(PublishError::ConcurrentWrite);
                }

                Ok(WriteVersion(NonZeroU64::MIN))
            }
            RowFence::At(expected) => {
                let next_raw = expected
                    .0
                    .checked_add(1)
                    .ok_or(PublishError::CorruptCheckpoint)?;
                let expected_i64 =
                    i64::try_from(expected.0.get()).map_err(|_| PublishError::CorruptCheckpoint)?;
                let next_i64 =
                    i64::try_from(next_raw.get()).map_err(|_| PublishError::CorruptCheckpoint)?;

                let sql = format!(
                    "UPDATE {table}
                    SET schema_version = $2,
                        write_version = $3,
                        checkpoint_tx = $4,
                        checkpoint_id = $5,
                        payload = $6
                    WHERE projection_id = $1
                      AND write_version = $7"
                );
                let result = sqlx::query(AssertSqlSafe(sql))
                    .bind(self.projection_id.to_string())
                    .bind(schema_version)
                    .bind(next_i64)
                    .bind(checkpoint_tx)
                    .bind(checkpoint_id)
                    .bind(&candidate.payload)
                    .bind(expected_i64)
                    .execute(&self.pool)
                    .await?;

                if result.rows_affected() != 1 {
                    return Err(PublishError::ConcurrentWrite);
                }

                Ok(WriteVersion(next_raw))
            }
        }
    }
}

fn decode_checkpoint(row: &sqlx::postgres::PgRow) -> Result<PublishedCheckpoint, PublishError> {
    let write_version_raw: i64 = row.try_get("write_version")?;
    let write_version = u64::try_from(write_version_raw)
        .ok()
        .and_then(NonZeroU64::new)
        .map(WriteVersion)
        .ok_or(PublishError::CorruptCheckpoint)?;

    let tx: Option<i64> = row.try_get("checkpoint_tx")?;
    let id: Option<i64> = row.try_get("checkpoint_id")?;
    let checkpoint = match (tx, id) {
        (None, None) => None,
        (Some(tx), Some(id)) => {
            Some(EventPosition::from_storage(tx, id).ok_or(PublishError::CorruptCheckpoint)?)
        }
        (Some(_), None) | (None, Some(_)) => return Err(PublishError::CorruptCheckpoint),
    };

    Ok(PublishedCheckpoint {
        version: write_version,
        checkpoint,
    })
}

fn decode_published_row(
    row: &sqlx::postgres::PgRow,
    expected_schema: NonZeroU64,
) -> Result<PublishedRow, PublishError> {
    let actual_schema: i64 = row.try_get("schema_version")?;
    if u64::try_from(actual_schema).ok().and_then(NonZeroU64::new) != Some(expected_schema) {
        return Err(PublishError::SchemaVersionMismatch {
            expected: expected_schema,
            actual: actual_schema,
        });
    }

    let checkpoint = decode_checkpoint(row)?;
    let payload: Value = row.try_get("payload")?;

    Ok(PublishedRow {
        version: checkpoint.version,
        state: Candidate {
            checkpoint: checkpoint.checkpoint,
            payload,
        },
    })
}

#[cfg(test)]
mod tests {
    use std::num::{NonZeroU64, NonZeroUsize};

    use cqrs_es::DomainEvent;
    use serde::{Deserialize, Serialize};
    use sqlx::PgPool;

    use event_sorcery::projection::ProjectionId;
    use event_sorcery::{
        CompactionPolicy, Cons, Dependent, Effect, EntityList, EventSourced, Nil, Projection,
        StoreBuilder, Table,
    };

    use super::{PostgresProjectionAdapter, PublishError};
    use crate::{MIGRATOR, PostgresBackend};

    #[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
    struct Counter(i64);

    #[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
    enum CounterEvent {
        Added(i64),
    }

    impl DomainEvent for CounterEvent {
        fn event_type(&self) -> String {
            "Added".to_owned()
        }

        fn event_version(&self) -> String {
            "1".to_owned()
        }
    }

    #[derive(Clone, Debug, Serialize, Deserialize, thiserror::Error)]
    #[error("counter error")]
    struct CounterError;

    impl EventSourced for Counter {
        type Id = String;
        type Error = CounterError;
        type Command = i64;
        type Event = CounterEvent;
        type Materialized = Nil;
        type Jobs = Nil;

        const MATERIALIZED_VIEW: Nil = Nil;
        const SNAPSHOT_SIZE: usize = 10;
        const COMPACTION_POLICY: CompactionPolicy = CompactionPolicy::Retain;
        const SCHEMA_VERSION: u64 = 1;
        const AGGREGATE_TYPE: &'static str = "Counter";

        fn originate(event: &Self::Event) -> Option<Self> {
            let CounterEvent::Added(amount) = *event;
            Some(Self(amount))
        }

        fn evolve(entity: &Self, event: &Self::Event) -> Result<Option<Self>, Self::Error> {
            let CounterEvent::Added(amount) = *event;
            Ok(Some(Self(entity.0 + amount)))
        }

        fn initialize(command: Self::Command) -> Result<Effect<Self>, Self::Error> {
            Ok(Effect::Events(vec![CounterEvent::Added(command)]))
        }

        fn transition(&self, command: Self::Command) -> Result<Effect<Self>, Self::Error> {
            Ok(Effect::Events(vec![CounterEvent::Added(command)]))
        }
    }

    #[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
    struct TotalPayload {
        total: i64,
    }

    struct TotalProjection;

    impl Dependent for TotalProjection {
        type Dependencies = Cons<Counter, Nil>;
    }

    impl Projection for TotalProjection {
        type Payload = TotalPayload;
        type Error = CounterError;

        fn apply(
            &self,
            mut current: Self::Payload,
            event: <Self::Dependencies as EntityList>::Event,
        ) -> Result<Self::Payload, Self::Error> {
            let (_, CounterEvent::Added(amount)) = event.into_inner();
            current.total += amount;
            Ok(current)
        }
    }

    async fn create_totals_table(pool: &PgPool) {
        sqlx::query(
            "CREATE TABLE totals_projection (
                projection_id TEXT PRIMARY KEY,
                schema_version BIGINT NOT NULL CHECK (schema_version > 0),
                write_version BIGINT NOT NULL CHECK (write_version > 0),
                checkpoint_tx BIGINT,
                checkpoint_id BIGINT,
                payload JSONB NOT NULL
            )",
        )
        .execute(pool)
        .await
        .unwrap();
    }

    #[sqlx::test(migrations = false)]
    async fn catch_up_and_rebuild_fold_events_without_registry_tables(pool: PgPool) {
        let backend = PostgresBackend::bootstrap(pool.clone(), &MIGRATOR)
            .await
            .unwrap();
        create_totals_table(&pool).await;

        let store = StoreBuilder::<Counter, _>::with_backend(backend.clone())
            .build()
            .await
            .unwrap();
        store.send(&"a".to_owned(), 10).await.unwrap();
        store.send(&"b".to_owned(), 5).await.unwrap();

        let id = ProjectionId::generate();
        let adapter = PostgresProjectionAdapter::new(
            &backend,
            Table("totals_projection"),
            id,
            NonZeroU64::MIN,
            TotalProjection,
            NonZeroUsize::new(1).unwrap(),
        );

        let first = adapter.catch_up().await.unwrap();
        let payload: TotalPayload = serde_json::from_value(first.state.payload).unwrap();
        assert_eq!(payload.total, 15);
        assert_eq!(first.version.0.get(), 3);

        store.send(&"a".to_owned(), 7).await.unwrap();
        let second = adapter.catch_up().await.unwrap();
        let payload: TotalPayload = serde_json::from_value(second.state.payload).unwrap();
        assert_eq!(payload.total, 22);
        assert_eq!(second.version.0.get(), 4);

        // Corrupt payload and rebuild from events.
        sqlx::query(
            "UPDATE totals_projection
            SET payload = '{\"bad\": true}'
            WHERE projection_id = $1",
        )
        .bind(id.to_string())
        .execute(&pool)
        .await
        .unwrap();

        let rebuilt = adapter.rebuild().await.unwrap();
        let payload: TotalPayload = serde_json::from_value(rebuilt.state.payload).unwrap();
        assert_eq!(payload.total, 22);

        // Schema mismatch fails closed on load.
        let v2 = PostgresProjectionAdapter::new(
            &backend,
            Table("totals_projection"),
            id,
            NonZeroU64::new(2).unwrap(),
            TotalProjection,
            NonZeroUsize::new(10).unwrap(),
        );
        assert!(matches!(
            v2.load().await,
            Err(PublishError::SchemaVersionMismatch { .. })
        ));
    }
}
