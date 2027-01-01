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

use crate::{PostgresBackend, PostgresEventRepository, quote_identifier, storage_schema};

/// Catch-up and rebuild adapter for one deterministic [`Projection`] backed by
/// a rebuildable PostgreSQL checkpoint table.
pub struct ProjectionAdapter<P: Projection> {
    pool: PgPool,
    table: Table,
    projection_id: ProjectionId,
    schema_version: NonZeroU64,
    genesis: P,
    upcasters: Vec<Box<dyn EventUpcaster>>,
    limit: NonZeroUsize,
}

impl<P: Projection> ProjectionAdapter<P> {
    /// Creates an adapter bound to `table` for `projection_id` at
    /// `schema_version`, reading committed events from `backend`.
    /// Supply the same `genesis` on restart. Catch-up uses it only for a missing row;
    /// rebuild always starts from it.
    #[must_use]
    pub fn new(
        backend: &PostgresBackend,
        table: Table,
        projection_id: ProjectionId,
        schema_version: NonZeroU64,
        genesis: P,
        limit: NonZeroUsize,
    ) -> Self {
        Self {
            pool: backend.pool().clone(),
            table,
            projection_id,
            schema_version,
            genesis,
            upcasters: Vec::new(),
            limit,
        }
    }

    /// Configures the upcasters replay uses before applying events to the projection.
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
        let mut connection = self.pool.acquire().await?;
        let schema = storage_schema(&mut connection).await?;
        let table = qualified_table(&schema, self.table.0);
        let sql = format!(
            "SELECT schema_version, write_version, checkpoint_tx, checkpoint_id, payload
            FROM {table}
            WHERE projection_id = $1"
        );

        let row = sqlx::query(AssertSqlSafe(sql))
            .bind(self.projection_id.to_string())
            .fetch_optional(&mut *connection)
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
    ) -> Result<PublishedRow, CatchUpError<sqlx::Error, PublishError, P::Error>>
    where
        P: Clone + PartialEq,
    {
        let reader = PostgresEventRepository {
            pool: self.pool.clone(),
        };

        let row = self.load().await.map_err(CatchUpError::Load)?;
        let head = reader.event_head().await.map_err(CatchUpError::Head)?;
        let driver = ReplayDriver::catch_up(row, head, &self.genesis, &self.upcasters, self.limit)?;

        self.drive(driver, &reader).await
    }

    /// Rebuilds the projection from genesis through the current committed-event
    /// head without decoding the prior payload, fencing replacement against the
    /// existing checkpoint's write version. A rebuild may upgrade the schema but
    /// never replace a newer schema with an older one.
    ///
    /// # Errors
    ///
    /// Returns [`CatchUpError`] on load, event-feed, fold, or publication
    /// failure.
    pub async fn rebuild(
        &self,
    ) -> Result<PublishedRow, CatchUpError<sqlx::Error, PublishError, P::Error>>
    where
        P: Clone + PartialEq,
    {
        let reader = PostgresEventRepository {
            pool: self.pool.clone(),
        };

        let original = self.load_checkpoint().await.map_err(CatchUpError::Load)?;
        let head = reader.event_head().await.map_err(CatchUpError::Head)?;
        let driver =
            ReplayDriver::rebuild(original, head, &self.genesis, &self.upcasters, self.limit)?;

        self.drive(driver, &reader).await
    }

    async fn load_checkpoint(&self) -> Result<Option<PublishedCheckpoint>, PublishError> {
        let mut connection = self.pool.acquire().await?;
        let schema = storage_schema(&mut connection).await?;
        let table = qualified_table(&schema, self.table.0);
        let sql = format!(
            "SELECT schema_version, write_version, checkpoint_tx, checkpoint_id
            FROM {table}
            WHERE projection_id = $1"
        );

        let row = sqlx::query(AssertSqlSafe(sql))
            .bind(self.projection_id.to_string())
            .fetch_optional(&mut *connection)
            .await?;

        row.map(|row| {
            let actual: i64 = row.try_get("schema_version")?;
            if actual <= 0 || actual.cast_unsigned() > self.schema_version.get() {
                return Err(PublishError::SchemaVersionMismatch {
                    expected: self.schema_version,
                    actual,
                });
            }
            decode_checkpoint(&row)
        })
        .transpose()
    }

    async fn drive(
        &self,
        mut driver: ReplayDriver<'_, P>,
        reader: &PostgresEventRepository,
    ) -> Result<PublishedRow, CatchUpError<sqlx::Error, PublishError, P::Error>>
    where
        P: Clone + PartialEq,
    {
        use ReplayStep::{Complete, Publish, ReadPage};

        loop {
            match driver.next_step()? {
                ReadPage(request) => {
                    let events = reader
                        .read_events(request.after, request.through, request.limit)
                        .await
                        .map_err(|source| ReplayError::Page {
                            through: request.through,
                            source,
                        })?;

                    driver.apply_page(request, events)?;
                }
                Publish { fence, candidate } => {
                    let version = self
                        .publish(fence, &candidate)
                        .await
                        .map_err(CatchUpError::Publish)?;

                    driver.confirm_published(version);
                }
                Complete(published) => return Ok(published),
            }
        }
    }

    async fn publish(
        &self,
        fence: RowFence,
        candidate: &Candidate,
    ) -> Result<WriteVersion, PublishError> {
        use RowFence::{Absent, At};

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

        let mut tx = self.pool.begin().await?;
        let schema = storage_schema(&mut tx).await?;
        let table = qualified_table(&schema, self.table.0);

        let (next_version, stored_payload): (WriteVersion, Value) = match fence {
            Absent => {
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
                    ON CONFLICT (projection_id) DO NOTHING
                    RETURNING payload"
                );

                let stored: Option<Value> = sqlx::query_scalar(AssertSqlSafe(sql))
                    .bind(self.projection_id.to_string())
                    .bind(schema_version)
                    .bind(checkpoint_tx)
                    .bind(checkpoint_id)
                    .bind(&candidate.payload)
                    .fetch_optional(&mut *tx)
                    .await?;

                let stored = stored.ok_or(PublishError::ConcurrentWrite)?;
                (WriteVersion(NonZeroU64::MIN), stored)
            }
            At(expected) => {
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
                      AND write_version = $7
                      AND schema_version <= $2
                    RETURNING payload"
                );

                let stored: Option<Value> = sqlx::query_scalar(AssertSqlSafe(sql))
                    .bind(self.projection_id.to_string())
                    .bind(schema_version)
                    .bind(next_i64)
                    .bind(checkpoint_tx)
                    .bind(checkpoint_id)
                    .bind(&candidate.payload)
                    .bind(expected_i64)
                    .fetch_optional(&mut *tx)
                    .await?;

                let stored = stored.ok_or(PublishError::ConcurrentWrite)?;
                (WriteVersion(next_raw), stored)
            }
        };

        if stored_payload != candidate.payload {
            return Err(PublishError::PayloadRoundTripMismatch);
        }

        tx.commit().await?;
        Ok(next_version)
    }
}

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
    /// PostgreSQL JSONB storage normalized the payload differently from the candidate value.
    #[error("stored JSONB payload does not match candidate payload")]
    PayloadRoundTripMismatch,
    /// Underlying PostgreSQL failure.
    #[error(transparent)]
    Database(#[from] sqlx::Error),
}

fn qualified_table(schema: &str, table: &str) -> String {
    format!("{}.{}", quote_identifier(schema), quote_identifier(table))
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
    use serde_json::json;
    use sqlx::PgPool;
    use sqlx::postgres::PgPoolOptions;

    use event_sorcery::projection::{Candidate, CatchUpError, ProjectionId, RowFence};
    use event_sorcery::{
        CompactionPolicy, Cons, Dependent, Effect, EntityList, EventSourced, Nil, Projection,
        StoreBuilder, Table,
    };

    use super::{ProjectionAdapter, PublishError};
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
    #[error("counter overflow")]
    struct CounterError;

    #[test]
    fn counter_rejects_overflow_in_both_directions() {
        for (total, amount) in [(i64::MAX, 1), (i64::MIN, -1)] {
            let event = CounterEvent::Added(amount);
            assert!(matches!(
                Counter::evolve(&Counter(total), &event),
                Err(CounterError)
            ));
        }
    }

    #[test]
    fn projection_rejects_overflow_in_both_directions() {
        for (total, amount) in [(i64::MAX, 1), (i64::MIN, -1)] {
            let event = event_sorcery::OneOf::Here(("id".to_owned(), CounterEvent::Added(amount)));
            assert!(matches!(
                TotalPayload { total }.apply(event),
                Err(CounterError)
            ));
        }
    }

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
            Ok(Some(Self(
                entity.0.checked_add(amount).ok_or(CounterError)?,
            )))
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

    impl Dependent for TotalPayload {
        type Dependencies = Cons<Counter, Nil>;
    }

    impl Projection for TotalPayload {
        type Error = CounterError;

        fn apply(
            self,
            event: <Self::Dependencies as EntityList>::Event,
        ) -> Result<Self, Self::Error> {
            let mut current = self;
            let (_, CounterEvent::Added(amount)) = event.into_inner();
            current.total = current.total.checked_add(amount).ok_or(CounterError)?;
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
        let adapter = ProjectionAdapter::new(
            &backend,
            Table("totals_projection"),
            id,
            NonZeroU64::MIN,
            TotalPayload::default(),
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
        let v2 = ProjectionAdapter::new(
            &backend,
            Table("totals_projection"),
            id,
            NonZeroU64::new(2).unwrap(),
            TotalPayload::default(),
            NonZeroUsize::new(10).unwrap(),
        );

        assert!(matches!(
            v2.load().await,
            Err(PublishError::SchemaVersionMismatch { .. })
        ));

        let upgraded = v2.rebuild().await.unwrap();
        let downgrade = adapter.rebuild().await;
        assert!(
            matches!(
                downgrade,
                Err(CatchUpError::Load(PublishError::SchemaVersionMismatch {
                    actual: 2,
                    ..
                }))
            ),
            "unexpected downgrade result: {downgrade:?}"
        );
        assert_eq!(v2.load().await.unwrap().unwrap().version, upgraded.version);
    }

    #[sqlx::test(migrations = false)]
    async fn projections_advance_when_transaction_ids_gain_a_digit(pool: PgPool) {
        let backend = PostgresBackend::bootstrap(pool.clone(), &MIGRATOR)
            .await
            .unwrap();

        let store = StoreBuilder::<Counter, _>::with_backend(backend.clone())
            .build()
            .await
            .unwrap();

        // Give the reader a deterministic decimal boundary without changing stored events.
        // Even a fresh cluster has passed transaction 100, but not necessarily 1000.
        sqlx::raw_sql(
            "CREATE SCHEMA replay;
             CREATE VIEW replay.events AS
             SELECT CASE WHEN id <= 3 THEN '99'::xid8 ELSE '100'::xid8 END AS txid,
                    id, aggregate_type, aggregate_id, sequence, event_type, event_version,
                    payload, metadata FROM public.events",
        )
        .execute(&pool)
        .await
        .unwrap();
        let options = pool
            .connect_options()
            .as_ref()
            .clone()
            .options([("search_path", "replay")]);

        let mut adapter = ProjectionAdapter::new(
            &backend,
            Table("totals_projection"),
            ProjectionId::generate(),
            NonZeroU64::MIN,
            TotalPayload::default(),
            NonZeroUsize::MIN,
        );

        adapter.pool = PgPoolOptions::new().connect_with(options).await.unwrap();
        create_totals_table(&adapter.pool).await;

        let id = "counter".to_owned();
        store.send(&id, 10).await.unwrap();
        store.send(&id, 5).await.unwrap();
        let first = adapter.catch_up().await.unwrap();
        assert_eq!(
            first.state.checkpoint.unwrap().into_storage(),
            Some((99, 3))
        );
        assert_eq!(first.state.payload, json!({"total": 15}));

        store.send(&id, 7).await.unwrap();
        let second = adapter.catch_up().await.unwrap();
        assert_eq!(
            second.state.checkpoint.unwrap().into_storage(),
            Some((100, 4))
        );
        assert_eq!(second.state.payload, json!({"total": 22}));
        assert_eq!(adapter.catch_up().await.unwrap(), second);
        assert_eq!(adapter.rebuild().await.unwrap().state, second.state);
    }

    #[sqlx::test(migrations = false)]
    async fn adapter_qualifies_checkpoint_table_with_storage_schema(pool: PgPool) {
        let backend = PostgresBackend::bootstrap(pool.clone(), &MIGRATOR)
            .await
            .unwrap();

        create_totals_table(&pool).await;

        sqlx::query("CREATE SCHEMA first_choice")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query(
            "CREATE TABLE first_choice.totals_projection (
                projection_id TEXT PRIMARY KEY,
                schema_version BIGINT NOT NULL CHECK (schema_version > 0),
                write_version BIGINT NOT NULL CHECK (write_version > 0),
                checkpoint_tx BIGINT,
                checkpoint_id BIGINT,
                payload JSONB NOT NULL
            )",
        )
        .execute(&pool)
        .await
        .unwrap();

        let store = StoreBuilder::<Counter, _>::with_backend(backend)
            .build()
            .await
            .unwrap();

        store.send(&"a".to_owned(), 11).await.unwrap();

        let options = pool
            .connect_options()
            .as_ref()
            .clone()
            .options([("search_path", "first_choice,public")]);

        let shadowed_pool = PgPoolOptions::new()
            .max_connections(1)
            .connect_with(options)
            .await
            .unwrap();

        let shadowed_backend = PostgresBackend::bootstrap(shadowed_pool, &MIGRATOR)
            .await
            .unwrap();

        let id = ProjectionId::generate();
        let adapter = ProjectionAdapter::new(
            &shadowed_backend,
            Table("totals_projection"),
            id,
            NonZeroU64::MIN,
            TotalPayload::default(),
            NonZeroUsize::new(10).unwrap(),
        );

        let published = adapter.catch_up().await.unwrap();
        let payload: TotalPayload = serde_json::from_value(published.state.payload).unwrap();
        assert_eq!(payload.total, 11);

        let shadow_rows: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM first_choice.totals_projection")
                .fetch_one(&pool)
                .await
                .unwrap();

        let public_rows: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM public.totals_projection")
            .fetch_one(&pool)
            .await
            .unwrap();

        assert_eq!(shadow_rows, 0);
        assert_eq!(public_rows, 1);

        let rebuilt = adapter.rebuild().await.unwrap();
        let payload: TotalPayload = serde_json::from_value(rebuilt.state.payload).unwrap();
        assert_eq!(payload.total, 11);
    }

    #[sqlx::test(migrations = false)]
    async fn publish_rejects_and_rolls_back_jsonb_round_trip_mismatch(pool: PgPool) {
        let backend = PostgresBackend::bootstrap(pool.clone(), &MIGRATOR)
            .await
            .unwrap();

        create_totals_table(&pool).await;

        let id = ProjectionId::generate();
        let adapter = ProjectionAdapter::new(
            &backend,
            Table("totals_projection"),
            id,
            NonZeroU64::MIN,
            TotalPayload::default(),
            NonZeroUsize::new(10).unwrap(),
        );

        let float_candidate = Candidate {
            checkpoint: None,
            payload: json!({ "amount": 1e17_f64 }),
        };

        assert!(matches!(
            adapter.publish(RowFence::Absent, &float_candidate).await,
            Err(PublishError::PayloadRoundTripMismatch)
        ));
        assert!(adapter.load().await.unwrap().is_none());

        let valid_candidate = Candidate {
            checkpoint: None,
            payload: json!({ "total": 5 }),
        };

        let version = adapter
            .publish(RowFence::Absent, &valid_candidate)
            .await
            .unwrap();

        assert!(matches!(
            adapter
                .publish(RowFence::At(version), &float_candidate)
                .await,
            Err(PublishError::PayloadRoundTripMismatch)
        ));

        let loaded = adapter.load().await.unwrap().unwrap();
        assert_eq!(loaded.version, version);
        assert_eq!(loaded.state.payload, valid_candidate.payload);
    }
}
