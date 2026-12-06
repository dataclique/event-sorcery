//! Load and catch up a registered projection using PostgreSQL checkpoints.

use std::num::{NonZeroU64, NonZeroUsize};

use serde_json::Value;
use sqlx::{AssertSqlSafe, PgConnection, PgPool};
use thiserror::Error;

use event_sorcery::projection_processor::{
    self, Candidate, CatchUpError, CatchUpStorage, DecodeDependencies, PublishedRow,
    RegistrationToken, RowFence, WriteVersion,
};
use event_sorcery::{
    CommittedEventReader, CommittedPosition, DependencyDecoder, FeedGeneration, HistoryFault,
    Projection,
};

/// Durable configuration expected by the caller's model and decoder.
pub struct ProjectionConfiguration {
    /// Registered schema version of the payload and its interpretation.
    pub schema_version: std::num::NonZeroU64,
    /// Immutable revision key resolved by the caller.
    pub revision: String,
    /// Exact durable JSON inputs used to construct the model and decoder.
    pub inputs: Value,
}

/// Catch-up adapter bound to one PostgreSQL registration and deterministic definition.
pub struct PostgresProjectionAdapter<Reader, Model: Projection> {
    store: CheckpointStore,
    token: RegistrationToken,
    reader: Reader,
    model: Model,
    decoder: DependencyDecoder<Model::Dependencies>,
    limit: NonZeroUsize,
}

impl<Reader, Model> PostgresProjectionAdapter<Reader, Model>
where
    Reader: CommittedEventReader + Sync,
    Model: Projection,
    Model::Dependencies: DecodeDependencies,
{
    /// Bind the caller's existing registration, reader, and projection definition.
    ///
    /// The caller must supply the definition resolved for `token` and a reader for the
    /// same event store as `pool`. A stale or retired registration cannot be used.
    pub async fn bind(
        pool: PgPool,
        projection_id: &str,
        token: RegistrationToken,
        reader: Reader,
        model: Model,
        decoder: DependencyDecoder<Model::Dependencies>,
        limit: NonZeroUsize,
        configuration: ProjectionConfiguration,
    ) -> Result<Self, PublishError> {
        let store = CheckpointStore {
            pool,
            projection_id: projection_id.to_owned(),
            configuration,
        };
        store.load(token).await?;
        Ok(Self {
            store,
            token,
            reader,
            model,
            decoder,
            limit,
        })
    }

    /// Read the published state without capturing a feed boundary.
    pub async fn load(&self) -> Result<Option<PublishedRow>, PublishError> {
        self.store.load(self.token).await
    }

    /// Catch up through the committed feed boundary captured by the processor.
    pub async fn catch_up(
        &self,
    ) -> Result<PublishedRow, CatchUpError<Reader::Error, PublishError, Model::Error>> {
        projection_processor::catch_up(
            &self.reader,
            &self.store,
            self.token,
            &self.model,
            &self.decoder,
            self.limit,
        )
        .await
    }
}

struct CheckpointStore {
    pool: PgPool,
    projection_id: String,
    configuration: ProjectionConfiguration,
}

impl CatchUpStorage for CheckpointStore {
    type Error = PublishError;

    async fn load(&self, token: RegistrationToken) -> Result<Option<PublishedRow>, PublishError> {
        let mut transaction = self.pool.begin().await?;
        let binding = lock_registration(&mut transaction, &self.projection_id).await?;
        let table = binding.qualified_table(&token.0.to_string())?;
        binding
            .check_configuration(&mut transaction, &self.configuration)
            .await?;
        let row = read_row(&mut transaction, &self.projection_id, &table, &binding).await?;
        transaction.commit().await?;
        row.map(|row| {
            Ok(PublishedRow {
                version: write_version(row.version)?,
                state: Candidate {
                    generation: row.generation,
                    checkpoint: row.position,
                    payload: row.payload,
                },
            })
        })
        .transpose()
    }

    async fn publish(
        &self,
        token: RegistrationToken,
        fence: RowFence,
        candidate: Candidate,
    ) -> Result<WriteVersion, PublishError> {
        let token = token.0.to_string();
        let candidate = FirstCheckpoint {
            generation: candidate.generation,
            position: candidate.checkpoint,
            payload: candidate.payload,
        };
        let version = match fence {
            RowFence::Absent => {
                publish_first(
                    &self.pool,
                    &self.projection_id,
                    &token,
                    &candidate,
                    &self.configuration,
                )
                .await?
            }
            RowFence::At(WriteVersion(observed)) => {
                let observed =
                    i64::try_from(observed.get()).map_err(|_| PublishError::IncompatibleRow)?;
                advance_checkpoint(
                    &self.pool,
                    &self.projection_id,
                    &token,
                    observed,
                    &candidate,
                    &self.configuration,
                )
                .await?
            }
        };
        write_version(version)
    }
}

fn write_version(version: i64) -> Result<WriteVersion, PublishError> {
    u64::try_from(version)
        .ok()
        .and_then(NonZeroU64::new)
        .map(WriteVersion)
        .ok_or(PublishError::IncompatibleRow)
}
struct FirstCheckpoint {
    generation: FeedGeneration,
    position: Option<CommittedPosition>,
    payload: Value,
}

/// PostgreSQL registration, checkpoint validation, or publication failure.
#[derive(Debug, Error)]
pub enum PublishError {
    /// The observed row is no longer current.
    #[error("projection row fence changed")]
    Conflict,
    /// No registration exists for this instance.
    #[error("projection registration does not exist")]
    Missing,
    /// The instance was retired and cannot publish again.
    #[error("projection registration is retired")]
    Retired,
    /// The supplied token does not identify the active registration.
    #[error("projection registration token changed")]
    Stale,
    /// The registration does not name a supported table or schema version.
    #[error("invalid projection table name or schema version in registration")]
    InvalidRegistration,
    /// No durable inputs exist for the registered configuration revision.
    #[error("registered projection configuration inputs are missing")]
    MissingConfiguration,
    /// The registered definition or its inputs differ from the caller's definition.
    #[error("registered projection configuration is incompatible with the supplied definition")]
    IncompatibleConfiguration,
    /// The candidate has a different generation from its cursor or the saved row.
    #[error("checkpoint belongs to a different feed generation")]
    ForeignCheckpoint,
    /// The cursor cannot be represented in persisted storage.
    #[error("checkpoint cannot be persisted")]
    Position(#[from] HistoryFault),
    /// The row's version or definition is incompatible with the registration.
    #[error("published checkpoint has incompatible metadata")]
    IncompatibleRow,
    /// The candidate precedes the saved position in the same feed.
    #[error("checkpoint would move backwards")]
    RegressedCheckpoint,
    /// No larger signed storage version can be allocated.
    #[error("projection write version is exhausted")]
    VersionExhausted,
    /// Generation encoding or decoding failed.
    #[error("cannot encode or decode the feed generation")]
    Generation(#[from] serde_json::Error),
    /// A publication affected more than one row.
    #[error("projection publication affected {0} rows instead of one")]
    UnexpectedRowCount(u64),
    /// PostgreSQL rejected a read or write before commit.
    #[error("cannot access projection checkpoint")]
    Storage(#[from] sqlx::Error),
    /// Commit acknowledgement was not confirmed; start over from a durable read.
    #[error("could not confirm projection checkpoint commit; reread durable state before retry")]
    UnknownCommit(#[source] sqlx::Error),
}

async fn publish_first(
    pool: &PgPool,
    projection_id: &str,
    token: &str,
    candidate: &FirstCheckpoint,
    configuration: &ProjectionConfiguration,
) -> Result<i64, PublishError> {
    let mut transaction = pool.begin().await?;
    let binding = lock_registration(&mut transaction, projection_id).await?;
    let table = binding.qualified_table(token)?;
    binding
        .check_configuration(&mut transaction, configuration)
        .await?;
    let position = storage_position(candidate)?;
    let generation = serde_json::to_value(candidate.generation)?;

    let statement = format!(
        "INSERT INTO {table} (
            projection_id, schema_version, configuration_revision, write_version,
            feed_generation, checkpoint_position, payload
         ) VALUES ($1, $2, $3, 1, ($4::jsonb #>> '{{}}')::uuid, $5, $6)
         ON CONFLICT (projection_id) DO NOTHING",
    );
    // Only the separately quoted registry identifiers are interpolated.
    let written = sqlx::query(AssertSqlSafe(statement))
        .bind(projection_id)
        .bind(binding.schema_version)
        .bind(binding.configuration_revision)
        .bind(generation)
        .bind(position)
        .bind(&candidate.payload)
        .execute(&mut *transaction)
        .await?;
    match written.rows_affected() {
        0 => return Err(PublishError::Conflict),
        1 => (),
        count => return Err(PublishError::UnexpectedRowCount(count)),
    }
    transaction
        .commit()
        .await
        .map_err(PublishError::UnknownCommit)?;
    Ok(1)
}

#[derive(sqlx::FromRow)]
struct Registration {
    token: String,
    retired: bool,
    table_schema: String,
    table_name: String,
    schema_version: i64,
    configuration_revision: String,
}

impl Registration {
    async fn check_configuration(
        &self,
        connection: &mut PgConnection,
        expected: &ProjectionConfiguration,
    ) -> Result<(), PublishError> {
        if u64::try_from(self.schema_version) != Ok(expected.schema_version.get())
            || self.configuration_revision != expected.revision
        {
            return Err(PublishError::IncompatibleConfiguration);
        }
        let inputs: Value = sqlx::query_scalar(
            "SELECT inputs FROM public.projection_configuration WHERE revision = $1 FOR SHARE",
        )
        .bind(&self.configuration_revision)
        .fetch_optional(connection)
        .await?
        .ok_or(PublishError::MissingConfiguration)?;
        if inputs != expected.inputs {
            return Err(PublishError::IncompatibleConfiguration);
        }
        Ok(())
    }

    fn qualified_table(&self, expected_token: &str) -> Result<String, PublishError> {
        if self.retired {
            return Err(PublishError::Retired);
        }
        if self.token != expected_token {
            return Err(PublishError::Stale);
        }
        let name = self.table_name.as_bytes();
        if self.schema_version <= 0
            || self.table_schema.is_empty()
            || self.table_schema.len() > 63
            || name.len() > 63
            || !self.table_name.ends_with("_projection")
            || !name.first().is_some_and(u8::is_ascii_lowercase)
            || !name
                .iter()
                .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || *byte == b'_')
        {
            return Err(PublishError::InvalidRegistration);
        }
        let schema = indexed_query::quote_identifier(&self.table_schema);
        let table = indexed_query::quote_identifier(&self.table_name);
        Ok(format!("{schema}.{table}"))
    }
}

#[derive(Debug, PartialEq)]
struct SavedCheckpoint {
    version: i64,
    generation: FeedGeneration,
    position: Option<CommittedPosition>,
    payload: Value,
}

#[cfg(test)]
async fn load_checkpoint(
    pool: &PgPool,
    projection_id: &str,
    token: &str,
) -> Result<Option<SavedCheckpoint>, PublishError> {
    let mut transaction = pool.begin().await?;
    let binding = lock_registration(&mut transaction, projection_id).await?;
    let table = binding.qualified_table(token)?;
    let row = read_row(&mut transaction, projection_id, &table, &binding).await?;
    transaction.commit().await?;
    Ok(row)
}

async fn advance_checkpoint(
    pool: &PgPool,
    projection_id: &str,
    token: &str,
    observed_version: i64,
    candidate: &FirstCheckpoint,
    configuration: &ProjectionConfiguration,
) -> Result<i64, PublishError> {
    let mut transaction = pool.begin().await?;
    let binding = lock_registration(&mut transaction, projection_id).await?;
    let table = binding.qualified_table(token)?;
    binding
        .check_configuration(&mut transaction, configuration)
        .await?;
    let row = read_row(&mut transaction, projection_id, &table, &binding)
        .await?
        .filter(|row| row.version == observed_version)
        .ok_or(PublishError::Conflict)?;
    if row.generation != candidate.generation {
        return Err(PublishError::ForeignCheckpoint);
    }
    let position = storage_position(candidate)?;
    let previous = row
        .position
        .map(CommittedPosition::into_storage)
        .transpose()?;
    if previous.map(|(_, position)| position) > position {
        return Err(PublishError::RegressedCheckpoint);
    }
    let version = observed_version
        .checked_add(1)
        .ok_or(PublishError::VersionExhausted)?;

    let statement = format!(
        "UPDATE {table} SET write_version = $3, checkpoint_position = $4, payload = $5
         WHERE projection_id = $1 AND write_version = $2",
    );
    let written = sqlx::query(AssertSqlSafe(statement))
        .bind(projection_id)
        .bind(observed_version)
        .bind(version)
        .bind(position)
        .bind(&candidate.payload)
        .execute(&mut *transaction)
        .await?;
    match written.rows_affected() {
        0 => return Err(PublishError::Conflict),
        1 => (),
        count => return Err(PublishError::UnexpectedRowCount(count)),
    }
    transaction
        .commit()
        .await
        .map_err(PublishError::UnknownCommit)?;
    Ok(version)
}

async fn lock_registration(
    connection: &mut PgConnection,
    projection_id: &str,
) -> Result<Registration, PublishError> {
    sqlx::query_as(
        "SELECT token, retired, table_schema, table_name, schema_version, configuration_revision
         FROM public.projection_registry WHERE projection_id = $1 FOR SHARE",
    )
    .bind(projection_id)
    .fetch_optional(connection)
    .await?
    .ok_or(PublishError::Missing)
}

#[derive(sqlx::FromRow)]
struct StoredRow {
    schema_version: i64,
    configuration_revision: String,
    write_version: i64,
    generation: Value,
    checkpoint_position: Option<i64>,
    payload: Value,
}

async fn read_row(
    connection: &mut PgConnection,
    projection_id: &str,
    table: &str,
    binding: &Registration,
) -> Result<Option<SavedCheckpoint>, PublishError> {
    let statement = format!(
        "SELECT schema_version, configuration_revision, write_version,
                to_jsonb(feed_generation) AS generation, checkpoint_position, payload
         FROM {table} WHERE projection_id = $1",
    );
    let row: Option<StoredRow> = sqlx::query_as(AssertSqlSafe(statement))
        .bind(projection_id)
        .fetch_optional(connection)
        .await?;
    row.map(|row| {
        if row.schema_version != binding.schema_version
            || row.configuration_revision != binding.configuration_revision
            || row.write_version <= 0
        {
            return Err(PublishError::IncompatibleRow);
        }
        let uuid = serde_json::from_value(row.generation)?;
        let position = row
            .checkpoint_position
            .map(|position| CommittedPosition::from_storage(uuid, position))
            .transpose()?;
        Ok(SavedCheckpoint {
            version: row.write_version,
            generation: FeedGeneration::from_storage(uuid),
            position,
            payload: row.payload,
        })
    })
    .transpose()
}

fn storage_position(candidate: &FirstCheckpoint) -> Result<Option<i64>, PublishError> {
    match candidate
        .position
        .map(CommittedPosition::into_storage)
        .transpose()?
    {
        None => Ok(None),
        Some((generation, position))
            if FeedGeneration::from_storage(generation) == candidate.generation =>
        {
            Ok(Some(position))
        }
        Some(_) => Err(PublishError::ForeignCheckpoint),
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;
    use sqlx::PgPool;

    use event_sorcery::{CommittedPosition, FeedGeneration};

    use super::{FirstCheckpoint, PublishError, SavedCheckpoint, load_checkpoint};

    async fn publish_first(
        pool: &PgPool,
        id: &str,
        token: &str,
        candidate: &FirstCheckpoint,
    ) -> Result<i64, PublishError> {
        super::publish_first(pool, id, token, candidate, &configuration()).await
    }

    async fn advance_checkpoint(
        pool: &PgPool,
        id: &str,
        token: &str,
        version: i64,
        candidate: &FirstCheckpoint,
    ) -> Result<i64, PublishError> {
        super::advance_checkpoint(pool, id, token, version, candidate, &configuration()).await
    }

    const ID: &str = "01ARZ3NDEKTSV4RRFFQ69G5FAV";
    const TOKEN: &str = "01ARZ3NDEKTSV4RRFFQ69G5FAW";

    fn configuration() -> super::ProjectionConfiguration {
        super::ProjectionConfiguration {
            schema_version: std::num::NonZeroU64::MIN,
            revision: "initial".to_owned(),
            inputs: json!({"multiplier": 2}),
        }
    }

    async fn provision(pool: &PgPool) {
        crate::MIGRATOR.run(pool).await.unwrap();
        sqlx::raw_sql(
            "INSERT INTO public.projection_configuration VALUES ('initial', '{\"multiplier\": 2}');
            CREATE TABLE public.projection_registry (
                projection_id TEXT PRIMARY KEY,
                token TEXT NOT NULL,
                retired BOOLEAN NOT NULL,
                table_schema TEXT NOT NULL,
                table_name TEXT NOT NULL,
                schema_version BIGINT NOT NULL CHECK (schema_version > 0),
                configuration_revision TEXT NOT NULL
            );
            CREATE TABLE public.totals_projection (
                projection_id TEXT PRIMARY KEY,
                schema_version BIGINT NOT NULL,
                configuration_revision TEXT NOT NULL,
                write_version BIGINT NOT NULL,
                feed_generation UUID NOT NULL,
                checkpoint_position BIGINT,
                payload JSONB NOT NULL
            );",
        )
        .execute(pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO public.projection_registry VALUES
             ($1, $2, false, 'public', 'totals_projection', 1, 'initial')",
        )
        .bind(ID)
        .bind(TOKEN)
        .execute(pool)
        .await
        .unwrap();
    }

    #[sqlx::test(migrations = false)]
    async fn invalid_durable_configuration_keeps_the_published_row(pool: PgPool) {
        provision(&pool).await;
        let generation =
            FeedGeneration::from_storage("4647b956-0af1-47fd-89a0-6a17f81e3d4c".parse().unwrap());
        let bind = |definition| {
            super::PostgresProjectionAdapter::bind(
                pool.clone(),
                ID,
                event_sorcery::projection_processor::RegistrationToken(TOKEN.parse().unwrap()),
                EmptyFeed(generation),
                Totals,
                event_sorcery::DependencyDecoder::new(vec![]).unwrap(),
                std::num::NonZeroUsize::MIN,
                definition,
            )
        };
        let adapter = bind(configuration()).await.unwrap();
        let saved = adapter.catch_up().await.unwrap();

        for incompatible in [
            super::ProjectionConfiguration {
                inputs: json!({"multiplier": 3}),
                ..configuration()
            },
            super::ProjectionConfiguration {
                revision: "other".to_owned(),
                ..configuration()
            },
            super::ProjectionConfiguration {
                schema_version: std::num::NonZeroU64::new(2).unwrap(),
                ..configuration()
            },
        ] {
            assert!(matches!(
                bind(incompatible).await,
                Err(PublishError::IncompatibleConfiguration)
            ));
        }
        let mutation = sqlx::query(
            "UPDATE public.projection_configuration SET inputs = '{}' WHERE revision = 'initial'",
        )
        .execute(&pool)
        .await
        .unwrap_err();
        assert_eq!(
            mutation.as_database_error().unwrap().code().as_deref(),
            Some("23514")
        );
        let stored = load_checkpoint(&pool, ID, TOKEN).await.unwrap().unwrap();
        sqlx::query("UPDATE public.projection_registry SET configuration_revision = 'unrecorded'")
            .execute(&pool)
            .await
            .unwrap();
        let missing = super::ProjectionConfiguration {
            revision: "unrecorded".to_owned(),
            ..configuration()
        };
        assert!(matches!(
            bind(missing).await,
            Err(PublishError::MissingConfiguration)
        ));
        assert!(matches!(
            adapter.catch_up().await.unwrap_err(),
            event_sorcery::projection_processor::CatchUpError::Load(
                PublishError::IncompatibleConfiguration
            )
        ));
        sqlx::query("UPDATE public.projection_registry SET configuration_revision = 'initial'")
            .execute(&pool)
            .await
            .unwrap();
        assert_eq!(
            load_checkpoint(&pool, ID, TOKEN).await.unwrap().as_ref(),
            Some(&stored)
        );
        let stored = load_checkpoint(&pool, ID, TOKEN).await.unwrap().unwrap();
        assert_eq!(
            stored,
            SavedCheckpoint {
                version: i64::try_from(saved.version.0.get()).unwrap(),
                generation: saved.state.generation,
                position: saved.state.checkpoint,
                payload: saved.state.payload,
            }
        );
    }

    struct EmptyFeed(FeedGeneration);

    impl event_sorcery::CommittedEventReader for EmptyFeed {
        type Error = event_sorcery::Never;

        fn committed_head(
            &self,
        ) -> impl Future<
            Output = Result<
                event_sorcery::CommittedHead,
                event_sorcery::CommittedReadError<Self::Error>,
            >,
        > {
            std::future::ready(Ok(event_sorcery::CommittedHead::Empty {
                generation: self.0,
            }))
        }

        fn read_committed(
            &self,
            _: Option<CommittedPosition>,
            _: CommittedPosition,
            _: std::num::NonZeroUsize,
        ) -> impl Future<
            Output = Result<
                Vec<event_sorcery::CommittedEventRef>,
                event_sorcery::CommittedReadError<Self::Error>,
            >,
        > {
            std::future::ready(Err(event_sorcery::CommittedReadError::InvalidRange))
        }

        fn load_committed(
            &self,
            _: &event_sorcery::CommittedEventRef,
        ) -> impl Future<
            Output = Result<
                cqrs_es::persist::SerializedEvent,
                event_sorcery::CommittedReadError<Self::Error>,
            >,
        > {
            std::future::ready(Err(event_sorcery::CommittedReadError::InvalidRange))
        }
    }

    struct Totals;

    impl event_sorcery::Dependent for Totals {
        type Dependencies = event_sorcery::Nil;
    }

    impl event_sorcery::Projection for Totals {
        type Payload = u64;
        type Error = event_sorcery::Never;

        fn apply(&self, _payload: &u64, event: event_sorcery::Never) -> Result<u64, Self::Error> {
            match event {}
        }
    }

    #[sqlx::test(migrations = false)]
    async fn bound_adapter_publishes_and_reloads_the_empty_feed_default(pool: PgPool) {
        provision(&pool).await;
        let generation =
            FeedGeneration::from_storage("4647b956-0af1-47fd-89a0-6a17f81e3d4c".parse().unwrap());
        let adapter = super::PostgresProjectionAdapter::bind(
            pool,
            ID,
            event_sorcery::projection_processor::RegistrationToken(TOKEN.parse().unwrap()),
            EmptyFeed(generation),
            Totals,
            event_sorcery::DependencyDecoder::new(vec![]).unwrap(),
            std::num::NonZeroUsize::MIN,
            configuration(),
        )
        .await
        .unwrap();
        assert_eq!(adapter.load().await.unwrap(), None);
        let row = adapter.catch_up().await.unwrap();
        assert_eq!(row.version.0.get(), 1);
        assert_eq!(row.state.generation, generation);
        assert_eq!(row.state.checkpoint, None);
        assert_eq!(row.state.payload, json!(0));
        assert_eq!(adapter.load().await.unwrap(), Some(row.clone()));
        assert_eq!(adapter.catch_up().await.unwrap(), row);
    }

    #[sqlx::test(migrations = false)]
    async fn reload_advances_checkpoint_and_rejects_stale_writers(pool: PgPool) {
        provision(&pool).await;
        let uuid = "4647b956-0af1-47fd-89a0-6a17f81e3d4c".parse().unwrap();
        let first = FirstCheckpoint {
            generation: FeedGeneration::from_storage(uuid),
            position: Some(CommittedPosition::from_storage(uuid, 2).unwrap()),
            payload: json!({"total": 3}),
        };
        let next = FirstCheckpoint {
            generation: first.generation,
            position: Some(CommittedPosition::from_storage(uuid, 9).unwrap()),
            payload: json!({"total": 8}),
        };
        assert_eq!(load_checkpoint(&pool, ID, TOKEN).await.unwrap(), None);
        publish_first(&pool, ID, TOKEN, &first).await.unwrap();
        let observed = load_checkpoint(&pool, ID, TOKEN).await.unwrap().unwrap();
        assert_eq!(
            observed,
            SavedCheckpoint {
                version: 1,
                generation: first.generation,
                position: first.position,
                payload: json!({"total": 3})
            }
        );
        assert_eq!(
            advance_checkpoint(&pool, ID, TOKEN, observed.version, &next)
                .await
                .unwrap(),
            2
        );
        let error = advance_checkpoint(&pool, ID, TOKEN, observed.version, &first)
            .await
            .unwrap_err();
        assert!(matches!(error, PublishError::Conflict));
        let regression = advance_checkpoint(&pool, ID, TOKEN, 2, &first)
            .await
            .unwrap_err();
        assert!(matches!(regression, PublishError::RegressedCheckpoint));
        assert_eq!(
            load_checkpoint(&pool, ID, TOKEN).await.unwrap(),
            Some(SavedCheckpoint {
                version: 2,
                generation: next.generation,
                position: next.position,
                payload: json!({"total": 8})
            })
        );
    }

    #[sqlx::test(migrations = false)]
    async fn advancing_an_exhausted_version_preserves_the_saved_page(pool: PgPool) {
        provision(&pool).await;
        let uuid = "4647b956-0af1-47fd-89a0-6a17f81e3d4c".parse().unwrap();
        let generation = FeedGeneration::from_storage(uuid);
        let original_position = CommittedPosition::from_storage(uuid, 2).unwrap();
        let initial = FirstCheckpoint {
            generation,
            position: Some(original_position),
            payload: json!({"total": 3}),
        };
        publish_first(&pool, ID, TOKEN, &initial).await.unwrap();
        // Seed the last representable version without replaying earlier writes.
        sqlx::query(
            "UPDATE public.totals_projection SET write_version = $2 WHERE projection_id = $1",
        )
        .bind(ID)
        .bind(i64::MAX)
        .execute(&pool)
        .await
        .unwrap();
        let observed = load_checkpoint(&pool, ID, TOKEN).await.unwrap().unwrap();
        assert_eq!(observed.version, i64::MAX);

        let next = FirstCheckpoint {
            generation,
            position: Some(CommittedPosition::from_storage(uuid, 9).unwrap()),
            payload: json!({"total": 8}),
        };
        let error = advance_checkpoint(&pool, ID, TOKEN, observed.version, &next)
            .await
            .unwrap_err();
        assert!(matches!(error, PublishError::VersionExhausted));
        assert_eq!(
            load_checkpoint(&pool, ID, TOKEN).await.unwrap(),
            Some(SavedCheckpoint {
                version: i64::MAX,
                generation,
                position: Some(original_position),
                payload: json!({"total": 3}),
            }),
        );
    }

    #[sqlx::test(migrations = false)]
    async fn competing_page_writes_cannot_both_consume_the_same_version(pool: PgPool) {
        provision(&pool).await;
        let uuid = "4647b956-0af1-47fd-89a0-6a17f81e3d4c".parse().unwrap();
        let generation = FeedGeneration::from_storage(uuid);
        let initial = FirstCheckpoint {
            generation,
            position: Some(CommittedPosition::from_storage(uuid, 2).unwrap()),
            payload: json!({"total": 3}),
        };
        publish_first(&pool, ID, TOKEN, &initial).await.unwrap();
        let observed = load_checkpoint(&pool, ID, TOKEN).await.unwrap().unwrap();

        let earlier_position = CommittedPosition::from_storage(uuid, 9).unwrap();
        let later_position = CommittedPosition::from_storage(uuid, 21).unwrap();
        let earlier = FirstCheckpoint {
            generation,
            position: Some(earlier_position),
            payload: json!({"total": 8}),
        };
        let later = FirstCheckpoint {
            generation,
            position: Some(later_position),
            payload: json!({"total": 13}),
        };
        let (earlier_result, later_result) = tokio::join!(
            advance_checkpoint(&pool, ID, TOKEN, observed.version, &earlier),
            advance_checkpoint(&pool, ID, TOKEN, observed.version, &later),
        );
        let (position, payload) = match (earlier_result, later_result) {
            (Ok(2), Err(PublishError::Conflict)) => (earlier_position, json!({"total": 8})),
            (Err(PublishError::Conflict), Ok(2)) => (later_position, json!({"total": 13})),
            other => panic!("expected one version-2 publication and one fence conflict: {other:?}"),
        };
        assert_eq!(
            load_checkpoint(&pool, ID, TOKEN).await.unwrap(),
            Some(SavedCheckpoint {
                version: 2,
                generation,
                position: Some(position),
                payload,
            }),
        );
    }

    #[sqlx::test(migrations = false)]
    async fn rejected_page_write_leaves_the_checkpoint_available_for_retry(pool: PgPool) {
        provision(&pool).await;
        sqlx::query(
            "ALTER TABLE public.totals_projection ADD CONSTRAINT nonnegative_total
             CHECK ((payload->>'total')::bigint >= 0)",
        )
        .execute(&pool)
        .await
        .unwrap();

        let uuid = "4647b956-0af1-47fd-89a0-6a17f81e3d4c".parse().unwrap();
        let first = FirstCheckpoint {
            generation: FeedGeneration::from_storage(uuid),
            position: Some(CommittedPosition::from_storage(uuid, 2).unwrap()),
            payload: json!({"total": 3}),
        };
        publish_first(&pool, ID, TOKEN, &first).await.unwrap();
        let original = load_checkpoint(&pool, ID, TOKEN).await.unwrap().unwrap();
        let rejected = FirstCheckpoint {
            generation: first.generation,
            position: Some(CommittedPosition::from_storage(uuid, 9).unwrap()),
            payload: json!({"total": -1}),
        };
        let error = advance_checkpoint(&pool, ID, TOKEN, original.version, &rejected)
            .await
            .unwrap_err();
        let PublishError::Storage(sqlx::Error::Database(source)) = error else {
            panic!("expected the PostgreSQL check constraint failure, got {error:?}");
        };
        assert_eq!(source.constraint(), Some("nonnegative_total"));
        assert_eq!(
            load_checkpoint(&pool, ID, TOKEN).await.unwrap().as_ref(),
            Some(&original)
        );

        let corrected = FirstCheckpoint {
            payload: json!({"total": 8}),
            ..rejected
        };
        assert_eq!(
            advance_checkpoint(&pool, ID, TOKEN, original.version, &corrected)
                .await
                .unwrap(),
            2
        );
        assert_eq!(
            load_checkpoint(&pool, ID, TOKEN).await.unwrap(),
            Some(SavedCheckpoint {
                version: 2,
                generation: corrected.generation,
                position: corrected.position,
                payload: corrected.payload,
            }),
        );
    }

    #[sqlx::test(migrations = false)]
    async fn competing_first_writes_preserve_the_winners_complete_checkpoint(pool: PgPool) {
        provision(&pool).await;
        let generation_id = "4647b956-0af1-47fd-89a0-6a17f81e3d4c";
        let generation = generation_id.parse().unwrap();
        let first = FirstCheckpoint {
            generation: FeedGeneration::from_storage(generation),
            position: None,
            payload: json!({"total": 0}),
        };
        let second = FirstCheckpoint {
            generation: first.generation,
            position: Some(CommittedPosition::from_storage(generation, 9).unwrap()),
            payload: json!({"total": 42}),
        };
        let wrong_token = publish_first(&pool, ID, ID, &first).await.unwrap_err();
        assert!(matches!(wrong_token, PublishError::Stale));
        let foreign = FirstCheckpoint {
            generation: FeedGeneration::from_storage(
                "c5800eb4-795a-41ce-96bc-8fa5489c7a98".parse().unwrap(),
            ),
            position: second.position,
            payload: json!({"total": -1}),
        };
        let wrong_generation = publish_first(&pool, ID, TOKEN, &foreign).await.unwrap_err();
        assert!(matches!(wrong_generation, PublishError::ForeignCheckpoint));

        let (left, right) = tokio::join!(
            publish_first(&pool, ID, TOKEN, &first),
            publish_first(&pool, ID, TOKEN, &second),
        );
        let (checkpoint, payload) = match (left, right) {
            (Ok(1), Err(PublishError::Conflict)) => (None, first.payload),
            (Err(PublishError::Conflict), Ok(1)) => (
                second
                    .position
                    .map(|position| position.into_storage().unwrap().1),
                second.payload,
            ),
            other => panic!("expected one version-1 publication and one conflict: {other:?}"),
        };
        let rows: Vec<(i64, String, i64, String, Option<i64>, serde_json::Value)> = sqlx::query_as(
            "SELECT schema_version, configuration_revision, write_version,
                    feed_generation::text, checkpoint_position, payload
             FROM public.totals_projection",
        )
        .fetch_all(&pool)
        .await
        .unwrap();
        assert_eq!(
            rows,
            vec![(
                1,
                "initial".to_owned(),
                1,
                generation_id.to_owned(),
                checkpoint,
                payload
            )]
        );
    }
}
