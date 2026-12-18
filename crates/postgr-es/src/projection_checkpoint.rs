//! Load and catch up a registered projection using PostgreSQL checkpoints.
//!
//! # Provisioning
//!
//! As the provisioner, apply [`crate::MIGRATOR`], insert the immutable input record
//! into `public.projection_configuration`, and create the application table:
//!
//! ```sql
//! CREATE TABLE public.totals_projection (
//!     projection_id TEXT PRIMARY KEY,
//!     schema_version BIGINT NOT NULL,
//!     configuration_revision TEXT NOT NULL,
//!     write_version BIGINT NOT NULL,
//!     feed_generation UUID NOT NULL,
//!     checkpoint_position BIGINT,
//!     payload JSONB NOT NULL
//! );
//! ```
//!
//! A null checkpoint position means genesis. Register the table's schema and name,
//! projection ID, fresh token (in canonical ULID text form), schema version, and
//! configuration revision in `public.projection_registry`. Set `retired = false`
//! for an active registration. Deferred triggers must not change checkpoint rows
//! after the adapter validates them before commit.
//!
//! In addition to database connection and committed-feed access, grant the runtime role:
//!
//! ```sql
//! GRANT USAGE ON SCHEMA public TO projection_runtime;
//! GRANT SELECT ON public.projection_registry, public.projection_configuration
//!     TO projection_runtime;
//! GRANT UPDATE (projection_id) ON public.projection_registry TO projection_runtime;
//! GRANT SELECT, INSERT, UPDATE ON public.totals_projection TO projection_runtime;
//! ```
//!
//! PostgreSQL requires column-level `UPDATE` privilege for `SELECT ... FOR SHARE`.
//! The registry trigger prevents that grant from allowing projection renames. Do not
//! grant runtime access to change registration tokens or table routing. A table outside
//! `public` also needs `USAGE` on its own schema.
//!
//! Configuration revisions are immutable, so readers need only `SELECT`. The registry
//! stores a revision key rather than a foreign key. A missing revision after a partial
//! restore fails binding and publication with [`PublishError::MissingConfiguration`].
//!
//! For a reset or replacement, lock the registry row first and commit the new token,
//! binding, and checkpoint reset or replacement in the same transaction. Rebind with
//! the fresh token after commit. Never reuse a token or reset its write-version sequence.

use std::num::{NonZeroU64, NonZeroUsize};

use serde_json::Value;
use sqlx::{AssertSqlSafe, PgConnection, PgPool};
use thiserror::Error;

use event_sorcery::projection_processor::{
    self, Candidate, CatchUpError, CatchUpStorage, DecodeDependencies, ProjectionId, PublishedRow,
    RegistrationToken, RowFence, WriteVersion,
};
use event_sorcery::{
    CommittedEventReader, CommittedPosition, DependencyDecoder, FeedGeneration, HistoryFault,
    Projection,
};

/// Durable configuration the caller expects to recover.
pub struct ProjectionConfiguration {
    /// Registered schema version of the payload and its interpretation.
    pub schema_version: NonZeroU64,
    /// Immutable revision key resolved by the caller.
    pub revision: String,
    /// Expected JSON inputs, checked against the registered durable record.
    pub inputs: Value,
}

/// A recoverable executable definition and its durable identity.
pub struct VersionedDefinition<Model: Projection> {
    /// Schema version supported by this fold and decoder.
    pub schema_version: NonZeroU64,
    /// Durable configuration revision supported by this definition.
    pub revision: &'static str,
    /// Recovers the fold and ordered decoder from verified durable inputs alone.
    /// Do not consult ambient settings, time, or external state.
    pub recover: fn(Value) -> Result<RecoveredDefinition<Model>, PublishError>,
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

impl<Model> PostgresProjectionAdapter<crate::PostgresEventRepository, Model>
where
    Model: Projection,
    Model::Dependencies: DecodeDependencies,
{
    /// Bind a registered projection to the feed and checkpoints in the same database.
    ///
    /// See the [provisioning contract](crate::projection_checkpoint#provisioning)
    /// for the checkpoint table, runtime grants, and atomic replacement procedure.
    /// Expected inputs are matched
    /// using PostgreSQL JSONB equality; recovery receives the stored inputs.
    ///
    /// # Errors
    ///
    /// Refuses invalid registrations, incompatible configuration and unreadable state.
    pub async fn bind_to_store(
        pool: PgPool,
        projection_id: ProjectionId,
        token: RegistrationToken,
        limit: NonZeroUsize,
        configuration: ProjectionConfiguration,
        definition: VersionedDefinition<Model>,
    ) -> Result<Self, PublishError> {
        let VersionedDefinition {
            schema_version,
            revision,
            recover,
        } = definition;
        if configuration.schema_version != schema_version || configuration.revision != revision {
            return Err(PublishError::IncompatibleConfiguration);
        }
        let reader = crate::PostgresEventRepository { pool: pool.clone() };
        Self::bind(
            pool,
            projection_id,
            token,
            reader,
            limit,
            configuration,
            recover,
        )
        .await
    }
}

impl<Reader, Model> PostgresProjectionAdapter<Reader, Model>
where
    Reader: CommittedEventReader + Sync,
    Model: Projection,
    Model::Dependencies: DecodeDependencies,
{
    /// Bind an existing registration and recover its executable definition.
    ///
    /// Apply [`crate::MIGRATOR`], record immutable inputs in `projection_configuration`,
    /// and register the qualified application table in `projection_registry` before binding.
    /// Use a fresh token when replacing an instance or its persisted state. Do not
    /// reuse a token or write version after a reset. Grant runtime access to the registry,
    /// configuration, and application checkpoint table separately from feed provisioning.
    ///
    /// The noncapturing constructor must derive the model and ordered decoder
    /// from the verified durable inputs, not ambient settings. The reader must
    /// refer to the same event store as `pool`.
    ///
    /// # Errors
    ///
    /// Rejects invalid registration, incompatible or missing inputs, invalid
    /// saved state, and construction failures before replay or publication.
    async fn bind(
        pool: PgPool,
        projection_id: ProjectionId,
        token: RegistrationToken,
        reader: Reader,
        limit: NonZeroUsize,
        configuration: ProjectionConfiguration,
        recover: fn(Value) -> Result<RecoveredDefinition<Model>, PublishError>,
    ) -> Result<Self, PublishError> {
        let store = CheckpointStore {
            pool,
            projection_id,
            configuration,
        };
        let (inputs, row) = store
            .load_verified(token, ConfigurationRead::Recover)
            .await?;
        let inputs = inputs.ok_or(PublishError::MissingConfiguration)?;
        if let Some(row) = row {
            serde_json::from_value::<Model::Payload>(row.state.payload)
                .map_err(PublishError::SavedPayload)?;
        }
        let RecoveredDefinition { model, decoder } = recover(inputs)?;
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
    ///
    /// Earlier confirmed pages remain durable if a later publication fails. If commit
    /// is unacknowledged or the future is dropped during commit, reread durable state
    /// before retrying. A matching row does not identify the attempt that wrote it.
    pub async fn catch_up(
        &self,
    ) -> Result<PublishedRow, CatchUpError<Reader::Error, PublishError, Model::Error>>
    where
        Model::Payload: PartialEq,
    {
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

/// Executable projection and decoder built together from durable inputs.
pub struct RecoveredDefinition<Model: Projection> {
    /// Deterministic fold for the registered definition.
    pub model: Model,
    /// Dependency decoder with the ordered upcasters for this definition.
    pub decoder: DependencyDecoder<Model::Dependencies>,
}

struct CheckpointStore {
    pool: PgPool,
    projection_id: ProjectionId,
    configuration: ProjectionConfiguration,
}

enum ConfigurationRead {
    Recover,
    Verify,
}

impl CheckpointStore {
    async fn load_verified(
        &self,
        token: RegistrationToken,
        read: ConfigurationRead,
    ) -> Result<(Option<Value>, Option<PublishedRow>), PublishError> {
        let mut transaction = self.pool.begin().await?;
        let binding = lock_registration(&mut transaction, self.projection_id).await?;
        let table = binding.qualified_table(token)?;
        let inputs = binding
            .check_configuration(&mut transaction, &self.configuration, read)
            .await?;
        let row = read_row(&mut transaction, self.projection_id, &table, &binding).await?;
        transaction.commit().await?;
        let published = row
            .map(|row| -> Result<_, PublishError> {
                Ok(PublishedRow {
                    version: write_version(row.version)?,
                    state: Candidate {
                        generation: row.generation,
                        checkpoint: row.position,
                        payload: row.payload,
                    },
                })
            })
            .transpose()?;
        Ok((inputs, published))
    }
}

impl CatchUpStorage for CheckpointStore {
    type Error = PublishError;

    async fn load(&self, token: RegistrationToken) -> Result<Option<PublishedRow>, PublishError> {
        let (_, row) = self.load_verified(token, ConfigurationRead::Verify).await?;
        Ok(row)
    }

    async fn publish(
        &self,
        token: RegistrationToken,
        fence: RowFence,
        candidate: Candidate,
    ) -> Result<WriteVersion, PublishError> {
        let candidate = CheckpointCandidate {
            generation: candidate.generation,
            position: candidate.checkpoint,
            payload: candidate.payload,
        };
        let version = match fence {
            RowFence::Absent => {
                publish_first(
                    &self.pool,
                    self.projection_id,
                    token,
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
                    self.projection_id,
                    token,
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

struct CheckpointCandidate {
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
    /// The registered inputs could not be decoded for the executable definition.
    #[error("cannot decode durable projection configuration inputs")]
    ConfigurationInputs(#[source] serde_json::Error),
    /// The registered definition's dependency decoder could not be constructed.
    #[error("cannot construct the registered projection decoder")]
    ConfigurationDecoder(#[from] event_sorcery::DependencyDecoderConfigError),
    /// The candidate has a different generation from its cursor or the saved row.
    #[error("checkpoint belongs to a different feed generation")]
    ForeignCheckpoint,
    /// The cursor cannot be represented in persisted storage.
    #[error("checkpoint cannot be persisted")]
    Position(#[from] HistoryFault),
    /// The saved payload cannot be read by the registered projection.
    #[error("cannot decode saved projection payload")]
    SavedPayload(#[source] serde_json::Error),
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
    /// The stored JSON would reload differently from the submitted candidate.
    #[error("projection checkpoint storage changed the candidate payload")]
    StoredPayloadMismatch,
    /// A storage failure other than an uncertain publication commit.
    #[error("cannot access projection checkpoint")]
    Storage(#[from] sqlx::Error),
    /// Commit acknowledgement was not confirmed; start over from a durable read.
    #[error("could not confirm projection checkpoint commit; reread durable state before retry")]
    UnknownCommit(#[from] crate::UnknownCommitOutcome),
}

async fn publish_first(
    pool: &PgPool,
    projection_id: ProjectionId,
    token: RegistrationToken,
    candidate: &CheckpointCandidate,
    configuration: &ProjectionConfiguration,
) -> Result<i64, PublishError> {
    let mut transaction = pool.begin().await?;
    let binding = lock_registration(&mut transaction, projection_id).await?;
    let table = binding.qualified_table(token)?;
    binding
        .check_configuration(&mut transaction, configuration, ConfigurationRead::Verify)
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
        .bind(projection_id.to_string())
        .bind(binding.schema_version)
        .bind(&binding.configuration_revision)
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
    verify_stored_checkpoint(
        &mut transaction,
        projection_id,
        &table,
        &binding,
        1,
        candidate,
    )
    .await?;
    transaction
        .commit()
        .await
        .map_err(classify_publication_commit)?;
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
        read: ConfigurationRead,
    ) -> Result<Option<Value>, PublishError> {
        if u64::try_from(self.schema_version) != Ok(expected.schema_version.get())
            || self.configuration_revision != expected.revision
        {
            return Err(PublishError::IncompatibleConfiguration);
        }
        let (inputs, matches): (Option<Value>, bool) = sqlx::query_as(
            "SELECT CASE WHEN $3 AND inputs = $2::jsonb THEN inputs END,
                    inputs = $2::jsonb
             FROM public.projection_configuration WHERE revision = $1",
        )
        .bind(&self.configuration_revision)
        .bind(&expected.inputs)
        .bind(matches!(read, ConfigurationRead::Recover))
        .fetch_optional(connection)
        .await?
        .ok_or(PublishError::MissingConfiguration)?;
        if !matches {
            return Err(PublishError::IncompatibleConfiguration);
        }
        Ok(inputs)
    }

    fn qualified_table(&self, expected_token: RegistrationToken) -> Result<String, PublishError> {
        if self.retired {
            return Err(PublishError::Retired);
        }
        let RegistrationToken(expected_token) = expected_token;
        if self.token != expected_token.to_string() {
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
    projection_id: ProjectionId,
    token: &str,
) -> Result<Option<SavedCheckpoint>, PublishError> {
    let mut transaction = pool.begin().await?;
    let binding = lock_registration(&mut transaction, projection_id).await?;
    let table = binding.qualified_table(RegistrationToken(token.parse().unwrap()))?;
    let row = read_row(&mut transaction, projection_id, &table, &binding).await?;
    transaction.commit().await?;
    Ok(row)
}

async fn advance_checkpoint(
    pool: &PgPool,
    projection_id: ProjectionId,
    token: RegistrationToken,
    observed_version: i64,
    candidate: &CheckpointCandidate,
    configuration: &ProjectionConfiguration,
) -> Result<i64, PublishError> {
    let mut transaction = pool.begin().await?;
    let binding = lock_registration(&mut transaction, projection_id).await?;
    let table = binding.qualified_table(token)?;
    binding
        .check_configuration(&mut transaction, configuration, ConfigurationRead::Verify)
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
        .bind(projection_id.to_string())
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
    verify_stored_checkpoint(
        &mut transaction,
        projection_id,
        &table,
        &binding,
        version,
        candidate,
    )
    .await?;
    transaction
        .commit()
        .await
        .map_err(classify_publication_commit)?;
    Ok(version)
}

async fn verify_stored_checkpoint(
    transaction: &mut PgConnection,
    projection_id: ProjectionId,
    table: &str,
    binding: &Registration,
    version: i64,
    candidate: &CheckpointCandidate,
) -> Result<(), PublishError> {
    let stored = read_row(transaction, projection_id, table, binding)
        .await?
        .ok_or(PublishError::IncompatibleRow)?;
    if stored.version != version
        || stored.generation != candidate.generation
        || stored.position != candidate.position
    {
        return Err(PublishError::IncompatibleRow);
    }
    if stored.payload != candidate.payload {
        return Err(PublishError::StoredPayloadMismatch);
    }
    Ok(())
}

fn classify_publication_commit(error: sqlx::Error) -> PublishError {
    match crate::UnknownCommitOutcome::classify(error) {
        Ok(rejection) => PublishError::Storage(rejection),
        Err(unknown) => PublishError::UnknownCommit(unknown),
    }
}

async fn lock_registration(
    connection: &mut PgConnection,
    projection_id: ProjectionId,
) -> Result<Registration, PublishError> {
    sqlx::query_as(
        "SELECT token, retired, table_schema, table_name, schema_version, configuration_revision
         FROM public.projection_registry WHERE projection_id = $1 FOR SHARE",
    )
    .bind(projection_id.to_string())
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
    projection_id: ProjectionId,
    table: &str,
    binding: &Registration,
) -> Result<Option<SavedCheckpoint>, PublishError> {
    let statement = format!(
        "SELECT schema_version, configuration_revision, write_version,
                to_jsonb(feed_generation) AS generation, checkpoint_position, payload
         FROM {table} WHERE projection_id = $1",
    );
    let row: Option<StoredRow> = sqlx::query_as(AssertSqlSafe(statement))
        .bind(projection_id.to_string())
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

fn storage_position(candidate: &CheckpointCandidate) -> Result<Option<i64>, PublishError> {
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
    use cqrs_es::persist::{EventUpcaster, SerializedEvent};
    use serde_json::{Value, json};
    use sqlx::PgPool;

    use event_sorcery::projection_processor::{CatchUpError, ProjectionId, RegistrationToken};
    use event_sorcery::{CommittedPosition, FeedGeneration};

    use super::{CheckpointCandidate, PublishError, SavedCheckpoint, load_checkpoint};

    async fn publish_first(
        pool: &PgPool,
        id: ProjectionId,
        token: &str,
        candidate: &CheckpointCandidate,
    ) -> Result<i64, PublishError> {
        super::publish_first(
            pool,
            id,
            RegistrationToken(token.parse().unwrap()),
            candidate,
            &configuration(),
        )
        .await
    }

    async fn advance_checkpoint(
        pool: &PgPool,
        id: ProjectionId,
        token: &str,
        version: i64,
        candidate: &CheckpointCandidate,
    ) -> Result<i64, PublishError> {
        super::advance_checkpoint(
            pool,
            id,
            RegistrationToken(token.parse().unwrap()),
            version,
            candidate,
            &configuration(),
        )
        .await
    }

    const ID: &str = "01ARZ3NDEKTSV4RRFFQ69G5FAV";
    const TOKEN: &str = "01ARZ3NDEKTSV4RRFFQ69G5FAW";

    fn projection_id() -> ProjectionId {
        ID.parse().unwrap()
    }

    fn configuration() -> super::ProjectionConfiguration {
        super::ProjectionConfiguration {
            schema_version: std::num::NonZeroU64::MIN,
            revision: "initial".to_owned(),
            inputs: json!({"multiplier": 2}),
        }
    }

    #[sqlx::test(migrations = false)]
    async fn publication_refuses_payloads_that_jsonb_would_change(pool: PgPool) {
        provision(&pool).await;
        let uuid = "4647b956-0af1-47fd-89a0-6a17f81e3d4c".parse().unwrap();
        let generation = FeedGeneration::from_storage(uuid);
        let normalized = CheckpointCandidate {
            generation,
            position: Some(CommittedPosition::from_storage(uuid, 9).unwrap()),
            payload: json!({"amount": 1e17_f64}),
        };
        let first_failure = publish_first(&pool, projection_id(), TOKEN, &normalized).await;
        assert!(
            matches!(&first_failure, Err(PublishError::StoredPayloadMismatch)),
            "unexpected first publication: {first_failure:?}"
        );
        assert_eq!(
            load_checkpoint(&pool, projection_id(), TOKEN)
                .await
                .unwrap()
                .map(|row| row.version),
            None
        );

        let initial = CheckpointCandidate {
            generation,
            position: None,
            payload: json!({"amount": 7}),
        };
        assert_eq!(
            publish_first(&pool, projection_id(), TOKEN, &initial)
                .await
                .unwrap(),
            1
        );
        let advance_failure =
            advance_checkpoint(&pool, projection_id(), TOKEN, 1, &normalized).await;
        assert!(
            matches!(&advance_failure, Err(PublishError::StoredPayloadMismatch)),
            "unexpected advance: {advance_failure:?}"
        );
        let durable = load_checkpoint(&pool, projection_id(), TOKEN)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            (
                durable.version,
                durable.generation,
                durable.position,
                durable.payload
            ),
            (1, generation, None, json!({"amount": 7}))
        );
    }

    #[sqlx::test(migrations = false)]
    async fn publication_rolls_back_when_storage_rewrites_checkpoint_metadata(pool: PgPool) {
        provision(&pool).await;
        let uuid = "4647b956-0af1-47fd-89a0-6a17f81e3d4c".parse().unwrap();
        let generation = FeedGeneration::from_storage(uuid);
        let candidate = CheckpointCandidate {
            generation,
            position: Some(CommittedPosition::from_storage(uuid, 9).unwrap()),
            payload: json!({"total": 8}),
        };
        sqlx::raw_sql(
            "CREATE FUNCTION rewrite_checkpoint() RETURNS trigger LANGUAGE plpgsql AS $$
             BEGIN
                 IF TG_OP = 'INSERT' THEN
                     NEW.checkpoint_position := NULL;
                 ELSE
                     IF NEW.payload = '{\"total\": 9}'::jsonb THEN
                         NEW.feed_generation := '98399a18-d753-4365-b41a-d36eacea4756';
                     ELSE
                         NEW.write_version := OLD.write_version;
                     END IF;
                 END IF;
                 RETURN NEW;
             END;
             $$;
             CREATE TRIGGER rewrite_checkpoint BEFORE INSERT OR UPDATE
                 ON public.totals_projection FOR EACH ROW EXECUTE FUNCTION rewrite_checkpoint();",
        )
        .execute(&pool)
        .await
        .unwrap();

        let first = publish_first(&pool, projection_id(), TOKEN, &candidate).await;
        assert!(
            matches!(first, Err(PublishError::IncompatibleRow)),
            "{first:?}"
        );
        assert_eq!(
            load_checkpoint(&pool, projection_id(), TOKEN)
                .await
                .unwrap(),
            None
        );

        let initial = CheckpointCandidate {
            generation,
            position: None,
            payload: json!({"total": 3}),
        };
        assert_eq!(
            publish_first(&pool, projection_id(), TOKEN, &initial)
                .await
                .unwrap(),
            1
        );
        let rewritten_generation = CheckpointCandidate {
            position: None,
            payload: json!({"total": 9}),
            ..candidate
        };
        for (field, candidate) in [("version", candidate), ("generation", rewritten_generation)] {
            let advance = advance_checkpoint(&pool, projection_id(), TOKEN, 1, &candidate).await;
            assert!(
                matches!(advance, Err(PublishError::IncompatibleRow)),
                "rewritten {field}: {advance:?}"
            );
            assert_eq!(
                load_checkpoint(&pool, projection_id(), TOKEN)
                    .await
                    .unwrap(),
                Some(SavedCheckpoint {
                    version: 1,
                    generation,
                    position: None,
                    payload: initial.payload.clone(),
                }),
            );
        }
    }

    #[sqlx::test(migrations = false)]
    async fn deferred_rejection_leaves_publication_uncommitted(pool: PgPool) {
        provision(&pool).await;
        sqlx::raw_sql(
            "CREATE FUNCTION reject_total_at_commit() RETURNS trigger LANGUAGE plpgsql AS $$
             BEGIN
                 IF NEW.payload = '{\"total\": -1}'::jsonb THEN
                     RAISE EXCEPTION 'rejected total' USING ERRCODE = '23514',
                         CONSTRAINT = 'accepted_checkpoint_total';
                 END IF;
                 RETURN NULL;
             END;
             $$;
             CREATE CONSTRAINT TRIGGER accepted_checkpoint_total
                 AFTER INSERT OR UPDATE ON public.totals_projection
                 DEFERRABLE INITIALLY DEFERRED FOR EACH ROW
                 EXECUTE FUNCTION reject_total_at_commit();",
        )
        .execute(&pool)
        .await
        .unwrap();
        let uuid = "4647b956-0af1-47fd-89a0-6a17f81e3d4c".parse().unwrap();
        let generation = FeedGeneration::from_storage(uuid);
        let rejected = CheckpointCandidate {
            generation,
            position: Some(CommittedPosition::from_storage(uuid, 9).unwrap()),
            payload: json!({"total": -1}),
        };
        let first = publish_first(&pool, projection_id(), TOKEN, &rejected)
            .await
            .unwrap_err();
        assert!(matches!(
            first,
            PublishError::Storage(sqlx::Error::Database(source))
                if source.constraint() == Some("accepted_checkpoint_total")
        ));
        assert_eq!(
            load_checkpoint(&pool, projection_id(), TOKEN)
                .await
                .unwrap(),
            None
        );

        let initial = CheckpointCandidate {
            generation,
            position: None,
            payload: json!({"total": 3}),
        };
        assert_eq!(
            publish_first(&pool, projection_id(), TOKEN, &initial)
                .await
                .unwrap(),
            1
        );
        let advance = advance_checkpoint(&pool, projection_id(), TOKEN, 1, &rejected)
            .await
            .unwrap_err();
        assert!(matches!(
            advance,
            PublishError::Storage(sqlx::Error::Database(source))
                if source.constraint() == Some("accepted_checkpoint_total")
        ));
        assert_eq!(
            load_checkpoint(&pool, projection_id(), TOKEN)
                .await
                .unwrap(),
            Some(SavedCheckpoint {
                version: 1,
                generation,
                position: None,
                payload: initial.payload
            }),
        );
    }

    #[sqlx::test(migrations = false)]
    async fn configuration_uses_jsonb_numeric_equality(pool: PgPool) {
        provision(&pool).await;
        let expected = super::ProjectionConfiguration {
            inputs: json!({"multiplier": 2.0}),
            ..configuration()
        };
        let store = super::CheckpointStore {
            pool,
            projection_id: projection_id(),
            configuration: expected,
        };
        let token = RegistrationToken(TOKEN.parse().unwrap());
        let (inputs, _) = store
            .load_verified(token, super::ConfigurationRead::Recover)
            .await
            .unwrap();
        assert_eq!(inputs, Some(json!({"multiplier": 2})));
        let different = super::CheckpointStore {
            configuration: super::ProjectionConfiguration {
                inputs: json!({"multiplier": 3.0}),
                ..store.configuration
            },
            ..store
        };
        assert!(matches!(
            different
                .load_verified(token, super::ConfigurationRead::Verify)
                .await,
            Err(PublishError::IncompatibleConfiguration)
        ));
    }

    #[sqlx::test(migrations = false)]
    async fn mismatched_large_durable_number_returns_configuration_error(pool: PgPool) {
        provision(&pool).await;
        sqlx::raw_sql(
            "INSERT INTO public.projection_configuration (revision, inputs)
             VALUES ('large', '{\"multiplier\": 1e400}'::jsonb);
             UPDATE public.projection_registry SET configuration_revision = 'large';",
        )
        .execute(&pool)
        .await
        .unwrap();
        let store = super::CheckpointStore {
            pool,
            projection_id: projection_id(),
            configuration: super::ProjectionConfiguration {
                revision: "large".to_owned(),
                ..configuration()
            },
        };
        let token = RegistrationToken(TOKEN.parse().unwrap());
        for mode in [
            super::ConfigurationRead::Verify,
            super::ConfigurationRead::Recover,
        ] {
            let result = store.load_verified(token, mode).await;
            assert!(
                matches!(result, Err(PublishError::IncompatibleConfiguration)),
                "{result:?}"
            );
        }
    }

    #[sqlx::test(migrations = false)]
    async fn registration_rejects_missing_retired_and_invalid_routes(pool: PgPool) {
        provision(&pool).await;
        assert!(matches!(
            load_checkpoint(&pool, ProjectionId::new(), TOKEN).await,
            Err(PublishError::Missing)
        ));
        sqlx::query("UPDATE public.projection_registry SET retired = true")
            .execute(&pool)
            .await
            .unwrap();
        assert!(matches!(
            load_checkpoint(&pool, projection_id(), TOKEN).await,
            Err(PublishError::Retired)
        ));
        for (schema, table) in [
            ("public", "bad"),
            ("a".repeat(64).as_str(), "totals_projection"),
        ] {
            sqlx::query("UPDATE public.projection_registry SET retired = false, table_schema = $1, table_name = $2")
                .bind(schema).bind(table).execute(&pool).await.unwrap();
            assert!(matches!(
                load_checkpoint(&pool, projection_id(), TOKEN).await,
                Err(PublishError::InvalidRegistration)
            ));
        }
    }

    #[sqlx::test(migrations = false)]
    async fn documented_runtime_grants_allow_checkpoint_publication(pool: PgPool) {
        provision(&pool).await;
        let generation = "4647b956-0af1-47fd-89a0-6a17f81e3d4c";
        for statement in [
            "INSERT INTO public.committed_feed_lifecycle (generation) VALUES ($1::text::uuid)",
            "INSERT INTO public.committed_feed_anchor (generation) VALUES ($1::text::uuid)",
        ] {
            sqlx::query(statement)
                .bind(generation)
                .execute(&pool)
                .await
                .unwrap();
        }
        sqlx::raw_sql(
            "GRANT USAGE ON SCHEMA public TO event_sorcery_feed_test;
             GRANT SELECT ON public.committed_feed_lifecycle, public.committed_feed_anchor,
                 public.committed_events TO event_sorcery_feed_test;
             GRANT SELECT ON public.projection_registry, public.projection_configuration
                 TO event_sorcery_feed_test;
             GRANT UPDATE (projection_id) ON public.projection_registry TO event_sorcery_feed_test;
             GRANT SELECT, INSERT, UPDATE ON public.totals_projection TO event_sorcery_feed_test;",
        )
        .execute(&pool)
        .await
        .unwrap();
        let runtime_options = pool
            .connect_options()
            .as_ref()
            .clone()
            .username("event_sorcery_feed_test");
        let runtime_pool = PgPool::connect_with(runtime_options).await.unwrap();
        let rename = sqlx::query("UPDATE public.projection_registry SET projection_id = 'renamed'")
            .execute(&runtime_pool)
            .await
            .unwrap_err();
        assert_eq!(
            rename.as_database_error().unwrap().code().as_deref(),
            Some("23514")
        );
        let adapter = super::PostgresProjectionAdapter::bind_to_store(
            runtime_pool,
            projection_id(),
            RegistrationToken(TOKEN.parse().unwrap()),
            std::num::NonZeroUsize::MIN,
            configuration(),
            super::VersionedDefinition {
                schema_version: std::num::NonZeroU64::MIN,
                revision: "initial",
                recover: |_| recover_without_upcasters(Totals),
            },
        )
        .await
        .unwrap();
        assert_eq!(adapter.load().await.unwrap(), None);
        let published = adapter.catch_up().await.unwrap();
        assert_eq!(published.version.0.get(), 1);
        assert_eq!(
            published.state.generation,
            FeedGeneration::from_storage(generation.parse().unwrap())
        );
        assert_eq!(published.state.checkpoint, None);
        assert_eq!(published.state.payload, json!(0));
        assert_eq!(adapter.load().await.unwrap(), Some(published));
    }

    async fn provision(pool: &PgPool) {
        crate::MIGRATOR.run(pool).await.unwrap();
        sqlx::raw_sql(
            "INSERT INTO public.projection_configuration VALUES ('initial', '{\"multiplier\": 2}');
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

    fn recover_without_upcasters<Model: event_sorcery::Projection>(
        model: Model,
    ) -> Result<super::RecoveredDefinition<Model>, PublishError>
    where
        Model::Dependencies: event_sorcery::projection_processor::DecodeDependencies,
    {
        let decoder = event_sorcery::DependencyDecoder::new(vec![])?;
        Ok(super::RecoveredDefinition { model, decoder })
    }

    #[derive(serde::Deserialize)]
    struct WeightedNotesInputs {
        multiplier: u64,
        legacy_prefix: String,
    }

    struct LegacyNoteUpcaster {
        prefix: String,
    }

    impl EventUpcaster for LegacyNoteUpcaster {
        fn can_upcast(&self, event_type: &str, event_version: &str) -> bool {
            event_type == "NoteWritten" && event_version == "0"
        }

        fn upcast(&self, mut event: SerializedEvent) -> SerializedEvent {
            if let Some(text) = event.payload["legacy_text"].as_str() {
                event.payload = json!({"Written": {"text": format!("{}{text}", self.prefix)}});
                event.event_version = "1".to_owned();
            }
            event
        }
    }

    fn recover_weighted_notes(
        inputs: Value,
    ) -> Result<super::RecoveredDefinition<WeightedNotes>, PublishError> {
        let WeightedNotesInputs {
            multiplier,
            legacy_prefix,
        } = serde_json::from_value(inputs).map_err(PublishError::ConfigurationInputs)?;
        let decoder = event_sorcery::DependencyDecoder::new(vec![
            event_sorcery::ScopedUpcaster::for_entity::<crate::backend::tests::Note<1>>(
                LegacyNoteUpcaster {
                    prefix: legacy_prefix,
                },
            ),
        ])?;
        Ok(super::RecoveredDefinition {
            model: WeightedNotes { multiplier },
            decoder,
        })
    }

    struct WeightedNotes {
        multiplier: u64,
    }

    impl event_sorcery::Dependent for WeightedNotes {
        type Dependencies = event_sorcery::deps![crate::backend::tests::Note<1>];
    }

    impl event_sorcery::Projection for WeightedNotes {
        type Payload = u64;
        type Error = std::num::TryFromIntError;

        fn apply(
            &self,
            payload: u64,
            event: <Self::Dependencies as event_sorcery::EntityList>::Event,
        ) -> Result<u64, Self::Error> {
            use crate::backend::tests::NoteEvent::Written;
            use event_sorcery::OneOf::{Here, There};

            let text = match event {
                Here((_, Written { text })) => text,
                There(never) => match never {},
            };
            let length = u64::try_from(text.len())?;
            (u128::from(payload) + u128::from(length) * u128::from(self.multiplier)).try_into()
        }
    }

    #[sqlx::test(migrations = false)]
    async fn restarted_fold_and_decoder_use_verified_durable_inputs(pool: PgPool) {
        provision(&pool).await;
        let definition = || super::ProjectionConfiguration {
            revision: "weighted-notes".to_owned(),
            inputs: json!({"multiplier": 2, "legacy_prefix": "restored:"}),
            ..configuration()
        };
        let registered = definition();
        sqlx::query(
            "INSERT INTO public.projection_configuration (revision, inputs) VALUES ($1, $2)",
        )
        .bind(&registered.revision)
        .bind(&registered.inputs)
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(
            "UPDATE public.projection_registry SET configuration_revision = $1
             WHERE projection_id = $2",
        )
        .bind(&registered.revision)
        .bind(ID)
        .execute(&pool)
        .await
        .unwrap();
        let store = event_sorcery::StoreBuilder::<crate::backend::tests::Note<1>, _>::with_backend(
            crate::PostgresBackend { pool: pool.clone() },
        )
        .build()
        .await
        .unwrap();
        let generation = "4647b956-0af1-47fd-89a0-6a17f81e3d4c";
        sqlx::raw_sql(
            "INSERT INTO committed_feed_lifecycle (generation)
                 VALUES ('4647b956-0af1-47fd-89a0-6a17f81e3d4c');
             INSERT INTO committed_feed_anchor (generation)
                 SELECT generation FROM committed_feed_lifecycle;",
        )
        .execute(&pool)
        .await
        .unwrap();
        let bind = |pool, configuration| {
            super::PostgresProjectionAdapter::bind_to_store(
                pool,
                projection_id(),
                RegistrationToken(TOKEN.parse().unwrap()),
                std::num::NonZeroUsize::MIN,
                configuration,
                super::VersionedDefinition {
                    schema_version: std::num::NonZeroU64::MIN,
                    revision: "weighted-notes",
                    recover: recover_weighted_notes,
                },
            )
        };
        let note = "note".to_owned();
        store.send(&note, "first".to_owned()).await.unwrap();
        let adapter = bind(pool.clone(), definition()).await.unwrap();
        let initial = adapter.catch_up().await.unwrap();
        let first = CommittedPosition::from_storage(generation.parse().unwrap(), 1).unwrap();
        assert_eq!(initial.state.payload, json!(10));
        assert_eq!(initial.state.checkpoint, Some(first));
        assert_eq!(initial.version.0.get(), 1);
        drop(adapter);

        store.send(&note, "second".to_owned()).await.unwrap();
        // Preserve the real writer's identity and feed reference, but give this
        // isolated fixture the legacy wire format that predates NoteEvent::Written.
        let legacy = json!({"legacy_text": "x"});
        let replaced = sqlx::query(
            "UPDATE events SET event_version = '0', payload = $1
             WHERE aggregate_type = 'NativeNote' AND aggregate_id = $2 AND sequence = 2",
        )
        .bind(&legacy)
        .bind(&note)
        .execute(&pool)
        .await
        .unwrap();
        assert_eq!(replaced.rows_affected(), 1);

        for inputs in [
            json!({"multiplier": 7, "legacy_prefix": "restored:"}),
            json!({"multiplier": 2, "legacy_prefix": "local:"}),
        ] {
            let incompatible = super::ProjectionConfiguration {
                inputs,
                ..definition()
            };
            assert!(matches!(
                bind(pool.clone(), incompatible).await,
                Err(PublishError::IncompatibleConfiguration)
            ));
        }
        let saved = load_checkpoint(&pool, projection_id(), TOKEN)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            (saved.payload, saved.position, saved.version),
            (json!(10), Some(first), 1)
        );

        let expected = super::ProjectionConfiguration {
            // PostgreSQL compares these numbers as equal, but the recovery
            // callback decodes the stored multiplier as an integer.
            inputs: json!({"multiplier": 2.0, "legacy_prefix": "restored:"}),
            ..definition()
        };
        let reopened = bind(
            pool.clone(),
            super::ProjectionConfiguration {
                inputs: expected.inputs.clone(),
                ..definition()
            },
        )
        .await
        .unwrap();
        assert_eq!(reopened.load().await.unwrap(), Some(initial));
        // Forward the bind, checkpoint, page and envelope reads. Drop only the
        // successful COMMIT response for the checkpoint update.
        let outcome =
            crate::committed_feed::tests::without_commit_response(&pool, 4, async |relay| {
                bind(relay, expected).await.unwrap().catch_up().await
            })
            .await;
        assert!(matches!(
            outcome.unwrap_err(),
            CatchUpError::Publish(PublishError::UnknownCommit(_))
        ));
        let observer = bind(pool.clone(), definition()).await.unwrap();
        let resumed = observer.load().await.unwrap().unwrap();
        assert_eq!(reopened.catch_up().await.unwrap(), resumed);
        let second = CommittedPosition::from_storage(generation.parse().unwrap(), 2).unwrap();
        // "first" contributes 5 * 2; upcast "restored:x" contributes 10 * 2.
        assert_eq!(resumed.state.payload, json!(30));
        assert_eq!(resumed.state.checkpoint, Some(second));
        assert_eq!(resumed.version.0.get(), 2);
        let saved = load_checkpoint(&pool, projection_id(), TOKEN)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            (saved.payload, saved.position, saved.version),
            (json!(30), Some(second), 2)
        );
    }

    #[sqlx::test(migrations = false)]
    async fn bind_rejects_saved_payload_that_cannot_be_decoded(pool: PgPool) {
        provision(&pool).await;
        let generation =
            FeedGeneration::from_storage("4647b956-0af1-47fd-89a0-6a17f81e3d4c".parse().unwrap());
        publish_first(
            &pool,
            projection_id(),
            TOKEN,
            &CheckpointCandidate {
                generation,
                position: None,
                payload: json!("invalid"),
            },
        )
        .await
        .unwrap();

        let result = super::PostgresProjectionAdapter::bind(
            pool.clone(),
            projection_id(),
            RegistrationToken(TOKEN.parse().unwrap()),
            EmptyFeed(generation),
            std::num::NonZeroUsize::MIN,
            configuration(),
            |_| recover_without_upcasters(Totals),
        )
        .await;
        assert!(matches!(result, Err(PublishError::SavedPayload(source)) if source.is_data()));
        let saved: (Value, i64) = sqlx::query_as(
            "SELECT payload, write_version FROM public.totals_projection WHERE projection_id = $1",
        )
        .bind(ID)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(saved, (json!("invalid"), 1));
    }

    #[sqlx::test(migrations = false)]
    async fn invalid_durable_configuration_keeps_the_published_row(pool: PgPool) {
        provision(&pool).await;
        let generation =
            FeedGeneration::from_storage("4647b956-0af1-47fd-89a0-6a17f81e3d4c".parse().unwrap());
        let bind = |definition| {
            super::PostgresProjectionAdapter::bind(
                pool.clone(),
                projection_id(),
                RegistrationToken(TOKEN.parse().unwrap()),
                EmptyFeed(generation),
                std::num::NonZeroUsize::MIN,
                definition,
                |_| recover_without_upcasters(Totals),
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
        for statement in [
            "UPDATE public.projection_configuration SET inputs = '{}' WHERE revision = 'initial'",
            "DELETE FROM public.projection_configuration WHERE revision = 'initial'",
            "TRUNCATE public.projection_configuration",
        ] {
            let mutation = sqlx::query(sqlx::AssertSqlSafe(statement))
                .execute(&pool)
                .await
                .unwrap_err();
            assert_eq!(
                mutation.as_database_error().unwrap().code().as_deref(),
                Some("23514"),
                "{statement}"
            );
        }
        let durable_inputs: Value = sqlx::query_scalar(
            "SELECT inputs FROM public.projection_configuration WHERE revision = 'initial'",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(durable_inputs, json!({"multiplier": 2}));
        assert_eq!(adapter.load().await.unwrap(), Some(saved.clone()));
        let stored = load_checkpoint(&pool, projection_id(), TOKEN)
            .await
            .unwrap()
            .unwrap();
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
            CatchUpError::Load(PublishError::IncompatibleConfiguration)
        ));
        sqlx::query("UPDATE public.projection_registry SET configuration_revision = 'initial'")
            .execute(&pool)
            .await
            .unwrap();
        assert_eq!(
            load_checkpoint(&pool, projection_id(), TOKEN)
                .await
                .unwrap()
                .as_ref(),
            Some(&stored)
        );
        let stored = load_checkpoint(&pool, projection_id(), TOKEN)
            .await
            .unwrap()
            .unwrap();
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

        fn apply(&self, _payload: u64, event: event_sorcery::Never) -> Result<u64, Self::Error> {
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
            projection_id(),
            RegistrationToken(TOKEN.parse().unwrap()),
            EmptyFeed(generation),
            std::num::NonZeroUsize::MIN,
            configuration(),
            |_| recover_without_upcasters(Totals),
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
    async fn catch_up_rereads_after_disconnect_during_first_publication(pool: PgPool) {
        provision(&pool).await;
        let generation =
            FeedGeneration::from_storage("4647b956-0af1-47fd-89a0-6a17f81e3d4c".parse().unwrap());
        let bind = || {
            super::PostgresProjectionAdapter::bind(
                pool.clone(),
                projection_id(),
                RegistrationToken(TOKEN.parse().unwrap()),
                EmptyFeed(generation),
                std::num::NonZeroUsize::MIN,
                configuration(),
                |_| recover_without_upcasters(Totals),
            )
        };
        let writer = bind().await.unwrap();
        let observer = bind().await.unwrap();
        sqlx::raw_sql(
            "CREATE SEQUENCE first_publication_attempts;
             CREATE FUNCTION disconnect_first_publication() RETURNS trigger LANGUAGE plpgsql AS $$
                 BEGIN
                     PERFORM nextval('first_publication_attempts');
                     PERFORM pg_terminate_backend(pg_backend_pid());
                     RETURN NULL;
                 END;
             $$;
             CREATE CONSTRAINT TRIGGER disconnect_first_publication
                 AFTER INSERT ON public.totals_projection DEFERRABLE INITIALLY DEFERRED
                 FOR EACH ROW EXECUTE FUNCTION disconnect_first_publication();",
        )
        .execute(&pool)
        .await
        .unwrap();

        assert!(matches!(
            writer.catch_up().await.unwrap_err(),
            CatchUpError::Publish(PublishError::UnknownCommit(_))
        ));
        let attempts: (i64, bool) =
            sqlx::query_as("SELECT last_value, is_called FROM first_publication_attempts")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(attempts, (1, true));
        assert_eq!(observer.load().await.unwrap(), None);

        sqlx::query("DROP TRIGGER disconnect_first_publication ON public.totals_projection")
            .execute(&pool)
            .await
            .unwrap();
        let published = bind().await.unwrap().catch_up().await.unwrap();
        assert_eq!(published.version.0.get(), 1);
        assert_eq!(published.state.checkpoint, None);
        assert_eq!(published.state.generation, generation);
        assert_eq!(published.state.payload, json!(0));
        assert_eq!(observer.load().await.unwrap(), Some(published));
    }

    #[sqlx::test(migrations = false)]
    async fn catch_up_rereads_a_committed_first_publication_without_rewriting(pool: PgPool) {
        provision(&pool).await;
        let generation =
            FeedGeneration::from_storage("4647b956-0af1-47fd-89a0-6a17f81e3d4c".parse().unwrap());
        let bind = |pool| {
            super::PostgresProjectionAdapter::bind(
                pool,
                projection_id(),
                RegistrationToken(TOKEN.parse().unwrap()),
                EmptyFeed(generation),
                std::num::NonZeroUsize::MIN,
                configuration(),
                |_| recover_without_upcasters(Totals),
            )
        };
        let observer = bind(pool.clone()).await.unwrap();
        assert_eq!(observer.load().await.unwrap(), None);

        // Allow the bind and catch-up read commits, then drop the first publish response.
        let outcome =
            crate::committed_feed::tests::without_commit_response(&pool, 2, async |relay| {
                bind(relay).await.unwrap().catch_up().await
            })
            .await;
        assert!(matches!(
            outcome.unwrap_err(),
            CatchUpError::Publish(PublishError::UnknownCommit(_))
        ));

        let persisted = observer.load().await.unwrap().unwrap();
        assert_eq!(persisted.version.0.get(), 1);
        assert_eq!(persisted.state.checkpoint, None);
        assert_eq!(persisted.state.generation, generation);
        assert_eq!(persisted.state.payload, json!(0));
        let reopened = bind(pool).await.unwrap();
        assert_eq!(reopened.catch_up().await.unwrap(), persisted);
        assert_eq!(reopened.load().await.unwrap(), Some(persisted));
    }

    #[sqlx::test(migrations = false)]
    async fn real_reader_catches_up_in_bounded_pages_and_resumes_after_reopen(pool: PgPool) {
        crate::MIGRATOR.run(&pool).await.unwrap();
        provision(&pool).await;
        let repository = crate::PostgresEventRepository { pool: pool.clone() };
        let jobs = std::array::from_fn::<_, 3, _>(|_| event_sorcery::JobId::new());
        for job in jobs {
            repository
                .enqueue(event_sorcery::JobSeed::new(job, "fixture", json!({}), 0))
                .await
                .unwrap();
        }

        // Seed reader-only metadata for already persisted events in this isolated fixture.
        let generation = "4647b956-0af1-47fd-89a0-6a17f81e3d4c";
        sqlx::query("INSERT INTO committed_feed_lifecycle (generation) VALUES ($1::text::uuid)")
            .bind(generation)
            .execute(&pool)
            .await
            .unwrap();
        let add_reference = |job: event_sorcery::JobId, position: i64, predecessor: Option<i64>| {
            sqlx::query(
                "INSERT INTO committed_events
                    (generation, position, predecessor, aggregate_type, aggregate_id, sequence)
                 SELECT $1::text::uuid, $2, $3, aggregate_type, aggregate_id, sequence
                 FROM events WHERE aggregate_type = 'job' AND aggregate_id = $4",
            )
            .bind(generation)
            .bind(position)
            .bind(predecessor)
            .bind(job.to_string())
            .execute(&pool)
        };
        assert_eq!(
            add_reference(jobs[0], 2, None)
                .await
                .unwrap()
                .rows_affected(),
            1
        );
        assert_eq!(
            add_reference(jobs[1], 9, Some(2))
                .await
                .unwrap()
                .rows_affected(),
            1
        );
        sqlx::query(
            "INSERT INTO committed_feed_anchor (generation, position) VALUES ($1::text::uuid, 9)",
        )
        .bind(generation)
        .execute(&pool)
        .await
        .unwrap();

        let bind = |revision| {
            super::PostgresProjectionAdapter::bind_to_store(
                pool.clone(),
                projection_id(),
                RegistrationToken(TOKEN.parse().unwrap()),
                std::num::NonZeroUsize::MIN,
                configuration(),
                super::VersionedDefinition {
                    schema_version: std::num::NonZeroU64::MIN,
                    revision,
                    recover: |_| recover_without_upcasters(Totals),
                },
            )
        };
        assert!(matches!(
            bind("replacement").await,
            Err(PublishError::IncompatibleConfiguration)
        ));
        let adapter = bind("initial").await.unwrap();
        assert_eq!(adapter.load().await.unwrap(), None);
        let initial = adapter.catch_up().await.unwrap();
        let uuid = generation.parse().unwrap();
        assert_eq!(initial.version.0.get(), 2);
        assert_eq!(initial.state.generation, FeedGeneration::from_storage(uuid));
        assert_eq!(
            initial.state.checkpoint,
            Some(CommittedPosition::from_storage(uuid, 9).unwrap())
        );
        assert_eq!(initial.state.payload, json!(0));
        drop(adapter);

        assert_eq!(
            add_reference(jobs[2], 21, Some(9))
                .await
                .unwrap()
                .rows_affected(),
            1
        );
        sqlx::query("UPDATE committed_feed_anchor SET position = 21 WHERE singleton")
            .execute(&pool)
            .await
            .unwrap();
        let reopened = bind("initial").await.unwrap();
        assert_eq!(reopened.load().await.unwrap(), Some(initial));
        let resumed = reopened.catch_up().await.unwrap();
        assert_eq!(resumed.version.0.get(), 3);
        assert_eq!(
            resumed.state.checkpoint,
            Some(CommittedPosition::from_storage(uuid, 21).unwrap())
        );
        assert_eq!(resumed.state.payload, json!(0));
        assert_eq!(reopened.catch_up().await.unwrap(), resumed);
        assert_eq!(reopened.load().await.unwrap(), Some(resumed));
    }

    #[sqlx::test(migrations = false)]
    async fn invalid_saved_version_prevents_load_and_advance(pool: PgPool) {
        provision(&pool).await;
        let candidate = CheckpointCandidate {
            generation: FeedGeneration::from_storage(
                "4647b956-0af1-47fd-89a0-6a17f81e3d4c".parse().unwrap(),
            ),
            position: None,
            payload: json!(0),
        };
        let version = publish_first(&pool, projection_id(), TOKEN, &candidate)
            .await
            .unwrap();
        sqlx::query("UPDATE public.totals_projection SET write_version = 0")
            .execute(&pool)
            .await
            .unwrap();
        assert!(matches!(
            load_checkpoint(&pool, projection_id(), TOKEN).await,
            Err(PublishError::IncompatibleRow)
        ));
        assert!(matches!(
            advance_checkpoint(&pool, projection_id(), TOKEN, version, &candidate).await,
            Err(PublishError::IncompatibleRow)
        ));
    }

    #[sqlx::test(migrations = false)]
    async fn reload_advances_checkpoint_and_rejects_stale_writers(pool: PgPool) {
        provision(&pool).await;
        let uuid = "4647b956-0af1-47fd-89a0-6a17f81e3d4c".parse().unwrap();
        let first = CheckpointCandidate {
            generation: FeedGeneration::from_storage(uuid),
            position: Some(CommittedPosition::from_storage(uuid, 2).unwrap()),
            payload: json!({"total": 3}),
        };
        let next = CheckpointCandidate {
            generation: first.generation,
            position: Some(CommittedPosition::from_storage(uuid, 9).unwrap()),
            payload: json!({"total": 8}),
        };
        assert_eq!(
            load_checkpoint(&pool, projection_id(), TOKEN)
                .await
                .unwrap(),
            None
        );
        publish_first(&pool, projection_id(), TOKEN, &first)
            .await
            .unwrap();
        let observed = load_checkpoint(&pool, projection_id(), TOKEN)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            observed,
            SavedCheckpoint {
                version: 1,
                generation: first.generation,
                position: first.position,
                payload: json!({"total": 3})
            }
        );
        let foreign_uuid = "98399a18-d753-4365-b41a-d36eacea4756".parse().unwrap();
        let foreign = CheckpointCandidate {
            generation: FeedGeneration::from_storage(foreign_uuid),
            position: Some(CommittedPosition::from_storage(foreign_uuid, 9).unwrap()),
            payload: json!({"total": 8}),
        };
        let error = advance_checkpoint(&pool, projection_id(), TOKEN, observed.version, &foreign)
            .await
            .unwrap_err();
        assert!(matches!(error, PublishError::ForeignCheckpoint));
        assert_eq!(
            load_checkpoint(&pool, projection_id(), TOKEN)
                .await
                .unwrap()
                .as_ref(),
            Some(&observed)
        );

        assert_eq!(
            advance_checkpoint(&pool, projection_id(), TOKEN, observed.version, &next)
                .await
                .unwrap(),
            2
        );
        let error = advance_checkpoint(&pool, projection_id(), TOKEN, observed.version, &first)
            .await
            .unwrap_err();
        assert!(matches!(error, PublishError::Conflict));
        let regression = advance_checkpoint(&pool, projection_id(), TOKEN, 2, &first)
            .await
            .unwrap_err();
        assert!(matches!(regression, PublishError::RegressedCheckpoint));
        let genesis = CheckpointCandidate {
            position: None,
            ..first
        };
        let regression = advance_checkpoint(&pool, projection_id(), TOKEN, 2, &genesis)
            .await
            .unwrap_err();
        assert!(matches!(regression, PublishError::RegressedCheckpoint));
        assert_eq!(
            load_checkpoint(&pool, projection_id(), TOKEN)
                .await
                .unwrap(),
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
        let initial = CheckpointCandidate {
            generation,
            position: Some(original_position),
            payload: json!({"total": 3}),
        };
        publish_first(&pool, projection_id(), TOKEN, &initial)
            .await
            .unwrap();
        // Seed the last representable version without replaying earlier writes.
        sqlx::query(
            "UPDATE public.totals_projection SET write_version = $2 WHERE projection_id = $1",
        )
        .bind(ID)
        .bind(i64::MAX)
        .execute(&pool)
        .await
        .unwrap();
        let observed = load_checkpoint(&pool, projection_id(), TOKEN)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(observed.version, i64::MAX);

        let next = CheckpointCandidate {
            generation,
            position: Some(CommittedPosition::from_storage(uuid, 9).unwrap()),
            payload: json!({"total": 8}),
        };
        let error = advance_checkpoint(&pool, projection_id(), TOKEN, observed.version, &next)
            .await
            .unwrap_err();
        assert!(matches!(error, PublishError::VersionExhausted));
        assert_eq!(
            load_checkpoint(&pool, projection_id(), TOKEN)
                .await
                .unwrap(),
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
        let initial = CheckpointCandidate {
            generation,
            position: Some(CommittedPosition::from_storage(uuid, 2).unwrap()),
            payload: json!({"total": 3}),
        };
        publish_first(&pool, projection_id(), TOKEN, &initial)
            .await
            .unwrap();
        let observed = load_checkpoint(&pool, projection_id(), TOKEN)
            .await
            .unwrap()
            .unwrap();

        let earlier_position = CommittedPosition::from_storage(uuid, 9).unwrap();
        let later_position = CommittedPosition::from_storage(uuid, 21).unwrap();
        let earlier = CheckpointCandidate {
            generation,
            position: Some(earlier_position),
            payload: json!({"total": 8}),
        };
        let later = CheckpointCandidate {
            generation,
            position: Some(later_position),
            payload: json!({"total": 13}),
        };
        let mut gate = pool.begin().await.unwrap();
        sqlx::query("SELECT projection_id FROM public.totals_projection WHERE projection_id = $1 FOR UPDATE")
            .bind(ID)
            .fetch_one(&mut *gate)
            .await
            .unwrap();
        let gate_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *gate)
            .await
            .unwrap();
        let writes = async {
            tokio::join!(
                advance_checkpoint(&pool, projection_id(), TOKEN, observed.version, &earlier),
                advance_checkpoint(&pool, projection_id(), TOKEN, observed.version, &later),
            )
        };
        let release = async {
            loop {
                let waiting: i64 = sqlx::query_scalar(
                    "SELECT count(*) FROM pg_stat_activity
                     WHERE datname = current_database() AND wait_event_type = 'Lock'
                       AND query LIKE 'UPDATE % SET write_version = %'",
                )
                .fetch_one(&pool)
                .await
                .unwrap();
                if waiting == 2 {
                    let blocked: bool = sqlx::query_scalar(
                        "SELECT EXISTS (SELECT 1 FROM pg_stat_activity
                         WHERE datname = current_database() AND $1 = ANY(pg_blocking_pids(pid)))",
                    )
                    .bind(gate_pid)
                    .fetch_one(&pool)
                    .await
                    .unwrap();
                    assert!(blocked, "both UPDATE attempts must queue behind the gate");
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
            gate.rollback().await.unwrap();
        };
        let ((earlier_result, later_result), ()) = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            Box::pin(async { tokio::join!(writes, release) }),
        )
        .await
        .expect("both writers must reach their UPDATE before either can publish");
        let (position, payload) = match (earlier_result, later_result) {
            (Ok(2), Err(PublishError::Conflict)) => (earlier_position, json!({"total": 8})),
            (Err(PublishError::Conflict), Ok(2)) => (later_position, json!({"total": 13})),
            other => panic!("expected one version-2 publication and one fence conflict: {other:?}"),
        };
        assert_eq!(
            load_checkpoint(&pool, projection_id(), TOKEN)
                .await
                .unwrap(),
            Some(SavedCheckpoint {
                version: 2,
                generation,
                position: Some(position),
                payload,
            }),
        );
    }

    #[sqlx::test(migrations = false)]
    async fn cancelling_a_written_page_before_commit_preserves_the_previous_row(pool: PgPool) {
        provision(&pool).await;
        sqlx::raw_sql(
            "CREATE FUNCTION pause_checkpoint_write() RETURNS trigger LANGUAGE plpgsql AS $$
             BEGIN
                 PERFORM pg_advisory_xact_lock(208);
                 RETURN NULL;
             END;
             $$;
             CREATE TRIGGER pause_checkpoint_write AFTER UPDATE ON public.totals_projection
                 FOR EACH ROW EXECUTE FUNCTION pause_checkpoint_write();",
        )
        .execute(&pool)
        .await
        .unwrap();
        let uuid = "4647b956-0af1-47fd-89a0-6a17f81e3d4c".parse().unwrap();
        let generation = FeedGeneration::from_storage(uuid);
        let initial = CheckpointCandidate {
            generation,
            position: Some(CommittedPosition::from_storage(uuid, 2).unwrap()),
            payload: json!({"total": 3}),
        };
        let next = CheckpointCandidate {
            generation,
            position: Some(CommittedPosition::from_storage(uuid, 9).unwrap()),
            payload: json!({"total": 8}),
        };
        assert_eq!(
            publish_first(&pool, projection_id(), TOKEN, &initial)
                .await
                .unwrap(),
            1
        );
        let before = load_checkpoint(&pool, projection_id(), TOKEN)
            .await
            .unwrap();
        let mut gate = pool.begin().await.unwrap();
        sqlx::query("SELECT pg_advisory_xact_lock(208)")
            .execute(&mut *gate)
            .await
            .unwrap();
        let gate_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *gate)
            .await
            .unwrap();

        let waiting = async {
            loop {
                let reached_trigger: bool = sqlx::query_scalar(
                    "SELECT EXISTS (SELECT 1 FROM pg_stat_activity
                     WHERE datname = current_database() AND wait_event = 'advisory'
                       AND $1 = ANY(pg_blocking_pids(pid)))",
                )
                .bind(gate_pid)
                .fetch_one(&pool)
                .await
                .unwrap();
                if reached_trigger {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        };
        tokio::select! {
            result = advance_checkpoint(&pool, projection_id(), TOKEN, 1, &next) => {
                panic!("publication completed before cancellation: {result:?}");
            }
            waited = tokio::time::timeout(std::time::Duration::from_secs(5), waiting) => {
                waited.expect("UPDATE must reach its AFTER trigger before cancellation");
            }
        }
        gate.rollback().await.unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            assert_eq!(
                load_checkpoint(&pool, projection_id(), TOKEN)
                    .await
                    .unwrap(),
                before
            );
            assert_eq!(
                advance_checkpoint(&pool, projection_id(), TOKEN, 1, &next)
                    .await
                    .unwrap(),
                2
            );
            assert_eq!(
                load_checkpoint(&pool, projection_id(), TOKEN)
                    .await
                    .unwrap(),
                Some(SavedCheckpoint {
                    version: 2,
                    generation,
                    position: next.position,
                    payload: next.payload,
                })
            );
        })
        .await
        .expect("cancelled publication must allow reread and retry");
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
        let first = CheckpointCandidate {
            generation: FeedGeneration::from_storage(uuid),
            position: Some(CommittedPosition::from_storage(uuid, 2).unwrap()),
            payload: json!({"total": 3}),
        };
        publish_first(&pool, projection_id(), TOKEN, &first)
            .await
            .unwrap();
        let original = load_checkpoint(&pool, projection_id(), TOKEN)
            .await
            .unwrap()
            .unwrap();
        let rejected = CheckpointCandidate {
            generation: first.generation,
            position: Some(CommittedPosition::from_storage(uuid, 9).unwrap()),
            payload: json!({"total": -1}),
        };
        let error = advance_checkpoint(&pool, projection_id(), TOKEN, original.version, &rejected)
            .await
            .unwrap_err();
        let PublishError::Storage(sqlx::Error::Database(source)) = error else {
            panic!("expected the PostgreSQL check constraint failure, got {error:?}");
        };
        assert_eq!(source.constraint(), Some("nonnegative_total"));
        assert_eq!(
            load_checkpoint(&pool, projection_id(), TOKEN)
                .await
                .unwrap()
                .as_ref(),
            Some(&original)
        );

        let corrected = CheckpointCandidate {
            payload: json!({"total": 8}),
            ..rejected
        };
        assert_eq!(
            advance_checkpoint(&pool, projection_id(), TOKEN, original.version, &corrected)
                .await
                .unwrap(),
            2
        );
        assert_eq!(
            load_checkpoint(&pool, projection_id(), TOKEN)
                .await
                .unwrap(),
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
        let first = CheckpointCandidate {
            generation: FeedGeneration::from_storage(generation),
            position: None,
            payload: json!({"total": 0}),
        };
        let second = CheckpointCandidate {
            generation: first.generation,
            position: Some(CommittedPosition::from_storage(generation, 9).unwrap()),
            payload: json!({"total": 42}),
        };
        let wrong_token = publish_first(&pool, projection_id(), ID, &first)
            .await
            .unwrap_err();
        assert!(matches!(wrong_token, PublishError::Stale));
        let foreign = CheckpointCandidate {
            generation: FeedGeneration::from_storage(
                "c5800eb4-795a-41ce-96bc-8fa5489c7a98".parse().unwrap(),
            ),
            position: second.position,
            payload: json!({"total": -1}),
        };
        let wrong_generation = publish_first(&pool, projection_id(), TOKEN, &foreign)
            .await
            .unwrap_err();
        assert!(matches!(wrong_generation, PublishError::ForeignCheckpoint));

        let mut gate = pool.begin().await.unwrap();
        sqlx::query("LOCK TABLE public.totals_projection IN SHARE MODE")
            .execute(&mut *gate)
            .await
            .unwrap();
        let attempts = async {
            tokio::join!(
                publish_first(&pool, projection_id(), TOKEN, &first),
                publish_first(&pool, projection_id(), TOKEN, &second),
            )
        };
        let release = async {
            loop {
                let waiting: i64 = sqlx::query_scalar(
                    "SELECT count(*) FROM pg_stat_activity
                     WHERE datname = current_database() AND wait_event_type = 'Lock'
                       AND query LIKE 'INSERT INTO %totals_projection% (%'",
                )
                .fetch_one(&pool)
                .await
                .unwrap();
                if waiting == 2 {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
            gate.rollback().await.unwrap();
        };
        let ((first_result, second_result), ()) = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            Box::pin(async { tokio::join!(attempts, release) }),
        )
        .await
        .expect("both writers must reach INSERT before either can publish");
        let (checkpoint, payload) = match (first_result, second_result) {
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
