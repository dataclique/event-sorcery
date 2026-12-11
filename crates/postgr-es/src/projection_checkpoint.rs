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
//! configuration revision in `public.projection_registry`.
//!
//! In addition to database connection and committed-feed access, grant the runtime role:
//!
//! ```sql
//! GRANT USAGE ON SCHEMA public TO projection_runtime;
//! GRANT SELECT ON public.projection_registry, public.projection_configuration
//!     TO projection_runtime;
//! GRANT UPDATE (projection_id) ON public.projection_registry TO projection_runtime;
//! GRANT UPDATE (revision) ON public.projection_configuration TO projection_runtime;
//! GRANT SELECT, INSERT, UPDATE ON public.totals_projection TO projection_runtime;
//! ```
//!
//! PostgreSQL requires column-level `UPDATE` privilege for `SELECT ... FOR SHARE`.
//! That grant does not permit changing immutable configuration inputs; the configuration
//! trigger rejects updates. Do not grant runtime access to change registration tokens or
//! table routing. A table outside `public` also needs `USAGE` on its own schema.
//!
//! For a reset or replacement, lock the registry row first and commit the new token,
//! binding, and checkpoint reset or replacement in the same transaction. Rebind with
//! the fresh token after commit. Never reuse a token or reset its write-version sequence.

use std::num::{NonZeroU64, NonZeroUsize};

use serde_json::Value;
use sqlx::postgres::PgRow;
use sqlx::{AssertSqlSafe, FromRow, PgConnection, PgPool, Row};
use thiserror::Error;

use event_sorcery::projection_processor::{
    self, Candidate, CatchUpError, CatchUpStorage, DecodeDependencies, PublishedCheckpoint,
    PublishedRow, RegistrationToken, RowFence, WriteVersion,
};
use event_sorcery::{
    CommittedEventReader, CommittedPosition, DependencyDecoder, FeedGeneration, HistoryFault,
    Projection,
};

/// Durable configuration the caller expects to recover.
pub struct ProjectionConfiguration {
    /// Registered schema version of the payload and its interpretation.
    pub schema_version: std::num::NonZeroU64,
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

impl<Model: Projection> VersionedDefinition<Model> {
    fn check_configuration(
        &self,
        configuration: &ProjectionConfiguration,
    ) -> Result<(), PublishError> {
        if configuration.schema_version != self.schema_version
            || configuration.revision != self.revision
        {
            return Err(PublishError::IncompatibleConfiguration);
        }
        Ok(())
    }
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
    /// See the [provisioning contract](crate::projection_checkpoint#provisioning) for the checkpoint table,
    /// runtime grants, and atomic replacement procedure. Expected inputs are matched
    /// using PostgreSQL JSONB equality; recovery receives the stored inputs.
    ///
    /// # Errors
    ///
    /// Refuses invalid registrations, incompatible configuration and unreadable state.
    pub async fn bind_to_store(
        pool: PgPool,
        projection_id: &str,
        token: RegistrationToken,
        limit: NonZeroUsize,
        configuration: ProjectionConfiguration,
        definition: VersionedDefinition<Model>,
    ) -> Result<Self, PublishError> {
        definition.check_configuration(&configuration)?;
        let reader = crate::PostgresEventRepository { pool: pool.clone() };
        Self::bind(
            pool,
            projection_id,
            token,
            reader,
            limit,
            configuration,
            definition.recover,
        )
        .await
    }

    /// Rebuild the checkpoint in this store from retained committed history.
    ///
    /// Unlike normal binding, this operation does not decode the old derived payload.
    /// Its checkpoint and write version still fence the replacement.
    ///
    /// # Errors
    ///
    /// Returns registration, replay, or publication failures. If commit is unacknowledged
    /// or this future is dropped during commit, use [`load_checkpoint_for_recovery`]
    /// before deciding whether to retry. The row does not identify which attempt wrote it.
    /// An unchanged row does not prove rollback while the original commit can still finish.
    pub async fn rebuild_in_store(
        pool: PgPool,
        projection_id: &str,
        token: RegistrationToken,
        limit: NonZeroUsize,
        configuration: ProjectionConfiguration,
        definition: VersionedDefinition<Model>,
    ) -> Result<PublishedRow, CatchUpError<sqlx::Error, PublishError, Model::Error>>
    where
        Model::Payload: PartialEq,
    {
        definition
            .check_configuration(&configuration)
            .map_err(CatchUpError::Load)?;
        let reader = crate::PostgresEventRepository { pool: pool.clone() };
        let store = CheckpointStore {
            pool,
            projection_id: projection_id.to_owned(),
            configuration,
        };
        let inputs = store.load_inputs(token).await.map_err(CatchUpError::Load)?;
        let RecoveredDefinition { model, decoder } =
            (definition.recover)(inputs).map_err(CatchUpError::Load)?;
        projection_processor::rebuild(&reader, &store, token, &model, &decoder, limit).await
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
        projection_id: &str,
        token: RegistrationToken,
        reader: Reader,
        limit: NonZeroUsize,
        configuration: ProjectionConfiguration,
        recover: fn(Value) -> Result<RecoveredDefinition<Model>, PublishError>,
    ) -> Result<Self, PublishError> {
        let store = CheckpointStore {
            pool,
            projection_id: projection_id.to_owned(),
            configuration,
        };
        let (inputs, row) = store.load_verified(token).await?;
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

    /// Rebuild from retained history and publish once, without exposing partial replay.
    ///
    /// If commit is unacknowledged or the future is dropped during commit, the
    /// replacement may already be durable. Reread with [`Self::load`] before retrying.
    /// An unchanged row does not prove rollback while the original commit can still finish.
    pub async fn rebuild(
        &self,
    ) -> Result<PublishedRow, CatchUpError<Reader::Error, PublishError, Model::Error>>
    where
        Model::Payload: PartialEq,
    {
        projection_processor::rebuild(
            &self.reader,
            &self.store,
            self.token,
            &self.model,
            &self.decoder,
            self.limit,
        )
        .await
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

/// Read a durable checkpoint for recovery without deserializing the model payload.
///
/// This verifies the registration and configuration even when normal binding fails.
/// A returned row describes durable state, not the outcome of a particular attempt.
/// An unchanged row does not prove rollback while the original commit can still finish.
///
/// # Errors
///
/// Returns a registration, configuration, row validation, or storage failure.
pub async fn load_checkpoint_for_recovery(
    pool: PgPool,
    projection_id: &str,
    token: RegistrationToken,
    configuration: ProjectionConfiguration,
) -> Result<Option<PublishedRow>, PublishError> {
    let store = CheckpointStore {
        pool,
        projection_id: projection_id.to_owned(),
        configuration,
    };
    store.load(token).await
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
    projection_id: String,
    configuration: ProjectionConfiguration,
}

impl CheckpointStore {
    async fn load_inputs(&self, token: RegistrationToken) -> Result<Value, PublishError> {
        let mut transaction = self.pool.begin().await?;
        let binding = lock_registration(&mut transaction, &self.projection_id).await?;
        binding.qualified_table(&token.0.to_string())?;
        let inputs = binding
            .check_configuration(&mut transaction, &self.configuration)
            .await?;
        transaction.commit().await?;
        Ok(inputs)
    }

    async fn load_verified(
        &self,
        token: RegistrationToken,
    ) -> Result<(Value, Option<PublishedRow>), PublishError> {
        let mut transaction = self.pool.begin().await?;
        let binding = lock_registration(&mut transaction, &self.projection_id).await?;
        let table = binding.qualified_table(&token.0.to_string())?;
        let inputs = binding
            .check_configuration(&mut transaction, &self.configuration)
            .await?;
        let row = read_row(&mut transaction, &self.projection_id, &table, &binding).await?;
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
        let (_, row) = self.load_verified(token).await?;
        Ok(row)
    }

    async fn load_checkpoint(
        &self,
        token: RegistrationToken,
    ) -> Result<Option<PublishedCheckpoint>, PublishError> {
        let mut transaction = self.pool.begin().await?;
        let binding = lock_registration(&mut transaction, &self.projection_id).await?;
        let RegistrationToken(token) = token;
        let table = binding.qualified_table(&token.to_string())?;
        binding
            .check_configuration(&mut transaction, &self.configuration)
            .await?;
        let row = read_checkpoint(&mut transaction, &self.projection_id, &table, &binding).await?;
        transaction.commit().await?;
        Ok(row)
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
    /// The registered inputs could not be decoded for the executable definition.
    #[error("cannot decode durable projection configuration inputs")]
    ConfigurationInputs(#[source] serde_json::Error),
    /// The registered definition's dependency decoder could not be constructed.
    #[error("cannot construct the registered projection decoder")]
    ConfigurationDecoder(#[source] event_sorcery::DependencyDecodeError),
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
    UnknownCommit(#[source] crate::UnknownCommitOutcome),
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
    verify_stored_payload(&mut transaction, projection_id, &table, &candidate.payload).await?;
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
    ) -> Result<Value, PublishError> {
        if u64::try_from(self.schema_version) != Ok(expected.schema_version.get())
            || self.configuration_revision != expected.revision
        {
            return Err(PublishError::IncompatibleConfiguration);
        }
        let (inputs, matches): (Value, bool) = sqlx::query_as(
            "SELECT inputs, inputs = $2::jsonb
             FROM public.projection_configuration WHERE revision = $1 FOR SHARE",
        )
        .bind(&self.configuration_revision)
        .bind(&expected.inputs)
        .fetch_optional(connection)
        .await?
        .ok_or(PublishError::MissingConfiguration)?;
        if !matches {
            return Err(PublishError::IncompatibleConfiguration);
        }
        Ok(inputs)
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

#[cfg(test)]
tokio::task_local! {
    static PAUSE_CHECKPOINT_COMMIT: std::sync::Arc<tokio::sync::Notify>;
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
    let observed = write_version(observed_version)?;
    let row = read_checkpoint(&mut transaction, projection_id, &table, &binding)
        .await?
        .filter(|row| row.version == observed)
        .ok_or(PublishError::Conflict)?;
    if row.generation != candidate.generation {
        return Err(PublishError::ForeignCheckpoint);
    }
    let position = storage_position(candidate)?;
    let previous = row
        .checkpoint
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
    verify_stored_payload(&mut transaction, projection_id, &table, &candidate.payload).await?;
    #[cfg(test)]
    if PAUSE_CHECKPOINT_COMMIT
        .try_with(|signal| signal.notify_one())
        .is_ok()
    {
        std::future::pending::<()>().await;
    }
    transaction
        .commit()
        .await
        .map_err(classify_publication_commit)?;
    Ok(version)
}

async fn verify_stored_payload(
    transaction: &mut PgConnection,
    projection_id: &str,
    table: &str,
    submitted: &Value,
) -> Result<(), PublishError> {
    let statement = format!("SELECT payload FROM {table} WHERE projection_id = $1");
    let stored: Value = sqlx::query_scalar(AssertSqlSafe(statement))
        .bind(projection_id)
        .fetch_one(transaction)
        .await?;
    if &stored != submitted {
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
struct StoredCheckpoint {
    schema_version: i64,
    configuration_revision: String,
    write_version: i64,
    generation: Value,
    checkpoint_position: Option<i64>,
}

impl StoredCheckpoint {
    fn validate(self, binding: &Registration) -> Result<PublishedCheckpoint, PublishError> {
        if self.schema_version != binding.schema_version
            || self.configuration_revision != binding.configuration_revision
        {
            return Err(PublishError::IncompatibleRow);
        }
        let version = write_version(self.write_version)?;
        let uuid = serde_json::from_value(self.generation)?;
        let checkpoint = self
            .checkpoint_position
            .map(|position| CommittedPosition::from_storage(uuid, position))
            .transpose()?;
        Ok(PublishedCheckpoint {
            version,
            generation: FeedGeneration::from_storage(uuid),
            checkpoint,
        })
    }
}

enum CheckpointColumns {
    Metadata,
    WithPayload,
}

async fn read_checkpoint_row(
    connection: &mut PgConnection,
    projection_id: &str,
    table: &str,
    columns: CheckpointColumns,
) -> Result<Option<PgRow>, sqlx::Error> {
    let payload = match columns {
        CheckpointColumns::Metadata => "",
        CheckpointColumns::WithPayload => ", payload",
    };
    let statement = format!(
        "SELECT schema_version, configuration_revision, write_version,
                to_jsonb(feed_generation) AS generation, checkpoint_position{payload}
         FROM {table} WHERE projection_id = $1",
    );
    sqlx::query(AssertSqlSafe(statement))
        .bind(projection_id)
        .fetch_optional(connection)
        .await
}

async fn read_checkpoint(
    connection: &mut PgConnection,
    projection_id: &str,
    table: &str,
    binding: &Registration,
) -> Result<Option<PublishedCheckpoint>, PublishError> {
    read_checkpoint_row(
        connection,
        projection_id,
        table,
        CheckpointColumns::Metadata,
    )
    .await?
    .map(|row| StoredCheckpoint::from_row(&row)?.validate(binding))
    .transpose()
}

async fn read_row(
    connection: &mut PgConnection,
    projection_id: &str,
    table: &str,
    binding: &Registration,
) -> Result<Option<SavedCheckpoint>, PublishError> {
    read_checkpoint_row(
        connection,
        projection_id,
        table,
        CheckpointColumns::WithPayload,
    )
    .await?
    .map(|row| {
        let stored = StoredCheckpoint::from_row(&row)?;
        let version = stored.write_version;
        let metadata = stored.validate(binding)?;
        Ok(SavedCheckpoint {
            version,
            generation: metadata.generation,
            position: metadata.checkpoint,
            payload: row.try_get("payload")?,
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
    use cqrs_es::persist::{EventUpcaster, SerializedEvent};
    use serde_json::{Value, json};
    use sqlx::PgPool;

    use event_sorcery::{CommittedPosition, FeedGeneration};

    use crate::committed_feed::tests::lose_commit_response;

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

    #[test]
    fn uncertain_publication_preserves_the_outcome_and_driver_error() {
        let error = super::classify_publication_commit(sqlx::Error::Io(std::io::Error::from(
            std::io::ErrorKind::ConnectionReset,
        )));
        assert!(matches!(error, PublishError::UnknownCommit(_)));
        let outcome = std::error::Error::source(&error)
            .and_then(|source| source.downcast_ref::<crate::UnknownCommitOutcome>())
            .expect("preserve the typed uncertain commit outcome");
        assert!(matches!(
            std::error::Error::source(outcome).and_then(|source| source.downcast_ref::<sqlx::Error>()),
            Some(sqlx::Error::Io(source)) if source.kind() == std::io::ErrorKind::ConnectionReset
        ));
    }

    #[sqlx::test(migrations = false)]
    async fn publication_refuses_payloads_that_jsonb_would_change(pool: PgPool) {
        provision(&pool).await;
        let uuid = "4647b956-0af1-47fd-89a0-6a17f81e3d4c".parse().unwrap();
        let generation = FeedGeneration::from_storage(uuid);
        let normalized = FirstCheckpoint {
            generation,
            position: Some(CommittedPosition::from_storage(uuid, 9).unwrap()),
            payload: json!({"amount": 1e17_f64}),
        };
        let first_failure = publish_first(&pool, ID, TOKEN, &normalized).await;
        assert!(
            matches!(&first_failure, Err(PublishError::StoredPayloadMismatch)),
            "unexpected first publication: {first_failure:?}"
        );
        assert_eq!(
            load_checkpoint(&pool, ID, TOKEN)
                .await
                .unwrap()
                .map(|row| row.version),
            None
        );

        let initial = FirstCheckpoint {
            generation,
            position: None,
            payload: json!({"amount": 7}),
        };
        assert_eq!(publish_first(&pool, ID, TOKEN, &initial).await.unwrap(), 1);
        let advance_failure = advance_checkpoint(&pool, ID, TOKEN, 1, &normalized).await;
        assert!(
            matches!(&advance_failure, Err(PublishError::StoredPayloadMismatch)),
            "unexpected advance: {advance_failure:?}"
        );
        let durable = load_checkpoint(&pool, ID, TOKEN).await.unwrap().unwrap();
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
    async fn configuration_uses_jsonb_numeric_equality(pool: PgPool) {
        provision(&pool).await;
        let expected = super::ProjectionConfiguration {
            inputs: json!({"multiplier": 2.0}),
            ..configuration()
        };
        let store = super::CheckpointStore {
            pool,
            projection_id: ID.to_owned(),
            configuration: expected,
        };
        let token = event_sorcery::projection_processor::RegistrationToken(TOKEN.parse().unwrap());
        let (inputs, _) = store.load_verified(token).await.unwrap();
        assert_eq!(inputs, json!({"multiplier": 2}));
        let different = super::CheckpointStore {
            configuration: super::ProjectionConfiguration {
                inputs: json!({"multiplier": 3.0}),
                ..store.configuration
            },
            ..store
        };
        assert!(matches!(
            different.load_verified(token).await,
            Err(PublishError::IncompatibleConfiguration)
        ));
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
             GRANT UPDATE (revision) ON public.projection_configuration TO event_sorcery_feed_test;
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
        let adapter = super::PostgresProjectionAdapter::bind_to_store(
            runtime_pool,
            ID,
            super::RegistrationToken(TOKEN.parse().unwrap()),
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
        let decoder = event_sorcery::DependencyDecoder::new(vec![])
            .map_err(PublishError::ConfigurationDecoder)?;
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
        let decoder = event_sorcery::DependencyDecoder::new(vec![event_sorcery::ScopedUpcaster {
            aggregate_type:
                <crate::backend::tests::Note<1> as event_sorcery::EventSourced>::AGGREGATE_TYPE,
            upcaster: Box::new(LegacyNoteUpcaster {
                prefix: legacy_prefix,
            }),
        }])
        .map_err(PublishError::ConfigurationDecoder)?;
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
            payload: &u64,
            event: <Self::Dependencies as event_sorcery::EntityList>::Event,
        ) -> Result<u64, Self::Error> {
            use crate::backend::tests::NoteEvent::Written;
            use event_sorcery::OneOf::{Here, There};

            let text = match event {
                Here((_, Written { text })) => text,
                There(never) => match never {},
            };
            let length = u64::try_from(text.len())?;
            (u128::from(*payload) + u128::from(length) * u128::from(self.multiplier)).try_into()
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
        let bind = |definition| {
            super::PostgresProjectionAdapter::bind(
                pool.clone(),
                ID,
                event_sorcery::projection_processor::RegistrationToken(TOKEN.parse().unwrap()),
                crate::PostgresEventRepository { pool: pool.clone() },
                std::num::NonZeroUsize::MIN,
                definition,
                recover_weighted_notes,
            )
        };
        let note = "note".to_owned();
        store.send(&note, "first".to_owned()).await.unwrap();
        let adapter = bind(definition()).await.unwrap();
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
                bind(incompatible).await,
                Err(PublishError::IncompatibleConfiguration)
            ));
        }
        let saved = load_checkpoint(&pool, ID, TOKEN).await.unwrap().unwrap();
        assert_eq!(
            (saved.payload, saved.position, saved.version),
            (json!(10), Some(first), 1)
        );

        let reopened = bind(definition()).await.unwrap();
        assert_eq!(reopened.load().await.unwrap(), Some(initial));
        let resumed = reopened.catch_up().await.unwrap();
        let second = CommittedPosition::from_storage(generation.parse().unwrap(), 2).unwrap();
        // "first" contributes 5 * 2; upcast "restored:x" contributes 10 * 2.
        assert_eq!(resumed.state.payload, json!(30));
        assert_eq!(resumed.state.checkpoint, Some(second));
        assert_eq!(resumed.version.0.get(), 2);
        let saved = load_checkpoint(&pool, ID, TOKEN).await.unwrap().unwrap();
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
            ID,
            TOKEN,
            &FirstCheckpoint {
                generation,
                position: None,
                payload: json!("invalid"),
            },
        )
        .await
        .unwrap();

        let result = super::PostgresProjectionAdapter::bind(
            pool.clone(),
            ID,
            event_sorcery::projection_processor::RegistrationToken(TOKEN.parse().unwrap()),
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
                ID,
                event_sorcery::projection_processor::RegistrationToken(TOKEN.parse().unwrap()),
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

    struct PausedReader {
        reader: crate::PostgresEventRepository,
        pause_at: CommittedPosition,
        waiting: tokio::sync::Notify,
        resume: tokio::sync::Notify,
    }

    impl event_sorcery::CommittedEventReader for &PausedReader {
        type Error = sqlx::Error;

        async fn committed_head(
            &self,
        ) -> Result<event_sorcery::CommittedHead, event_sorcery::CommittedReadError<Self::Error>>
        {
            self.reader.committed_head().await
        }

        async fn read_committed(
            &self,
            after: Option<CommittedPosition>,
            through: CommittedPosition,
            limit: std::num::NonZeroUsize,
        ) -> Result<
            Vec<event_sorcery::CommittedEventRef>,
            event_sorcery::CommittedReadError<Self::Error>,
        > {
            self.reader.read_committed(after, through, limit).await
        }

        async fn load_committed(
            &self,
            reference: &event_sorcery::CommittedEventRef,
        ) -> Result<cqrs_es::persist::SerializedEvent, event_sorcery::CommittedReadError<Self::Error>>
        {
            if reference.position == self.pause_at {
                self.waiting.notify_one();
                self.resume.notified().await;
            }
            self.reader.load_committed(reference).await
        }
    }

    #[sqlx::test(migrations = false)]
    async fn rebuild_keeps_old_row_visible_and_rejects_a_catch_up_race(pool: PgPool) {
        crate::MIGRATOR.run(&pool).await.unwrap();
        provision(&pool).await;
        let repository = crate::PostgresEventRepository { pool: pool.clone() };
        let jobs = std::array::from_fn::<_, 2, _>(|_| event_sorcery::JobId::new());
        for job in jobs {
            repository
                .enqueue(event_sorcery::JobSeed::new(job, "fixture", json!({}), 0))
                .await
                .unwrap();
        }
        let generation_text = "4647b956-0af1-47fd-89a0-6a17f81e3d4c";
        let uuid = generation_text.parse().unwrap();
        sqlx::raw_sql(
            "INSERT INTO committed_feed_lifecycle (generation)
                 VALUES ('4647b956-0af1-47fd-89a0-6a17f81e3d4c');
             INSERT INTO committed_feed_anchor (generation, position)
                 SELECT generation, 9 FROM committed_feed_lifecycle;",
        )
        .execute(&pool)
        .await
        .unwrap();
        for (job, position, predecessor) in [(jobs[0], 2_i64, None), (jobs[1], 9, Some(2_i64))] {
            let affected = sqlx::query(
                "INSERT INTO committed_events
                    (generation, position, predecessor, aggregate_type, aggregate_id, sequence)
                 SELECT $1::text::uuid, $2, $3, aggregate_type, aggregate_id, sequence
                 FROM events WHERE aggregate_type = 'job' AND aggregate_id = $4",
            )
            .bind(generation_text)
            .bind(position)
            .bind(predecessor)
            .bind(job.to_string())
            .execute(&pool)
            .await
            .unwrap()
            .rows_affected();
            assert_eq!(affected, 1);
        }
        let paused = PausedReader {
            reader: crate::PostgresEventRepository { pool: pool.clone() },
            pause_at: CommittedPosition::from_storage(uuid, 9).unwrap(),
            waiting: tokio::sync::Notify::new(),
            resume: tokio::sync::Notify::new(),
        };
        let token = event_sorcery::projection_processor::RegistrationToken(TOKEN.parse().unwrap());
        let limit = std::num::NonZeroUsize::MIN;
        let rebuild = super::PostgresProjectionAdapter::bind(
            pool.clone(),
            ID,
            token,
            &paused,
            limit,
            configuration(),
            |_| recover_without_upcasters(Totals),
        )
        .await
        .unwrap();
        let observer = super::PostgresProjectionAdapter::bind(
            pool.clone(),
            ID,
            token,
            repository,
            limit,
            configuration(),
            |_| recover_without_upcasters(Totals),
        )
        .await
        .unwrap();
        let first = CommittedPosition::from_storage(uuid, 2).unwrap();
        let head = CommittedPosition::from_storage(uuid, 9).unwrap();
        let generation = FeedGeneration::from_storage(uuid);
        publish_first(
            &pool,
            ID,
            TOKEN,
            &FirstCheckpoint {
                generation,
                position: Some(first),
                payload: json!(41),
            },
        )
        .await
        .unwrap();

        let saved = tokio::time::timeout(std::time::Duration::from_secs(5), Box::pin(async {
        let before_cancellation = observer.load().await.unwrap();
        {
            let mut pending = std::pin::pin!(rebuild.rebuild());
            tokio::select! {
                outcome = &mut pending => panic!("rebuild finished before cancellation: {outcome:?}"),
                () = paused.waiting.notified() => {},
            }
        }
        assert_eq!(observer.load().await.unwrap(), before_cancellation);

        for (expected_version, catch_up_wins) in [(1, true), (2, false)] {
            let original = observer.load().await.unwrap().unwrap();
            assert_eq!(original.version.0.get(), expected_version);
            assert_eq!(original.state.payload, json!(41));
            let mut pending = std::pin::pin!(rebuild.rebuild());
            tokio::select! {
                outcome = &mut pending => panic!("rebuild finished before the final page: {outcome:?}"),
                () = paused.waiting.notified() => {},
            }
            assert_eq!(observer.load().await.unwrap(), Some(original));
            if catch_up_wins {
                let winner = observer.catch_up().await.unwrap();
                assert_eq!(winner.version.0.get(), 2);
                assert_eq!(winner.state.checkpoint, Some(head));
                paused.resume.notify_one();
                assert!(matches!(
                    pending.await.unwrap_err(),
                    event_sorcery::projection_processor::CatchUpError::Publish(
                        PublishError::Conflict
                    )
                ));
                assert_eq!(observer.load().await.unwrap(), Some(winner));
            } else {
                paused.resume.notify_one();
                let published = pending.await.unwrap();
                assert_eq!(published.version.0.get(), 3);
                assert_eq!(published.state.checkpoint, Some(head));
                assert_eq!(published.state.payload, json!(0));
                assert_eq!(observer.load().await.unwrap(), Some(published));
            }
        }

        let mut pending = std::pin::pin!(rebuild.rebuild());
        tokio::select! {
            outcome = &mut pending => panic!("rebuild finished before its competitor: {outcome:?}"),
            () = paused.waiting.notified() => {},
        }
        let winner = observer.rebuild().await.unwrap();
        assert_eq!(winner.version.0.get(), 4);
        paused.resume.notify_one();
        assert!(matches!(
            pending.await.unwrap_err(),
            event_sorcery::projection_processor::CatchUpError::Publish(PublishError::Conflict)
        ));
        assert_eq!(observer.load().await.unwrap(), Some(winner.clone()));
        Some(winner)
        }))
        .await
        .expect("paused rebuild races did not complete");

        sqlx::raw_sql(
            "CREATE FUNCTION reject_rebuilt_projection() RETURNS trigger LANGUAGE plpgsql AS $$
                 BEGIN RAISE EXCEPTION 'rebuild rejected at commit'; END;
             $$;
             CREATE CONSTRAINT TRIGGER reject_rebuilt_projection
                 AFTER UPDATE ON public.totals_projection DEFERRABLE INITIALLY DEFERRED
                 FOR EACH ROW EXECUTE FUNCTION reject_rebuilt_projection();",
        )
        .execute(&pool)
        .await
        .unwrap();
        assert!(matches!(
            observer.rebuild().await.unwrap_err(),
            event_sorcery::projection_processor::CatchUpError::Publish(PublishError::Storage(
                sqlx::Error::Database(source)
            )) if source.message() == "rebuild rejected at commit"
        ));
        assert_eq!(observer.load().await.unwrap(), saved);
        sqlx::query("DROP TRIGGER reject_rebuilt_projection ON public.totals_projection")
            .execute(&pool)
            .await
            .unwrap();

        // Model damage in this disposable store while preserving both feed references.
        sqlx::query(
            "ALTER TABLE public.committed_events
             DROP CONSTRAINT committed_events_aggregate_type_aggregate_id_sequence_fkey",
        )
        .execute(&pool)
        .await
        .unwrap();
        assert_eq!(
            sqlx::query(
                "DELETE FROM public.events WHERE aggregate_type = 'job' AND aggregate_id = $1"
            )
            .bind(jobs[0].to_string())
            .execute(&pool)
            .await
            .unwrap()
            .rows_affected(),
            1
        );
        assert_eq!(
            event_sorcery::CommittedEventReader::committed_head(&observer.reader)
                .await
                .unwrap(),
            event_sorcery::CommittedHead::At(head)
        );
        assert!(matches!(
            observer.rebuild().await.unwrap_err(),
            super::CatchUpError::Replay(event_sorcery::projection_processor::ReplayError::Envelope {
                position,
                source: event_sorcery::CommittedReadError::IncompleteHistory(
                    event_sorcery::HistoryFault::MissingEnvelope(missing),
                ),
            }) if position == first && missing == first
        ));
        assert_eq!(observer.load().await.unwrap(), saved);

        sqlx::query("DELETE FROM committed_events WHERE position = 9")
            .execute(&pool)
            .await
            .unwrap();
        assert!(matches!(
            observer.rebuild().await.unwrap_err(),
            event_sorcery::projection_processor::CatchUpError::Head(
                event_sorcery::CommittedReadError::IncompleteHistory(
                    event_sorcery::HistoryFault::MissingAnchor
                )
            )
        ));
        assert_eq!(observer.load().await.unwrap(), saved);

        sqlx::query("UPDATE public.projection_registry SET configuration_revision = 'different'")
            .execute(&pool)
            .await
            .unwrap();
        assert!(matches!(
            observer.rebuild().await.unwrap_err(),
            event_sorcery::projection_processor::CatchUpError::Load(
                PublishError::IncompatibleConfiguration
            )
        ));
        sqlx::query("UPDATE public.projection_registry SET configuration_revision = 'initial'")
            .execute(&pool)
            .await
            .unwrap();
        assert_eq!(observer.load().await.unwrap(), saved);
    }

    #[sqlx::test(migrations = false)]
    async fn cancelled_rebuild_rolls_back_the_written_checkpoint_before_commit(pool: PgPool) {
        provision(&pool).await;
        let generation =
            FeedGeneration::from_storage("4647b956-0af1-47fd-89a0-6a17f81e3d4c".parse().unwrap());
        publish_first(
            &pool,
            ID,
            TOKEN,
            &FirstCheckpoint {
                generation,
                position: None,
                payload: json!(41),
            },
        )
        .await
        .unwrap();
        let adapter = super::PostgresProjectionAdapter::bind(
            pool,
            ID,
            super::RegistrationToken(TOKEN.parse().unwrap()),
            EmptyFeed(generation),
            std::num::NonZeroUsize::MIN,
            configuration(),
            |_| recover_without_upcasters(Totals),
        )
        .await
        .unwrap();
        let original = adapter.load().await.unwrap().unwrap();
        let written = std::sync::Arc::new(tokio::sync::Notify::new());
        let deadline = std::time::Duration::from_secs(5);
        {
            let mut pending =
                Box::pin(super::PAUSE_CHECKPOINT_COMMIT.scope(written.clone(), adapter.rebuild()));
            tokio::select! {
                result = &mut pending => panic!("rebuild finished before cancellation: {result:?}"),
                signal = tokio::time::timeout(deadline, written.notified()) => {
                    signal.expect("rebuild must write its checkpoint before cancellation");
                }
            }
            let visible = tokio::time::timeout(deadline, adapter.load())
                .await
                .expect("readers must see the previous row while publication is paused")
                .unwrap();
            assert_eq!(visible, Some(original.clone()));
        }
        tokio::time::timeout(
            deadline,
            Box::pin(async {
                assert_eq!(adapter.load().await.unwrap(), Some(original));
                let rebuilt = adapter.rebuild().await.unwrap();
                assert_eq!(rebuilt.version.0.get(), 2);
                assert_eq!(rebuilt.state.payload, json!(0));
                assert_eq!(adapter.load().await.unwrap(), Some(rebuilt));
            }),
        )
        .await
        .expect("cancelled publication must allow reread and retry");
    }

    #[sqlx::test(migrations = false)]
    async fn rebuild_reports_unknown_commit_and_allows_explicit_reread(pool: PgPool) {
        provision(&pool).await;
        let generation =
            FeedGeneration::from_storage("4647b956-0af1-47fd-89a0-6a17f81e3d4c".parse().unwrap());
        let adapter = super::PostgresProjectionAdapter::bind(
            pool.clone(),
            ID,
            event_sorcery::projection_processor::RegistrationToken(TOKEN.parse().unwrap()),
            EmptyFeed(generation),
            std::num::NonZeroUsize::MIN,
            configuration(),
            |_| recover_without_upcasters(Totals),
        )
        .await
        .unwrap();
        let original = adapter.catch_up().await.unwrap();
        sqlx::raw_sql(
            "CREATE SEQUENCE rebuild_commit_attempts;
             CREATE FUNCTION disconnect_rebuild() RETURNS trigger LANGUAGE plpgsql AS $$
                 BEGIN
                     PERFORM nextval('rebuild_commit_attempts');
                     PERFORM pg_terminate_backend(pg_backend_pid());
                     RETURN NULL;
                 END;
             $$;
             CREATE CONSTRAINT TRIGGER disconnect_rebuild
                 AFTER UPDATE ON public.totals_projection DEFERRABLE INITIALLY DEFERRED
                 FOR EACH ROW EXECUTE FUNCTION disconnect_rebuild();",
        )
        .execute(&pool)
        .await
        .unwrap();
        let deadline = std::time::Duration::from_secs(5);
        let error = tokio::time::timeout(deadline, Box::pin(adapter.rebuild()))
            .await
            .expect("the interrupted commit must return")
            .unwrap_err();
        let super::CatchUpError::Publish(PublishError::UnknownCommit(unknown)) = error else {
            panic!("expected an unknown commit after backend termination: {error:?}");
        };
        let driver = std::error::Error::source(&unknown)
            .and_then(|source| source.downcast_ref::<sqlx::Error>())
            .expect("preserve the driver error from the interrupted commit");
        assert_eq!(
            driver
                .as_database_error()
                .and_then(sqlx::error::DatabaseError::code)
                .as_deref(),
            Some("57P01"),
        );

        tokio::time::timeout(
            deadline,
            Box::pin(async {
                let attempts: (i64, bool) =
                    sqlx::query_as("SELECT last_value, is_called FROM rebuild_commit_attempts")
                        .fetch_one(&pool)
                        .await
                        .unwrap();
                assert_eq!(attempts, (1, true));
                assert_eq!(adapter.load().await.unwrap(), Some(original.clone()));

                sqlx::query("DROP TRIGGER disconnect_rebuild ON public.totals_projection")
                    .execute(&pool)
                    .await
                    .unwrap();
                let published = adapter.rebuild().await.unwrap();
                assert_eq!(published.version.0.get(), 2);
                assert_eq!(published.state, original.state);
                assert_eq!(adapter.load().await.unwrap(), Some(published));
            }),
        )
        .await
        .expect("rollback inspection and retry must complete");
    }

    #[sqlx::test(migrations = false)]
    async fn rebuild_rejects_configuration_drift_at_publish_without_advancing_state(pool: PgPool) {
        use event_sorcery::projection_processor::{CatchUpError, RegistrationToken};

        provision(&pool).await;
        let definition = super::ProjectionConfiguration {
            inputs: json!({"multiplier": 2, "legacy_prefix": "restored:"}),
            revision: "weighted-notes".to_owned(),
            ..configuration()
        };
        sqlx::query(
            "INSERT INTO public.projection_configuration (revision, inputs) VALUES ($1, $2)",
        )
        .bind(&definition.revision)
        .bind(&definition.inputs)
        .execute(&pool)
        .await
        .unwrap();
        let register = |revision: &str| {
            sqlx::query(
                "UPDATE public.projection_registry SET configuration_revision = $1
                 WHERE projection_id = $2",
            )
            .bind(revision.to_owned())
            .bind(ID)
            .execute(&pool)
        };
        assert_eq!(
            register(&definition.revision)
                .await
                .unwrap()
                .rows_affected(),
            1
        );

        let backend = crate::PostgresBackend { pool: pool.clone() };
        let writer =
            event_sorcery::StoreBuilder::<crate::backend::tests::Note<1>, _>::with_backend(backend)
                .build()
                .await
                .unwrap();
        let uuid = "4647b956-0af1-47fd-89a0-6a17f81e3d4c".parse().unwrap();
        let generation = FeedGeneration::from_storage(uuid);
        sqlx::raw_sql(
            "INSERT INTO committed_feed_lifecycle (generation)
                 VALUES ('4647b956-0af1-47fd-89a0-6a17f81e3d4c');
             INSERT INTO committed_feed_anchor (generation)
                 SELECT generation FROM committed_feed_lifecycle;",
        )
        .execute(&pool)
        .await
        .unwrap();
        let note = "note".to_owned();
        writer.send(&note, "first".to_owned()).await.unwrap();
        writer.send(&note, "second".to_owned()).await.unwrap();
        assert_eq!(
            sqlx::query(
                "UPDATE events SET event_version = '0', payload = $1
                 WHERE aggregate_type = 'NativeNote' AND aggregate_id = $2 AND sequence = 2",
            )
            .bind(json!({"legacy_text": "x"}))
            .bind(&note)
            .execute(&pool)
            .await
            .unwrap()
            .rows_affected(),
            1
        );

        let first = CommittedPosition::from_storage(uuid, 1).unwrap();
        let second = CommittedPosition::from_storage(uuid, 2).unwrap();
        super::publish_first(
            &pool,
            ID,
            TOKEN,
            &FirstCheckpoint {
                generation,
                position: Some(first),
                payload: json!(41),
            },
            &definition,
        )
        .await
        .unwrap();
        let paused = PausedReader {
            reader: crate::PostgresEventRepository { pool: pool.clone() },
            pause_at: second,
            waiting: tokio::sync::Notify::new(),
            resume: tokio::sync::Notify::new(),
        };
        let adapter = super::PostgresProjectionAdapter::bind(
            pool.clone(),
            ID,
            RegistrationToken(TOKEN.parse().unwrap()),
            &paused,
            std::num::NonZeroUsize::MIN,
            definition,
            recover_weighted_notes,
        )
        .await
        .unwrap();
        let persisted = || {
            sqlx::query_as::<_, (Value, Option<i64>, i64, String)>(
                "SELECT payload, checkpoint_position, write_version, configuration_revision
                 FROM public.totals_projection WHERE projection_id = $1",
            )
            .bind(ID)
            .fetch_one(&pool)
        };
        let original = (json!(41), Some(1), 1, "weighted-notes".to_owned());
        assert_eq!(persisted().await.unwrap(), original);

        let outcome = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            let mut pending = std::pin::pin!(adapter.rebuild());
            tokio::select! {
                outcome = &mut pending => panic!("rebuild finished before configuration drift: {outcome:?}"),
                () = paused.waiting.notified() => {},
            }
            assert_eq!(persisted().await.unwrap(), original);
            // Keep the token and row untouched to isolate the configuration check.
            assert_eq!(register("initial").await.unwrap().rows_affected(), 1);
            paused.resume.notify_one();
            pending.await
        })
        .await
        .expect("rebuild must reach publication");
        assert!(matches!(
            outcome.unwrap_err(),
            CatchUpError::Publish(PublishError::IncompatibleConfiguration)
        ));
        assert_eq!(persisted().await.unwrap(), original);

        // Restore the fixture's binding and prove the same legacy input can rebuild.
        assert_eq!(register("weighted-notes").await.unwrap().rows_affected(), 1);
        let rebuilt = tokio::time::timeout(std::time::Duration::from_secs(5), Box::pin(async {
            let mut pending = std::pin::pin!(adapter.rebuild());
            tokio::select! {
                outcome = &mut pending => panic!("recovery finished before the final page: {outcome:?}"),
                () = paused.waiting.notified() => {},
            }
            paused.resume.notify_one();
            pending.await.unwrap()
        }))
        .await
        .expect("rebuild after restoring configuration must complete");
        assert_eq!(rebuilt.state.payload, json!(30));
        assert_eq!(rebuilt.state.checkpoint, Some(second));
        assert_eq!(rebuilt.version.0.get(), 2);
        assert_eq!(
            persisted().await.unwrap(),
            (json!(30), Some(2), 2, "weighted-notes".to_owned())
        );

        let rebuilt = tokio::time::timeout(std::time::Duration::from_secs(5), Box::pin(async {
            let mut pending = std::pin::pin!(adapter.rebuild());
            tokio::select! {
                outcome = &mut pending => panic!("rebuild finished before the append: {outcome:?}"),
                () = paused.waiting.notified() => {},
            }
            writer.send(&note, "tail".to_owned()).await.unwrap();
            paused.resume.notify_one();
            pending.await.unwrap()
        }))
        .await
        .expect("append and rebuild through the captured head must complete");
        assert_eq!(rebuilt.state.checkpoint, Some(second));
        assert_eq!(rebuilt.state.payload, json!(30));
        assert_eq!(rebuilt.version.0.get(), 3);
        assert_eq!(adapter.load().await.unwrap(), Some(rebuilt));

        let caught_up = adapter.catch_up().await.unwrap();
        let third = CommittedPosition::from_storage(uuid, 3).unwrap();
        assert_eq!(caught_up.state.checkpoint, Some(third));
        assert_eq!(caught_up.state.payload, json!(38));
        assert_eq!(caught_up.version.0.get(), 4);
        assert_eq!(adapter.catch_up().await.unwrap(), caught_up);
    }

    #[sqlx::test(migrations = false)]
    async fn committed_rebuild_without_acknowledgement_is_visible_on_reread(pool: PgPool) {
        provision(&pool).await;
        let generation =
            FeedGeneration::from_storage("4647b956-0af1-47fd-89a0-6a17f81e3d4c".parse().unwrap());
        let token = event_sorcery::projection_processor::RegistrationToken(TOKEN.parse().unwrap());
        let repository = crate::PostgresEventRepository { pool: pool.clone() };
        sqlx::raw_sql(
            "INSERT INTO public.committed_feed_lifecycle (generation)
                 VALUES ('4647b956-0af1-47fd-89a0-6a17f81e3d4c');
             INSERT INTO public.committed_feed_anchor (generation)
                 SELECT generation FROM public.committed_feed_lifecycle;",
        )
        .execute(&pool)
        .await
        .unwrap();
        repository
            .enqueue(event_sorcery::JobSeed::new(
                event_sorcery::JobId::new(),
                "fixture",
                json!({}),
                0,
            ))
            .await
            .unwrap();
        let event_sorcery::CommittedHead::At(head) =
            event_sorcery::CommittedEventReader::committed_head(&repository)
                .await
                .unwrap()
        else {
            panic!("enqueue must advance the committed feed");
        };
        publish_first(
            &pool,
            ID,
            TOKEN,
            &FirstCheckpoint {
                generation,
                position: None,
                payload: json!(41),
            },
        )
        .await
        .unwrap();
        let bind = |pool| {
            super::PostgresProjectionAdapter::bind(
                pool,
                ID,
                token,
                crate::PostgresEventRepository {
                    pool: repository.pool.clone(),
                },
                std::num::NonZeroUsize::MIN,
                configuration(),
                |_| recover_without_upcasters(Totals),
            )
        };
        let observer = bind(pool.clone()).await.unwrap();
        let initial = observer.load().await.unwrap().unwrap();
        assert_eq!(initial.state.payload, json!(41));
        assert_eq!(initial.state.checkpoint, None);
        let listener = tokio::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let upstream = pool.connect_options();
        let options = sqlx::postgres::PgConnectOptions::new()
            .host("127.0.0.1")
            .port(listener.local_addr().unwrap().port())
            .username(upstream.get_username())
            .database(upstream.get_database().unwrap())
            .ssl_mode(sqlx::postgres::PgSslMode::Disable);
        let exchange = async {
            let (client, _) = listener.accept().await.unwrap();
            let port = upstream.get_port();
            // Allow the bind and rebuild's read commits; drop only publication's response.
            if let Some(directory) = upstream.get_socket() {
                let socket = directory.join(format!(".s.PGSQL.{port}"));
                let server = tokio::net::UnixStream::connect(socket).await.unwrap();
                lose_commit_response(client, server, 2).await
            } else {
                let server = tokio::net::TcpStream::connect((upstream.get_host(), port))
                    .await
                    .unwrap();
                lose_commit_response(client, server, 2).await
            }
        };
        let rebuild = async {
            let relayed = sqlx::postgres::PgPoolOptions::new()
                .max_connections(1)
                .connect_with(options)
                .await
                .unwrap();
            bind(relayed).await.unwrap().rebuild().await
        };
        let (response, outcome) = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            Box::pin(async { tokio::join!(exchange, rebuild) }),
        )
        .await
        .unwrap();
        response.expect("PostgreSQL must acknowledge the publication to the relay");
        let error = outcome.unwrap_err();
        let publication = std::error::Error::source(&error)
            .and_then(|source| source.downcast_ref::<PublishError>())
            .expect("rebuild must expose the typed publication error");
        assert!(matches!(publication, PublishError::UnknownCommit(_)));
        let uncertain = std::error::Error::source(publication)
            .and_then(|source| source.downcast_ref::<crate::UnknownCommitOutcome>())
            .expect("publication must preserve the typed uncertain outcome");
        assert!(matches!(
            std::error::Error::source(uncertain)
                .and_then(|source| source.downcast_ref::<sqlx::Error>()),
            Some(sqlx::Error::Io(_))
        ));
        let durable = observer.load().await.unwrap().unwrap();
        assert_eq!(durable.version.0.get(), 2);
        assert_eq!(durable.state.generation, generation);
        assert_eq!(durable.state.checkpoint, Some(head));
        assert_eq!(durable.state.payload, json!(0));
        assert_eq!(observer.rebuild().await.unwrap().version.0.get(), 3);
    }

    struct RejectNotes;

    #[derive(Debug, thiserror::Error)]
    #[error("note rejected by projection")]
    struct RejectedNote;

    impl event_sorcery::Dependent for RejectNotes {
        type Dependencies = event_sorcery::deps![crate::backend::tests::Note<1>];
    }

    impl event_sorcery::Projection for RejectNotes {
        type Payload = u64;
        type Error = RejectedNote;

        fn apply(
            &self,
            _payload: &u64,
            _event: <Self::Dependencies as event_sorcery::EntityList>::Event,
        ) -> Result<u64, Self::Error> {
            Err(RejectedNote)
        }
    }

    #[sqlx::test(migrations = false)]
    async fn rebuild_decode_and_fold_errors_preserve_the_published_row(pool: PgPool) {
        use event_sorcery::projection_processor::{CatchUpError, ReplayError};

        crate::MIGRATOR.run(&pool).await.unwrap();
        provision(&pool).await;
        let backend = crate::PostgresBackend { pool: pool.clone() };
        let store =
            event_sorcery::StoreBuilder::<crate::backend::tests::Note<1>, _>::with_backend(backend)
                .build()
                .await
                .unwrap();
        store
            .send(&"note".to_owned(), "text".to_owned())
            .await
            .unwrap();
        let generation_text = "4647b956-0af1-47fd-89a0-6a17f81e3d4c";
        let uuid = generation_text.parse().unwrap();
        let position = CommittedPosition::from_storage(uuid, 2).unwrap();
        let generation = FeedGeneration::from_storage(uuid);
        sqlx::raw_sql(
            "INSERT INTO committed_feed_lifecycle (generation)
                 VALUES ('4647b956-0af1-47fd-89a0-6a17f81e3d4c');
             INSERT INTO committed_feed_anchor (generation, position)
                 SELECT generation, 2 FROM committed_feed_lifecycle;
             INSERT INTO committed_events
                 (generation, position, aggregate_type, aggregate_id, sequence)
                 SELECT lifecycle.generation, 2, events.aggregate_type, events.aggregate_id,
                        events.sequence
                 FROM events CROSS JOIN committed_feed_lifecycle lifecycle
                 WHERE events.aggregate_type = 'NativeNote' AND events.aggregate_id = 'note';",
        )
        .execute(&pool)
        .await
        .unwrap();
        publish_first(
            &pool,
            ID,
            TOKEN,
            &FirstCheckpoint {
                generation,
                position: None,
                payload: json!(41),
            },
        )
        .await
        .unwrap();
        let adapter = super::PostgresProjectionAdapter::bind(
            pool.clone(),
            ID,
            event_sorcery::projection_processor::RegistrationToken(TOKEN.parse().unwrap()),
            crate::PostgresEventRepository { pool: pool.clone() },
            std::num::NonZeroUsize::MIN,
            configuration(),
            |_| recover_without_upcasters(RejectNotes),
        )
        .await
        .unwrap();
        let original = adapter.load().await.unwrap();
        assert!(matches!(adapter.rebuild().await.unwrap_err(),
            CatchUpError::Replay(ReplayError::Fold { position: failed, source: RejectedNote })
                if failed == position
        ));
        assert_eq!(adapter.load().await.unwrap(), original);

        sqlx::query("UPDATE events SET event_version = 'unsupported' WHERE aggregate_type = 'NativeNote' AND aggregate_id = 'note'")
            .execute(&pool).await.unwrap();
        assert!(matches!(adapter.rebuild().await.unwrap_err(),
            CatchUpError::Replay(ReplayError::Decode {
                position: failed, source,
            }) if failed == position && matches!(*source, event_sorcery::DependencyDecodeError::UnsupportedVersion { .. })
        ));
        assert_eq!(adapter.load().await.unwrap(), original);
    }

    #[sqlx::test(migrations = false)]
    async fn rebuild_rejects_invalid_durable_configuration_without_publishing(pool: PgPool) {
        provision(&pool).await;
        let generation =
            FeedGeneration::from_storage("4647b956-0af1-47fd-89a0-6a17f81e3d4c".parse().unwrap());
        let adapter = super::PostgresProjectionAdapter::bind(
            pool.clone(),
            ID,
            event_sorcery::projection_processor::RegistrationToken(TOKEN.parse().unwrap()),
            EmptyFeed(generation),
            std::num::NonZeroUsize::MIN,
            configuration(),
            |_| recover_without_upcasters(Totals),
        )
        .await
        .unwrap();
        let checkpoint = CommittedPosition::from_storage(
            "4647b956-0af1-47fd-89a0-6a17f81e3d4c".parse().unwrap(),
            9,
        )
        .unwrap();
        super::publish_first(
            &pool,
            ID,
            TOKEN,
            &FirstCheckpoint {
                generation,
                position: Some(checkpoint),
                payload: json!(41),
            },
            &configuration(),
        )
        .await
        .unwrap();
        let original = adapter.load().await.unwrap().unwrap();
        assert_eq!(original.state.checkpoint, Some(checkpoint));
        assert!(matches!(
            adapter.rebuild().await.unwrap_err(),
            super::CatchUpError::IncompatibleCheckpoint
        ));
        assert_eq!(adapter.load().await.unwrap(), Some(original));

        let persisted = || {
            sqlx::query_as::<_, (serde_json::Value, Option<i64>, i64)>(
                "SELECT payload, checkpoint_position, write_version
             FROM public.totals_projection WHERE projection_id = $1",
            )
            .bind(ID)
            .fetch_one(&pool)
        };
        let expected = (json!(41), Some(9), 1);
        assert_eq!(persisted().await.unwrap(), expected);

        sqlx::query(
            "UPDATE public.projection_registry SET schema_version = 2 WHERE projection_id = $1",
        )
        .bind(ID)
        .execute(&pool)
        .await
        .unwrap();
        assert!(matches!(
            adapter.rebuild().await.unwrap_err(),
            event_sorcery::projection_processor::CatchUpError::Load(
                PublishError::IncompatibleConfiguration
            )
        ));
        assert_eq!(persisted().await.unwrap(), expected);

        // Simulate an incomplete restore in the isolated database, not a supported mutation.
        sqlx::raw_sql(
            "UPDATE public.projection_registry SET schema_version = 1;
             DROP TRIGGER projection_configuration_immutable ON public.projection_configuration;
             DELETE FROM public.projection_configuration WHERE revision = 'initial';",
        )
        .execute(&pool)
        .await
        .unwrap();
        assert!(matches!(
            adapter.rebuild().await.unwrap_err(),
            event_sorcery::projection_processor::CatchUpError::Load(
                PublishError::MissingConfiguration
            )
        ));
        assert_eq!(persisted().await.unwrap(), expected);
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
    async fn rebuild_replaces_an_unreadable_checkpoint_after_reopening(pool: PgPool) {
        provision(&pool).await;
        let configuration = || super::ProjectionConfiguration {
            revision: "recovery-notes".to_owned(),
            inputs: json!({"multiplier": 2, "legacy_prefix": "restored:"}),
            ..configuration()
        };
        let setup = configuration();
        sqlx::query("INSERT INTO public.projection_configuration VALUES ($1, $2)")
            .bind(&setup.revision)
            .bind(&setup.inputs)
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("UPDATE public.projection_registry SET configuration_revision = $1")
            .bind(&setup.revision)
            .execute(&pool)
            .await
            .unwrap();
        let writer =
            event_sorcery::StoreBuilder::<crate::backend::tests::Note<1>, _>::with_backend(
                crate::PostgresBackend { pool: pool.clone() },
            )
            .build()
            .await
            .unwrap();
        let uuid = "4647b956-0af1-47fd-89a0-6a17f81e3d4c".parse().unwrap();
        let generation = FeedGeneration::from_storage(uuid);
        sqlx::raw_sql(
            "INSERT INTO public.committed_feed_lifecycle (generation)
                 VALUES ('4647b956-0af1-47fd-89a0-6a17f81e3d4c');
             INSERT INTO public.committed_feed_anchor (generation)
                 SELECT generation FROM public.committed_feed_lifecycle;",
        )
        .execute(&pool)
        .await
        .unwrap();
        writer
            .send(&"note".to_owned(), "retained".to_owned())
            .await
            .unwrap();
        super::publish_first(
            &pool,
            ID,
            TOKEN,
            &FirstCheckpoint {
                generation,
                position: None,
                payload: json!("invalid"),
            },
            &setup,
        )
        .await
        .unwrap();

        let token = super::RegistrationToken(TOKEN.parse().unwrap());
        let limit = std::num::NonZeroUsize::MIN;
        let definition = || super::VersionedDefinition {
            schema_version: std::num::NonZeroU64::MIN,
            revision: "recovery-notes",
            recover: recover_weighted_notes,
        };
        let bind = || {
            super::PostgresProjectionAdapter::bind_to_store(
                pool.clone(),
                ID,
                token,
                limit,
                configuration(),
                definition(),
            )
        };
        assert!(
            matches!(bind().await, Err(PublishError::SavedPayload(source)) if source.is_data())
        );
        let stale_token = super::RegistrationToken(ID.parse().unwrap());
        assert!(matches!(
            super::load_checkpoint_for_recovery(pool.clone(), ID, stale_token, configuration())
                .await,
            Err(PublishError::Stale)
        ));
        let raw = super::load_checkpoint_for_recovery(pool.clone(), ID, token, configuration())
            .await
            .unwrap()
            .expect("recovery can read the existing row even when normal binding refuses it");
        assert_eq!(raw.version.0.get(), 1);
        assert_eq!(raw.state.generation, generation);
        assert_eq!(raw.state.checkpoint, None);
        assert_eq!(raw.state.payload, json!("invalid"));
        sqlx::query(
            "UPDATE public.totals_projection SET payload = '1e400'::jsonb WHERE projection_id = $1",
        )
        .bind(ID)
        .execute(&pool)
        .await
        .unwrap();
        let inspection =
            super::load_checkpoint_for_recovery(pool.clone(), ID, token, configuration()).await;
        assert!(matches!(
            inspection,
            Err(PublishError::Storage(sqlx::Error::ColumnDecode { .. }))
        ));
        let rebuilt = super::PostgresProjectionAdapter::rebuild_in_store(
            pool.clone(),
            ID,
            token,
            limit,
            configuration(),
            definition(),
        )
        .await
        .unwrap();
        assert_eq!(rebuilt.version.0.get(), 2);
        assert_eq!(rebuilt.state.generation, generation);
        assert_eq!(
            rebuilt.state.checkpoint,
            Some(CommittedPosition::from_storage(uuid, 1).unwrap())
        );
        assert_eq!(rebuilt.state.payload, json!(16));
        assert_eq!(bind().await.unwrap().load().await.unwrap(), Some(rebuilt));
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
        let rebuilt = adapter.rebuild().await.unwrap();
        assert_eq!(rebuilt.version.0.get(), 2);
        assert_eq!(rebuilt.state, row.state);
        assert_eq!(adapter.load().await.unwrap(), Some(rebuilt));
    }

    #[sqlx::test(migrations = false)]
    async fn rebuild_publishes_the_first_checkpoint(pool: PgPool) {
        provision(&pool).await;
        let generation =
            FeedGeneration::from_storage("4647b956-0af1-47fd-89a0-6a17f81e3d4c".parse().unwrap());
        let adapter = super::PostgresProjectionAdapter::bind(
            pool,
            ID,
            super::RegistrationToken(TOKEN.parse().unwrap()),
            EmptyFeed(generation),
            std::num::NonZeroUsize::MIN,
            configuration(),
            |_| recover_without_upcasters(Totals),
        )
        .await
        .unwrap();
        assert_eq!(adapter.load().await.unwrap(), None);
        let rebuilt = adapter.rebuild().await.unwrap();
        assert_eq!(rebuilt.version.0.get(), 1);
        assert_eq!(rebuilt.state.generation, generation);
        assert_eq!(rebuilt.state.checkpoint, None);
        assert_eq!(rebuilt.state.payload, json!(0));
        assert_eq!(adapter.load().await.unwrap(), Some(rebuilt));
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
                ID,
                event_sorcery::projection_processor::RegistrationToken(TOKEN.parse().unwrap()),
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
