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

use serde_json::Value;
use sqlx::postgres::PgRow;
use sqlx::{AssertSqlSafe, FromRow, PgConnection, PgPool, Row};
use std::num::{NonZeroU64, NonZeroUsize};
use thiserror::Error;

use event_sorcery::projection_processor::{
    Candidate, CatchUpError, ProjectionId, PublishedCheckpoint, PublishedRow, RegistrationToken,
    ReplayDriver, ReplayError, ReplayStep, RowFence, WriteVersion,
};
use event_sorcery::{
    CommittedEventRef, CommittedHead, CommittedPosition, CommittedReadError, DependencyDecoder,
    FeedGeneration, HistoryFault, Projection,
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

struct MatchedDefinition<Model: Projection> {
    configuration: ProjectionConfiguration,
    recover: fn(Value) -> Result<RecoveredDefinition<Model>, PublishError>,
}

impl<Model: Projection> VersionedDefinition<Model> {
    fn match_configuration(
        self,
        configuration: ProjectionConfiguration,
    ) -> Result<MatchedDefinition<Model>, PublishError> {
        if configuration.schema_version != self.schema_version
            || configuration.revision != self.revision
        {
            return Err(PublishError::IncompatibleConfiguration);
        }
        Ok(MatchedDefinition {
            configuration,
            recover: self.recover,
        })
    }
}

enum FeedReader {
    Live(crate::PostgresEventRepository),
    #[cfg(test)]
    Paused(std::sync::Arc<tests::PausedReader>),
    #[cfg(test)]
    Empty(FeedGeneration),
}

impl FeedReader {
    async fn committed_head(&self) -> Result<CommittedHead, CommittedReadError<sqlx::Error>> {
        match self {
            Self::Live(reader) => reader.committed_head().await,
            #[cfg(test)]
            Self::Paused(paused) => paused.reader.committed_head().await,
            #[cfg(test)]
            Self::Empty(generation) => Ok(CommittedHead::Empty {
                generation: *generation,
            }),
        }
    }

    async fn read_committed(
        &self,
        after: Option<CommittedPosition>,
        through: CommittedPosition,
        limit: NonZeroUsize,
    ) -> Result<Vec<CommittedEventRef>, CommittedReadError<sqlx::Error>> {
        match self {
            Self::Live(reader) => reader.read_committed(after, through, limit).await,
            #[cfg(test)]
            Self::Paused(paused) => paused.reader.read_committed(after, through, limit).await,
            #[cfg(test)]
            Self::Empty(_) => Err(CommittedReadError::InvalidRange),
        }
    }

    async fn load_committed(
        &self,
        reference: &CommittedEventRef,
    ) -> Result<cqrs_es::persist::SerializedEvent, CommittedReadError<sqlx::Error>> {
        match self {
            Self::Live(reader) => reader.load_committed(reference).await,
            #[cfg(test)]
            Self::Paused(paused) => {
                if reference.position == paused.pause_at {
                    paused.waiting.notify_one();
                    paused.resume.notified().await;
                }
                paused.reader.load_committed(reference).await
            }
            #[cfg(test)]
            Self::Empty(_) => Err(CommittedReadError::InvalidRange),
        }
    }
}

async fn drive_replay<Model: Projection>(
    mut driver: ReplayDriver<'_, Model>,
    reader: &FeedReader,
    store: &CheckpointStore,
    token: RegistrationToken,
) -> Result<PublishedRow, CatchUpError<sqlx::Error, PublishError, Model::Error>>
where
    Model::Payload: PartialEq,
{
    use ReplayStep::{Complete, Publish, ReadPage};

    loop {
        match driver.next_step()? {
            ReadPage(request) => {
                let page = reader
                    .read_committed(request.after, request.through, request.limit)
                    .await
                    .map_err(|source| ReplayError::Page {
                        through: request.through,
                        source,
                    })?;

                if let Some(mut fold) = driver.begin_page(request, page)? {
                    while let Some(reference) = fold.next_reference() {
                        let position = reference.position;
                        let stored = reader
                            .load_committed(reference)
                            .await
                            .map_err(|source| ReplayError::Envelope { position, source })?;

                        fold.apply_envelope(stored)?;
                    }
                    fold.finish()?;
                }
            }
            Publish { fence, candidate } => {
                let version = store
                    .publish(token, fence, candidate)
                    .await
                    .map_err(CatchUpError::Publish)?;

                driver.confirm_published(version);
            }
            Complete(row) => return Ok(row),
        }
    }
}

/// Catch-up adapter bound to one PostgreSQL registration and deterministic definition.
pub struct PostgresProjectionAdapter<Model: Projection> {
    store: CheckpointStore,
    token: RegistrationToken,
    reader: FeedReader,
    model: Model,
    decoder: DependencyDecoder<Model::Dependencies>,
    limit: NonZeroUsize,
}

impl<Model: Projection> PostgresProjectionAdapter<Model> {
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
        let MatchedDefinition {
            configuration,
            recover,
        } = definition.match_configuration(configuration)?;

        let reader = FeedReader::Live(crate::PostgresEventRepository { pool: pool.clone() });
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
        projection_id: ProjectionId,
        token: RegistrationToken,
        limit: NonZeroUsize,
        configuration: ProjectionConfiguration,
        definition: VersionedDefinition<Model>,
    ) -> Result<PublishedRow, CatchUpError<sqlx::Error, PublishError, Model::Error>>
    where
        Model::Payload: PartialEq,
    {
        let reader = FeedReader::Live(crate::PostgresEventRepository { pool: pool.clone() });
        let (store, RecoveredDefinition { model, decoder }) = async {
            let MatchedDefinition {
                configuration,
                recover,
            } = definition.match_configuration(configuration)?;

            let store = CheckpointStore {
                pool,
                projection_id,
                configuration,
            };

            let inputs = store.load_inputs(token).await?;
            let recovered = recover(inputs)?;
            Ok((store, recovered))
        }
        .await
        .map_err(CatchUpError::Load)?;

        let original = store
            .load_checkpoint(token)
            .await
            .map_err(CatchUpError::Load)?;
        let head = reader.committed_head().await?;
        let driver = ReplayDriver::rebuild(original, head, &model, &decoder, limit)?;
        drive_replay(driver, &reader, &store, token).await
    }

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
        reader: FeedReader,
        limit: NonZeroUsize,
        configuration: ProjectionConfiguration,
        recover: fn(Value) -> Result<RecoveredDefinition<Model>, PublishError>,
    ) -> Result<Self, PublishError> {
        let store = CheckpointStore {
            pool,
            projection_id,
            configuration,
        };

        let (inputs, row) = store.load_with_inputs(token).await?;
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
    ) -> Result<PublishedRow, CatchUpError<sqlx::Error, PublishError, Model::Error>>
    where
        Model::Payload: PartialEq,
    {
        let original = self
            .store
            .load_checkpoint(self.token)
            .await
            .map_err(CatchUpError::Load)?;

        let head = self.reader.committed_head().await?;
        let driver = ReplayDriver::rebuild(original, head, &self.model, &self.decoder, self.limit)?;

        drive_replay(driver, &self.reader, &self.store, self.token).await
    }

    /// Catch up through the committed feed boundary captured by the processor.
    ///
    /// Earlier confirmed pages remain durable if a later publication fails. If commit
    /// is unacknowledged or the future is dropped during commit, reread durable state
    /// before retrying. A matching row does not identify the attempt that wrote it.
    pub async fn catch_up(
        &self,
    ) -> Result<PublishedRow, CatchUpError<sqlx::Error, PublishError, Model::Error>>
    where
        Model::Payload: PartialEq,
    {
        let row = self
            .store
            .load(self.token)
            .await
            .map_err(CatchUpError::Load)?;

        let head = self.reader.committed_head().await?;
        let driver = ReplayDriver::catch_up(row, head, &self.model, &self.decoder, self.limit)?;
        drive_replay(driver, &self.reader, &self.store, self.token).await
    }
}

/// Read durable checkpoint metadata without selecting or decoding the payload.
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
    projection_id: ProjectionId,
    token: RegistrationToken,
    configuration: ProjectionConfiguration,
) -> Result<Option<PublishedCheckpoint>, PublishError> {
    let store = CheckpointStore {
        pool,
        projection_id,
        configuration,
    };

    store.load_checkpoint(token).await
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

impl CheckpointStore {
    async fn load_inputs(&self, token: RegistrationToken) -> Result<Value, PublishError> {
        let mut transaction = self.pool.begin().await?;
        let (_, inputs) = lock_registration(&mut transaction, self.projection_id)
            .await?
            .authorize(token)?
            .recover_configuration(&mut transaction, &self.configuration)
            .await?;

        transaction.commit().await?;
        Ok(inputs)
    }

    async fn load_with_inputs(
        &self,
        token: RegistrationToken,
    ) -> Result<(Value, Option<PublishedRow>), PublishError> {
        let mut transaction = self.pool.begin().await?;
        let (binding, inputs) = lock_registration(&mut transaction, self.projection_id)
            .await?
            .authorize(token)?
            .recover_configuration(&mut transaction, &self.configuration)
            .await?;

        let row = read_row(&mut transaction, self.projection_id, binding.active()).await?;
        transaction.commit().await?;
        Ok((inputs, row.map(SavedCheckpoint::into_published)))
    }
}

impl CheckpointStore {
    async fn load(&self, token: RegistrationToken) -> Result<Option<PublishedRow>, PublishError> {
        let mut transaction = self.pool.begin().await?;
        let binding = lock_registration(&mut transaction, self.projection_id)
            .await?
            .authorize(token)?
            .bind_configuration(&mut transaction, &self.configuration)
            .await?;

        let row = read_row(&mut transaction, self.projection_id, binding.active()).await?;
        transaction.commit().await?;
        Ok(row.map(SavedCheckpoint::into_published))
    }

    async fn load_checkpoint(
        &self,
        token: RegistrationToken,
    ) -> Result<Option<PublishedCheckpoint>, PublishError> {
        let mut transaction = self.pool.begin().await?;
        let binding = lock_registration(&mut transaction, self.projection_id)
            .await?
            .authorize(token)?
            .bind_configuration(&mut transaction, &self.configuration)
            .await?;

        let row = read_checkpoint(&mut transaction, self.projection_id, binding.active()).await?;
        transaction.commit().await?;
        Ok(row)
    }

    async fn publish(
        &self,
        token: RegistrationToken,
        fence: RowFence,
        candidate: Candidate,
    ) -> Result<WriteVersion, PublishError> {
        use RowFence::{Absent, At};

        let candidate = CheckpointCandidate {
            generation: candidate.generation,
            position: candidate.checkpoint,
            payload: candidate.payload,
        };

        match fence {
            Absent => {
                publish_first(
                    &self.pool,
                    self.projection_id,
                    token,
                    &candidate,
                    &self.configuration,
                )
                .await
            }
            At(observed) => {
                advance_checkpoint(
                    &self.pool,
                    self.projection_id,
                    token,
                    observed,
                    &candidate,
                    &self.configuration,
                )
                .await
            }
        }
    }
}

fn storage_version(version: WriteVersion) -> Result<i64, PublishError> {
    let WriteVersion(version) = version;
    let Ok(raw) = i64::try_from(version.get()) else {
        return Err(PublishError::IncompatibleRow);
    };
    Ok(raw)
}

fn parse_write_version(version: i64) -> Result<WriteVersion, PublishError> {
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
) -> Result<WriteVersion, PublishError> {
    let mut transaction = pool.begin().await?;
    let binding = lock_registration(&mut transaction, projection_id)
        .await?
        .authorize(token)?
        .bind_configuration(&mut transaction, configuration)
        .await?;

    let active = binding.active();
    let position = storage_position(candidate)?;
    let generation = serde_json::to_value(candidate.generation)?;
    let QualifiedProjectionTable(table) = &active.table;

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
        .bind(active.schema_version.raw)
        .bind(&active.configuration_revision)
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
    let version = verify_stored_checkpoint(
        &mut transaction,
        projection_id,
        active,
        WriteVersion(NonZeroU64::MIN),
        candidate,
    )
    .await?;

    transaction
        .commit()
        .await
        .map_err(classify_publication_commit)?;
    Ok(version)
}

#[derive(sqlx::FromRow)]
struct RegistrationRow {
    token: String,
    retired: bool,
    table_schema: String,
    table_name: String,
    schema_version: i64,
    configuration_revision: String,
}

struct QualifiedProjectionTable(String);

#[derive(Clone, Copy)]
struct StorageSchemaVersion {
    value: NonZeroU64,
    raw: i64,
}

impl StorageSchemaVersion {
    fn parse(raw: i64) -> Option<Self> {
        let value = u64::try_from(raw).ok().and_then(NonZeroU64::new)?;
        Some(Self { value, raw })
    }
}

struct ActiveRegistration {
    table: QualifiedProjectionTable,
    schema_version: StorageSchemaVersion,
    configuration_revision: String,
}

struct BoundRegistration(ActiveRegistration);

impl BoundRegistration {
    fn active(&self) -> &ActiveRegistration {
        let Self(active) = self;
        active
    }
}

impl RegistrationRow {
    fn authorize(
        self,
        expected_token: RegistrationToken,
    ) -> Result<ActiveRegistration, PublishError> {
        if self.retired {
            return Err(PublishError::Retired);
        }
        let RegistrationToken(expected_token) = expected_token;
        if self.token != expected_token.to_string() {
            return Err(PublishError::Stale);
        }
        let schema_version = StorageSchemaVersion::parse(self.schema_version)
            .ok_or(PublishError::InvalidRegistration)?;

        let name = self.table_name.as_bytes();
        if self.table_schema.is_empty()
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
        Ok(ActiveRegistration {
            table: QualifiedProjectionTable(format!("{schema}.{table}")),
            schema_version,
            configuration_revision: self.configuration_revision,
        })
    }
}

impl ActiveRegistration {
    fn verified_revision<'a>(
        &'a self,
        expected: &ProjectionConfiguration,
    ) -> Result<&'a str, PublishError> {
        if self.schema_version.value != expected.schema_version
            || self.configuration_revision != expected.revision
        {
            return Err(PublishError::IncompatibleConfiguration);
        }
        Ok(&self.configuration_revision)
    }

    async fn bind_configuration(
        self,
        connection: &mut PgConnection,
        expected: &ProjectionConfiguration,
    ) -> Result<BoundRegistration, PublishError> {
        let revision = self.verified_revision(expected)?;
        let (matches,): (bool,) = sqlx::query_as(
            "SELECT inputs = $2::jsonb
             FROM public.projection_configuration WHERE revision = $1",
        )
        .bind(revision)
        .bind(&expected.inputs)
        .fetch_optional(connection)
        .await?
        .ok_or(PublishError::MissingConfiguration)?;

        if !matches {
            return Err(PublishError::IncompatibleConfiguration);
        }
        Ok(BoundRegistration(self))
    }

    async fn recover_configuration(
        self,
        connection: &mut PgConnection,
        expected: &ProjectionConfiguration,
    ) -> Result<(BoundRegistration, Value), PublishError> {
        let revision = self.verified_revision(expected)?;
        let (inputs, matches): (Option<Value>, bool) = sqlx::query_as(
            "SELECT CASE WHEN inputs = $2::jsonb THEN inputs END,
                    inputs = $2::jsonb
             FROM public.projection_configuration WHERE revision = $1",
        )
        .bind(revision)
        .bind(&expected.inputs)
        .fetch_optional(connection)
        .await?
        .ok_or(PublishError::MissingConfiguration)?;

        if !matches {
            return Err(PublishError::IncompatibleConfiguration);
        }
        let inputs = inputs.ok_or(PublishError::IncompatibleConfiguration)?;
        Ok((BoundRegistration(self), inputs))
    }
}

#[derive(Debug, PartialEq)]
struct SavedCheckpoint {
    version: WriteVersion,
    generation: FeedGeneration,
    position: Option<CommittedPosition>,
    payload: Value,
}

impl SavedCheckpoint {
    fn into_published(self) -> PublishedRow {
        PublishedRow {
            version: self.version,
            state: Candidate {
                generation: self.generation,
                checkpoint: self.position,
                payload: self.payload,
            },
        }
    }
}

#[cfg(test)]
async fn load_checkpoint(
    pool: &PgPool,
    projection_id: ProjectionId,
    token: RegistrationToken,
) -> Result<Option<SavedCheckpoint>, PublishError> {
    let mut transaction = pool.begin().await?;
    let active = lock_registration(&mut transaction, projection_id)
        .await?
        .authorize(token)?;

    let row = read_row(&mut transaction, projection_id, &active).await?;
    transaction.commit().await?;
    Ok(row)
}

// A trigger cannot pause after checkpoint readback but before COMMIT. Scope the
// cancellation hook to the publishing task so concurrent writers can still finish.
#[cfg(test)]
tokio::task_local! {
    static PAUSE_CHECKPOINT_COMMIT: std::sync::Arc<tokio::sync::Notify>;
}

async fn advance_checkpoint(
    pool: &PgPool,
    projection_id: ProjectionId,
    token: RegistrationToken,
    observed: WriteVersion,
    candidate: &CheckpointCandidate,
    configuration: &ProjectionConfiguration,
) -> Result<WriteVersion, PublishError> {
    let mut transaction = pool.begin().await?;
    let binding = lock_registration(&mut transaction, projection_id)
        .await?
        .authorize(token)?
        .bind_configuration(&mut transaction, configuration)
        .await?;

    let active = binding.active();
    let observed_storage = storage_version(observed)?;
    let row = read_checkpoint(&mut transaction, projection_id, active)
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
    let next_storage = observed_storage
        .checked_add(1)
        .ok_or(PublishError::VersionExhausted)?;

    let next_version = parse_write_version(next_storage)?;
    let QualifiedProjectionTable(table) = &active.table;
    let statement = format!(
        "UPDATE {table} SET write_version = $3, checkpoint_position = $4, payload = $5
         WHERE projection_id = $1 AND write_version = $2",
    );

    let written = sqlx::query(AssertSqlSafe(statement))
        .bind(projection_id.to_string())
        .bind(observed_storage)
        .bind(next_storage)
        .bind(position)
        .bind(&candidate.payload)
        .execute(&mut *transaction)
        .await?;

    match written.rows_affected() {
        0 => return Err(PublishError::Conflict),
        1 => (),
        count => return Err(PublishError::UnexpectedRowCount(count)),
    }
    let verified = verify_stored_checkpoint(
        &mut transaction,
        projection_id,
        active,
        next_version,
        candidate,
    )
    .await?;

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
    Ok(verified)
}

async fn verify_stored_checkpoint(
    transaction: &mut PgConnection,
    projection_id: ProjectionId,
    active: &ActiveRegistration,
    version: WriteVersion,
    candidate: &CheckpointCandidate,
) -> Result<WriteVersion, PublishError> {
    let stored = read_row(transaction, projection_id, active)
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
    Ok(stored.version)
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
) -> Result<RegistrationRow, PublishError> {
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
struct StoredCheckpoint {
    schema_version: i64,
    configuration_revision: String,
    write_version: i64,
    generation: Value,
    checkpoint_position: Option<i64>,
}

impl StoredCheckpoint {
    fn into_published(
        self,
        active: &ActiveRegistration,
    ) -> Result<PublishedCheckpoint, PublishError> {
        if self.schema_version != active.schema_version.raw
            || self.configuration_revision != active.configuration_revision
        {
            return Err(PublishError::IncompatibleRow);
        }
        let version = parse_write_version(self.write_version)?;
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
    projection_id: ProjectionId,
    table: &QualifiedProjectionTable,
    columns: CheckpointColumns,
) -> Result<Option<PgRow>, sqlx::Error> {
    use CheckpointColumns::{Metadata, WithPayload};

    let QualifiedProjectionTable(table) = table;
    let payload = match columns {
        Metadata => "",
        WithPayload => ", payload",
    };

    let statement = format!(
        "SELECT schema_version, configuration_revision, write_version,
                to_jsonb(feed_generation) AS generation, checkpoint_position{payload}
         FROM {table} WHERE projection_id = $1",
    );

    sqlx::query(AssertSqlSafe(statement))
        .bind(projection_id.to_string())
        .fetch_optional(connection)
        .await
}

async fn read_checkpoint(
    connection: &mut PgConnection,
    projection_id: ProjectionId,
    active: &ActiveRegistration,
) -> Result<Option<PublishedCheckpoint>, PublishError> {
    read_checkpoint_row(
        connection,
        projection_id,
        &active.table,
        CheckpointColumns::Metadata,
    )
    .await?
    .map(|row| StoredCheckpoint::from_row(&row)?.into_published(active))
    .transpose()
}

async fn read_row(
    connection: &mut PgConnection,
    projection_id: ProjectionId,
    active: &ActiveRegistration,
) -> Result<Option<SavedCheckpoint>, PublishError> {
    read_checkpoint_row(
        connection,
        projection_id,
        &active.table,
        CheckpointColumns::WithPayload,
    )
    .await?
    .map(|row| {
        let metadata = StoredCheckpoint::from_row(&row)?.into_published(active)?;
        Ok(SavedCheckpoint {
            version: metadata.version,
            generation: metadata.generation,
            position: metadata.checkpoint,
            payload: row.try_get("payload")?,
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

    use event_sorcery::projection_processor::{
        CatchUpError, ProjectionId, RegistrationToken, ReplayError, WriteVersion,
    };
    use event_sorcery::{CommittedPosition, FeedGeneration};

    use super::{CheckpointCandidate, PublishError, SavedCheckpoint, load_checkpoint};

    fn version(value: u64) -> WriteVersion {
        WriteVersion(std::num::NonZeroU64::new(value).unwrap())
    }

    async fn publish_first(
        pool: &PgPool,
        id: ProjectionId,
        token: RegistrationToken,
        candidate: &CheckpointCandidate,
    ) -> Result<WriteVersion, PublishError> {
        super::publish_first(pool, id, token, candidate, &configuration()).await
    }

    async fn advance_checkpoint(
        pool: &PgPool,
        id: ProjectionId,
        token: RegistrationToken,
        observed: WriteVersion,
        candidate: &CheckpointCandidate,
    ) -> Result<WriteVersion, PublishError> {
        super::advance_checkpoint(pool, id, token, observed, candidate, &configuration()).await
    }

    const ID: &str = "01ARZ3NDEKTSV4RRFFQ69G5FAV";
    const TOKEN: &str = "01ARZ3NDEKTSV4RRFFQ69G5FAW";

    fn projection_id() -> ProjectionId {
        ID.parse().unwrap()
    }

    fn registration_token() -> RegistrationToken {
        RegistrationToken(TOKEN.parse().unwrap())
    }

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
        let normalized = CheckpointCandidate {
            generation,
            position: Some(CommittedPosition::from_storage(uuid, 9).unwrap()),
            payload: json!({"amount": 1e17_f64}),
        };
        let first_failure =
            publish_first(&pool, projection_id(), registration_token(), &normalized).await;
        assert!(
            matches!(&first_failure, Err(PublishError::StoredPayloadMismatch)),
            "unexpected first publication: {first_failure:?}"
        );
        assert_eq!(
            load_checkpoint(&pool, projection_id(), registration_token())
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
            publish_first(&pool, projection_id(), registration_token(), &initial)
                .await
                .unwrap(),
            version(1)
        );
        let advance_failure = advance_checkpoint(
            &pool,
            projection_id(),
            registration_token(),
            version(1),
            &normalized,
        )
        .await;
        assert!(
            matches!(&advance_failure, Err(PublishError::StoredPayloadMismatch)),
            "unexpected advance: {advance_failure:?}"
        );
        let durable = load_checkpoint(&pool, projection_id(), registration_token())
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
            (version(1), generation, None, json!({"amount": 7}))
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

        let first = publish_first(&pool, projection_id(), registration_token(), &candidate).await;
        assert!(
            matches!(first, Err(PublishError::IncompatibleRow)),
            "{first:?}"
        );
        assert_eq!(
            load_checkpoint(&pool, projection_id(), registration_token())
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
            publish_first(&pool, projection_id(), registration_token(), &initial)
                .await
                .unwrap(),
            version(1)
        );
        let rewritten_generation = CheckpointCandidate {
            position: None,
            payload: json!({"total": 9}),
            ..candidate
        };
        for (field, candidate) in [("version", candidate), ("generation", rewritten_generation)] {
            let advance = advance_checkpoint(
                &pool,
                projection_id(),
                registration_token(),
                version(1),
                &candidate,
            )
            .await;
            assert!(
                matches!(advance, Err(PublishError::IncompatibleRow)),
                "rewritten {field}: {advance:?}"
            );
            assert_eq!(
                load_checkpoint(&pool, projection_id(), registration_token())
                    .await
                    .unwrap(),
                Some(SavedCheckpoint {
                    version: version(1),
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
        let first = publish_first(&pool, projection_id(), registration_token(), &rejected)
            .await
            .unwrap_err();
        assert!(matches!(
            first,
            PublishError::Storage(sqlx::Error::Database(source))
                if source.constraint() == Some("accepted_checkpoint_total")
        ));
        assert_eq!(
            load_checkpoint(&pool, projection_id(), registration_token())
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
            publish_first(&pool, projection_id(), registration_token(), &initial)
                .await
                .unwrap(),
            version(1)
        );
        let advance = advance_checkpoint(
            &pool,
            projection_id(),
            registration_token(),
            version(1),
            &rejected,
        )
        .await
        .unwrap_err();
        assert!(matches!(
            advance,
            PublishError::Storage(sqlx::Error::Database(source))
                if source.constraint() == Some("accepted_checkpoint_total")
        ));
        assert_eq!(
            load_checkpoint(&pool, projection_id(), registration_token())
                .await
                .unwrap(),
            Some(SavedCheckpoint {
                version: version(1),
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
        let token = registration_token();
        let (inputs, _) = store.load_with_inputs(token).await.unwrap();
        assert_eq!(inputs, json!({"multiplier": 2}));
        let different = super::CheckpointStore {
            configuration: super::ProjectionConfiguration {
                inputs: json!({"multiplier": 3.0}),
                ..store.configuration
            },
            ..store
        };
        assert!(matches!(
            different.load(token).await,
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
        let token = registration_token();
        let verify_result = store.load(token).await;
        assert!(
            matches!(verify_result, Err(PublishError::IncompatibleConfiguration)),
            "{verify_result:?}"
        );
        let recover_result = store.load_with_inputs(token).await;
        assert!(
            matches!(recover_result, Err(PublishError::IncompatibleConfiguration)),
            "{recover_result:?}"
        );
    }

    #[sqlx::test(migrations = false)]
    async fn registration_rejects_missing_retired_and_invalid_routes(pool: PgPool) {
        provision(&pool).await;
        assert!(matches!(
            load_checkpoint(&pool, ProjectionId::generate(), registration_token()).await,
            Err(PublishError::Missing)
        ));
        sqlx::query("UPDATE public.projection_registry SET retired = true")
            .execute(&pool)
            .await
            .unwrap();
        assert!(matches!(
            load_checkpoint(&pool, projection_id(), registration_token()).await,
            Err(PublishError::Retired)
        ));
        for (schema, table) in [
            ("public", "bad"),
            ("a".repeat(64).as_str(), "totals_projection"),
        ] {
            sqlx::query("UPDATE public.projection_registry SET retired = false, table_schema = $1, table_name = $2")
                .bind(schema).bind(table).execute(&pool).await.unwrap();
            assert!(matches!(
                load_checkpoint(&pool, projection_id(), registration_token()).await,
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
    ) -> Result<super::RecoveredDefinition<Model>, PublishError> {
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
        let saved = load_checkpoint(&pool, projection_id(), registration_token())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            (saved.payload, saved.position, saved.version),
            (json!(10), Some(first), version(1))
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
        let saved = load_checkpoint(&pool, projection_id(), registration_token())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            (saved.payload, saved.position, saved.version),
            (json!(30), Some(second), version(2))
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
            registration_token(),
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
            super::FeedReader::Empty(generation),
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
                super::FeedReader::Empty(generation),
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
        let stored = load_checkpoint(&pool, projection_id(), registration_token())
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
            load_checkpoint(&pool, projection_id(), registration_token())
                .await
                .unwrap()
                .as_ref(),
            Some(&stored)
        );
        let stored = load_checkpoint(&pool, projection_id(), registration_token())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            stored,
            SavedCheckpoint {
                version: saved.version,
                generation: saved.state.generation,
                position: saved.state.checkpoint,
                payload: saved.state.payload,
            }
        );
    }

    pub(super) struct PausedReader {
        pub(super) reader: crate::PostgresEventRepository,
        pub(super) pause_at: CommittedPosition,
        pub(super) waiting: tokio::sync::Notify,
        pub(super) resume: tokio::sync::Notify,
    }

    #[sqlx::test(migrations = false)]
    async fn rebuild_keeps_old_row_visible_and_rejects_a_catch_up_race(pool: PgPool) {
        crate::MIGRATOR.run(&pool).await.unwrap();
        provision(&pool).await;
        let repository = crate::PostgresEventRepository { pool: pool.clone() };
        let jobs = std::array::from_fn::<_, 2, _>(|_| event_sorcery::JobId::new());
        for job in &jobs {
            repository
                .enqueue(event_sorcery::JobSeed::new(
                    job.clone(),
                    "fixture",
                    json!({}),
                    0,
                ))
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
        for (job, position, predecessor) in [
            (jobs[0].clone(), 2_i64, None),
            (jobs[1].clone(), 9, Some(2_i64)),
        ] {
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
        let paused = std::sync::Arc::new(PausedReader {
            reader: crate::PostgresEventRepository { pool: pool.clone() },
            pause_at: CommittedPosition::from_storage(uuid, 9).unwrap(),
            waiting: tokio::sync::Notify::new(),
            resume: tokio::sync::Notify::new(),
        });
        let token = event_sorcery::projection_processor::RegistrationToken(TOKEN.parse().unwrap());
        let limit = std::num::NonZeroUsize::MIN;
        let rebuild = super::PostgresProjectionAdapter::bind(
            pool.clone(),
            projection_id(),
            token,
            super::FeedReader::Paused(std::sync::Arc::clone(&paused)),
            limit,
            configuration(),
            |_| recover_without_upcasters(Totals),
        )
        .await
        .unwrap();
        let observer = super::PostgresProjectionAdapter::bind(
            pool.clone(),
            projection_id(),
            token,
            super::FeedReader::Live(repository),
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
            projection_id(),
            registration_token(),
            &CheckpointCandidate {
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
            observer.reader.committed_head().await.unwrap(),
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
            projection_id(),
            registration_token(),
            &CheckpointCandidate {
                generation,
                position: None,
                payload: json!(41),
            },
        )
        .await
        .unwrap();
        let adapter = super::PostgresProjectionAdapter::bind(
            pool,
            projection_id(),
            super::RegistrationToken(TOKEN.parse().unwrap()),
            super::FeedReader::Empty(generation),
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
            projection_id(),
            event_sorcery::projection_processor::RegistrationToken(TOKEN.parse().unwrap()),
            super::FeedReader::Empty(generation),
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
            projection_id(),
            RegistrationToken(TOKEN.parse().unwrap()),
            &CheckpointCandidate {
                generation,
                position: Some(first),
                payload: json!(41),
            },
            &definition,
        )
        .await
        .unwrap();
        let paused = std::sync::Arc::new(PausedReader {
            reader: crate::PostgresEventRepository { pool: pool.clone() },
            pause_at: second,
            waiting: tokio::sync::Notify::new(),
            resume: tokio::sync::Notify::new(),
        });
        let adapter = super::PostgresProjectionAdapter::bind(
            pool.clone(),
            projection_id(),
            RegistrationToken(TOKEN.parse().unwrap()),
            super::FeedReader::Paused(std::sync::Arc::clone(&paused)),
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
        let event_sorcery::CommittedHead::At(head) = repository.committed_head().await.unwrap()
        else {
            panic!("enqueue must advance the committed feed");
        };
        publish_first(
            &pool,
            projection_id(),
            registration_token(),
            &CheckpointCandidate {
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
                projection_id(),
                token,
                super::FeedReader::Live(crate::PostgresEventRepository {
                    pool: repository.pool.clone(),
                }),
                std::num::NonZeroUsize::MIN,
                configuration(),
                |_| recover_without_upcasters(Totals),
            )
        };
        let observer = bind(pool.clone()).await.unwrap();
        let initial = observer.load().await.unwrap().unwrap();
        assert_eq!(initial.state.payload, json!(41));
        assert_eq!(initial.state.checkpoint, None);
        // Pass the bind and checkpoint reads; drop only the publication acknowledgement.
        let outcome =
            crate::committed_feed::tests::without_commit_response(&pool, 2, async |relay| {
                bind(relay).await.unwrap().rebuild().await
            })
            .await;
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
            _payload: u64,
            _event: <Self::Dependencies as event_sorcery::EntityList>::Event,
        ) -> Result<u64, Self::Error> {
            Err(RejectedNote)
        }
    }

    #[sqlx::test(migrations = false)]
    async fn rebuild_decode_and_fold_errors_preserve_the_published_row(pool: PgPool) {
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
            projection_id(),
            registration_token(),
            &CheckpointCandidate {
                generation,
                position: None,
                payload: json!(41),
            },
        )
        .await
        .unwrap();
        let adapter = super::PostgresProjectionAdapter::bind(
            pool.clone(),
            projection_id(),
            event_sorcery::projection_processor::RegistrationToken(TOKEN.parse().unwrap()),
            super::FeedReader::Live(crate::PostgresEventRepository { pool: pool.clone() }),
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
            projection_id(),
            event_sorcery::projection_processor::RegistrationToken(TOKEN.parse().unwrap()),
            super::FeedReader::Empty(generation),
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
            projection_id(),
            RegistrationToken(TOKEN.parse().unwrap()),
            &CheckpointCandidate {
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
            projection_id(),
            RegistrationToken(TOKEN.parse().unwrap()),
            &CheckpointCandidate {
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
                projection_id(),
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
            super::load_checkpoint_for_recovery(
                pool.clone(),
                projection_id(),
                stale_token,
                configuration()
            )
            .await,
            Err(PublishError::Stale)
        ));
        let raw = super::load_checkpoint_for_recovery(
            pool.clone(),
            projection_id(),
            token,
            configuration(),
        )
        .await
        .unwrap()
        .expect("recovery can read the existing row even when normal binding refuses it");
        assert_eq!(raw.version.0.get(), 1);
        assert_eq!(raw.generation, generation);
        assert_eq!(raw.checkpoint, None);
        sqlx::query(
            "UPDATE public.totals_projection SET payload = '1e400'::jsonb WHERE projection_id = $1",
        )
        .bind(ID)
        .execute(&pool)
        .await
        .unwrap();
        let inspection = super::load_checkpoint_for_recovery(
            pool.clone(),
            projection_id(),
            token,
            configuration(),
        )
        .await;
        let metadata = inspection
            .unwrap()
            .expect("unreadable payload still has a checkpoint");
        assert_eq!(metadata.version, raw.version);
        assert_eq!(metadata.generation, generation);
        assert_eq!(metadata.checkpoint, None);
        let rebuilt = super::PostgresProjectionAdapter::rebuild_in_store(
            pool.clone(),
            projection_id(),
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
            projection_id(),
            RegistrationToken(TOKEN.parse().unwrap()),
            super::FeedReader::Empty(generation),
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
    async fn rebuild_from_absence_cannot_replace_a_competing_first_publication(pool: PgPool) {
        provision(&pool).await;
        let mut activation = pool.begin().await.unwrap();
        sqlx::query("INSERT INTO public.committed_feed_lifecycle DEFAULT VALUES")
            .execute(&mut *activation)
            .await
            .unwrap();
        crate::committed_feed::activate_fresh_feed(&mut activation)
            .await
            .unwrap();
        activation.commit().await.unwrap();
        let reader = crate::PostgresEventRepository { pool: pool.clone() };
        reader
            .enqueue(event_sorcery::JobSeed::new(
                event_sorcery::JobId::new(),
                "race",
                json!({}),
                0,
            ))
            .await
            .unwrap();
        let event_sorcery::CommittedHead::At(head) = reader.committed_head().await.unwrap() else {
            panic!("expected committed job");
        };
        let paused = std::sync::Arc::new(PausedReader {
            reader,
            pause_at: head,
            waiting: tokio::sync::Notify::new(),
            resume: tokio::sync::Notify::new(),
        });
        let races = async {
            for (operation, identity) in [
                ("catch_up", "01ARZ3NDEKTSV4RRFFQ69G5FAX"),
                ("rebuild", "01ARZ3NDEKTSV4RRFFQ69G5FAY"),
            ] {
                let id = ProjectionId::generate();
                let token = RegistrationToken(identity.parse().unwrap());
                sqlx::query(
                    "INSERT INTO public.projection_registry VALUES
                    ($1, $2, false, 'public', 'totals_projection', 1, 'initial')",
                )
                .bind(id.to_string())
                .bind(identity)
                .execute(&pool)
                .await
                .unwrap();
                let pending = super::PostgresProjectionAdapter::bind(
                    pool.clone(),
                    id,
                    token,
                    super::FeedReader::Paused(std::sync::Arc::clone(&paused)),
                    std::num::NonZeroUsize::MIN,
                    configuration(),
                    |_| recover_without_upcasters(Totals),
                )
                .await
                .unwrap();
                let competitor = super::PostgresProjectionAdapter::bind(
                    pool.clone(),
                    id,
                    token,
                    super::FeedReader::Live(crate::PostgresEventRepository { pool: pool.clone() }),
                    std::num::NonZeroUsize::MIN,
                    configuration(),
                    |_| recover_without_upcasters(Totals),
                )
                .await
                .unwrap();
                let mut rebuild = std::pin::pin!(pending.rebuild());
                tokio::select! {
                    result = &mut rebuild => panic!("finished before competing insert: {result:?}"),
                    () = paused.waiting.notified() => {},
                }
                let winner = if operation == "catch_up" {
                    competitor.catch_up().await
                } else {
                    competitor.rebuild().await
                }
                .unwrap();
                paused.resume.notify_one();
                assert!(matches!(
                    rebuild.await,
                    Err(CatchUpError::Publish(PublishError::Conflict))
                ));
                assert_eq!(winner.version.0.get(), 1);
                assert_eq!(winner.state.checkpoint, Some(head));
                assert_eq!(competitor.load().await.unwrap(), Some(winner));
            }
        };
        tokio::time::timeout(std::time::Duration::from_secs(5), Box::pin(races))
            .await
            .expect("competing first publications must finish");
    }

    #[sqlx::test(migrations = false)]
    async fn rebuild_publishes_the_first_checkpoint(pool: PgPool) {
        provision(&pool).await;
        let generation =
            FeedGeneration::from_storage("4647b956-0af1-47fd-89a0-6a17f81e3d4c".parse().unwrap());
        let adapter = super::PostgresProjectionAdapter::bind(
            pool,
            projection_id(),
            super::RegistrationToken(TOKEN.parse().unwrap()),
            super::FeedReader::Empty(generation),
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
    async fn catch_up_rereads_after_disconnect_during_first_publication(pool: PgPool) {
        provision(&pool).await;
        let generation =
            FeedGeneration::from_storage("4647b956-0af1-47fd-89a0-6a17f81e3d4c".parse().unwrap());
        let bind = || {
            super::PostgresProjectionAdapter::bind(
                pool.clone(),
                projection_id(),
                RegistrationToken(TOKEN.parse().unwrap()),
                super::FeedReader::Empty(generation),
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
                super::FeedReader::Empty(generation),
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
        for job in &jobs {
            repository
                .enqueue(event_sorcery::JobSeed::new(
                    job.clone(),
                    "fixture",
                    json!({}),
                    0,
                ))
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
            add_reference(jobs[0].clone(), 2, None)
                .await
                .unwrap()
                .rows_affected(),
            1
        );
        assert_eq!(
            add_reference(jobs[1].clone(), 9, Some(2))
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
            add_reference(jobs[2].clone(), 21, Some(9))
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
        let version = publish_first(&pool, projection_id(), registration_token(), &candidate)
            .await
            .unwrap();
        sqlx::query("UPDATE public.totals_projection SET write_version = 0")
            .execute(&pool)
            .await
            .unwrap();
        assert!(matches!(
            load_checkpoint(&pool, projection_id(), registration_token()).await,
            Err(PublishError::IncompatibleRow)
        ));
        assert!(matches!(
            advance_checkpoint(
                &pool,
                projection_id(),
                registration_token(),
                version,
                &candidate
            )
            .await,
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
            load_checkpoint(&pool, projection_id(), registration_token())
                .await
                .unwrap(),
            None
        );
        publish_first(&pool, projection_id(), registration_token(), &first)
            .await
            .unwrap();
        let observed = load_checkpoint(&pool, projection_id(), registration_token())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            observed,
            SavedCheckpoint {
                version: version(1),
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
        let error = advance_checkpoint(
            &pool,
            projection_id(),
            registration_token(),
            observed.version,
            &foreign,
        )
        .await
        .unwrap_err();
        assert!(matches!(error, PublishError::ForeignCheckpoint));
        assert_eq!(
            load_checkpoint(&pool, projection_id(), registration_token())
                .await
                .unwrap()
                .as_ref(),
            Some(&observed)
        );

        assert_eq!(
            advance_checkpoint(
                &pool,
                projection_id(),
                registration_token(),
                observed.version,
                &next
            )
            .await
            .unwrap(),
            version(2)
        );
        let error = advance_checkpoint(
            &pool,
            projection_id(),
            registration_token(),
            observed.version,
            &first,
        )
        .await
        .unwrap_err();
        assert!(matches!(error, PublishError::Conflict));
        let regression = advance_checkpoint(
            &pool,
            projection_id(),
            registration_token(),
            version(2),
            &first,
        )
        .await
        .unwrap_err();
        assert!(matches!(regression, PublishError::RegressedCheckpoint));
        let genesis = CheckpointCandidate {
            position: None,
            ..first
        };
        let regression = advance_checkpoint(
            &pool,
            projection_id(),
            registration_token(),
            version(2),
            &genesis,
        )
        .await
        .unwrap_err();
        assert!(matches!(regression, PublishError::RegressedCheckpoint));
        assert_eq!(
            load_checkpoint(&pool, projection_id(), registration_token())
                .await
                .unwrap(),
            Some(SavedCheckpoint {
                version: version(2),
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
        publish_first(&pool, projection_id(), registration_token(), &initial)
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
        let observed = load_checkpoint(&pool, projection_id(), registration_token())
            .await
            .unwrap()
            .unwrap();
        let max_version = version(u64::try_from(i64::MAX).unwrap());
        assert_eq!(observed.version, max_version);

        let next = CheckpointCandidate {
            generation,
            position: Some(CommittedPosition::from_storage(uuid, 9).unwrap()),
            payload: json!({"total": 8}),
        };
        let error = advance_checkpoint(
            &pool,
            projection_id(),
            registration_token(),
            observed.version,
            &next,
        )
        .await
        .unwrap_err();
        assert!(matches!(error, PublishError::VersionExhausted));
        assert_eq!(
            load_checkpoint(&pool, projection_id(), registration_token())
                .await
                .unwrap(),
            Some(SavedCheckpoint {
                version: max_version,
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
        publish_first(&pool, projection_id(), registration_token(), &initial)
            .await
            .unwrap();
        let observed = load_checkpoint(&pool, projection_id(), registration_token())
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
                advance_checkpoint(
                    &pool,
                    projection_id(),
                    registration_token(),
                    observed.version,
                    &earlier
                ),
                advance_checkpoint(
                    &pool,
                    projection_id(),
                    registration_token(),
                    observed.version,
                    &later
                ),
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
            (Ok(published), Err(PublishError::Conflict)) if published == version(2) => {
                (earlier_position, json!({"total": 8}))
            }
            (Err(PublishError::Conflict), Ok(published)) if published == version(2) => {
                (later_position, json!({"total": 13}))
            }
            other => panic!("expected one version-2 publication and one fence conflict: {other:?}"),
        };
        assert_eq!(
            load_checkpoint(&pool, projection_id(), registration_token())
                .await
                .unwrap(),
            Some(SavedCheckpoint {
                version: version(2),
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
            publish_first(&pool, projection_id(), registration_token(), &initial)
                .await
                .unwrap(),
            version(1)
        );
        let before = load_checkpoint(&pool, projection_id(), registration_token())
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
            result = advance_checkpoint(&pool, projection_id(), registration_token(), version(1), &next) => {
                panic!("publication completed before cancellation: {result:?}");
            }
            waited = tokio::time::timeout(std::time::Duration::from_secs(5), waiting) => {
                waited.expect("UPDATE must reach its AFTER trigger before cancellation");
            }
        }
        gate.rollback().await.unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            assert_eq!(
                load_checkpoint(&pool, projection_id(), registration_token())
                    .await
                    .unwrap(),
                before
            );
            assert_eq!(
                advance_checkpoint(
                    &pool,
                    projection_id(),
                    registration_token(),
                    version(1),
                    &next
                )
                .await
                .unwrap(),
                version(2)
            );
            assert_eq!(
                load_checkpoint(&pool, projection_id(), registration_token())
                    .await
                    .unwrap(),
                Some(SavedCheckpoint {
                    version: version(2),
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
        publish_first(&pool, projection_id(), registration_token(), &first)
            .await
            .unwrap();
        let original = load_checkpoint(&pool, projection_id(), registration_token())
            .await
            .unwrap()
            .unwrap();
        let rejected = CheckpointCandidate {
            generation: first.generation,
            position: Some(CommittedPosition::from_storage(uuid, 9).unwrap()),
            payload: json!({"total": -1}),
        };
        let error = advance_checkpoint(
            &pool,
            projection_id(),
            registration_token(),
            original.version,
            &rejected,
        )
        .await
        .unwrap_err();
        let PublishError::Storage(sqlx::Error::Database(source)) = error else {
            panic!("expected the PostgreSQL check constraint failure, got {error:?}");
        };
        assert_eq!(source.constraint(), Some("nonnegative_total"));
        assert_eq!(
            load_checkpoint(&pool, projection_id(), registration_token())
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
            advance_checkpoint(
                &pool,
                projection_id(),
                registration_token(),
                original.version,
                &corrected
            )
            .await
            .unwrap(),
            version(2)
        );
        assert_eq!(
            load_checkpoint(&pool, projection_id(), registration_token())
                .await
                .unwrap(),
            Some(SavedCheckpoint {
                version: version(2),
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
        let wrong_token = publish_first(
            &pool,
            projection_id(),
            RegistrationToken(ID.parse().unwrap()),
            &first,
        )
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
        let wrong_generation =
            publish_first(&pool, projection_id(), registration_token(), &foreign)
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
                publish_first(&pool, projection_id(), registration_token(), &first),
                publish_first(&pool, projection_id(), registration_token(), &second),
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
            (Ok(published), Err(PublishError::Conflict)) if published == version(1) => {
                (None, first.payload)
            }
            (Err(PublishError::Conflict), Ok(published)) if published == version(1) => (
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

    #[sqlx::test(migrations = false)]
    async fn retired_and_stale_tokens_take_precedence_over_row_fence_conflicts(pool: PgPool) {
        provision(&pool).await;
        let uuid = "4647b956-0af1-47fd-89a0-6a17f81e3d4c".parse().unwrap();
        let generation = FeedGeneration::from_storage(uuid);
        let initial = CheckpointCandidate {
            generation,
            position: None,
            payload: json!({"total": 1}),
        };

        assert_eq!(
            publish_first(&pool, projection_id(), registration_token(), &initial)
                .await
                .unwrap(),
            version(1)
        );
        let stale_token = RegistrationToken(ID.parse().unwrap());
        let first_with_stale = publish_first(&pool, projection_id(), stale_token, &initial)
            .await
            .unwrap_err();

        assert!(matches!(first_with_stale, PublishError::Stale));
        let advance_with_stale =
            advance_checkpoint(&pool, projection_id(), stale_token, version(99), &initial)
                .await
                .unwrap_err();

        assert!(matches!(advance_with_stale, PublishError::Stale));

        sqlx::query("UPDATE public.projection_registry SET retired = true")
            .execute(&pool)
            .await
            .unwrap();
        let first_when_retired =
            publish_first(&pool, projection_id(), registration_token(), &initial)
                .await
                .unwrap_err();

        assert!(matches!(first_when_retired, PublishError::Retired));
        let advance_when_retired = advance_checkpoint(
            &pool,
            projection_id(),
            registration_token(),
            version(99),
            &initial,
        )
        .await
        .unwrap_err();

        assert!(matches!(advance_when_retired, PublishError::Retired));
    }

    #[sqlx::test(migrations = false)]
    async fn rebuild_in_store_rejects_mismatched_definition_recovery_and_registration_errors(
        pool: PgPool,
    ) {
        provision(&pool).await;
        let mismatched = super::PostgresProjectionAdapter::rebuild_in_store(
            pool.clone(),
            projection_id(),
            registration_token(),
            std::num::NonZeroUsize::MIN,
            configuration(),
            super::VersionedDefinition {
                schema_version: std::num::NonZeroU64::MIN,
                revision: "different",
                recover: |_| recover_without_upcasters(Totals),
            },
        )
        .await
        .unwrap_err();

        assert!(matches!(
            mismatched,
            CatchUpError::Load(PublishError::IncompatibleConfiguration)
        ));

        let bad_recovery = super::PostgresProjectionAdapter::rebuild_in_store(
            pool.clone(),
            projection_id(),
            registration_token(),
            std::num::NonZeroUsize::MIN,
            configuration(),
            super::VersionedDefinition {
                schema_version: std::num::NonZeroU64::MIN,
                revision: "initial",
                recover: recover_weighted_notes,
            },
        )
        .await
        .unwrap_err();

        assert!(matches!(
            bad_recovery,
            CatchUpError::Load(PublishError::ConfigurationInputs(_))
        ));

        let stale = super::PostgresProjectionAdapter::rebuild_in_store(
            pool.clone(),
            projection_id(),
            RegistrationToken(ID.parse().unwrap()),
            std::num::NonZeroUsize::MIN,
            configuration(),
            super::VersionedDefinition {
                schema_version: std::num::NonZeroU64::MIN,
                revision: "initial",
                recover: |_| recover_without_upcasters(Totals),
            },
        )
        .await
        .unwrap_err();

        assert!(matches!(stale, CatchUpError::Load(PublishError::Stale)));

        sqlx::query("UPDATE public.projection_registry SET retired = true")
            .execute(&pool)
            .await
            .unwrap();
        let retired = super::PostgresProjectionAdapter::rebuild_in_store(
            pool,
            projection_id(),
            registration_token(),
            std::num::NonZeroUsize::MIN,
            configuration(),
            super::VersionedDefinition {
                schema_version: std::num::NonZeroU64::MIN,
                revision: "initial",
                recover: |_| recover_without_upcasters(Totals),
            },
        )
        .await
        .unwrap_err();

        assert!(matches!(retired, CatchUpError::Load(PublishError::Retired)));
    }
}
