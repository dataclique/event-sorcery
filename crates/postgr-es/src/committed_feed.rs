//! PostgreSQL storage for the committed event feed.

use cqrs_es::persist::{PersistenceError, SerializedEvent};
use sqlx::{PgConnection, PgExecutor, Postgres, Transaction};
use std::num::NonZeroUsize;

use event_sorcery::{
    CommittedEventReader, CommittedEventRef, CommittedHead, CommittedPosition, CommittedReadError,
    EnvelopeDecodeError, FeedGeneration, HistoryFault, StreamIdentity,
};

use crate::PostgresEventRepository;
use crate::event_repository::WriteContext;

/// Failure to verify the schema or history of an active PostgreSQL feed.
#[derive(Debug, thiserror::Error)]
pub enum OpenFeedError {
    /// A required migration is absent, unsuccessful, or has a different checksum.
    #[error("committed feed migration {version} is missing or incompatible")]
    MigrationMismatch {
        /// Required migration whose installed state is not verified.
        version: i64,
    },
    /// The live schema does not enforce unique predecessors within a feed generation.
    #[error("committed feed predecessor uniqueness is missing or incompatible")]
    PredecessorUniqueness,
    /// The connection role cannot safely use the protected feed writer.
    #[error("PostgreSQL role does not have restricted committed-feed access")]
    IncompatibleWriter,
    /// PostgreSQL could not read the installed schema metadata.
    #[error(transparent)]
    Storage(#[from] sqlx::Error),
    /// The active feed metadata could not be read or validated.
    #[error(transparent)]
    Feed(#[from] CommittedReadError<sqlx::Error>),
}

/// Failure to activate a provisioned fresh feed.
#[derive(Debug, thiserror::Error)]
pub enum ActivateFeedError {
    /// No trusted provisioning marker exists.
    #[error("committed feed has no fresh-store provenance")]
    UnknownProvenance,
    /// Durable history or an already activated generation exists.
    #[error("committed feed cannot be activated over existing history")]
    ExistingHistory,
    /// The runtime role can bypass the writer fence or lacks routine access.
    #[error("PostgreSQL role does not have restricted committed-feed access")]
    IncompatibleWriter,
    /// A database operation failed before or during activation.
    #[error(transparent)]
    Storage(#[from] sqlx::Error),
    /// The activation transaction did not acknowledge its outcome.
    #[error(transparent)]
    UnknownCommit(#[from] crate::UnknownCommitOutcome),
}

pub(crate) async fn activate_fresh_feed(
    transaction: &mut Transaction<'_, Postgres>,
) -> Result<FeedGeneration, ActivateFeedError> {
    let marker: Option<Option<String>> = sqlx::query_scalar(
        "SELECT generation::text FROM public.committed_feed_lifecycle WHERE singleton FOR UPDATE",
    )
    .fetch_optional(&mut **transaction)
    .await?;
    match marker {
        None => return Err(ActivateFeedError::UnknownProvenance),
        Some(Some(_)) => return Err(ActivateFeedError::ExistingHistory),
        Some(None) => {}
    }

    sqlx::query(
        "LOCK TABLE public.events, public.snapshots, public.job_queue_projection IN SHARE MODE",
    )
    .execute(&mut **transaction)
    .await?;
    let existing: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT FROM public.events)
             OR EXISTS (SELECT FROM public.snapshots)
             OR EXISTS (SELECT FROM public.job_queue_projection)
             OR EXISTS (SELECT FROM public.committed_events)
             OR EXISTS (SELECT FROM public.committed_feed_anchor)",
    )
    .fetch_one(&mut **transaction)
    .await?;
    if existing {
        return Err(ActivateFeedError::ExistingHistory);
    }

    let generation: String = sqlx::query_scalar(
        "UPDATE public.committed_feed_lifecycle
         SET generation = pg_catalog.gen_random_uuid() WHERE singleton RETURNING generation::text",
    )
    .fetch_one(&mut **transaction)
    .await?;
    sqlx::query("INSERT INTO public.committed_feed_anchor (generation) VALUES ($1::text::uuid) RETURNING singleton")
        .bind(&generation)
        .fetch_one(&mut **transaction)
        .await?;
    let generation = generation.parse().map_err(sqlx::Error::decode)?;
    Ok(FeedGeneration::from_storage(generation))
}

/// Failure to provision a new database for the committed feed.
#[derive(Debug, thiserror::Error)]
pub enum ProvisionFeedError {
    /// The requested names cannot identify exactly one PostgreSQL database and role.
    #[error("invalid PostgreSQL database or runtime role name")]
    InvalidName,
    /// Required runtime access could not be granted without exposing history.
    #[error("PostgreSQL role does not have restricted committed-feed access")]
    IncompatibleWriter,
    /// The new database could not be created or initialized.
    #[error(transparent)]
    Storage(#[from] sqlx::Error),
    /// The framework schema could not be installed.
    #[error(transparent)]
    Migration(#[from] sqlx::migrate::MigrateError),
}

async fn create_fresh_feed_database(
    owner: &sqlx::PgPool,
    database: &str,
) -> Result<(), sqlx::Error> {
    let quoted = indexed_query::quote_identifier(database);
    // TEMPLATE template0 ensures the catalog is not copied from an application database.
    let create = format!("CREATE DATABASE {quoted} TEMPLATE template0 ALLOW_CONNECTIONS false");
    sqlx::query(sqlx::AssertSqlSafe(create))
        .execute(owner)
        .await?;
    Ok(())
}

/// Create a fresh database, install the framework schema and grant restricted runtime access.
///
/// Run as a trusted provisioner on a private PostgreSQL cluster/database creation boundary.
/// The supplied runtime login must already exist. Do not give legacy writers the owner role.
/// The returned pool is the owner pool; runtime code connects separately under its own login.
/// PostgreSQL cannot transact `CREATE DATABASE` with schema setup: a failure after creation
/// may leave an unmarked database that this operation will not reuse.
///
/// # Errors
///
/// Refuses existing databases, invalid identifiers or a runtime role that can bypass the fence.
pub async fn provision_committed_feed(
    maintenance: &sqlx::PgPool,
    database: &str,
    runtime_role: &str,
) -> Result<sqlx::PgPool, ProvisionFeedError> {
    if [database, runtime_role]
        .into_iter()
        .any(|name| name.is_empty() || name.len() > 63 || name.contains('\0'))
    {
        return Err(ProvisionFeedError::InvalidName);
    }
    create_fresh_feed_database(maintenance, database).await?;
    let database_identifier = indexed_query::quote_identifier(database);
    let isolation = format!(
        "REVOKE CONNECT, TEMPORARY ON DATABASE {database_identifier} FROM PUBLIC;
         ALTER DATABASE {database_identifier} ALLOW_CONNECTIONS true;"
    );
    sqlx::raw_sql(sqlx::AssertSqlSafe(isolation))
        .execute(maintenance)
        .await?;
    let options = maintenance
        .connect_options()
        .as_ref()
        .clone()
        .database(database)
        .options([("search_path", "public")]);
    let owner = sqlx::PgPool::connect_with(options).await?;
    crate::MIGRATOR.run(&owner).await?;

    let mut transaction = owner.begin().await?;
    let role_identifier = indexed_query::quote_identifier(runtime_role);
    let grants = format!(
        "REVOKE CREATE ON SCHEMA public FROM PUBLIC;
         GRANT TEMPORARY ON DATABASE {database_identifier} TO {role_identifier};
         GRANT USAGE ON SCHEMA public TO {role_identifier};
         GRANT SELECT ON public.events, public.snapshots, public.committed_events,
             public.committed_feed_anchor, public.committed_feed_lifecycle,
             public._sqlx_migrations TO {role_identifier};
         GRANT SELECT, INSERT, UPDATE, DELETE ON public.job_queue_projection TO {role_identifier};
         GRANT EXECUTE ON FUNCTION public.lock_committed_feed(),
             public.append_committed_event(text,text,bigint,text,text,jsonb,jsonb),
             public.write_committed_snapshot(text,text,bigint,bigint,jsonb),
             public.clear_committed_snapshots(text) TO {role_identifier};"
    );
    sqlx::raw_sql(sqlx::AssertSqlSafe(grants))
        .execute(&mut *transaction)
        .await?;
    if !has_restricted_feed_access(&mut transaction, runtime_role).await? {
        return Err(ProvisionFeedError::IncompatibleWriter);
    }
    sqlx::query("INSERT INTO public.committed_feed_lifecycle DEFAULT VALUES")
        .execute(&mut *transaction)
        .await?;
    let connect = format!("GRANT CONNECT ON DATABASE {database_identifier} TO {role_identifier}");
    sqlx::query(sqlx::AssertSqlSafe(connect))
        .execute(&mut *transaction)
        .await?;
    transaction.commit().await?;
    Ok(owner)
}

/// Activate a store marked fresh by trusted provisioning, using its owner pool.
///
/// The supplied role must already have restricted access in this database.
/// This operation does not grant access or create a provisioning marker.
///
/// # Errors
///
/// Refuses an incompatible writer, unknown provenance or existing history.
pub async fn activate_committed_feed(
    owner: &sqlx::PgPool,
    runtime_role: &str,
) -> Result<FeedGeneration, ActivateFeedError> {
    let mut transaction = owner.begin().await?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
        .execute(&mut *transaction)
        .await?;
    if !has_restricted_feed_access(&mut transaction, runtime_role).await? {
        return Err(ActivateFeedError::IncompatibleWriter);
    }
    let generation = activate_fresh_feed(&mut transaction).await?;
    if let Err(error) = transaction.commit().await {
        return Err(crate::UnknownCommitOutcome::classify(error)?.into());
    }
    Ok(generation)
}

pub(crate) async fn verify_open_feed(pool: &sqlx::PgPool) -> Result<CommittedHead, OpenFeedError> {
    let repository = PostgresEventRepository { pool: pool.clone() };
    let mut transaction = repository.read_snapshot().await?;
    let head = verify_active_feed(&mut transaction).await?;
    transaction.commit().await?;
    Ok(head)
}

pub(crate) async fn verify_runtime_feed(pool: &sqlx::PgPool) -> Result<(), OpenFeedError> {
    let repository = PostgresEventRepository { pool: pool.clone() };
    let mut transaction = repository.read_snapshot().await?;
    validate_runtime_feed_access(&mut transaction).await?;
    verify_active_feed(&mut transaction).await?;
    let alternate: bool = sqlx::query_scalar(
        "SELECT COALESCE((SELECT name <> 'public'
         FROM pg_catalog.unnest(pg_catalog.current_schemas(false)) WITH ORDINALITY AS path(name, ordinal)
         WHERE name <> 'pg_catalog' ORDER BY ordinal LIMIT 1), false)",
    )
    .fetch_one(&mut *transaction)
    .await?;
    if alternate || storage_schema(&mut transaction).await? != "public" {
        return Err(OpenFeedError::IncompatibleWriter);
    }
    transaction.commit().await?;
    Ok(())
}

async fn verify_active_feed(connection: &mut PgConnection) -> Result<CommittedHead, OpenFeedError> {
    let applied: Vec<(i64, bool, Vec<u8>)> = sqlx::query_as(
        "SELECT version, success, checksum FROM public._sqlx_migrations ORDER BY version",
    )
    .fetch_all(&mut *connection)
    .await?;
    for migration in crate::MIGRATOR.iter() {
        let matching = applied
            .binary_search_by_key(&migration.version, |(version, _, _)| *version)
            .ok()
            .and_then(|index| applied.get(index));
        if !matching.is_some_and(|(_, success, checksum)| {
            *success && checksum.as_slice() == migration.checksum.as_ref()
        }) {
            return Err(OpenFeedError::MigrationMismatch {
                version: migration.version,
            });
        }
    }
    let unique_predecessor: bool = sqlx::query_scalar(
        "SELECT EXISTS (
            SELECT FROM pg_catalog.pg_index idx
            JOIN pg_catalog.pg_attribute generation
              ON generation.attrelid = idx.indrelid AND generation.attname = 'generation'
            JOIN pg_catalog.pg_attribute predecessor
              ON predecessor.attrelid = idx.indrelid AND predecessor.attname = 'predecessor'
            WHERE idx.indrelid = pg_catalog.to_regclass('public.committed_events')
              AND idx.indisunique AND idx.indisvalid AND idx.indisready AND idx.indimmediate
              AND idx.indnullsnotdistinct AND idx.indpred IS NULL
              AND idx.indnkeyatts = 2 AND idx.indkey[0] = generation.attnum
              AND idx.indkey[1] = predecessor.attnum
        )",
    )
    .fetch_one(&mut *connection)
    .await?;
    if !unique_predecessor {
        return Err(OpenFeedError::PredecessorUniqueness);
    }

    match read_head(connection).await {
        Err(CommittedReadError::Inactive) => {
            Err(CommittedReadError::from(HistoryFault::InvalidMetadata).into())
        }
        result => Ok(result?),
    }
}

pub(crate) async fn verify_runtime_feed_access(pool: &sqlx::PgPool) -> Result<(), OpenFeedError> {
    let mut connection = pool.acquire().await?;
    validate_runtime_feed_access(&mut connection).await
}

async fn validate_runtime_feed_access(connection: &mut PgConnection) -> Result<(), OpenFeedError> {
    let (login, effective_role): (String, String) =
        sqlx::query_as("SELECT session_user::text, current_user::text")
            .fetch_one(&mut *connection)
            .await?;
    if login != effective_role || !has_restricted_feed_access(connection, &login).await? {
        return Err(OpenFeedError::IncompatibleWriter);
    }
    Ok(())
}

async fn has_restricted_feed_access(
    connection: &mut PgConnection,
    role: &str,
) -> Result<bool, sqlx::Error> {
    sqlx::query_scalar(
        r"
        WITH runtime AS (
            SELECT oid FROM pg_catalog.pg_roles WHERE rolname::text = $1 AND rolcanlogin
        ), reachable AS (
            SELECT role.oid, rolsuper, rolcreaterole FROM pg_catalog.pg_roles role
            WHERE pg_catalog.pg_has_role((SELECT oid FROM runtime), role.oid, 'MEMBER')
        ), protected AS (
            SELECT pg_catalog.to_regclass('public.' || name) AS oid
            FROM unnest(ARRAY[
                'events', 'snapshots', 'committed_events', 'committed_feed_anchor',
                'committed_feed_lifecycle', '_sqlx_migrations'
            ]) AS names(name)
        ), unexpected_writers AS (
            SELECT FROM protected relation
            JOIN pg_catalog.pg_class stored ON stored.oid = relation.oid
            CROSS JOIN LATERAL pg_catalog.aclexplode(stored.relacl) AS grant_entry
            WHERE grant_entry.grantee <> stored.relowner
              AND grant_entry.privilege_type IN ('INSERT','UPDATE','DELETE','TRUNCATE','TRIGGER')
            UNION ALL
            SELECT FROM protected relation
            JOIN pg_catalog.pg_class stored ON stored.oid = relation.oid
            JOIN pg_catalog.pg_attribute attribute ON attribute.attrelid = stored.oid
            CROSS JOIN LATERAL pg_catalog.aclexplode(attribute.attacl) AS grant_entry
            WHERE grant_entry.grantee <> stored.relowner
              AND grant_entry.privilege_type IN ('INSERT','UPDATE')
        ), routines AS (
            SELECT pg_catalog.to_regprocedure(signature) AS oid
            FROM unnest(ARRAY[
                'public.has_committed_feed_metadata()',
                'public.lock_committed_feed()',
                'public.append_committed_event(text,text,bigint,text,text,jsonb,jsonb)',
                'public.write_committed_snapshot(text,text,bigint,bigint,jsonb)',
                'public.clear_committed_snapshots(text)'
            ]) AS signatures(signature)
        )
        SELECT EXISTS (
            SELECT FROM runtime
            WHERE pg_catalog.has_schema_privilege(runtime.oid, 'public', 'USAGE')
              AND pg_catalog.has_database_privilege(runtime.oid, pg_catalog.current_database(), 'TEMPORARY')
        ) AND pg_catalog.to_regclass('public.job_queue_projection') IS NOT NULL
        AND NOT EXISTS (
            SELECT FROM unnest(ARRAY['SELECT', 'INSERT', 'UPDATE', 'DELETE']) AS required(privilege)
            WHERE NOT pg_catalog.has_table_privilege(
                (SELECT oid FROM runtime),
                pg_catalog.to_regclass('public.job_queue_projection'),
                required.privilege
            )
        ) AND NOT EXISTS (SELECT FROM unexpected_writers)
        AND NOT EXISTS (
            SELECT FROM reachable role
            WHERE role.rolsuper OR role.rolcreaterole
               OR pg_catalog.has_schema_privilege(role.oid, 'public', 'CREATE')
        ) AND NOT EXISTS (
            SELECT FROM protected relation
            LEFT JOIN pg_catalog.pg_class stored ON stored.oid = relation.oid
            WHERE relation.oid IS NULL
               OR stored.relowner IN (SELECT oid FROM reachable)
               OR NOT pg_catalog.has_table_privilege((SELECT oid FROM runtime), relation.oid, 'SELECT')
               OR EXISTS (
                    SELECT FROM reachable role
                    WHERE pg_catalog.has_table_privilege(
                        role.oid, relation.oid, 'INSERT,UPDATE,DELETE,TRUNCATE,TRIGGER'
                    ) OR pg_catalog.has_any_column_privilege(
                        role.oid, relation.oid, 'INSERT,UPDATE'
                    )
               )
        ) AND NOT EXISTS (
            SELECT FROM routines required
            LEFT JOIN pg_catalog.pg_proc routine ON routine.oid = required.oid
            WHERE routine.oid IS NULL OR NOT routine.prosecdef
               OR NOT coalesce('search_path=pg_catalog, pg_temp' = ANY(routine.proconfig), false)
               OR NOT pg_catalog.has_function_privilege((SELECT oid FROM runtime), routine.oid, 'EXECUTE')
               OR routine.proowner IN (SELECT oid FROM reachable)
        )
        ",
    )
    .bind(role)
    .fetch_one(connection)
    .await
}

pub(crate) struct FeedAppend {
    position: Option<i64>,
}

pub(crate) enum FeedWriteMode {
    Unmarked,
    Marked(Option<String>),
}

pub(crate) async fn application_schema(
    connection: &mut PgConnection,
) -> Result<Option<String>, sqlx::Error> {
    sqlx::query_scalar(
        "SELECT path.schema::text FROM pg_catalog.unnest(pg_catalog.current_schemas(false))
             WITH ORDINALITY AS path(schema, position)
         WHERE path.schema <> 'pg_catalog'
         ORDER BY EXISTS (
             SELECT FROM pg_catalog.pg_class relation
             JOIN pg_catalog.pg_namespace namespace ON namespace.oid = relation.relnamespace
             WHERE namespace.nspname = path.schema AND relation.relname = 'events'
               AND relation.relkind IN ('r', 'p')
         ) DESC, path.position LIMIT 1",
    )
    .fetch_optional(connection)
    .await
}

/// Select ordinary storage without letting a feed pool's search path redirect history.
pub(crate) async fn storage_schema(connection: &mut PgConnection) -> Result<String, sqlx::Error> {
    if let Some(schema) = application_schema(connection).await? {
        return Ok(schema);
    }
    let public_feed_objects: bool = sqlx::query_scalar(
        "SELECT pg_catalog.to_regclass('public.committed_feed_lifecycle') IS NOT NULL
             OR pg_catalog.to_regclass('public.committed_feed_anchor') IS NOT NULL
             OR pg_catalog.to_regclass('public.committed_events') IS NOT NULL
             OR pg_catalog.to_regprocedure('public.has_committed_feed_metadata()') IS NOT NULL",
    )
    .fetch_one(&mut *connection)
    .await?;
    if public_feed_objects
        && sqlx::query_scalar::<_, bool>("SELECT public.has_committed_feed_metadata()")
            .fetch_one(connection)
            .await?
    {
        return Ok("public".to_owned());
    }
    Err(sqlx::Error::Configuration(Box::new(MissingStorageSchema)))
}

#[derive(Debug, thiserror::Error)]
#[error("PostgreSQL search path has no usable storage schema")]
pub(crate) struct MissingStorageSchema;

impl FeedAppend {
    pub(crate) async fn lock_in(
        connection: &mut PgConnection,
        schema: &str,
        context: WriteContext,
    ) -> Result<Option<Self>, PersistenceError> {
        let mode = Self::lock_metadata_in(connection, schema)
            .await
            .map_err(|error| context.persistence_error(error))?;
        Self::read_locked(connection, mode, context).await
    }

    pub(crate) async fn lock_metadata_in(
        connection: &mut PgConnection,
        schema: &str,
    ) -> Result<FeedWriteMode, sqlx::Error> {
        if schema != "public" {
            return Ok(FeedWriteMode::Unmarked);
        }
        let has_metadata: bool = sqlx::query_scalar("SELECT public.has_committed_feed_metadata()")
            .fetch_one(&mut *connection)
            .await?;
        if !has_metadata {
            return Ok(FeedWriteMode::Unmarked);
        }
        // Lock lifecycle and anchor without granting the feed writer direct updates.
        let generation = sqlx::query_scalar("SELECT public.lock_committed_feed()::text")
            .fetch_one(connection)
            .await?;
        Ok(FeedWriteMode::Marked(generation))
    }

    pub(crate) async fn read_locked(
        connection: &mut PgConnection,
        mode: FeedWriteMode,
        write_context: WriteContext,
    ) -> Result<Option<Self>, PersistenceError> {
        let FeedWriteMode::Marked(generation) = mode else {
            return Ok(None);
        };
        let position = match read_head(connection).await {
            Ok(CommittedHead::Empty { .. }) => None,
            Ok(CommittedHead::At(anchor)) => {
                Some(anchor.into_storage().map_err(history_write_error)?.1)
            }
            Ok(_) => return Err(history_write_error(HistoryFault::InvalidMetadata)),
            Err(CommittedReadError::Inactive) => return Ok(None),
            Err(CommittedReadError::Storage(source)) => {
                return Err(write_context.persistence_error(source));
            }
            Err(CommittedReadError::IncompleteHistory(fault)) => {
                return Err(history_write_error(fault));
            }
            Err(source) => return Err(PersistenceError::UnknownError(Box::new(source))),
        };
        generation.ok_or_else(|| history_write_error(HistoryFault::InvalidMetadata))?;
        Ok(Some(Self { position }))
    }

    pub(crate) async fn append(
        &mut self,
        connection: &mut PgConnection,
        event: &SerializedEvent,
    ) -> Result<(), PersistenceError> {
        let position = self
            .position
            .map_or(Some(1), |position| position.checked_add(1))
            .ok_or_else(|| PersistenceError::UnknownError(Box::new(FeedPositionExhausted)))?;
        let sequence = i64::try_from(event.sequence).map_err(event_sorcery::EngineError::from)?;
        sqlx::query("SELECT public.append_committed_event($1, $2, $3, $4, $5, $6, $7)")
            .bind(&event.aggregate_type)
            .bind(&event.aggregate_id)
            .bind(sequence)
            .bind(&event.event_type)
            .bind(&event.event_version)
            .bind(&event.payload)
            .bind(&event.metadata)
            .execute(connection)
            .await
            .map_err(|error| PersistenceError::UnknownError(Box::new(error)))?;
        self.position = Some(position);
        Ok(())
    }
}

fn history_write_error(fault: HistoryFault) -> PersistenceError {
    PersistenceError::UnknownError(Box::new(fault))
}

#[derive(Debug, thiserror::Error)]
#[error("committed feed position space exhausted")]
struct FeedPositionExhausted;

impl PostgresEventRepository {
    /// Load the envelope at a previously read committed reference.
    pub async fn load_committed(
        &self,
        reference: &CommittedEventRef,
    ) -> Result<SerializedEvent, CommittedReadError<sqlx::Error>> {
        let mut transaction = self.read_snapshot().await?;
        let head = read_head(&mut *transaction).await?;
        let active = match head {
            CommittedHead::Empty { generation, .. } => generation,
            CommittedHead::At(anchor) => FeedGeneration::from_storage(anchor.into_storage()?.0),
            _ => return Err(HistoryFault::InvalidMetadata.into()),
        };
        let cursor = reference.position;
        let (generation, position) = cursor.into_storage()?;
        if active != FeedGeneration::from_storage(generation) {
            return Err(CommittedReadError::ForeignGeneration);
        }

        let (aggregate_type, aggregate_id, sequence): (String, String, i64) = sqlx::query_as(
            "SELECT aggregate_type, aggregate_id, sequence FROM public.committed_events
             WHERE generation = $1::text::uuid AND position = $2",
        )
        .bind(generation.to_string())
        .bind(position)
        .fetch_optional(&mut *transaction)
        .await
        .map_err(CommittedReadError::Storage)?
        .ok_or(HistoryFault::MissingReference(cursor))?;
        if aggregate_type != reference.stream.aggregate_type
            || aggregate_id != reference.stream.aggregate_id
            || usize::try_from(sequence).ok() != Some(reference.sequence.get())
        {
            return Err(HistoryFault::ReferenceMismatch(cursor).into());
        }

        let (event_type, event_version, payload, metadata) = sqlx::query_as(
            "SELECT event_type, event_version, payload, metadata FROM public.events
             WHERE aggregate_type = $1 AND aggregate_id = $2 AND sequence = $3",
        )
        .bind(&aggregate_type)
        .bind(&aggregate_id)
        .bind(sequence)
        .fetch_optional(&mut *transaction)
        .await
        .map_err(|source| match source {
            source @ sqlx::Error::ColumnDecode { .. } => HistoryFault::InvalidEnvelope {
                position: cursor,
                source: EnvelopeDecodeError::from(source),
            }
            .into(),
            source => CommittedReadError::Storage(source),
        })?
        .ok_or(HistoryFault::MissingEnvelope(cursor))?;

        transaction
            .commit()
            .await
            .map_err(CommittedReadError::Storage)?;
        Ok(SerializedEvent::new(
            aggregate_id,
            reference.sequence.get(),
            aggregate_type,
            event_type,
            event_version,
            payload,
            metadata,
        ))
    }

    /// Read a bounded page of committed event references.
    pub async fn read_committed(
        &self,
        after: Option<CommittedPosition>,
        through: CommittedPosition,
        limit: NonZeroUsize,
    ) -> Result<Vec<CommittedEventRef>, CommittedReadError<sqlx::Error>> {
        let mut transaction = self.read_snapshot().await?;
        let head = read_head(&mut *transaction).await?;
        let (generation, end) = through.into_storage()?;
        let start = after.map(CommittedPosition::into_storage).transpose()?;
        let (active, anchor) = match head {
            CommittedHead::Empty {
                generation: active, ..
            } => (active, None),
            CommittedHead::At(anchor) => {
                let (active, anchor) = anchor.into_storage()?;
                (FeedGeneration::from_storage(active), Some(anchor))
            }
            _ => return Err(HistoryFault::InvalidMetadata.into()),
        };
        if active != FeedGeneration::from_storage(generation)
            || start.is_some_and(|(candidate, _)| candidate != generation)
        {
            return Err(CommittedReadError::ForeignGeneration);
        }
        let start = start.map(|(_, position)| position);
        if anchor.is_none_or(|anchor| end > anchor) || start.is_some_and(|position| position > end)
        {
            return Err(CommittedReadError::InvalidRange);
        }
        let bound = i64::try_from(limit.get()).map_err(|_| CommittedReadError::InvalidLimit)?;
        let generation_text = generation.to_string();
        validate_endpoints(&mut transaction, &generation_text, after, through).await?;

        let rows: Vec<(i64, Option<i64>, String, String, i64)> = sqlx::query_as(
            "SELECT position, predecessor, aggregate_type, aggregate_id, sequence
             FROM public.committed_events
             WHERE generation = $1::text::uuid AND position > $2 AND position <= $3
             ORDER BY position LIMIT $4",
        )
        .bind(generation_text)
        .bind(start.unwrap_or(0))
        .bind(end)
        .bind(bound)
        .fetch_all(&mut *transaction)
        .await
        .map_err(CommittedReadError::Storage)?;

        let mut preceding = after;
        let mut references = Vec::with_capacity(rows.len());
        for (position, predecessor, aggregate_type, aggregate_id, sequence) in rows {
            let cursor = CommittedPosition::from_storage(generation, position)?;
            let predecessor = predecessor
                .map(|value| CommittedPosition::from_storage(generation, value))
                .transpose()?;
            if predecessor != preceding {
                return Err(HistoryFault::BrokenPredecessor {
                    expected: preceding,
                    next: cursor,
                }
                .into());
            }
            let sequence = usize::try_from(sequence)
                .ok()
                .and_then(NonZeroUsize::new)
                .ok_or(HistoryFault::InvalidMetadata)?;
            references.push(CommittedEventRef {
                position: cursor,
                stream: StreamIdentity::new(aggregate_type, aggregate_id),
                sequence,
            });
            preceding = Some(cursor);
        }
        if references.len() < limit.get() && preceding != Some(through) {
            return Err(HistoryFault::MissingReference(through).into());
        }
        transaction
            .commit()
            .await
            .map_err(CommittedReadError::Storage)?;
        Ok(references)
    }

    /// Capture the active feed's independently recorded committed boundary.
    pub async fn committed_head(&self) -> Result<CommittedHead, CommittedReadError<sqlx::Error>> {
        read_head(&self.pool).await
    }

    async fn read_snapshot(
        &self,
    ) -> Result<Transaction<'static, Postgres>, CommittedReadError<sqlx::Error>> {
        let mut transaction = self
            .pool
            .begin()
            .await
            .map_err(CommittedReadError::Storage)?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            .execute(&mut *transaction)
            .await
            .map_err(CommittedReadError::Storage)?;
        Ok(transaction)
    }
}

impl CommittedEventReader for PostgresEventRepository {
    type Error = sqlx::Error;

    async fn committed_head(&self) -> Result<CommittedHead, CommittedReadError<Self::Error>> {
        Self::committed_head(self).await
    }

    async fn read_committed(
        &self,
        after: Option<CommittedPosition>,
        through: CommittedPosition,
        limit: NonZeroUsize,
    ) -> Result<Vec<CommittedEventRef>, CommittedReadError<Self::Error>> {
        Self::read_committed(self, after, through, limit).await
    }

    async fn load_committed(
        &self,
        reference: &CommittedEventRef,
    ) -> Result<SerializedEvent, CommittedReadError<Self::Error>> {
        Self::load_committed(self, reference).await
    }
}

async fn validate_endpoints(
    connection: &mut PgConnection,
    generation: &str,
    after: Option<CommittedPosition>,
    through: CommittedPosition,
) -> Result<(), CommittedReadError<sqlx::Error>> {
    for endpoint in after.into_iter().chain([through]) {
        let (_, position) = endpoint.into_storage()?;
        let exists: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM public.committed_events
                            WHERE generation = $1::text::uuid AND position = $2)",
        )
        .bind(generation)
        .bind(position)
        .fetch_one(&mut *connection)
        .await
        .map_err(CommittedReadError::Storage)?;
        if !exists {
            return Err(HistoryFault::MissingBoundary(endpoint).into());
        }
    }
    Ok(())
}

pub(crate) async fn read_head<'connection>(
    executor: impl PgExecutor<'connection>,
) -> Result<CommittedHead, CommittedReadError<sqlx::Error>> {
    let (generation, anchor_generation, position, target_exists, extra_rows): (
        Option<String>,
        Option<String>,
        Option<i64>,
        bool,
        bool,
    ) = sqlx::query_as(
        r"
            SELECT lifecycle.generation::text, anchor.generation::text, anchor.position,
                   EXISTS (SELECT 1 FROM public.committed_events
                           WHERE generation = anchor.generation AND position = anchor.position),
                   EXISTS (SELECT 1 FROM public.committed_events
                           WHERE generation = anchor.generation
                             AND position > COALESCE(anchor.position, 0))
                   OR EXISTS (
                       SELECT FROM (
                           (SELECT generation FROM public.committed_events ORDER BY generation LIMIT 1)
                           UNION ALL
                           (SELECT generation FROM public.committed_events ORDER BY generation DESC LIMIT 1)
                       ) extremes WHERE extremes.generation IS DISTINCT FROM anchor.generation
                   )
            FROM (VALUES (TRUE)) AS singleton(present)
            LEFT JOIN public.committed_feed_lifecycle lifecycle ON lifecycle.singleton = singleton.present
            LEFT JOIN public.committed_feed_anchor anchor ON anchor.singleton = singleton.present
            ",
    )
    .fetch_one(executor)
    .await
    .map_err(CommittedReadError::Storage)?;

    match (generation, anchor_generation, position) {
        (None, None, _) if !extra_rows => Err(CommittedReadError::Inactive),
        (Some(_), None, _) => Err(HistoryFault::MissingAnchor.into()),
        (Some(generation), Some(anchor_generation), position)
            if generation == anchor_generation =>
        {
            if position.is_some() && !target_exists {
                return Err(HistoryFault::MissingAnchor.into());
            }
            if extra_rows {
                return Err(HistoryFault::InvalidMetadata.into());
            }
            let generation = generation
                .parse()
                .map_err(|_| HistoryFault::InvalidMetadata)?;
            match position {
                None => Ok(CommittedHead::Empty {
                    generation: FeedGeneration::from_storage(generation),
                }),
                Some(position) => Ok(CommittedHead::At(CommittedPosition::from_storage(
                    generation, position,
                )?)),
            }
        }
        _ => Err(HistoryFault::InvalidMetadata.into()),
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;
    use sqlx::PgPool;
    use sqlx::postgres::{PgConnectOptions, PgPoolOptions, PgSslMode};
    use std::num::NonZeroUsize;
    use std::time::Duration;
    use tokio::io::{self, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream, UnixStream};
    use tokio::time::timeout;

    use event_sorcery::{
        CommittedEventReader, CommittedHead, CommittedPosition, CommittedReadError, EventBackend,
        FeedGeneration, HistoryFault, JobId, JobSeed, plan_test_claim,
    };

    use crate::{MIGRATOR, PostgresBackend, PostgresBackendError, PostgresEventRepository};

    #[sqlx::test(migrations = false)]
    async fn provisioned_runtime_activates_reopens_and_appends(pool: PgPool) {
        let role = "event_sorcery_feed_test";
        let db = format!("feed_{}", JobId::new());
        let maintenance_options = pool
            .connect_options()
            .as_ref()
            .clone()
            .options([("search_path", "pg_catalog")]);
        let maintenance = PgPoolOptions::new()
            .connect_with(maintenance_options)
            .await
            .unwrap();
        let owner = crate::provision_committed_feed(&maintenance, &db, role)
            .await
            .unwrap();
        let options = owner
            .connect_options()
            .as_ref()
            .clone()
            .username(role)
            .options([("search_path", "pg_catalog")]);
        let runtime = PgPoolOptions::new()
            .max_connections(2)
            .connect_with(options.clone())
            .await
            .unwrap();
        let backend = PostgresBackend {
            pool: runtime.clone(),
        };
        backend.verify_committed_feed_writer().await.unwrap();
        let direct_write: bool = sqlx::query_scalar(
            "SELECT has_table_privilege(current_user, 'public.events', 'INSERT,UPDATE,DELETE,TRUNCATE')",
        )
        .fetch_one(&runtime)
        .await
        .unwrap();
        assert!(!direct_write);
        let inactive = backend.verify_committed_feed().await.unwrap_err();
        assert!(
            matches!(
                inactive,
                crate::OpenFeedError::Feed(CommittedReadError::IncompleteHistory(
                    HistoryFault::InvalidMetadata
                ))
            ),
            "reopen must find the framework's qualified relations: {inactive:?}"
        );
        sqlx::query("REVOKE INSERT ON public.job_queue_projection FROM event_sorcery_feed_test")
            .execute(&owner)
            .await
            .unwrap();
        let rejected = crate::activate_committed_feed(&owner, role).await;
        sqlx::query("GRANT INSERT ON public.job_queue_projection TO event_sorcery_feed_test")
            .execute(&owner)
            .await
            .unwrap();
        assert!(matches!(
            rejected,
            Err(crate::ActivateFeedError::IncompatibleWriter)
        ));

        let generation = crate::activate_committed_feed(&owner, role).await.unwrap();
        sqlx::query("REVOKE DELETE ON public.job_queue_projection FROM event_sorcery_feed_test")
            .execute(&owner)
            .await
            .unwrap();
        let reopened = PostgresBackend::open_committed_feed(runtime.clone()).await;
        sqlx::query("GRANT DELETE ON public.job_queue_projection TO event_sorcery_feed_test")
            .execute(&owner)
            .await
            .unwrap();
        assert!(matches!(
            reopened,
            Err(crate::OpenFeedError::IncompatibleWriter)
        ));

        sqlx::raw_sql("CREATE SCHEMA other_storage; GRANT USAGE ON SCHEMA other_storage TO event_sorcery_feed_test")
            .execute(&owner).await.unwrap();
        let alternate = PgPoolOptions::new()
            .connect_with(options.clone().options([("search_path", "other_storage")]))
            .await
            .unwrap();
        let rejected = PostgresBackend::open_committed_feed(alternate.clone()).await;
        assert!(matches!(
            rejected,
            Err(crate::OpenFeedError::IncompatibleWriter)
        ));
        alternate.close().await;
        let mut missing_probe = owner.begin().await.unwrap();
        sqlx::query("SET LOCAL search_path = pg_catalog")
            .execute(&mut *missing_probe)
            .await
            .unwrap();
        sqlx::query("DROP FUNCTION public.has_committed_feed_metadata()")
            .execute(&mut *missing_probe)
            .await
            .unwrap();
        let error = super::storage_schema(&mut missing_probe).await.unwrap_err();
        assert_eq!(
            error.as_database_error().unwrap().code().as_deref(),
            Some("42883")
        );
        missing_probe.rollback().await.unwrap();
        sqlx::query("REVOKE USAGE ON SCHEMA public FROM PUBLIC, event_sorcery_feed_test")
            .execute(&owner)
            .await
            .unwrap();
        let rejected = PostgresBackend::open_committed_feed(runtime.clone()).await;
        sqlx::query("GRANT USAGE ON SCHEMA public TO event_sorcery_feed_test")
            .execute(&owner)
            .await
            .unwrap();
        assert!(matches!(
            rejected,
            Err(crate::OpenFeedError::IncompatibleWriter)
        ));

        sqlx::query("GRANT UPDATE ON public.events TO pg_read_all_data")
            .execute(&owner)
            .await
            .unwrap();
        assert!(matches!(
            PostgresBackend::open_committed_feed(runtime.clone()).await,
            Err(crate::OpenFeedError::IncompatibleWriter)
        ));
        sqlx::query("REVOKE UPDATE ON public.events FROM pg_read_all_data")
            .execute(&owner)
            .await
            .unwrap();
        assert_eq!(
            backend.verify_committed_feed().await.unwrap(),
            CommittedHead::Empty { generation }
        );
        let job = JobId::new();
        let seed = JobSeed::new(job, "fixture", json!({}), 0);
        backend
            .enqueue(seed.event().unwrap(), seed.queue_payload().unwrap())
            .await
            .unwrap();
        let head = backend.verify_committed_feed().await.unwrap();
        let CommittedHead::At(position) = head else {
            panic!("enqueue must publish a position")
        };
        runtime.close().await;
        let reopened = PgPoolOptions::new()
            .connect_with(options.options([("search_path", "missing_feed_schema")]))
            .await
            .unwrap();
        assert_eq!(
            sqlx::query_scalar::<_, Option<String>>("SELECT current_schema()::text")
                .fetch_one(&reopened)
                .await
                .unwrap(),
            None
        );
        let reader = PostgresEventRepository {
            pool: reopened.clone(),
        };
        let references = reader
            .read_committed(None, position, NonZeroUsize::MIN)
            .await
            .unwrap();
        let [reference] = references.as_slice() else {
            panic!("expected exactly one committed event")
        };
        assert_eq!(reference.stream.aggregate_id, job.to_string());
        let restarted = PostgresBackend::open_committed_feed(reopened.clone())
            .await
            .unwrap();
        assert_eq!(restarted.verify_committed_feed().await.unwrap(), head);
        let jobs = event_sorcery::JobRuntime::build(restarted.clone())
            .await
            .unwrap();
        assert_eq!(
            jobs.poll_jobs("fixture", 0, 10).await.unwrap(),
            [job.to_string()]
        );
        let protected: bool = sqlx::query_scalar(
            "SELECT NOT has_table_privilege(current_user, 'public.snapshots', 'INSERT,UPDATE,DELETE,TRUNCATE')
                AND NOT has_table_privilege(current_user, 'public.committed_events', 'INSERT,UPDATE,DELETE,TRUNCATE')",
        )
        .fetch_one(&reopened)
        .await
        .unwrap();
        assert!(protected);

        let store = event_sorcery::StoreBuilder::<crate::backend::tests::Note<1>, _>::with_backend(
            restarted,
        )
        .build()
        .await
        .unwrap();
        let stream = "fixture-note".to_owned();
        store.send(&stream, "first".to_owned()).await.unwrap();
        store.send(&stream, "second".to_owned()).await.unwrap();
        let snapshot: (i64, i64) = sqlx::query_as(
            "SELECT last_sequence, snapshot_version FROM public.snapshots
             WHERE aggregate_type = 'NativeNote' AND aggregate_id = $1",
        )
        .bind(&stream)
        .fetch_one(&reopened)
        .await
        .unwrap();
        assert_eq!(snapshot, (2, 1));
        let CommittedHead::At(through) = reader.committed_head().await.unwrap() else {
            panic!("expected committed command history");
        };
        let entries = reader
            .read_committed(Some(position), through, NonZeroUsize::new(4).unwrap())
            .await
            .unwrap();
        let event_types = entries
            .iter()
            .map(|entry| entry.stream.aggregate_type.as_str())
            .collect::<Vec<_>>();
        assert_eq!(
            event_types,
            [
                "SchemaRegistry",
                "SchemaRegistry",
                "NativeNote",
                "NativeNote"
            ]
        );
        drop(store);

        sqlx::query("DELETE FROM public.committed_feed_anchor")
            .execute(&owner)
            .await
            .unwrap();
        assert!(matches!(
            PostgresBackend::open_committed_feed(reopened.clone()).await,
            Err(crate::OpenFeedError::Feed(
                CommittedReadError::IncompleteHistory(HistoryFault::MissingAnchor)
            ))
        ));
        let anchors: i64 = sqlx::query_scalar("SELECT count(*) FROM public.committed_feed_anchor")
            .fetch_one(&owner)
            .await
            .unwrap();
        assert_eq!(anchors, 0);
        let mut switched = reopened.acquire().await.unwrap();
        sqlx::query("SET ROLE event_sorcery_feed_test_reader")
            .execute(&mut *switched)
            .await
            .unwrap();
        let switched_role = super::validate_runtime_feed_access(&mut switched).await;
        drop(switched);
        reopened.close().await;
        owner.close().await;
        let quoted = indexed_query::quote_identifier(&db);
        sqlx::query(sqlx::AssertSqlSafe(format!("DROP DATABASE {quoted}")))
            .execute(&pool)
            .await
            .unwrap();
        assert!(
            matches!(switched_role, Err(crate::OpenFeedError::IncompatibleWriter)),
            "{switched_role:?}"
        );
    }

    #[sqlx::test(migrations = false)]
    async fn activation_waits_for_in_flight_legacy_queue_write(pool: PgPool) {
        MIGRATOR.run(&pool).await.unwrap();
        sqlx::query("INSERT INTO public.committed_feed_lifecycle DEFAULT VALUES")
            .execute(&pool)
            .await
            .unwrap();
        let mut legacy = pool.begin().await.unwrap();
        let legacy_pid = sqlx::query_scalar::<_, i32>("SELECT pg_backend_pid()")
            .fetch_one(&mut *legacy)
            .await
            .unwrap();
        sqlx::query(
            "INSERT INTO public.job_queue_projection (view_id, version, payload)
             VALUES ($1, 1, '{}'::jsonb)",
        )
        .bind(JobId::new().to_string())
        .execute(&mut *legacy)
        .await
        .unwrap();

        let mut activation = pool.begin().await.unwrap();
        let activation_pid = sqlx::query_scalar::<_, i32>("SELECT pg_backend_pid()")
            .fetch_one(&mut *activation)
            .await
            .unwrap();
        let (result, ()) = tokio::join!(super::activate_fresh_feed(&mut activation), async {
            wait_for_blocker(&pool, activation_pid, legacy_pid).await;
            legacy.commit().await.unwrap();
        });
        assert!(matches!(
            result.unwrap_err(),
            super::ActivateFeedError::ExistingHistory
        ));
        activation.rollback().await.unwrap();
        let repository = PostgresEventRepository { pool };
        assert!(matches!(
            repository.committed_head().await.unwrap_err(),
            CommittedReadError::Inactive
        ));
    }

    #[sqlx::test(migrations = false)]
    async fn activation_refuses_a_marked_store_with_existing_job_history(pool: PgPool) {
        MIGRATOR.run(&pool).await.unwrap();
        sqlx::query("INSERT INTO public.committed_feed_lifecycle DEFAULT VALUES")
            .execute(&pool)
            .await
            .unwrap();
        let repository = PostgresEventRepository { pool: pool.clone() };
        let job = JobId::new();
        repository
            .enqueue(JobSeed::new(job, "legacy", json!({}), 0))
            .await
            .unwrap();

        let mut transaction = pool.begin().await.unwrap();
        assert!(matches!(
            super::activate_fresh_feed(&mut transaction)
                .await
                .unwrap_err(),
            super::ActivateFeedError::ExistingHistory
        ));
        transaction.rollback().await.unwrap();
        assert!(matches!(
            repository.committed_head().await.unwrap_err(),
            CommittedReadError::Inactive
        ));
        let counts: (i64, i64, i64) = sqlx::query_as(
            "SELECT (SELECT count(*) FROM public.events),
                    (SELECT count(*) FROM public.job_queue_projection),
                    (SELECT count(*) FROM public.committed_feed_anchor)",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(counts, (1, 1, 0));
    }

    #[sqlx::test(migrations = false)]
    async fn migrated_non_feed_store_accepts_existing_application_writer(pool: PgPool) {
        MIGRATOR.run(&pool).await.unwrap();
        sqlx::raw_sql(
            "GRANT USAGE ON SCHEMA public TO event_sorcery_feed_test;
             GRANT SELECT, INSERT ON public.events TO event_sorcery_feed_test;
             GRANT SELECT, INSERT, UPDATE ON public.job_queue_projection TO event_sorcery_feed_test;",
        ).execute(&pool).await.unwrap();
        let options = pool
            .connect_options()
            .as_ref()
            .clone()
            .username("event_sorcery_feed_test");
        let writer = PgPoolOptions::new()
            .max_connections(1)
            .connect_with(options)
            .await
            .unwrap();
        let repository = PostgresEventRepository {
            pool: writer.clone(),
        };
        let job = JobId::new();
        let result = repository
            .enqueue(JobSeed::new(job, "legacy-writer", json!({}), 0))
            .await;
        result.unwrap();
        let count: i64 =
            sqlx::query_scalar("SELECT count(*) FROM public.events WHERE aggregate_id = $1")
                .bind(job.to_string())
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(count, 1);
        let references: i64 = sqlx::query_scalar("SELECT count(*) FROM public.committed_events")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(references, 0);
        let activation = crate::activate_committed_feed(&pool, "event_sorcery_feed_test").await;
        // The legacy role's direct grants are incompatible with activation.
        assert!(matches!(
            activation,
            Err(crate::ActivateFeedError::IncompatibleWriter)
        ));

        // Either kind of orphaned metadata must select the private writer path.
        for (insert, cleanup) in [
            (
                "INSERT INTO public.committed_feed_anchor (generation)
                 VALUES (pg_catalog.gen_random_uuid())",
                "DELETE FROM public.committed_feed_anchor",
            ),
            (
                "INSERT INTO public.committed_events
                     (generation, position, aggregate_type, aggregate_id, sequence)
                 SELECT pg_catalog.gen_random_uuid(), 1, aggregate_type, aggregate_id, sequence
                 FROM public.events WHERE aggregate_type = 'job'",
                "DELETE FROM public.committed_events",
            ),
        ] {
            assert_eq!(
                sqlx::query(insert)
                    .execute(&pool)
                    .await
                    .unwrap()
                    .rows_affected(),
                1
            );
            let outcome = repository
                .enqueue(JobSeed::new(JobId::new(), "legacy-writer", json!({}), 0))
                .await;
            let Err(cqrs_es::persist::PersistenceError::ConnectionError(error)) = outcome else {
                panic!("the ordinary login must not bypass the private lock: {outcome:?}");
            };
            let driver = error.downcast_ref::<sqlx::Error>().unwrap();
            assert_eq!(
                driver.as_database_error().unwrap().code().as_deref(),
                Some("42501"),
                "metadata fixture: {insert}"
            );
            sqlx::query(cleanup).execute(&pool).await.unwrap();
        }
        writer.close().await;
        let count: i64 = sqlx::query_scalar("SELECT count(*) FROM public.events")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(count, 1);
    }

    #[sqlx::test(migrations = false)]
    async fn provisioner_cannot_attest_an_existing_database(pool: PgPool) {
        MIGRATOR.run(&pool).await.unwrap();
        let database: String = sqlx::query_scalar("SELECT current_database()::text")
            .fetch_one(&pool)
            .await
            .unwrap();
        let mut write = pool.begin().await.unwrap();
        let mode = super::FeedAppend::lock_metadata_in(&mut write, "public")
            .await
            .unwrap();
        assert!(matches!(mode, super::FeedWriteMode::Unmarked));
        let result =
            crate::provision_committed_feed(&pool, &database, "event_sorcery_feed_test").await;
        let Err(crate::ProvisionFeedError::Storage(error)) = result else {
            panic!("provisioning must reject the database after a negative probe: {result:?}");
        };
        assert_eq!(
            error.as_database_error().unwrap().code().as_deref(),
            Some("42P04")
        );
        let repository = PostgresEventRepository { pool: pool.clone() };
        let seed = JobSeed::new(JobId::new(), "legacy-writer", json!({}), 0);
        let event = seed.event().unwrap();
        crate::event_repository::append_events(
            &repository.official(),
            &mut write,
            None,
            &event.aggregate_type,
            std::slice::from_ref(&event),
        )
        .await
        .unwrap();
        write.commit().await.unwrap();
        let event_count: i64 = sqlx::query_scalar("SELECT count(*) FROM public.events")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(event_count, 1);
        let markers: i64 =
            sqlx::query_scalar("SELECT count(*) FROM public.committed_feed_lifecycle")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(markers, 0);
    }

    #[sqlx::test(migrations = false)]
    async fn activation_requires_a_marker_and_publishes_its_anchor_atomically(pool: PgPool) {
        MIGRATOR.run(&pool).await.unwrap();
        let repository = PostgresEventRepository { pool: pool.clone() };
        let mut unmarked = pool.begin().await.unwrap();
        assert!(matches!(
            super::activate_fresh_feed(&mut unmarked).await.unwrap_err(),
            super::ActivateFeedError::UnknownProvenance
        ));
        unmarked.rollback().await.unwrap();
        sqlx::query("INSERT INTO public.committed_feed_lifecycle DEFAULT VALUES")
            .execute(&pool)
            .await
            .unwrap();

        let mut activation = pool.begin().await.unwrap();
        let generation = super::activate_fresh_feed(&mut activation).await.unwrap();
        assert!(matches!(
            repository.committed_head().await.unwrap_err(),
            CommittedReadError::Inactive
        ));
        activation.rollback().await.unwrap();
        assert!(matches!(
            repository.committed_head().await.unwrap_err(),
            CommittedReadError::Inactive
        ));

        let mut activation = pool.begin().await.unwrap();
        let retry = super::activate_fresh_feed(&mut activation).await.unwrap();
        activation.commit().await.unwrap();
        assert_ne!(retry, generation);
        assert_eq!(
            repository.committed_head().await.unwrap(),
            CommittedHead::Empty { generation: retry }
        );
    }

    #[sqlx::test(migrations = false)]
    async fn opening_runtime_feed_rejects_owner_even_with_valid_head(pool: PgPool) {
        provision_committed_job_feed(&pool).await;
        assert!(matches!(
            PostgresBackend::open_committed_feed(pool).await,
            Err(crate::OpenFeedError::IncompatibleWriter)
        ));
    }

    #[sqlx::test(migrations = false)]
    async fn feed_runtime_refuses_the_storage_owner(pool: PgPool) {
        provision_committed_job_feed(&pool).await;
        let backend = PostgresBackend { pool: pool.clone() };
        let head = backend.verify_committed_feed().await.unwrap();
        assert!(matches!(
            super::verify_runtime_feed_access(&pool).await.unwrap_err(),
            crate::OpenFeedError::IncompatibleWriter
        ));
        assert_eq!(backend.verify_committed_feed().await.unwrap(), head);
    }

    #[sqlx::test(migrations = false)]
    async fn feed_reopen_checks_migrations_without_repairing_them(pool: PgPool) {
        provision_committed_job_feed(&pool).await;
        let repository = PostgresEventRepository { pool: pool.clone() };
        let initial = repository.committed_head().await.unwrap();
        assert_eq!(super::verify_open_feed(&pool).await.unwrap(), initial);

        let version = MIGRATOR.iter().last().unwrap().version;
        sqlx::query("UPDATE public._sqlx_migrations SET success = false WHERE version = $1")
            .bind(version)
            .execute(&pool)
            .await
            .unwrap();
        assert!(matches!(super::verify_open_feed(&pool).await.unwrap_err(),
            super::OpenFeedError::MigrationMismatch { version: failed } if failed == version));
        let success: bool =
            sqlx::query_scalar("SELECT success FROM public._sqlx_migrations WHERE version = $1")
                .bind(version)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert!(!success);
        assert_eq!(repository.committed_head().await.unwrap(), initial);
    }

    #[sqlx::test(migrations = false)]
    async fn feed_reopen_refuses_missing_predecessor_uniqueness(pool: PgPool) {
        provision_committed_job_feed(&pool).await;
        let initial = super::verify_open_feed(&pool).await.unwrap();
        for ddl in [
            "ALTER TABLE public.committed_events
             DROP CONSTRAINT committed_events_generation_predecessor_key",
            "ALTER TABLE public.committed_events
             ADD UNIQUE (generation, predecessor)",
        ] {
            sqlx::query(ddl).execute(&pool).await.unwrap();
            assert!(matches!(
                super::verify_open_feed(&pool).await.unwrap_err(),
                super::OpenFeedError::PredecessorUniqueness
            ));
        }
        let repository = PostgresEventRepository { pool };
        assert_eq!(repository.committed_head().await.unwrap(), initial);
    }

    #[sqlx::test(migrations = false)]
    async fn feed_reopen_refuses_missing_metadata_without_creating_a_generation(pool: PgPool) {
        MIGRATOR.run(&pool).await.unwrap();
        let backend = PostgresBackend { pool: pool.clone() };
        assert!(matches!(
            backend.verify_committed_feed().await.unwrap_err(),
            crate::OpenFeedError::Feed(CommittedReadError::IncompleteHistory(
                HistoryFault::InvalidMetadata
            ))
        ));
        let markers: i64 = sqlx::query_scalar("SELECT count(*) FROM committed_feed_lifecycle")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(markers, 0);
    }

    #[sqlx::test(migrations = false)]
    async fn fenced_snapshot_clear_requires_complete_retained_history(pool: PgPool) {
        provision_committed_job_feed(&pool).await;
        sqlx::query(
            "INSERT INTO public.snapshots (aggregate_type, aggregate_id, last_sequence, payload)
             VALUES ('job', 'missing', 1, '{}'::jsonb), ('job', 'empty', 0, '{}'::jsonb)",
        )
        .execute(&pool)
        .await
        .unwrap();
        let clear = || {
            sqlx::query_scalar::<_, i64>("SELECT public.clear_committed_snapshots($1)")
                .bind("job")
                .fetch_one(&pool)
        };
        let error = clear().await.unwrap_err();
        let source = error.as_database_error().unwrap();
        assert_eq!(source.code().as_deref(), Some("55000"));
        let remaining: i64 = sqlx::query_scalar("SELECT count(*) FROM public.snapshots")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(remaining, 2);

        let repository = PostgresEventRepository { pool: pool.clone() };
        let job = JobId::new();
        repository
            .enqueue(JobSeed::new(job, "fixture", json!({}), 0))
            .await
            .unwrap();
        sqlx::query("UPDATE public.snapshots SET aggregate_id = $1 WHERE aggregate_id = 'missing'")
            .bind(job.to_string())
            .execute(&pool)
            .await
            .unwrap();
        assert_eq!(clear().await.unwrap(), 2);
    }

    #[sqlx::test(migrations = false)]
    async fn fenced_append_preserves_stream_order_without_requiring_dense_sequences(pool: PgPool) {
        provision_committed_job_feed(&pool).await;
        let append = |sequence: i64| {
            sqlx::query(
                "SELECT public.append_committed_event(
                    'Counter', 'fixture', $1, 'Incremented', '1', '{}'::jsonb, '{}'::jsonb
                 )",
            )
            .bind(sequence)
        };
        let mut transaction = pool.begin().await.unwrap();
        append(1).execute(&mut *transaction).await.unwrap();
        append(3).execute(&mut *transaction).await.unwrap();
        transaction.commit().await.unwrap();

        let reader = PostgresEventRepository { pool: pool.clone() };
        let CommittedHead::At(head) = reader.committed_head().await.unwrap() else {
            panic!("expected the committed stream boundary");
        };
        let error = append(2).execute(&pool).await.unwrap_err();
        assert_eq!(
            error.as_database_error().unwrap().code().as_deref(),
            Some("22023")
        );
        assert_eq!(
            reader.committed_head().await.unwrap(),
            CommittedHead::At(head)
        );
        let sequences: (Vec<i64>, Vec<i64>) = sqlx::query_as(
            "SELECT (SELECT array_agg(sequence ORDER BY position) FROM public.committed_events),
                    (SELECT array_agg(sequence ORDER BY sequence) FROM public.events)",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(sequences, (vec![1, 3], vec![1, 3]));
    }

    #[sqlx::test(migrations = false)]
    async fn suppressed_anchor_insert_keeps_activation_retryable(pool: PgPool) {
        MIGRATOR.run(&pool).await.unwrap();
        sqlx::raw_sql(
            "INSERT INTO public.committed_feed_lifecycle DEFAULT VALUES;
             CREATE FUNCTION skip_anchor() RETURNS trigger LANGUAGE plpgsql AS $$
             BEGIN RETURN NULL; END; $$;
             CREATE TRIGGER skip_anchor BEFORE INSERT ON public.committed_feed_anchor
                 FOR EACH ROW EXECUTE FUNCTION skip_anchor();",
        )
        .execute(&pool)
        .await
        .unwrap();
        let mut activation = pool.begin().await.unwrap();
        let result = super::activate_fresh_feed(&mut activation).await;
        activation.rollback().await.unwrap();
        assert!(matches!(
            result,
            Err(super::ActivateFeedError::Storage(sqlx::Error::RowNotFound))
        ));
        sqlx::query("DROP TRIGGER skip_anchor ON public.committed_feed_anchor")
            .execute(&pool)
            .await
            .unwrap();
        let mut retry = pool.begin().await.unwrap();
        let generation = super::activate_fresh_feed(&mut retry).await.unwrap();
        retry.commit().await.unwrap();
        assert_eq!(
            PostgresEventRepository { pool }
                .committed_head()
                .await
                .unwrap(),
            CommittedHead::Empty { generation }
        );
    }

    #[sqlx::test(migrations = false)]
    async fn suppressed_anchor_update_rolls_back_enqueue(pool: PgPool) {
        provision_committed_job_feed(&pool).await;
        sqlx::raw_sql(
            "CREATE FUNCTION skip_anchor() RETURNS trigger LANGUAGE plpgsql AS $$
             BEGIN RETURN NULL; END; $$;
             CREATE TRIGGER skip_anchor BEFORE UPDATE ON public.committed_feed_anchor
                 FOR EACH ROW EXECUTE FUNCTION skip_anchor();",
        )
        .execute(&pool)
        .await
        .unwrap();
        let repository = PostgresEventRepository { pool: pool.clone() };
        let result = repository
            .enqueue(JobSeed::new(JobId::new(), "fixture", json!({}), 0))
            .await;
        let stored: (i64, i64, i64, Option<i64>) = sqlx::query_as(
            "SELECT (SELECT count(*) FROM public.events),
                    (SELECT count(*) FROM public.committed_events),
                    (SELECT count(*) FROM public.job_queue_projection),
                    position FROM public.committed_feed_anchor WHERE singleton",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(stored, (0, 0, 0, None), "enqueue result: {result:?}");
        let cqrs_es::persist::PersistenceError::ConnectionError(cause) = result.unwrap_err() else {
            panic!("expected a feed append error");
        };
        let error = cause.downcast_ref::<sqlx::Error>().unwrap();
        assert_eq!(
            error.as_database_error().unwrap().code().as_deref(),
            Some("55000")
        );
    }

    #[sqlx::test(migrations = false)]
    async fn fenced_append_rolls_back_when_storage_skips_the_reference(pool: PgPool) {
        provision_committed_job_feed(&pool).await;
        sqlx::raw_sql(
            "CREATE FUNCTION skip_feed_reference() RETURNS trigger LANGUAGE plpgsql AS $$
             BEGIN RETURN NULL; END;
             $$;
             CREATE TRIGGER skip_feed_reference BEFORE INSERT ON public.committed_events
                 FOR EACH ROW EXECUTE FUNCTION skip_feed_reference();",
        )
        .execute(&pool)
        .await
        .unwrap();
        let reader = PostgresEventRepository { pool: pool.clone() };
        let head = reader.committed_head().await.unwrap();
        let result = sqlx::query(
            "SELECT public.append_committed_event(
                'Counter', 'fixture', 1, 'Incremented', '1', '{}'::jsonb, '{}'::jsonb
             )",
        )
        .execute(&pool)
        .await;
        let stored: (i64, i64, Option<i64>) = sqlx::query_as(
            "SELECT (SELECT count(*) FROM public.events),
                    (SELECT count(*) FROM public.committed_events),
                    (SELECT position FROM public.committed_feed_anchor WHERE singleton)",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(stored, (0, 0, None), "append result: {result:?}");
        let error = result.unwrap_err();
        assert_eq!(
            error.as_database_error().unwrap().code().as_deref(),
            Some("55000")
        );
        assert_eq!(reader.committed_head().await.unwrap(), head);
    }

    #[sqlx::test(migrations = false)]
    async fn fenced_snapshot_insert_and_update_preserve_version_checks(pool: PgPool) {
        provision_committed_job_feed(&pool).await;
        let write = |sequence: i64, version: i64| {
            sqlx::query_scalar::<_, i64>(
                "SELECT public.write_committed_snapshot($1, $2, $3, $4, $5)",
            )
            .bind("Counter")
            .bind("fixture")
            .bind(sequence)
            .bind(version)
            .bind(json!({"sequence": sequence}))
        };
        let append = |sequence: i64| {
            sqlx::query(
                "SELECT public.append_committed_event(\
                    'Counter', 'fixture', $1, 'Incremented', '1', '{}'::jsonb, '{}'::jsonb\
                 )",
            )
            .bind(sequence)
        };

        let error = write(3, 1).fetch_one(&pool).await.unwrap_err();
        assert_eq!(
            error.as_database_error().unwrap().code().as_deref(),
            Some("22023")
        );

        let mut transaction = pool.begin().await.unwrap();
        for sequence in 1..=3 {
            append(sequence).execute(&mut *transaction).await.unwrap();
        }
        assert_eq!(write(3, 1).fetch_one(&mut *transaction).await.unwrap(), 1);
        transaction.commit().await.unwrap();

        let error = write(4, 2).fetch_one(&pool).await.unwrap_err();
        assert_eq!(
            error.as_database_error().unwrap().code().as_deref(),
            Some("22023")
        );
        assert_eq!(write(3, 3).fetch_one(&pool).await.unwrap(), 0);
        assert_eq!(write(2, 2).fetch_one(&pool).await.unwrap(), 0);

        for sequence in 4..=5 {
            append(sequence).execute(&pool).await.unwrap();
        }
        assert_eq!(write(5, 2).fetch_one(&pool).await.unwrap(), 1);
        let saved: (i64, i64, serde_json::Value) =
            sqlx::query_as("SELECT last_sequence, snapshot_version, payload FROM snapshots")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(saved, (5, 2, json!({"sequence": 5})));
    }

    #[sqlx::test(migrations = false)]
    async fn ordinary_migrations_keep_active_append_private(pool: PgPool) {
        MIGRATOR.run(&pool).await.unwrap();
        let is_private: Option<bool> = sqlx::query_scalar(
            "SELECT routine.prosecdef AND NOT EXISTS (
                 SELECT 1 FROM pg_catalog.aclexplode(COALESCE(
                     routine.proacl, pg_catalog.acldefault('f', routine.proowner)
                 )) acl
                 WHERE acl.grantee = 0 AND acl.privilege_type = 'EXECUTE'
             )
             FROM pg_catalog.pg_proc routine
             WHERE routine.oid = pg_catalog.to_regprocedure(
                 'public.append_committed_event(text,text,bigint,text,text,jsonb,jsonb)'
             )",
        )
        .fetch_optional(&pool)
        .await
        .unwrap();
        assert_eq!(is_private, Some(true));
    }

    #[sqlx::test(migrations = false)]
    async fn ordinary_migrations_install_only_a_private_feed_lock(pool: PgPool) {
        MIGRATOR.run(&pool).await.unwrap();
        let lock: (bool, String, bool) = sqlx::query_as(
            "SELECT routine.prosecdef, routine.proconfig[1], EXISTS (
                 SELECT 1 FROM pg_catalog.aclexplode(COALESCE(
                     routine.proacl, pg_catalog.acldefault('f', routine.proowner)
                 )) acl
                 WHERE acl.grantee = 0 AND acl.privilege_type = 'EXECUTE'
             )
             FROM pg_catalog.pg_proc routine
             WHERE routine.oid = pg_catalog.to_regprocedure('public.lock_committed_feed()')",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(
            lock,
            (true, "search_path=pg_catalog, pg_temp".into(), false)
        );
        let markers: i64 = sqlx::query_scalar("SELECT count(*) FROM committed_feed_lifecycle")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(markers, 0);
    }

    #[sqlx::test(migrations = false)]
    async fn head_distinguishes_empty_generation_from_missing_anchor(pool: PgPool) {
        MIGRATOR.run(&pool).await.unwrap();
        let repository = PostgresEventRepository { pool: pool.clone() };
        let generation = "4647b956-0af1-47fd-89a0-6a17f81e3d4c";
        let error = repository.committed_head().await.unwrap_err();
        assert!(matches!(error, CommittedReadError::Inactive));

        // Seed storage directly to isolate the reader from writer activation.
        sqlx::query("INSERT INTO committed_feed_lifecycle (generation) VALUES ($1::text::uuid)")
            .bind(generation)
            .execute(&pool)
            .await
            .unwrap();
        let error = repository.committed_head().await.unwrap_err();
        assert!(matches!(
            error,
            CommittedReadError::IncompleteHistory(HistoryFault::MissingAnchor)
        ));

        sqlx::query("INSERT INTO committed_feed_anchor (generation) VALUES ($1::text::uuid)")
            .bind(generation)
            .execute(&pool)
            .await
            .unwrap();
        let empty_generation: FeedGeneration = serde_json::from_value(json!(generation)).unwrap();
        assert_eq!(
            repository.committed_head().await.unwrap(),
            CommittedHead::Empty {
                generation: empty_generation
            }
        );

        sqlx::query("UPDATE committed_feed_anchor SET position = 9")
            .execute(&pool)
            .await
            .unwrap();
        let error = repository.committed_head().await.unwrap_err();
        assert!(matches!(
            error,
            CommittedReadError::IncompleteHistory(HistoryFault::MissingAnchor)
        ));
    }

    #[sqlx::test(migrations = false)]
    async fn head_uses_the_anchor_and_rejects_a_later_reference(pool: PgPool) {
        MIGRATOR.run(&pool).await.unwrap();
        let repository = PostgresEventRepository { pool: pool.clone() };
        let first = JobId::new();
        let second = JobId::new();
        for job in [first, second] {
            repository
                .enqueue(JobSeed::new(job, "fixture", json!({}), 0))
                .await
                .unwrap();
        }
        let generation = "4647b956-0af1-47fd-89a0-6a17f81e3d4c";
        sqlx::raw_sql(
            "INSERT INTO committed_feed_lifecycle (generation)
                 VALUES ('4647b956-0af1-47fd-89a0-6a17f81e3d4c');
             INSERT INTO committed_feed_anchor (generation, position)
                 SELECT generation, 9 FROM committed_feed_lifecycle;",
        )
        .execute(&pool)
        .await
        .unwrap();
        let insert_reference = "INSERT INTO committed_events
                (generation, position, predecessor, aggregate_type, aggregate_id, sequence)
            SELECT lifecycle.generation, $2, $3, events.aggregate_type, events.aggregate_id, events.sequence
            FROM events CROSS JOIN committed_feed_lifecycle lifecycle
            WHERE events.aggregate_id = $1";
        sqlx::query(insert_reference)
            .bind(first.to_string())
            .bind(9_i64)
            .bind(None::<i64>)
            .execute(&pool)
            .await
            .unwrap();
        let CommittedHead::At(cursor) = repository.committed_head().await.unwrap() else {
            panic!("expected a populated head");
        };
        assert_eq!(
            serde_json::to_value(cursor).unwrap(),
            json!({"generation": generation, "position": 9})
        );

        for other in [
            "00000000-0000-0000-0000-000000000000",
            "ffffffff-ffff-ffff-ffff-ffffffffffff",
        ] {
            let mut transaction = pool.begin().await.unwrap();
            sqlx::query(
                "INSERT INTO public.committed_events
                         (generation, position, aggregate_type, aggregate_id, sequence)
                         SELECT $1::text::uuid, 1, aggregate_type, aggregate_id, sequence
                         FROM public.events WHERE aggregate_id = $2",
            )
            .bind(other)
            .bind(second.to_string())
            .execute(&mut *transaction)
            .await
            .unwrap();
            assert!(matches!(
                super::read_head(&mut *transaction).await,
                Err(CommittedReadError::IncompleteHistory(
                    HistoryFault::InvalidMetadata
                ))
            ));
            transaction.rollback().await.unwrap();
        }

        sqlx::query(insert_reference)
            .bind(second.to_string())
            .bind(15_i64)
            .bind(9_i64)
            .execute(&pool)
            .await
            .unwrap();
        let error = repository.committed_head().await.unwrap_err();
        assert!(matches!(
            error,
            CommittedReadError::IncompleteHistory(HistoryFault::InvalidMetadata)
        ));

        let limit = NonZeroUsize::MIN;
        let error = repository
            .read_committed(None, cursor, limit)
            .await
            .unwrap_err();
        assert!(matches!(
            error,
            CommittedReadError::IncompleteHistory(HistoryFault::InvalidMetadata)
        ));

        sqlx::query("UPDATE committed_feed_anchor SET position = 15")
            .execute(&pool)
            .await
            .unwrap();
        let through = CommittedPosition::from_storage(generation.parse().unwrap(), 15).unwrap();
        let first_page = repository
            .read_committed(None, through, limit)
            .await
            .unwrap();
        let [reference] = first_page.as_slice() else {
            panic!("expected one first-page reference");
        };
        assert_eq!(reference.position, cursor);
        assert_eq!(reference.stream.aggregate_id, first.to_string());
        assert_eq!(reference.sequence, NonZeroUsize::MIN);
        let loaded = CommittedEventReader::load_committed(&repository, reference)
            .await
            .unwrap();
        assert_eq!(loaded.aggregate_id, first.to_string());
        assert_eq!(loaded.aggregate_type, reference.stream.aggregate_type);
        assert_eq!(loaded.sequence, 1);
        assert_eq!(loaded.payload["Enqueued"]["kind"], json!("fixture"));

        let mut changed = reference.clone();
        changed.stream.aggregate_id = second.to_string();
        let error = repository.load_committed(&changed).await.unwrap_err();
        assert!(
            matches!(error, CommittedReadError::IncompleteHistory(HistoryFault::ReferenceMismatch(position)) if position == cursor)
        );
        changed.position = CommittedPosition::from_storage(
            "c5800eb4-795a-41ce-96bc-8fa5489c7a98".parse().unwrap(),
            9,
        )
        .unwrap();
        let error = repository.load_committed(&changed).await.unwrap_err();
        assert!(matches!(error, CommittedReadError::ForeignGeneration));
        let second_page = repository
            .read_committed(Some(cursor), through, limit)
            .await
            .unwrap();
        let [reference] = second_page.as_slice() else {
            panic!("expected one second-page reference");
        };
        assert_eq!(reference.position, through);
        assert_eq!(reference.stream.aggregate_id, second.to_string());
        assert_eq!(
            repository
                .read_committed(None, cursor, NonZeroUsize::new(3).unwrap())
                .await
                .unwrap(),
            first_page
        );

        verify_page_input_precedence(&repository, cursor, through, changed.position).await;

        // Model storage damage outside the supported write paths.
        sqlx::query(
            "ALTER TABLE committed_events
             DROP CONSTRAINT committed_events_aggregate_type_aggregate_id_sequence_fkey",
        )
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query("DELETE FROM events WHERE aggregate_id = $1")
            .bind(first.to_string())
            .execute(&pool)
            .await
            .unwrap();
        let error = repository.load_committed(&first_page[0]).await.unwrap_err();
        assert!(
            matches!(error, CommittedReadError::IncompleteHistory(HistoryFault::MissingEnvelope(position)) if position == cursor)
        );

        sqlx::query("DELETE FROM committed_events WHERE position = 9")
            .execute(&pool)
            .await
            .unwrap();
        let error = repository.load_committed(&first_page[0]).await.unwrap_err();
        assert!(
            matches!(error, CommittedReadError::IncompleteHistory(HistoryFault::MissingReference(position)) if position == cursor)
        );
        let error = repository
            .read_committed(Some(cursor), through, limit)
            .await
            .unwrap_err();
        assert!(
            matches!(error, CommittedReadError::IncompleteHistory(HistoryFault::MissingBoundary(missing)) if missing == cursor)
        );
        let error = repository
            .read_committed(Some(cursor), cursor, limit)
            .await
            .unwrap_err();
        assert!(matches!(
            error,
            CommittedReadError::IncompleteHistory(HistoryFault::MissingBoundary(missing))
                if missing == cursor
        ));
        let error = repository
            .read_committed(None, through, limit)
            .await
            .unwrap_err();
        assert!(
            matches!(error, CommittedReadError::IncompleteHistory(HistoryFault::BrokenPredecessor { expected: None, next }) if next == through)
        );
    }

    async fn verify_page_input_precedence(
        repository: &PostgresEventRepository,
        cursor: CommittedPosition,
        through: CommittedPosition,
        foreign: CommittedPosition,
    ) {
        let limit = NonZeroUsize::MIN;
        assert_eq!(
            repository
                .read_committed(Some(cursor), cursor, limit)
                .await
                .unwrap(),
            []
        );
        let error = repository
            .read_committed(Some(through), cursor, limit)
            .await
            .unwrap_err();
        assert!(matches!(error, CommittedReadError::InvalidRange));
        let (generation, _) = through.into_storage().unwrap();
        let beyond = CommittedPosition::from_storage(generation, 16).unwrap();
        let error = repository
            .read_committed(None, beyond, limit)
            .await
            .unwrap_err();
        assert!(matches!(error, CommittedReadError::InvalidRange));
        let error = repository
            .read_committed(Some(foreign), beyond, limit)
            .await
            .unwrap_err();
        assert!(matches!(error, CommittedReadError::ForeignGeneration));

        #[cfg(target_pointer_width = "64")]
        {
            let missing = CommittedPosition::from_storage(generation, 10).unwrap();
            let error = repository
                .read_committed(None, missing, NonZeroUsize::MAX)
                .await
                .unwrap_err();
            assert!(matches!(error, CommittedReadError::InvalidLimit));
        }
    }

    #[sqlx::test(migrations = false)]
    async fn paging_rejects_missing_live_anchor_before_seeking(pool: PgPool) {
        MIGRATOR.run(&pool).await.unwrap();
        let generation = "4647b956-0af1-47fd-89a0-6a17f81e3d4c";
        sqlx::query("INSERT INTO committed_feed_lifecycle (generation) VALUES ($1::text::uuid)")
            .bind(generation)
            .execute(&pool)
            .await
            .unwrap();
        let through = CommittedPosition::from_storage(generation.parse().unwrap(), 1).unwrap();
        let repository = PostgresEventRepository { pool };
        let error = repository
            .read_committed(None, through, NonZeroUsize::MIN)
            .await
            .unwrap_err();
        assert!(
            matches!(
                error,
                CommittedReadError::IncompleteHistory(HistoryFault::MissingAnchor)
            ),
            "{error:?}"
        );
    }

    #[sqlx::test(migrations = false)]
    async fn enqueue_advances_the_feed_only_when_the_queue_write_commits(pool: PgPool) {
        MIGRATOR.run(&pool).await.unwrap();
        sqlx::raw_sql(
            "INSERT INTO committed_feed_lifecycle (generation) VALUES (gen_random_uuid());
             INSERT INTO committed_feed_anchor (generation)
                 SELECT generation FROM committed_feed_lifecycle;",
        )
        .execute(&pool)
        .await
        .unwrap();
        let repository = PostgresEventRepository { pool: pool.clone() };
        let job = JobId::new();
        repository
            .enqueue(JobSeed::new(job, "fixture", json!({}), 0))
            .await
            .unwrap();
        let CommittedHead::At(committed) = repository.committed_head().await.unwrap() else {
            panic!("successful enqueue must advance the committed head");
        };
        let page = repository
            .read_committed(None, committed, NonZeroUsize::MIN)
            .await
            .unwrap();
        assert_eq!(page.len(), 1);
        assert_eq!(page[0].stream.aggregate_id, job.to_string());

        sqlx::query("ALTER TABLE job_queue_projection ADD CHECK (kind <> 'rejected')")
            .execute(&pool)
            .await
            .unwrap();
        let rejected = JobId::new();
        let error = repository
            .enqueue(JobSeed::new(rejected, "rejected", json!({}), 0))
            .await
            .unwrap_err();
        assert!(matches!(
            error,
            cqrs_es::persist::PersistenceError::ConnectionError(_)
        ));
        assert_eq!(
            repository.committed_head().await.unwrap(),
            CommittedHead::At(committed)
        );
        let count: i64 = sqlx::query_scalar("SELECT count(*) FROM events WHERE aggregate_id = $1")
            .bind(rejected.to_string())
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(count, 0);
    }

    #[sqlx::test(migrations = false)]
    async fn genesis_replay_detects_missing_history_before_a_valid_resume_cursor(pool: PgPool) {
        MIGRATOR.run(&pool).await.unwrap();
        sqlx::raw_sql(
            "INSERT INTO committed_feed_lifecycle (generation) VALUES (gen_random_uuid());
             INSERT INTO committed_feed_anchor (generation)
                 SELECT generation FROM committed_feed_lifecycle;",
        )
        .execute(&pool)
        .await
        .unwrap();
        let repository = PostgresEventRepository { pool: pool.clone() };
        for label in ["first", "checkpoint", "suffix"] {
            repository
                .enqueue(JobSeed::new(JobId::new(), label, json!({}), 0))
                .await
                .unwrap();
        }
        let CommittedHead::At(head) = repository.committed_head().await.unwrap() else {
            panic!("expected the boundary of three committed events");
        };
        let limit = NonZeroUsize::new(4).unwrap();
        let history = repository.read_committed(None, head, limit).await.unwrap();
        let [first, checkpoint, suffix] = history.as_slice() else {
            panic!("expected three references");
        };
        let (generation, position) = first.position.into_storage().unwrap();

        // Inject loss as the database owner, outside the supported writer path.
        let deleted = sqlx::query(
            "DELETE FROM committed_events WHERE generation = $1::text::uuid AND position = $2",
        )
        .bind(generation.to_string())
        .bind(position)
        .execute(&pool)
        .await
        .unwrap();
        assert_eq!(deleted.rows_affected(), 1);

        let reopened = PostgresEventRepository { pool };
        assert_eq!(
            reopened.committed_head().await.unwrap(),
            CommittedHead::At(head)
        );
        let page = reopened
            .read_committed(Some(checkpoint.position), head, limit)
            .await
            .unwrap();
        assert_eq!(page.as_slice(), std::slice::from_ref(suffix));
        let envelope = reopened.load_committed(suffix).await.unwrap();
        assert_eq!(envelope.payload["Enqueued"]["kind"], json!("suffix"));

        let error = reopened
            .read_committed(None, head, limit)
            .await
            .unwrap_err();
        assert!(matches!(
            error,
            CommittedReadError::IncompleteHistory(HistoryFault::BrokenPredecessor {
                expected: None,
                next,
            }) if next == checkpoint.position
        ));
    }

    #[sqlx::test(migrations = false)]
    async fn definitive_commit_rejection_preserves_the_previous_feed_head(pool: PgPool) {
        MIGRATOR.run(&pool).await.unwrap();
        sqlx::raw_sql(
            r"
            INSERT INTO committed_feed_lifecycle (generation) VALUES (gen_random_uuid());
            INSERT INTO committed_feed_anchor (generation)
                SELECT generation FROM committed_feed_lifecycle;
            CREATE FUNCTION reject_feed_commit() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
                RAISE check_violation USING MESSAGE = 'reject feed commit';
            END;
            $$;
            CREATE CONSTRAINT TRIGGER reject_feed_commit
            AFTER INSERT ON committed_events DEFERRABLE INITIALLY DEFERRED
            FOR EACH ROW EXECUTE FUNCTION reject_feed_commit();
            ",
        )
        .execute(&pool)
        .await
        .unwrap();
        let repository = PostgresEventRepository { pool: pool.clone() };
        let head = repository.committed_head().await.unwrap();
        let error = repository
            .enqueue(JobSeed::new(JobId::new(), "fixture", json!({}), 0))
            .await
            .unwrap_err();
        let cqrs_es::persist::PersistenceError::ConnectionError(source) = error else {
            panic!("expected a definitive database rejection: {error:?}");
        };
        let source = source.downcast_ref::<sqlx::Error>().unwrap();
        assert_eq!(
            source.as_database_error().unwrap().code().as_deref(),
            Some("23514")
        );
        assert_eq!(repository.committed_head().await.unwrap(), head);
        let counts: (i64, i64, i64) = sqlx::query_as(
            "SELECT (SELECT count(*) FROM events),
                    (SELECT count(*) FROM committed_events),
                    (SELECT count(*) FROM job_queue_projection)",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(counts, (0, 0, 0));
    }

    #[sqlx::test(migrations = false)]
    async fn append_refuses_to_extend_an_anchor_with_missing_history(pool: PgPool) {
        MIGRATOR.run(&pool).await.unwrap();
        sqlx::raw_sql(
            "INSERT INTO committed_feed_lifecycle (generation) VALUES (gen_random_uuid());
             INSERT INTO committed_feed_anchor (generation, position)
                 SELECT generation, 9 FROM committed_feed_lifecycle;",
        )
        .execute(&pool)
        .await
        .unwrap();

        let repository = PostgresEventRepository { pool: pool.clone() };
        let error = repository
            .enqueue(JobSeed::new(JobId::new(), "fixture", json!({}), 0))
            .await
            .unwrap_err();
        let cqrs_es::persist::PersistenceError::UnknownError(source) = error else {
            panic!("expected a typed history fault: {error:?}");
        };
        assert!(matches!(
            source.downcast_ref::<HistoryFault>(),
            Some(HistoryFault::MissingAnchor)
        ));
        let counts: (i64, i64, i64) = sqlx::query_as(
            "SELECT (SELECT count(*) FROM events),
                    (SELECT count(*) FROM committed_events),
                    (SELECT count(*) FROM job_queue_projection)",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(counts, (0, 0, 0));
    }

    #[sqlx::test(migrations = false)]
    async fn exhausted_feed_position_rolls_back_the_next_enqueue(pool: PgPool) {
        MIGRATOR.run(&pool).await.unwrap();
        let repository = PostgresEventRepository { pool: pool.clone() };
        let existing = JobId::new();
        repository
            .enqueue(JobSeed::new(existing, "fixture", json!({}), 0))
            .await
            .unwrap();

        // A single reference at the storage ceiling is valid: positions may have gaps.
        sqlx::raw_sql(
            "INSERT INTO committed_feed_lifecycle (generation) VALUES (gen_random_uuid());
             INSERT INTO committed_events
                 (generation, position, aggregate_type, aggregate_id, sequence)
                 SELECT generation, 9223372036854775807, aggregate_type, aggregate_id, sequence
                 FROM committed_feed_lifecycle CROSS JOIN events;
             INSERT INTO committed_feed_anchor (generation, position)
                 SELECT generation, position FROM committed_events;",
        )
        .execute(&pool)
        .await
        .unwrap();
        let head = repository.committed_head().await.unwrap();
        let CommittedHead::At(position) = head else {
            panic!("expected a populated feed at the storage ceiling");
        };
        let (_, stored_position) = position.into_storage().unwrap();
        assert_eq!(stored_position, i64::MAX);

        let rejected = JobId::new();
        let error = repository
            .enqueue(JobSeed::new(rejected, "fixture", json!({}), 0))
            .await
            .unwrap_err();
        let cqrs_es::persist::PersistenceError::UnknownError(source) = error else {
            panic!("expected a typed position exhaustion error: {error:?}");
        };
        source
            .downcast_ref::<super::FeedPositionExhausted>()
            .unwrap();
        assert_eq!(repository.committed_head().await.unwrap(), head);
        let rows: (i64, i64, i64) = sqlx::query_as(
            "SELECT (SELECT count(*) FROM events),
                    (SELECT count(*) FROM committed_events),
                    (SELECT count(*) FROM job_queue_projection)",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(rows, (1, 1, 1));
    }

    #[sqlx::test(migrations = false)]
    async fn concurrent_independent_enqueues_share_one_feed_fence(pool: PgPool) {
        provision_committed_job_feed(&pool).await;
        sqlx::raw_sql(
            r"
            CREATE FUNCTION slow_append() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
                PERFORM pg_sleep(0.025);
                RETURN NULL;
            END;
            $$;
            CREATE TRIGGER slow_append AFTER INSERT ON committed_events
                FOR EACH ROW EXECUTE FUNCTION slow_append();
            ",
        )
        .execute(&pool)
        .await
        .unwrap();

        let mut writes = tokio::task::JoinSet::new();
        let mut expected = Vec::new();
        for _ in 0..8 {
            let (writer, _) = single_connection_writer(&pool).await;
            let job = JobId::new();
            expected.push(job.to_string());
            writes.spawn(async move {
                writer
                    .enqueue(JobSeed::new(job, "burst", json!({}), 0))
                    .await
            });
        }
        while let Some(result) = writes.join_next().await {
            result.unwrap().unwrap();
        }

        let reader = PostgresEventRepository { pool };
        let CommittedHead::At(head) = reader.committed_head().await.unwrap() else {
            panic!("missing committed jobs");
        };
        assert_eq!(head.into_storage().unwrap().1, 8);
        let mut actual: Vec<_> = reader
            .read_committed(None, head, NonZeroUsize::new(8).unwrap())
            .await
            .unwrap()
            .into_iter()
            .map(|reference| reference.stream.aggregate_id)
            .collect();
        expected.sort_unstable();
        actual.sort_unstable();
        assert_eq!(actual, expected);
    }

    #[sqlx::test(migrations = false)]
    async fn reader_cannot_checkpoint_past_a_writer_paused_at_commit(pool: PgPool) {
        MIGRATOR.run(&pool).await.unwrap();
        sqlx::raw_sql(
            r"
            INSERT INTO committed_feed_lifecycle (generation) VALUES (gen_random_uuid());
            INSERT INTO committed_feed_anchor (generation)
                SELECT generation FROM committed_feed_lifecycle;
            CREATE FUNCTION pause_feed_commit() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
                PERFORM pg_advisory_xact_lock(782342, 1);
                RETURN NULL;
            END;
            $$;
            CREATE CONSTRAINT TRIGGER pause_feed_commit
            AFTER INSERT ON committed_events DEFERRABLE INITIALLY DEFERRED
            FOR EACH ROW EXECUTE FUNCTION pause_feed_commit();
            ",
        )
        .execute(&pool)
        .await
        .unwrap();

        let mut gate = pool.begin().await.unwrap();
        sqlx::query("SELECT pg_advisory_xact_lock(782342, 1)")
            .execute(&mut *gate)
            .await
            .unwrap();
        let gate_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *gate)
            .await
            .unwrap();
        let (first_writer, first_pid) = single_connection_writer(&pool).await;
        let (second_writer, second_pid) = single_connection_writer(&pool).await;
        let reader = PostgresEventRepository { pool: pool.clone() };
        let empty = reader.committed_head().await.unwrap();
        let first = JobId::new();
        let second = JobId::new();
        let first_write = tokio::spawn(async move {
            first_writer
                .enqueue(JobSeed::new(first, "first", json!({}), 0))
                .await
        });
        wait_for_blocker(&pool, first_pid, gate_pid).await;
        let second_write = tokio::spawn(async move {
            second_writer
                .enqueue(JobSeed::new(second, "second", json!({}), 0))
                .await
        });
        wait_for_blocker(&pool, second_pid, first_pid).await;

        let head = timeout(Duration::from_secs(5), reader.committed_head())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(head, empty);
        gate.commit().await.unwrap();
        timeout(Duration::from_secs(5), first_write)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        timeout(Duration::from_secs(5), second_write)
            .await
            .unwrap()
            .unwrap()
            .expect("an unrelated writer should acquire a fresh fence without caller retry");
        let CommittedHead::At(second_head) = reader.committed_head().await.unwrap() else {
            panic!("expected a new boundary after the second write");
        };
        let first_page = reader
            .read_committed(None, second_head, NonZeroUsize::MIN)
            .await
            .unwrap();
        let first_head = first_page[0].position;
        let prefix = reader
            .read_committed(None, first_head, NonZeroUsize::new(2).unwrap())
            .await
            .unwrap();
        let suffix = reader
            .read_committed(Some(first_head), second_head, NonZeroUsize::MIN)
            .await
            .unwrap();
        assert_eq!(prefix.len(), 1);
        assert_eq!(suffix.len(), 1);
        assert_eq!(prefix[0].stream.aggregate_id, first.to_string());
        assert_eq!(suffix[0].stream.aggregate_id, second.to_string());

        // Inject loss of the live tail without touching the older boundary.
        let (generation, position) = second_head.into_storage().unwrap();
        let deleted = sqlx::query(
            "DELETE FROM committed_events WHERE generation = $1::text::uuid AND position = $2",
        )
        .bind(generation.to_string())
        .bind(position)
        .execute(&pool)
        .await
        .unwrap();
        assert_eq!(deleted.rows_affected(), 1);
        let error = reader
            .read_committed(Some(first_head), first_head, NonZeroUsize::MIN)
            .await
            .unwrap_err();
        assert!(matches!(
            error,
            CommittedReadError::IncompleteHistory(HistoryFault::MissingAnchor)
        ));
    }

    #[sqlx::test(migrations = false)]
    async fn cancelling_enqueue_before_commit_leaves_no_visible_feed_update(pool: PgPool) {
        MIGRATOR.run(&pool).await.unwrap();
        sqlx::raw_sql(
            "INSERT INTO committed_feed_lifecycle (generation) VALUES (gen_random_uuid());
             INSERT INTO committed_feed_anchor (generation)
                 SELECT generation FROM committed_feed_lifecycle;",
        )
        .execute(&pool)
        .await
        .unwrap();
        let reader = PostgresEventRepository { pool: pool.clone() };
        let previous_head = reader.committed_head().await.unwrap();

        let mut gate = pool.begin().await.unwrap();
        sqlx::query("LOCK TABLE job_queue_projection IN SHARE MODE")
            .execute(&mut *gate)
            .await
            .unwrap();
        let gate_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *gate)
            .await
            .unwrap();
        let (writer, writer_pid) = single_connection_writer(&pool).await;
        let job = JobId::new();
        let write = tokio::spawn(async move {
            writer
                .enqueue(JobSeed::new(job, "cancelled", json!({}), 0))
                .await
        });
        wait_for_blocker(&pool, writer_pid, gate_pid).await;
        assert_eq!(reader.committed_head().await.unwrap(), previous_head);

        write.abort();
        assert!(write.await.unwrap_err().is_cancelled());
        gate.commit().await.unwrap();
        assert_eq!(reader.committed_head().await.unwrap(), previous_head);

        // The same identity can now be written, proving the cancelled transaction
        // did not leave an event, feed reference, or queue row behind.
        timeout(
            Duration::from_secs(5),
            reader.enqueue(JobSeed::new(job, "replacement", json!({}), 0)),
        )
        .await
        .unwrap()
        .unwrap();
        let CommittedHead::At(head) = reader.committed_head().await.unwrap() else {
            panic!("expected a committed replacement");
        };
        let page = reader
            .read_committed(None, head, NonZeroUsize::new(2).unwrap())
            .await
            .unwrap();
        let [reference] = page.as_slice() else {
            panic!("expected only the replacement reference");
        };
        assert_eq!(reference.stream.aggregate_id, job.to_string());
        let event = reader.load_committed(reference).await.unwrap();
        assert_eq!(event.payload["Enqueued"]["kind"], json!("replacement"));
    }

    async fn provision_committed_job_feed(pool: &PgPool) {
        MIGRATOR.run(pool).await.unwrap();
        sqlx::raw_sql(
            "INSERT INTO committed_feed_lifecycle (generation) VALUES (gen_random_uuid());
             INSERT INTO committed_feed_anchor (generation)
                 SELECT generation FROM committed_feed_lifecycle;",
        )
        .execute(pool)
        .await
        .unwrap();
    }

    #[sqlx::test(migrations = false)]
    async fn committed_enqueue_without_acknowledgement_reports_unknown(pool: PgPool) {
        provision_committed_job_feed(&pool).await;
        let job = JobId::new();
        let result = without_commit_response(&pool, 0, async |writer_pool| {
            PostgresEventRepository { pool: writer_pool }
                .enqueue(JobSeed::new(job, "ack-lost", json!({}), 0))
                .await
        })
        .await;
        assert_unknown_job_commit(result.unwrap_err());
        assert_durable_job_write(pool, job, &[(1, "JobEnqueued")], (1, "pending", None)).await;
    }

    #[sqlx::test(migrations = false)]
    async fn committed_encoded_enqueue_without_acknowledgement_reports_unknown(pool: PgPool) {
        provision_committed_job_feed(&pool).await;
        let job = JobId::new();
        let seed = JobSeed::new(job, "ack-lost", json!({}), 0);
        let result = without_commit_response(&pool, 0, async |writer_pool| {
            PostgresBackend { pool: writer_pool }
                .enqueue(seed.event().unwrap(), seed.queue_payload().unwrap())
                .await
        })
        .await;
        let PostgresBackendError::Persistence(error) = result.unwrap_err() else {
            panic!("expected a persistence error from encoded enqueue");
        };
        assert_unknown_job_commit(error);
        assert_durable_job_write(pool, job, &[(1, "JobEnqueued")], (1, "pending", None)).await;
    }

    #[sqlx::test(migrations = false)]
    async fn committed_claim_without_acknowledgement_reports_unknown(pool: PgPool) {
        provision_committed_job_feed(&pool).await;
        let job = JobId::new();
        let job_key = job.to_string();
        PostgresEventRepository { pool: pool.clone() }
            .enqueue(JobSeed::new(job, "ack-lost", json!({}), 0))
            .await
            .unwrap();

        let result = without_commit_response(&pool, 0, async |writer_pool| {
            PostgresBackend { pool: writer_pool }
                .claim(&job_key, |read| {
                    plan_test_claim(&job_key, read, 0, 1_000, 2)
                })
                .await
        })
        .await;
        let Err(PostgresBackendError::Persistence(error)) = result else {
            panic!("expected a persistence error from claim");
        };
        assert_unknown_job_commit(error);
        assert_durable_job_write(
            pool,
            job,
            &[(1, "JobEnqueued"), (2, "JobClaimed")],
            (2, "claimed", Some(1_000)),
        )
        .await;
    }

    #[sqlx::test(migrations = false)]
    async fn lost_settlement_acknowledgement_is_not_a_refusal(pool: PgPool) {
        provision_committed_job_feed(&pool).await;
        let jobs = event_sorcery::JobRuntime::build(PostgresBackend { pool: pool.clone() })
            .await
            .unwrap();
        let job = JobId::new();
        PostgresEventRepository { pool: pool.clone() }
            .enqueue(JobSeed::new(job, "ack-lost", json!({}), 0))
            .await
            .unwrap();
        let event_sorcery::JobClaimResult::Claimed(claim) =
            jobs.claim_job(job, "ack-lost", 0, 1000, 2).await.unwrap()
        else {
            panic!("fixture must be claimed");
        };
        // Pass the queue startup COMMIT, then drop the settlement acknowledgement.
        let error = without_commit_response(&pool, 1, async |writer_pool| {
            let runtime = event_sorcery::JobRuntime::build(PostgresBackend { pool: writer_pool })
                .await
                .unwrap();
            runtime.acknowledge_job(claim.handle).await.unwrap_err()
        })
        .await;
        let count: i64 = sqlx::query_scalar("SELECT count(*) FROM public.events WHERE aggregate_id = $1 AND event_type = 'JobSucceeded'")
            .bind(job.to_string()).fetch_one(&pool).await.unwrap();
        assert_eq!(count, 1);
        let event_sorcery::JobRuntimeError::SettlementUnknown { job_id, source } = error else {
            panic!("expected an unknown settlement, got {error:?}");
        };
        assert_eq!(job_id, job);
        assert!(source.is::<crate::UnknownCommitOutcome>());
    }

    pub(crate) async fn without_commit_response<Output>(
        pool: &PgPool,
        commits_to_pass: usize,
        write: impl AsyncFnOnce(PgPool) -> Output,
    ) -> Output {
        let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let port = listener.local_addr().unwrap().port();
        let upstream = pool.connect_options();
        let options = PgConnectOptions::new()
            .host("127.0.0.1")
            .port(port)
            .username(upstream.get_username())
            .database(upstream.get_database().unwrap())
            .ssl_mode(PgSslMode::Disable);
        let exchange = async {
            let (client, _) = listener.accept().await.unwrap();
            let upstream_port = upstream.get_port();
            if let Some(directory) = upstream.get_socket() {
                let socket = directory.join(format!(".s.PGSQL.{upstream_port}"));
                lose_commit_response(
                    client,
                    UnixStream::connect(socket).await.unwrap(),
                    commits_to_pass,
                )
                .await
            } else {
                let server = TcpStream::connect((upstream.get_host(), upstream_port))
                    .await
                    .unwrap();
                lose_commit_response(client, server, commits_to_pass).await
            }
        };
        let client = async {
            let pool = PgPoolOptions::new()
                .max_connections(1)
                .connect_with(options)
                .await
                .unwrap();
            write(pool).await
        };
        let (response, result) = timeout(
            Duration::from_secs(10),
            Box::pin(async { tokio::join!(exchange, client) }),
        )
        .await
        .expect("the commit exchange must finish");
        response.expect("PostgreSQL must send successful COMMIT before the connection closes");
        result
    }

    fn assert_unknown_job_commit(error: cqrs_es::persist::PersistenceError) {
        let cqrs_es::persist::PersistenceError::UnknownError(source) = error else {
            panic!("expected an unknown commit outcome: {error:?}");
        };
        source
            .downcast_ref::<crate::UnknownCommitOutcome>()
            .unwrap();
    }

    async fn assert_durable_job_write(
        pool: PgPool,
        job: JobId,
        expected_events: &[(usize, &str)],
        expected_queue: (i64, &str, Option<i64>),
    ) {
        let reader = PostgresEventRepository { pool };
        let CommittedHead::At(head) = reader.committed_head().await.unwrap() else {
            panic!("the committed transaction must advance the feed");
        };
        let limit = NonZeroUsize::new(expected_events.len() + 1).unwrap();
        let page = reader.read_committed(None, head, limit).await.unwrap();
        let job_key = job.to_string();
        assert_eq!(page.len(), expected_events.len());
        assert_eq!(page.last().unwrap().position, head);
        for (reference, &(sequence, event_type)) in page.iter().zip(expected_events) {
            assert_eq!(reference.stream.aggregate_type, "job");
            assert_eq!(reference.stream.aggregate_id, job_key);
            let event = reader.load_committed(reference).await.unwrap();
            assert_eq!(event.sequence, sequence);
            assert_eq!(event.event_type, event_type);
            if event_type == "JobEnqueued" {
                assert_eq!(event.payload["Enqueued"]["kind"], json!("ack-lost"));
            }
        }
        let event_count: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM events WHERE aggregate_type = 'job' AND aggregate_id = $1",
        )
        .bind(&job_key)
        .fetch_one(&reader.pool)
        .await
        .unwrap();
        assert_eq!(usize::try_from(event_count).unwrap(), expected_events.len());
        let (version, status, lease): (i64, String, Option<i64>) = sqlx::query_as(
            "SELECT version, status, lease_until FROM job_queue_projection WHERE view_id = $1",
        )
        .bind(&job_key)
        .fetch_one(&reader.pool)
        .await
        .unwrap();
        assert_eq!((version, status.as_str(), lease), expected_queue);
    }

    async fn lose_commit_response(
        client: TcpStream,
        server: impl AsyncRead + AsyncWrite + Unpin,
        mut commits_to_pass: usize,
    ) -> io::Result<()> {
        let (mut requests, mut responses) = client.into_split();
        let (mut incoming, mut outgoing) = io::split(server);
        tokio::select! {
            result = io::copy(&mut requests, &mut outgoing) => {
                result?;
                Err(io::ErrorKind::UnexpectedEof.into())
            }
            result = async {
                loop {
                    let tag = incoming.read_u8().await?;
                    let length = incoming.read_u32().await?;
                    let body_length = length.checked_sub(4).filter(|size| *size <= 1_048_576)
                        .ok_or(io::ErrorKind::InvalidData)?;
                    let size = usize::try_from(body_length).map_err(io::Error::other)?;
                    let mut body = vec![0; size];
                    incoming.read_exact(&mut body).await?;
                    if tag == b'C' && body == b"COMMIT\0" {
                        if commits_to_pass == 0 {
                            return Ok(());
                        }
                        commits_to_pass -= 1;
                    }
                    responses.write_u8(tag).await?;
                    responses.write_u32(length).await?;
                    responses.write_all(&body).await?;
                }
            } => result,
        }
    }

    async fn single_connection_writer(pool: &PgPool) -> (PostgresEventRepository, i32) {
        let pool = PgPoolOptions::new()
            .max_connections(1)
            .connect_with(pool.connect_options().as_ref().clone())
            .await
            .unwrap();
        let pid = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&pool)
            .await
            .unwrap();
        (PostgresEventRepository { pool }, pid)
    }

    async fn wait_for_blocker(pool: &PgPool, waiter: i32, blocker: i32) {
        timeout(Duration::from_secs(5), async {
            loop {
                let blockers: Vec<i32> = sqlx::query_scalar("SELECT pg_blocking_pids($1)")
                    .bind(waiter)
                    .fetch_one(pool)
                    .await
                    .unwrap();
                if blockers.contains(&blocker) {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the expected PostgreSQL lock contention must occur");
    }

    #[sqlx::test(migrations = false)]
    async fn migration_does_not_attest_freshness(pool: PgPool) {
        MIGRATOR.run(&pool).await.unwrap();
        let rows: (i64, i64, i64) = sqlx::query_as(
            "SELECT (SELECT count(*) FROM committed_feed_lifecycle),
                    (SELECT count(*) FROM committed_feed_anchor),
                    (SELECT count(*) FROM committed_events)",
        )
        .fetch_one(&pool)
        .await
        .unwrap();

        assert_eq!(rows, (0, 0, 0));
    }
}
