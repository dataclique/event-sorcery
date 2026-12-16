//! Establish fresh-store provenance before publishing a feed generation.

use sqlx::{Postgres, Transaction};

use event_sorcery::FeedGeneration;

use super::access::has_restricted_feed_access;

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
    /// The marker and runtime CONNECT grant may have committed together.
    #[error(transparent)]
    UnknownCommit(#[from] crate::UnknownCommitOutcome),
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

/// Create a fresh database, install the framework schema and grant restricted runtime access.
///
/// Run as a trusted provisioner on a private PostgreSQL cluster/database creation boundary.
/// The supplied runtime login must already exist. Do not give legacy writers the owner role.
/// The returned pool is the owner pool; runtime code connects separately under its own login.
/// PostgreSQL cannot transact `CREATE DATABASE` with schema setup: a failure after creation
/// may leave an unmarked database that this operation will not reuse. If the final
/// commit is uncertain, the runtime login may already have access.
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

    publish_runtime_access(owner.begin().await?, &database_identifier, runtime_role).await?;
    Ok(owner)
}

async fn publish_runtime_access(
    mut transaction: Transaction<'_, Postgres>,
    database_identifier: &str,
    runtime_role: &str,
) -> Result<(), ProvisionFeedError> {
    let role_identifier = indexed_query::quote_identifier(runtime_role);
    let grants = format!(
        "REVOKE CREATE ON SCHEMA public FROM PUBLIC;
         GRANT CONNECT, TEMPORARY ON DATABASE {database_identifier} TO {role_identifier};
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

    // Other logins may inherit CONNECT through the runtime role. Check the
    // resulting privileges while the grant and marker can still roll back together.
    if !has_restricted_feed_access(&mut transaction, runtime_role).await? {
        return Err(ProvisionFeedError::IncompatibleWriter);
    }
    sqlx::query("INSERT INTO public.committed_feed_lifecycle DEFAULT VALUES")
        .execute(&mut *transaction)
        .await?;

    if let Err(error) = transaction.commit().await {
        return Err(crate::UnknownCommitOutcome::classify(error)?.into());
    }
    Ok(())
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

#[cfg(test)]
mod tests {
    use sqlx::PgPool;

    use super::{ProvisionFeedError, publish_runtime_access};
    use crate::MIGRATOR;
    use crate::committed_feed::tests::without_commit_response;

    async fn isolated_database(pool: &PgPool) -> String {
        MIGRATOR.run(pool).await.unwrap();
        let database =
            indexed_query::quote_identifier(pool.connect_options().get_database().unwrap());
        let revoke = format!("REVOKE CONNECT, TEMPORARY ON DATABASE {database} FROM PUBLIC");
        sqlx::query(sqlx::AssertSqlSafe(revoke))
            .execute(pool)
            .await
            .unwrap();
        database
    }

    #[sqlx::test(migrations = false)]
    async fn final_grants_must_pass_validation_before_publishing_the_marker(pool: PgPool) {
        let database = isolated_database(&pool).await;
        let mut transaction = pool.begin().await.unwrap();
        let grant = format!("GRANT CONNECT ON DATABASE {database} TO pg_write_all_data");
        sqlx::query(sqlx::AssertSqlSafe(grant))
            .execute(&mut *transaction)
            .await
            .unwrap();

        let result =
            publish_runtime_access(transaction, &database, "event_sorcery_feed_test").await;
        assert!(
            matches!(result, Err(ProvisionFeedError::IncompatibleWriter)),
            "{result:?}"
        );
        let count: i64 = sqlx::query_scalar("SELECT count(*) FROM public.committed_feed_lifecycle")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(count, 0);
    }

    #[sqlx::test(migrations = false)]
    async fn lost_provisioning_acknowledgement_preserves_uncertainty(pool: PgPool) {
        let database = isolated_database(&pool).await;
        let result = without_commit_response(&pool, 0, async |relay| {
            publish_runtime_access(
                relay.begin().await.unwrap(),
                &database,
                "event_sorcery_feed_test",
            )
            .await
        })
        .await;

        let error = result.unwrap_err();
        assert!(
            matches!(error, ProvisionFeedError::UnknownCommit(_)),
            "{error:?}"
        );
        let count: i64 = sqlx::query_scalar("SELECT count(*) FROM public.committed_feed_lifecycle")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(count, 1);
    }

    #[sqlx::test(migrations = false)]
    async fn rejected_provisioning_commit_preserves_the_database_error(pool: PgPool) {
        let database = isolated_database(&pool).await;
        sqlx::raw_sql(
            "CREATE FUNCTION reject_marker() RETURNS trigger LANGUAGE plpgsql AS $$
             BEGIN RAISE SQLSTATE '23514'; END $$;
             CREATE CONSTRAINT TRIGGER reject_marker AFTER INSERT ON committed_feed_lifecycle
             DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION reject_marker();",
        )
        .execute(&pool)
        .await
        .unwrap();

        let error = publish_runtime_access(
            pool.begin().await.unwrap(),
            &database,
            "event_sorcery_feed_test",
        )
        .await
        .unwrap_err();
        let ProvisionFeedError::Storage(source) = error else {
            panic!("expected a definite rejection: {error:?}");
        };
        assert_eq!(
            source.as_database_error().unwrap().code().as_deref(),
            Some("23514")
        );
    }
}
