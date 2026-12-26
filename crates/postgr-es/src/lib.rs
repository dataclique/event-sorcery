//! PostgreSQL repositories, migrations and native persistence adapters.

mod backend;
mod commit_outcome;
mod event_repository;
pub mod projection_checkpoint;
mod recovery;
mod view_recovery;
mod view_repository;

use sqlx::PgConnection;

pub use backend::{PostgresBackend, PostgresStoreRepository};
pub use commit_outcome::UnknownCommitOutcome;
pub use event_repository::{MIGRATOR, PostgresBackendError, PostgresEventRepository};
pub use view_repository::{PostgresViewRepository, ProjectionVersionError};

/// Quotes a PostgreSQL identifier using double quotes.
pub(crate) fn quote_identifier(identifier: &str) -> String {
    format!("\"{}\"", identifier.replace('"', "\"\""))
}

/// Resolves the active application storage schema from `current_schemas(false)`.
pub(crate) async fn storage_schema(connection: &mut PgConnection) -> Result<String, sqlx::Error> {
    let schema: Option<String> = sqlx::query_scalar(
        "SELECT path.schema::text
         FROM pg_catalog.unnest(pg_catalog.current_schemas(false))
              WITH ORDINALITY AS path(schema, position)
         WHERE path.schema <> 'pg_catalog'
         ORDER BY EXISTS (
             SELECT FROM pg_catalog.pg_class relation
             JOIN pg_catalog.pg_namespace namespace ON namespace.oid = relation.relnamespace
             WHERE namespace.nspname = path.schema
               AND relation.relname = 'events'
               AND relation.relkind IN ('r', 'p')
         ) DESC, path.position
         LIMIT 1",
    )
    .fetch_optional(connection)
    .await?;

    schema.ok_or_else(|| sqlx::Error::Configuration(Box::new(MissingStorageSchema)))
}

#[derive(Debug, thiserror::Error)]
#[error("PostgreSQL search path has no usable storage schema")]
pub(crate) struct MissingStorageSchema;

#[cfg(test)]
mod tests {
    use sqlx::PgPool;

    use super::*;

    #[sqlx::test(migrations = false)]
    async fn storage_prefers_the_events_schema_over_an_earlier_empty_schema(pool: PgPool) {
        let mut connection = pool.acquire().await.unwrap();
        sqlx::query("CREATE SCHEMA first_choice")
            .execute(&mut *connection)
            .await
            .unwrap();
        sqlx::query("SET search_path TO first_choice, public")
            .execute(&mut *connection)
            .await
            .unwrap();
        assert_eq!(
            storage_schema(&mut connection).await.unwrap(),
            "first_choice"
        );

        MIGRATOR.run(&pool).await.unwrap();
        assert_eq!(storage_schema(&mut connection).await.unwrap(), "public");
    }

    #[sqlx::test(migrations = false)]
    async fn catalog_alone_is_not_an_application_schema(pool: PgPool) {
        let mut connection = pool.acquire().await.unwrap();
        sqlx::query("SET search_path TO pg_catalog")
            .execute(&mut *connection)
            .await
            .unwrap();

        let result = storage_schema(&mut connection).await;
        assert!(
            matches!(result, Err(sqlx::Error::Configuration(source)) if source.is::<MissingStorageSchema>())
        );
    }
}
