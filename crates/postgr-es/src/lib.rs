//! PostgreSQL repositories, migrations and native persistence adapters.

mod backend;
mod commit_outcome;
mod event_repository;
pub mod projection_checkpoint;
mod projection_recovery;
mod recovery;
mod view_repository;

use sqlx::PgConnection;

pub use backend::{PostgresBackend, PostgresStoreRepository};
pub use commit_outcome::UnknownCommitOutcome;
pub use event_repository::{MIGRATOR, PostgresBackendError, PostgresEventRepository};
pub use view_repository::{PostgresViewRepository, ProjectionVersionError};

#[derive(Debug, thiserror::Error)]
#[error("PostgreSQL search path has no usable storage schema")]
pub(crate) struct MissingStorageSchema;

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
