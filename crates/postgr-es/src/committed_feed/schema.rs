//! Resolve ordinary application storage separately from the public feed.

use sqlx::PgConnection;

pub(crate) async fn application_schema(
    connection: &mut PgConnection,
) -> Result<Option<String>, sqlx::Error> {
    sqlx::query_file_scalar!("src/committed_feed/application_schema.sql")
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
