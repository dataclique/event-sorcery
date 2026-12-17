//! Check both effective runtime permissions and grants that bypass the writer fence.

use sqlx::PgConnection;

use super::OpenFeedError;

pub(crate) async fn verify_runtime_feed_access(pool: &sqlx::PgPool) -> Result<(), OpenFeedError> {
    let mut connection = pool.acquire().await?;
    validate_runtime_feed_access(&mut connection).await
}

pub(super) async fn validate_runtime_feed_access(
    connection: &mut PgConnection,
) -> Result<(), OpenFeedError> {
    let (login, effective_role): (String, String) =
        sqlx::query_as("SELECT session_user::text, current_user::text")
            .fetch_one(&mut *connection)
            .await?;
    if login != effective_role || !has_restricted_feed_access(connection, &login).await? {
        return Err(OpenFeedError::IncompatibleWriter);
    }
    Ok(())
}

pub(super) async fn has_restricted_feed_access(
    connection: &mut PgConnection,
    role: &str,
) -> Result<bool, sqlx::Error> {
    sqlx::query_file_scalar!("src/committed_feed/restricted_access.sql", role)
        .fetch_one(connection)
        .await
}
