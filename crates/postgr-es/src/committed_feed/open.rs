//! Verify installed migrations and live invariants without repairing a damaged feed.

use sqlx::PgConnection;

use event_sorcery::{CommittedHead, CommittedReadError, HistoryFault};

use super::{access::validate_runtime_feed_access, read_head, storage_schema};
use crate::PostgresEventRepository;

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

/// Recheck the installed schema and durable head without changing either.
pub(crate) async fn verify_open_feed(pool: &sqlx::PgPool) -> Result<CommittedHead, OpenFeedError> {
    let repository = PostgresEventRepository { pool: pool.clone() };
    let mut transaction = repository.read_snapshot().await?;
    let head = verify_active_feed(&mut transaction).await?;
    transaction.commit().await?;
    Ok(head)
}

/// Require a restricted login and a search path that cannot redirect feed writes.
pub(crate) async fn verify_runtime_feed(pool: &sqlx::PgPool) -> Result<(), OpenFeedError> {
    let repository = PostgresEventRepository { pool: pool.clone() };
    let mut transaction = repository.read_snapshot().await?;
    validate_runtime_feed_access(&mut transaction).await?;
    verify_active_feed(&mut transaction).await?;

    let alternate = sqlx::query_file_scalar!("src/committed_feed/alternate_schema.sql")
        .fetch_one(&mut *transaction)
        .await?;
    if alternate || storage_schema(&mut transaction).await? != "public" {
        return Err(OpenFeedError::IncompatibleWriter);
    }
    transaction.commit().await?;
    Ok(())
}

async fn verify_active_feed(connection: &mut PgConnection) -> Result<CommittedHead, OpenFeedError> {
    verify_migrations(connection).await?;
    verify_predecessor_index(connection).await?;

    // An explicitly opened feed must already have an active generation.
    match read_head(connection).await {
        Err(CommittedReadError::Inactive) => {
            Err(CommittedReadError::from(HistoryFault::InvalidMetadata).into())
        }
        result => Ok(result?),
    }
}

async fn verify_migrations(connection: &mut PgConnection) -> Result<(), OpenFeedError> {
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
    Ok(())
}

// Checksums attest to installation, not to an index surviving a later restore.
async fn verify_predecessor_index(connection: &mut PgConnection) -> Result<(), OpenFeedError> {
    let unique_predecessor = sqlx::query_file_scalar!("src/committed_feed/predecessor_index.sql")
        .fetch_one(&mut *connection)
        .await?;
    if !unique_predecessor {
        return Err(OpenFeedError::PredecessorUniqueness);
    }
    Ok(())
}
