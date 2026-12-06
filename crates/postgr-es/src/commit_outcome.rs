//! PostgreSQL transaction commit acknowledgement errors.

use sqlx::postgres::{PgDatabaseError, PgSeverity};

/// PostgreSQL did not provide definitive evidence of a transaction's outcome.
///
/// Do not retry based on this error alone. An identical persisted event or
/// snapshot does not establish which transaction wrote it.
#[derive(Debug, thiserror::Error)]
#[error("PostgreSQL commit outcome is unknown: {0}")]
pub struct UnknownCommitOutcome(
    /// Driver error encountered while awaiting the commit result.
    #[source]
    pub(crate) sqlx::Error,
);

impl UnknownCommitOutcome {
    pub(crate) fn classify(error: sqlx::Error) -> Result<sqlx::Error, Self> {
        let rejected = error
            .as_database_error()
            .and_then(|source| source.try_downcast_ref::<PgDatabaseError>())
            .is_some_and(|source| {
                let code = source.code();
                source.severity() == PgSeverity::Error && code != "40003" && !code.starts_with("08")
            });

        if rejected {
            Ok(error)
        } else {
            Err(Self(error))
        }
    }
}

impl From<UnknownCommitOutcome> for cqrs_es::persist::PersistenceError {
    fn from(source: UnknownCommitOutcome) -> Self {
        Self::UnknownError(Box::new(source))
    }
}
