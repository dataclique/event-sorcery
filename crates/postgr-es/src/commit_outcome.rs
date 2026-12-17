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

#[cfg(test)]
mod tests {
    use cqrs_es::persist::PersistenceError;
    use sqlx::PgPool;
    use std::error::Error;
    use std::io::ErrorKind;

    use super::UnknownCommitOutcome;

    #[sqlx::test(migrations = false)]
    async fn deferred_constraint_violation_is_a_definitive_rejection(pool: PgPool) {
        let mut transaction = pool.begin().await.unwrap();
        sqlx::raw_sql(
            "CREATE TEMP TABLE reservations (slot int UNIQUE DEFERRABLE INITIALLY DEFERRED);
             INSERT INTO reservations VALUES (1), (1);",
        )
        .execute(&mut *transaction)
        .await
        .unwrap();

        let failure = transaction.commit().await.unwrap_err();
        let rejected = UnknownCommitOutcome::classify(failure).unwrap();
        assert_eq!(
            rejected.as_database_error().unwrap().code().as_deref(),
            Some("23505")
        );
    }

    #[sqlx::test(migrations = false)]
    async fn ambiguous_server_errors_preserve_the_sqlstate(pool: PgPool) {
        for (statement, code) in [
            ("DO $$ BEGIN RAISE SQLSTATE '40003'; END $$", "40003"),
            ("DO $$ BEGIN RAISE SQLSTATE '08006'; END $$", "08006"),
        ] {
            let error = sqlx::query(statement).execute(&pool).await.unwrap_err();
            let unknown = UnknownCommitOutcome::classify(error).unwrap_err();
            let driver = unknown
                .source()
                .unwrap()
                .downcast_ref::<sqlx::Error>()
                .unwrap();
            assert_eq!(
                driver.as_database_error().unwrap().code().as_deref(),
                Some(code)
            );
        }
    }

    #[test]
    fn lost_connection_keeps_the_typed_cause_across_the_persistence_boundary() {
        let failure = sqlx::Error::Io(ErrorKind::ConnectionReset.into());
        let unknown = UnknownCommitOutcome::classify(failure).unwrap_err();
        let PersistenceError::UnknownError(source) = PersistenceError::from(unknown) else {
            panic!("lost acknowledgement must not be retryable");
        };

        let unknown = source.downcast_ref::<UnknownCommitOutcome>().unwrap();
        let driver = unknown
            .source()
            .unwrap()
            .downcast_ref::<sqlx::Error>()
            .unwrap();
        assert!(
            matches!(driver, sqlx::Error::Io(error) if error.kind() == ErrorKind::ConnectionReset)
        );
    }
}
