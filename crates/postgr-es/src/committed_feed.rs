//! PostgreSQL storage for the committed event feed.

#[cfg(test)]
mod tests {
    use sqlx::PgPool;

    use crate::MIGRATOR;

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
