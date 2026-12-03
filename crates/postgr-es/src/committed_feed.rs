//! PostgreSQL storage for the committed event feed.

use event_sorcery::{
    CommittedHead, CommittedPosition, CommittedReadError, FeedGeneration, HistoryFault,
};

use crate::PostgresEventRepository;

impl PostgresEventRepository {
    /// Capture the active feed's independently recorded committed boundary.
    pub async fn committed_head(&self) -> Result<CommittedHead, CommittedReadError<sqlx::Error>> {
        let (generation, anchor_generation, position, target_exists, extra_rows): (
            Option<String>,
            Option<String>,
            Option<i64>,
            bool,
            bool,
        ) = sqlx::query_as(
            r"
            SELECT lifecycle.generation::text, anchor.generation::text, anchor.position,
                   EXISTS (SELECT 1 FROM committed_events
                           WHERE generation = anchor.generation AND position = anchor.position),
                   EXISTS (SELECT 1 FROM committed_events
                           WHERE generation = anchor.generation
                             AND position > COALESCE(anchor.position, 0))
                   OR EXISTS (SELECT 1 FROM committed_events
                              WHERE anchor.generation IS NULL OR generation < anchor.generation
                                 OR generation > anchor.generation)
            FROM (VALUES (TRUE)) AS singleton(present)
            LEFT JOIN committed_feed_lifecycle lifecycle ON lifecycle.singleton = singleton.present
            LEFT JOIN committed_feed_anchor anchor ON anchor.singleton = singleton.present
            ",
        )
        .fetch_one(&self.pool)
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
}

#[cfg(test)]
mod tests {
    use serde_json::json;
    use sqlx::PgPool;

    use event_sorcery::{
        CommittedHead, CommittedReadError, FeedGeneration, HistoryFault, JobId, JobSeed,
    };

    use crate::{MIGRATOR, PostgresEventRepository};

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
