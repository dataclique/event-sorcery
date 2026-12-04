//! PostgreSQL compare-and-insert for a registered projection's first checkpoint.

use serde_json::Value;
use sqlx::{AssertSqlSafe, PgPool};
use thiserror::Error;

use event_sorcery::{CommittedPosition, FeedGeneration, HistoryFault};

struct FirstCheckpoint {
    generation: FeedGeneration,
    position: Option<CommittedPosition>,
    payload: Value,
}

#[derive(Debug, Error)]
enum PublishError {
    #[error("projection already has a published row")]
    Conflict,
    #[error("projection registration does not exist")]
    Missing,
    #[error("projection registration is retired")]
    Retired,
    #[error("projection registration token changed")]
    Stale,
    #[error("invalid projection table name or schema version in registration")]
    InvalidRegistration,
    #[error("checkpoint belongs to a different feed generation")]
    ForeignCheckpoint,
    #[error("checkpoint cannot be persisted")]
    Position(#[from] HistoryFault),
    #[error("cannot encode the feed generation")]
    Generation(#[from] serde_json::Error),
    #[error("first publication affected {0} rows instead of one")]
    UnexpectedRowCount(u64),
    #[error("cannot write projection checkpoint")]
    Storage(#[from] sqlx::Error),
    #[error("could not confirm projection checkpoint commit; reread durable state before retry")]
    UnknownCommit(#[source] sqlx::Error),
}

async fn publish_first(
    pool: &PgPool,
    projection_id: &str,
    token: &str,
    candidate: &FirstCheckpoint,
) -> Result<i64, PublishError> {
    let mut transaction = pool.begin().await?;
    let binding: Registration = sqlx::query_as(
        "SELECT token, retired, table_schema, table_name, schema_version, configuration_revision
         FROM public.projection_registry WHERE projection_id = $1 FOR SHARE",
    )
    .bind(projection_id)
    .fetch_optional(&mut *transaction)
    .await?
    .ok_or(PublishError::Missing)?;
    let table = binding.qualified_table(token)?;
    let position = candidate
        .position
        .map(CommittedPosition::into_storage)
        .transpose()?;
    let position = match position {
        None => None,
        Some((generation, position))
            if FeedGeneration::from_storage(generation) == candidate.generation =>
        {
            Some(position)
        }
        Some(_) => return Err(PublishError::ForeignCheckpoint),
    };
    let generation = serde_json::to_value(candidate.generation)?;

    let statement = format!(
        "INSERT INTO {table} (
            projection_id, schema_version, configuration_revision, write_version,
            feed_generation, checkpoint_position, payload
         ) VALUES ($1, $2, $3, 1, ($4::jsonb #>> '{{}}')::uuid, $5, $6)
         ON CONFLICT (projection_id) DO NOTHING",
    );
    // Only the separately quoted registry identifiers are interpolated.
    let written = sqlx::query(AssertSqlSafe(statement))
        .bind(projection_id)
        .bind(binding.schema_version)
        .bind(binding.configuration_revision)
        .bind(generation)
        .bind(position)
        .bind(&candidate.payload)
        .execute(&mut *transaction)
        .await?;
    match written.rows_affected() {
        0 => return Err(PublishError::Conflict),
        1 => (),
        count => return Err(PublishError::UnexpectedRowCount(count)),
    }
    transaction
        .commit()
        .await
        .map_err(PublishError::UnknownCommit)?;
    Ok(1)
}

#[derive(sqlx::FromRow)]
struct Registration {
    token: String,
    retired: bool,
    table_schema: String,
    table_name: String,
    schema_version: i64,
    configuration_revision: String,
}

impl Registration {
    fn qualified_table(&self, expected_token: &str) -> Result<String, PublishError> {
        if self.retired {
            return Err(PublishError::Retired);
        }
        if self.token != expected_token {
            return Err(PublishError::Stale);
        }
        let name = self.table_name.as_bytes();
        if self.schema_version <= 0
            || self.table_schema.is_empty()
            || self.table_schema.len() > 63
            || name.len() > 63
            || !self.table_name.ends_with("_projection")
            || !name.first().is_some_and(u8::is_ascii_lowercase)
            || !name
                .iter()
                .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || *byte == b'_')
        {
            return Err(PublishError::InvalidRegistration);
        }
        let schema = indexed_query::quote_identifier(&self.table_schema);
        let table = indexed_query::quote_identifier(&self.table_name);
        Ok(format!("{schema}.{table}"))
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;
    use sqlx::PgPool;

    use event_sorcery::{CommittedPosition, FeedGeneration};

    use super::{FirstCheckpoint, PublishError, publish_first};

    const ID: &str = "01ARZ3NDEKTSV4RRFFQ69G5FAV";
    const TOKEN: &str = "01ARZ3NDEKTSV4RRFFQ69G5FAW";

    #[sqlx::test(migrations = false)]
    async fn competing_first_writes_preserve_the_winners_complete_checkpoint(pool: PgPool) {
        sqlx::raw_sql(
            "CREATE TABLE public.projection_registry (
                projection_id TEXT PRIMARY KEY,
                token TEXT NOT NULL,
                retired BOOLEAN NOT NULL,
                table_schema TEXT NOT NULL,
                table_name TEXT NOT NULL,
                schema_version BIGINT NOT NULL CHECK (schema_version > 0),
                configuration_revision TEXT NOT NULL
            );
            CREATE TABLE public.totals_projection (
                projection_id TEXT PRIMARY KEY,
                schema_version BIGINT NOT NULL,
                configuration_revision TEXT NOT NULL,
                write_version BIGINT NOT NULL,
                feed_generation UUID NOT NULL,
                checkpoint_position BIGINT,
                payload JSONB NOT NULL
            );",
        )
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO public.projection_registry VALUES
             ($1, $2, false, 'public', 'totals_projection', 1, 'initial')",
        )
        .bind(ID)
        .bind(TOKEN)
        .execute(&pool)
        .await
        .unwrap();

        let generation_id = "4647b956-0af1-47fd-89a0-6a17f81e3d4c";
        let generation = generation_id.parse().unwrap();
        let first = FirstCheckpoint {
            generation: FeedGeneration::from_storage(generation),
            position: None,
            payload: json!({"total": 0}),
        };
        let second = FirstCheckpoint {
            generation: first.generation,
            position: Some(CommittedPosition::from_storage(generation, 9).unwrap()),
            payload: json!({"total": 42}),
        };
        let wrong_token = publish_first(&pool, ID, ID, &first).await.unwrap_err();
        assert!(matches!(wrong_token, PublishError::Stale));
        let foreign = FirstCheckpoint {
            generation: FeedGeneration::from_storage(
                "c5800eb4-795a-41ce-96bc-8fa5489c7a98".parse().unwrap(),
            ),
            position: second.position,
            payload: json!({"total": -1}),
        };
        let wrong_generation = publish_first(&pool, ID, TOKEN, &foreign).await.unwrap_err();
        assert!(matches!(wrong_generation, PublishError::ForeignCheckpoint));

        let (left, right) = tokio::join!(
            publish_first(&pool, ID, TOKEN, &first),
            publish_first(&pool, ID, TOKEN, &second),
        );
        let (checkpoint, payload) = match (left, right) {
            (Ok(1), Err(PublishError::Conflict)) => (None, first.payload),
            (Err(PublishError::Conflict), Ok(1)) => (
                second
                    .position
                    .map(|position| position.into_storage().unwrap().1),
                second.payload,
            ),
            other => panic!("expected one version-1 publication and one conflict: {other:?}"),
        };
        let rows: Vec<(i64, String, i64, String, Option<i64>, serde_json::Value)> = sqlx::query_as(
            "SELECT schema_version, configuration_revision, write_version,
                    feed_generation::text, checkpoint_position, payload
             FROM public.totals_projection",
        )
        .fetch_all(&pool)
        .await
        .unwrap();
        assert_eq!(
            rows,
            vec![(
                1,
                "initial".to_owned(),
                1,
                generation_id.to_owned(),
                checkpoint,
                payload
            )]
        );
    }
}
