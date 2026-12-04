//! PostgreSQL compare-and-insert for a registered projection's first checkpoint.

use serde_json::Value;
use sqlx::{AssertSqlSafe, PgConnection, PgPool};
use thiserror::Error;

use event_sorcery::{CommittedPosition, FeedGeneration, HistoryFault};

struct FirstCheckpoint {
    generation: FeedGeneration,
    position: Option<CommittedPosition>,
    payload: Value,
}

#[derive(Debug, Error)]
enum PublishError {
    #[error("projection row fence changed")]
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
    #[error("published checkpoint has incompatible metadata")]
    IncompatibleRow,
    #[error("checkpoint would move backwards")]
    RegressedCheckpoint,
    #[error("projection write version is exhausted")]
    VersionExhausted,
    #[error("cannot encode or decode the feed generation")]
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
    let binding = lock_registration(&mut transaction, projection_id).await?;
    let table = binding.qualified_table(token)?;
    let position = storage_position(candidate)?;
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

#[derive(Debug, PartialEq)]
struct SavedCheckpoint {
    version: i64,
    generation: FeedGeneration,
    position: Option<CommittedPosition>,
    payload: Value,
}

async fn load_checkpoint(
    pool: &PgPool,
    projection_id: &str,
    token: &str,
) -> Result<Option<SavedCheckpoint>, PublishError> {
    let mut transaction = pool.begin().await?;
    let binding = lock_registration(&mut transaction, projection_id).await?;
    let table = binding.qualified_table(token)?;
    let row = read_row(&mut transaction, projection_id, &table, &binding).await?;
    transaction.commit().await?;
    Ok(row)
}

async fn advance_checkpoint(
    pool: &PgPool,
    projection_id: &str,
    token: &str,
    observed_version: i64,
    candidate: &FirstCheckpoint,
) -> Result<i64, PublishError> {
    let mut transaction = pool.begin().await?;
    let binding = lock_registration(&mut transaction, projection_id).await?;
    let table = binding.qualified_table(token)?;
    let row = read_row(&mut transaction, projection_id, &table, &binding)
        .await?
        .filter(|row| row.version == observed_version)
        .ok_or(PublishError::Conflict)?;
    if row.generation != candidate.generation {
        return Err(PublishError::ForeignCheckpoint);
    }
    let position = storage_position(candidate)?;
    let previous = row
        .position
        .map(CommittedPosition::into_storage)
        .transpose()?;
    if previous.map(|(_, position)| position) > position {
        return Err(PublishError::RegressedCheckpoint);
    }
    let version = observed_version
        .checked_add(1)
        .ok_or(PublishError::VersionExhausted)?;

    let statement = format!(
        "UPDATE {table} SET write_version = $3, checkpoint_position = $4, payload = $5
         WHERE projection_id = $1 AND write_version = $2",
    );
    let written = sqlx::query(AssertSqlSafe(statement))
        .bind(projection_id)
        .bind(observed_version)
        .bind(version)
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
    Ok(version)
}

async fn lock_registration(
    connection: &mut PgConnection,
    projection_id: &str,
) -> Result<Registration, PublishError> {
    sqlx::query_as(
        "SELECT token, retired, table_schema, table_name, schema_version, configuration_revision
         FROM public.projection_registry WHERE projection_id = $1 FOR SHARE",
    )
    .bind(projection_id)
    .fetch_optional(connection)
    .await?
    .ok_or(PublishError::Missing)
}

#[derive(sqlx::FromRow)]
struct StoredRow {
    schema_version: i64,
    configuration_revision: String,
    write_version: i64,
    generation: Value,
    checkpoint_position: Option<i64>,
    payload: Value,
}

async fn read_row(
    connection: &mut PgConnection,
    projection_id: &str,
    table: &str,
    binding: &Registration,
) -> Result<Option<SavedCheckpoint>, PublishError> {
    let statement = format!(
        "SELECT schema_version, configuration_revision, write_version,
                to_jsonb(feed_generation) AS generation, checkpoint_position, payload
         FROM {table} WHERE projection_id = $1",
    );
    let row: Option<StoredRow> = sqlx::query_as(AssertSqlSafe(statement))
        .bind(projection_id)
        .fetch_optional(connection)
        .await?;
    row.map(|row| {
        if row.schema_version != binding.schema_version
            || row.configuration_revision != binding.configuration_revision
            || row.write_version <= 0
        {
            return Err(PublishError::IncompatibleRow);
        }
        let uuid = serde_json::from_value(row.generation)?;
        let position = row
            .checkpoint_position
            .map(|position| CommittedPosition::from_storage(uuid, position))
            .transpose()?;
        Ok(SavedCheckpoint {
            version: row.write_version,
            generation: FeedGeneration::from_storage(uuid),
            position,
            payload: row.payload,
        })
    })
    .transpose()
}

fn storage_position(candidate: &FirstCheckpoint) -> Result<Option<i64>, PublishError> {
    match candidate
        .position
        .map(CommittedPosition::into_storage)
        .transpose()?
    {
        None => Ok(None),
        Some((generation, position))
            if FeedGeneration::from_storage(generation) == candidate.generation =>
        {
            Ok(Some(position))
        }
        Some(_) => Err(PublishError::ForeignCheckpoint),
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;
    use sqlx::PgPool;

    use event_sorcery::{CommittedPosition, FeedGeneration};

    use super::{
        FirstCheckpoint, PublishError, SavedCheckpoint, advance_checkpoint, load_checkpoint,
        publish_first,
    };

    const ID: &str = "01ARZ3NDEKTSV4RRFFQ69G5FAV";
    const TOKEN: &str = "01ARZ3NDEKTSV4RRFFQ69G5FAW";

    async fn provision(pool: &PgPool) {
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
        .execute(pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO public.projection_registry VALUES
             ($1, $2, false, 'public', 'totals_projection', 1, 'initial')",
        )
        .bind(ID)
        .bind(TOKEN)
        .execute(pool)
        .await
        .unwrap();
    }

    #[sqlx::test(migrations = false)]
    async fn reload_advances_checkpoint_and_rejects_stale_writers(pool: PgPool) {
        provision(&pool).await;
        let uuid = "4647b956-0af1-47fd-89a0-6a17f81e3d4c".parse().unwrap();
        let first = FirstCheckpoint {
            generation: FeedGeneration::from_storage(uuid),
            position: Some(CommittedPosition::from_storage(uuid, 2).unwrap()),
            payload: json!({"total": 3}),
        };
        let next = FirstCheckpoint {
            generation: first.generation,
            position: Some(CommittedPosition::from_storage(uuid, 9).unwrap()),
            payload: json!({"total": 8}),
        };
        assert_eq!(load_checkpoint(&pool, ID, TOKEN).await.unwrap(), None);
        publish_first(&pool, ID, TOKEN, &first).await.unwrap();
        let observed = load_checkpoint(&pool, ID, TOKEN).await.unwrap().unwrap();
        assert_eq!(
            observed,
            SavedCheckpoint {
                version: 1,
                generation: first.generation,
                position: first.position,
                payload: json!({"total": 3})
            }
        );
        assert_eq!(
            advance_checkpoint(&pool, ID, TOKEN, observed.version, &next)
                .await
                .unwrap(),
            2
        );
        let error = advance_checkpoint(&pool, ID, TOKEN, observed.version, &first)
            .await
            .unwrap_err();
        assert!(matches!(error, PublishError::Conflict));
        let regression = advance_checkpoint(&pool, ID, TOKEN, 2, &first)
            .await
            .unwrap_err();
        assert!(matches!(regression, PublishError::RegressedCheckpoint));
        assert_eq!(
            load_checkpoint(&pool, ID, TOKEN).await.unwrap(),
            Some(SavedCheckpoint {
                version: 2,
                generation: next.generation,
                position: next.position,
                payload: json!({"total": 8})
            })
        );
    }

    #[sqlx::test(migrations = false)]
    async fn advancing_an_exhausted_version_preserves_the_saved_page(pool: PgPool) {
        provision(&pool).await;
        let uuid = "4647b956-0af1-47fd-89a0-6a17f81e3d4c".parse().unwrap();
        let generation = FeedGeneration::from_storage(uuid);
        let original_position = CommittedPosition::from_storage(uuid, 2).unwrap();
        let initial = FirstCheckpoint {
            generation,
            position: Some(original_position),
            payload: json!({"total": 3}),
        };
        publish_first(&pool, ID, TOKEN, &initial).await.unwrap();
        // Seed the last representable version without replaying earlier writes.
        sqlx::query(
            "UPDATE public.totals_projection SET write_version = $2 WHERE projection_id = $1",
        )
        .bind(ID)
        .bind(i64::MAX)
        .execute(&pool)
        .await
        .unwrap();
        let observed = load_checkpoint(&pool, ID, TOKEN).await.unwrap().unwrap();
        assert_eq!(observed.version, i64::MAX);

        let next = FirstCheckpoint {
            generation,
            position: Some(CommittedPosition::from_storage(uuid, 9).unwrap()),
            payload: json!({"total": 8}),
        };
        let error = advance_checkpoint(&pool, ID, TOKEN, observed.version, &next)
            .await
            .unwrap_err();
        assert!(matches!(error, PublishError::VersionExhausted));
        assert_eq!(
            load_checkpoint(&pool, ID, TOKEN).await.unwrap(),
            Some(SavedCheckpoint {
                version: i64::MAX,
                generation,
                position: Some(original_position),
                payload: json!({"total": 3}),
            }),
        );
    }

    #[sqlx::test(migrations = false)]
    async fn competing_page_writes_cannot_both_consume_the_same_version(pool: PgPool) {
        provision(&pool).await;
        let uuid = "4647b956-0af1-47fd-89a0-6a17f81e3d4c".parse().unwrap();
        let generation = FeedGeneration::from_storage(uuid);
        let initial = FirstCheckpoint {
            generation,
            position: Some(CommittedPosition::from_storage(uuid, 2).unwrap()),
            payload: json!({"total": 3}),
        };
        publish_first(&pool, ID, TOKEN, &initial).await.unwrap();
        let observed = load_checkpoint(&pool, ID, TOKEN).await.unwrap().unwrap();

        let earlier_position = CommittedPosition::from_storage(uuid, 9).unwrap();
        let later_position = CommittedPosition::from_storage(uuid, 21).unwrap();
        let earlier = FirstCheckpoint {
            generation,
            position: Some(earlier_position),
            payload: json!({"total": 8}),
        };
        let later = FirstCheckpoint {
            generation,
            position: Some(later_position),
            payload: json!({"total": 13}),
        };
        let (earlier_result, later_result) = tokio::join!(
            advance_checkpoint(&pool, ID, TOKEN, observed.version, &earlier),
            advance_checkpoint(&pool, ID, TOKEN, observed.version, &later),
        );
        let (position, payload) = match (earlier_result, later_result) {
            (Ok(2), Err(PublishError::Conflict)) => (earlier_position, json!({"total": 8})),
            (Err(PublishError::Conflict), Ok(2)) => (later_position, json!({"total": 13})),
            other => panic!("expected one version-2 publication and one fence conflict: {other:?}"),
        };
        assert_eq!(
            load_checkpoint(&pool, ID, TOKEN).await.unwrap(),
            Some(SavedCheckpoint {
                version: 2,
                generation,
                position: Some(position),
                payload,
            }),
        );
    }

    #[sqlx::test(migrations = false)]
    async fn rejected_page_write_leaves_the_checkpoint_available_for_retry(pool: PgPool) {
        provision(&pool).await;
        sqlx::query(
            "ALTER TABLE public.totals_projection ADD CONSTRAINT nonnegative_total
             CHECK ((payload->>'total')::bigint >= 0)",
        )
        .execute(&pool)
        .await
        .unwrap();

        let uuid = "4647b956-0af1-47fd-89a0-6a17f81e3d4c".parse().unwrap();
        let first = FirstCheckpoint {
            generation: FeedGeneration::from_storage(uuid),
            position: Some(CommittedPosition::from_storage(uuid, 2).unwrap()),
            payload: json!({"total": 3}),
        };
        publish_first(&pool, ID, TOKEN, &first).await.unwrap();
        let original = load_checkpoint(&pool, ID, TOKEN).await.unwrap().unwrap();
        let rejected = FirstCheckpoint {
            generation: first.generation,
            position: Some(CommittedPosition::from_storage(uuid, 9).unwrap()),
            payload: json!({"total": -1}),
        };
        let error = advance_checkpoint(&pool, ID, TOKEN, original.version, &rejected)
            .await
            .unwrap_err();
        let PublishError::Storage(sqlx::Error::Database(source)) = error else {
            panic!("expected the PostgreSQL check constraint failure, got {error:?}");
        };
        assert_eq!(source.constraint(), Some("nonnegative_total"));
        assert_eq!(
            load_checkpoint(&pool, ID, TOKEN).await.unwrap().as_ref(),
            Some(&original)
        );

        let corrected = FirstCheckpoint {
            payload: json!({"total": 8}),
            ..rejected
        };
        assert_eq!(
            advance_checkpoint(&pool, ID, TOKEN, original.version, &corrected)
                .await
                .unwrap(),
            2
        );
        assert_eq!(
            load_checkpoint(&pool, ID, TOKEN).await.unwrap(),
            Some(SavedCheckpoint {
                version: 2,
                generation: corrected.generation,
                position: corrected.position,
                payload: corrected.payload,
            }),
        );
    }

    #[sqlx::test(migrations = false)]
    async fn competing_first_writes_preserve_the_winners_complete_checkpoint(pool: PgPool) {
        provision(&pool).await;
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
