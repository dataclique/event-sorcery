//! Transaction-scoped schema startup using the existing registry authority.

use cqrs_es::Aggregate;
use cqrs_es::persist::{
    PersistedEventRepository, PersistenceError, ReplayStream, SerializedEvent, SerializedSnapshot,
};
use serde_json::Value;
use sqlx::{Acquire, AssertSqlSafe, PgPool, Postgres, Transaction};
use std::future::{Future, ready};
use std::marker::PhantomData;
use tokio::sync::Mutex;

use event_sorcery::{
    CommitRequest, EngineError, EventSourced, ReconcileError, SCHEMA_REGISTRY_ID,
    SchemaReconciliation, SchemaRegistry, StreamIdentity, reconcile_schema, register_schema,
    validate_expected_version, validate_snapshot_history,
};

use crate::committed_feed::{FeedAppend, read_head, storage_schema};
use crate::event_repository::{WriteContext, storage_table};
use crate::projection_recovery::{
    PostgresMaterializedViewRecovery, StagedProjection, snapshot_histories, view_table,
};
use crate::{PostgresEventRepository, UnknownCommitOutcome};

pub(crate) struct PostgresRecovery<Entity: EventSourced> {
    transaction: Transaction<'static, Postgres>,
    registration: Registration,
    schema: String,
    repository: PostgresEventRepository,
    _entity: PhantomData<fn() -> Entity>,
}

#[derive(Debug, thiserror::Error)]
#[error("PostgreSQL recovery storage schema changed from {original} to {retry}")]
struct RecoverySchemaChanged {
    original: String,
    retry: String,
}

enum Registration {
    Current,
    Record(Option<FeedAppend>),
}

impl<Entity: EventSourced> PostgresRecovery<Entity> {
    pub(crate) async fn begin(
        pool: &PgPool,
    ) -> Result<(Self, SchemaReconciliation), ReconcileError> {
        Self::begin_with_head(pool, begin_recovery_transaction(pool).await?, None).await
    }

    async fn begin_with_head(
        pool: &PgPool,
        mut transaction: Transaction<'static, Postgres>,
        expected_head: Option<event_sorcery::CommittedHead>,
    ) -> Result<(Self, SchemaReconciliation), ReconcileError> {
        use SchemaReconciliation::{Changed, Unchanged};

        let repository = PostgresEventRepository { pool: pool.clone() };
        let schema = Box::pin(storage_schema(&mut transaction)).await?;
        if expected_head.is_none()
            && lock_and_reconcile::<Entity>(
                &mut transaction,
                &repository,
                &schema,
                RegistryLock::Wait,
            )
            .await?
                == Unchanged
        {
            return Ok((
                Self {
                    transaction,
                    registration: Registration::Current,
                    schema,
                    repository,
                    _entity: PhantomData,
                },
                Unchanged,
            ));
        }

        // A schema change needs both locks. Release the probe before taking the
        // feed fence so older startups taking the fence first cannot deadlock.
        if expected_head.is_none() {
            transaction.rollback().await?;
            transaction = begin_recovery_transaction(pool).await?;
            let retry_schema = Box::pin(storage_schema(&mut transaction)).await?;
            if schema != retry_schema {
                return Err(
                    PersistenceError::UnknownError(Box::new(RecoverySchemaChanged {
                        original: schema,
                        retry: retry_schema,
                    }))
                    .into(),
                );
            }
        }
        let feed = Box::pin(FeedAppend::lock_in(
            &mut transaction,
            &schema,
            WriteContext::Ordinary,
        ))
        .await?;
        if let Some(expected) = expected_head
            && (schema != "public"
                || !fold_inputs_current::<Entity>(&mut transaction, expected).await?)
        {
            return Err(staged_projection_changed());
        }
        let reconciliation = lock_and_reconcile::<Entity>(
            &mut transaction,
            &repository,
            &schema,
            if expected_head.is_some() {
                RegistryLock::Try
            } else {
                RegistryLock::Wait
            },
        )
        .await?;

        if expected_head.is_some() && reconciliation == Unchanged {
            transaction.rollback().await?;
            return Err(staged_projection_changed());
        }
        if reconciliation.clears_snapshots(Entity::COMPACTION_POLICY) {
            for history in
                snapshot_histories(&mut transaction, &schema, Entity::AGGREGATE_TYPE, None).await?
            {
                validate_snapshot_history(
                    StreamIdentity::new(Entity::AGGREGATE_TYPE, history.aggregate_id),
                    history.covered_sequence,
                    history.retained_events,
                )?;
            }
            let clear = if feed.is_some() {
                "SELECT public.clear_committed_snapshots($1)".to_owned()
            } else {
                let snapshots = storage_table(&schema, "snapshots");
                format!("DELETE FROM {snapshots} WHERE aggregate_type = $1")
            };
            sqlx::query(AssertSqlSafe(clear))
                .bind(Entity::AGGREGATE_TYPE)
                .execute(&mut *transaction)
                .await?;
        }

        let registration = match reconciliation {
            Changed => Registration::Record(feed),
            Unchanged => Registration::Current,
        };
        Ok((
            Self {
                transaction,
                registration,
                schema,
                repository,
                _entity: PhantomData,
            },
            reconciliation,
        ))
    }

    pub(crate) async fn start_materialized(pool: &PgPool) -> Result<(), ReconcileError>
    where
        Entity: EventSourced<Materialized = event_sorcery::Table>,
    {
        use event_sorcery::{
            MaterializedViewRecoveryMode::{CatchUp, RebuildAll},
            Table,
        };
        for _attempt in 0..3 {
            let mut probe = begin_recovery_transaction(pool).await?;
            let schema = Box::pin(storage_schema(&mut probe)).await?;
            let repository = PostgresEventRepository { pool: pool.clone() };
            let decision =
                lock_and_reconcile::<Entity>(&mut probe, &repository, &schema, RegistryLock::Wait)
                    .await?;
            if decision == SchemaReconciliation::Unchanged {
                let mut recovery = Self {
                    transaction: probe,
                    registration: Registration::Current,
                    schema,
                    repository,
                    _entity: PhantomData,
                };
                recovery
                    .recover_materialized_view(&CatchUp)
                    .await
                    .map_err(recovery_error)?;
                return recovery.finish().await;
            }
            probe.rollback().await?;

            // Replay reads immutable event prefixes through each stream's captured maximum.
            // READ COMMITTED lets the final fence see any appends since the initial head.
            let mut snapshot = begin_recovery_transaction(pool).await?;
            let selected = Box::pin(storage_schema(&mut snapshot)).await?;
            if schema != selected {
                return Err(
                    PersistenceError::UnknownError(Box::new(RecoverySchemaChanged {
                        original: schema,
                        retry: selected,
                    }))
                    .into(),
                );
            }
            let head = if schema == "public"
                && sqlx::query_scalar::<_, bool>("SELECT public.has_committed_feed_metadata()")
                    .fetch_one(&mut *snapshot)
                    .await?
            {
                active_head(&mut snapshot).await?
            } else {
                None
            };
            let Some(head) = head else {
                snapshot.rollback().await?;
                let (mut recovery, decision) = Box::pin(Self::begin(pool)).await?;
                let mode = if decision == SchemaReconciliation::Changed {
                    RebuildAll
                } else {
                    CatchUp
                };
                recovery
                    .recover_materialized_view(&mode)
                    .await
                    .map_err(recovery_error)?;
                return recovery.finish().await;
            };
            // Resolve custom search-path tables before the temporary spool can shadow them.
            let Table(table) = Entity::MATERIALIZED_VIEW;
            let target: String = sqlx::query_scalar(
                "SELECT pg_catalog.format('%I.%I', namespace.nspname, relation.relname)
                 FROM pg_catalog.pg_class relation
                 JOIN pg_catalog.pg_namespace namespace ON namespace.oid = relation.relnamespace
                 WHERE relation.oid = pg_catalog.to_regclass($1)
                   AND relation.relpersistence <> 't'",
            )
            .bind(view_table(&schema, table))
            .fetch_one(&mut *snapshot)
            .await?;
            let mut staged = StagedProjection {
                source: PostgresMaterializedViewRecovery {
                    connection: &mut snapshot,
                    schema: &schema,
                },
            };
            event_sorcery::recover_materialized_view::<Entity>(&mut staged, &RebuildAll)
                .await
                .map_err(recovery_error)?;

            // Release the preflight lock at the savepoint before taking the feed fence.
            let mut available = snapshot.begin().await?;
            sqlx::query(AssertSqlSafe(format!(
                "LOCK TABLE {target} IN SHARE ROW EXCLUSIVE MODE"
            )))
            .execute(&mut *available)
            .await?;
            available.rollback().await?;

            let (mut recovery, _) =
                match Box::pin(Self::begin_with_head(pool, snapshot, Some(head))).await {
                    Ok(result) => result,
                    Err(ReconcileError::Persistence(PersistenceError::UnknownError(source)))
                        if source.is::<StagedProjectionChanged>() =>
                    {
                        continue;
                    }
                    Err(error) => return Err(error),
                };
            match sqlx::query(AssertSqlSafe(format!(
                "LOCK TABLE {target} IN SHARE ROW EXCLUSIVE MODE NOWAIT"
            )))
            .execute(&mut *recovery.transaction)
            .await
            {
                Ok(_) => {}
                Err(error)
                    if error
                        .as_database_error()
                        .and_then(sqlx::error::DatabaseError::code)
                        .as_deref()
                        == Some("55P03") =>
                {
                    recovery.transaction.rollback().await?;
                    continue;
                }
                Err(error) => return Err(error.into()),
            }
            sqlx::query(AssertSqlSafe(format!("DELETE FROM {target}")))
                .execute(&mut *recovery.transaction)
                .await?;
            let publish = if table == "job_queue_projection" {
                format!(
                    "INSERT INTO {target} (view_id, version, payload, lease_until)
                     SELECT view_id, version, payload,
                            (payload #>> '{{Live,Claimed,lease_until}}')::bigint
                     FROM pg_temp.es_staged_projection"
                )
            } else {
                format!(
                    "INSERT INTO {target} (view_id, version, payload)
                     SELECT view_id, version, payload FROM pg_temp.es_staged_projection"
                )
            };
            sqlx::query(AssertSqlSafe(publish))
                .execute(&mut *recovery.transaction)
                .await?;
            return recovery.finish().await;
        }
        Err(staged_projection_changed())
    }

    pub(crate) async fn recover_materialized_view(
        &mut self,
        mode: &event_sorcery::MaterializedViewRecoveryMode,
    ) -> Result<(), event_sorcery::MaterializedViewError<Entity>>
    where
        Entity: EventSourced<Materialized = event_sorcery::Table>,
    {
        let mut storage = crate::projection_recovery::PostgresMaterializedViewRecovery {
            connection: &mut self.transaction,
            schema: &self.schema,
        };
        event_sorcery::recover_materialized_view::<Entity>(&mut storage, mode).await
    }

    pub(crate) async fn finish(mut self) -> Result<(), ReconcileError> {
        if let Registration::Record(feed) = self.registration {
            let repository = RegistryRepository {
                transaction: Mutex::new((&mut self.transaction, feed)),
                repository: &self.repository,
                schema: &self.schema,
            };
            register_schema::<Entity, _>(repository).await?;
        }
        if let Err(error) = self.transaction.commit().await {
            let rejection =
                UnknownCommitOutcome::classify(error).map_err(PersistenceError::from)?;
            return Err(ReconcileError::Sqlx(rejection));
        }
        Ok(())
    }
}

#[derive(Debug, thiserror::Error)]
#[error("committed feed or projection changed during staged startup; retry reconciliation")]
struct StagedProjectionChanged;

fn staged_projection_changed() -> ReconcileError {
    PersistenceError::UnknownError(Box::new(StagedProjectionChanged)).into()
}

fn recovery_error<Entity: EventSourced>(
    error: event_sorcery::MaterializedViewError<Entity>,
) -> ReconcileError {
    match error {
        event_sorcery::MaterializedViewError::UnprovenSnapshotHistory(source) => source,
        event_sorcery::MaterializedViewError::Sqlx(source) => ReconcileError::Sqlx(source),
        event_sorcery::MaterializedViewError::Persistence(source) => {
            ReconcileError::Persistence(source)
        }
        other => PersistenceError::UnknownError(Box::new(other)).into(),
    }
}

async fn fold_inputs_current<Entity: EventSourced>(
    connection: &mut sqlx::PgConnection,
    expected: event_sorcery::CommittedHead,
) -> Result<bool, ReconcileError> {
    use event_sorcery::CommittedHead::{At, Empty};

    let Some(current) = active_head(connection).await? else {
        return Ok(false);
    };
    if current == expected {
        return Ok(true);
    }
    let At(cursor) = current else {
        return Ok(false);
    };
    let (generation, through) = cursor
        .into_storage()
        .map_err(|source| PersistenceError::UnknownError(Box::new(source)))?;
    let after = match expected {
        Empty {
            generation: previous,
        } if previous == event_sorcery::FeedGeneration::from_storage(generation) => 0,
        At(previous) => {
            let (prior_generation, position) = previous
                .into_storage()
                .map_err(|source| PersistenceError::UnknownError(Box::new(source)))?;
            if prior_generation != generation || position >= through {
                return Ok(false);
            }
            position
        }
        _ => return Ok(false),
    };
    // RebuildAll reads only this entity's streams. Registry changes can alter
    // reconciliation independently, so include them in the same fenced check.
    Ok(sqlx::query_scalar(
        "SELECT NOT EXISTS (SELECT FROM public.committed_events
         WHERE generation = $1::text::uuid AND position > $2 AND position <= $3
           AND aggregate_type IN ($4, $5))",
    )
    .bind(generation.to_string())
    .bind(after)
    .bind(through)
    .bind(Entity::AGGREGATE_TYPE)
    .bind(SchemaRegistry::AGGREGATE_TYPE)
    .fetch_one(connection)
    .await?)
}

async fn active_head(
    connection: &mut sqlx::PgConnection,
) -> Result<Option<event_sorcery::CommittedHead>, ReconcileError> {
    use event_sorcery::CommittedReadError;
    match read_head(connection).await {
        Ok(head) => Ok(Some(head)),
        Err(CommittedReadError::Inactive) => Ok(None),
        Err(CommittedReadError::Storage(source)) => Err(source.into()),
        Err(source) => Err(PersistenceError::UnknownError(Box::new(source)).into()),
    }
}

async fn begin_recovery_transaction(
    pool: &PgPool,
) -> Result<Transaction<'static, Postgres>, sqlx::Error> {
    let mut transaction = pool.begin().await?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
        .execute(&mut *transaction)
        .await?;
    Ok(transaction)
}

enum RegistryLock {
    Wait,
    Try,
}

async fn lock_and_reconcile<Entity: EventSourced>(
    transaction: &mut Transaction<'static, Postgres>,
    repository: &PostgresEventRepository,
    schema: &str,
    lock: RegistryLock,
) -> Result<SchemaReconciliation, ReconcileError> {
    // All entity registrations append to one registry stream.
    let statement = match lock {
        RegistryLock::Wait => "SELECT true FROM pg_advisory_xact_lock($1, $2)",
        RegistryLock::Try => "SELECT pg_try_advisory_xact_lock($1, $2)",
    };
    let locked: bool = sqlx::query_scalar(statement)
        .bind(i32::from_be_bytes(*b"ESRC"))
        .bind(i32::from_be_bytes(*b"SCMA"))
        .fetch_one(&mut **transaction)
        .await?;
    if !locked {
        return Err(staged_projection_changed());
    }
    let events = repository
        .repository_for(schema)
        .get_serialized_events_in(
            transaction,
            SchemaRegistry::AGGREGATE_TYPE,
            SCHEMA_REGISTRY_ID,
        )
        .await?;
    let payloads = events
        .into_iter()
        .map(|event| serde_json::to_string(&event.payload))
        .collect::<Result<Vec<_>, _>>()?;
    reconcile_schema::<Entity>(payloads)
}

struct RegistryRepository<'connection> {
    transaction: Mutex<(
        &'connection mut Transaction<'static, Postgres>,
        Option<FeedAppend>,
    )>,
    repository: &'connection PostgresEventRepository,
    schema: &'connection str,
}

#[derive(Debug, thiserror::Error)]
enum RegistryStorageModeError {
    #[error("schema registry storage does not use snapshots")]
    Snapshot,
    #[error("schema registry startup uses transaction-bound event reads, not streaming")]
    Streaming,
}

impl PersistedEventRepository for RegistryRepository<'_> {
    async fn get_events<AggregateType: Aggregate>(
        &self,
        aggregate_id: &str,
    ) -> Result<Vec<SerializedEvent>, PersistenceError> {
        let mut guard = self.transaction.lock().await;
        let (transaction, _) = &mut *guard;
        let events = self
            .repository
            .repository_for(self.schema)
            .get_events_in::<AggregateType>(transaction, aggregate_id)
            .await;
        drop(guard);
        events
    }

    async fn get_last_events<AggregateType: Aggregate>(
        &self,
        aggregate_id: &str,
        last_sequence: usize,
    ) -> Result<Vec<SerializedEvent>, PersistenceError> {
        let mut guard = self.transaction.lock().await;
        let (transaction, _) = &mut *guard;
        let events = self
            .repository
            .repository_for(self.schema)
            .get_last_events_in::<AggregateType>(transaction, aggregate_id, last_sequence)
            .await;
        drop(guard);
        events
    }

    fn get_snapshot<AggregateType: Aggregate>(
        &self,
        _aggregate_id: &str,
    ) -> impl Future<Output = Result<Option<SerializedSnapshot>, PersistenceError>> + Send {
        ready(Err(PersistenceError::UnknownError(Box::new(
            RegistryStorageModeError::Snapshot,
        ))))
    }

    async fn persist<AggregateType: Aggregate>(
        &self,
        events: &[SerializedEvent],
        snapshot_update: Option<(String, Value, usize)>,
    ) -> Result<(), PersistenceError> {
        if snapshot_update.is_some() {
            return Err(PersistenceError::UnknownError(Box::new(
                RegistryStorageModeError::Snapshot,
            )));
        }
        let Some(first) = events.first() else {
            return Ok(());
        };
        let expected = first
            .sequence
            .checked_sub(1)
            .ok_or(EngineError::OptimisticLock)?;
        let request = CommitRequest::new(
            StreamIdentity::new(AggregateType::TYPE, &first.aggregate_id),
            events,
        )
        .at_expected_version(expected);
        let _ = request.prepare()?;

        let mut guard = self.transaction.lock().await;
        let (transaction, feed) = &mut *guard;
        let table = storage_table(self.schema, "events");
        let current: i64 = sqlx::query_scalar(AssertSqlSafe(format!(
            "SELECT COALESCE(MAX(sequence), 0) FROM {table} \
             WHERE aggregate_type = $1 AND aggregate_id = $2",
        )))
        .bind(AggregateType::TYPE)
        .bind(&first.aggregate_id)
        .fetch_one(&mut ***transaction)
        .await
        .map_err(EngineError::from)?;
        validate_expected_version(
            expected,
            usize::try_from(current).map_err(EngineError::from)?,
        )?;
        crate::event_repository::append_events(
            &self.repository.repository_for(self.schema),
            transaction,
            feed.as_mut(),
            AggregateType::TYPE,
            events,
        )
        .await?;
        drop(guard);
        Ok(())
    }

    fn stream_events<AggregateType: Aggregate>(
        &self,
        _aggregate_id: &str,
    ) -> impl Future<Output = Result<ReplayStream, PersistenceError>> + Send {
        ready(Err(PersistenceError::UnknownError(Box::new(
            RegistryStorageModeError::Streaming,
        ))))
    }

    fn stream_all_events<AggregateType: Aggregate>(
        &self,
    ) -> impl Future<Output = Result<ReplayStream, PersistenceError>> + Send {
        ready(Err(PersistenceError::UnknownError(Box::new(
            RegistryStorageModeError::Streaming,
        ))))
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;
    use sqlx::postgres::PgPoolOptions;
    use std::future::pending;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;
    use tokio::sync::oneshot;
    use tokio::time::timeout;

    use event_sorcery::StoreBuilder;

    use super::*;
    use crate::backend::tests::Note;
    use crate::view_repository::tests::RegisteredSchemaView;
    use crate::{MIGRATOR, PostgresBackend};

    async fn seed_snapshot(pool: &PgPool) {
        let store = StoreBuilder::<Note<1>, PostgresBackend>::with_backend(PostgresBackend {
            pool: pool.clone(),
        })
        .build()
        .await
        .unwrap();
        let id = "recovery-note".to_string();
        store.send(&id, "first".to_string()).await.unwrap();
        store.send(&id, "second".to_string()).await.unwrap();
    }

    #[sqlx::test(migrations = false)]
    async fn staged_publication_accepts_only_unrelated_feed_progress(pool: PgPool) {
        MIGRATOR.run(&pool).await.unwrap();
        sqlx::query("INSERT INTO public.committed_feed_lifecycle DEFAULT VALUES")
            .execute(&pool)
            .await
            .unwrap();
        let mut activation = pool.begin().await.unwrap();
        crate::committed_feed::activate_fresh_feed(&mut activation)
            .await
            .unwrap();
        activation.commit().await.unwrap();
        let repository = PostgresEventRepository { pool: pool.clone() };
        let head = repository.committed_head().await.unwrap();
        repository
            .enqueue(event_sorcery::JobSeed::new(
                event_sorcery::JobId::new(),
                "other",
                json!({}),
                0,
            ))
            .await
            .unwrap();
        let (recovery, _) = PostgresRecovery::<Note<1>>::begin_with_head(
            &pool,
            begin_recovery_transaction(&pool).await.unwrap(),
            Some(head),
        )
        .await
        .unwrap();
        recovery.transaction.rollback().await.unwrap();
        seed_snapshot(&pool).await;
        let result = PostgresRecovery::<Note<2>>::begin_with_head(
            &pool,
            begin_recovery_transaction(&pool).await.unwrap(),
            Some(head),
        )
        .await;
        let Err(ReconcileError::Persistence(PersistenceError::UnknownError(source))) = result
        else {
            panic!("the entity and registry both advanced");
        };
        assert!(source.is::<StagedProjectionChanged>());
    }

    #[sqlx::test(migrations = false)]
    async fn staged_publication_restarts_if_the_registry_is_already_current(pool: PgPool) {
        MIGRATOR.run(&pool).await.unwrap();
        sqlx::query("INSERT INTO public.committed_feed_lifecycle DEFAULT VALUES")
            .execute(&pool)
            .await
            .unwrap();
        let mut activation = pool.begin().await.unwrap();
        crate::committed_feed::activate_fresh_feed(&mut activation)
            .await
            .unwrap();
        activation.commit().await.unwrap();
        seed_snapshot(&pool).await;
        let head = PostgresEventRepository { pool: pool.clone() }
            .committed_head()
            .await
            .unwrap();
        let result = Box::pin(PostgresRecovery::<Note<1>>::begin_with_head(
            &pool,
            begin_recovery_transaction(&pool).await.unwrap(),
            Some(head),
        ))
        .await;
        let Err(ReconcileError::Persistence(PersistenceError::UnknownError(source))) = result
        else {
            panic!("a staged publisher must not return a fenced catch-up transaction");
        };
        assert!(source.is::<StagedProjectionChanged>());
    }

    #[sqlx::test(migrations = false)]
    async fn staged_publication_does_not_wait_for_registry_under_the_feed_fence(pool: PgPool) {
        MIGRATOR.run(&pool).await.unwrap();
        sqlx::query("INSERT INTO public.committed_feed_lifecycle DEFAULT VALUES")
            .execute(&pool)
            .await
            .unwrap();
        let mut activation = pool.begin().await.unwrap();
        crate::committed_feed::activate_fresh_feed(&mut activation)
            .await
            .unwrap();
        activation.commit().await.unwrap();
        let head = PostgresEventRepository { pool: pool.clone() }
            .committed_head()
            .await
            .unwrap();
        let mut registry = pool.begin().await.unwrap();
        sqlx::query("SELECT pg_advisory_xact_lock($1, $2)")
            .bind(i32::from_be_bytes(*b"ESRC"))
            .bind(i32::from_be_bytes(*b"SCMA"))
            .execute(&mut *registry)
            .await
            .unwrap();
        let result = timeout(
            Duration::from_secs(2),
            Box::pin(PostgresRecovery::<Note<1>>::begin_with_head(
                &pool,
                begin_recovery_transaction(&pool).await.unwrap(),
                Some(head),
            )),
        )
        .await;
        registry.rollback().await.unwrap();
        let Err(ReconcileError::Persistence(PersistenceError::UnknownError(source))) =
            result.expect("staged publication must decline a busy registry immediately")
        else {
            panic!("expected retryable staged publication rejection");
        };
        assert!(source.is::<StagedProjectionChanged>());
    }

    #[sqlx::test(migrations = false)]
    async fn recovery_refuses_to_switch_storage_schema_between_transactions(pool: PgPool) {
        MIGRATOR.run(&pool).await.unwrap();
        sqlx::query("CREATE SCHEMA tenant_recovery")
            .execute(&pool)
            .await
            .unwrap();
        let acquisitions = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&acquisitions);
        let alternate = PgPoolOptions::new()
            .max_connections(1)
            .min_connections(1)
            .before_acquire(move |connection, _| {
                let path = if counter.fetch_add(1, Ordering::Relaxed) == 0 {
                    "SET search_path = public"
                } else {
                    "SET search_path = tenant_recovery"
                };
                Box::pin(async move {
                    sqlx::query(path).execute(connection).await?;
                    Ok(true)
                })
            })
            .connect_with(pool.connect_options().as_ref().clone())
            .await
            .unwrap();
        acquisitions.store(0, Ordering::Relaxed);
        let error = PostgresRecovery::<Note<1>>::begin(&alternate)
            .await
            .err()
            .unwrap();
        let ReconcileError::Persistence(PersistenceError::UnknownError(source)) = error else {
            panic!("expected a schema change error, got {error:?}");
        };
        let changed = source
            .downcast_ref::<RecoverySchemaChanged>()
            .unwrap_or_else(|| panic!("expected typed schema change, got {source:?}"));
        assert_eq!(changed.original, "public");
        assert_eq!(changed.retry, "tenant_recovery");
        alternate.close().await;
    }

    #[sqlx::test(migrations = false)]
    async fn dropping_recovery_restores_snapshot_and_releases_its_only_connection(pool: PgPool) {
        MIGRATOR.run(&pool).await.unwrap();
        let pool = PgPoolOptions::new()
            .max_connections(1)
            .connect_with(pool.connect_options().as_ref().clone())
            .await
            .unwrap();
        seed_snapshot(&pool).await;
        let snapshot_sql = "SELECT last_sequence, snapshot_version, payload FROM snapshots \
                            WHERE aggregate_type = 'NativeNote' AND aggregate_id = 'recovery-note'";
        let before: (i64, i64, Value) =
            sqlx::query_as(snapshot_sql).fetch_one(&pool).await.unwrap();
        let (recovery, decision) = PostgresRecovery::<Note<2>>::begin(&pool).await.unwrap();
        assert_eq!(decision, SchemaReconciliation::Changed);
        drop(recovery);
        let after: (i64, i64, Value) = timeout(
            Duration::from_secs(10),
            sqlx::query_as(snapshot_sql).fetch_one(&pool),
        )
        .await
        .expect("dropping recovery must release the connection after rollback")
        .unwrap();
        assert_eq!(after, before);
        let recorded: Vec<Value> = sqlx::query_scalar(
            "SELECT payload FROM events WHERE aggregate_type = 'SchemaRegistry' ORDER BY sequence",
        )
        .fetch_all(&pool)
        .await
        .unwrap();
        assert_eq!(
            recorded,
            vec![json!({"VersionUpdated": {"name": "NativeNote", "version": 1}})]
        );
        let (retry, decision) = timeout(
            Duration::from_secs(10),
            PostgresRecovery::<Note<2>>::begin(&pool),
        )
        .await
        .expect("rollback must release the schema lock")
        .unwrap();
        assert_eq!(decision, SchemaReconciliation::Changed);
        retry.finish().await.unwrap();
        let snapshots: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM snapshots")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(snapshots, 0);
    }

    #[sqlx::test(migrations = false)]
    async fn cancelling_recovery_preserves_history_and_allows_a_clean_retry(pool: PgPool) {
        MIGRATOR.run(&pool).await.unwrap();
        let pool = PgPoolOptions::new()
            .max_connections(1)
            .connect_with(pool.connect_options().as_ref().clone())
            .await
            .unwrap();
        seed_snapshot(&pool).await;
        let (started, waiting) = oneshot::channel();
        let recovering_pool = pool.clone();
        let recovering = tokio::spawn(async move {
            let (recovery, decision) = PostgresRecovery::<Note<2>>::begin(&recovering_pool)
                .await
                .unwrap();
            assert_eq!(decision, SchemaReconciliation::Changed);
            started.send(()).unwrap();
            pending::<()>().await;
            drop(recovery);
        });
        timeout(Duration::from_secs(10), waiting)
            .await
            .unwrap()
            .unwrap();
        recovering.abort();
        assert!(recovering.await.unwrap_err().is_cancelled());
        let snapshots: i64 = timeout(
            Duration::from_secs(10),
            sqlx::query_scalar("SELECT COUNT(*) FROM snapshots").fetch_one(&pool),
        )
        .await
        .expect("cancelled recovery must roll back before pool reuse")
        .unwrap();
        assert_eq!(snapshots, 1);
        let events: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM events WHERE aggregate_type = 'NativeNote'")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(events, 2);
        let (retry, decision) = timeout(
            Duration::from_secs(10),
            PostgresRecovery::<Note<2>>::begin(&pool),
        )
        .await
        .expect("cancellation must release the registry lock")
        .unwrap();
        assert_eq!(decision, SchemaReconciliation::Changed);
        retry.finish().await.unwrap();
        let recorded: Vec<Value> = sqlx::query_scalar(
            "SELECT payload FROM events WHERE aggregate_type = 'SchemaRegistry' ORDER BY sequence",
        )
        .fetch_all(&pool)
        .await
        .unwrap();
        assert_eq!(
            recorded,
            vec![
                json!({"VersionUpdated": {"name": "NativeNote", "version": 1}}),
                json!({"VersionUpdated": {"name": "NativeNote", "version": 2}}),
            ]
        );
    }

    #[sqlx::test(migrations = false)]
    async fn startup_commits_registry_reference_and_anchor_together(pool: PgPool) {
        MIGRATOR.run(&pool).await.unwrap();
        sqlx::raw_sql(
            "INSERT INTO committed_feed_lifecycle (generation) VALUES (gen_random_uuid());
             INSERT INTO committed_feed_anchor (generation)
                 SELECT generation FROM committed_feed_lifecycle;",
        )
        .execute(&pool)
        .await
        .unwrap();
        let (recovery, _) = PostgresRecovery::<Note<1>>::begin(&pool).await.unwrap();
        recovery.finish().await.unwrap();
        let rows: Vec<(String, i64, i64)> = sqlx::query_as(
            "SELECT reference.aggregate_type, reference.sequence, anchor.position
             FROM committed_events reference JOIN committed_feed_anchor anchor
                 ON reference.generation = anchor.generation",
        )
        .fetch_all(&pool)
        .await
        .unwrap();
        assert_eq!(rows, [("SchemaRegistry".into(), 1, 1)]);

        seed_snapshot(&pool).await;
        let snapshot_sql = "SELECT to_jsonb(snapshot) FROM public.snapshots snapshot
                            WHERE aggregate_type = 'NativeNote' AND aggregate_id = 'recovery-note'";
        let original: Value = sqlx::query_scalar(snapshot_sql)
            .fetch_one(&pool)
            .await
            .unwrap();

        sqlx::raw_sql(
            r"
            CREATE FUNCTION reject_anchor_commit() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
                RAISE check_violation USING MESSAGE = 'reject feed anchor commit';
            END;
            $$;
            CREATE CONSTRAINT TRIGGER reject_anchor_commit
            AFTER UPDATE ON committed_feed_anchor DEFERRABLE INITIALLY DEFERRED
            FOR EACH ROW EXECUTE FUNCTION reject_anchor_commit();
            ",
        )
        .execute(&pool)
        .await
        .unwrap();
        let (mut recovery, decision) = PostgresRecovery::<Note<2>>::begin(&pool).await.unwrap();
        assert_eq!(decision, SchemaReconciliation::Changed);
        let cleared: Option<Value> = sqlx::query_scalar(snapshot_sql)
            .fetch_optional(&mut *recovery.transaction)
            .await
            .unwrap();
        assert_eq!(cleared, None);
        let error = recovery.finish().await.unwrap_err();
        let ReconcileError::Sqlx(source) = error else {
            panic!("expected definitive database rejection: {error:?}");
        };
        assert_eq!(
            source.as_database_error().unwrap().code().as_deref(),
            Some("23514")
        );
        let state: (i64, i64, i64) = sqlx::query_as(
            "SELECT (SELECT count(*) FROM events WHERE aggregate_type = 'SchemaRegistry'),
                    (SELECT count(*) FROM committed_events),
                    (SELECT position FROM committed_feed_anchor)",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(state, (1, 3, 3));
        let restored: Value = sqlx::query_scalar(snapshot_sql)
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(restored, original);
    }

    #[sqlx::test(migrations = false)]
    async fn startup_preserves_unknown_commit_outcome(pool: PgPool) {
        MIGRATOR.run(&pool).await.unwrap();
        sqlx::raw_sql(
            r"
            CREATE FUNCTION reject_registry_commit() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
                RAISE SQLSTATE '40003';
            END;
            $$;
            CREATE CONSTRAINT TRIGGER reject_registry_commit
            AFTER INSERT ON events DEFERRABLE INITIALLY DEFERRED
            FOR EACH ROW WHEN (NEW.aggregate_type = 'SchemaRegistry')
            EXECUTE FUNCTION reject_registry_commit();
            ",
        )
        .execute(&pool)
        .await
        .unwrap();

        let (recovery, _) = PostgresRecovery::<Note<1>>::begin(&pool).await.unwrap();
        let error = recovery.finish().await.unwrap_err();
        let event_sorcery::ReconcileError::Persistence(
            cqrs_es::persist::PersistenceError::UnknownError(source),
        ) = error
        else {
            panic!("expected an unknown outcome, got {error:?}");
        };
        let outcome = source
            .downcast_ref::<crate::UnknownCommitOutcome>()
            .unwrap();
        assert_eq!(
            outcome.0.as_database_error().unwrap().code().as_deref(),
            Some("40003")
        );
    }

    #[sqlx::test(migrations = false)]
    async fn competing_startups_observe_the_committed_registry_version_once(pool: PgPool) {
        MIGRATOR.run(&pool).await.unwrap();
        seed_snapshot(&pool).await;
        let winner_pool = PgPoolOptions::new()
            .max_connections(1)
            .connect_with(pool.connect_options().as_ref().clone())
            .await
            .unwrap();
        let loser_pool = PgPoolOptions::new()
            .max_connections(1)
            .idle_timeout(None)
            .max_lifetime(None)
            .connect_with(pool.connect_options().as_ref().clone())
            .await
            .unwrap();
        let losing_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&loser_pool)
            .await
            .unwrap();
        let history_sql = "SELECT sequence, payload FROM events
                           WHERE aggregate_type = 'NativeNote' ORDER BY sequence";
        let before: Vec<(i64, Value)> = sqlx::query_as(history_sql).fetch_all(&pool).await.unwrap();
        let (mut winner, decision) = PostgresRecovery::<Note<2>>::begin(&winner_pool)
            .await
            .unwrap();
        assert_eq!(decision, SchemaReconciliation::Changed);
        let winning_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *winner.transaction)
            .await
            .unwrap();
        let loser = tokio::spawn(async move {
            let (recovery, decision) = PostgresRecovery::<Note<2>>::begin(&loser_pool)
                .await
                .unwrap();
            recovery.finish().await.unwrap();
            decision
        });
        timeout(Duration::from_secs(10), async {
            loop {
                let blocking: Vec<i32> = sqlx::query_scalar("SELECT pg_blocking_pids($1)")
                    .bind(losing_pid)
                    .fetch_one(&pool)
                    .await
                    .unwrap();
                if blocking == vec![winning_pid] {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("independent startup must actually contend on the winner's registry lock");
        let registry_sql = "SELECT payload FROM events
                            WHERE aggregate_type = 'SchemaRegistry' ORDER BY sequence";
        let during: Vec<Value> = sqlx::query_scalar(registry_sql)
            .fetch_all(&pool)
            .await
            .unwrap();
        assert_eq!(
            during,
            vec![json!({"VersionUpdated": {"name": "NativeNote", "version": 1}})]
        );
        let snapshots: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM snapshots")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(snapshots, 1);
        winner.finish().await.unwrap();
        let loser_decision = timeout(Duration::from_secs(10), loser)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(loser_decision, SchemaReconciliation::Unchanged);
        let recorded: Vec<Value> = sqlx::query_scalar(registry_sql)
            .fetch_all(&pool)
            .await
            .unwrap();
        assert_eq!(
            recorded,
            vec![
                json!({"VersionUpdated": {"name": "NativeNote", "version": 1}}),
                json!({"VersionUpdated": {"name": "NativeNote", "version": 2}}),
            ]
        );
        let after: Vec<(i64, Value)> = sqlx::query_as(history_sql).fetch_all(&pool).await.unwrap();
        assert_eq!(after, before);
        let snapshots: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM snapshots")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(snapshots, 0);
    }

    fn mode_error<Success>(result: Result<Success, PersistenceError>) -> RegistryStorageModeError {
        let Err(PersistenceError::UnknownError(source)) = result else {
            panic!("expected an explicit registry storage-mode error");
        };
        *source.downcast::<RegistryStorageModeError>().unwrap()
    }

    #[sqlx::test(migrations = false)]
    async fn registry_repository_enforces_event_only_storage(pool: PgPool) {
        let mut transaction = pool.begin().await.unwrap();
        let official = PostgresEventRepository { pool: pool.clone() };
        {
            let repository = RegistryRepository {
                transaction: Mutex::new((&mut transaction, None)),
                repository: &official,
                schema: "public",
            };
            assert!(matches!(
                mode_error(
                    repository
                        .get_snapshot::<RegisteredSchemaView>(SCHEMA_REGISTRY_ID)
                        .await
                ),
                RegistryStorageModeError::Snapshot
            ));
            assert!(matches!(
                mode_error(
                    repository
                        .persist::<RegisteredSchemaView>(
                            &[],
                            Some((SCHEMA_REGISTRY_ID.to_string(), json!({}), 1)),
                        )
                        .await
                ),
                RegistryStorageModeError::Snapshot
            ));
            assert!(matches!(
                mode_error(
                    repository
                        .stream_events::<RegisteredSchemaView>(SCHEMA_REGISTRY_ID)
                        .await
                ),
                RegistryStorageModeError::Streaming
            ));
            assert!(matches!(
                mode_error(repository.stream_all_events::<RegisteredSchemaView>().await),
                RegistryStorageModeError::Streaming
            ));
            repository
                .persist::<RegisteredSchemaView>(&[], None)
                .await
                .unwrap();
        }
        transaction.rollback().await.unwrap();
    }
}
