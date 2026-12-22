//! Worker execution through the native PostgreSQL runtime.

#[cfg(test)]
mod tests {
    use serde::{Deserialize, Serialize};
    use sqlx::PgPool;
    use sqlx::postgres::PgPoolOptions;
    use std::{
        cell::Cell,
        future::ready,
        sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        },
        time::{Duration, UNIX_EPOCH},
    };
    use tokio::{
        sync::{Notify, mpsc},
        time::timeout,
    };

    use event_sorcery::{
        Clock, DeadReason, Job, JobClaimResult, JobContext, JobFailure, JobId, JobOutcome,
        JobRuntime, JobRuntimeError, JobSettlementResult, JobStatus, JobWorkerConfig, Never,
        PersistenceBackend, build_supervised_worker,
    };
    use postgr_es::PostgresBackend;

    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize, thiserror::Error)]
    #[error("probe channel closed")]
    struct ChannelClosed;

    #[derive(Clone, Debug, PartialEq, Deserialize, Serialize)]
    struct WorkerProbe {
        value: Cell<u32>,
    }

    impl Job for WorkerProbe {
        type Input = mpsc::UnboundedSender<(JobId, u32)>;
        type Output = Cell<u32>;
        type Error = ChannelClosed;

        const KIND: &'static str = "postgres-worker-probe";

        type Id = Never;

        fn check(
            &self,
            _: &JobContext,
            _: &Self::Input,
        ) -> impl Future<Output = Result<JobStatus<Self::Output>, JobFailure<Self::Error>>> + Send
        {
            ready(Ok(JobStatus::NotStarted))
        }

        fn perform(
            &self,
            context: &JobContext,
            input: &Self::Input,
        ) -> impl Future<Output = Result<JobOutcome<Self::Output>, JobFailure<Self::Error>>> + Send
        {
            let value = self.value.get();
            ready(match input.send((context.job_id(), value)) {
                Ok(()) => Ok(JobOutcome::Done(Cell::new(value))),
                Err(_) => Err(JobFailure::Terminal(ChannelClosed)),
            })
        }
    }

    #[sqlx::test(migrations = false)]
    async fn native_worker_executes_and_durably_acknowledges_a_job(pool: PgPool) {
        let backend = PostgresBackend { pool: pool.clone() };
        backend.bootstrap_persistence().await.unwrap();
        let runtime = JobRuntime::build(backend).await.unwrap();
        let job_id = runtime
            .enqueue(WorkerProbe {
                value: Cell::new(7),
            })
            .await
            .unwrap();

        let job_key = job_id.to_string();
        let (sender, mut received) = mpsc::unbounded_channel::<(JobId, u32)>();

        let monitor = build_supervised_worker!(
            runtime,
            JobWorkerConfig::default(),
            Clock::system(),
            { WorkerProbe => sender }
        );

        let stop_after_acknowledgement = async {
            loop {
                let status: String = sqlx::query_scalar(
                    "SELECT status FROM job_queue_projection WHERE view_id = $1",
                )
                .bind(&job_key)
                .fetch_one(&pool)
                .await
                .unwrap();

                if status == "done" {
                    return Ok(());
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        };

        timeout(
            Duration::from_secs(5),
            monitor.run_with_signal(stop_after_acknowledgement),
        )
        .await
        .expect("native worker must durably acknowledge the job")
        .unwrap();

        assert_eq!(received.try_recv().unwrap(), (job_id.clone(), 7));
        assert_eq!(
            event_types(&pool, job_id).await.unwrap(),
            ["JobEnqueued", "JobClaimed", "JobSucceeded"]
        );
        let checkpoint: (i64, Option<i64>) = sqlx::query_as(
            "SELECT version, lease_until FROM job_queue_projection WHERE view_id = $1",
        )
        .bind(&job_key)
        .fetch_one(&pool)
        .await
        .unwrap();

        assert_eq!(checkpoint, (3, None));
    }

    #[sqlx::test(migrations = false)]
    async fn restarted_runtime_respects_durable_schedules_and_fences_stale_settlement(
        pool: PgPool,
    ) {
        let backend = PostgresBackend { pool: pool.clone() };
        backend.bootstrap_persistence().await.unwrap();
        let original = JobRuntime::build(backend).await.unwrap();
        let run_at = 1_700_000_000_000_i64;
        let lease_ms = 1_000;
        let job_id = JobId::new();
        original
            .enqueue_job_payload(
                job_id.clone(),
                WorkerProbe::KIND.to_owned(),
                serde_json::json!({"value": 7}),
                run_at,
            )
            .await
            .unwrap();
        let JobClaimResult::Claimed(first) = original
            .claim_job(job_id.clone(), "original", run_at, lease_ms, 10)
            .await
            .unwrap()
        else {
            panic!("expected initial claim");
        };

        let retry_at = run_at + 10_000;
        assert_eq!(
            original
                .retry_job(first.handle, retry_at, "transient".to_owned())
                .await
                .unwrap(),
            JobSettlementResult::Applied
        );
        drop(original);

        let restarted_pool = PgPoolOptions::new()
            .connect_with(pool.connect_options().as_ref().clone())
            .await
            .unwrap();

        let restarted_backend = PostgresBackend {
            pool: restarted_pool,
        };

        let restarted = JobRuntime::build(restarted_backend.clone()).await.unwrap();
        assert_eq!(
            restarted
                .poll_jobs(WorkerProbe::KIND, retry_at - 1, 10)
                .await
                .unwrap(),
            Vec::<String>::new()
        );
        assert_eq!(
            restarted
                .poll_jobs(WorkerProbe::KIND, retry_at, 10)
                .await
                .unwrap(),
            [job_id.to_string()]
        );
        let JobClaimResult::Claimed(retry) = restarted
            .claim_job(job_id.clone(), "retry", retry_at, lease_ms, 10)
            .await
            .unwrap()
        else {
            panic!("expected retry claim");
        };

        assert_eq!(retry.handle.attempt(), 1);
        let defer_until = retry_at + 10_000;
        assert_eq!(
            restarted
                .defer_job(retry.handle, defer_until)
                .await
                .unwrap(),
            JobSettlementResult::Applied
        );
        assert_eq!(
            restarted
                .poll_jobs(WorkerProbe::KIND, defer_until - 1, 10)
                .await
                .unwrap(),
            Vec::<String>::new()
        );
        let JobClaimResult::Claimed(stale) = restarted
            .claim_job(job_id.clone(), "deferred", defer_until, lease_ms, 10)
            .await
            .unwrap()
        else {
            panic!("expected deferred claim");
        };

        assert_eq!(stale.handle.attempt(), 1);

        let reclaimer = JobRuntime::build(restarted_backend.clone()).await.unwrap();
        assert_eq!(
            reclaimer
                .poll_jobs(WorkerProbe::KIND, defer_until + lease_ms, 10)
                .await
                .unwrap(),
            Vec::<String>::new()
        );
        let reclaim_at = defer_until + lease_ms + 1;
        let JobClaimResult::Claimed(current) = reclaimer
            .claim_job(job_id.clone(), "reclaimer", reclaim_at, lease_ms, 10)
            .await
            .unwrap()
        else {
            panic!("expected expired claim to be reclaimed");
        };

        assert_eq!(current.handle.attempt(), 1);
        assert_eq!(
            restarted.acknowledge_job(stale.handle).await.unwrap(),
            JobSettlementResult::Fenced
        );
        assert_eq!(
            reclaimer.acknowledge_job(current.handle).await.unwrap(),
            JobSettlementResult::Applied
        );

        let completed = JobRuntime::build(restarted_backend).await.unwrap();
        assert_eq!(
            completed
                .poll_jobs(WorkerProbe::KIND, reclaim_at + lease_ms + 1, 10)
                .await
                .unwrap(),
            Vec::<String>::new()
        );
        assert_eq!(
            event_types(&pool, job_id).await.unwrap(),
            [
                "JobEnqueued",
                "JobClaimed",
                "JobRetryScheduled",
                "JobClaimed",
                "JobRescheduled",
                "JobClaimed",
                "JobClaimed",
                "JobSucceeded"
            ]
        );
    }

    #[sqlx::test(migrations = false)]
    async fn cancelled_acknowledgement_leaves_the_job_reclaimable(pool: PgPool) {
        let writer_pool = PgPoolOptions::new()
            .max_connections(1)
            .connect_with(pool.connect_options().as_ref().clone())
            .await
            .unwrap();

        let backend = PostgresBackend {
            pool: writer_pool.clone(),
        };

        backend.bootstrap_persistence().await.unwrap();
        let runtime = JobRuntime::build(backend.clone()).await.unwrap();
        let job_id = JobId::new();
        let run_at = 1_700_000_000_000_i64;
        let lease_ms = 1_000;
        runtime
            .enqueue_job_payload(
                job_id.clone(),
                WorkerProbe::KIND.to_owned(),
                serde_json::json!({"value": 7}),
                run_at,
            )
            .await
            .unwrap();
        let JobClaimResult::Claimed(claim) = runtime
            .claim_job(job_id.clone(), "interrupted", run_at, lease_ms, 10)
            .await
            .unwrap()
        else {
            panic!("expected initial claim");
        };

        let canonical_before = event_types(&pool, job_id.clone()).await.unwrap();
        assert_eq!(canonical_before, ["JobEnqueued", "JobClaimed"]);
        let writer_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&writer_pool)
            .await
            .unwrap();

        let mut blocker = pool.begin().await.unwrap();
        let blocker_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *blocker)
            .await
            .unwrap();

        install_success_blocker(&pool).await.unwrap();
        sqlx::query("SELECT pg_advisory_xact_lock(782341, 11)")
            .execute(&mut *blocker)
            .await
            .unwrap();
        let mut pending = tokio::spawn(async move { runtime.acknowledge_job(claim.handle).await });
        tokio::select! {
            blocked = timeout(
                Duration::from_secs(5),
                Box::pin(wait_for_success_block(&pool, writer_pid, blocker_pid)),
            ) => {
                blocked.expect("settlement must reach its success-event insert").unwrap();
            },
            result = &mut pending => {
                panic!("settlement returned before hitting the trigger: {result:?}");
            }
        }
        pending.abort();
        assert!(matches!(pending.await, Err(error) if error.is_cancelled()));
        blocker.rollback().await.unwrap();

        let job_key = job_id.to_string();
        let stored: (i64, String, i64) = timeout(
            Duration::from_secs(5),
            sqlx::query_as(
                "SELECT version, status, lease_until FROM job_queue_projection WHERE view_id = $1",
            )
            .bind(&job_key)
            .fetch_one(&writer_pool),
        )
        .await
        .unwrap()
        .unwrap();

        assert_eq!(stored, (2, "claimed".to_owned(), run_at + lease_ms));
        assert_eq!(
            event_types(&pool, job_id.clone()).await.unwrap(),
            canonical_before
        );

        let restarted = JobRuntime::build(backend).await.unwrap();
        let JobClaimResult::Claimed(reclaimed) = restarted
            .claim_job(
                job_id.clone(),
                "recovered",
                run_at + lease_ms + 1,
                lease_ms,
                10,
            )
            .await
            .unwrap()
        else {
            panic!("expected the interrupted job to be reclaimed after lease expiry");
        };

        assert_eq!(reclaimed.handle.attempt(), 0);
        assert!(!reclaimed.handle.is_first_execution());
        assert_eq!(
            restarted
                .dead_letter_job(
                    reclaimed.handle,
                    DeadReason::Rejected,
                    "terminal".to_owned()
                )
                .await
                .unwrap(),
            JobSettlementResult::Applied
        );
        assert_eq!(
            event_types(&pool, job_id).await.unwrap(),
            ["JobEnqueued", "JobClaimed", "JobClaimed", "JobDead"]
        );
    }

    #[sqlx::test(migrations = false)]
    async fn dropped_worker_cancels_renewal_waiting_behind_acknowledgement(pool: PgPool) {
        let writer_pool = PgPoolOptions::new()
            .max_connections(1)
            .connect_with(pool.connect_options().as_ref().clone())
            .await
            .unwrap();

        let backend = PostgresBackend {
            pool: writer_pool.clone(),
        };

        backend.bootstrap_persistence().await.unwrap();
        let runtime = JobRuntime::build(backend).await.unwrap();
        let run_at = 1_700_000_000_000_i64;
        let initial = UNIX_EPOCH + Duration::from_millis(u64::try_from(run_at).unwrap());
        let lease_ms = 30_000;
        let job_id = JobId::new();
        runtime
            .enqueue_job_payload(
                job_id.clone(),
                WorkerProbe::KIND.to_owned(),
                serde_json::json!({"value": 7}),
                run_at,
            )
            .await
            .unwrap();
        install_success_blocker(&pool).await.unwrap();
        let writer_pid = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&writer_pool)
            .await
            .unwrap();

        let mut blocker = pool.begin().await.unwrap();
        let blocker_pid = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *blocker)
            .await
            .unwrap();

        sqlx::query("SELECT pg_advisory_xact_lock(782341, 11)")
            .execute(&mut *blocker)
            .await
            .unwrap();

        let advance_clock = Arc::new(AtomicBool::new(false));
        let renewal_started = Arc::new(Notify::new());
        let clock = Clock::from_fn({
            let advance_clock = Arc::clone(&advance_clock);
            let renewal_started = Arc::clone(&renewal_started);
            move || {
                if advance_clock.load(Ordering::Relaxed) {
                    renewal_started.notify_one();
                    (initial + Duration::from_secs(1)).into()
                } else {
                    initial.into()
                }
            }
        });

        let (sender, mut received) = mpsc::unbounded_channel::<(JobId, u32)>();
        let config = JobWorkerConfig {
            max_concurrency: 1,
            lease_duration: Duration::from_millis(u64::try_from(lease_ms).unwrap()),
            renew_interval: Duration::from_millis(25),
            ..JobWorkerConfig::default()
        };

        let monitor = build_supervised_worker!(runtime, config, clock, { WorkerProbe => sender });
        let mut worker = Box::pin(monitor.run());
        tokio::select! {
            blocked = timeout(
                Duration::from_secs(5),
                Box::pin(wait_for_success_block(&pool, writer_pid, blocker_pid)),
            ) => {
                blocked.expect("worker must reach its success-event insert").unwrap();
            },
            result = &mut worker => panic!("worker exited before acknowledgement blocked: {result:?}"),
        }
        assert_eq!(received.try_recv().unwrap(), (job_id.clone(), 7));
        // Only the spawned renewer is polled now. The only writer connection is
        // still occupied by acknowledgement, so the renewal cannot send SQL.
        advance_clock.store(true, Ordering::Relaxed);
        timeout(Duration::from_secs(5), renewal_started.notified())
            .await
            .expect("the renewer must attempt to extend the lease during acknowledgement");
        drop(worker);
        blocker.rollback().await.unwrap();

        let lease_until: i64 =
            sqlx::query_scalar("SELECT lease_until FROM job_queue_projection WHERE view_id = $1")
                .bind(job_id.to_string())
                .fetch_one(&writer_pool)
                .await
                .unwrap();

        assert_eq!(
            lease_until,
            run_at + lease_ms,
            "cancelled renewal extended the lease"
        );
        assert_eq!(
            event_types(&pool, job_id).await.unwrap(),
            ["JobEnqueued", "JobClaimed"]
        );
    }

    #[sqlx::test(migrations = false)]
    async fn cancelling_the_queue_update_cannot_commit_only_the_settlement_event(pool: PgPool) {
        let writer_pool = PgPoolOptions::new()
            .max_connections(1)
            .connect_with(pool.connect_options().as_ref().clone())
            .await
            .unwrap();

        let backend = PostgresBackend {
            pool: writer_pool.clone(),
        };

        backend.bootstrap_persistence().await.unwrap();
        let runtime = JobRuntime::build(backend.clone()).await.unwrap();
        let observer = JobRuntime::build(backend).await.unwrap();
        let run_at = 1_700_000_000_000_i64;
        let lease_ms = 1_000;
        let job_id = JobId::new();
        let job_key = job_id.to_string();
        runtime
            .enqueue_job_payload(
                job_id.clone(),
                WorkerProbe::KIND.to_owned(),
                serde_json::json!({"value": 7}),
                run_at,
            )
            .await
            .unwrap();
        let JobClaimResult::Claimed(claim) = runtime
            .claim_job(job_id.clone(), "interrupted", run_at, lease_ms, 10)
            .await
            .unwrap()
        else {
            panic!("expected initial claim");
        };

        sqlx::raw_sql(
            "CREATE FUNCTION hold_settled_queue_row() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN
             PERFORM pg_advisory_xact_lock(782341, 11);
             RETURN NEW;
         END;
         $$;
         CREATE TRIGGER hold_settled_queue_row AFTER UPDATE ON job_queue_projection FOR EACH ROW
         WHEN (OLD.version = 2 AND NEW.version = 3) EXECUTE FUNCTION hold_settled_queue_row();",
        )
        .execute(&pool)
        .await
        .unwrap();
        let writer_pid = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&writer_pool)
            .await
            .unwrap();

        let mut blocker = pool.begin().await.unwrap();
        let blocker_pid = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *blocker)
            .await
            .unwrap();

        sqlx::query("SELECT pg_advisory_xact_lock(782341, 11)")
            .execute(&mut *blocker)
            .await
            .unwrap();
        let mut pending = tokio::spawn(async move { runtime.acknowledge_job(claim.handle).await });
        tokio::select! {
            blocked = timeout(
                Duration::from_secs(5),
                Box::pin(wait_for_success_block(&pool, writer_pid, blocker_pid)),
            ) => {
                blocked.expect("settlement must reach the queue update").unwrap();
            },
            result = &mut pending => panic!("settlement returned before blocking: {result:?}"),
        }
        let events_while_blocked = event_types(&pool, job_id.clone()).await.unwrap();
        pending.abort();
        assert!(matches!(pending.await, Err(error) if error.is_cancelled()));
        blocker.rollback().await.unwrap();

        assert_eq!(events_while_blocked, ["JobEnqueued", "JobClaimed"]);
        let stored: (i64, String, i64) = sqlx::query_as(
            "SELECT version, status, lease_until FROM job_queue_projection WHERE view_id = $1",
        )
        .bind(&job_key)
        .fetch_one(&writer_pool)
        .await
        .unwrap();

        assert_eq!(stored, (2, "claimed".to_owned(), run_at + lease_ms));
        assert_eq!(
            event_types(&pool, job_id.clone()).await.unwrap(),
            events_while_blocked
        );

        sqlx::query("DROP TRIGGER hold_settled_queue_row ON job_queue_projection")
            .execute(&pool)
            .await
            .unwrap();
        let expired_at = run_at + lease_ms + 1;
        assert_eq!(
            observer
                .poll_jobs(WorkerProbe::KIND, expired_at, 10)
                .await
                .unwrap(),
            [job_key]
        );
        let JobClaimResult::Claimed(_) = observer
            .claim_job(job_id, "recovered", expired_at, lease_ms, 10)
            .await
            .unwrap()
        else {
            panic!("an already-running runtime must be able to reclaim the rolled-back settlement");
        };
    }

    #[sqlx::test(migrations = false)]
    async fn settlement_append_serialization_failure_does_not_fence_a_live_claim(pool: PgPool) {
        let backend = PostgresBackend { pool: pool.clone() };
        backend.bootstrap_persistence().await.unwrap();
        let runtime = JobRuntime::build(backend).await.unwrap();
        let run_at = 1_700_000_000_000_i64;
        let job_id = JobId::new();
        runtime
            .enqueue_job_payload(
                job_id.clone(),
                WorkerProbe::KIND.to_owned(),
                serde_json::json!({"value": 7}),
                run_at,
            )
            .await
            .unwrap();
        let JobClaimResult::Claimed(claim) = runtime
            .claim_job(job_id.clone(), "settling", run_at, 1_000, 10)
            .await
            .unwrap()
        else {
            panic!("expected an active claim");
        };

        sqlx::raw_sql(
            "CREATE FUNCTION reject_settlement_append() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN
             RAISE EXCEPTION 'serialization failure at settlement append' USING ERRCODE = '40001';
         END;
         $$;
         CREATE TRIGGER reject_settlement_append BEFORE INSERT ON events FOR EACH ROW
         WHEN (NEW.aggregate_type = 'job' AND NEW.event_type = 'JobSucceeded')
         EXECUTE FUNCTION reject_settlement_append();",
        )
        .execute(&pool)
        .await
        .unwrap();

        let failure = runtime
            .acknowledge_job(claim.handle.clone())
            .await
            .unwrap_err();

        let JobRuntimeError::Aggregate(source) = failure else {
            panic!("expected a transient aggregate error, got {failure:?}");
        };

        let sql_error = source.downcast_ref::<sqlx::Error>().unwrap();
        assert_eq!(
            sql_error.as_database_error().unwrap().code().as_deref(),
            Some("40001")
        );
        assert_eq!(
            event_types(&pool, job_id).await.unwrap(),
            ["JobEnqueued", "JobClaimed"]
        );

        sqlx::query("DROP TRIGGER reject_settlement_append ON events")
            .execute(&pool)
            .await
            .unwrap();
        assert_eq!(
            runtime.acknowledge_job(claim.handle).await.unwrap(),
            JobSettlementResult::Applied
        );
    }

    #[sqlx::test(migrations = false)]
    async fn settlement_feed_fence_abort_preserves_the_database_error(pool: PgPool) {
        let backend = PostgresBackend { pool: pool.clone() };
        backend.bootstrap_persistence().await.unwrap();
        let runtime = JobRuntime::build(backend).await.unwrap();
        let run_at = 1_700_000_000_000_i64;
        let job_id = JobId::new();
        runtime
            .enqueue_job_payload(
                job_id.clone(),
                WorkerProbe::KIND.to_owned(),
                serde_json::json!({"value": 7}),
                run_at,
            )
            .await
            .unwrap();
        let JobClaimResult::Claimed(claim) = runtime
            .claim_job(job_id.clone(), "settling", run_at, 1_000, 10)
            .await
            .unwrap()
        else {
            panic!("expected an active claim");
        };

        // A marked store must use the protected lock, even before activation.
        sqlx::query("INSERT INTO public.committed_feed_lifecycle DEFAULT VALUES")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query(
            "CREATE OR REPLACE FUNCTION public.lock_committed_feed() RETURNS uuid
         LANGUAGE plpgsql AS $$
         BEGIN
             RAISE EXCEPTION 'fixture feed fence abort' USING ERRCODE = '40001';
         END;
         $$",
        )
        .execute(&pool)
        .await
        .unwrap();

        let outcome = runtime.acknowledge_job(claim.handle).await;
        let Err(JobRuntimeError::Aggregate(source)) = outcome else {
            panic!("expected the original transaction error, got {outcome:?}");
        };

        let error = source
            .downcast_ref::<sqlx::Error>()
            .unwrap()
            .as_database_error()
            .unwrap();

        assert_eq!(error.code().as_deref(), Some("40001"));
        assert_eq!(error.message(), "fixture feed fence abort");
        assert_eq!(
            event_types(&pool, job_id).await.unwrap(),
            ["JobEnqueued", "JobClaimed"]
        );
    }

    #[sqlx::test(migrations = false)]
    async fn settlement_rejects_a_missing_checkpoint_before_appending(pool: PgPool) {
        let backend = PostgresBackend { pool: pool.clone() };
        backend.bootstrap_persistence().await.unwrap();
        let runtime = JobRuntime::build(backend).await.unwrap();
        let job_id = JobId::new();
        runtime
            .enqueue_job_payload(
                job_id.clone(),
                WorkerProbe::KIND.to_owned(),
                serde_json::json!({"value": 7}),
                1,
            )
            .await
            .unwrap();
        let JobClaimResult::Claimed(claim) = runtime
            .claim_job(job_id.clone(), "worker", 1, 30_000, 10)
            .await
            .unwrap()
        else {
            panic!("expected a live claim");
        };

        sqlx::query("DELETE FROM job_queue_projection WHERE view_id = $1")
            .bind(job_id.to_string())
            .execute(&pool)
            .await
            .unwrap();
        sqlx::raw_sql(
            "CREATE FUNCTION reject_premature_outcome() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN
             RAISE EXCEPTION 'attempted outcome append' USING ERRCODE = '40001';
         END;
         $$;
         CREATE TRIGGER reject_premature_outcome BEFORE INSERT ON events FOR EACH ROW
         WHEN (NEW.aggregate_type = 'job' AND NEW.event_type = 'JobSucceeded')
         EXECUTE FUNCTION reject_premature_outcome();",
        )
        .execute(&pool)
        .await
        .unwrap();

        let error = runtime.acknowledge_job(claim.handle).await.unwrap_err();
        assert!(
            matches!(error, JobRuntimeError::SettlementRefused { .. }),
            "{error:?}"
        );
        assert_eq!(
            event_types(&pool, job_id).await.unwrap(),
            ["JobEnqueued", "JobClaimed"]
        );
    }

    #[sqlx::test(migrations = false)]
    async fn permanent_checkpoint_rejection_releases_the_worker_slot(pool: PgPool) {
        verify_settlement_failure_releases_slot(pool, SettlementFailure::Permanent)
            .await
            .unwrap();
    }

    #[sqlx::test(migrations = false)]
    async fn repeated_transaction_aborts_release_the_worker_slot(pool: PgPool) {
        verify_settlement_failure_releases_slot(pool, SettlementFailure::TransactionAbort)
            .await
            .unwrap();
    }

    enum SettlementFailure {
        Permanent,
        TransactionAbort,
    }

    async fn verify_settlement_failure_releases_slot(
        pool: PgPool,
        failure: SettlementFailure,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let backend = PostgresBackend { pool: pool.clone() };
        backend.bootstrap_persistence().await?;
        let runtime = JobRuntime::build(backend).await?;
        let rejected = JobId::new();
        let next = JobId::new();
        let deadline = match failure {
            SettlementFailure::Permanent => {
                sqlx::query(sqlx::AssertSqlSafe(format!(
                    "ALTER TABLE job_queue_projection ADD CONSTRAINT reject_first_success
                 CHECK (status != 'done' OR view_id != '{rejected}')"
                )))
                .execute(&pool)
                .await?;
                Duration::from_secs(3)
            }
            SettlementFailure::TransactionAbort => {
                sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
                "CREATE FUNCTION abort_first_settlement() RETURNS trigger LANGUAGE plpgsql AS $$
                 BEGIN
                     RAISE EXCEPTION 'retryable settlement abort' USING ERRCODE = '40001';
                 END;
                 $$;
                 CREATE TRIGGER abort_first_settlement BEFORE INSERT ON events FOR EACH ROW
                 WHEN (NEW.aggregate_type = 'job' AND NEW.aggregate_id = '{rejected}'
                       AND NEW.event_type = 'JobSucceeded')
                 EXECUTE FUNCTION abort_first_settlement();"
            )))
                .execute(&pool)
                .await?;
                Duration::from_secs(3)
            }
        };

        for (job_id, run_at) in [(rejected.clone(), 1), (next.clone(), 2)] {
            runtime
                .enqueue_job_payload(
                    job_id,
                    WorkerProbe::KIND.to_owned(),
                    serde_json::json!({"value": 7}),
                    run_at,
                )
                .await?;
        }
        let (sender, mut received) = mpsc::unbounded_channel::<(JobId, u32)>();
        let config = JobWorkerConfig {
            max_concurrency: 1,
            settlement_timeout: Duration::from_millis(250),
            ..JobWorkerConfig::default()
        };

        let monitor =
            build_supervised_worker!(runtime, config, Clock::system(), { WorkerProbe => sender });

        let completed_bodies = async {
            assert_eq!(received.recv().await, Some((rejected.clone(), 7)));
            assert_eq!(received.recv().await, Some((next, 7)));
            Ok(())
        };

        timeout(
            deadline,
            Box::pin(monitor.run_with_signal(completed_bodies)),
        )
        .await??;
        assert_eq!(
            event_types(&pool, rejected).await?,
            ["JobEnqueued", "JobClaimed"]
        );
        Ok(())
    }

    async fn install_success_blocker(pool: &PgPool) -> Result<(), sqlx::Error> {
        // The AFTER INSERT trigger holds the settlement after the success event was inserted.
        sqlx::raw_sql(
            "CREATE FUNCTION hold_job_success() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN
             PERFORM pg_advisory_xact_lock(782341, 11);
             RETURN NEW;
         END;
         $$;
         CREATE TRIGGER hold_job_success AFTER INSERT ON events FOR EACH ROW
         WHEN (NEW.aggregate_type = 'job' AND NEW.event_type = 'JobSucceeded')
         EXECUTE FUNCTION hold_job_success();",
        )
        .execute(pool)
        .await?;
        Ok(())
    }

    async fn wait_for_success_block(
        pool: &PgPool,
        writer_pid: i32,
        blocker_pid: i32,
    ) -> Result<(), sqlx::Error> {
        loop {
            let waiting: bool = sqlx::query_scalar("SELECT $2 = ANY(pg_blocking_pids($1))")
                .bind(writer_pid)
                .bind(blocker_pid)
                .fetch_one(pool)
                .await?;

            if waiting {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    async fn event_types(pool: &PgPool, job_id: JobId) -> Result<Vec<String>, sqlx::Error> {
        sqlx::query_scalar(
            "SELECT event_type FROM events WHERE aggregate_type = 'job' AND aggregate_id = $1
         ORDER BY sequence",
        )
        .bind(job_id.to_string())
        .fetch_all(pool)
        .await
    }
}
