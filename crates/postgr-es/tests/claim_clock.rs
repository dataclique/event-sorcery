//! Claim-time lease calculation through the native PostgreSQL worker.

#[cfg(test)]
mod tests {
    use serde::{Deserialize, Serialize};
    use sqlx::{PgPool, postgres::PgPoolOptions};
    use std::{
        future::ready,
        sync::atomic::{AtomicU64, Ordering},
        time::{Duration, UNIX_EPOCH},
    };
    use tokio::{sync::mpsc, time::timeout};

    use event_sorcery::{
        Clock, Job, JobContext, JobFailure, JobId, JobOutcome, JobRuntime, JobStatus,
        JobWorkerConfig, Never, PersistenceBackend, build_supervised_worker,
    };
    use postgr_es::PostgresBackend;

    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize, thiserror::Error)]
    #[error("probe channel closed")]
    struct ChannelClosed;

    #[derive(Clone, Debug, PartialEq, Deserialize, Serialize)]
    struct ClaimClockProbe;

    impl Job for ClaimClockProbe {
        type Input = mpsc::UnboundedSender<JobId>;
        type Output = ();
        type Error = ChannelClosed;

        const KIND: &'static str = "claim-clock-probe";

        type Id = Never;

        fn check(
            &self,
            _: &JobContext,
            _input: &Self::Input,
        ) -> impl Future<Output = Result<JobStatus<Self::Output>, JobFailure<Self::Error>>> + Send
        {
            std::future::ready(Ok(JobStatus::NotStarted))
        }

        fn perform(
            &self,
            context: &JobContext,
            input: &Self::Input,
        ) -> impl Future<Output = Result<JobOutcome<Self::Output>, JobFailure<Self::Error>>> + Send
        {
            ready(
                input
                    .send(context.job_id())
                    .map(|()| JobOutcome::Done(()))
                    .map_err(|_| JobFailure::Terminal(ChannelClosed)),
            )
        }
    }

    #[sqlx::test(migrations = false)]
    async fn native_claim_samples_its_clock_after_waiting_for_the_job_row(pool: PgPool) {
        verify_claim_clock(pool, ClaimDelay::BeforePlanning)
            .await
            .unwrap();
    }

    #[sqlx::test(migrations = false)]
    async fn native_worker_skips_a_claim_that_expires_during_commit(pool: PgPool) {
        verify_claim_clock(pool, ClaimDelay::DuringCommit)
            .await
            .unwrap();
    }

    enum ClaimDelay {
        BeforePlanning,
        DuringCommit,
    }

    async fn verify_claim_clock(
        pool: PgPool,
        delay: ClaimDelay,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        use ClaimDelay::{BeforePlanning, DuringCommit};

        let writer_pool = PgPoolOptions::new()
            .max_connections(1)
            .connect_with(pool.connect_options().as_ref().clone())
            .await?;

        let backend = PostgresBackend {
            pool: writer_pool.clone(),
        };

        backend.bootstrap_persistence().await?;
        let runtime = JobRuntime::build(backend).await?;
        let job_id = JobId::new();
        let job_key = job_id.to_string();
        let start_ms = 1_700_000_000_000_i64;
        let waited_ms = 60_000_u64;
        let lease_ms = 30_000_i64;
        runtime
            .enqueue_job_payload(
                job_id.clone(),
                ClaimClockProbe::KIND.to_owned(),
                serde_json::Value::Null,
                start_ms - 1,
            )
            .await?;
        let sentinel = match delay {
            BeforePlanning => job_id,
            DuringCommit => {
                let sentinel = JobId::new();
                runtime
                    .enqueue_job_payload(
                        sentinel.clone(),
                        ClaimClockProbe::KIND.to_owned(),
                        serde_json::Value::Null,
                        start_ms,
                    )
                    .await?;
                sqlx::raw_sql(
                "CREATE FUNCTION block_first_claim_commit() RETURNS trigger LANGUAGE plpgsql AS $$
                 BEGIN
                     PERFORM pg_advisory_xact_lock(782341, 12);
                     RETURN NEW;
                 END;
                 $$;
                 CREATE CONSTRAINT TRIGGER block_first_claim_commit
                 AFTER UPDATE ON job_queue_projection DEFERRABLE INITIALLY DEFERRED
                 FOR EACH ROW WHEN (OLD.version = 1 AND NEW.version = 2)
                 EXECUTE FUNCTION block_first_claim_commit();",
            )
            .execute(&pool)
            .await?;
                sentinel
            }
        };

        let writer_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&writer_pool)
            .await?;

        let mut blocker = pool.begin().await?;
        let blocker_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *blocker)
            .await?;

        match delay {
            BeforePlanning => {
                sqlx::query(
                    "SELECT version FROM job_queue_projection WHERE view_id = $1 FOR UPDATE",
                )
                .bind(&job_key)
                .fetch_one(&mut *blocker)
                .await?;
            }
            DuringCommit => {
                sqlx::query("SELECT pg_advisory_xact_lock(782341, 12)")
                    .execute(&mut *blocker)
                    .await?;
            }
        }

        let elapsed_ms = std::sync::Arc::new(AtomicU64::new(0));
        let start = UNIX_EPOCH + Duration::from_millis(u64::try_from(start_ms)?);
        let observed = elapsed_ms.clone();
        let clock = Clock::from_fn(move || {
            (start + Duration::from_millis(observed.load(Ordering::Relaxed))).into()
        });

        let (sender, mut received) = mpsc::unbounded_channel::<JobId>();
        let config = JobWorkerConfig {
            lease_duration: Duration::from_millis(u64::try_from(lease_ms)?),
            max_concurrency: 1,
            ..JobWorkerConfig::default()
        };

        let monitor =
            build_supervised_worker!(runtime, config, clock, { ClaimClockProbe => sender });

        let mut worker = Box::pin(monitor.run());
        let wait_for_blocker = async {
            loop {
                let waiting: bool = sqlx::query_scalar("SELECT $2 = ANY(pg_blocking_pids($1))")
                    .bind(writer_pid)
                    .bind(blocker_pid)
                    .fetch_one(&pool)
                    .await?;

                if waiting {
                    return Ok::<(), sqlx::Error>(());
                }

                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        };

        timeout(Duration::from_secs(5), async {
            tokio::select! {
                result = &mut worker => {
                    panic!("worker exited before its claim reached the blocker: {result:?}")
                }
                result = wait_for_blocker => result,
            }
        })
        .await??;

        if matches!(delay, DuringCommit) {
            let statement: String =
                sqlx::query_scalar("SELECT query FROM pg_stat_activity WHERE pid = $1")
                    .bind(writer_pid)
                    .fetch_one(&pool)
                    .await?;

            assert_eq!(statement, "COMMIT");
        }

        elapsed_ms.store(waited_ms, Ordering::Relaxed);
        blocker.rollback().await?;

        timeout(Duration::from_secs(5), async {
            tokio::select! {
                result = &mut worker => {
                    panic!("worker exited before executing the claimed job: {result:?}")
                }
                seen = received.recv() => assert_eq!(seen, Some(sentinel)),
            }
        })
        .await?;

        drop(worker);

        let audit_deadline: i64 = sqlx::query_scalar(
            "SELECT (payload #>> '{Claimed,lease_until}')::bigint FROM events
         WHERE aggregate_type = 'job' AND aggregate_id = $1 AND event_type = 'JobClaimed'",
        )
        .bind(&job_key)
        .fetch_one(&pool)
        .await?;

        let expected_deadline = match delay {
            BeforePlanning => start_ms + i64::try_from(waited_ms)? + lease_ms,
            DuringCommit => start_ms + lease_ms,
        };

        assert_eq!(audit_deadline, expected_deadline);
        if matches!(delay, DuringCommit) {
            let checkpoint: (i64, i64) = sqlx::query_as(
                "SELECT version, lease_until FROM job_queue_projection WHERE view_id = $1",
            )
            .bind(&job_key)
            .fetch_one(&pool)
            .await?;

            assert_eq!(checkpoint, (2, expected_deadline));
        }
        Ok(())
    }
}
