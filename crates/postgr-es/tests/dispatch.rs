//! PostgreSQL worker recovery of an indeterminate dispatched job.

#[cfg(test)]
mod tests {
    use serde::{Deserialize, Serialize};
    use sqlx::PgPool;
    use std::{
        future::{pending, ready},
        sync::{
            Arc, OnceLock,
            atomic::{AtomicUsize, Ordering},
        },
        time::{Duration, SystemTime},
    };
    use tokio::{sync::Notify, time::timeout};

    use event_sorcery::{
        Clock, CompactionPolicy, DispatchEvent, DispatchOutcome, DispatchRefused, DispatchReplay,
        DispatchedJob, Effect, EventSourced, Job, JobContext, JobFailure, JobId, JobInput,
        JobOutcome, JobRuntime, JobStatus, JobWorkerConfig, Label, Nil, PersistenceBackend,
        StoreBuilder, build_supervised_worker, fx, jobs,
    };
    use postgr_es::PostgresBackend;

    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    struct SubmitRequest {
        origin: u64,
    }

    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize, thiserror::Error)]
    #[error("request rejected")]
    struct Rejected;

    #[derive(Default, Debug, Clone, Serialize, Deserialize)]
    struct Request {
        submission: DispatchedJob<SubmitRequest>,
    }

    #[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
    enum RequestEvent {
        Dispatch(DispatchEvent<SubmitRequest>),
    }

    impl From<DispatchEvent<SubmitRequest>> for RequestEvent {
        fn from(event: DispatchEvent<SubmitRequest>) -> Self {
            Self::Dispatch(event)
        }
    }

    impl cqrs_es::DomainEvent for RequestEvent {
        fn event_type(&self) -> String {
            "RequestEvent".to_owned()
        }

        fn event_version(&self) -> String {
            "1.0".to_owned()
        }
    }

    #[derive(Debug, Clone)]
    enum RequestCommand {
        Submit(SubmitRequest),
        Settle(DispatchOutcome<SubmitRequest>),
    }

    impl From<DispatchOutcome<SubmitRequest>> for RequestCommand {
        fn from(outcome: DispatchOutcome<SubmitRequest>) -> Self {
            Self::Settle(outcome)
        }
    }

    #[derive(Debug, Clone, Serialize, Deserialize, thiserror::Error)]
    enum RequestError {
        #[error(transparent)]
        Refused(#[from] DispatchRefused),
        #[error("dispatch replay did not match the current state")]
        Replay,
    }

    impl From<DispatchReplay> for RequestError {
        fn from(DispatchReplay: DispatchReplay) -> Self {
            Self::Replay
        }
    }

    #[async_trait::async_trait]
    impl EventSourced for Request {
        type Id = u64;
        type Error = RequestError;
        type Command = RequestCommand;
        type Event = RequestEvent;
        type Materialized = Nil;
        type Jobs = jobs![SubmitRequest];

        const MATERIALIZED_VIEW: Nil = Nil;
        const SCHEMA_VERSION: u64 = 1;
        const SNAPSHOT_SIZE: usize = 10;
        const AGGREGATE_TYPE: &'static str = "Request";
        const COMPACTION_POLICY: CompactionPolicy = CompactionPolicy::Retain;

        fn originate(event: &RequestEvent) -> Option<Self> {
            let RequestEvent::Dispatch(event) = event;
            let submission = DispatchedJob::originate(event).ok()?;
            Some(Self { submission })
        }

        fn evolve(entity: &Self, event: &RequestEvent) -> Result<Option<Self>, RequestError> {
            let RequestEvent::Dispatch(event) = event;
            let submission = entity.submission.evolve(event)?;
            Ok(Some(Self { submission }))
        }

        async fn initialize(command: RequestCommand) -> Result<Effect<Self>, RequestError> {
            match command {
                RequestCommand::Submit(job) => fx(job),
                RequestCommand::Settle(_) => Err(DispatchRefused::OutcomeMismatch.into()),
            }
        }

        async fn transition(&self, command: RequestCommand) -> Result<Effect<Self>, RequestError> {
            match command {
                RequestCommand::Submit(job) => fx(self.submission.dispatch(job)?),
                RequestCommand::Settle(outcome) => fx(self.submission.settle(outcome)?),
            }
        }
    }

    #[derive(Default)]
    struct ExternalProbe {
        accepted_job: OnceLock<JobId>,
        accepted: Notify,
        submissions: AtomicUsize,
        reconciliations: AtomicUsize,
    }

    impl Job for SubmitRequest {
        type Input = Arc<ExternalProbe>;
        type Output = u32;
        type Error = Rejected;
        type Origin = Request;

        const WORKER_NAME: &'static str = "submit-request";
        const KIND: &'static str = "submit-request";

        fn label(&self) -> Label {
            Label::new(<Self as Job>::KIND)
        }

        fn origin_id(&self) -> u64 {
            self.origin
        }

        fn perform(
            &self,
            context: &JobContext,
            input: &Self::Input,
        ) -> impl Future<Output = Result<JobOutcome<u32>, JobFailure<Rejected>>> + Send {
            input.submissions.fetch_add(1, Ordering::Relaxed);
            let accepted = input.accepted_job.set(context.job_id());
            async move {
                if accepted.is_err() {
                    return Err(JobFailure::Terminal(Rejected));
                }
                input.accepted.notify_one();
                pending().await
            }
        }

        fn check(
            &self,
            context: &JobContext,
            input: &Self::Input,
        ) -> impl Future<Output = Result<JobStatus<u32>, JobFailure<Rejected>>> + Send {
            if input.accepted_job.get() != Some(&context.job_id()) {
                return ready(Ok(JobStatus::NotStarted));
            }
            let prior_checks = input.reconciliations.fetch_add(1, Ordering::Relaxed);
            ready(Ok(if prior_checks == 0 {
                JobStatus::Unknown(Duration::from_secs(10))
            } else {
                JobStatus::Completed(42)
            }))
        }
    }

    #[sqlx::test(migrations = false)]
    async fn restarted_dispatch_reconciles_without_resubmitting_and_delivers_verdict(pool: PgPool) {
        let backend = PostgresBackend { pool: pool.clone() };
        backend.bootstrap_persistence().await.unwrap();
        let origin = StoreBuilder::<Request, _>::with_backend(backend.clone())
            .build()
            .await
            .unwrap();

        let origin_id = 7;
        origin
            .send(
                &origin_id,
                RequestCommand::Submit(SubmitRequest { origin: origin_id }),
            )
            .await
            .unwrap();
        let request = origin.load(&origin_id).await.unwrap().unwrap();
        let DispatchedJob::InFlight { job_id } = request.submission else {
            panic!("expected a durable dispatch");
        };

        let job_key = job_id.to_string();
        let external = Arc::new(ExternalProbe::default());
        let original = JobRuntime::build(backend.clone()).await.unwrap();
        // The test drops a worker, not its process. Any surviving renewal must
        // write the same deadline, so it cannot race the replacement's clock.
        let first_claim_at = SystemTime::now();
        let clock_reads = Arc::new(Notify::new());
        let observed_clock = Arc::clone(&clock_reads);
        let clock = Clock::from_fn(move || {
            observed_clock.notify_one();
            first_claim_at.into()
        });

        let renew_interval = Duration::from_millis(25);
        let config = JobWorkerConfig {
            renew_interval,
            ..JobWorkerConfig::default()
        };

        let monitor = build_supervised_worker!(original, config, clock, {
            SubmitRequest => JobInput::<SubmitRequest>::new(external.clone(), origin.clone())
        });

        // Drop the worker after the fake service accepts the request, before it returns a verdict.
        timeout(Duration::from_secs(5), async {
            tokio::select! {
                result = Box::pin(monitor.run()) => {
                    panic!("worker exited before acceptance: {result:?}")
                }
                () = external.accepted.notified() => {},
            }
        })
        .await
        .expect("the original worker must reach the external submission");

        assert_eq!(external.accepted_job.get(), Some(&job_id));
        assert_eq!(external.submissions.load(Ordering::Relaxed), 1);
        // Drain the claim-time clock notification before checking for a renewal tick.
        clock_reads.notified().await;
        assert_eq!(
            timeout(renew_interval * 4, clock_reads.notified())
                .await
                .ok(),
            None,
            "the dropped worker must not keep renewing its lease"
        );
        let (version, lease_until): (i64, i64) = sqlx::query_as(
            "SELECT version, lease_until FROM job_queue_projection WHERE view_id = $1",
        )
        .bind(&job_key)
        .fetch_one(&pool)
        .await
        .unwrap();

        assert_eq!(version, 2);

        let runtime = JobRuntime::build(backend.clone()).await.unwrap();
        let check_at =
            SystemTime::UNIX_EPOCH + Duration::from_millis(u64::try_from(lease_until).unwrap() + 1);

        let monitor = build_supervised_worker!(
            runtime,
            JobWorkerConfig::default(),
            Clock::from_fn(move || check_at.into()),
            { SubmitRequest => JobInput::<SubmitRequest>::new(external.clone(), origin.clone()) }
        );

        timeout(
            Duration::from_secs(5),
            monitor.run_with_signal(wait_for_queue_version(&pool, &job_key, 4)),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(external.submissions.load(Ordering::Relaxed), 1);
        assert_eq!(external.reconciliations.load(Ordering::Relaxed), 1);
        assert!(
            matches!(origin.load(&origin_id).await.unwrap().unwrap().submission,
        DispatchedJob::InFlight { job_id: pending } if pending == job_id)
        );
        let deferred: (String, i64, String) = sqlx::query_as(
            "SELECT status, run_at, payload #>> '{Live,Pending,attempt}'
         FROM job_queue_projection WHERE view_id = $1",
        )
        .bind(&job_key)
        .fetch_one(&pool)
        .await
        .unwrap();

        let check_at_ms = i64::try_from(
            check_at
                .duration_since(SystemTime::UNIX_EPOCH)
                .unwrap()
                .as_millis(),
        )
        .unwrap();

        assert_eq!(
            deferred,
            ("pending".to_owned(), check_at_ms + 10_000, "0".to_owned())
        );

        let runtime = JobRuntime::build(backend).await.unwrap();
        let next_check = check_at + Duration::from_secs(10);
        let monitor = build_supervised_worker!(
            runtime,
            JobWorkerConfig::default(),
            Clock::from_fn(move || next_check.into()),
            { SubmitRequest => JobInput::<SubmitRequest>::new(external.clone(), origin.clone()) }
        );

        timeout(
            Duration::from_secs(5),
            monitor.run_with_signal(wait_for_queue_version(&pool, &job_key, 8)),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(external.submissions.load(Ordering::Relaxed), 1);
        assert_eq!(external.reconciliations.load(Ordering::Relaxed), 2);
        let settled = origin.load(&origin_id).await.unwrap().unwrap();
        let DispatchedJob::Confirmed(verdict) = settled.submission else {
            panic!("expected the origin to receive its confirmed verdict");
        };

        assert_eq!(
            (verdict.job_id(), *verdict.output(), verdict.attempts()),
            (job_id, 42, 1)
        );
        let events: Vec<String> = sqlx::query_scalar(
            "SELECT event_type FROM events WHERE aggregate_type = 'job' AND aggregate_id = $1
         ORDER BY sequence",
        )
        .bind(&job_key)
        .fetch_all(&pool)
        .await
        .unwrap();

        assert_eq!(
            events,
            [
                "JobEnqueued",
                "JobClaimed",
                "JobClaimed",
                "JobRescheduled",
                "JobClaimed",
                "JobVerdictSealed",
                "JobClaimed",
                "JobSucceeded"
            ]
        );
    }

    async fn wait_for_queue_version(
        pool: &PgPool,
        job_key: &str,
        expected: i64,
    ) -> std::io::Result<()> {
        loop {
            let version: i64 =
                sqlx::query_scalar("SELECT version FROM job_queue_projection WHERE view_id = $1")
                    .bind(job_key)
                    .fetch_one(pool)
                    .await
                    .map_err(std::io::Error::other)?;

            if version >= expected {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
}
