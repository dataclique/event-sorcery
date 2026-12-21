//! Dispatch and settlement through the SQLite worker and origin store.

#[cfg(test)]
mod tests {
    use apalis_core::worker::event::Event;
    use serde::{Deserialize, Serialize};
    use std::{
        future::{Future, ready},
        sync::Arc,
        time::Duration,
    };
    use tokio::{sync::Notify, time::timeout};

    use event_sorcery::*;
    use sqlite_es::{SqliteBackend, testing::create_test_pool};

    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    struct PlaceOrder {
        origin: u64,
        amount: u32,
    }

    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
    #[error("order rejected: {reason}")]
    struct OrderRejected {
        reason: String,
    }

    /// Reference embedded-dispatch entity: one `DispatchedJob<PlaceOrder>`
    /// field, events/commands/errors delegating to the machine.
    #[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
    struct Desk {
        order: DispatchedJob<PlaceOrder>,
    }

    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    enum DeskEvent {
        Dispatch(DispatchEvent<PlaceOrder>),
    }

    impl From<DispatchEvent<PlaceOrder>> for DeskEvent {
        fn from(event: DispatchEvent<PlaceOrder>) -> Self {
            Self::Dispatch(event)
        }
    }

    #[derive(Debug, Clone)]
    enum DeskCommand {
        Place(PlaceOrder),
        Settle(DispatchOutcome<PlaceOrder>),
    }

    impl From<DispatchOutcome<PlaceOrder>> for DeskCommand {
        fn from(outcome: DispatchOutcome<PlaceOrder>) -> Self {
            Self::Settle(outcome)
        }
    }

    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
    enum DeskError {
        #[error(transparent)]
        Refused(#[from] DispatchRefused),
    }

    impl cqrs_es::DomainEvent for DeskEvent {
        fn event_type(&self) -> String {
            "DeskEvent".to_string()
        }

        fn event_version(&self) -> String {
            "1.0".to_string()
        }
    }

    #[async_trait::async_trait]
    impl EventSourced for Desk {
        type Id = u64;
        type Error = DeskError;
        type Command = DeskCommand;
        type Event = DeskEvent;
        type Materialized = Nil;
        type Jobs = jobs![PlaceOrder];

        const MATERIALIZED_VIEW: Nil = Nil;
        const SCHEMA_VERSION: u64 = 1;
        const SNAPSHOT_SIZE: usize = 10;
        const AGGREGATE_TYPE: &'static str = "Desk";
        const COMPACTION_POLICY: CompactionPolicy = CompactionPolicy::Retain;

        fn originate(event: &DeskEvent) -> Option<Self> {
            let DeskEvent::Dispatch(dispatch_event) = event;
            let order = DispatchedJob::originate(dispatch_event).ok()?;
            Some(Self { order })
        }

        fn evolve(entity: &Self, event: &DeskEvent) -> Result<Option<Self>, DeskError> {
            let DeskEvent::Dispatch(dispatch_event) = event;
            Ok(entity
                .order
                .evolve(dispatch_event)
                .ok()
                .map(|order| Self { order }))
        }

        async fn initialize(command: DeskCommand) -> Result<Effect<Self>, DeskError> {
            match command {
                DeskCommand::Place(job) => fx(job),
                DeskCommand::Settle(_) => fx(DeskError::Refused(DispatchRefused::OutcomeMismatch)),
            }
        }

        async fn transition(&self, command: DeskCommand) -> Result<Effect<Self>, DeskError> {
            match command {
                DeskCommand::Place(job) => fx(self.order.dispatch(job)?),
                DeskCommand::Settle(outcome) => fx(self.order.settle(outcome)?),
            }
        }
    }

    impl Job for PlaceOrder {
        type Input = Arc<std::sync::Mutex<Vec<&'static str>>>;
        type Output = String;
        type Error = OrderRejected;
        type Origin = Desk;

        const WORKER_NAME: &'static str = "place-order";
        const KIND: &'static str = "place-order";

        fn label(&self) -> Label {
            Label::new(format!("place-order:{}", self.amount))
        }

        fn origin_id(&self) -> u64 {
            self.origin
        }

        fn submit(
            &self,
            _ctx: &JobContext,
            calls: &Self::Input,
        ) -> impl Future<Output = Result<JobOutcome<String>, JobFailure<OrderRejected>>> + Send
        {
            use JobFailure::{Terminal, Transient};

            calls.lock().unwrap().push("submit");

            let error = || OrderRejected {
                reason: "unavailable".to_owned(),
            };
            ready(match self.amount {
                0 => Err(Terminal(error())),
                1 => Err(Transient(error())),
                _ => Ok(JobOutcome::Done("filled".to_string())),
            })
        }

        fn reconcile(
            &self,
            _ctx: &JobContext,
            calls: &Self::Input,
        ) -> impl Future<Output = Result<Reconciliation<String>, JobFailure<OrderRejected>>> + Send
        {
            calls.lock().unwrap().push("reconcile");
            ready(Ok(Reconciliation::Settled("reconciled".to_string())))
        }
    }

    fn place() -> PlaceOrder {
        PlaceOrder {
            origin: 7,
            amount: 100,
        }
    }

    fn confirmed(job_id: JobId) -> DispatchOutcome<PlaceOrder> {
        DispatchOutcome::simulated_confirmed(job_id, "filled".to_string(), 1)
    }

    struct Offline;

    #[async_trait::async_trait]
    impl OriginPort<PlaceOrder> for Offline {
        async fn deliver(
            &self,
            _: &u64,
            _: DispatchOutcome<PlaceOrder>,
        ) -> Result<(), OriginDeliveryError> {
            Err(OriginDeliveryError::Transport("origin offline".into()))
        }
    }

    async fn wait_for_version(pool: &sqlx::SqlitePool, expected: i64) -> std::io::Result<()> {
        loop {
            let version: i64 = sqlx::query_scalar("SELECT version FROM job_queue_projection")
                .fetch_one(pool)
                .await
                .unwrap();

            if version == expected {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    struct Hanging;

    #[async_trait::async_trait]
    impl OriginPort<PlaceOrder> for Hanging {
        async fn deliver(
            &self,
            _: &u64,
            _: DispatchOutcome<PlaceOrder>,
        ) -> Result<(), OriginDeliveryError> {
            std::future::pending().await
        }
    }

    #[tokio::test]
    async fn delivery_timeout_preserves_the_sealed_result_and_attempt_count() {
        use std::time::SystemTime;

        let pool = create_test_pool().await.unwrap();
        let backend = SqliteBackend { pool: pool.clone() };
        let origin = StoreBuilder::<Desk, _>::with_backend(backend.clone())
            .build()
            .await
            .unwrap();

        origin.send(&7, DeskCommand::Place(place())).await.unwrap();
        let now = SystemTime::now();
        let config = JobWorkerConfig {
            max_attempts: 1,
            max_claims: 1,
            execution_timeout: Duration::from_millis(100),
            ..JobWorkerConfig::default()
        };

        let calls = Arc::new(std::sync::Mutex::new(Vec::new()));
        let runtime = JobRuntime::build(backend.clone()).await.unwrap();
        let worker = build_supervised_worker!(runtime, config.clone(), Clock::from_fn(move || now.into()), {
            PlaceOrder => JobInput::<PlaceOrder>::new(calls.clone(), Arc::new(Hanging))
        });

        timeout(
            Duration::from_secs(5),
            worker.run_with_signal(wait_for_version(&pool, 5)),
        )
        .await
        .unwrap()
        .unwrap();

        let later = now + config.delivery.retry_delay;
        let runtime = JobRuntime::build(backend).await.unwrap();
        let worker = build_supervised_worker!(runtime, config, Clock::from_fn(move || later.into()), {
            PlaceOrder => JobInput::<PlaceOrder>::new(calls.clone(), origin.clone())
        });

        timeout(
            Duration::from_secs(5),
            worker.run_with_signal(wait_for_version(&pool, 7)),
        )
        .await
        .unwrap()
        .unwrap();

        let DispatchedJob::Confirmed(order) = origin.load(&7).await.unwrap().unwrap().order else {
            panic!("expected sealed confirmation after timeout");
        };

        assert_eq!(*calls.lock().unwrap(), ["submit"]);
        assert_eq!(order.output(), "filled");
        assert_eq!(order.attempts(), 1);
    }

    #[tokio::test]
    async fn interrupted_failure_delivery_retries_only_the_recorded_failure() {
        use DispatchFailure::{DeadLettered, Rejected};
        use std::time::SystemTime;

        for amount in [0, 1] {
            let pool = create_test_pool().await.unwrap();
            let backend = SqliteBackend { pool: pool.clone() };
            let origin = StoreBuilder::<Desk, _>::with_backend(backend.clone())
                .build()
                .await
                .unwrap();
            origin
                .send(&7, DeskCommand::Place(PlaceOrder { amount, ..place() }))
                .await
                .unwrap();

            let now = SystemTime::now();
            let config = JobWorkerConfig {
                max_attempts: 1,
                max_claims: 1,
                ..JobWorkerConfig::default()
            };
            let runtime = JobRuntime::build(backend.clone()).await.unwrap();
            let worker = build_supervised_worker!(runtime, config.clone(), Clock::from_fn(move || now.into()), {
                PlaceOrder => JobInput::<PlaceOrder>::new(Arc::default(), Arc::new(Offline))
            });

            timeout(
                Duration::from_secs(5),
                worker.run_with_signal(wait_for_version(&pool, 5)),
            )
            .await
            .unwrap()
            .unwrap();

            let runtime = JobRuntime::build(backend).await.unwrap();
            let later = now + config.delivery.retry_delay;
            let worker = build_supervised_worker!(runtime, config, Clock::from_fn(move || later.into()), {
                PlaceOrder => JobInput::<PlaceOrder>::new(Arc::default(), origin.clone())
            });

            timeout(
                Duration::from_secs(5),
                worker.run_with_signal(wait_for_version(&pool, 7)),
            )
            .await
            .unwrap()
            .unwrap();

            let DispatchedJob::Failed(settled) = origin.load(&7).await.unwrap().unwrap().order
            else {
                panic!("reconciliation would incorrectly confirm the rejected job");
            };

            assert_eq!(settled.attempts(), 1);
            match (amount, settled.failure()) {
                (0, Rejected(error)) => assert_eq!(error.reason, "unavailable"),
                (1, DeadLettered { reason, detail }) => {
                    assert_eq!(*reason, DeadReason::RetriesExhausted);
                    assert!(detail.contains("unavailable"), "{detail}");
                }
                other => panic!("unexpected verdict: {other:?}"),
            }
        }
    }

    #[tokio::test]
    async fn standalone_enqueue_rejects_entity_jobs_before_persistence() {
        let pool = create_test_pool().await.unwrap();
        let runtime = JobRuntime::build(SqliteBackend { pool: pool.clone() })
            .await
            .unwrap();
        let job = PlaceOrder {
            origin: 1,
            amount: 7,
        };

        assert!(matches!(
            runtime.enqueue(job.clone()).await,
            Err(JobEnqueueError::DispatchRequired)
        ));
        assert!(matches!(
            runtime
                .enqueue_with_delay(job, Duration::from_secs(1))
                .await,
            Err(JobEnqueueError::DispatchRequired)
        ));

        let rows: (i64, i64) = sqlx::query_as(
            "SELECT (SELECT count(*) FROM events WHERE aggregate_type = 'job'), \
                    (SELECT count(*) FROM job_queue_projection)",
        )
        .fetch_one(&pool)
        .await
        .unwrap();

        assert_eq!(rows, (0, 0));
    }

    #[tokio::test]
    async fn dispatched_job_settles_through_a_real_store() {
        let pool = create_test_pool().await.unwrap();
        let backend = SqliteBackend { pool: pool.clone() };
        let desk_store = StoreBuilder::<Desk, _>::with_backend(backend.clone())
            .build()
            .await
            .unwrap();

        desk_store
            .send(&7, DeskCommand::Place(place()))
            .await
            .unwrap();
        let desk = desk_store.load(&7).await.unwrap().unwrap();
        let DispatchedJob::InFlight { job_id } = desk.order else {
            panic!("expected the job in flight, got {:?}", desk.order);
        };

        // The guard refuses an overlapping dispatch through the full stack.
        let refused = desk_store
            .send(&7, DeskCommand::Place(place()))
            .await
            .unwrap_err();
        assert!(matches!(
            refused,
            AggregateError::UserError(LifecycleError::Apply(DeskError::Refused(
                DispatchRefused::InFlight
            )))
        ));

        // Interrupt after the first successful claim. The second worker must deliver
        // the original output, not the distinct value returned by reconciliation.
        for stage in 0..2 {
            let runtime = JobRuntime::build(backend.clone()).await.unwrap();
            if stage == 1 {
                let claim = runtime
                    .claim_job(job_id, "ordinary", 2_000_000_000_000, 100, 1)
                    .await
                    .unwrap();
                assert!(
                    matches!(claim, JobClaimResult::Skipped),
                    "an ordinary adapter cannot deliver a sealed verdict: {claim:?}"
                );
            }

            let finished = Arc::new(Notify::new());
            let acknowledged = Arc::clone(&finished);
            let monitor = build_supervised_worker!(
                runtime, JobWorkerConfig::default(), Clock::system(),
                {PlaceOrder => JobInput::<PlaceOrder>::new(Arc::default(), desk_store.clone())}
            )
            .on_event(move |_context, event| {
                if matches!(event, Event::Success(_)) {
                    acknowledged.notify_one();
                }
            });
            timeout(
                Duration::from_secs(5),
                monitor.run_with_signal(async move {
                    finished.notified().await;
                    Ok::<(), std::io::Error>(())
                }),
            )
            .await
            .unwrap()
            .unwrap();
        }

        let event_types: Vec<String> = sqlx::query_scalar(
            "SELECT event_type
             FROM events
             WHERE aggregate_type = 'job' AND aggregate_id = ?
             ORDER BY sequence",
        )
        .bind(job_id.to_string())
        .fetch_all(&pool)
        .await
        .unwrap();
        assert_eq!(
            event_types,
            [
                "JobEnqueued",
                "JobClaimed",
                "JobVerdictSealed",
                "JobClaimed",
                "JobSucceeded"
            ]
        );

        let settled = desk_store.load(&7).await.unwrap().unwrap();
        let DispatchedJob::Confirmed(settled_order) = &settled.order else {
            panic!("expected Confirmed, got {:?}", settled.order);
        };
        assert_eq!(settled_order.job_id(), job_id);
        assert_eq!(settled_order.output(), "filled");
        assert_eq!(settled_order.attempts(), 1);

        // An at-least-once redelivery of the same verdict is absorbed.
        desk_store
            .send(&7, DeskCommand::Settle(confirmed(job_id)))
            .await
            .unwrap();
        let after = desk_store.load(&7).await.unwrap().unwrap();
        assert_eq!(after.order, settled.order);
    }
}
