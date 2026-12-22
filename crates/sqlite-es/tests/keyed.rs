//! Recovery through the public dispatch API.

#[cfg(test)]
mod tests {
    use apalis_core::worker::event::Event;
    use serde::{Deserialize, Serialize};
    use std::future::ready;
    use std::sync::Arc;
    use std::time::{Duration, SystemTime};
    use tokio::{sync::Notify, time::timeout};

    use event_sorcery::{
        Clock, CompactionPolicy, DeadReason, DispatchError, DispatchResult, DispatchStatus,
        EventBackend, JobClaimResult, JobContext, JobFailure, JobHandler, JobId, JobOutcome,
        JobRuntime, JobStatus, JobWorkerConfig, KeyedJob, LoadError, Registered, SchemaTarget,
        WorkerSettlementError, build_supervised_worker, plan_test_claim,
    };
    use sqlite_es::{SqliteBackend, testing::create_test_pool};

    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct Receipt(JobId);

    #[derive(Debug, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
    #[error("invalid receipt")]
    struct InvalidReceipt;

    impl KeyedJob for Receipt {
        const KIND: &'static str = "receipt";
        type Key = u64;
        type Request = u32;
        type Output = u64;
        type Error = InvalidReceipt;

        fn generate(_: &u64, _: &u32, _: JobId) -> Self {
            Self(JobId::new())
        }
    }

    fn forbidden<T>(message: &str) -> std::future::Ready<T> {
        panic!("{message}")
    }

    struct Submit;

    impl JobHandler<Receipt> for Submit {
        fn submit(
            &self,
            _: &Receipt,
            _: &JobContext,
        ) -> impl Future<Output = Result<JobOutcome<u64>, JobFailure<InvalidReceipt>>> + Send
        {
            ready(Ok(JobOutcome::Defer(Duration::from_secs(60))))
        }

        fn reconcile(
            &self,
            _: &Receipt,
            _: &JobContext,
        ) -> impl Future<Output = Result<JobStatus<u64>, JobFailure<InvalidReceipt>>> + Send
        {
            forbidden("the first worker must only submit")
        }
    }

    struct Recover(Result<u64, InvalidReceipt>);

    impl JobHandler<Receipt> for Recover {
        fn submit(
            &self,
            _: &Receipt,
            _: &JobContext,
        ) -> impl Future<Output = Result<JobOutcome<u64>, JobFailure<InvalidReceipt>>> + Send
        {
            forbidden("the replacement must not resubmit")
        }

        fn reconcile(
            &self,
            _: &Receipt,
            _: &JobContext,
        ) -> impl Future<Output = Result<JobStatus<u64>, JobFailure<InvalidReceipt>>> + Send
        {
            ready(match self.0 {
                Ok(value) => Ok(JobStatus::Completed(value)),
                Err(InvalidReceipt) => Err(JobFailure::Terminal(InvalidReceipt)),
            })
        }
    }

    async fn run_claim<Handler: JobHandler<Receipt>>(
        runtime: JobRuntime<SqliteBackend>,
        handler: Handler,
        now: SystemTime,
    ) {
        let finished = Arc::new(Notify::new());
        let acknowledged = Arc::clone(&finished);
        let config = JobWorkerConfig {
            scan_limit: 1,
            ..JobWorkerConfig::default()
        };

        let monitor =
            build_supervised_worker!(runtime, config, Clock::from_fn(move || now.into()), {
                Registered<Receipt, Handler> => handler
            })
            .on_event(move |_, event| {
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

    #[tokio::test]
    async fn keyed_workers_leave_unreserved_candidates_for_ordinary_claims() {
        let runtime = JobRuntime::build(SqliteBackend {
            pool: create_test_pool().await.unwrap(),
        })
        .await
        .unwrap();

        let ordinary = JobId::new();
        runtime
            .enqueue_job_payload(
                ordinary,
                Receipt::KIND.to_owned(),
                serde_json::to_value(Receipt(ordinary)).unwrap(),
                0,
            )
            .await
            .unwrap();
        runtime.dispatch::<Receipt>(9, 7).await.unwrap();
        run_claim(runtime.clone(), Submit, SystemTime::now()).await;
        let event_sorcery::JobClaimResult::Claimed(job) = runtime
            .claim_job(ordinary, "ordinary", 2_000_000_000_000, 1000, 50)
            .await
            .unwrap()
        else {
            panic!("ordinary job must remain runnable");
        };

        assert!(job.handle.is_first_execution());
    }

    #[tokio::test]
    async fn malformed_retained_values_identify_job_sequence_and_codec() {
        for (view, sequence, stage) in [
            (
                "CREATE TEMP VIEW events AS SELECT aggregate_type, aggregate_id, sequence, \
              event_type, event_version, metadata, \
              json_replace(payload, '$.Enqueued.payload', json('false')) AS payload FROM main.events",
                1,
                "payload",
            ),
            (
                "CREATE TEMP VIEW events AS SELECT aggregate_type, aggregate_id, sequence, \
              event_type, event_version, metadata, \
              json_replace(payload, '$.Completed.verdict.Success', json('false')) AS payload FROM main.events",
                5,
                "success",
            ),
        ] {
            let pool = create_test_pool().await.unwrap();
            let runtime = JobRuntime::build(SqliteBackend { pool: pool.clone() })
                .await
                .unwrap();

            let DispatchResult::Created(job) = runtime.dispatch::<Receipt>(9, 7).await.unwrap()
            else {
                panic!("expected a new dispatch");
            };

            let now = SystemTime::now();
            run_claim(runtime.clone(), Submit, now).await;
            run_claim(
                runtime.clone(),
                Recover(Ok(42)),
                now + Duration::from_secs(61),
            )
            .await;

            // Replace a retained value only in the reader's view, not the event store.
            sqlx::query(view).execute(&pool).await.unwrap();
            let Err(error) = runtime.load::<Receipt>(&9).await else {
                panic!("expected malformed {stage}");
            };

            use LoadError::{DecodePayload, DecodeSuccess};

            let (id, source) = match (sequence, error) {
                (1, DecodePayload(id, source)) | (5, DecodeSuccess(id, 5, source)) => (id, source),
                (_, other) => panic!("unexpected {stage} error: {other:?}"),
            };

            assert_eq!(id, job.id);
            assert!(source.is_data(), "{source}");
        }
    }

    #[tokio::test]
    async fn missing_claim_identifies_the_gap_in_retained_history() {
        let pool = create_test_pool().await.unwrap();
        let runtime = JobRuntime::build(SqliteBackend { pool: pool.clone() })
            .await
            .unwrap();

        let DispatchResult::Created(job) = runtime.dispatch::<Receipt>(9, 7).await.unwrap() else {
            panic!("expected a new dispatch");
        };

        run_claim(runtime.clone(), Submit, SystemTime::now()).await;

        // Simulate a partial read without modifying any persisted events.
        sqlx::query("CREATE TEMP VIEW events AS SELECT * FROM main.events WHERE sequence <> 2")
            .execute(&pool)
            .await
            .unwrap();

        assert!(matches!(
            runtime.load::<Receipt>(&9).await,
            Err(LoadError::SequenceGap { id, expected: 2, actual: 3 }) if id == job.id
        ));
    }

    #[tokio::test]
    async fn replacement_handler_recovers_the_result_after_queue_cleanup() {
        use DispatchStatus::{Rejected, Succeeded};

        for (verdict, expected) in [
            (Ok(42), Succeeded(42)),
            (Err(InvalidReceipt), Rejected(InvalidReceipt)),
        ] {
            use DispatchResult::{Created, Existing};

            let pool = create_test_pool().await.unwrap();
            let backend = SqliteBackend { pool: pool.clone() };
            let runtime = JobRuntime::build(backend.clone()).await.unwrap();
            let Created(original) = runtime.dispatch::<Receipt>(9, 7).await.unwrap() else {
                panic!("expected a new job");
            };

            let now = SystemTime::now();
            run_claim(runtime, Submit, now).await;

            let restarted = JobRuntime::build(backend).await.unwrap();
            run_claim(
                restarted.clone(),
                Recover(verdict),
                now + Duration::from_secs(61),
            )
            .await;

            let removed = sqlx::query("DELETE FROM job_queue_projection WHERE view_id = ?")
                .bind(original.id.to_string())
                .execute(&pool)
                .await
                .unwrap();

            assert_eq!(removed.rows_affected(), 1);

            let Existing(replay) = restarted.dispatch::<Receipt>(9, 7).await.unwrap() else {
                panic!("cleanup must not release the key");
            };

            assert_eq!(replay.id, original.id);
            assert_eq!(replay.job, original.job);
            assert_eq!(replay.status, expected);
        }
    }

    fn borrowed_text<'de, D: serde::Deserializer<'de>>(decoder: D) -> Result<String, D::Error> {
        <&str>::deserialize(decoder).map(str::to_owned)
    }

    #[derive(PartialEq, Serialize, Deserialize)]
    struct RequestProbe;

    #[derive(PartialEq, Eq, Serialize, Deserialize)]
    struct BorrowedRequest(#[serde(deserialize_with = "borrowed_text")] String);

    impl KeyedJob for RequestProbe {
        const KIND: &'static str = "request-probe";
        type Key = u64;
        type Request = BorrowedRequest;
        type Output = ();
        type Error = InvalidReceipt;

        fn generate(_: &u64, _: &Self::Request, _: JobId) -> Self {
            Self
        }
    }

    #[derive(PartialEq, Serialize, Deserialize)]
    enum Candidate {
        Borrowed(#[serde(deserialize_with = "borrowed_text")] String),
        Valid,
        Lossy {
            #[serde(skip)]
            amount: u32,
        },
        #[serde(skip_deserializing)]
        WriteOnly,
    }

    impl KeyedJob for Candidate {
        const KIND: &'static str = "candidate";
        type Key = u64;
        type Request = Option<Option<u32>>;
        type Output = serde_json::Value;
        type Error = InvalidReceipt;

        fn generate(_: &u64, request: &Self::Request, _: JobId) -> Self {
            use Candidate::{Borrowed, Lossy, Valid, WriteOnly};

            match request {
                Some(Some(3)) => Borrowed("receipt".to_owned()),
                Some(Some(2)) => Lossy { amount: 2 },
                Some(Some(_)) => WriteOnly,
                _ => Valid,
            }
        }
    }

    #[derive(Clone)]
    struct JsonOutput(serde_json::Value);

    impl JobHandler<Candidate> for JsonOutput {
        fn submit(
            &self,
            _: &Candidate,
            _: &JobContext,
        ) -> impl Future<Output = Result<JobOutcome<serde_json::Value>, JobFailure<InvalidReceipt>>> + Send
        {
            ready(Ok(JobOutcome::Done(self.0.clone())))
        }

        fn reconcile(
            &self,
            _: &Candidate,
            _: &JobContext,
        ) -> impl Future<Output = Result<JobStatus<serde_json::Value>, JobFailure<InvalidReceipt>>> + Send
        {
            forbidden("only the initial claim should run")
        }
    }

    #[tokio::test]
    async fn unreadable_settlement_reports_worker_error_instead_of_success() {
        use serde_json::Value::{Array, Null};

        for value in [
            (0..126).fold(Null, |value, _| Array(vec![value])),
            serde_json::json!({"nested": ["a\0b"]}),
            serde_json::json!({"a\0b": true}),
        ] {
            check_settlement(value, DispatchStatus::Pending).await;
        }
    }

    #[tokio::test]
    async fn literal_unicode_escape_survives_settlement() {
        let value = serde_json::json!({"literal": r"\u0000"});
        check_settlement(value.clone(), DispatchStatus::Succeeded(value)).await;
    }

    async fn check_settlement(
        value: serde_json::Value,
        expected: DispatchStatus<serde_json::Value, InvalidReceipt>,
    ) {
        use Event::{Error, Success};

        let runtime = JobRuntime::build(SqliteBackend {
            pool: create_test_pool().await.unwrap(),
        })
        .await
        .unwrap();

        let DispatchResult::Created(job) = runtime.dispatch::<Candidate>(9, None).await.unwrap()
        else {
            panic!("expected a new dispatch");
        };

        let (send, mut receive) = tokio::sync::mpsc::unbounded_channel();
        let monitor = build_supervised_worker!(
            runtime.clone(),
            JobWorkerConfig::default(),
            Clock::system(),
            { Registered<Candidate, JsonOutput> => JsonOutput(value) }
        )
        .on_event(move |_, event| {
            if matches!(event, Success(_) | Error(_)) {
                send.send(event.as_error()).unwrap();
            }
        });

        timeout(Duration::from_secs(5), monitor.run_with_signal(async {
            let result = receive.recv().await.unwrap();
            if matches!(expected, DispatchStatus::Pending) {
                let error = result.expect("worker reported success");
                assert!(matches!(
                    error.downcast_ref::<WorkerSettlementError>(),
                    Some(WorkerSettlementError::InvalidVerdict { job_id, .. }) if *job_id == job.id
                ), "{error:?}");
            } else {
                assert!(result.is_none(), "worker failed: {result:?}");
            }
            Ok::<(), std::io::Error>(())
        })).await.unwrap().unwrap();
        let recovered = runtime.load::<Candidate>(&9).await.unwrap().unwrap();
        assert_eq!(recovered.status, expected);
    }

    #[tokio::test]
    async fn invalid_codecs_cannot_reserve_a_key_or_enqueue() {
        use DispatchError::{InvalidPayload, InvalidRequest, LossyPayload, LossyRequest};

        let pool = create_test_pool().await.unwrap();
        let runtime = JobRuntime::build(SqliteBackend { pool: pool.clone() })
            .await
            .unwrap();

        let request = BorrowedRequest("receipt".to_owned());
        assert!(matches!(
            runtime.dispatch::<RequestProbe>(9, request).await,
            Err(InvalidRequest(error)) if error.is_data()
        ));
        assert!(runtime.load::<RequestProbe>(&9).await.unwrap().is_none());

        assert!(matches!(
            runtime.dispatch::<Candidate>(9, Some(None)).await,
            Err(LossyRequest)
        ));
        assert!(runtime.load::<Candidate>(&9).await.unwrap().is_none());

        assert!(matches!(
            runtime.dispatch::<Candidate>(9, Some(Some(1))).await,
            Err(InvalidPayload(_))
        ));
        assert!(runtime.load::<Candidate>(&9).await.unwrap().is_none());

        assert!(matches!(
            runtime.dispatch::<Candidate>(9, Some(Some(2))).await,
            Err(LossyPayload)
        ));
        assert!(runtime.load::<Candidate>(&9).await.unwrap().is_none());

        assert!(matches!(
            runtime.dispatch::<Candidate>(9, Some(Some(3))).await,
            Err(InvalidPayload(_))
        ));
        assert!(runtime.load::<Candidate>(&9).await.unwrap().is_none());

        let rows: i64 = sqlx::query_scalar("SELECT count(*) FROM job_queue_projection")
            .fetch_one(&pool)
            .await
            .unwrap();

        assert_eq!(rows, 0);
    }

    #[tokio::test]
    async fn version_three_upgrade_rebuilds_legacy_pending_work() {
        let pool = create_test_pool().await.unwrap();
        let backend = SqliteBackend { pool: pool.clone() };
        let runtime = JobRuntime::build(backend.clone()).await.unwrap();
        let id = JobId::new();
        runtime
            .enqueue_job_payload(id, "legacy".to_owned(), serde_json::Value::Null, 1)
            .await
            .unwrap();

        sqlite_es::Reconciler::new(pool.clone())
            .record_target(&SchemaTarget::new("job", 3, CompactionPolicy::Retain))
            .await
            .unwrap();

        sqlx::query(
            "UPDATE job_queue_projection \
             SET payload = json_set(payload, '$.Live.Pending.run_at', 200)",
        )
        .execute(&pool)
        .await
        .unwrap();

        let upgraded = JobRuntime::build(backend).await.unwrap();
        assert_eq!(
            upgraded.poll_jobs("legacy", 1, 10).await.unwrap(),
            [id.to_string()]
        );
    }

    #[tokio::test]
    async fn failed_queue_seed_rolls_back_the_key_and_job() {
        let pool = create_test_pool().await.unwrap();
        let runtime = JobRuntime::build(SqliteBackend { pool: pool.clone() })
            .await
            .unwrap();

        assert!(runtime.load::<Receipt>(&9).await.unwrap().is_none());

        sqlx::query(
            "CREATE TRIGGER reject_seed
                     BEFORE INSERT ON job_queue_projection
                     BEGIN
                         SELECT RAISE(ABORT, 'seed rejected');
                     END",
        )
        .execute(&pool)
        .await
        .unwrap();

        assert!(matches!(
            runtime.dispatch::<Receipt>(9, 7).await,
            Err(DispatchError::Commit(_))
        ));
        assert!(runtime.load::<Receipt>(&9).await.unwrap().is_none());

        let streams: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM events
            WHERE aggregate_type IN ('job', 'job_key')",
        )
        .fetch_one(&pool)
        .await
        .unwrap();

        assert_eq!(streams, 0);
    }

    #[tokio::test]
    async fn exhausted_claims_are_not_a_business_rejection() {
        let backend = SqliteBackend {
            pool: create_test_pool().await.unwrap(),
        };

        let runtime = JobRuntime::build(backend.clone()).await.unwrap();

        let DispatchResult::Created(job) = runtime.dispatch::<Receipt>(9, 7).await.unwrap() else {
            panic!("expected a new dispatch");
        };

        let now = i64::try_from(
            SystemTime::now()
                .duration_since(SystemTime::UNIX_EPOCH)
                .unwrap()
                .as_millis(),
        )
        .unwrap();

        let id = job.id.to_string();
        for at in [now, now + 2] {
            use event_sorcery::ClaimOutcome::{Abandoned, Won};

            assert!(matches!(
                runtime
                    .claim_job(job.id, "ordinary", at, 1, 1)
                    .await
                    .unwrap(),
                JobClaimResult::Skipped
            ));
            // The native worker crashes immediately after winning sequence two.
            let outcome = backend
                .claim(&id, |read| plan_test_claim(job.id, read, at, 1, 1))
                .await
                .unwrap();

            if at == now {
                assert!(matches!(outcome, Won(2)));
            } else {
                assert!(matches!(outcome, Abandoned));
            }
        }

        let loaded = runtime.load::<Receipt>(&9).await.unwrap().unwrap();
        assert_eq!(
            loaded.status,
            DispatchStatus::Exhausted(DeadReason::Abandoned)
        );
    }

    #[tokio::test]
    async fn different_kinds_recover_independently_under_the_same_key() {
        use DispatchResult::Created;

        let backend = SqliteBackend {
            pool: create_test_pool().await.unwrap(),
        };

        let runtime = JobRuntime::build(backend).await.unwrap();
        let Created(first) = runtime.dispatch::<Receipt>(9, 7).await.unwrap() else {
            panic!("expected a new receipt");
        };

        let Created(second) = runtime.dispatch::<Candidate>(9, None).await.unwrap() else {
            panic!("distinct kinds must reserve independently");
        };

        assert_ne!(first.id, second.id);
        assert_eq!(
            runtime.load::<Receipt>(&9).await.unwrap().unwrap().id,
            first.id
        );
        assert_eq!(
            runtime.load::<Candidate>(&9).await.unwrap().unwrap().id,
            second.id
        );
    }

    #[tokio::test]
    async fn concurrent_retries_recover_the_committed_identifiers() {
        use DispatchResult::{Created, Existing};

        let backend = SqliteBackend {
            pool: create_test_pool().await.unwrap(),
        };

        let runtime = JobRuntime::build(backend.clone()).await.unwrap();
        let peer = JobRuntime::build(backend.clone()).await.unwrap();

        let (left, right) = tokio::join!(
            runtime.dispatch::<Receipt>(9, 7),
            peer.dispatch::<Receipt>(9, 7)
        );

        let ((Created(original), Existing(retry)) | (Existing(retry), Created(original))) =
            (left.unwrap(), right.unwrap())
        else {
            panic!("expected a single winner");
        };

        assert_eq!(original.id, retry.id);
        assert_eq!(original.job, retry.job);
        let counts: (i64, i64, i64) = sqlx::query_as(
            "SELECT (SELECT count(*) FROM events WHERE aggregate_type = 'job_key'), \
                    (SELECT count(*) FROM events WHERE aggregate_type = 'job'), \
                    (SELECT count(*) FROM job_queue_projection)",
        )
        .fetch_one(&backend.pool)
        .await
        .unwrap();

        assert_eq!(counts, (1, 1, 1));
        let restarted = JobRuntime::build(backend).await.unwrap();
        let loaded = restarted.load::<Receipt>(&9).await.unwrap().unwrap();
        assert_eq!(loaded.id, original.id);
        assert_eq!(loaded.job, original.job);
        assert_eq!(loaded.status, DispatchStatus::Pending);

        assert!(matches!(
            restarted.dispatch::<Receipt>(9, 8).await,
            Err(DispatchError::Conflict)
        ));
    }
}
