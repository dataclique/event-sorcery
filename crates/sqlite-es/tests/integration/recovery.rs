//! Recovery through the public dispatch API.

use Client::{Recover, Submit};
use apalis_core::worker::event::Event;
use cqrs_es::persist::PersistenceError;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use std::time::{Duration, SystemTime};
use tokio::{sync::Notify, time::timeout};

use event_sorcery::{
    Clock, CompactionPolicy, DeadReason, DispatchError, DispatchResult, DispatchStatus, Job,
    JobClaimResult, JobContext, JobFailure, JobId, JobKind, JobOutcome, JobRuntime, JobStatus,
    LoadError, PersistenceBackend, SchemaTarget, WorkerConfig, WorkerName, WorkerSettlementError,
    plan_test_claim, worker,
};
use sqlite_es::{SqliteBackend, testing::create_test_pool};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Receipt(JobId);

fn receipt() -> Receipt {
    Receipt("01ARZ3NDEKTSV4RRFFQ69G5FAV".parse().unwrap())
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
#[error("invalid receipt")]
struct InvalidReceipt;

enum Client {
    Submit,
    Recover(Result<u64, InvalidReceipt>),
}

impl Job for Receipt {
    const KIND: &'static str = "receipt";
    type Id = u64;
    type Input = Client;
    type Output = u64;
    type Error = InvalidReceipt;

    fn perform(
        &self,
        _: &JobContext,
        client: &Client,
    ) -> impl Future<Output = Result<JobOutcome<u64>, JobFailure<InvalidReceipt>>> + Send {
        assert!(
            matches!(client, Submit),
            "the replacement must not resubmit"
        );
        std::future::ready(Ok(JobOutcome::Defer(Duration::from_secs(60))))
    }

    fn check(
        &self,
        _: &JobContext,
        client: &Client,
    ) -> impl Future<Output = Result<JobStatus<u64>, JobFailure<InvalidReceipt>>> + Send {
        let Recover(result) = client else {
            panic!("the first worker must only submit")
        };

        std::future::ready(
            result
                .clone()
                .map(JobStatus::Completed)
                .map_err(JobFailure::Terminal),
        )
    }
}

async fn run_claim<J: Job>(runtime: JobRuntime<SqliteBackend>, input: J::Input, now: SystemTime) {
    let finished = Arc::new(Notify::new());
    let acknowledged = Arc::clone(&finished);
    let config = WorkerConfig {
        scan_limit: 1,
        ..WorkerConfig::default()
    };

    let monitor = worker!(runtime, config, Clock::from_fn(move || now.into()), {
        J => input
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
async fn independent_workers_leave_unrouted_jobs_for_ordinary_claims() {
    let backend = SqliteBackend::bootstrap(create_test_pool().await.unwrap(), &sqlite_es::MIGRATOR)
        .await
        .unwrap();

    let runtime = JobRuntime::build(backend).await.unwrap();

    let ordinary = JobId::new();
    runtime
        .enqueue_raw(
            ordinary.clone(),
            JobKind::new(Receipt::KIND),
            serde_json::to_value(Receipt(ordinary.clone())).unwrap(),
            0,
        )
        .await
        .unwrap();
    runtime.dispatch::<Receipt>(9, receipt()).await.unwrap();
    run_claim::<Receipt>(runtime.clone(), Submit, SystemTime::now()).await;
    let event_sorcery::JobClaimResult::Claimed(job) = runtime
        .claim_job(
            ordinary,
            WorkerName::new("ordinary"),
            2_000_000_000_000,
            1000,
            50,
        )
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
        let runtime = JobRuntime::build(
            SqliteBackend::bootstrap(pool.clone(), &sqlite_es::MIGRATOR)
                .await
                .unwrap(),
        )
        .await
        .unwrap();

        let DispatchResult::Created(job) = runtime.dispatch::<Receipt>(9, receipt()).await.unwrap()
        else {
            panic!("expected a new dispatch");
        };

        let now = SystemTime::now();
        run_claim::<Receipt>(runtime.clone(), Submit, now).await;
        run_claim::<Receipt>(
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

        assert_eq!(id, JobId::for_job::<Receipt>(&job.id).unwrap());
        assert!(source.is_data(), "{source}");
    }
}

#[tokio::test]
async fn dispatch_cannot_infer_a_conflict_when_retained_history_is_unavailable() {
    let pool = create_test_pool().await.unwrap();
    let runtime = JobRuntime::build(
        SqliteBackend::bootstrap(pool.clone(), &sqlite_es::MIGRATOR)
            .await
            .unwrap(),
    )
    .await
    .unwrap();

    runtime.dispatch(9, receipt()).await.unwrap();
    pool.close().await;

    let result = runtime.dispatch(9, Receipt(JobId::new())).await;
    assert!(matches!(result,
        Err(DispatchError::Load(LoadError::Storage(PersistenceError::ConnectionError(source))))
        if matches!(source.downcast_ref::<sqlx::Error>(), Some(sqlx::Error::PoolClosed))));
}

#[tokio::test]
async fn missing_claim_identifies_the_gap_in_retained_history() {
    let pool = create_test_pool().await.unwrap();
    let runtime = JobRuntime::build(
        SqliteBackend::bootstrap(pool.clone(), &sqlite_es::MIGRATOR)
            .await
            .unwrap(),
    )
    .await
    .unwrap();

    let DispatchResult::Created(job) = runtime.dispatch::<Receipt>(9, receipt()).await.unwrap()
    else {
        panic!("expected a new dispatch");
    };

    run_claim::<Receipt>(runtime.clone(), Submit, SystemTime::now()).await;

    // Simulate a partial read without modifying any persisted events.
    sqlx::query("CREATE TEMP VIEW events AS SELECT * FROM main.events WHERE sequence <> 2")
        .execute(&pool)
        .await
        .unwrap();

    assert!(matches!(
        runtime.load::<Receipt>(&9).await,
        Err(LoadError::SequenceGap { id, expected: 2, actual: 3 }) if id == JobId::for_job::<Receipt>(&job.id).unwrap()
    ));
}

#[tokio::test]
async fn replacement_handler_recovers_the_result_after_queue_cleanup() {
    use DispatchStatus::{Pending, Rejected, Succeeded};

    for (verdict, expected) in [
        (Ok(42), Succeeded(42)),
        (Err(InvalidReceipt), Rejected(InvalidReceipt)),
    ] {
        use DispatchResult::{Created, Existing};

        let pool = create_test_pool().await.unwrap();
        let backend = SqliteBackend::bootstrap(pool.clone(), &sqlite_es::MIGRATOR)
            .await
            .unwrap();

        let runtime = JobRuntime::build(backend.clone()).await.unwrap();
        let Created(original) = runtime.dispatch::<Receipt>(9, receipt()).await.unwrap() else {
            panic!("expected a new job");
        };

        let unclaimed = runtime
            .load::<Receipt>(&original.id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(unclaimed.status, Pending);

        let now = SystemTime::now();
        run_claim::<Receipt>(runtime, Submit, now).await;

        let restarted = JobRuntime::build(backend).await.unwrap();
        run_claim::<Receipt>(
            restarted.clone(),
            Recover(verdict),
            now + Duration::from_secs(61),
        )
        .await;

        let removed = sqlx::query("DELETE FROM job_queue_projection WHERE view_id = ?")
            .bind(JobId::for_job::<Receipt>(&original.id).unwrap().to_string())
            .execute(&pool)
            .await
            .unwrap();

        assert_eq!(removed.rows_affected(), 1);

        let loaded = restarted
            .load::<Receipt>(&original.id)
            .await
            .unwrap()
            .unwrap();

        assert_eq!(loaded.id, original.id);
        assert_eq!(loaded.job, original.job);
        assert_eq!(loaded.status, expected);

        let Existing(replay) = restarted.dispatch::<Receipt>(9, receipt()).await.unwrap() else {
            panic!("queue cleanup must not release the dispatch ID");
        };

        assert_eq!(replay.id, original.id);
        assert_eq!(replay.job, original.job);
        assert_eq!(replay.status, expected);
    }
}

fn borrowed_text<'de, D: serde::Deserializer<'de>>(decoder: D) -> Result<String, D::Error> {
    <&str>::deserialize(decoder).map(str::to_owned)
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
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

impl Job for Candidate {
    const KIND: &'static str = "candidate";
    type Id = u64;
    type Input = serde_json::Value;
    type Output = serde_json::Value;
    type Error = InvalidReceipt;

    fn perform(
        &self,
        ctx: &JobContext,
        value: &Self::Input,
    ) -> impl Future<Output = Result<JobOutcome<Self::Output>, JobFailure<InvalidReceipt>>> + Send
    {
        assert!(ctx.is_first_execution(), "recovery must not resubmit");
        std::future::ready(Ok(JobOutcome::Done(value.clone())))
    }

    fn check(
        &self,
        ctx: &JobContext,
        value: &Self::Input,
    ) -> impl Future<Output = Result<JobStatus<Self::Output>, JobFailure<InvalidReceipt>>> + Send
    {
        assert!(!ctx.is_first_execution(), "a new operation must run first");
        std::future::ready(Ok(JobStatus::Completed(value.clone())))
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

    let backend = SqliteBackend::bootstrap(create_test_pool().await.unwrap(), &sqlite_es::MIGRATOR)
        .await
        .unwrap();

    let runtime = JobRuntime::build(backend).await.unwrap();

    let DispatchResult::Created(job) = runtime.dispatch(9, Candidate::Valid).await.unwrap() else {
        panic!("expected a new dispatch");
    };

    let (send, mut receive) = tokio::sync::mpsc::unbounded_channel();
    let monitor = worker!(
        runtime.clone(),
        WorkerConfig::default(),
        Clock::system(),
        { Candidate => value }
    )
    .on_event(move |_, event| {
        if matches!(event, Success(_) | Error(_)) {
            send.send(event.as_error()).unwrap();
        }
    });

    let pending = matches!(expected, DispatchStatus::Pending);
    let signal = async {
        let result = receive.recv().await.unwrap();
        if pending {
            let error = result.expect("worker reported success");
            let stream = JobId::for_job::<Candidate>(&job.id).unwrap();
            assert!(
                matches!(error.downcast_ref::<WorkerSettlementError>(),
                    Some(WorkerSettlementError::InvalidVerdict { job_id, .. }) if *job_id == stream),
                "{error:?}"
            );
        } else {
            assert!(result.is_none(), "worker failed: {result:?}");
        }

        Ok::<(), std::io::Error>(())
    };

    timeout(Duration::from_secs(5), monitor.run_with_signal(signal))
        .await
        .unwrap()
        .unwrap();

    let recovered = runtime.load::<Candidate>(&job.id).await.unwrap().unwrap();
    assert_eq!(recovered.status, expected);

    if pending {
        let repaired = serde_json::json!({"receipt": 42});
        let after_expiry = SystemTime::now() + Duration::from_secs(60);
        run_claim::<Candidate>(runtime.clone(), repaired.clone(), after_expiry).await;

        let recovered = runtime.load::<Candidate>(&job.id).await.unwrap().unwrap();
        assert_eq!(recovered.status, DispatchStatus::Succeeded(repaired));
    }
}

#[tokio::test]
async fn invalid_codecs_cannot_create_a_dispatch() {
    use DispatchError::{InvalidPayload, LossyPayload};

    let pool = create_test_pool().await.unwrap();
    let runtime = JobRuntime::build(
        SqliteBackend::bootstrap(pool.clone(), &sqlite_es::MIGRATOR)
            .await
            .unwrap(),
    )
    .await
    .unwrap();

    assert!(matches!(
        runtime.dispatch::<Candidate>(9, Candidate::WriteOnly).await,
        Err(InvalidPayload(_))
    ));
    assert!(runtime.load::<Candidate>(&9).await.unwrap().is_none());

    assert!(matches!(
        runtime.dispatch(9, Candidate::Lossy { amount: 2 }).await,
        Err(LossyPayload)
    ));
    assert!(runtime.load::<Candidate>(&9).await.unwrap().is_none());

    assert!(matches!(
        runtime
            .dispatch(9, Candidate::Borrowed("receipt".to_owned()))
            .await,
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
    let backend = SqliteBackend::bootstrap(pool.clone(), &sqlite_es::MIGRATOR)
        .await
        .unwrap();

    let runtime = JobRuntime::build(backend.clone()).await.unwrap();
    let id = JobId::new();
    runtime
        .enqueue_raw(
            id.clone(),
            JobKind::new("legacy"),
            serde_json::Value::Null,
            1,
        )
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
        upgraded
            .poll_jobs(&JobKind::new("legacy"), 1, 10)
            .await
            .unwrap(),
        [id.to_string()]
    );
}

#[tokio::test]
async fn failed_queue_seed_rolls_back_the_job_event() {
    let pool = create_test_pool().await.unwrap();
    let runtime = JobRuntime::build(
        SqliteBackend::bootstrap(pool.clone(), &sqlite_es::MIGRATOR)
            .await
            .unwrap(),
    )
    .await
    .unwrap();

    assert!(runtime.load::<Receipt>(&9).await.unwrap().is_none());

    let before: i64 = sqlx::query_scalar("SELECT count(*) FROM events")
        .fetch_one(&pool)
        .await
        .unwrap();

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
        runtime.dispatch::<Receipt>(9, receipt()).await,
        Err(DispatchError::Commit(_))
    ));
    assert!(runtime.load::<Receipt>(&9).await.unwrap().is_none());

    let after: i64 = sqlx::query_scalar("SELECT count(*) FROM events")
        .fetch_one(&pool)
        .await
        .unwrap();

    assert_eq!(after, before);
}

#[tokio::test]
async fn exhausted_claims_are_not_a_business_rejection() {
    let backend = SqliteBackend::bootstrap(create_test_pool().await.unwrap(), &sqlite_es::MIGRATOR)
        .await
        .unwrap();

    let runtime = JobRuntime::build(backend.clone()).await.unwrap();

    let DispatchResult::Created(job) = runtime.dispatch::<Receipt>(9, receipt()).await.unwrap()
    else {
        panic!("expected a new dispatch");
    };

    let now = i64::try_from(
        SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap()
            .as_millis(),
    )
    .unwrap();

    let stream = JobId::for_job::<Receipt>(&job.id).unwrap();
    let id = stream.to_string();
    for at in [now, now + 2] {
        use event_sorcery::ClaimOutcome::{Abandoned, Won};

        assert!(matches!(
            runtime
                .claim_job(stream.clone(), WorkerName::new("ordinary"), at, 1, 1)
                .await
                .unwrap(),
            JobClaimResult::Skipped
        ));
        // The native worker crashes immediately after winning sequence two.
        let outcome = backend
            .claim(&id, |read| plan_test_claim(&stream, read, at, 1, 1))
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
async fn different_kinds_recover_independently_under_the_same_id() {
    use DispatchResult::Created;

    let backend = SqliteBackend::bootstrap(create_test_pool().await.unwrap(), &sqlite_es::MIGRATOR)
        .await
        .unwrap();

    let runtime = JobRuntime::build(backend).await.unwrap();
    let Created(first) = runtime.dispatch::<Receipt>(9, receipt()).await.unwrap() else {
        panic!("expected a new receipt");
    };

    let Created(second) = runtime.dispatch(9, Candidate::Valid).await.unwrap() else {
        panic!("distinct kinds must dispatch independently");
    };

    assert_eq!((first.id, second.id), (9, 9));
    assert_ne!(
        JobId::for_job::<Receipt>(&first.id).unwrap(),
        JobId::for_job::<Candidate>(&second.id).unwrap()
    );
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
async fn caller_chosen_identifier_is_part_of_the_immutable_job() {
    use DispatchResult::{Created, Existing};

    let backend = SqliteBackend::bootstrap(create_test_pool().await.unwrap(), &sqlite_es::MIGRATOR)
        .await
        .unwrap();

    let runtime = JobRuntime::build(backend).await.unwrap();

    let original = Receipt(JobId::new());

    let Created(first) = runtime
        .dispatch::<Receipt>(9, original.clone())
        .await
        .unwrap()
    else {
        panic!("expected new job")
    };

    assert_eq!(first.job, original);
    assert_eq!(first.id, 9);

    let Existing(retry) = runtime
        .dispatch::<Receipt>(9, original.clone())
        .await
        .unwrap()
    else {
        panic!("expected same job")
    };

    assert_eq!(retry.id, first.id);
    assert_eq!(retry.job, original);

    assert!(matches!(
        runtime.dispatch::<Receipt>(9, Receipt(JobId::new())).await,
        Err(DispatchError::Conflict)
    ));
    assert_eq!(
        runtime.load::<Receipt>(&9).await.unwrap().unwrap().job,
        original
    );
}

#[tokio::test]
async fn concurrent_retries_recover_the_committed_identifiers() {
    use DispatchResult::{Created, Existing};

    let backend = SqliteBackend::bootstrap(create_test_pool().await.unwrap(), &sqlite_es::MIGRATOR)
        .await
        .unwrap();

    let runtime = JobRuntime::build(backend.clone()).await.unwrap();
    let peer = JobRuntime::build(backend.clone()).await.unwrap();

    let before: i64 = sqlx::query_scalar("SELECT count(*) FROM events")
        .fetch_one(backend.pool())
        .await
        .unwrap();

    let (left, right) = tokio::join!(
        runtime.dispatch::<Receipt>(9, receipt()),
        peer.dispatch::<Receipt>(9, receipt())
    );

    let ((Created(original), Existing(retry)) | (Existing(retry), Created(original))) =
        (left.unwrap(), right.unwrap())
    else {
        panic!("expected a single winner");
    };

    assert_eq!(original.id, retry.id);
    assert_eq!(original.job, retry.job);
    let counts: (i64, i64, i64) = sqlx::query_as(
        "SELECT (SELECT count(*) FROM events), \
                    (SELECT count(*) FROM events WHERE aggregate_type = 'job'), \
                    (SELECT count(*) FROM job_queue_projection)",
    )
    .fetch_one(backend.pool())
    .await
    .unwrap();

    assert_eq!(counts, (before + 1, 1, 1));
    let restarted = JobRuntime::build(backend).await.unwrap();
    let loaded = restarted.load::<Receipt>(&9).await.unwrap().unwrap();
    assert_eq!(loaded.id, original.id);
    assert_eq!(loaded.job, original.job);
    assert_eq!(loaded.status, DispatchStatus::Pending);

    assert!(matches!(
        restarted
            .dispatch::<Receipt>(9, Receipt(JobId::new()))
            .await,
        Err(DispatchError::Conflict)
    ));
}
