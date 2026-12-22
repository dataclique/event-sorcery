//! Shared database fixtures and tests that lose a real COMMIT response.

use serde_json::json;
use sqlx::PgPool;
use sqlx::postgres::{PgConnectOptions, PgPoolOptions, PgSslMode};
use std::num::NonZeroUsize;
use std::time::Duration;
use tokio::io::{self, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream, UnixStream};
use tokio::time::timeout;

use event_sorcery::{CommittedHead, EventBackend, JobId, JobSeed, plan_test_claim};

use crate::{MIGRATOR, PostgresBackend, PostgresBackendError, PostgresEventRepository};

pub(super) async fn provision_committed_job_feed(pool: &PgPool) {
    MIGRATOR.run(pool).await.unwrap();
    sqlx::raw_sql(
        "INSERT INTO committed_feed_lifecycle (generation) VALUES (gen_random_uuid());
         INSERT INTO committed_feed_anchor (generation)
             SELECT generation FROM committed_feed_lifecycle;",
    )
    .execute(pool)
    .await
    .unwrap();
}

#[sqlx::test(migrations = false)]
async fn committed_enqueue_without_acknowledgement_reports_unknown(pool: PgPool) {
    provision_committed_job_feed(&pool).await;
    let job = JobId::new();
    let result = without_commit_response(&pool, 0, async |writer_pool| {
        PostgresEventRepository { pool: writer_pool }
            .enqueue(JobSeed::new(job.clone(), "ack-lost", json!({}), 0))
            .await
    })
    .await;
    assert_unknown_job_commit(result.unwrap_err());
    assert_durable_job_write(pool, job, &[(1, "JobEnqueued")], (1, "pending", None)).await;
}

#[sqlx::test(migrations = false)]
async fn committed_encoded_enqueue_without_acknowledgement_reports_unknown(pool: PgPool) {
    provision_committed_job_feed(&pool).await;
    let job = JobId::new();
    let seed = JobSeed::new(job.clone(), "ack-lost", json!({}), 0);
    let result = without_commit_response(&pool, 0, async |writer_pool| {
        PostgresBackend { pool: writer_pool }
            .enqueue(seed.event().unwrap(), seed.queue_payload().unwrap())
            .await
    })
    .await;
    let PostgresBackendError::Persistence(error) = result.unwrap_err() else {
        panic!("expected a persistence error from encoded enqueue");
    };
    assert_unknown_job_commit(error);
    assert_durable_job_write(pool, job, &[(1, "JobEnqueued")], (1, "pending", None)).await;
}

#[sqlx::test(migrations = false)]
async fn committed_claim_without_acknowledgement_reports_unknown(pool: PgPool) {
    provision_committed_job_feed(&pool).await;
    let job = JobId::new();
    let job_key = job.to_string();
    PostgresEventRepository { pool: pool.clone() }
        .enqueue(JobSeed::new(job.clone(), "ack-lost", json!({}), 0))
        .await
        .unwrap();

    let result = without_commit_response(&pool, 0, async |writer_pool| {
        PostgresBackend { pool: writer_pool }
            .claim(&job_key, |read| {
                plan_test_claim(job.clone(), read, 0, 1_000, 2)
            })
            .await
    })
    .await;
    let Err(PostgresBackendError::Persistence(error)) = result else {
        panic!("expected a persistence error from claim");
    };
    assert_unknown_job_commit(error);
    assert_durable_job_write(
        pool,
        job,
        &[(1, "JobEnqueued"), (2, "JobClaimed")],
        (2, "claimed", Some(1_000)),
    )
    .await;
}

async fn claimed_job(pool: &PgPool) -> JobId {
    provision_committed_job_feed(pool).await;
    let job = JobId::new();
    let repository = PostgresEventRepository { pool: pool.clone() };
    repository
        .enqueue(JobSeed::new(job.clone(), "ack-lost", json!({}), 0))
        .await
        .unwrap();
    PostgresBackend { pool: pool.clone() }
        .claim(&job.to_string(), |read| {
            plan_test_claim(job.clone(), read, 0, 1_000, 2)
        })
        .await
        .unwrap();
    job
}

#[sqlx::test(migrations = false)]
async fn committed_renewal_without_acknowledgement_reports_unknown(pool: PgPool) {
    let job = claimed_job(&pool).await;
    let result = without_commit_response(&pool, 0, async |writer_pool| {
        PostgresEventRepository { pool: writer_pool }
            .renew_job(&job.to_string(), 2, 7_000)
            .await
    })
    .await;

    let Err(PostgresBackendError::Persistence(error)) = result else {
        panic!("expected an uncertain renewal, got {:?}", result.err());
    };
    assert_unknown_job_commit(error);
    assert_durable_job_write(
        pool,
        job,
        &[
            (1, "JobEnqueued"),
            (2, "JobClaimed"),
            (3, "JobLeaseRenewed"),
        ],
        (3, "claimed", Some(7_000)),
    )
    .await;
}

#[sqlx::test(migrations = false)]
async fn rejected_renewal_preserves_claim_and_head(pool: PgPool) {
    let job = claimed_job(&pool).await;
    sqlx::raw_sql(
        "CREATE FUNCTION reject_renewal() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN RAISE SQLSTATE '23514'; END $$;
         CREATE CONSTRAINT TRIGGER reject_renewal AFTER UPDATE ON job_queue_projection
         DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION reject_renewal();",
    )
    .execute(&pool)
    .await
    .unwrap();

    let error = PostgresEventRepository { pool: pool.clone() }
        .renew_job(&job.to_string(), 2, 7_000)
        .await
        .err()
        .expect("the constraint must reject commit");
    let PostgresBackendError::Sql(source) = error else {
        panic!("expected a definite rejection: {error:?}");
    };
    assert_eq!(
        source.as_database_error().unwrap().code().as_deref(),
        Some("23514")
    );
    assert_durable_job_write(
        pool,
        job,
        &[(1, "JobEnqueued"), (2, "JobClaimed")],
        (2, "claimed", Some(1_000)),
    )
    .await;
}

#[sqlx::test(migrations = false)]
async fn lost_settlement_acknowledgement_is_not_a_refusal(pool: PgPool) {
    provision_committed_job_feed(&pool).await;
    let jobs = event_sorcery::JobRuntime::build(PostgresBackend { pool: pool.clone() })
        .await
        .unwrap();
    let job = JobId::new();
    PostgresEventRepository { pool: pool.clone() }
        .enqueue(JobSeed::new(job.clone(), "ack-lost", json!({}), 0))
        .await
        .unwrap();
    let event_sorcery::JobClaimResult::Claimed(claim) = jobs
        .claim_job(job.clone(), "ack-lost", 0, 1000, 2)
        .await
        .unwrap()
    else {
        panic!("fixture must be claimed");
    };
    // Pass the queue startup COMMIT, then drop the settlement acknowledgement.
    let error = without_commit_response(&pool, 1, async |writer_pool| {
        let runtime = event_sorcery::JobRuntime::build(PostgresBackend { pool: writer_pool })
            .await
            .unwrap();
        runtime.acknowledge_job(claim.handle).await.unwrap_err()
    })
    .await;
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM public.events WHERE aggregate_id = $1 AND event_type = 'JobSucceeded'")
        .bind(job.to_string()).fetch_one(&pool).await.unwrap();
    assert_eq!(count, 1);
    let event_sorcery::JobRuntimeError::SettlementUnknown { job_id, source } = error else {
        panic!("expected an unknown settlement, got {error:?}");
    };
    assert_eq!(job_id, job);
    assert!(source.is::<crate::UnknownCommitOutcome>());
}

pub(crate) async fn without_commit_response<Output>(
    pool: &PgPool,
    commits_to_pass: usize,
    write: impl AsyncFnOnce(PgPool) -> Output,
) -> Output {
    let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
        .await
        .unwrap();
    let port = listener.local_addr().unwrap().port();
    let upstream = pool.connect_options();
    let options = PgConnectOptions::new()
        .host("127.0.0.1")
        .port(port)
        .username(upstream.get_username())
        .database(upstream.get_database().unwrap())
        .ssl_mode(PgSslMode::Disable);
    let exchange = async {
        let (client, _) = listener.accept().await.unwrap();
        let upstream_port = upstream.get_port();
        if let Some(directory) = upstream.get_socket() {
            let socket = directory.join(format!(".s.PGSQL.{upstream_port}"));
            lose_commit_response(
                client,
                UnixStream::connect(socket).await.unwrap(),
                commits_to_pass,
            )
            .await
        } else {
            let server = TcpStream::connect((upstream.get_host(), upstream_port))
                .await
                .unwrap();
            lose_commit_response(client, server, commits_to_pass).await
        }
    };
    let client = async {
        let pool = PgPoolOptions::new()
            .max_connections(1)
            .connect_with(options)
            .await
            .unwrap();
        write(pool).await
    };
    let (response, result) = timeout(
        Duration::from_secs(10),
        Box::pin(async { tokio::join!(exchange, client) }),
    )
    .await
    .expect("the commit exchange must finish");
    response.expect("PostgreSQL must send successful COMMIT before the connection closes");
    result
}

fn assert_unknown_job_commit(error: cqrs_es::persist::PersistenceError) {
    let cqrs_es::persist::PersistenceError::UnknownError(source) = error else {
        panic!("expected an unknown commit outcome: {error:?}");
    };
    source
        .downcast_ref::<crate::UnknownCommitOutcome>()
        .unwrap();
}

async fn assert_durable_job_write(
    pool: PgPool,
    job: JobId,
    expected_events: &[(usize, &str)],
    expected_queue: (i64, &str, Option<i64>),
) {
    let reader = PostgresEventRepository { pool };
    let CommittedHead::At(head) = reader.committed_head().await.unwrap() else {
        panic!("the committed transaction must advance the feed");
    };
    let limit = NonZeroUsize::new(expected_events.len() + 1).unwrap();
    let page = reader.read_committed(None, head, limit).await.unwrap();
    let job_key = job.to_string();
    assert_eq!(page.len(), expected_events.len());
    assert_eq!(page.last().unwrap().position, head);
    for (reference, &(sequence, event_type)) in page.iter().zip(expected_events) {
        assert_eq!(reference.stream.aggregate_type, "job");
        assert_eq!(reference.stream.aggregate_id, job_key);
        let event = reader.load_committed(reference).await.unwrap();
        assert_eq!(event.sequence, sequence);
        assert_eq!(event.event_type, event_type);
        if event_type == "JobEnqueued" {
            assert_eq!(event.payload["Enqueued"]["kind"], json!("ack-lost"));
        }
    }
    let event_count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM events WHERE aggregate_type = 'job' AND aggregate_id = $1",
    )
    .bind(&job_key)
    .fetch_one(&reader.pool)
    .await
    .unwrap();
    assert_eq!(usize::try_from(event_count).unwrap(), expected_events.len());
    let (version, status, lease): (i64, String, Option<i64>) = sqlx::query_as(
        "SELECT version, status, lease_until FROM job_queue_projection WHERE view_id = $1",
    )
    .bind(&job_key)
    .fetch_one(&reader.pool)
    .await
    .unwrap();
    assert_eq!((version, status.as_str(), lease), expected_queue);
}

/// Drop the selected successful COMMIT response in a loopback test.
async fn lose_commit_response(
    client: TcpStream,
    server: impl AsyncRead + AsyncWrite + Unpin,
    mut commits_to_pass: usize,
) -> io::Result<()> {
    let (mut requests, mut responses) = client.into_split();
    let (mut incoming, mut outgoing) = io::split(server);
    tokio::select! {
        result = io::copy(&mut requests, &mut outgoing) => {
            result?;
            Err(io::ErrorKind::UnexpectedEof.into())
        }
        result = async {
            loop {
                let tag = incoming.read_u8().await?;
                let length = incoming.read_u32().await?;
                let body_length = length.checked_sub(4).filter(|size| *size <= 1_048_576)
                    .ok_or(io::ErrorKind::InvalidData)?;
                let size = usize::try_from(body_length).map_err(io::Error::other)?;
                let mut body = vec![0; size];
                incoming.read_exact(&mut body).await?;
                if tag == b'C' && body == b"COMMIT\0" {
                    if commits_to_pass == 0 {
                        return Ok(());
                    }
                    commits_to_pass -= 1;
                }
                responses.write_u8(tag).await?;
                responses.write_u32(length).await?;
                responses.write_all(&body).await?;
            }
        } => result,
    }
}

pub(super) async fn wait_for_blocker(pool: &PgPool, waiter: i32, blocker: i32) {
    timeout(Duration::from_secs(5), async {
        loop {
            let blockers: Vec<i32> = sqlx::query_scalar("SELECT pg_blocking_pids($1)")
                .bind(waiter)
                .fetch_one(pool)
                .await
                .unwrap();
            if blockers.contains(&blocker) {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the expected PostgreSQL lock contention must occur");
}
