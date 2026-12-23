//! Lease renewal and fenced settlement of worker outcomes.
use apalis_core::error::BoxDynError;
use apalis_core::task::Task;
use chrono::{DateTime, TimeDelta, Utc};
use cqrs_es::AggregateError;
use futures_util::FutureExt;
use futures_util::future::BoxFuture;
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::time::error::Elapsed;
use tokio::time::{Instant, sleep, timeout, timeout_at};
use tokio_util::sync::CancellationToken;
use tower_layer::Layer;
use tower_service::Service;
use tracing::{error, warn};

use super::{Clock, Job, JobScheduleError, JobWorkerConfig};
use crate::job::{
    DeadReason, FailureDetail, JobCommand, JobContext, JobError, JobFailure, JobId, JobOutcome,
    JobState, Route, VerdictCodecError,
};
use crate::{
    EventBackend, LeaseRenewal, LifecycleError, PersistenceBackend, SendError, Store,
    WorkerSettlementError,
};

/// Holds a job's lease during execution and durably records its outcome.
/// Before Tower supplies the handler, the middleware has `()` in its place.
pub(super) struct AckService<Inner, Backend: EventBackend + PersistenceBackend> {
    inner: Inner,
    jobs: Arc<Store<JobState, Backend>>,
    backend: Backend,
    config: JobWorkerConfig,
    clock: Clock,
}

impl<Backend: EventBackend + PersistenceBackend> AckService<(), Backend> {
    pub(super) fn for_worker<J: Job>(worker: &super::EventStoreBackend<J, Backend>) -> Self {
        Self {
            inner: (),
            jobs: worker.runtime.jobs.clone(),
            backend: worker.runtime.backend.clone(),
            config: worker.config.clone(),
            clock: worker.clock.clone(),
        }
    }
}

impl<Inner, Backend: EventBackend + PersistenceBackend> Layer<Inner> for AckService<(), Backend> {
    type Service = AckService<Inner, Backend>;

    fn layer(&self, inner: Inner) -> Self::Service {
        AckService {
            inner,
            jobs: self.jobs.clone(),
            backend: self.backend.clone(),
            config: self.config.clone(),
            clock: self.clock.clone(),
        }
    }
}

#[derive(Clone, Copy)]
pub(super) struct InitialLeaseDeadline(pub(super) i64);

#[derive(Debug, thiserror::Error)]
#[error("job lease expired before execution")]
struct LeaseExpiredBeforeExecution;

impl<S, J, Backend> Service<Task<J>> for AckService<S, Backend>
where
    J: Job,
    Backend: EventBackend + PersistenceBackend,
    S: Service<Task<J>, Response = JobOutcome<()>>,
    S::Error: Into<BoxDynError> + Send + Sync + 'static,
    S::Future: Send + 'static,
{
    type Response = JobOutcome<()>;
    type Error = BoxDynError;
    type Future = BoxFuture<'static, Result<JobOutcome<()>, BoxDynError>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx).map_err(Into::into)
    }

    fn call(&mut self, task: Task<J>) -> Self::Future {
        let ctx = match task.data().get_checked::<JobContext>().cloned() {
            Ok(ctx) => ctx,
            Err(error) => {
                error!(?error, "job task is missing its claim context");
                return async move { Err(Box::new(error) as BoxDynError) }.boxed();
            }
        };

        if let Err(error) = self.config.validate_schedule() {
            error!(?error, "invalid worker schedule; refusing job execution");
            return async move { Err(Box::new(error) as BoxDynError) }.boxed();
        }

        let InitialLeaseDeadline(lease_until_ms) = match task.data().get_checked().copied() {
            Ok(deadline) => deadline,
            Err(error) => {
                error!(?error, "job task is missing its initial lease deadline");
                return async move { Err(Box::new(error) as BoxDynError) }.boxed();
            }
        };

        if lease_until_ms < self.clock.now().timestamp_millis() {
            warn!(job_id = %ctx.job_id, "job lease expired before execution");
            return async { Err(Box::new(LeaseExpiredBeforeExecution) as BoxDynError) }.boxed();
        }

        let jobs = self.jobs.clone();
        let backend = self.backend.clone();
        let config = self.config.clone();
        let clock = self.clock.clone();
        let run = self.inner.call(task);

        async move {
            if lease_until_ms < clock.now().timestamp_millis() {
                warn!(job_id = %ctx.job_id, "job lease expired before polling the handler");
                return Err(Box::new(LeaseExpiredBeforeExecution) as BoxDynError);
            }

            let lost = Arc::new(AtomicBool::new(false));
            let cancel = CancellationToken::new();
            // A dropped worker future must not keep its claim alive.
            let _cancel_on_drop = cancel.drop_guard_ref();
            let renew = tokio::spawn(renew_loop(
                backend,
                config.clone(),
                clock.clone(),
                ctx.clone(),
                cancel.clone(),
                lost.clone(),
            ));

            // Normalize to a single boxed-error result up front (the inner stack's
            // error type is apalis's BoxDynError, not a concrete Error), so the
            // ack and the returned future share one type.
            let result: Result<JobOutcome<()>, BoxDynError> =
                match timeout(config.execution_timeout, run).await {
                    Ok(Ok(outcome)) => Ok(outcome),
                    Ok(Err(error)) => Err(error.into()),
                    Err(_elapsed) => Err(FailureDetail::ExecutionTimeout {
                        limit: config.execution_timeout,
                    }
                    .into()),
                };

            let plan = ack_plan::<J>(&result);

            let settlement = if lost.load(Ordering::Relaxed) {
                warn!(
                    job_id = %ctx.job_id,
                    "lease lost during execution; re-claimer owns the outcome"
                );
                Ok(())
            } else {
                ack(&jobs, &config, &clock, &ctx, plan).await
            };

            cancel.cancel();
            let _ = renew.await;
            settlement?;

            result
        }
        .boxed()
    }
}

/// What the worker decided to record for a finished attempt.
enum AckPlan {
    /// Ran to success -> `Succeed`.
    Succeeded,
    /// Deferred (success): re-run after the delay -> `Reschedule`, no attempt.
    Deferred(Duration),
    /// Failed transiently with this error chain -> `RetrySchedule` or `Kill`.
    Failed(FailureDetail),
    /// Failed terminally ([`JobFailure::Terminal`]) -> immediate `Kill`, no
    /// retries.
    Rejected(FailureDetail),
}

/// Maps an execution result to its ack, recovering the [`JobFailure`]
/// classification from the type-erased tower error. An error that is not a
/// `JobFailure` (the execution timeout, middleware failures) is treated as
/// transient: only an explicit `Terminal` return skips the retry budget.
fn ack_plan<J: Job>(result: &Result<JobOutcome<()>, BoxDynError>) -> AckPlan {
    use AckPlan::{Deferred, Failed, Rejected, Succeeded};
    use FailureDetail::External;
    use JobFailure::{Terminal, Transient};
    use JobOutcome::{Defer, Done};

    match result {
        Ok(Done(())) => Succeeded,
        Ok(Defer(delay)) => Deferred(*delay),
        Err(error) => match error.downcast_ref::<JobFailure<J::Error>>() {
            Some(Terminal(_)) => Rejected(External(error_chain(&**error))),
            Some(Transient(_)) => Failed(External(error_chain(&**error))),
            None => Failed(
                error
                    .downcast_ref::<FailureDetail>()
                    .cloned()
                    .unwrap_or_else(|| External(error_chain(&**error))),
            ),
        },
    }
}

fn error_chain(error: &(dyn std::error::Error + 'static)) -> String {
    std::iter::successors(error.source(), |cause| cause.source())
        .fold(error.to_string(), |message, cause| {
            message + ": " + &cause.to_string()
        })
}

/// Records lease extensions for the same claim until it is cancelled, replaced,
/// or settled. Renewal advances the stream but not the claim sequence.
async fn renew_loop<Backend: EventBackend>(
    backend: Backend,
    config: JobWorkerConfig,
    clock: Clock,
    ctx: JobContext,
    cancel: CancellationToken,
    lost: Arc<AtomicBool>,
) {
    let job_id = ctx.job_id.to_string();

    loop {
        use LeaseRenewal::{Held, Lost};

        tokio::select! {
            biased;
            () = cancel.cancelled() => break,
            () = sleep(config.renew_interval) => {},
        }

        let new_lease = match schedule_time(&clock, config.lease_duration) {
            Ok(deadline) => deadline,
            Err(error) => {
                // Only the backend can establish ownership loss. Settlement still checks the fence.
                error!(?error, %job_id, "cannot represent the renewed lease deadline");
                break;
            }
        };

        // This cancels a pending pool wait, not necessarily a write already sent to the database.
        let renewal = tokio::select! {
            biased;
            () = cancel.cancelled() => break,
            renewal = backend.renew(&job_id, ctx.claim_seq, new_lease.timestamp_millis()) => renewal,
        };

        match renewal {
            Ok(Lost) => {
                error!(
                    job_id = %ctx.job_id,
                    claim_seq = ctx.claim_seq,
                    "lease lost; stopping renewal"
                );
                lost.store(true, Ordering::Relaxed);
                break;
            }
            Ok(Held) => {}
            Err(error) => {
                warn!(?error, "lease renewal transient error");
            }
        }
    }
}

pub(in crate::job) const SETTLEMENT_TIMEOUT: Duration = Duration::from_secs(5);
const SETTLEMENT_RETRY_DELAY: Duration = Duration::from_millis(50);

#[derive(Debug, thiserror::Error)]
#[error("job settlement timeout exceeds the monotonic clock range")]
pub(in crate::job) struct SettlementTimeoutOutOfRange;

#[derive(Debug, thiserror::Error)]
#[error("job settlement deadline elapsed")]
pub(in crate::job) struct SettlementDeadlineElapsed;

impl From<Elapsed> for SettlementDeadlineElapsed {
    fn from(_: Elapsed) -> Self {
        Self
    }
}

#[derive(Debug, thiserror::Error)]
#[error("could not encode verdict for job {job_id}")]
struct VerdictEncodingError {
    job_id: JobId,
    #[source]
    source: Arc<VerdictCodecError>,
}

/// Sends a fenced [`JobCommand`] and retries within the configured settlement
/// budget. The command's claim ID rejects a replacement claim. A concurrent
/// renewal can advance the stream without changing ownership, so a version
/// conflict re-evaluates the command.
async fn ack<Backend: EventBackend + PersistenceBackend>(
    jobs: &Store<JobState, Backend>,
    config: &JobWorkerConfig,
    clock: &Clock,
    ctx: &JobContext,
    plan: AckPlan,
) -> Result<(), BoxDynError> {
    let command = match ctx.verdict.get() {
        Some(Ok(verdict)) => JobCommand::Record {
            claim_id: ctx.claim_id.clone(),
            verdict: verdict.clone(),
        },
        Some(Err(source)) => {
            return Err(VerdictEncodingError {
                job_id: ctx.job_id.clone(),
                source: Arc::clone(source),
            }
            .into());
        }
        None => ack_command(config, clock, ctx, plan)?,
    };

    let settled = settled_outcome(&command, ctx.route.as_ref());

    let deadline = Instant::now()
        .checked_add(config.settlement_timeout)
        .ok_or(SettlementTimeoutOutOfRange)?;

    retry_settlement(deadline, ctx.job_id.clone(), settled, || {
        let command = command.clone();
        settlement_attempt(jobs, &ctx.job_id, command, deadline)
    })
    .await
}

async fn retry_settlement<Attempt>(
    deadline: Instant,
    job_id: JobId,
    settled: SettledOutcome,
    mut send: impl FnMut() -> Attempt + Send,
) -> Result<(), BoxDynError>
where
    Attempt: Future<Output = Result<SettlementVerdict, SettlementDeadlineElapsed>> + Send,
{
    loop {
        use SettlementVerdict::{Applied, Fenced, Rejected, TimedOut, Transient, Unconfirmed};

        match send().await? {
            Applied => return Ok(()),
            Fenced => {
                report_fenced_settlement(&job_id, settled);
                return Ok(());
            }
            Transient(error) => {
                if timeout_at(deadline, sleep(SETTLEMENT_RETRY_DELAY))
                    .await
                    .is_err()
                    || Instant::now() >= deadline
                {
                    return Err(error);
                }

                warn!(?error, %job_id, "ack transient error; retrying settlement");
            }
            TimedOut(elapsed) => return Err(Box::new(elapsed)),
            Unconfirmed(error) => return Err(error),
            Rejected(error) => {
                use WorkerSettlementError::InvalidVerdict;

                let refusal = match error {
                    AggregateError::UserError(LifecycleError::Apply(JobError::InvalidVerdict(
                        _,
                    ))) => InvalidVerdict {
                        job_id,
                        source: Box::new(error),
                    },
                    _ => WorkerSettlementError::Rejected {
                        job_id,
                        source: Box::new(error),
                    },
                };

                return Err(Box::new(refusal));
            }
        }
    }
}

/// How one settlement attempt against the job aggregate resolved.
///
/// Both the native worker's ack and the language-neutral facade classify their
/// settlement through this single mapping, so the fence -- the event-sourced
/// evidence that a re-claimer owns the outcome -- can never mean one thing on
/// one path and something else on the other.
pub(in crate::job) enum SettlementVerdict {
    /// The outcome event was persisted.
    Applied,
    /// A newer claim owns the job, so no outcome event was persisted.
    Fenced,
    /// The transaction failed for a reason that resending can still resolve.
    Transient(Box<dyn std::error::Error + Send + Sync>),
    /// The send was cancelled without knowing whether the transaction committed.
    TimedOut(Elapsed),
    /// Persistence returned an unexpected error; the result cannot be confirmed.
    Unconfirmed(BoxDynError),
    /// The aggregate refused the command; resending cannot help.
    Rejected(SendError<JobState>),
}

/// Whether the settlement being fenced would mean the job ran twice.
#[derive(Clone, Copy)]
pub(in crate::job) enum SettledOutcome {
    /// The job ran to success, so a re-claimer will execute it again.
    Succeeded,
    /// The job did not succeed, so a re-claimer repeating it is expected.
    Unsuccessful,
    /// Another claim owns delivery of an already durable decision.
    Delivery,
}

pub(in crate::job) async fn settlement_attempt<Backend: EventBackend + PersistenceBackend>(
    jobs: &Store<JobState, Backend>,
    job_id: &JobId,
    command: JobCommand,
    deadline: Instant,
) -> Result<SettlementVerdict, SettlementDeadlineElapsed> {
    retry_settlement_conflicts(deadline, || jobs.send(job_id, command.clone())).await
}

async fn retry_settlement_conflicts<Attempt>(
    deadline: Instant,
    mut send: impl FnMut() -> Attempt + Send,
) -> Result<SettlementVerdict, SettlementDeadlineElapsed>
where
    Attempt: Future<Output = Result<(), SendError<JobState>>> + Send,
{
    loop {
        use AggregateError::{
            AggregateConflict, DatabaseConnectionError, UnexpectedError, UserError,
        };

        use SettlementVerdict::{Applied, Fenced, Rejected, TimedOut, Transient, Unconfirmed};

        if Instant::now() >= deadline {
            return Err(SettlementDeadlineElapsed);
        }

        // Expiry between attempts is safe to retry. Cancelling a send is not.
        let result = match timeout_at(deadline, send()).await {
            Ok(result) => result,
            Err(elapsed) => return Ok(TimedOut(elapsed)),
        };

        match result {
            Ok(()) => return Ok(Applied),
            Err(UserError(LifecycleError::Apply(JobError::Fenced))) => return Ok(Fenced),
            Err(AggregateConflict) => {
                timeout_at(deadline, sleep(SETTLEMENT_RETRY_DELAY)).await?;
            }
            Err(DatabaseConnectionError(error)) => return Ok(Transient(error)),
            Err(UnexpectedError(error)) => return Ok(Unconfirmed(error)),
            Err(error) => return Ok(Rejected(error)),
        }
    }
}

pub(in crate::job) fn settled_outcome(
    command: &JobCommand,
    route: Option<&Route>,
) -> SettledOutcome {
    use crate::job::Verdict::Success;
    use JobCommand::{Kill, Record, Reschedule, RetrySchedule, Succeed};
    use SettledOutcome::{Delivery, Succeeded, Unsuccessful};

    if matches!(route, Some(Route::Delivery(_))) {
        return Delivery;
    }
    match command {
        Succeed { .. }
        | Record {
            verdict: Success(_),
            ..
        } => Succeeded,
        Record { .. } | RetrySchedule { .. } | Reschedule { .. } | Kill { .. } => Unsuccessful,
    }
}

pub(in crate::job) fn report_fenced_settlement(job_id: &JobId, settled: SettledOutcome) {
    use SettledOutcome::{Delivery, Succeeded, Unsuccessful};

    match settled {
        Delivery => {
            warn!(%job_id, "delivery fenced; a re-claimer owns the sealed verdict");
        }
        Succeeded => {
            error!(%job_id, "DOUBLE-EXECUTION RISK: job succeeded but a re-claimer owns the outcome");
        }
        Unsuccessful => {
            warn!(%job_id, "settlement fenced; a re-claimer owns the outcome");
        }
    }
}

fn ack_command(
    config: &JobWorkerConfig,
    clock: &Clock,
    ctx: &JobContext,
    plan: AckPlan,
) -> Result<JobCommand, JobScheduleError> {
    if matches!(ctx.route, Some(Route::Delivery(_))) && matches!(plan, AckPlan::Failed(_)) {
        return Ok(JobCommand::Reschedule {
            claim_id: ctx.claim_id.clone(),
            run_at: schedule_time(clock, ctx.delivery.retry_delay)?,
        });
    }

    let error_text = match plan {
        AckPlan::Succeeded => {
            return Ok(JobCommand::Succeed {
                claim_id: ctx.claim_id.clone(),
            });
        }
        AckPlan::Deferred(delay) => {
            return Ok(JobCommand::Reschedule {
                claim_id: ctx.claim_id.clone(),
                run_at: schedule_time(clock, delay)?,
            });
        }
        AckPlan::Rejected(error_text) => {
            return Ok(JobCommand::Kill {
                claim_id: ctx.claim_id.clone(),
                reason: DeadReason::Rejected,
                error: error_text,
            });
        }
        AckPlan::Failed(error_text) => error_text,
    };

    let failed = ctx
        .attempt
        .checked_add(1)
        .ok_or(JobScheduleError::AttemptOverflow)?;

    if failed >= config.max_attempts {
        return Ok(JobCommand::Kill {
            claim_id: ctx.claim_id.clone(),
            reason: DeadReason::RetriesExhausted,
            error: error_text,
        });
    }

    let run_at = schedule_time(clock, config.backoff.delay(ctx.attempt)?)?;
    Ok(JobCommand::RetrySchedule {
        claim_id: ctx.claim_id.clone(),
        run_at,
        attempt: failed,
        error: error_text,
    })
}

fn schedule_time(clock: &Clock, delay: Duration) -> Result<DateTime<Utc>, JobScheduleError> {
    let delta = TimeDelta::from_std(delay)?;
    clock
        .now()
        .checked_add_signed(delta)
        .ok_or(JobScheduleError::TimestampOverflow)
}

#[cfg(test)]
mod tests {
    use serde::{Deserialize, Serialize};
    use std::future::ready;
    use std::task::Poll;
    use tokio::time::advance;

    use super::*;
    use crate::job::{ClaimId, JobStatus, Verdict};

    #[test]
    fn delivery_failure_keeps_the_claim_fence_and_ignores_the_execution_budget() {
        use JobCommand::{Kill, Reschedule};
        use Route::{Delivery, Independent};

        let clock = Clock::from_fn(|| DateTime::UNIX_EPOCH);
        let config = JobWorkerConfig::default();
        let ctx = JobContext {
            claim_id: ClaimId::new(),
            attempt: config.max_attempts - 1,
            delivery: crate::DeliveryPolicy {
                retry_delay: Duration::from_secs(17),
                ..config.delivery
            },
            route: Some(Delivery(Verdict::Success(42.into()))),
            ..JobContext::default()
        };

        let limit = config.execution_timeout;
        let failure = || AckPlan::Failed(FailureDetail::ExecutionTimeout { limit });
        let command = ack_command(&config, &clock, &ctx, failure()).unwrap();

        let Reschedule { claim_id, run_at } = command else {
            panic!("delivery must retry without another execution: {command:?}");
        };

        assert_eq!(claim_id, ctx.claim_id);
        assert_eq!(run_at, DateTime::UNIX_EPOCH + TimeDelta::seconds(17));

        let ctx = JobContext {
            route: Some(Independent),
            ..ctx
        };

        assert!(matches!(
            ack_command(&config, &clock, &ctx, failure()).unwrap(),
            Kill { claim_id, reason: DeadReason::RetriesExhausted, error }
                if claim_id == ctx.claim_id && error == FailureDetail::ExecutionTimeout { limit }
        ));
    }

    #[tokio::test(start_paused = true)]
    async fn conflict_followed_by_a_reclaim_stops_settlement_at_the_fence() {
        use AggregateError::{AggregateConflict, UserError};

        let deadline = Instant::now() + Duration::from_secs(1);
        let mut attempts = 0;
        let verdict = retry_settlement_conflicts(deadline, || {
            attempts += 1;
            ready(Err(match attempts {
                1 => AggregateConflict,
                2 => UserError(LifecycleError::Apply(JobError::Fenced)),
                _ => panic!("a stale owner must not retry"),
            }))
        })
        .await
        .unwrap();

        assert!(matches!(verdict, SettlementVerdict::Fenced));
        assert_eq!(attempts, 2);
    }

    #[test]
    #[tracing_test::traced_test]
    fn fenced_diagnostics_distinguish_execution_from_delivery() {
        use crate::job::JobCommand::{Record, Succeed};
        use crate::job::Route::{Delivery, Entity};
        use crate::job::Verdict::{Rejected, Success};

        let record = |verdict| Record {
            claim_id: ClaimId::new(),
            verdict,
        };

        let success = Success(serde_json::Value::Null);
        let rejection = Rejected(serde_json::Value::Null);
        let ack = Succeed {
            claim_id: ClaimId::new(),
        };

        for (command, route, level, message) in [
            (record(success), Entity, "ERROR", "DOUBLE-EXECUTION RISK"),
            (
                record(rejection.clone()),
                Entity,
                "WARN",
                "settlement fenced",
            ),
            (ack, Delivery(rejection), "WARN", "delivery fenced"),
        ] {
            let id = JobId::new();
            report_fenced_settlement(&id, settled_outcome(&command, Some(&route)));
            logs_assert(|lines| {
                let field = format!("job_id={id}");
                if lines.iter().any(|line| {
                    line.contains(level) && line.contains(message) && line.contains(&field)
                }) {
                    Ok(())
                } else {
                    Err(format!("expected {level} {message} for {field}: {lines:?}"))
                }
            });
        }
    }

    #[tokio::test(start_paused = true)]
    async fn settlement_does_not_retry_if_worker_resumes_past_deadline() {
        let deadline = Instant::now() + Duration::from_millis(100);
        let mut attempts = 0;
        let settlement =
            retry_settlement(deadline, JobId::new(), SettledOutcome::Succeeded, || {
                attempts += 1;
                ready(Ok(if attempts == 1 {
                    SettlementVerdict::Transient(std::io::Error::other("first attempt").into())
                } else {
                    SettlementVerdict::Applied
                }))
            });

        tokio::pin!(settlement);
        assert!(futures_util::poll!(&mut settlement).is_pending());
        advance(Duration::from_millis(101)).await;
        let Poll::Ready(Err(error)) = futures_util::poll!(&mut settlement) else {
            panic!("expired settlement must return its last transient failure");
        };

        assert_eq!(
            error.downcast_ref::<std::io::Error>().unwrap().to_string(),
            "first attempt"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn unexpected_settlement_error_is_returned_without_retry() {
        let deadline = Instant::now() + Duration::from_millis(100);
        let mut attempts = 0;
        let error = retry_settlement(deadline, JobId::new(), SettledOutcome::Succeeded, || {
            attempts += 1;
            retry_settlement_conflicts(deadline, || {
                ready(Err(AggregateError::UnexpectedError(
                    std::io::Error::from(std::io::ErrorKind::ConnectionReset).into(),
                )))
            })
        })
        .await
        .unwrap_err();

        assert_eq!(attempts, 1);
        assert_eq!(
            error.downcast_ref::<std::io::Error>().unwrap().kind(),
            std::io::ErrorKind::ConnectionReset
        );
    }

    #[tokio::test(start_paused = true)]
    async fn settlement_retries_after_backoff_with_budget_remaining() {
        let deadline = Instant::now() + Duration::from_millis(100);
        let mut attempts = 0;
        retry_settlement(deadline, JobId::new(), SettledOutcome::Succeeded, || {
            attempts += 1;
            ready(Ok(if attempts == 1 {
                SettlementVerdict::Transient(std::io::Error::other("first attempt").into())
            } else {
                SettlementVerdict::Applied
            }))
        })
        .await
        .unwrap();
        assert_eq!(attempts, 2);
    }

    #[tokio::test(start_paused = true)]
    async fn settlement_conflict_does_not_retry_after_deadline() {
        let deadline = Instant::now() + Duration::from_millis(100);
        let mut attempts = 0;

        let settlement = retry_settlement_conflicts(deadline, || {
            attempts += 1;

            ready(if attempts == 1 {
                Err(AggregateError::AggregateConflict)
            } else {
                Ok(())
            })
        });

        tokio::pin!(settlement);

        assert!(futures_util::poll!(&mut settlement).is_pending());

        advance(Duration::from_millis(101)).await;

        assert!(matches!(
            futures_util::poll!(&mut settlement),
            Poll::Ready(Err(SettlementDeadlineElapsed))
        ));
    }

    #[derive(Clone, Debug, PartialEq, Serialize, Deserialize, thiserror::Error)]
    #[error("external system said no")]
    struct TestPerformError;

    #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
    struct FallibleJob;

    impl Job for FallibleJob {
        type Input = ();
        type Output = ();
        type Error = TestPerformError;

        type Id = u64;
        const KIND: &'static str = "fallible-job";

        fn check(
            &self,
            _: &JobContext,
            _input: &Self::Input,
        ) -> impl Future<Output = Result<JobStatus<()>, JobFailure<TestPerformError>>> + Send
        {
            std::future::ready(Ok(JobStatus::NotStarted))
        }

        fn perform(
            &self,
            _ctx: &JobContext,
            _input: &(),
        ) -> impl Future<Output = Result<JobOutcome<()>, JobFailure<TestPerformError>>> + Send
        {
            ready(Err(JobFailure::Terminal(TestPerformError)))
        }
    }

    #[test]
    fn ack_plan_maps_failure_classification() {
        let terminal: Result<JobOutcome<()>, BoxDynError> =
            Err(Box::new(JobFailure::Terminal(TestPerformError)));

        assert!(matches!(
            ack_plan::<FallibleJob>(&terminal),
            AckPlan::Rejected(_)
        ));

        let transient: Result<JobOutcome<()>, BoxDynError> =
            Err(Box::new(JobFailure::Transient(TestPerformError)));

        assert!(matches!(
            ack_plan::<FallibleJob>(&transient),
            AckPlan::Failed(_)
        ));

        let limit = Duration::from_secs(1);
        let timeout = Err(FailureDetail::ExecutionTimeout { limit }.into());
        assert!(matches!(
            ack_plan::<FallibleJob>(&timeout),
            AckPlan::Failed(FailureDetail::ExecutionTimeout { limit: actual }) if actual == limit
        ));

        // Unclassified middleware errors are retryable even when their text looks like a timeout.
        let external = Err(std::io::Error::other("job execution exceeded 1s").into());
        assert!(matches!(
            ack_plan::<FallibleJob>(&external),
            AckPlan::Failed(FailureDetail::External(message)) if message == "job execution exceeded 1s"
        ));
    }
}
