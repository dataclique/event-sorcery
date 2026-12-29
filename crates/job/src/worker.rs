//! Worker configuration, registration, execution, and Apalis queue integration.
pub(super) mod acknowledgement;
mod polling;

use apalis_core::backend::finalize::Ephemeral;
use apalis_core::backend::{Backend, BackendConfig};
#[cfg(feature = "test-support")]
use apalis_core::error::BoxDynError;
use apalis_core::monitor::Monitor;
use apalis_core::task::Task;
use apalis_core::task::data::MissingDataError;
use apalis_core::task::from_request::FromRequest;
use apalis_core::worker::builder::WorkerBuilder;
use apalis_core::worker::context::WorkerContext;
use backon::{BackoffBuilder, ExponentialBuilder};
use chrono::{DateTime, TimeDelta, Utc};
use futures_util::StreamExt;
use futures_util::stream::{self, BoxStream};
use std::any::TypeId;
use std::future::{Future, ready};
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;
use tower::limit::ConcurrencyLimitLayer;
#[cfg(feature = "test-support")]
use tower::{Layer, Service, ServiceExt};
use tower_layer::Stack;

use event_sorcery_core::Never;

use crate::delivery::Recipients;
use crate::dispatch::deliver_recorded;
use crate::job::{JobFailure, Route, WorkerId, WorkerName};
use crate::{
    DeliveryPolicy, Job, JobContext, JobOutcome, JobRuntime, JobStatus, PersistenceBackend,
};
use acknowledgement::{AckService, SETTLEMENT_TIMEOUT};
use polling::{JobPoller, poll_jobs};

/// Tuning for a job worker. Defaults target a single-host bot with sub-second
/// pickup; see the spec for the rationale behind each bound.
#[derive(Clone, Debug)]
pub struct WorkerConfig {
    /// Idle poll cadence.
    pub poll_interval: Duration,
    /// Candidates examined per poll tick.
    pub scan_limit: i64,
    /// Max jobs executing at once (mandatory backpressure that gates claiming).
    pub max_concurrency: usize,
    /// How long a claim is valid before another worker may steal it.
    pub lease_duration: Duration,
    /// How often a live worker renews its lease (well below `lease_duration`).
    pub renew_interval: Duration,
    /// Hard cap on a single `perform` invocation.
    pub execution_timeout: Duration,
    /// Total elapsed-time budget for native settlement, including retries and backoff.
    pub settlement_timeout: Duration,
    /// Recorded-failure budget before a job is dead-lettered.
    pub max_attempts: u32,
    /// Lifetime-claim ceiling (much larger than `max_attempts`) bounding a
    /// crash/hang loop that never records an outcome.
    pub max_claims: u32,
    /// Exponential backoff for retries.
    pub backoff: Backoff,
    /// Deferrals after a failed verdict delivery to the origin entity.
    pub delivery: DeliveryPolicy,
}

impl WorkerConfig {
    fn validate_schedule(&self) -> Result<(), JobScheduleError> {
        if self.max_claims == 0 {
            return Err(JobScheduleError::ZeroClaimBudget);
        }
        if self.lease_duration < Duration::from_millis(1) {
            return Err(JobScheduleError::LeaseTooShort);
        }
        TimeDelta::from_std(self.lease_duration)?;
        self.backoff.validate()
    }
}

impl Default for WorkerConfig {
    fn default() -> Self {
        Self {
            poll_interval: Duration::from_millis(250),
            scan_limit: 16,
            max_concurrency: 8,
            lease_duration: Duration::from_secs(30),
            renew_interval: Duration::from_secs(10),
            execution_timeout: Duration::from_mins(5),
            settlement_timeout: SETTLEMENT_TIMEOUT,
            max_attempts: 5,
            max_claims: 50,
            backoff: Backoff::default(),
            delivery: DeliveryPolicy::default(),
        }
    }
}

/// Exponential backoff with a cap, indexed on the failed-attempt count.
#[derive(Clone, Debug)]
pub struct Backoff {
    /// Delay for the first retry.
    pub base: Duration,
    /// Finite, unitless per-attempt multiplier, at least one.
    pub factor: f32,
    /// Maximum delay.
    pub cap: Duration,
}

impl Default for Backoff {
    fn default() -> Self {
        Self {
            base: Duration::from_secs(1),
            factor: 2.0,
            cap: Duration::from_mins(5),
        }
    }
}

impl Backoff {
    const MAX_RETRY_INDEX: u32 = 32;

    /// Checks that delay generation fits the durable scheduling contract.
    pub fn validate(&self) -> Result<(), JobScheduleError> {
        if !self.factor.is_finite() || self.factor < 1.0 {
            return Err(JobScheduleError::InvalidFactor {
                factor: self.factor,
            });
        }
        let _maximum_delta = TimeDelta::from_std(self.cap)?;
        let minimum = self.base.min(self.cap);
        if self.factor <= 1.0 || minimum.is_zero() || minimum == self.cap {
            return Ok(());
        }

        for (index, current) in (0..=Self::MAX_RETRY_INDEX).zip(self.delays()) {
            if current >= self.cap || index == Self::MAX_RETRY_INDEX {
                return Ok(());
            }

            // backon saturates overflow before applying the configured cap.
            // Check only the multiplications needed to reach the next retry.
            Duration::try_from_secs_f32(current.as_secs_f32() * self.factor)?;
        }

        Err(JobScheduleError::Exhausted)
    }

    fn delay(&self, attempt: u32) -> Result<Duration, JobScheduleError> {
        self.validate()?;
        if self.factor <= 1.0 {
            return Ok(self.base.min(self.cap));
        }
        let index = usize::try_from(attempt.min(Self::MAX_RETRY_INDEX))?;
        self.delays().nth(index).ok_or(JobScheduleError::Exhausted)
    }

    fn delays(&self) -> impl Iterator<Item = Duration> {
        ExponentialBuilder::default()
            .with_min_delay(self.base.min(self.cap))
            .with_max_delay(self.cap)
            .with_factor(self.factor)
            .without_max_times()
            .build()
    }
}

/// Injectable timestamp source for job eligibility, lease and retry decisions.
#[derive(Clone)]
pub struct Clock(Arc<dyn Fn() -> DateTime<Utc> + Send + Sync>);

impl Clock {
    /// The real system clock.
    #[must_use]
    pub fn system() -> Self {
        Self(Arc::new(Utc::now))
    }

    /// A fixed-function clock for tests.
    #[must_use]
    pub fn from_fn(now: impl Fn() -> DateTime<Utc> + Send + Sync + 'static) -> Self {
        Self(Arc::new(now))
    }

    fn now(&self) -> DateTime<Utc> {
        let Self(now) = self;
        now()
    }
}

impl std::fmt::Debug for Clock {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("Clock")
    }
}

/// Register a job using the execution path inferred from its implementation.
#[doc(hidden)]
pub fn register<J: Job, StoreBackend: PersistenceBackend + Unpin>(
    monitor: Monitor,
    runtime: JobRuntime<StoreBackend>,
    config: WorkerConfig,
    clock: Clock,
    input: J::Input,
) -> Monitor {
    let input = Arc::new(input);

    monitor.register(move |index| {
        let name = format!("{}-{index}", J::KIND);
        let queue = Queue::<J, _>::configured(
            runtime.clone(),
            WorkerName::new(&name),
            config.clone(),
            clock.clone(),
            |route| route.is_some() || TypeId::of::<J::Id>() == TypeId::of::<Never>(),
        );

        WorkerBuilder::new(name)
            .backend(queue)
            .data(input.clone())
            .data(runtime.recipients.clone())
            .build(
                |job: J, context, input: JobInput<J::Input>, recipients: JobInput<Recipients>| {
                    execute(job, context, input.0, recipients.0)
                },
            )
    })
}

/// Register jobs with their operation dependencies, omitting unit inputs.
///
/// Supports either the default configuration (`worker!(JobA => dep, JobB)`)
/// returning a closure `|runtime| -> Monitor`, or an explicit runtime,
/// [`WorkerConfig`], and [`Clock`]:
/// `worker!(runtime, config, clock, { JobA => dep, JobB => () })`.
#[macro_export]
macro_rules! worker {
    (@input) => { () };
    (@input $input:expr) => { $input };
    ($runtime:expr, $config:expr, $clock:expr, { $($job:ty => $input:expr),+ $(,)? }) => {{
        let runtime = $runtime;
        let config = $config;
        let clock = $clock;
        let monitor = $crate::__worker::Monitor::new();
        $(
            let monitor = $crate::__worker::register::<$job, _>(
                monitor,
                ::std::clone::Clone::clone(&runtime),
                ::std::clone::Clone::clone(&config),
                ::std::clone::Clone::clone(&clock),
                $input,
            );
        )+
        monitor
    }};
    ($($job:ty $(=> $input:expr)?),+ $(,)?) => {
        move |runtime| $crate::worker!(
            runtime, $crate::WorkerConfig::default(), $crate::Clock::system(), {
                $($job => $crate::worker!(@input $($input)?)),+
            }
        )
    };
}

/// Configuration or arithmetic failure while preparing a durable job schedule.
#[derive(Debug, thiserror::Error)]
pub enum JobScheduleError {
    /// No durable claim can be made with a zero budget.
    #[error("worker requires at least one claim")]
    ZeroClaimBudget,
    /// The lease would be zero in the persisted timestamp resolution.
    #[error("worker lease must last at least one millisecond")]
    LeaseTooShort,
    /// The configured multiplier cannot define a finite, nondecreasing schedule.
    #[error("invalid exponential backoff factor: {factor}")]
    InvalidFactor {
        /// Configured unitless retry multiplier.
        factor: f32,
    },
    /// Scaling a delay would exceed the supported duration range.
    #[error("exponential backoff scaling is outside the duration range")]
    BackoffScale(#[from] std::time::TryFromFloatSecsError),
    /// A delay cannot be represented by the persisted timestamp arithmetic.
    #[error("job delay is outside the timestamp duration range")]
    DelayOutOfRange(#[from] chrono::OutOfRangeError),
    /// The bounded retry index cannot be represented on this platform.
    #[error("job retry index is outside the platform range")]
    RetryIndex(#[from] std::num::TryFromIntError),
    /// The configured delay iterator ended before the selected retry index.
    #[error("job retry schedule exhausted before its selected attempt")]
    Exhausted,
    /// Adding a valid delay would exceed the timestamp range.
    #[error("job retry timestamp is outside the supported range")]
    TimestampOverflow,
    /// Another recorded failure cannot be represented by the attempt counter.
    #[error("job failure counter is exhausted")]
    AttemptOverflow,
}

#[cfg(feature = "test-support")]
pub fn test_job_poller<J: Job<Id = Never>, StoreBackend: PersistenceBackend>(
    runtime: JobRuntime<StoreBackend>,
    config: WorkerConfig,
    clock: Clock,
) -> impl Backend<Task = Task<J>, Error = JobScheduleError> {
    Queue::configured(
        runtime,
        WorkerName::new(J::KIND),
        config,
        clock,
        Route::for_standalone,
    )
}

#[cfg(feature = "test-support")]
pub async fn process_test_task<J: Job<Id = Never>, StoreBackend: PersistenceBackend>(
    runtime: &JobRuntime<StoreBackend>,
    task: Task<J>,
    config: WorkerConfig,
    clock: Clock,
    handler: impl Service<
        Task<J>,
        Response = JobOutcome<()>,
        Error: Into<BoxDynError> + Send + Sync + 'static,
        Future: Send + 'static,
    >,
) -> Result<JobOutcome<()>, BoxDynError> {
    Queue::<J, _>::configured(
        runtime.clone(),
        WorkerName::new(J::KIND),
        config,
        clock,
        Route::for_standalone,
    )
    .middleware(&mut WorkerContext::new(J::KIND))
    .layer(handler)
    .oneshot(task)
    .await
}

/// Event-sourced queue stream for a single job type `J` over a [`PersistenceBackend`].
struct Queue<J: Job, StoreBackend: PersistenceBackend> {
    runtime: JobRuntime<StoreBackend>,
    config: WorkerConfig,
    clock: Clock,
    tasks: BoxStream<'static, Task<J>>,
}

impl<J: Job, StoreBackend: PersistenceBackend> Queue<J, StoreBackend> {
    fn configured(
        runtime: JobRuntime<StoreBackend>,
        name: WorkerName,
        config: WorkerConfig,
        clock: Clock,
        accepts: fn(Option<&Route>) -> bool,
    ) -> Self {
        let poller = JobPoller {
            accepts,
            runtime: runtime.clone(),
            worker_id: WorkerId::new(name),
            config: config.clone(),
            clock: clock.clone(),
        };

        Self {
            runtime,
            config,
            clock,
            tasks: poll_jobs::<J, StoreBackend>(poller),
        }
    }
}

impl<J: Job, StoreBackend: PersistenceBackend> Backend for Queue<J, StoreBackend> {
    type Task = Task<J>;
    type Error = JobScheduleError;

    fn poll_ready(
        &mut self,
        _cx: &mut Context<'_>,
        _worker: &WorkerContext,
    ) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(self.config.validate_schedule())
    }

    fn poll_next(
        &mut self,
        cx: &mut Context<'_>,
        _worker: &WorkerContext,
    ) -> Poll<Option<Result<Self::Task, Self::Error>>> {
        if let Err(error) = self.config.validate_schedule() {
            return Poll::Ready(Some(Err(error)));
        }
        self.tasks.poll_next_unpin(cx).map(|task| task.map(Ok))
    }

    fn poll_close(
        &mut self,
        _cx: &mut Context<'_>,
        _worker: &WorkerContext,
    ) -> Poll<Result<(), Self::Error>> {
        self.tasks = stream::empty().boxed();
        Poll::Ready(Ok(()))
    }
}

impl<J: Job, StoreBackend: PersistenceBackend> BackendConfig for Queue<J, StoreBackend> {
    type Args = J;
    type Id = String;
    // Tasks are already decoded; the event store and AckService own durability.
    type Kind = Ephemeral;
    type Config = WorkerConfig;
    type Layer = Stack<AckService<(), StoreBackend>, ConcurrencyLimitLayer>;

    fn config(&self) -> &Self::Config {
        &self.config
    }

    fn middleware(&mut self, _worker: &mut WorkerContext) -> Self::Layer {
        Stack::new(
            AckService::for_worker(self),
            ConcurrencyLimitLayer::new(self.config.max_concurrency),
        )
    }
}

/// Extracts the claim-time [`JobContext`] into the task handler, so `perform`
/// receives the job's durable identity alongside its input.
impl<Args> FromRequest<Task<Args>> for JobContext {
    type Error = MissingDataError;

    fn from_request(task: &Task<Args>) -> impl Future<Output = Result<Self, Self::Error>> + Send {
        ready(task.data().get_checked::<Self>().cloned())
    }
}

/// Owned dependency extraction without requiring the task's job to be `Sync`.
struct JobInput<Input>(Arc<Input>);

impl<Args, Input: Send + Sync + 'static> FromRequest<Task<Args>> for JobInput<Input> {
    type Error = MissingDataError;

    fn from_request(task: &Task<Args>) -> impl Future<Output = Result<Self, Self::Error>> + Send {
        ready(task.data().get_checked::<Arc<Input>>().cloned().map(Self))
    }
}

pub(crate) async fn execute<J: Job>(
    job: J,
    ctx: JobContext,
    input: Arc<J::Input>,
    recipients: Arc<Recipients>,
) -> Result<JobOutcome<()>, JobFailure<J::Error>> {
    if let Some(Route::Delivery(verdict)) = &ctx.route {
        return Ok(deliver_recorded::<J>(&ctx, &recipients, verdict).await);
    }

    let outcome = run_job(job, ctx.clone(), &input).await;
    if ctx.route.is_none() {
        use JobOutcome::{Defer, Done};

        return outcome.map(|result| match result {
            Done(_) => Done(()),
            Defer(delay) => Defer(delay),
        });
    }

    ctx.record(outcome)
}

async fn run_job<J: Job>(
    job: J,
    ctx: JobContext,
    input: &J::Input,
) -> Result<JobOutcome<J::Output>, JobFailure<J::Error>> {
    use JobOutcome::{Defer, Done};
    use JobStatus::{Completed, NotStarted, Unknown};

    let handler = ctx.handler_context();
    if !ctx.is_first_execution() {
        match job.check(&handler, input).await? {
            Completed(output) => return Ok(Done(output)),
            Unknown(delay) => return Ok(Defer(delay)),
            NotStarted => {}
        }
    }

    job.perform(&handler, input).await
}

#[cfg(test)]
mod tests {
    use apalis_core::task::builder::TaskBuilder;
    use proptest::prelude::*;
    use std::any::type_name;

    use super::*;

    #[tokio::test]
    async fn handler_extraction_requires_the_registered_input_type_and_claim_context() {
        use MissingDataError::NotFound;

        let input = Arc::new(String::from("tenant"));
        let task = TaskBuilder::new(()).data(Arc::clone(&input)).build();
        let JobInput(actual) = JobInput::<String>::from_request(&task).await.unwrap();
        assert!(Arc::ptr_eq(&input, &actual));

        assert!(matches!(
            JobInput::<u64>::from_request(&task).await,
            Err(NotFound(name)) if name == type_name::<Arc<u64>>()
        ));
        assert!(matches!(
            JobContext::from_request(&task).await,
            Err(NotFound(name)) if name == type_name::<JobContext>()
        ));
    }

    proptest! {
        #[test]
        fn later_retries_never_shorten_the_wait_or_exceed_the_cap(
            base in 1_u64..60_000, cap in 1_u64..600_000, attempt in 0_u32..40,
            factor in 1.0_f32..4.0,
        ) {
            let policy = Backoff {
                base: Duration::from_millis(base),
                cap: Duration::from_millis(cap),
                factor,
            };

            let current = policy.delay(attempt).unwrap();
            let next = policy.delay(attempt + 1).unwrap();
            prop_assert!(current <= next);
            prop_assert!(next <= policy.cap);
        }
    }

    #[test]
    fn claim_policy_requires_a_claim_and_a_whole_millisecond() {
        let mut config = WorkerConfig {
            max_claims: 1,
            lease_duration: Duration::from_millis(1),
            ..WorkerConfig::default()
        };

        config.validate_schedule().unwrap();
        config.max_claims = 0;
        let budget = config.validate_schedule();
        assert!(
            matches!(budget, Err(JobScheduleError::ZeroClaimBudget)),
            "{budget:?}"
        );
        config.max_claims = 1;
        config.lease_duration = Duration::from_micros(999);
        let lease = config.validate_schedule();
        assert!(
            matches!(lease, Err(JobScheduleError::LeaseTooShort)),
            "{lease:?}"
        );
    }

    #[test]
    fn invalid_backoff_configuration_is_rejected() {
        for factor in [f32::NAN, f32::INFINITY, f32::NEG_INFINITY, -1.0, 0.5] {
            let backoff = Backoff {
                factor,
                ..Backoff::default()
            };

            let error = backoff.validate().unwrap_err();
            assert!(matches!(error, JobScheduleError::InvalidFactor { .. }));
        }
    }

    #[test]
    fn durable_backoff_preserves_the_bounded_index_and_cap() {
        let backoff = Backoff {
            base: Duration::from_secs(1),
            factor: 2.0,
            cap: Duration::from_mins(572_662_306),
        };

        for (attempt, seconds) in [
            (0, 1),
            (1, 2),
            (32, 4_294_967_296),
            (33, 4_294_967_296),
            (u32::MAX, 4_294_967_296),
        ] {
            assert_eq!(
                backoff.delay(attempt).unwrap(),
                Duration::from_secs(seconds)
            );
        }
        let custom = Backoff {
            base: Duration::from_secs(2),
            factor: 1.5,
            cap: Duration::from_secs(6),
        };

        for (attempt, millis) in [(0, 2_000), (1, 3_000), (2, 4_500), (3, 6_000), (32, 6_000)] {
            assert_eq!(
                custom.delay(attempt).unwrap(),
                Duration::from_millis(millis)
            );
        }
    }

    #[test]
    fn durable_backoff_allows_scaling_that_reaches_the_cap_without_overflow() {
        let backoff = Backoff {
            base: Duration::from_nanos(1),
            factor: 1e20,
            cap: Duration::from_secs(1),
        };

        backoff.validate().unwrap();
        assert_eq!(backoff.delay(0).unwrap(), Duration::from_nanos(1));
        assert_eq!(backoff.delay(1).unwrap(), Duration::from_secs(1));
        assert_eq!(backoff.delay(32).unwrap(), Duration::from_secs(1));
    }

    #[test]
    fn a_unit_backoff_factor_preserves_the_exact_delay() {
        let base = Duration::from_millis(65_536_003);
        let backoff = Backoff {
            base,
            factor: 1.0,
            cap: Duration::from_hours(24),
        };

        for attempt in [0, 1, 32, u32::MAX] {
            assert_eq!(backoff.delay(attempt).unwrap(), base);
        }
    }

    #[test]
    fn durable_backoff_validates_ranges_and_normalizes_the_initial_cap() {
        let unrepresentable = Backoff {
            cap: Duration::MAX,
            ..Backoff::default()
        };

        assert!(matches!(
            unrepresentable.validate().unwrap_err(),
            JobScheduleError::DelayOutOfRange(_)
        ));
        let overflow = Backoff {
            base: Duration::from_nanos(1),
            factor: f32::MAX,
            cap: Duration::from_secs(2),
        };

        assert!(matches!(
            overflow.validate().unwrap_err(),
            JobScheduleError::BackoffScale(_)
        ));
        let capped = Backoff {
            base: Duration::from_secs(5),
            cap: Duration::from_secs(1),
            ..Backoff::default()
        };

        assert_eq!(capped.delay(0).unwrap(), Duration::from_secs(1));
        assert_eq!(capped.delay(1).unwrap(), Duration::from_secs(1));
        let zero = Backoff {
            base: Duration::ZERO,
            factor: f32::MAX,
            cap: Duration::from_secs(1),
        };

        assert_eq!(zero.delay(u32::MAX).unwrap(), Duration::ZERO);
    }
}
