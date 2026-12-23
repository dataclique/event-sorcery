//! Worker configuration and Apalis integration.
pub(super) mod acknowledgement;
pub(crate) mod execution;
pub(super) mod polling;
mod registration;

use apalis_core::backend::finalize::Ephemeral;
use apalis_core::backend::{Backend as ApalisBackend, BackendConfig};
use apalis_core::task::Task;
use apalis_core::worker::context::WorkerContext;
use backon::{BackoffBuilder, ExponentialBuilder};
use chrono::{DateTime, TimeDelta, Utc};
use futures_util::StreamExt;
use futures_util::stream::{self, BoxStream};
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;
use tower::limit::ConcurrencyLimitLayer;
use tower_layer::Stack;

use super::{WorkerId, WorkerName};
use crate::Job;
use crate::{DeliveryPolicy, EventBackend, JobRuntime, PersistenceBackend};
use acknowledgement::{AckService, SETTLEMENT_TIMEOUT};
pub use execution::run_job;
use polling::{JobPoller, poll_jobs};
pub use registration::register;

/// The event-sourced job backend for a single job type `J` over an
/// [`EventBackend`].
struct EventStoreBackend<J: Job, Backend: EventBackend + PersistenceBackend> {
    runtime: JobRuntime<Backend>,
    config: JobWorkerConfig,
    clock: Clock,
    tasks: BoxStream<'static, Task<J>>,
}

impl<J: Job, Backend: EventBackend + PersistenceBackend> EventStoreBackend<J, Backend> {
    fn configured(
        runtime: JobRuntime<Backend>,
        name: WorkerName,
        config: JobWorkerConfig,
        clock: Clock,
        accepts: fn(Option<&crate::job::Route>) -> bool,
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
            tasks: poll_jobs::<J, Backend>(poller),
        }
    }
}

impl<J: Job, Backend: EventBackend + PersistenceBackend> ApalisBackend
    for EventStoreBackend<J, Backend>
{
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

impl<J: Job, Backend: EventBackend + PersistenceBackend> BackendConfig
    for EventStoreBackend<J, Backend>
{
    type Args = J;
    type Id = String;
    // Tasks are already decoded; the event store and AckService own durability.
    type Kind = Ephemeral;
    type Config = JobWorkerConfig;
    type Layer = Stack<AckService<(), Backend>, ConcurrencyLimitLayer>;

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

#[cfg(feature = "test-support")]
pub mod conformance {
    use apalis_core::error::BoxDynError;
    use tower::{Layer, Service, ServiceExt};

    use super::{
        ApalisBackend, BackendConfig, Clock, EventBackend, EventStoreBackend, Job, JobRuntime,
        JobScheduleError, JobWorkerConfig, Task, WorkerContext,
    };
    use crate::job::Route;
    use crate::{JobOutcome, Never, PersistenceBackend, WorkerName};

    /// Poll and close an ordinary worker in adapter conformance tests.
    pub fn test_job_poller<J: Job<Id = Never>, Backend: EventBackend + PersistenceBackend>(
        runtime: JobRuntime<Backend>,
        config: JobWorkerConfig,
        clock: Clock,
    ) -> impl ApalisBackend<Task = Task<J>, Error = JobScheduleError> {
        EventStoreBackend::configured(
            runtime,
            WorkerName::new(J::KIND),
            config,
            clock,
            Route::for_standalone,
        )
    }

    /// Run a previously polled task through the real lease and settlement middleware.
    pub async fn process_test_task<
        J: Job<Id = Never>,
        Backend: EventBackend + PersistenceBackend,
    >(
        runtime: &JobRuntime<Backend>,
        task: Task<J>,
        config: JobWorkerConfig,
        clock: Clock,
        handler: impl Service<
            Task<J>,
            Response = JobOutcome<()>,
            Error: Into<BoxDynError> + Send + Sync + 'static,
            Future: Send + 'static,
        >,
    ) -> Result<JobOutcome<()>, BoxDynError> {
        EventStoreBackend::<J, _>::configured(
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
}

/// Tuning for a job worker. Defaults target a single-host bot with sub-second
/// pickup; see the spec for the rationale behind each bound.
#[derive(Clone, Debug)]
pub struct JobWorkerConfig {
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

impl JobWorkerConfig {
    fn validate_schedule(&self) -> Result<(), JobScheduleError> {
        TimeDelta::from_std(self.lease_duration)?;
        self.backoff.validate()
    }
}

impl Default for JobWorkerConfig {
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

/// Configuration or arithmetic failure while preparing a durable job schedule.
#[derive(Debug, thiserror::Error)]
pub enum JobScheduleError {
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

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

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
