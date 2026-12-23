//! Worker registration and dependency extraction.
use apalis_core::monitor::Monitor;
use apalis_core::task::Task;
use apalis_core::task::data::MissingDataError;
use apalis_core::task::from_request::FromRequest;
use apalis_core::worker::builder::WorkerBuilder;
use std::any::TypeId;
use std::future::{Future, ready};
use std::sync::Arc;

use super::{Clock, EventStoreBackend, Job, JobWorkerConfig};
use crate::job::delivery::Recipients;
use crate::{EventBackend, JobContext, JobRuntime, Never, PersistenceBackend, WorkerName};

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

/// Register a job using the execution path inferred from its implementation.
#[doc(hidden)]
pub fn register<J: Job, Backend: EventBackend + PersistenceBackend + Unpin>(
    monitor: Monitor,
    runtime: JobRuntime<Backend>,
    config: JobWorkerConfig,
    clock: Clock,
    input: J::Input,
) -> Monitor {
    let input = Arc::new(input);

    monitor.register(move |index| {
        let name = format!("{}-{index}", J::KIND);
        let backend = EventStoreBackend::<J, _>::configured(
            runtime.clone(),
            WorkerName::new(&name),
            config.clone(),
            clock.clone(),
            |route| route.is_some() || TypeId::of::<J::Id>() == TypeId::of::<Never>(),
        );

        WorkerBuilder::new(name)
            .backend(backend)
            .data(input.clone())
            .data(runtime.recipients.clone())
            .build(
                |job: J, context, input: JobInput<J::Input>, recipients: JobInput<Recipients>| {
                    super::execution::execute(job, context, input.0, recipients.0)
                },
            )
    })
}

/// Register jobs with their operation dependencies, omitting unit inputs.
#[macro_export]
macro_rules! worker {
    (@input) => { () };
    (@input $input:expr) => { $input };
    ($($job:ty $(=> $input:expr)?),+ $(,)?) => {
        move |runtime| $crate::build_supervised_worker!(
            runtime, $crate::JobWorkerConfig::default(), $crate::Clock::system(), {
                $($job => $crate::worker!(@input $($input)?)),+
            }
        )
    };
}

/// Build a supervised monitor with explicit scheduling policy and clock.
#[macro_export]
macro_rules! build_supervised_worker {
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
}

#[cfg(test)]
mod tests {
    use apalis_core::task::builder::TaskBuilder;
    use std::cell::Cell;

    use super::*;

    #[tokio::test]
    async fn a_send_only_task_without_a_claim_reports_the_missing_context() {
        let task = Task::new(Cell::new(1));
        let Err(error) = JobContext::from_request(&task).await else {
            panic!("missing claim context must be rejected");
        };

        assert_eq!(
            error,
            MissingDataError::NotFound(std::any::type_name::<JobContext>().to_owned())
        );
    }

    #[tokio::test]
    async fn a_send_only_task_without_dependencies_reports_the_missing_input() {
        let task = Task::new(Cell::new(1));

        let Err(input_error) = JobInput::<()>::from_request(&task).await else {
            panic!("missing worker input must be rejected");
        };

        assert_eq!(
            input_error,
            MissingDataError::NotFound(std::any::type_name::<Arc<()>>().to_string())
        );
    }

    #[tokio::test]
    async fn a_send_only_task_extracts_the_registered_dependency_without_copying_it() {
        let input = Arc::new(String::from("exchange"));
        let task = TaskBuilder::new(Cell::new(1)).data(input.clone()).build();
        let extracted = JobInput::<String>::from_request(&task).await.unwrap();

        assert!(Arc::ptr_eq(&input, &extracted.0));

        let Err(error) = JobInput::<u64>::from_request(&task).await else {
            panic!("a dependency of a different type was accepted");
        };

        assert_eq!(
            error,
            MissingDataError::NotFound(std::any::type_name::<Arc<u64>>().to_owned())
        );
    }
}
