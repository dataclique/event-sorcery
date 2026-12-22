//! Execute the operation authorized by a claim.
use apalis_core::task::data::Data;
use serde::de::DeserializeOwned;
use std::future::Future;
use std::sync::Arc;

use crate::job::Route;
use crate::{JobContext, JobFailure, JobOutcome, StandaloneJob};

/// Registration infers `Mode` from the job implementation. This trait lives in
/// a private module so applications cannot provide their own claim predicates.
pub trait WorkerJob<Mode>: DeserializeOwned + Send + 'static {
    type Input: Send + Sync + 'static;
    type Output: Send + 'static;
    type Error: std::error::Error + Send + Sync + 'static;

    const WORKER_NAME: &'static str;
    const KIND: &'static str;

    fn accepts(route: Option<&Route>) -> bool;

    fn execute(
        self,
        ctx: JobContext,
        input: Arc<Self::Input>,
    ) -> impl Future<Output = Result<JobOutcome<Self::Output>, JobFailure<Self::Error>>> + Send;
}

impl<J: StandaloneJob> WorkerJob<()> for J {
    type Input = J::Input;
    type Output = J::Output;
    type Error = J::Error;

    const WORKER_NAME: &'static str = J::WORKER_NAME;
    const KIND: &'static str = J::KIND;

    fn accepts(route: Option<&Route>) -> bool {
        Route::for_standalone(route)
    }

    async fn execute(
        self,
        ctx: JobContext,
        input: Arc<J::Input>,
    ) -> Result<JobOutcome<J::Output>, JobFailure<J::Error>> {
        run_job(self, ctx, Data::new(input)).await
    }
}

/// The apalis task handler: run a decoded job against its injected input.
///
/// The worker's middleware (claim, lease renewal, fenced ack) wraps this; the
/// handler itself only performs the side effect. Used by
/// [`build_supervised_worker!`](crate::build_supervised_worker).
pub async fn run_job<J: StandaloneJob>(
    job: J,
    ctx: JobContext,
    input: Data<Arc<J::Input>>,
) -> Result<JobOutcome<J::Output>, JobFailure<J::Error>> {
    job.perform(&ctx.handler_context(), &input).await
}
