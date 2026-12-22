//! Execute only the operation authorized by the current claim.

use apalis_core::task::data::Data;
use std::sync::Arc;

use crate::dispatch::deliver_recorded;
use crate::job::Route;
use crate::job::delivery::Recipients;
use crate::{Job, JobContext, JobFailure, JobOutcome, JobStatus};

pub(crate) async fn execute<J: Job>(
    job: J,
    ctx: JobContext,
    input: Arc<J::Input>,
    recipients: Arc<Recipients>,
) -> Result<JobOutcome<()>, JobFailure<J::Error>> {
    if let Some(Route::Delivery(verdict)) = &ctx.route {
        return Ok(deliver_recorded::<J>(&ctx, &recipients, verdict).await);
    }

    let outcome = run_job(job, ctx.clone(), Data::new(input)).await;
    if ctx.route.is_none() {
        use JobOutcome::{Defer, Done};

        return outcome.map(|result| match result {
            Done(_) => Done(()),
            Defer(delay) => Defer(delay),
        });
    }

    ctx.record(outcome)
}

/// Run an operation, checking an uncertain earlier attempt before performing it again.
pub async fn run_job<J: Job>(
    job: J,
    ctx: JobContext,
    input: Data<Arc<J::Input>>,
) -> Result<JobOutcome<J::Output>, JobFailure<J::Error>> {
    use JobOutcome::{Defer, Done};
    use JobStatus::{Completed, NotStarted, Unknown};

    let handler = ctx.handler_context();
    if !ctx.is_first_execution() {
        match job.check(&handler, &input).await? {
            Completed(output) => return Ok(Done(output)),
            Unknown(delay) => return Ok(Defer(delay)),
            NotStarted => {}
        }
    }

    job.perform(&handler, &input).await
}

#[cfg(test)]
mod tests {
    use serde::{Deserialize, Serialize};
    use std::future::ready;

    use super::*;
    use crate::job::{DispatchKey, Verdict};

    #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
    struct Charge;

    #[derive(Clone, Debug, PartialEq, Serialize, Deserialize, thiserror::Error)]
    #[error("payment declined")]
    struct Declined(u32);

    impl Job for Charge {
        type Input = ();
        type Output = u64;
        type Error = Declined;
        type Id = u64;
        const KIND: &'static str = "charge";

        fn perform(
            &self,
            _: &JobContext,
            _input: &(),
        ) -> impl Future<Output = Result<JobOutcome<u64>, JobFailure<Declined>>> + Send {
            std::future::poll_fn(|_| panic!("a known rejection must not resubmit the charge"))
        }

        fn check(
            &self,
            _: &JobContext,
            _input: &(),
        ) -> impl Future<Output = Result<JobStatus<u64>, JobFailure<Declined>>> + Send {
            ready(Err(JobFailure::Terminal(Declined(42))))
        }
    }

    #[tokio::test]
    async fn a_recovered_rejection_is_recorded_without_repeating_the_charge() {
        let ctx = JobContext {
            route: Some(Route::Keyed(
                DispatchKey::for_kind(Charge::KIND, &1).unwrap(),
            )),
            claim_seq: 3,
            ..JobContext::default()
        };

        let outcome = execute(Charge, ctx.clone(), Arc::new(()), Arc::default())
            .await
            .unwrap();

        assert!(matches!(outcome, JobOutcome::Done(())));
        assert_eq!(
            ctx.verdict.get().unwrap().as_ref().unwrap(),
            &Verdict::Rejected(serde_json::json!(42))
        );
    }
}
