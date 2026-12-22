//! Select due candidates and claim under the queue lock.
use apalis_core::task::Task;
use apalis_core::task::builder::TaskBuilder;
use apalis_core::task::task_id::TaskId;
use futures_util::StreamExt;
use futures_util::stream::{self, BoxStream};
use serde::de::DeserializeOwned;
use std::sync::Arc;
use std::time::Duration;
use tokio::time::sleep;
use tracing::{error, warn};

use indexed_query::{Cmp, Order, Predicate, Term, Value};

use super::acknowledgement::InitialLeaseDeadline;
use super::{Clock, Job, JobWorkerConfig};
use crate::job::{EntityEnvelope, Route, WorkerId};
use crate::{
    ClaimedJob, EventBackend, JobClaimResult, JobContext, JobId, JobRuntime, JobRuntimeError,
};

pub(super) struct JobPoller<Backend: EventBackend> {
    pub(super) runtime: JobRuntime<Backend>,
    pub(super) worker_id: WorkerId,
    pub(super) accepts: fn(Option<&Route>) -> bool,
    pub(super) config: JobWorkerConfig,
    pub(super) clock: Clock,
}

impl<Backend: EventBackend> JobPoller<Backend> {
    /// Claims one candidate through the shared facade claim, reusing this
    /// worker's stable identity rather than minting one per attempt.
    async fn claim_one(
        &self,
        job_id: JobId,
    ) -> Result<JobClaimResult, JobRuntimeError<Backend::Error>> {
        let result = self
            .runtime
            .claim_job_as(
                job_id.clone(),
                &self.worker_id,
                || self.clock.now().timestamp_millis(),
                lease_millis(self.config.lease_duration),
                self.config.max_claims,
                self.accepts,
            )
            .await?;

        match result {
            JobClaimResult::Claimed(claimed)
                if claimed.handle.lease_until_ms < self.clock.now().timestamp_millis() =>
            {
                // The committed claim remains reclaimable; do not execute under an expired lease.
                warn!(%job_id, "job lease expired before dispatch");
                Ok(JobClaimResult::Skipped)
            }
            other => Ok(other),
        }
    }
}

/// Decodes a claimed job into an apalis task, or `None` if the stored args no
/// longer deserialize into `J` (a poison row the worker skips).
fn build_task<J: DeserializeOwned>(
    claimed: ClaimedJob,
    config: &JobWorkerConfig,
) -> Option<Task<J>> {
    let ClaimedJob { handle, payload } = claimed;
    let job_id = handle.job_id;
    let (stream, payload) = if Route::for_entity(handle.route.as_ref()) {
        match serde_json::from_value::<EntityEnvelope>(payload) {
            Ok(envelope) => (Some(envelope.stream), envelope.job),
            Err(error) => {
                error!(?error, %job_id, "invalid entity dispatch envelope");
                return None;
            }
        }
    } else {
        (None, payload)
    };

    let job: J = match serde_json::from_value(payload) {
        Ok(job) => job,
        Err(error) => {
            error!(?error, %job_id, "claimed job failed to decode; skipping");
            return None;
        }
    };

    let task = TaskBuilder::new(job)
        .data(InitialLeaseDeadline(handle.lease_until_ms))
        .data(JobContext {
            route: handle.route,
            stream,
            verdict: Arc::default(),
            job_id: job_id.clone(),
            claim_seq: handle.claim_seq,
            claim_id: handle.claim_id,
            attempt: handle.attempt,
            max_attempts: config.max_attempts,
            delivery: config.delivery,
        })
        .task_id(TaskId::from_string(job_id.to_string()))
        .build();

    Some(task)
}

/// Preserve the exact ordering key even when a queue id is malformed.
struct QueueCursor(String);

/// Prefer the oldest due work. If a full page yields no task, walk the eligible
/// rows by unique id so an incompatible prefix cannot hide other routes.
enum PollPage {
    Oldest,
    ById { after: Option<QueueCursor> },
}

pub(super) fn poll_jobs<J: Job, Backend: EventBackend>(
    poller: JobPoller<Backend>,
) -> BoxStream<'static, Task<J>> {
    use PollPage::{ById, Oldest};

    stream::unfold((poller, Oldest), |(backend, page)| async move {
        let now_ms = backend.clock.now().timestamp_millis();
        let mut predicate = poll_predicate(J::KIND, now_ms);
        let order = match &page {
            Oldest => poll_order(),
            ById { after } => {
                if let Some(QueueCursor(id)) = after {
                    for group in &mut predicate.any_of {
                        group.push(Term {
                            column: "view_id".to_owned(),
                            cmp: Cmp::Gt,
                            value: Some(Value::Text(id.clone())),
                        });
                    }
                }
                Order {
                    column: "view_id".to_owned(),
                    ascending: true,
                }
            }
        };

        let candidates = match backend
            .runtime
            .queue
            .find(&predicate, Some(&order), backend.config.scan_limit)
            .await
        {
            Ok(ids) => ids,
            Err(error) => {
                warn!(?error, kind = J::KIND, "job poll failed; idling");
                sleep(backend.config.poll_interval).await;
                return Some((None, (backend, page)));
            }
        };

        let next = if !candidates.is_empty()
            && i64::try_from(candidates.len()) == Ok(backend.config.scan_limit)
        {
            match page {
                Oldest => ById { after: None },
                ById { .. } => ById {
                    after: candidates.last().cloned().map(QueueCursor),
                },
            }
        } else {
            Oldest
        };

        for view_id in candidates {
            use JobClaimResult::{Abandoned, Claimed, Contended, Skipped};

            let job_id = match view_id.parse::<JobId>() {
                Ok(job_id) => job_id,
                Err(error) => {
                    error!(
                        ?error,
                        view_id, "queue candidate has a malformed id; skipping"
                    );
                    continue;
                }
            };

            match backend.claim_one(job_id).await {
                Ok(Claimed(claimed)) => {
                    if let Some(task) = build_task::<J>(claimed, &backend.config) {
                        return Some((Some(task), (backend, Oldest)));
                    }
                }
                // An abandoned dead-letter freed the slot; contended/skip move on.
                Ok(Abandoned | Contended | Skipped) => {}
                Err(error) => {
                    warn!(?error, "job claim error; idling");
                    break;
                }
            }
        }

        sleep(backend.config.poll_interval).await;
        Some((None, (backend, next)))
    })
    .filter_map(|task| async move { task })
    .boxed()
}

pub(in crate::job) fn poll_predicate(kind: &str, now_ms: i64) -> Predicate {
    let kind_eq = || Term {
        column: "kind".to_string(),
        cmp: Cmp::Eq,
        value: Some(Value::Text(kind.to_string())),
    };

    let status_eq = |status: &str| Term {
        column: "status".to_string(),
        cmp: Cmp::Eq,
        value: Some(Value::Text(status.to_string())),
    };

    Predicate {
        any_of: vec![
            // Pending and due.
            vec![
                kind_eq(),
                status_eq("pending"),
                Term {
                    column: "run_at".to_string(),
                    cmp: Cmp::Le,
                    value: Some(Value::Int(now_ms)),
                },
            ],
            // Claimed with an expired lease.
            vec![
                kind_eq(),
                status_eq("claimed"),
                Term {
                    column: "lease_until".to_string(),
                    cmp: Cmp::Lt,
                    value: Some(Value::Int(now_ms)),
                },
            ],
        ],
    }
}

pub(in crate::job) fn poll_order() -> Order {
    Order {
        column: "run_at".to_string(),
        ascending: true,
    }
}

fn lease_millis(duration: Duration) -> i64 {
    i64::try_from(duration.as_millis()).unwrap_or(30_000)
}

#[cfg(test)]
mod tests {
    use apalis_core::task::from_request::FromRequest;
    use serde_json::{Value as JsonValue, json};

    use super::*;
    use crate::job::{ClaimId, Verdict};
    use crate::{JobClaimHandle, StreamIdentity};

    fn delivery(payload: JsonValue) -> ClaimedJob {
        ClaimedJob {
            handle: JobClaimHandle {
                route: Some(Route::Delivery(Verdict::Success(json!(42)))),
                job_id: JobId::new(),
                claim_seq: 4,
                claim_id: ClaimId::new(),
                lease_until_ms: 100,
                attempt: 2,
            },
            payload,
        }
    }

    #[tokio::test]
    async fn delivery_preserves_the_committed_stream_separately_from_the_job() {
        let claim = delivery(json!({
            "stream": {"aggregate_type": "Desk", "aggregate_id": "7"},
            "job": 9
        }));

        let task = build_task::<u64>(claim, &JobWorkerConfig::default()).unwrap();
        let ctx = JobContext::from_request(&task).await.unwrap();
        assert_eq!(task.args, 9);
        assert_eq!(ctx.stream, Some(StreamIdentity::new("Desk", "7")));
        assert_eq!(
            ctx.route,
            Some(Route::Delivery(Verdict::Success(json!(42))))
        );
    }

    #[tokio::test]
    async fn an_envelope_shaped_payload_cannot_authorize_entity_delivery() {
        let payload = json!({
            "stream": {"aggregate_type": "Desk", "aggregate_id": "7"},
            "job": 9
        });

        for route in [None, Some(Route::Independent)] {
            let mut claim = delivery(payload.clone());
            claim.handle.route = route.clone();
            let handle = &claim.handle;
            let owner = handle.claim_id.clone();
            let id = handle.job_id.clone();
            let task = build_task::<JsonValue>(claim, &JobWorkerConfig::default()).unwrap();
            let ctx = JobContext::from_request(&task).await.unwrap();

            assert_eq!(task.args, payload);
            assert_eq!(ctx.stream, None);
            assert_eq!(ctx.route, route);
            assert_eq!(ctx.job_id, id);
            assert_eq!(ctx.claim_id, owner);
            assert_eq!((ctx.claim_seq, ctx.attempt), (4, 2));
        }
    }

    #[test]
    fn malformed_entity_work_never_falls_back_to_an_ordinary_task() {
        let config = JobWorkerConfig::default();
        let mut claim = delivery(json!({"job": 9}));
        claim.handle.route = Some(Route::Entity);
        assert!(build_task::<JsonValue>(claim, &config).is_none());

        let invalid_job = delivery(json!({
            "stream": {"aggregate_type": "Desk", "aggregate_id": "7"},
            "job": "not a number"
        }));

        assert!(build_task::<u64>(invalid_job, &config).is_none());
    }

    #[test]
    fn an_operation_without_a_stream_is_not_a_delivery_target() {
        assert!(build_task::<u64>(delivery(json!(9)), &JobWorkerConfig::default()).is_none());
    }
}
