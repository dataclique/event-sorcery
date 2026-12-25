//! Event-sourced job transitions, from enqueue through final settlement.

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use cqrs_es::DomainEvent;
use cqrs_es::persist::SerializedEvent;
use serde::{Deserialize, Serialize};

use event_sorcery_core::{
    CompactionPolicy, Effect, EventSourced, Nil, Table, encode_live_lifecycle, uneventful,
};

use crate::JOB_AGGREGATE_TYPE;
use crate::job::{
    ClaimId, DeadReason, FailureDetail, JobId, JobKind, Route, Verdict, WorkerId, checked_json,
    contains_nul,
};

const JOB_EVENT_VERSION: &str = "1.0";

/// A transition in a durable job's lifecycle, appended to the job's event stream.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(crate) enum JobEvent {
    /// Entity verdict ready for delivery.
    VerdictSealed { verdict: Verdict },
    /// Terminal independent result.
    Completed { verdict: Verdict },
    /// Job created and runnable at `run_at`.
    Enqueued {
        #[serde(skip_serializing_if = "Option::is_none")]
        route: Option<Route>,
        kind: JobKind,
        payload: serde_json::Value,
        #[serde(with = "chrono::serde::ts_milliseconds")]
        run_at: DateTime<Utc>,
    },
    /// A worker took the job under claim `claim_id`, leased until `lease_until`.
    Claimed {
        #[serde(skip_serializing_if = "Option::is_none")]
        exhaustion: Option<DeadReason>,
        worker: WorkerId,
        claim_id: ClaimId,
        #[serde(with = "chrono::serde::ts_milliseconds")]
        lease_until: DateTime<Utc>,
    },
    /// The current claim extended its deadline.
    LeaseRenewed {
        claim_id: ClaimId,
        #[serde(with = "chrono::serde::ts_milliseconds")]
        lease_until: DateTime<Utc>,
    },
    /// The job ran to success (terminal).
    Succeeded,
    /// An attempt failed with `error`; the job runs again as `attempt` at `run_at`.
    RetryScheduled {
        #[serde(with = "chrono::serde::ts_milliseconds")]
        run_at: DateTime<Utc>,
        attempt: u32,
        error: FailureDetail,
    },
    /// A successful defer: the job runs again at `run_at` without counting an
    /// attempt or recording a failure (ADR-0007). The claim budget resets.
    Rescheduled {
        #[serde(with = "chrono::serde::ts_milliseconds")]
        run_at: DateTime<Utc>,
    },
    /// An attempt failed terminally (terminal).
    Dead {
        reason: DeadReason,
        error: FailureDetail,
    },
}

impl JobEvent {
    pub(super) fn type_name(&self) -> &'static str {
        use JobEvent::{
            Claimed, Completed, Dead, Enqueued, LeaseRenewed, Rescheduled, RetryScheduled,
            Succeeded, VerdictSealed,
        };

        match self {
            VerdictSealed { .. } => "JobVerdictSealed",
            Completed { .. } => "JobCompleted",
            Enqueued { .. } => "JobEnqueued",
            Claimed { .. } => "JobClaimed",
            LeaseRenewed { .. } => "JobLeaseRenewed",
            Succeeded => "JobSucceeded",
            RetryScheduled { .. } => "JobRetryScheduled",
            Rescheduled { .. } => "JobRescheduled",
            Dead { .. } => "JobDead",
        }
    }

    /// Serializes this event for the given job stream at `sequence`.
    pub(crate) fn serialized(
        &self,
        job_id: &JobId,
        sequence: usize,
    ) -> Result<SerializedEvent, serde_json::Error> {
        Ok(SerializedEvent {
            aggregate_id: job_id.to_string(),
            sequence,
            aggregate_type: JOB_AGGREGATE_TYPE.to_string(),
            event_type: self.type_name().to_string(),
            event_version: self.event_version(),
            payload: serde_json::to_value(self)?,
            metadata: serde_json::Value::Object(serde_json::Map::new()),
        })
    }
}

impl DomainEvent for JobEvent {
    fn event_type(&self) -> String {
        self.type_name().to_string()
    }

    fn event_version(&self) -> String {
        use JobEvent::{
            Claimed, Completed, Dead, Enqueued, LeaseRenewed, Rescheduled, RetryScheduled,
            Succeeded, VerdictSealed,
        };

        match self {
            RetryScheduled { error, .. } | Dead { error, .. }
                if !matches!(error, FailureDetail::External(_)) =>
            {
                "2.0"
            }
            Enqueued { route: Some(_), .. }
            | Claimed {
                exhaustion: Some(_),
                ..
            }
            | VerdictSealed { .. }
            | Completed { .. } => "2.0",
            Enqueued { .. }
            | Claimed { .. }
            | LeaseRenewed { .. }
            | Succeeded
            | RetryScheduled { .. }
            | Rescheduled { .. }
            | Dead { .. } => JOB_EVENT_VERSION,
        }
        .to_owned()
    }
}

/// The folded state of a durable job -- the [`EventSourced`] entity.
///
/// A claim deadline comes from the durable job stream. `claims` counts claim
/// attempts, independently of the number of completed failures.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(crate) enum JobState {
    /// Runnable at `run_at`; `attempt` counts attempts that have already failed.
    Pending {
        #[serde(skip_serializing_if = "Option::is_none")]
        route: Option<Route>,
        kind: JobKind,
        payload: serde_json::Value,
        #[serde(with = "chrono::serde::ts_milliseconds")]
        run_at: DateTime<Utc>,
        attempt: u32,
        claims: u32,
    },
    /// Held under claim `claim_id` by `worker`.
    Claimed {
        #[serde(skip_serializing_if = "Option::is_none")]
        route: Option<Route>,
        kind: JobKind,
        payload: serde_json::Value,
        worker: WorkerId,
        claim_id: ClaimId,
        #[serde(with = "chrono::serde::ts_milliseconds")]
        lease_until: DateTime<Utc>,
        #[serde(with = "chrono::serde::ts_milliseconds")]
        run_at: DateTime<Utc>,
        attempt: u32,
        claims: u32,
    },
    /// Completed successfully (terminal). Keeps the job's kind so
    /// terminal queue rows stay attributable -- a board reading the
    /// projection can say WHICH work finished, not just that something
    /// did.
    Done { kind: JobKind },
    /// Dead-lettered (terminal). Keeps the job's kind so dead rows can
    /// be explained instead of counted: thousands of unlabeled dead
    /// jobs are noise, the same thousands labeled by kind are a
    /// diagnosis.
    Dead { kind: JobKind, reason: DeadReason },
}

/// A command against a claimed job: the ack of the claim `claim_id` ran. The
/// claim itself is not a command -- it is [`crate::PersistenceBackend::claim`].
#[derive(Debug, Clone)]
pub(crate) enum JobCommand {
    /// Persist the handler result before any delivery.
    Record { claim_id: ClaimId, verdict: Verdict },
    /// The job ran to success.
    Succeed { claim_id: ClaimId },
    /// The attempt failed; reschedule as `attempt` at `run_at`.
    RetrySchedule {
        claim_id: ClaimId,
        run_at: DateTime<Utc>,
        attempt: u32,
        error: FailureDetail,
    },
    /// The attempt deferred (success): re-run at `run_at` without counting an
    /// attempt or recording a failure.
    Reschedule {
        claim_id: ClaimId,
        run_at: DateTime<Utc>,
    },
    /// The attempt failed terminally; dead-letter it.
    Kill {
        claim_id: ClaimId,
        reason: DeadReason,
        error: FailureDetail,
    },
}

impl JobCommand {
    fn claim_id(&self) -> &ClaimId {
        use JobCommand::{Kill, Record, Reschedule, RetrySchedule, Succeed};

        match self {
            Record { claim_id, .. }
            | Succeed { claim_id }
            | RetrySchedule { claim_id, .. }
            | Reschedule { claim_id, .. }
            | Kill { claim_id, .. } => claim_id,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
pub(crate) enum InvalidVerdict {
    #[error("PostgreSQL JSONB cannot store U+0000")]
    NullCharacter,
    #[error("{0}")]
    Json(String),
}

/// Domain error from a [`JobCommand`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
pub(crate) enum JobError {
    /// The ack's claim does not own the job -- a re-claimer took it. The ack is
    /// rejected before any event is written.
    #[error("job ack fenced: the claim no longer owns the job")]
    Fenced,
    /// The claim is current but cannot settle this stage with the given command.
    #[error("unsupported settlement for the current job stage")]
    UnsupportedSettlement,
    /// The verdict cannot be read back from the durable event or queue row.
    #[error("invalid persisted verdict: {0}")]
    InvalidVerdict(#[source] InvalidVerdict),
    /// No further execution claims fit the persisted counter.
    #[error("job claim counter overflow")]
    ClaimOverflow,
}

impl From<serde_json::Error> for JobError {
    fn from(error: serde_json::Error) -> Self {
        Self::InvalidVerdict(InvalidVerdict::Json(error.to_string()))
    }
}

impl JobState {
    fn accepts_dead_letter(&self, reason: &DeadReason) -> bool {
        use DeadReason::{Abandoned, RetriesExhausted};
        use JobState::{Claimed, Pending};
        use Route::{Delivery, Independent};
        use Verdict::{Exhausted, Rejected};

        match (self, reason) {
            (Pending { route: None, .. } | Claimed { route: None, .. }, _)
            | (
                Claimed {
                    route: Some(Independent),
                    ..
                },
                RetriesExhausted,
            )
            | (
                Claimed {
                    route: Some(Delivery(Rejected(_))),
                    ..
                },
                DeadReason::Rejected,
            ) => true,
            (
                Pending {
                    route: Some(Independent),
                    claims,
                    ..
                }
                | Claimed {
                    route: Some(Independent),
                    claims,
                    ..
                },
                Abandoned,
            ) => *claims > 0,
            (
                Claimed {
                    route: Some(Delivery(Exhausted { reason: sealed, .. })),
                    ..
                },
                _,
            ) => sealed == reason,
            _ => false,
        }
    }
}

#[async_trait]
impl EventSourced for JobState {
    type Id = JobId;
    type Error = JobError;
    type Command = JobCommand;
    type Event = JobEvent;
    type Materialized = Table;
    type Jobs = Nil;

    const MATERIALIZED_VIEW: Table = Table("job_queue_projection");
    // Rebuild legacy checkpoints before routing claims by their persisted delivery stage.
    const SCHEMA_VERSION: u64 = 4;
    const AGGREGATE_TYPE: &'static str = JOB_AGGREGATE_TYPE;
    const COMPACTION_POLICY: CompactionPolicy = CompactionPolicy::Retain;
    const SNAPSHOT_SIZE: usize = 10;

    fn originate(event: &JobEvent) -> Option<Self> {
        match event {
            JobEvent::Enqueued {
                route,
                kind,
                payload,
                run_at,
            } if !matches!(route, Some(Route::Delivery(_))) => Some(Self::Pending {
                route: route.clone(),
                kind: kind.clone(),
                payload: payload.clone(),
                run_at: *run_at,
                attempt: 0,
                claims: 0,
            }),
            _ => None,
        }
    }

    fn evolve(entity: &Self, event: &JobEvent) -> Result<Option<Self>, JobError> {
        use JobEvent::{
            Completed, LeaseRenewed, Rescheduled, RetryScheduled, Succeeded, VerdictSealed,
        };
        use JobState::{Claimed, Dead, Done, Pending};
        use Route::{Delivery, Entity, Independent};
        use Verdict::{Exhausted, Rejected, Success};

        let next = match (entity, event) {
            // Claim or lease-expiry re-claim: adopt the new claim, count it, keep
            // the attempt: a crash is not a failed attempt.
            (
                Pending {
                    route,
                    kind,
                    payload,
                    run_at,
                    attempt,
                    claims,
                }
                | Claimed {
                    route,
                    kind,
                    payload,
                    run_at,
                    attempt,
                    claims,
                    ..
                },
                JobEvent::Claimed {
                    exhaustion,
                    worker,
                    claim_id,
                    lease_until,
                },
            ) => Claimed {
                route: match (route, exhaustion) {
                    (Some(Entity), Some(DeadReason::Abandoned)) if *claims > 0 => {
                        Some(Delivery(Exhausted {
                            reason: DeadReason::Abandoned,
                            detail: FailureDetail::ClaimBudgetExhausted,
                        }))
                    }
                    (_, None) => route.clone(),
                    (_, Some(_)) => return Ok(None),
                },
                kind: kind.clone(),
                payload: payload.clone(),
                worker: worker.clone(),
                claim_id: claim_id.clone(),
                lease_until: *lease_until,
                run_at: *run_at,
                attempt: *attempt,
                claims: if exhaustion.is_some() || matches!(route, Some(Delivery(_))) {
                    *claims
                } else {
                    claims.checked_add(1).ok_or(JobError::ClaimOverflow)?
                },
            },
            (
                Claimed {
                    route,
                    kind,
                    payload,
                    worker,
                    claim_id: owner,
                    lease_until: current_deadline,
                    run_at,
                    attempt,
                    claims,
                },
                LeaseRenewed {
                    claim_id,
                    lease_until,
                },
            ) if owner == claim_id && current_deadline < lease_until => Claimed {
                route: route.clone(),
                kind: kind.clone(),
                payload: payload.clone(),
                worker: worker.clone(),
                claim_id: owner.clone(),
                lease_until: *lease_until,
                run_at: *run_at,
                attempt: *attempt,
                claims: *claims,
            },
            (
                Claimed {
                    kind,
                    payload,
                    route: Some(Entity),
                    run_at,
                    attempt,
                    ..
                },
                VerdictSealed {
                    verdict:
                        verdict @ (Success(_)
                        | Rejected(_)
                        | Exhausted {
                            reason: DeadReason::RetriesExhausted,
                            ..
                        }),
                },
            ) => Pending {
                route: Some(Delivery(verdict.clone())),
                kind: kind.clone(),
                payload: payload.clone(),
                run_at: *run_at,
                attempt: *attempt,
                claims: 0,
            },
            (
                Claimed {
                    kind,
                    route: Some(Independent),
                    ..
                },
                Completed {
                    verdict: Success(_),
                },
            )
            | (
                Claimed {
                    kind,
                    route: None | Some(Delivery(Success(_))),
                    ..
                },
                Succeeded,
            ) => Done { kind: kind.clone() },
            (
                Claimed {
                    kind,
                    route: Some(Independent),
                    ..
                },
                Completed {
                    verdict: Rejected(_),
                },
            ) => Dead {
                kind: kind.clone(),
                reason: DeadReason::Rejected,
            },
            (
                Claimed {
                    kind,
                    payload,
                    route,
                    claims,
                    attempt: previous,
                    ..
                },
                RetryScheduled {
                    run_at, attempt, ..
                },
            ) if match route {
                None => true,
                Some(Entity | Independent) => previous.checked_add(1) == Some(*attempt),
                Some(Delivery(_)) => false,
            } =>
            {
                Pending {
                    route: route.clone(),
                    kind: kind.clone(),
                    payload: payload.clone(),
                    run_at: *run_at,
                    attempt: *attempt,
                    claims: *claims,
                }
            }
            // A defer is a productive checkpoint, not a failure: keep the attempt,
            // re-arm run_at, and reset the claim budget so a poller may defer
            // indefinitely (the budget only catches claims with no outcome).
            (
                Claimed {
                    kind,
                    payload,
                    route,
                    attempt,
                    ..
                },
                Rescheduled { run_at },
            ) => Pending {
                route: route.clone(),
                kind: kind.clone(),
                payload: payload.clone(),
                run_at: *run_at,
                attempt: *attempt,
                claims: 0,
            },
            (Pending { kind, .. } | Claimed { kind, .. }, JobEvent::Dead { reason, .. })
                if entity.accepts_dead_letter(reason) =>
            {
                Dead {
                    kind: kind.clone(),
                    reason: reason.clone(),
                }
            }
            // Any other event for this state is a corrupt stream; surface it
            // loudly rather than silently no-op.
            _ => return Ok(None),
        };

        Ok(Some(next))
    }

    async fn initialize(_command: JobCommand) -> Result<Effect<Self>, JobError> {
        // Jobs are born from the enqueue flush (a raw `Enqueued` append), never a
        // command. An ack of a vanished job is a harmless no-op.
        uneventful()
    }

    async fn transition(&self, command: JobCommand) -> Result<Effect<Self>, JobError> {
        use DeadReason::RetriesExhausted;
        use JobCommand::{Kill, Record, Reschedule, RetrySchedule, Succeed};
        use JobEvent::{Completed, Dead, Rescheduled, RetryScheduled, Succeeded, VerdictSealed};
        use Route::{Delivery, Entity, Independent};
        use Verdict::{Exhausted, Rejected, Success};

        let Self::Claimed {
            claim_id: held,
            route,
            ..
        } = self
        else {
            return Err(JobError::Fenced);
        };

        if held != command.claim_id() {
            return Err(JobError::Fenced);
        }

        let event = match (route, command) {
            (Some(Entity), Record { verdict, .. }) => VerdictSealed { verdict },
            (
                Some(Independent),
                Record {
                    verdict: verdict @ (Success(_) | Rejected(_)),
                    ..
                },
            ) => Completed { verdict },
            (_, Reschedule { run_at, .. }) => Rescheduled { run_at },
            (Some(Delivery(Rejected(_))), Succeed { .. }) => Dead {
                reason: DeadReason::Rejected,
                error: FailureDetail::OperationRejected,
            },
            (Some(Delivery(Exhausted { reason, detail })), Succeed { .. }) => Dead {
                reason: reason.clone(),
                error: detail.clone(),
            },
            (None | Some(Delivery(Success(_))), Succeed { .. }) => Succeeded,
            (
                Some(Entity),
                Kill {
                    reason: RetriesExhausted,
                    error,
                    ..
                },
            ) => VerdictSealed {
                verdict: Exhausted {
                    reason: RetriesExhausted,
                    detail: error,
                },
            },
            (
                None | Some(Independent),
                Kill {
                    reason: RetriesExhausted,
                    error,
                    ..
                },
            ) => Dead {
                reason: RetriesExhausted,
                error,
            },
            (None, Kill { reason, error, .. }) => Dead { reason, error },
            (
                None | Some(Entity | Independent),
                RetrySchedule {
                    run_at,
                    attempt,
                    error,
                    ..
                },
            ) => RetryScheduled {
                run_at,
                attempt,
                error,
            },
            _ => return Err(JobError::UnsupportedSettlement),
        };

        if let Completed { verdict } | VerdictSealed { verdict } = &event {
            let has_nul = match verdict {
                Success(value) | Rejected(value) => contains_nul(value),
                Exhausted {
                    detail: FailureDetail::External(text),
                    ..
                } => text.contains('\0'),
                Exhausted { .. } => false,
            };

            if has_nul {
                return Err(JobError::InvalidVerdict(InvalidVerdict::NullCharacter));
            }

            checked_json(&event)?;

            if matches!(event, VerdictSealed { .. }) {
                let next = Self::evolve(self, &event)?.ok_or(JobError::UnsupportedSettlement)?;
                let encoded = encode_live_lifecycle(&next)?;
                serde_json::from_str::<serde_json::Value>(&encoded)?;
            }
        }

        Ok(Effect::Events(vec![event]))
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;
    use serde_json::json;

    use super::*;
    use crate::WorkerName;

    #[test]
    fn replay_distinguishes_framework_failures_from_identical_external_text() {
        use DeadReason::{Abandoned, Rejected, RetriesExhausted};
        use FailureDetail::{ClaimBudgetExhausted, ExecutionTimeout, External, OperationRejected};

        for (reason, detail, expected) in [
            (
                Abandoned,
                ClaimBudgetExhausted,
                json!({"kind": "ClaimBudgetExhausted"}),
            ),
            (
                Rejected,
                OperationRejected,
                json!({"kind": "OperationRejected"}),
            ),
            (
                RetriesExhausted,
                ExecutionTimeout {
                    limit: std::time::Duration::from_millis(125),
                },
                json!({"kind": "ExecutionTimeout", "limit": {"secs": 0, "nanos": 125_000_000}}),
            ),
        ] {
            let text = detail.to_string();
            let historical: JobEvent = serde_json::from_value(json!({
                "Dead": {"reason": reason, "error": text}
            }))
            .unwrap();

            assert_eq!(historical.event_version(), "1.0");
            assert!(
                matches!(historical, JobEvent::Dead { error: External(message), .. } if message == text)
            );

            let event = JobEvent::Dead {
                reason,
                error: detail,
            };

            let encoded = serde_json::to_value(&event).unwrap();

            assert_eq!(event.event_version(), "2.0");
            assert_eq!(encoded["Dead"]["error"], expected);
            assert_eq!(serde_json::from_value::<JobEvent>(encoded).unwrap(), event);
        }
    }

    fn claimed(route: Route, worker: WorkerId, claim_id: ClaimId, claims: u32) -> JobState {
        JobState::Claimed {
            route: Some(route),
            kind: JobKind::new("confirm"),
            payload: serde_json::json!({"order": 7}),
            worker,
            claim_id,
            lease_until: DateTime::from_timestamp(60, 0).unwrap(),
            run_at: DateTime::UNIX_EPOCH,
            attempt: 1,
            claims,
        }
    }

    proptest! {
        #[test]
        fn routed_retries_advance_exactly_one_failure_and_never_reopen_delivery(
            attempt in prop_oneof![Just(u32::MAX), Just(0), any::<u32>()],
            claims in any::<u32>(),
        ) {
            use JobState::{Claimed, Pending};
            use Route::{Delivery, Entity, Independent};

            let run_at = DateTime::from_timestamp(90, 0).unwrap();
            for route in [Entity, Independent, Delivery(Verdict::Success(json!(42)))] {
                let state = Claimed {
                    route: Some(route.clone()),
                    kind: JobKind::new("confirm"),
                    payload: json!({"order": 7}),
                    worker: WorkerId::new(WorkerName::new("owner")),
                    claim_id: ClaimId::new(),
                    lease_until: DateTime::from_timestamp(60, 0).unwrap(),
                    run_at: DateTime::UNIX_EPOCH,
                    attempt,
                    claims,
                };

                // Include corrupt counters that wrapped at the storage boundary.
                for next in [attempt, attempt.wrapping_add(1), attempt.wrapping_add(2)] {
                    let event = JobEvent::RetryScheduled {
                        run_at,
                        attempt: next,
                        error: FailureDetail::ExecutionTimeout { limit: std::time::Duration::from_secs(1) },
                    };

                    let advances_once = u64::from(next) == u64::from(attempt) + 1;
                    let expected = (advances_once && !matches!(route, Delivery(_))).then(|| {
                        Pending {
                            route: Some(route.clone()),
                            kind: JobKind::new("confirm"),
                            payload: json!({"order": 7}),
                            run_at,
                            attempt: next,
                            claims,
                        }
                    });

                    prop_assert_eq!(JobState::evolve(&state, &event).unwrap(), expected);
                }
            }
        }
    }

    #[test]
    fn only_execution_reclaims_consume_the_claim_budget() {
        use Route::{Delivery, Entity};

        let replacement = ClaimId::new();
        let worker = WorkerId::new(WorkerName::new("replacement"));
        let reclaim = JobEvent::Claimed {
            worker: worker.clone(),
            claim_id: replacement.clone(),
            lease_until: DateTime::from_timestamp(60, 0).unwrap(),
            exhaustion: None,
        };

        let executing = claimed(
            Entity,
            WorkerId::new(WorkerName::new("original")),
            ClaimId::new(),
            u32::MAX,
        );
        assert_eq!(
            JobState::evolve(&executing, &reclaim),
            Err(JobError::ClaimOverflow)
        );

        let route = Delivery(Verdict::Success(serde_json::json!(42)));
        let delivering = claimed(
            route.clone(),
            WorkerId::new(WorkerName::new("original")),
            ClaimId::new(),
            u32::MAX,
        );

        assert_eq!(
            JobState::evolve(&delivering, &reclaim).unwrap(),
            Some(claimed(route, worker, replacement, u32::MAX))
        );
    }

    #[tokio::test]
    async fn only_the_current_owner_can_seal_and_delivery_cannot_change_the_verdict() {
        use JobCommand::{Record, Succeed};
        use JobError::{Fenced, UnsupportedSettlement};
        use JobEvent::{Succeeded, VerdictSealed};
        use Route::{Delivery, Entity};
        use Verdict::{Rejected, Success};

        let owner = ClaimId::new();
        let execution = claimed(
            Entity,
            WorkerId::new(WorkerName::new("original")),
            owner.clone(),
            2,
        );
        let verdict = Success(serde_json::json!(42));
        let record = |claim_id| Record {
            claim_id,
            verdict: verdict.clone(),
        };

        assert!(matches!(
            execution.transition(record(ClaimId::new())).await,
            Err(Fenced)
        ));
        assert_eq!(JobState::evolve(&execution, &Succeeded).unwrap(), None);
        let Effect::Events(events) = execution.transition(record(owner.clone())).await.unwrap()
        else {
            panic!("recording a result must emit a seal");
        };

        assert_eq!(
            events,
            [VerdictSealed {
                verdict: verdict.clone()
            }]
        );

        let delivery = claimed(
            Delivery(verdict),
            WorkerId::new(WorkerName::new("worker")),
            owner.clone(),
            0,
        );
        let replacement = Record {
            claim_id: owner.clone(),
            verdict: Rejected(serde_json::json!("declined")),
        };

        assert!(matches!(
            delivery.transition(replacement).await,
            Err(UnsupportedSettlement)
        ));
        assert_eq!(JobState::evolve(&delivery, &events[0]).unwrap(), None);
        let Effect::Events(accepted) = delivery
            .transition(Succeed { claim_id: owner })
            .await
            .unwrap()
        else {
            panic!("accepted delivery must end the job");
        };

        assert_eq!(accepted, [Succeeded]);
    }

    #[test]
    fn a_worker_cannot_seal_abandonment_or_disguise_a_rejection_as_exhaustion() {
        use DeadReason::{Abandoned, Rejected};

        let state = claimed(
            Route::Entity,
            WorkerId::new(WorkerName::new("worker")),
            ClaimId::new(),
            2,
        );
        for reason in [Abandoned, Rejected] {
            let event = JobEvent::VerdictSealed {
                verdict: Verdict::Exhausted {
                    reason,
                    detail: FailureDetail::External("failure".to_owned()),
                },
            };

            assert_eq!(JobState::evolve(&state, &event).unwrap(), None);
        }
    }
}
