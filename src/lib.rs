//! Facade crate for event-sorcery.
//!
//! Re-exports [`event_sorcery_core`] by default and [`event_sorcery_job`] when
//! the `jobs` feature (enabled by default) is active. Entity-only consumers can
//! disable default features to avoid pulling in Apalis and worker dependencies.

/// Entity and job implementations must explicitly configure their storage and identity.
///
/// ```
/// # fn main() {}
/// include!(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/public_configuration.rs"));
/// entity_configuration! {
///     const SNAPSHOT_SIZE: usize = 10;
///     const COMPACTION_POLICY: CompactionPolicy = CompactionPolicy::Retain;
/// }
/// job_configuration! { type Id = Never; }
/// ```
///
/// ```compile_fail,E0046
/// # fn main() {}
/// include!(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/public_configuration.rs"));
/// entity_configuration! { const COMPACTION_POLICY: CompactionPolicy = CompactionPolicy::Retain; }
/// ```
///
/// ```compile_fail,E0046
/// # fn main() {}
/// include!(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/public_configuration.rs"));
/// entity_configuration! { const SNAPSHOT_SIZE: usize = 10; }
/// ```
///
/// ```compile_fail,E0046
/// # fn main() {}
/// include!(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/public_configuration.rs"));
/// job_configuration! {}
/// ```
#[cfg(feature = "jobs")]
mod configuration_contracts {}

pub use event_sorcery_core::{
    AggregateError, CheckedCommit, Column, CommitReceipt, CommitRequest, CompactionPolicy, Cons,
    Contains, DecodeError, Dependent, DispatchNotBuffered, DomainError, DomainEvent, Effect,
    EngineError, EntityList, EventBackend, EventPosition, EventSourced, EventUpcaster, Fold,
    HasEntity, Here, JobDispatch, JobList, LifecycleError, MaterializedView, MaterializedViewError,
    MaterializedViewRecoveryMode, MaterializedViewReplay, MaterializedViewReplayRow, Never, Nil,
    OneOf, OpaqueCommitRequest, OpaqueProposedEvent, OpaqueStoredEvent, PendingJob, PreparedCommit,
    PreparedJob, PreparedSnapshot, Projection, ProjectionId, RETRY_BASE_DELAY_MS,
    RETRY_MAX_ATTEMPTS, RETRY_MAX_DELAY_MS, Reactor, ReactorContext, ReconcileError,
    SCHEMA_REGISTRY_ID, SchemaReconciliation, SchemaRegistry, SchemaRegistryWriter, SchemaTarget,
    SendError, SnapshotHistory, SnapshotUpdate, Store, StoreBuilder, StreamIdentity, SyncFold,
    Table, There, ViewUpdateError, decode_opaque_payload, deps, encode_opaque_payload,
    guard_snapshot, load_entity, projection, reconcile_schema, register_schema, retry_with_backoff,
    send_command, uneventful, validate_expected_version, validate_materialized_view_recovery,
    validate_snapshot_history,
};

#[cfg(feature = "test-support")]
pub use event_sorcery_core::{
    ReactorHarness, SpyReactor, TestHarness, TestResult, TestStore, replay, test_store,
};

#[cfg(not(feature = "jobs"))]
pub use event_sorcery_core::{Fx, fx, fx_marker};

#[cfg(feature = "jobs")]
pub use event_sorcery_job::{
    __worker, Backoff, ClaimDecision, ClaimOutcome, ClaimRead, ClaimedJob, Clock, DeadReason,
    DeliveryPolicy, Dispatch, DispatchError, DispatchEvent, DispatchFailure, DispatchOutcome,
    DispatchRefused, DispatchReplay, DispatchResult, DispatchStatus, DispatchedJob, FailureDetail,
    Fx, JOB_AGGREGATE_TYPE, Job, JobClaimHandle, JobClaimResult, JobContext, JobEnqueueError,
    JobFailure, JobId, JobKind, JobLeaseResult, JobOutcome, JobPollOrder, JobRuntime,
    JobRuntimeError, JobScheduleError, JobSettlement, JobSettlementFoldError, JobSettlementResult,
    JobStatus, JobStoreError, LeaseRenewal, LoadError, OriginDeliveryError, PersistenceBackend,
    PreparedJobRenewal, Settled, SettledFailure, WorkerConfig, WorkerName, WorkerSettlementError,
    fx, fx_marker, jobs, kickoff, pending_job, plan_job_renewal, worker,
};

#[cfg(all(feature = "jobs", feature = "test-support"))]
pub use event_sorcery_job::{
    RecoveredJobQueryError, buffer_pending_job, plan_test_claim, process_test_task,
    recover_job_queue_row, test_job_poller, with_pending_jobs,
};
