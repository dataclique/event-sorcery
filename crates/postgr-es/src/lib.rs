//! PostgreSQL repositories, migrations and native persistence adapters.

mod backend;
mod commit_outcome;
mod committed_feed;
mod event_repository;
pub mod projection_checkpoint;
mod projection_recovery;
mod recovery;
mod view_repository;

pub use backend::{PostgresBackend, PostgresStoreRepository};
pub use commit_outcome::UnknownCommitOutcome;
pub use committed_feed::{
    ActivateFeedError, OpenFeedError, ProvisionFeedError, activate_committed_feed,
    provision_committed_feed,
};
pub use event_repository::{MIGRATOR, PostgresBackendError, PostgresEventRepository};
pub use indexed_query::ProjectionQueryError;
pub use view_repository::{PostgresViewBackend, PostgresViewRepository, ProjectionVersionError};
