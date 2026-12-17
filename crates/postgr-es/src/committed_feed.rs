//! PostgreSQL committed feed. Provisioning establishes provenance; opening checks it.
//! Readers and fenced writers share the same validation of the durable head.

mod access;
mod head;
mod open;
mod provision;
mod reader;
mod schema;
mod writer;

pub use open::OpenFeedError;
pub use provision::{
    ActivateFeedError, ProvisionFeedError, activate_committed_feed, provision_committed_feed,
};

pub(crate) use access::verify_runtime_feed_access;
pub(crate) use head::read_head;
pub(crate) use open::{verify_open_feed, verify_runtime_feed};
#[cfg(test)]
pub(crate) use provision::activate_fresh_feed;
pub(crate) use schema::{MissingStorageSchema, application_schema, storage_schema};
pub(crate) use writer::FeedAppend;

#[cfg(test)]
use access::validate_runtime_feed_access;
#[cfg(test)]
use writer::{FeedPositionExhausted, FeedWriteMode};

#[cfg(test)]
mod activation_tests;
#[cfg(test)]
mod fence_tests;
#[cfg(test)]
mod reader_tests;
#[cfg(test)]
pub(super) mod tests;
#[cfg(test)]
mod transaction_tests;
