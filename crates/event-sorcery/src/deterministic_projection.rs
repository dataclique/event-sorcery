//! Synchronous folds over typed events from multiple aggregates.

use serde::Serialize;
use serde::de::DeserializeOwned;
use std::error::Error;

use crate::{Dependent, EntityList};

/// Derives a read model from ordered dependency events without external effects.
///
/// Replay must use the same ordered inputs and equivalent immutable, versioned
/// configuration. Implementations must not consult mutable settings, the clock,
/// or current aggregate state, and must not dispatch commands or invoke reactors.
pub trait Projection: Dependent {
    /// Read model payload; `Default` represents its empty state.
    /// Equality must include all state observable by future folds, and JSON round trips
    /// must preserve that state so replay can resume from any published checkpoint.
    type Payload: Default + PartialEq + Serialize + DeserializeOwned + Send + Sync;
    /// Domain failure when a dependency event cannot be folded.
    type Error: Error + Send + Sync;

    /// Return the next payload or a typed failure for this dependency event.
    fn apply(
        &self,
        current: &Self::Payload,
        event: <Self::Dependencies as EntityList>::Event,
    ) -> Result<Self::Payload, Self::Error>;
}
