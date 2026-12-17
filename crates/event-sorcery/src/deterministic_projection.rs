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
    ///
    /// A storage-free fold does not need payload equality:
    ///
    /// ```
    /// use event_sorcery::{Dependent, Never, Nil, Projection};
    ///
    /// #[derive(Default, serde::Serialize, serde::Deserialize)]
    /// struct Payload;
    ///
    /// struct Fold;
    ///
    /// impl Dependent for Fold {
    ///     type Dependencies = Nil;
    /// }
    ///
    /// impl Projection for Fold {
    ///     type Payload = Payload;
    ///     type Error = Never;
    ///
    ///     fn apply(&self, _: Payload, event: Never) -> Result<Payload, Never> {
    ///         match event {}
    ///     }
    /// }
    /// ```
    ///
    type Payload: Default + Serialize + DeserializeOwned + Send + Sync + 'static;
    /// Domain failure when a dependency event cannot be folded.
    type Error: Error + Send + Sync + 'static;

    /// Return the next payload or a typed failure for this dependency event.
    fn apply(
        &self,
        current: Self::Payload,
        event: <Self::Dependencies as EntityList>::Event,
    ) -> Result<Self::Payload, Self::Error>;
}
