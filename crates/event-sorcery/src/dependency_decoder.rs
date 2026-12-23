//! Decode stored events into a projection's typed dependency union.

use cqrs_es::DomainEvent;
use cqrs_es::persist::{EventUpcaster, SerializedEvent};
use std::collections::HashSet;
use std::error::Error;
use std::marker::PhantomData;

use crate::{EntityList, EventSourced, StreamIdentity};

/// Only a constructed decoder can start dispatch; callers cannot forge this token.
#[doc(hidden)]
pub struct Validated(());

const VALIDATED: Validated = Validated(());

type UpcastFn = Box<
    dyn Fn(SerializedEvent) -> Result<SerializedEvent, Box<dyn Error + Send + Sync>> + Send + Sync,
>;

/// One upcaster and the stored aggregate type to which it applies.
pub struct ScopedUpcaster {
    /// Stored aggregate type, not the event type inspected by the upcaster.
    pub aggregate_type: &'static str,
    upcaster: UpcastFn,
}

impl ScopedUpcaster {
    /// Scope an [`EventUpcaster`] to the stored aggregate type declared by the entity.
    pub fn for_entity<Entity: EventSourced>(upcaster: impl EventUpcaster + 'static) -> Self {
        Self {
            aggregate_type: Entity::AGGREGATE_TYPE,
            upcaster: Box::new(move |event| {
                if upcaster.can_upcast(&event.event_type, &event.event_version) {
                    Ok(upcaster.upcast(event))
                } else {
                    Ok(event)
                }
            }),
        }
    }

    /// Scope a fallible transformation to the stored aggregate type declared by the entity.
    ///
    /// Return unrelated types and versions unchanged. An error stops the chain
    /// before any later rule or projection can consume the event.
    pub fn try_for_entity<Entity: EventSourced>(
        upcaster: impl Fn(SerializedEvent) -> Result<SerializedEvent, Box<dyn Error + Send + Sync>>
        + Send
        + Sync
        + 'static,
    ) -> Self {
        Self {
            aggregate_type: Entity::AGGREGATE_TYPE,
            upcaster: Box::new(upcaster),
        }
    }

    pub(crate) fn apply(
        &self,
        event: SerializedEvent,
    ) -> Result<SerializedEvent, Box<dyn Error + Send + Sync>> {
        (self.upcaster)(event)
    }
}

/// Decodes events for a declared dependency list using ordered upcasters.
///
/// Use the type-position form of [`crate::deps`] to declare dependency lists.
/// Stored envelopes must go through `DependencyDecoder` so dispatch uses a
/// validated list.
pub struct DependencyDecoder<Dependencies> {
    upcasters: Vec<ScopedUpcaster>,
    dependencies: PhantomData<fn() -> Dependencies>,
}

impl<Dependencies: EntityList> DependencyDecoder<Dependencies> {
    /// Prepare a decoder with replay upcasters in application order.
    /// Each upcaster runs only for its specified stored aggregate type.
    ///
    /// For deterministic replay, reconstruct an equivalent ordered upcaster chain
    /// from immutable, versioned inputs. Upcaster selection and transformation must
    /// not depend on the clock, mutable settings, current state, or external effects.
    ///
    /// Rejects duplicate dependency aggregate types and upcasters scoped to an
    /// aggregate type outside the dependency list.
    pub fn new(upcasters: Vec<ScopedUpcaster>) -> Result<Self, DependencyDecoderConfigError> {
        let mut types = HashSet::new();
        Dependencies::validate_dependency_types(&mut types)?;

        for rule in &upcasters {
            let aggregate_type = rule.aggregate_type;
            if !types.contains(aggregate_type) {
                return Err(
                    DependencyDecoderConfigError::UndeclaredUpcasterAggregateType {
                        aggregate_type,
                    },
                );
            }
        }

        Ok(Self {
            upcasters,
            dependencies: PhantomData,
        })
    }

    /// Decode a relevant CQRS JSON envelope, or return `None` for an undeclared type.
    ///
    /// For committed replay, validate each envelope through the reader and supply
    /// feed order. `None` does not establish that the envelope or its position is valid.
    pub fn decode(
        &self,
        stored: SerializedEvent,
    ) -> Result<Option<Dependencies::Event>, DependencyDecodeError> {
        Dependencies::decode_stored_event(stored, &self.upcasters, VALIDATED)
    }
}

pub(crate) fn upcast(
    mut stored: SerializedEvent,
    stream: &StreamIdentity,
    upcasters: &[ScopedUpcaster],
) -> Result<SerializedEvent, DependencyDecodeError> {
    let sequence = stored.sequence;

    for rule in upcasters {
        if rule.aggregate_type != stream.aggregate_type {
            continue;
        }

        // Check each step: a later rule could otherwise hide an identity change.
        stored = rule
            .apply(stored)
            .map_err(|source| DependencyDecodeError::Upcast {
                stream: stream.clone(),
                sequence,
                source,
            })?;

        if stored.aggregate_type != stream.aggregate_type
            || stored.aggregate_id != stream.aggregate_id
            || stored.sequence != sequence
        {
            return Err(DependencyDecodeError::UpcastIdentity {
                stream: stream.clone(),
                sequence,
            });
        }
    }

    Ok(stored)
}

pub(crate) fn decode_payload<Event: DomainEvent>(
    stored: SerializedEvent,
    stream: StreamIdentity,
) -> Result<Event, DependencyDecodeError> {
    use DependencyDecodeError::{Payload, UnsupportedType, UnsupportedVersion};

    let sequence = stored.sequence;
    let event: Event = match serde_json::from_value(stored.payload) {
        Ok(event) => event,
        Err(source) => {
            return Err(Payload {
                stream,
                sequence,
                source,
            });
        }
    };

    if event.event_type() != stored.event_type {
        return Err(UnsupportedType {
            stream,
            sequence,
            event_type: stored.event_type,
        });
    }

    if event.event_version() != stored.event_version {
        return Err(UnsupportedVersion {
            stream,
            sequence,
            event_type: stored.event_type,
            version: stored.event_version,
        });
    }

    Ok(event)
}

/// An invalid dependency list or upcaster registration detected at construction.
#[derive(Debug, thiserror::Error)]
pub enum DependencyDecoderConfigError {
    /// More than one dependency uses this aggregate type.
    #[error("duplicate dependency aggregate type '{0}'")]
    DuplicateAggregateType(&'static str),
    /// An upcaster targets an aggregate type absent from the dependency list.
    #[error("upcaster targets undeclared dependency aggregate type '{aggregate_type}'")]
    UndeclaredUpcasterAggregateType {
        /// Stored aggregate type declared by the upcaster.
        aggregate_type: &'static str,
    },
}

/// Failure to decode a stored event for a declared dependency.
#[derive(Debug, thiserror::Error)]
pub enum DependencyDecodeError {
    /// The stored ID did not parse as the declared dependency's ID type.
    #[error("invalid dependency ID for {stream:?} at sequence {sequence}")]
    InvalidId {
        /// Original stored stream with the invalid ID.
        stream: StreamIdentity,
        /// Original sequence within the stream.
        sequence: usize,
        /// Parser failure from the declared dependency's ID type.
        #[source]
        source: Box<dyn Error + Send + Sync>,
    },
    /// A registered transformation rejected the stored event.
    #[error("cannot upcast dependency event for {stream:?} at sequence {sequence}")]
    Upcast {
        /// Original stream, before applying upcasters.
        stream: StreamIdentity,
        /// Original sequence within the stream.
        sequence: usize,
        /// Failure reported by the first unsuccessful transformation.
        #[source]
        source: Box<dyn Error + Send + Sync>,
    },
    /// An upcaster modified aggregate identity or sequence.
    #[error("upcaster changed the identity or sequence of {stream:?} at sequence {sequence}")]
    UpcastIdentity {
        /// Original stored stream, before applying the upcaster.
        stream: StreamIdentity,
        /// Original sequence within the stream.
        sequence: usize,
    },
    /// The payload could not deserialize after upcasting. A missing upcaster
    /// for a legacy JSON shape or unknown event variant can surface here before
    /// the decoded event's type and version can be compared to the envelope.
    #[error("invalid dependency event payload for {stream:?} at sequence {sequence}")]
    Payload {
        /// Original stored stream, before applying upcasters.
        stream: StreamIdentity,
        /// Original sequence within the stream.
        sequence: usize,
        /// JSON decoding failure.
        #[source]
        source: serde_json::Error,
    },
    /// The post-upcast envelope type does not match the successfully decoded event.
    /// If deserialization fails first, the error is [`Self::Payload`].
    #[error(
        "unsupported dependency event type '{event_type}' for {stream:?} at sequence {sequence}"
    )]
    UnsupportedType {
        /// Original stored stream, before applying upcasters.
        stream: StreamIdentity,
        /// Original sequence within the stream.
        sequence: usize,
        /// Event type after applying the ordered upcasters.
        event_type: String,
    },
    /// The post-upcast envelope version does not match the successfully decoded event.
    /// If deserialization fails first, the error is [`Self::Payload`].
    #[error(
        "unsupported version '{version}' for '{event_type}' in {stream:?} at sequence {sequence}"
    )]
    UnsupportedVersion {
        /// Original stored stream, before applying upcasters.
        stream: StreamIdentity,
        /// Original sequence within the stream.
        sequence: usize,
        /// Event type after applying the ordered upcasters.
        event_type: String,
        /// Version after applying the ordered upcasters.
        version: String,
    },
}
