//! Decode stored events into a projection's typed dependency union.

use cqrs_es::DomainEvent;
use cqrs_es::persist::{EventUpcaster, SerializedEvent};
use std::collections::HashSet;
use std::error::Error;
use std::marker::PhantomData;
use std::str::FromStr;

use crate::{Cons, EventSourced, Nil, OneOf, StreamIdentity};

/// One upcaster and the stored aggregate type to which it applies.
pub struct ScopedUpcaster {
    /// Stored aggregate type, not the event type inspected by the upcaster.
    pub aggregate_type: &'static str,
    /// Transformation applied in registration order within this aggregate.
    pub upcaster: Box<dyn EventUpcaster>,
}

impl ScopedUpcaster {
    /// Scope a transformation to the stored aggregate type declared by the entity.
    pub fn for_entity<Entity: EventSourced>(upcaster: impl EventUpcaster + 'static) -> Self {
        Self {
            aggregate_type: Entity::AGGREGATE_TYPE,
            upcaster: Box::new(upcaster),
        }
    }
}

/// Decodes events for a declared dependency list using ordered CQRS upcasters.
pub struct DependencyDecoder<Dependencies> {
    upcasters: Vec<ScopedUpcaster>,
    dependencies: PhantomData<fn() -> Dependencies>,
}

impl<Dependencies: DecodeDependencies> DependencyDecoder<Dependencies> {
    /// Prepare a decoder with CQRS upcasters in application order.
    /// Each upcaster runs only for its specified stored aggregate type.
    ///
    /// For deterministic replay, reconstruct an equivalent ordered upcaster chain
    /// from immutable, versioned inputs. Upcaster selection and transformation must
    /// not depend on the clock, mutable settings, current state, or external effects.
    ///
    /// Rejects duplicate dependency aggregate types and upcasters scoped to an
    /// aggregate type outside the dependency list.
    /// Dependency ID parsers must return a thread-safe error with a static lifetime
    /// so failed decoding can preserve its source. This bound is specific to replay.
    pub fn new(upcasters: Vec<ScopedUpcaster>) -> Result<Self, DependencyDecoderConfigError> {
        let mut types = HashSet::new();
        Dependencies::validate(&mut types)?;
        for upcaster in &upcasters {
            if !types.contains(upcaster.aggregate_type) {
                return Err(
                    DependencyDecoderConfigError::UndeclaredUpcasterAggregateType {
                        aggregate_type: upcaster.aggregate_type,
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
        Dependencies::decode(stored, &self.upcasters, dispatch::VALIDATED)
    }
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

/// Dependency lists supported by [`DependencyDecoder`].
///
/// Use the type-position form of [`crate::deps`] to declare these lists. Stored
/// envelopes must go through `DependencyDecoder` so dispatch uses a validated list.
///
/// ```compile_fail,E0576
/// use event_sorcery::DecodeDependencies;
/// <event_sorcery::Nil as DecodeDependencies>::decode(todo!(), &[]);
/// ```
///
/// ```compile_fail,E0061
/// use event_sorcery::DecodeDependencies;
/// fn unchecked<List: DecodeDependencies>(event: cqrs_es::persist::SerializedEvent) {
///     let _ = List::decode(event, &[]);
/// }
/// ```
pub trait DecodeDependencies: dispatch::StoredDispatch {}

impl<List: dispatch::StoredDispatch> DecodeDependencies for List {}

mod dispatch {
    use cqrs_es::persist::SerializedEvent;
    use std::collections::HashSet;

    use super::{DependencyDecodeError, DependencyDecoderConfigError, ScopedUpcaster};
    use crate::EntityList;

    pub struct Validated(());

    pub(super) const VALIDATED: Validated = Validated(());

    pub trait StoredDispatch: EntityList {
        fn validate(types: &mut HashSet<&'static str>) -> Result<(), DependencyDecoderConfigError>;

        fn decode(
            stored: SerializedEvent,
            upcasters: &[ScopedUpcaster],
            validated: Validated,
        ) -> Result<Option<Self::Event>, DependencyDecodeError>;
    }
}

impl dispatch::StoredDispatch for Nil {
    fn validate(_types: &mut HashSet<&'static str>) -> Result<(), DependencyDecoderConfigError> {
        Ok(())
    }

    fn decode(
        _stored: SerializedEvent,
        _upcasters: &[ScopedUpcaster],
        _validated: dispatch::Validated,
    ) -> Result<Option<Self::Event>, DependencyDecodeError> {
        Ok(None)
    }
}

impl<Head, Tail> dispatch::StoredDispatch for Cons<Head, Tail>
where
    Head: EventSourced,
    Tail: DecodeDependencies,
    <Head::Id as FromStr>::Err: Error + Send + Sync + 'static,
{
    fn validate(types: &mut HashSet<&'static str>) -> Result<(), DependencyDecoderConfigError> {
        if !types.insert(Head::AGGREGATE_TYPE) {
            return Err(DependencyDecoderConfigError::DuplicateAggregateType(
                Head::AGGREGATE_TYPE,
            ));
        }
        Tail::validate(types)
    }

    fn decode(
        mut stored: SerializedEvent,
        upcasters: &[ScopedUpcaster],
        validated: dispatch::Validated,
    ) -> Result<Option<Self::Event>, DependencyDecodeError> {
        if stored.aggregate_type != Head::AGGREGATE_TYPE {
            return Ok(Tail::decode(stored, upcasters, validated)?.map(OneOf::There));
        }

        let stream = StreamIdentity::new(&stored.aggregate_type, &stored.aggregate_id);
        let sequence = stored.sequence;
        let id = stored.aggregate_id.parse::<Head::Id>().map_err(|source| {
            DependencyDecodeError::InvalidId {
                stream: stream.clone(),
                sequence,
                source: Box::new(source),
            }
        })?;

        for ScopedUpcaster {
            aggregate_type,
            upcaster,
        } in upcasters
        {
            if *aggregate_type == Head::AGGREGATE_TYPE
                && upcaster.can_upcast(&stored.event_type, &stored.event_version)
            {
                stored = upcaster.upcast(stored);
                if stored.aggregate_type != stream.aggregate_type
                    || stored.aggregate_id != stream.aggregate_id
                    || stored.sequence != sequence
                {
                    return Err(DependencyDecodeError::UpcastIdentity { stream, sequence });
                }
            }
        }

        let event: Head::Event = match serde_json::from_value(stored.payload) {
            Ok(event) => event,
            Err(source) => {
                return Err(DependencyDecodeError::Payload {
                    stream,
                    sequence,
                    source,
                });
            }
        };
        if event.event_type() != stored.event_type {
            return Err(DependencyDecodeError::UnsupportedType {
                stream,
                sequence,
                event_type: stored.event_type,
            });
        }
        if event.event_version() != stored.event_version {
            return Err(DependencyDecodeError::UnsupportedVersion {
                stream,
                sequence,
                event_type: stored.event_type,
                version: stored.event_version,
            });
        }
        Ok(Some(OneOf::Here((id, event))))
    }
}
