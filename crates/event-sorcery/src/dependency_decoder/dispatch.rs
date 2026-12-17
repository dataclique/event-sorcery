//! Walk the dependency list, decoding only the matching aggregate.

use cqrs_es::DomainEvent;
use cqrs_es::persist::SerializedEvent;
use std::collections::HashSet;
use std::error::Error;
use std::str::FromStr;

use super::{
    DecodeDependencies, DependencyDecodeError, DependencyDecoderConfigError, ScopedUpcaster,
};
use crate::{Cons, EntityList, EventSourced, Nil, OneOf, StreamIdentity};

/// Only a constructed decoder can start dispatch; callers cannot forge this token.
pub struct Validated(());

pub(super) const VALIDATED: Validated = Validated(());

/// Private implementation of the public `DecodeDependencies` bound.
pub trait StoredDispatch: EntityList {
    fn validate(types: &mut HashSet<&'static str>) -> Result<(), DependencyDecoderConfigError>;

    fn decode(
        stored: SerializedEvent,
        upcasters: &[ScopedUpcaster],
        validated: Validated,
    ) -> Result<Option<Self::Event>, DependencyDecodeError>;
}

impl StoredDispatch for Nil {
    fn validate(_types: &mut HashSet<&'static str>) -> Result<(), DependencyDecoderConfigError> {
        Ok(())
    }

    fn decode(
        _stored: SerializedEvent,
        _upcasters: &[ScopedUpcaster],
        _validated: Validated,
    ) -> Result<Option<Self::Event>, DependencyDecodeError> {
        Ok(None)
    }
}

impl<Head, Tail> StoredDispatch for Cons<Head, Tail>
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
        stored: SerializedEvent,
        upcasters: &[ScopedUpcaster],
        validated: Validated,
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

        let stored = upcast(stored, &stream, upcasters)?;
        let event = decode_payload::<Head::Event>(stored, stream)?;

        Ok(Some(OneOf::Here((id, event))))
    }
}

fn upcast(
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
        stored =
            rule.upcaster
                .try_upcast(stored)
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

fn decode_payload<Event: DomainEvent>(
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
