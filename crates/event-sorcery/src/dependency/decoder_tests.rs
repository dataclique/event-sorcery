//! Stored dependency decoding, registration and upcast invariants.

use cqrs_es::persist::{EventUpcaster, SerializedEvent};
use serde_json::json;
use std::error::Error;
use std::num::{IntErrorKind, ParseIntError};

use super::fixtures::{Alpha, AlphaEvent, Beta, BetaEvent, BetaFixture};
use crate::{
    DependencyDecodeError, DependencyDecoder, DependencyDecoderConfigError, OneOf, ReplayUpcaster,
    ScopedUpcaster, StreamIdentity,
};

type TwoEntityList = deps![Alpha, Beta];

fn envelopes() -> [SerializedEvent; 2] {
    let alpha = SerializedEvent::new(
        "a1".into(),
        17,
        "Alpha".into(),
        "AlphaBorn".into(),
        "1".into(),
        json!("Born"),
        json!({}),
    );
    let beta = SerializedEvent::new(
        "42".into(),
        17,
        "Beta".into(),
        "BetaSpawned".into(),
        "1".into(),
        json!("Spawned"),
        json!({}),
    );

    [alpha, beta]
}

#[test]
fn each_dependency_decodes_into_its_own_branch_with_a_typed_id() {
    use OneOf::{Here, There};

    let decoder = DependencyDecoder::<TwoEntityList>::new(vec![]).unwrap();
    let [alpha, beta] = envelopes();

    assert!(
        matches!(decoder.decode(alpha).unwrap(), Some(Here((id, AlphaEvent::Born))) if id == "a1")
    );
    assert!(matches!(
        decoder.decode(beta).unwrap(),
        Some(There(Here((42, BetaEvent::Spawned))))
    ));
}

#[test]
fn unsupported_versions_preserve_the_stream_and_event_type() {
    let decoder = DependencyDecoder::<TwoEntityList>::new(vec![]).unwrap();

    for mut stored in envelopes() {
        let original = StreamIdentity::new(&stored.aggregate_type, &stored.aggregate_id);
        let expected_type = stored.event_type.clone();
        stored.event_version = "9".into();

        assert!(matches!(
            decoder.decode(stored),
            Err(DependencyDecodeError::UnsupportedVersion {
                stream, sequence: 17, event_type, version,
            }) if stream == original && event_type == expected_type && version == "9"
        ));
    }
}

#[test]
fn a_supported_version_does_not_excuse_an_unknown_type() {
    let decoder = DependencyDecoder::<TwoEntityList>::new(vec![]).unwrap();

    for mut stored in envelopes() {
        let original = StreamIdentity::new(&stored.aggregate_type, &stored.aggregate_id);
        stored.event_type = "Unknown".into();

        assert!(matches!(
            decoder.decode(stored),
            Err(DependencyDecodeError::UnsupportedType { stream, sequence: 17, event_type })
                if stream == original && event_type == "Unknown"
        ));
    }
}

#[test]
fn invalid_ids_preserve_the_numeric_parser_error() {
    let decoder = DependencyDecoder::<TwoEntityList>::new(vec![]).unwrap();
    let [_, mut beta] = envelopes();
    beta.aggregate_id = "not-a-number".into();

    let Err(error) = decoder.decode(beta) else {
        panic!("expected an invalid dependency ID");
    };
    let cause = error
        .source()
        .unwrap()
        .downcast_ref::<ParseIntError>()
        .unwrap();

    assert_eq!(cause.kind(), &IntErrorKind::InvalidDigit);
    assert!(matches!(
        error,
        DependencyDecodeError::InvalidId { stream, sequence: 17, .. }
            if stream == StreamIdentity::new("Beta", "not-a-number")
    ));
}

#[test]
fn malformed_payloads_fail_only_for_declared_dependencies() {
    let decoder = DependencyDecoder::<TwoEntityList>::new(vec![]).unwrap();

    for mut stored in envelopes() {
        let original = StreamIdentity::new(&stored.aggregate_type, &stored.aggregate_id);
        stored.payload = json!(null);

        assert!(matches!(
            decoder.decode(stored.clone()),
            Err(DependencyDecodeError::Payload { stream, sequence: 17, source })
                if stream == original && source.is_data()
        ));

        stored.aggregate_type = "Ignored".into();
        assert!(decoder.decode(stored.clone()).unwrap().is_none());

        stored.aggregate_id = "not-a-number".into();
        assert!(decoder.decode(stored).unwrap().is_none());
    }
}

#[test]
fn different_dependencies_cannot_share_a_stored_name() {
    assert!(matches!(
        DependencyDecoder::<deps![Alpha, BetaFixture<true>]>::new(vec![]),
        Err(DependencyDecoderConfigError::DuplicateAggregateType(
            "Alpha"
        ))
    ));
}

#[test]
fn upcasters_must_target_a_declared_aggregate() {
    let undeclared = ScopedUpcaster {
        aggregate_type: "Alphas",
        upcaster: Box::new(RenameBorn),
    };

    assert!(matches!(
        DependencyDecoder::<TwoEntityList>::new(vec![undeclared]),
        Err(
            DependencyDecoderConfigError::UndeclaredUpcasterAggregateType {
                aggregate_type: "Alphas"
            }
        )
    ));
}

#[test]
fn each_upcaster_sees_the_output_of_the_previous_rule() {
    let decoder = DependencyDecoder::<TwoEntityList>::new(vec![
        ScopedUpcaster::for_entity::<Alpha>(RenameBorn),
        ScopedUpcaster::for_entity::<Alpha>(RequireBirthMarker),
    ])
    .unwrap();

    let [alpha, _] = envelopes();
    let legacy = SerializedEvent {
        event_type: "LegacyBorn".into(),
        event_version: "0".into(),
        payload: json!({"legacy": true}),
        ..alpha
    };

    let event = decoder.decode(legacy).unwrap();
    assert!(matches!(event, Some(OneOf::Here((id, AlphaEvent::Born))) if id == "a1"));
}

#[test]
fn renaming_requires_both_the_legacy_type_and_version() {
    use DependencyDecodeError::{UnsupportedType, UnsupportedVersion};

    let decoder =
        DependencyDecoder::<TwoEntityList>::new(vec![ScopedUpcaster::for_entity::<Alpha>(
            RenameBorn,
        )])
        .unwrap();
    let [current, _] = envelopes();

    assert!(matches!(
        decoder.decode(current.clone()).unwrap(),
        Some(OneOf::Here((id, AlphaEvent::Born))) if id == "a1"
    ));

    let old_version = SerializedEvent {
        event_version: "0".into(),
        ..current.clone()
    };
    assert!(matches!(
        decoder.decode(old_version),
        Err(UnsupportedVersion { version, .. }) if version == "0"
    ));

    let old_type = SerializedEvent {
        event_type: "LegacyBorn".into(),
        ..current
    };
    assert!(matches!(
        decoder.decode(old_type),
        Err(UnsupportedType { .. })
    ));
}

#[test]
fn a_later_upcaster_cannot_hide_an_identity_change() {
    let [alpha, beta] = envelopes();
    let original = StreamIdentity::new("Alpha", "a1");
    let changes = [
        (
            "aggregate ID",
            Redirect(|event| event.aggregate_id = "other".into()),
        ),
        (
            "aggregate type",
            Redirect(|event| event.aggregate_type = "Beta".into()),
        ),
        ("sequence", Redirect(|event| event.sequence = 2)),
    ];

    for (field, change) in changes {
        let restore = Redirect(|event| {
            event.aggregate_type = "Alpha".into();
            event.aggregate_id = "a1".into();
            event.sequence = 17;
        });
        let decoder = DependencyDecoder::<TwoEntityList>::new(vec![
            ScopedUpcaster::for_entity::<Alpha>(change),
            ScopedUpcaster::for_entity::<Alpha>(restore),
        ])
        .unwrap();

        assert!(matches!(
            decoder.decode(beta.clone()).unwrap(),
            Some(OneOf::There(OneOf::Here((42, BetaEvent::Spawned))))
        ));

        assert!(
            matches!(
                decoder.decode(alpha.clone()),
                Err(DependencyDecodeError::UpcastIdentity { stream, sequence: 17 }) if stream == original
            ),
            "expected an identity error after changing {field}"
        );
    }
}

#[derive(Debug, thiserror::Error)]
#[error("legacy birth marker is missing")]
struct MissingBirthMarker;

#[test]
fn rejected_legacy_payload_stops_before_a_later_rule_can_accept_it() {
    let decoder = DependencyDecoder::<TwoEntityList>::new(vec![
        ScopedUpcaster::for_entity::<Alpha>(RequireBirthMarker),
        ScopedUpcaster::for_entity::<Alpha>(UpgradeBorn),
    ])
    .unwrap();
    let [alpha, _] = envelopes();
    let malformed = SerializedEvent {
        event_version: "0".into(),
        payload: json!({}),
        ..alpha
    };

    let Err(DependencyDecodeError::Upcast {
        stream,
        sequence,
        source,
    }) = decoder.decode(malformed)
    else {
        panic!("expected the first transformation to reject the missing birth marker");
    };

    assert_eq!(stream, StreamIdentity::new("Alpha", "a1"));
    assert_eq!(sequence, 17);
    assert!(source.is::<MissingBirthMarker>());
}

struct RequireBirthMarker;

impl ReplayUpcaster for RequireBirthMarker {
    fn try_upcast(
        &self,
        event: SerializedEvent,
    ) -> Result<SerializedEvent, Box<dyn Error + Send + Sync>> {
        if !UpgradeBorn.can_upcast(&event.event_type, &event.event_version) {
            return Ok(event);
        }

        event.payload.get("legacy").ok_or(MissingBirthMarker)?;
        Ok(UpgradeBorn.upcast(event))
    }
}

struct RenameBorn;

impl EventUpcaster for RenameBorn {
    fn can_upcast(&self, event_type: &str, version: &str) -> bool {
        (event_type, version) == ("LegacyBorn", "0")
    }

    fn upcast(&self, mut event: SerializedEvent) -> SerializedEvent {
        assert_eq!(event.event_type, "LegacyBorn");
        assert_eq!(event.event_version, "0");

        event.event_type = "AlphaBorn".into();
        event
    }
}

struct UpgradeBorn;

impl EventUpcaster for UpgradeBorn {
    fn can_upcast(&self, event_type: &str, version: &str) -> bool {
        (event_type, version) == ("AlphaBorn", "0")
    }

    fn upcast(&self, mut event: SerializedEvent) -> SerializedEvent {
        event.event_version = "1".into();
        event.payload = json!("Born");
        event
    }
}

struct Redirect(fn(&mut SerializedEvent));

impl EventUpcaster for Redirect {
    fn can_upcast(&self, _event_type: &str, _version: &str) -> bool {
        true
    }

    fn upcast(&self, mut event: SerializedEvent) -> SerializedEvent {
        let Self(change) = self;
        change(&mut event);
        event
    }
}
