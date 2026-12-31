//! Fold member registrations and badge awards without storage or side effects.

#[path = "projection/aggregates.rs"]
mod aggregates;

use cqrs_es::persist::SerializedEvent;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::BTreeMap;
use std::num::NonZeroUsize;

use event_sorcery::projection::{ReplayDriver, ReplayStep, RowFence};
use event_sorcery::{
    DecodeError, Dependent, EntityList, HasEntity, Never, Projection, StreamIdentity, deps,
};

use aggregates::{Badge, BadgeAwarded, BadgeId, Member, MemberId, MemberRegistered};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct BadgeDirectory {
    #[serde(flatten)]
    config: DirectoryConfig,
    members: BTreeMap<MemberId, BTreeMap<BadgeId, String>>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "version")]
enum DirectoryConfig {
    #[serde(rename = "1")]
    V1 { badge_label: String },
}

#[derive(Debug, PartialEq, Eq, thiserror::Error)]
#[error("badge {badge_id} was awarded to unregistered member {member_id}")]
struct UnregisteredMember {
    member_id: MemberId,
    badge_id: BadgeId,
}

deps!(BadgeDirectory, [Member, Badge]);

impl BadgeDirectory {
    fn genesis(config: DirectoryConfig) -> Self {
        Self {
            config,
            members: BTreeMap::new(),
        }
    }
}

impl Projection for BadgeDirectory {
    type Error = UnregisteredMember;

    fn apply(
        mut self,
        event: <Self::Dependencies as EntityList>::Event,
    ) -> Result<Self, Self::Error> {
        let DirectoryConfig::V1 { badge_label } = &self.config;

        event
            .sync()
            .on(|member_id, MemberRegistered| {
                self.members.entry(member_id).or_default();
                Ok(())
            })
            .on(|badge_id, BadgeAwarded { member_id }| {
                let Some(badges) = self.members.get_mut(&member_id) else {
                    return Err(UnregisteredMember {
                        member_id,
                        badge_id,
                    });
                };

                badges.insert(badge_id, badge_label.clone());
                Ok(())
            })
            .exhaustive()?;

        Ok(self)
    }
}

type DirectoryEvent = <<BadgeDirectory as Dependent>::Dependencies as EntityList>::Event;

fn registration() -> DirectoryEvent {
    <deps![Member, Badge] as HasEntity<Member>>::inject(MemberId("riley".into()), MemberRegistered)
}

fn award(badge_id: BadgeId) -> DirectoryEvent {
    <deps![Member, Badge] as HasEntity<Badge>>::inject(
        badge_id,
        BadgeAwarded {
            member_id: MemberId("riley".into()),
        },
    )
}

#[test]
fn replay_uses_supplied_order_and_immutable_versioned_configuration() {
    let recorded_config = r#"{"version":"1","badge_label":"mentor"}"#;
    let first: DirectoryConfig = serde_json::from_str(recorded_config).unwrap();
    let rebuilt: DirectoryConfig = serde_json::from_str(recorded_config).unwrap();

    let replay = |config: &DirectoryConfig| {
        [registration(), award(BadgeId(7))].into_iter().try_fold(
            BadgeDirectory::genesis(config.clone()),
            BadgeDirectory::apply,
        )
    };

    let expected = BadgeDirectory {
        config: first.clone(),
        members: BTreeMap::from([(
            MemberId("riley".into()),
            BTreeMap::from([(BadgeId(7), "mentor".into())]),
        )]),
    };

    assert_eq!(replay(&first).unwrap(), expected);
    assert_eq!(replay(&rebuilt).unwrap(), expected);

    let alternate = serde_json::from_str(r#"{"version":"1","badge_label":"guide"}"#).unwrap();
    assert_eq!(
        replay(&alternate).unwrap(),
        BadgeDirectory {
            config: alternate,
            members: BTreeMap::from([(
                MemberId("riley".into()),
                BTreeMap::from([(BadgeId(7), "guide".into())])
            )]),
        },
    );
}

#[test]
fn checkpoint_restores_the_configured_directory_before_the_first_event() {
    let genesis = BadgeDirectory::genesis(DirectoryConfig::V1 {
        badge_label: "mentor".into(),
    });

    let mut driver =
        ReplayDriver::rebuild::<Never, Never>(None, None, &genesis, &[], NonZeroUsize::MIN)
            .unwrap();

    let ReplayStep::Publish { fence, candidate } = driver.next_step::<Never, Never>().unwrap()
    else {
        panic!("empty history must publish the configured directory without reading a page");
    };

    assert_eq!(fence, RowFence::Absent);
    assert_eq!(candidate.checkpoint, None);
    let restored: BadgeDirectory = serde_json::from_value(candidate.payload).unwrap();
    assert_eq!(restored, genesis);

    let directory = restored
        .apply(registration())
        .unwrap()
        .apply(award(BadgeId(7)))
        .unwrap();
    assert_eq!(
        directory.members[&MemberId("riley".into())][&BadgeId(7)],
        "mentor"
    );
}

#[test]
fn awarding_before_registration_stops_the_fold() {
    let config = DirectoryConfig::V1 {
        badge_label: "mentor".into(),
    };
    let mut reversed = [award(BadgeId(7)), registration()].into_iter();
    let result = reversed.try_fold(BadgeDirectory::genesis(config), BadgeDirectory::apply);

    assert_eq!(
        result,
        Err(UnregisteredMember {
            member_id: MemberId("riley".into()),
            badge_id: BadgeId(7)
        }),
    );
    assert_eq!(reversed.len(), 1, "the later registration was not consumed");
}

#[test]
fn irrelevant_stored_events_do_not_reach_the_fold() {
    let config: DirectoryConfig =
        serde_json::from_str(r#"{"version":"1","badge_label":"mentor"}"#).unwrap();
    let stored = SerializedEvent::new(
        "not-a-badge-id".into(),
        1,
        "Unrelated".into(),
        "Unknown".into(),
        "99".into(),
        json!(false),
        json!({}),
    );

    let mut calls = 0;
    let result = <deps![Member, Badge] as EntityList>::decode(stored, &[])
        .unwrap()
        .into_iter()
        .try_fold(BadgeDirectory::genesis(config.clone()), |current, event| {
            calls += 1;
            current.apply(event)
        });

    assert_eq!(result.unwrap(), BadgeDirectory::genesis(config));
    assert_eq!(calls, 0);
}

#[derive(Debug, thiserror::Error)]
enum StoredReplayError {
    #[error(transparent)]
    Decode(#[from] DecodeError),
    #[error(transparent)]
    Fold(#[from] UnregisteredMember),
}

fn replay(
    config: &DirectoryConfig,
    stored: &mut impl Iterator<Item = SerializedEvent>,
) -> Result<BadgeDirectory, StoredReplayError> {
    stored.try_fold(
        BadgeDirectory::genesis(config.clone()),
        |current, envelope| match <deps![Member, Badge] as EntityList>::decode(envelope, &[])? {
            Some(event) => Ok(current.apply(event)?),
            None => Ok(current),
        },
    )
}

#[test]
fn stored_replay_applies_both_dependencies_and_preserves_failures() {
    let config: DirectoryConfig =
        serde_json::from_str(r#"{"version":"1","badge_label":"mentor"}"#).unwrap();

    // The iterator supplies cross-stream order; both streams start at sequence 1.
    let member = SerializedEvent::new(
        "riley".into(),
        1,
        "Member".into(),
        "MemberRegistered".into(),
        "1".into(),
        json!(null),
        json!({}),
    );
    let badge = SerializedEvent::new(
        "7".into(),
        1,
        "Badge".into(),
        "BadgeAwarded".into(),
        "1".into(),
        json!({"member_id":"riley"}),
        json!({}),
    );

    let mut ordered = [member.clone(), badge.clone()].into_iter();
    assert_eq!(
        replay(&config, &mut ordered).unwrap(),
        BadgeDirectory {
            config: config.clone(),
            members: BTreeMap::from([(
                MemberId("riley".into()),
                BTreeMap::from([(BadgeId(7), "mentor".into())])
            )]),
        },
    );

    let mut reversed = [badge.clone(), member].into_iter();
    let StoredReplayError::Fold(error) = replay(&config, &mut reversed).unwrap_err() else {
        panic!("expected the award to fail before registration");
    };
    assert_eq!(error.badge_id, BadgeId(7));
    assert_eq!(error.member_id, MemberId("riley".into()));
    assert_eq!(reversed.len(), 1);

    let unsupported = SerializedEvent {
        event_version: "9".into(),
        ..badge.clone()
    };

    // Without the registration, the trailing badge would fail the fold.
    let mut stored = [unsupported, badge].into_iter();
    let StoredReplayError::Decode(error) = replay(&config, &mut stored).unwrap_err() else {
        panic!("expected decoding to fail before folding the award");
    };
    assert!(matches!(
        error,
        DecodeError::UnsupportedVersion { stream, sequence: 1, .. }
            if stream == StreamIdentity::new("Badge", "7")
    ));
    assert_eq!(stored.len(), 1);
}
