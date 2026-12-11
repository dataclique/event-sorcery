//! Fold member registrations and badge awards without storage or side effects.

use async_trait::async_trait;
use cqrs_es::DomainEvent;
use cqrs_es::persist::SerializedEvent;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::BTreeMap;
use std::fmt;
use std::str::FromStr;
use std::vec::IntoIter;

use event_sorcery::{
    CompactionPolicy, DependencyDecodeError, DependencyDecoder, Dependent, Effect, EntityList,
    HasEntity, Never, Nil, Projection, StreamIdentity, deps, uneventful,
};

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
struct MemberId(String);

impl fmt::Display for MemberId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(formatter)
    }
}

impl FromStr for MemberId {
    type Err = std::convert::Infallible;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Ok(Self(value.to_owned()))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
struct BadgeId(u64);

impl fmt::Display for BadgeId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(formatter)
    }
}

impl FromStr for BadgeId {
    type Err = std::num::ParseIntError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        value.parse().map(Self)
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct MemberRegistered;

impl DomainEvent for MemberRegistered {
    fn event_type(&self) -> String {
        "MemberRegistered".into()
    }

    fn event_version(&self) -> String {
        "1".into()
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct BadgeAwarded {
    member_id: MemberId,
}

impl DomainEvent for BadgeAwarded {
    fn event_type(&self) -> String {
        "BadgeAwarded".into()
    }

    fn event_version(&self) -> String {
        "1".into()
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct Member;

#[async_trait]
impl event_sorcery::EventSourced for Member {
    type Id = MemberId;
    type Error = Never;
    type Command = ();
    type Event = MemberRegistered;
    type Materialized = Nil;
    type Jobs = Nil;

    const MATERIALIZED_VIEW: Nil = Nil;
    const SCHEMA_VERSION: u64 = 1;
    const SNAPSHOT_SIZE: usize = 10;
    const AGGREGATE_TYPE: &'static str = "Member";
    const COMPACTION_POLICY: CompactionPolicy = CompactionPolicy::Retain;

    fn originate(_: &MemberRegistered) -> Option<Self> {
        Some(Self)
    }

    fn evolve(_: &Self, _: &MemberRegistered) -> Result<Option<Self>, Never> {
        Ok(None)
    }

    async fn initialize((): ()) -> Result<Effect<Self>, Never> {
        Ok(Effect::Events(vec![MemberRegistered]))
    }

    async fn transition(&self, (): ()) -> Result<Effect<Self>, Never> {
        uneventful()
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct Badge;

#[async_trait]
impl event_sorcery::EventSourced for Badge {
    type Id = BadgeId;
    type Error = Never;
    type Command = MemberId;
    type Event = BadgeAwarded;
    type Materialized = Nil;
    type Jobs = Nil;

    const MATERIALIZED_VIEW: Nil = Nil;
    const SCHEMA_VERSION: u64 = 1;
    const SNAPSHOT_SIZE: usize = 10;
    const AGGREGATE_TYPE: &'static str = "Badge";
    const COMPACTION_POLICY: CompactionPolicy = CompactionPolicy::Retain;

    fn originate(_: &BadgeAwarded) -> Option<Self> {
        Some(Self)
    }

    fn evolve(_: &Self, _: &BadgeAwarded) -> Result<Option<Self>, Never> {
        Ok(None)
    }

    async fn initialize(member_id: MemberId) -> Result<Effect<Self>, Never> {
        Ok(Effect::Events(vec![BadgeAwarded { member_id }]))
    }

    async fn transition(&self, _: MemberId) -> Result<Effect<Self>, Never> {
        uneventful()
    }
}

#[derive(Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
struct BadgeDirectory {
    members: BTreeMap<MemberId, BTreeMap<BadgeId, String>>,
}

#[derive(Debug, Deserialize)]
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

deps!(DirectoryConfig, [Member, Badge]);

impl Projection for DirectoryConfig {
    type Payload = BadgeDirectory;
    type Error = UnregisteredMember;

    fn apply(
        &self,
        current: &Self::Payload,
        event: <Self::Dependencies as EntityList>::Event,
    ) -> Result<Self::Payload, Self::Error> {
        let Self::V1 { badge_label } = self;

        event
            .sync()
            .on(|member_id, MemberRegistered| {
                let mut members = current.members.clone();
                members.entry(member_id).or_default();
                Ok(BadgeDirectory { members })
            })
            .on(|badge_id, BadgeAwarded { member_id }| {
                if !current.members.contains_key(&member_id) {
                    return Err(UnregisteredMember {
                        member_id,
                        badge_id,
                    });
                }
                let mut members = current.members.clone();
                members.entry(member_id).and_modify(|badges| {
                    badges.insert(badge_id, badge_label.clone());
                });
                Ok(BadgeDirectory { members })
            })
            .exhaustive()
    }
}

type DirectoryEvent = <<DirectoryConfig as Dependent>::Dependencies as EntityList>::Event;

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
    let replay = |projection: &DirectoryConfig| {
        [registration(), award(BadgeId(7))]
            .into_iter()
            .try_fold(BadgeDirectory::default(), |current, event| {
                projection.apply(&current, event)
            })
    };
    let expected = BadgeDirectory {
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
            members: BTreeMap::from([(
                MemberId("riley".into()),
                BTreeMap::from([(BadgeId(7), "guide".into())])
            )]),
        },
    );
    assert_eq!(
        std::iter::empty::<DirectoryEvent>()
            .try_fold(BadgeDirectory::default(), |current, event| first
                .apply(&current, event))
            .unwrap(),
        BadgeDirectory::default()
    );

    let mut reversed = [award(BadgeId(7)), registration()].into_iter();
    assert_eq!(
        reversed.try_fold(BadgeDirectory::default(), |current, event| first
            .apply(&current, event)),
        Err(UnregisteredMember {
            member_id: MemberId("riley".into()),
            badge_id: BadgeId(7)
        }),
    );
    assert_eq!(reversed.len(), 1, "the later registration was not consumed");
}

#[test]
fn irrelevant_stored_events_do_not_reach_the_fold() {
    let projection: DirectoryConfig =
        serde_json::from_str(r#"{"version":"1","badge_label":"mentor"}"#).unwrap();
    let decoder = DependencyDecoder::<deps![Member, Badge]>::new(vec![]).unwrap();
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
    let result = decoder.decode(stored).unwrap().into_iter().try_fold(
        BadgeDirectory::default(),
        |current, event| {
            calls += 1;
            projection.apply(&current, event)
        },
    );

    assert_eq!(result.unwrap(), BadgeDirectory::default());
    assert_eq!(calls, 0);
}

#[derive(Debug, thiserror::Error)]
enum StoredReplayError {
    #[error(transparent)]
    Decode(#[from] DependencyDecodeError),
    #[error(transparent)]
    Fold(#[from] UnregisteredMember),
}

#[test]
fn stored_replay_applies_both_dependencies_and_preserves_failures() {
    let projection: DirectoryConfig =
        serde_json::from_str(r#"{"version":"1","badge_label":"mentor"}"#).unwrap();
    let decoder = DependencyDecoder::<deps![Member, Badge]>::new(vec![]).unwrap();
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
    // The iterator supplies cross-stream order; both streams start at sequence 1.
    let replay = |stored: &mut IntoIter<SerializedEvent>| {
        stored.try_fold(BadgeDirectory::default(), |mut current, envelope| {
            if let Some(event) = decoder.decode(envelope)? {
                current = projection.apply(&current, event)?;
            }
            Ok::<_, StoredReplayError>(current)
        })
    };
    assert_eq!(
        replay(&mut vec![member.clone(), badge.clone()].into_iter()).unwrap(),
        BadgeDirectory {
            members: BTreeMap::from([(
                MemberId("riley".into()),
                BTreeMap::from([(BadgeId(7), "mentor".into())])
            )]),
        },
    );

    let mut reversed = vec![badge.clone(), member].into_iter();
    assert!(matches!(replay(&mut reversed),
        Err(StoredReplayError::Fold(UnregisteredMember { badge_id: BadgeId(7), member_id }))
            if member_id == MemberId("riley".into())));
    assert_eq!(reversed.len(), 1);

    let mut unsupported = badge.clone();
    unsupported.event_version = "9".into();
    // Without the registration, the trailing badge would fail the fold.
    let mut stored = vec![unsupported, badge].into_iter();
    assert!(matches!(
        replay(&mut stored),
        Err(StoredReplayError::Decode(DependencyDecodeError::UnsupportedVersion { stream, sequence: 1, .. }))
            if stream == StreamIdentity::new("Badge", "7")
    ));
    assert_eq!(stored.len(), 1);
}
