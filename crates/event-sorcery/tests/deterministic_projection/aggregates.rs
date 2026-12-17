//! Aggregate definitions for the directory replay example.

use async_trait::async_trait;
use cqrs_es::DomainEvent;
use serde::{Deserialize, Serialize};
use std::fmt;
use std::str::FromStr;

use event_sorcery::{CompactionPolicy, Effect, Never, Nil, uneventful};

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub(super) struct MemberId(pub(super) String);

impl fmt::Display for MemberId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self(value) = self;
        value.fmt(formatter)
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
pub(super) struct BadgeId(pub(super) u64);

impl fmt::Display for BadgeId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self(value) = self;
        value.fmt(formatter)
    }
}

impl FromStr for BadgeId {
    type Err = std::num::ParseIntError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        value.parse().map(Self)
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(super) struct MemberRegistered;

impl DomainEvent for MemberRegistered {
    fn event_type(&self) -> String {
        "MemberRegistered".into()
    }

    fn event_version(&self) -> String {
        "1".into()
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(super) struct BadgeAwarded {
    pub(super) member_id: MemberId,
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
pub(super) struct Member;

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
pub(super) struct Badge;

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
