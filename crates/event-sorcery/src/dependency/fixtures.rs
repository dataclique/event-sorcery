//! Two dependency types with distinct ID parsers and an optional stored-name collision.

use async_trait::async_trait;
use cqrs_es::DomainEvent;
use serde::{Deserialize, Serialize};

use crate::{CompactionPolicy, Effect, EventSourced, Nil, uneventful};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Alpha {
    tag: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(super) enum AlphaEvent {
    Born,
}

impl DomainEvent for AlphaEvent {
    fn event_type(&self) -> String {
        "AlphaBorn".into()
    }

    fn event_version(&self) -> String {
        "1".into()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
#[error("alpha error")]
pub(super) struct AlphaError;

#[async_trait]
impl EventSourced for Alpha {
    type Id = String;
    type Error = AlphaError;
    type Command = ();
    type Event = AlphaEvent;
    type Materialized = Nil;
    type Jobs = Nil;

    const MATERIALIZED_VIEW: Nil = Nil;
    const SCHEMA_VERSION: u64 = 1;
    const SNAPSHOT_SIZE: usize = 10;
    const AGGREGATE_TYPE: &'static str = "Alpha";
    const COMPACTION_POLICY: CompactionPolicy = CompactionPolicy::Retain;

    fn originate(event: &AlphaEvent) -> Option<Self> {
        match event {
            AlphaEvent::Born => Some(Self {
                tag: "alpha".into(),
            }),
        }
    }

    fn evolve(_: &Self, _: &AlphaEvent) -> Result<Option<Self>, AlphaError> {
        Ok(None)
    }

    async fn initialize((): ()) -> Result<Effect<Self>, AlphaError> {
        Ok(Effect::Events(vec![AlphaEvent::Born]))
    }

    async fn transition(&self, (): ()) -> Result<Effect<Self>, AlphaError> {
        uneventful()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct BetaFixture<const SHARE_ALPHA_NAME: bool> {
    tag: String,
}

pub(super) type Beta = BetaFixture<false>;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(super) enum BetaEvent {
    Spawned,
}

impl DomainEvent for BetaEvent {
    fn event_type(&self) -> String {
        "BetaSpawned".into()
    }

    fn event_version(&self) -> String {
        "1".into()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
#[error("beta error")]
pub(super) struct BetaError;

#[async_trait]
impl<const SHARE_ALPHA_NAME: bool> EventSourced for BetaFixture<SHARE_ALPHA_NAME> {
    type Id = u64;
    type Error = BetaError;
    type Command = ();
    type Event = BetaEvent;
    type Materialized = Nil;
    type Jobs = Nil;

    const MATERIALIZED_VIEW: Nil = Nil;
    const SCHEMA_VERSION: u64 = 1;
    const SNAPSHOT_SIZE: usize = 10;
    const AGGREGATE_TYPE: &'static str = if SHARE_ALPHA_NAME { "Alpha" } else { "Beta" };
    const COMPACTION_POLICY: CompactionPolicy = CompactionPolicy::Retain;

    fn originate(event: &BetaEvent) -> Option<Self> {
        match event {
            BetaEvent::Spawned => Some(Self { tag: "beta".into() }),
        }
    }

    fn evolve(_: &Self, _: &BetaEvent) -> Result<Option<Self>, BetaError> {
        Ok(None)
    }

    async fn initialize((): ()) -> Result<Effect<Self>, BetaError> {
        Ok(Effect::Events(vec![BetaEvent::Spawned]))
    }

    async fn transition(&self, (): ()) -> Result<Effect<Self>, BetaError> {
        uneventful()
    }
}

crate::register_entities!(Alpha, Beta);
