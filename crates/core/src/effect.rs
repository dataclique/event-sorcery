//! Command decision effects and ergonomic handler outcome helpers.

use serde::{Deserialize, Serialize};
use std::marker::PhantomData;

use crate::engine::JobIntent;
use crate::{Cons, EventSourced, Nil};

/// What a command handler decided: domain events, or one atomic job dispatch.
pub enum Effect<Entity: EventSourced> {
    /// Pure domain facts; nothing external was requested.
    Events(Vec<Entity::Event>),
    /// One durable job dispatch whose event and enqueue commit together.
    Dispatch(JobDispatch<Entity>),
}

/// Wraps a handler-outcome value into `Result<Effect<Entity>, Entity::Error>`.
pub fn fx<Entity, Marker, Value>(value: Value) -> Result<Effect<Entity>, Entity::Error>
where
    Entity: EventSourced,
    Value: Fx<Entity, Marker>,
{
    value.produce()
}

/// The no-op handler outcome: accept the command, record nothing.
pub fn uneventful<Entity: EventSourced>() -> Result<Effect<Entity>, Entity::Error> {
    Ok(Effect::Events(vec![]))
}

/// A value a command handler can return as its entire outcome.
pub trait Fx<Entity: EventSourced, Marker> {
    /// The handler result this value stands for.
    fn produce(self) -> Result<Effect<Entity>, Entity::Error>;
}

/// Inference markers for [`Fx`] blanket impls; never named by consumers.
#[doc(hidden)]
pub mod fx_marker {
    pub struct Event;
    pub struct Events;
    pub struct Guarded;
    pub struct Failure;
}

impl<Entity, Ev> Fx<Entity, fx_marker::Event> for Ev
where
    Entity: EventSourced<Event = Ev>,
{
    fn produce(self) -> Result<Effect<Entity>, Entity::Error> {
        Ok(Effect::Events(vec![self]))
    }
}

impl<Entity: EventSourced> Fx<Entity, fx_marker::Events> for Vec<Entity::Event> {
    fn produce(self) -> Result<Effect<Entity>, Entity::Error> {
        Ok(Effect::Events(self))
    }
}

impl<Entity: EventSourced, const N: usize> Fx<Entity, fx_marker::Events> for [Entity::Event; N] {
    fn produce(self) -> Result<Effect<Entity>, Entity::Error> {
        Ok(Effect::Events(self.into()))
    }
}

impl<Entity: EventSourced> Fx<Entity, fx_marker::Guarded> for JobDispatch<Entity> {
    fn produce(self) -> Result<Effect<Entity>, Entity::Error> {
        Ok(Effect::Dispatch(self))
    }
}

impl<Entity, Err> Fx<Entity, fx_marker::Failure> for Err
where
    Entity: EventSourced<Error = Err>,
{
    fn produce(self) -> Result<Effect<Entity>, Err> {
        Err(self)
    }
}

/// A wiring-proven job kick-off carrying the entity event and staged job intent.
pub struct JobDispatch<Entity: EventSourced> {
    pub(crate) event: Entity::Event,
    pub(crate) intent: JobIntent,
}

impl<Entity: EventSourced> JobDispatch<Entity> {
    /// Constructs a [`JobDispatch`] from its `Dispatched` event and job intent.
    #[doc(hidden)]
    pub fn from_parts(event: Entity::Event, intent: JobIntent) -> Self {
        Self { event, intent }
    }

    #[cfg(any(test, feature = "test-support"))]
    #[doc(hidden)]
    pub fn into_parts(self) -> (Entity::Event, JobIntent) {
        (self.event, self.intent)
    }
}

/// Type-level list of jobs an entity may dispatch.
///
/// Built from [`Nil`] and [`Cons`] (typically via `jobs![...]`).
pub trait JobList {}

impl JobList for Nil {}

impl<Head, Tail: JobList> JobList for Cons<Head, Tail> {}

/// Compile-time proof that job type `J` is declared in an entity's [`JobList`].
pub trait Contains<J, Index> {}

impl<Head, Tail> Contains<Head, Here> for Cons<Head, Tail> {}

impl<Head, Tail, Target, Index> Contains<Target, There<Index>> for Cons<Head, Tail> where
    Tail: Contains<Target, Index>
{
}

/// Witness that `J` is the head of a [`JobList`].
pub struct Here;

/// Witness that `J` is further down a [`JobList`].
pub struct There<Tail>(PhantomData<Tail>);

/// A job dispatch could not be buffered because no command scope was active.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
#[error("job dispatch buffered outside a command scope")]
pub struct DispatchNotBuffered;
