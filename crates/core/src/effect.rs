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

#[cfg(test)]
mod tests {
    use std::sync::mpsc;

    use super::*;
    use crate::schema::SchemaRegistryEvent;
    use crate::{CommitRequest, EngineError, SchemaRegistry, stage, with_scope};

    fn update(version: u64) -> SchemaRegistryEvent {
        SchemaRegistryEvent::VersionUpdated {
            name: "Order".into(),
            version,
        }
    }

    fn versions(outcome: Result<Effect<SchemaRegistry>, crate::Never>) -> Vec<u64> {
        let Effect::Events(events) = outcome.unwrap() else {
            panic!("expected domain events");
        };

        events
            .into_iter()
            .map(|SchemaRegistryEvent::VersionUpdated { version, .. }| version)
            .collect()
    }

    #[test]
    fn event_outcomes_preserve_order_and_accept_empty_batches() {
        assert_eq!(versions(fx(update(8))), [8]);
        assert_eq!(versions(fx([update(4), update(2)])), [4, 2]);
        assert_eq!(versions(fx(vec![update(3), update(1)])), [3, 1]);
        assert_eq!(versions(fx([])), Vec::<u64>::new());
        assert_eq!(versions(uneventful()), Vec::<u64>::new());
    }

    #[tokio::test]
    async fn dispatch_preserves_the_deferred_intent_and_its_failure() {
        let (send, receive) = mpsc::channel();
        let intent = JobIntent::new(move |origin| {
            send.send(origin.aggregate_type.clone())?;
            Err("order dispatch refused".into())
        });

        let dispatch = JobDispatch::<SchemaRegistry>::from_parts(update(7), intent);
        let Effect::Dispatch(paired) = fx::<SchemaRegistry, _, _>(dispatch).unwrap() else {
            panic!("dispatch was reduced to an ordinary event");
        };

        let (event, intent) = paired.into_parts();
        assert!(matches!(
            event,
            SchemaRegistryEvent::VersionUpdated { version: 7, .. }
        ));
        assert_eq!(receive.try_recv(), Err(mpsc::TryRecvError::Empty));
        with_scope(async {
            stage(intent).unwrap();
            let result = CommitRequest::prepare_repository("Order", &[], None);
            assert!(matches!(result, Err(EngineError::JobFlush(source)) if source.to_string() == "order dispatch refused"));
        }).await;
        assert_eq!(receive.try_recv().unwrap(), "Order");
    }
}
