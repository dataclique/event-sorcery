//! Bind typed settlement to the configured stores of a single runtime.

use futures_util::future::BoxFuture;
use std::any::{Any, TypeId};
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::RwLock;

use event_sorcery_core::{
    AggregateError, Cons, EventSourced, Nil, SendError, Store, StoreBuilder, StreamIdentity,
};

use crate::{DispatchOutcome, Job, JobRuntime, OriginDeliveryError, PersistenceBackend};

impl<Backend: PersistenceBackend> JobRuntime<Backend> {
    /// Simulate an unreachable origin until the worker times out, without running the handler.
    /// Rebuild the store to restore delivery for this entity and job type.
    #[cfg(feature = "test-support")]
    pub async fn stall_delivery<Entity, JobType>(&self)
    where
        Entity: EventSourced,
        Entity::Command: From<DispatchOutcome<JobType>>,
        JobType: Job,
    {
        self.recipients
            .register::<Entity, JobType, _>(|_, _| std::future::pending())
            .await;
    }

    /// Build an entity store whose declared jobs can deliver results through this runtime.
    pub fn store<Entity: EventSourced>(&self) -> StoreBuilder<Entity, Backend>
    where
        Entity::Jobs: Bind<Entity, Backend>,
    {
        let recipients = self.recipients.clone();
        StoreBuilder::with_backend(self.backend.clone()).on_build(Box::new(move |store| {
            Box::pin(async move { Entity::Jobs::bind(store, &recipients).await })
        }))
    }
}

type DestinationMap = HashMap<(&'static str, TypeId), Arc<dyn Any + Send + Sync>>;

type SendOutcome<J> = Box<
    dyn Fn(
            StreamIdentity,
            DispatchOutcome<J>,
        ) -> BoxFuture<'static, Result<(), OriginDeliveryError>>
        + Send
        + Sync,
>;

#[derive(Default)]
pub struct Recipients {
    stores: RwLock<DestinationMap>,
}

struct Delivery<J: Job> {
    send: SendOutcome<J>,
}

impl Recipients {
    #[cfg(test)]
    pub(crate) fn recording<J: Job>(
        send: impl Fn(StreamIdentity, DispatchOutcome<J>) -> Result<(), OriginDeliveryError>
        + Send
        + Sync
        + 'static,
    ) -> Self {
        let delivery = Delivery::<J> {
            send: Box::new(move |stream, outcome| {
                Box::pin(std::future::ready(send(stream, outcome)))
            }),
        };

        let port: Arc<dyn Any + Send + Sync> = Arc::new(delivery);
        Self {
            stores: RwLock::new(HashMap::from([(("test", TypeId::of::<J>()), port)])),
        }
    }

    async fn register<Entity, JobType, Sent>(
        &self,
        send: impl FnOnce(Entity::Id, Entity::Command) -> Sent + Clone + Send + Sync + 'static,
    ) where
        Entity: EventSourced,
        Entity::Command: From<DispatchOutcome<JobType>>,
        JobType: Job,
        Sent: Future<Output = Result<(), SendError<Entity>>> + Send + 'static,
    {
        let delivery = Delivery::<JobType> {
            send: Box::new(move |stream, outcome| {
                let send = send.clone();
                Box::pin(async move {
                    let id = stream
                        .aggregate_id
                        .parse::<Entity::Id>()
                        .map_err(|_| DestinationError::InvalidId)?;

                    if id.to_string() != stream.aggregate_id {
                        return Err(DestinationError::NoncanonicalId.into());
                    }

                    send(id, outcome.into()).await?;
                    Ok(())
                })
            }),
        };

        self.stores.write().await.insert(
            (Entity::AGGREGATE_TYPE, TypeId::of::<JobType>()),
            Arc::new(delivery),
        );
    }

    pub(crate) async fn deliver<J: Job>(
        &self,
        stream: StreamIdentity,
        outcome: DispatchOutcome<J>,
    ) -> Result<(), OriginDeliveryError> {
        let destination = self
            .stores
            .read()
            .await
            .get(&(stream.aggregate_type.as_str(), TypeId::of::<J>()))
            .cloned();

        let port = destination
            .as_deref()
            .and_then(|value| value.downcast_ref::<Delivery<J>>())
            .ok_or(DestinationError::Unavailable)?;

        (port.send)(stream, outcome).await
    }
}

impl<Entity: EventSourced> From<SendError<Entity>> for OriginDeliveryError {
    fn from(error: SendError<Entity>) -> Self {
        match error {
            AggregateError::UserError(_) => Self::Refused(Box::new(error)),
            _ => Self::Transport(Box::new(error)),
        }
    }
}

pub trait Bind<Entity: EventSourced, Backend: PersistenceBackend> {
    fn bind(
        store: Arc<Store<Entity, Backend>>,
        recipients: &Recipients,
    ) -> impl Future<Output = ()> + Send;
}

impl<Entity: EventSourced, Backend: PersistenceBackend> Bind<Entity, Backend> for Nil {
    async fn bind(_: Arc<Store<Entity, Backend>>, _: &Recipients) {}
}

impl<Entity, Backend, Head, Tail> Bind<Entity, Backend> for Cons<Head, Tail>
where
    Entity: EventSourced,
    Entity::Command: From<DispatchOutcome<Head>>,
    Backend: PersistenceBackend,
    Head: Job,
    Tail: Bind<Entity, Backend>,
{
    async fn bind(store: Arc<Store<Entity, Backend>>, recipients: &Recipients) {
        let target = store.clone();

        recipients
            .register::<Entity, Head, _>(move |id, command| async move {
                target.send(&id, command).await
            })
            .await;

        Tail::bind(store, recipients).await;
    }
}

#[derive(Debug, PartialEq, Eq, thiserror::Error)]
enum DestinationError {
    #[error("dispatching store is unavailable")]
    Unavailable,
    #[error("invalid persisted stream identity")]
    InvalidId,
    #[error("noncanonical stream identity")]
    NoncanonicalId,
}

impl From<DestinationError> for OriginDeliveryError {
    fn from(error: DestinationError) -> Self {
        use DestinationError::{InvalidId, NoncanonicalId, Unavailable};

        match error {
            Unavailable => Self::Transport(Box::new(error)),
            InvalidId | NoncanonicalId => Self::Refused(Box::new(error)),
        }
    }
}

#[cfg(test)]
mod tests {
    use serde::{Deserialize, Serialize};
    use std::future::poll_fn;

    use event_sorcery_core::{CompactionPolicy, DomainEvent, Effect, Never, TestStore};

    use super::*;
    use crate::dispatch::Verdict;
    use crate::{
        DispatchRefused, JobContext, JobFailure, JobId, JobOutcome, JobStatus, Settled, jobs,
    };

    #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
    struct SendReceipt<const CHANNEL: u8>;

    impl<const CHANNEL: u8> Job for SendReceipt<CHANNEL> {
        type Id = Never;
        type Input = ();
        type Output = u64;
        type Error = Never;
        const KIND: &'static str = "receipt";

        fn perform(
            &self,
            _: &JobContext,
            (): &(),
        ) -> impl Future<Output = Result<JobOutcome<u64>, JobFailure<Never>>> + Send {
            poll_fn(|_| panic!("delivery must not perform the job"))
        }

        fn check(
            &self,
            _: &JobContext,
            (): &(),
        ) -> impl Future<Output = Result<JobStatus<u64>, JobFailure<Never>>> + Send {
            poll_fn(|_| panic!("delivery must not reconcile the job"))
        }
    }

    #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
    struct Receipt(Settled<u64>);

    impl DomainEvent for Receipt {
        fn event_type(&self) -> String {
            "Received".to_owned()
        }

        fn event_version(&self) -> String {
            "1.0".to_owned()
        }
    }

    impl EventSourced for Receipt {
        type Id = u64;
        type Command = DispatchOutcome<SendReceipt<1>>;
        type Error = DispatchRefused;
        type Event = Self;
        type Materialized = Nil;
        type Jobs = jobs![SendReceipt<1>];

        const MATERIALIZED_VIEW: Nil = Nil;
        const SCHEMA_VERSION: u64 = 1;
        const SNAPSHOT_SIZE: usize = 10;
        const AGGREGATE_TYPE: &'static str = "Receipt";
        const COMPACTION_POLICY: CompactionPolicy = CompactionPolicy::Retain;

        fn originate(event: &Self) -> Option<Self> {
            Some(event.clone())
        }

        fn evolve(_: &Self, _: &Self) -> Result<Option<Self>, Self::Error> {
            Err(DispatchRefused::AlreadyConfirmed)
        }

        fn initialize(command: Self::Command) -> Result<Effect<Self>, Self::Error> {
            use Verdict::{Confirmed, Failed};

            match command.0 {
                Confirmed(result) => Ok(Effect::Events(vec![Self(result)])),
                Failed(_) => Err(DispatchRefused::OutcomeMismatch),
            }
        }

        fn transition(&self, _: Self::Command) -> Result<Effect<Self>, Self::Error> {
            Err(DispatchRefused::AlreadyConfirmed)
        }
    }

    async fn bind_receipts(recipients: &Recipients) -> Arc<TestStore<Receipt>> {
        let store = Arc::new(TestStore::<Receipt>::new());
        let target = store.clone();

        recipients
            .register::<Receipt, SendReceipt<1>, _>(move |id, command| async move {
                target.send(&id, command).await
            })
            .await;

        store
    }

    #[tokio::test]
    async fn malformed_or_aliased_ids_are_refused_before_sending_to_the_store() {
        use DestinationError::{InvalidId, NoncanonicalId};

        let recipients = Recipients::default();
        let store = bind_receipts(&recipients).await;
        let outcome = DispatchOutcome::<SendReceipt<1>>::confirmed(JobId::new(), 42, 3);

        for (raw, cause) in [
            ("", InvalidId),
            ("18446744073709551616", InvalidId),
            ("07", NoncanonicalId),
        ] {
            let stream = StreamIdentity::new(Receipt::AGGREGATE_TYPE, raw);
            let Err(OriginDeliveryError::Refused(error)) =
                recipients.deliver(stream, outcome.clone()).await
            else {
                panic!("expected a permanent refusal for {raw:?}");
            };

            assert_eq!(error.downcast_ref::<DestinationError>(), Some(&cause));
        }

        assert_eq!(store.load(&7).await.unwrap(), None);
    }

    #[tokio::test]
    async fn delivery_requires_the_bound_runtime_aggregate_and_concrete_job_type() {
        let recipients = Recipients::default();
        let store = bind_receipts(&recipients).await;
        let stream = StreamIdentity::new(Receipt::AGGREGATE_TYPE, "7");
        let id = JobId::new();
        let outcome = DispatchOutcome::<SendReceipt<1>>::confirmed(id.clone(), 42, 3);
        let other = DispatchOutcome::<SendReceipt<2>>::confirmed(id, 42, 3);

        for result in [
            Recipients::default()
                .deliver(stream.clone(), outcome.clone())
                .await,
            recipients
                .deliver(StreamIdentity::new("Other", "7"), outcome)
                .await,
            recipients.deliver(stream, other).await,
        ] {
            assert!(matches!(result, Err(OriginDeliveryError::Transport(error))
                if matches!(error.downcast_ref(), Some(DestinationError::Unavailable))));
        }

        assert_eq!(store.load(&7).await.unwrap(), None);
    }

    #[tokio::test]
    async fn rebinding_routes_the_original_verdict_to_the_new_store_and_preserves_refusals() {
        let recipients = Recipients::default();
        let original = bind_receipts(&recipients).await;
        let current = bind_receipts(&recipients).await;
        let id = JobId::new();
        let stream = StreamIdentity::new(Receipt::AGGREGATE_TYPE, "7");
        let outcome = DispatchOutcome::<SendReceipt<1>>::confirmed(id.clone(), 42, 3);

        recipients
            .deliver(stream.clone(), outcome.clone())
            .await
            .unwrap();
        assert_eq!(original.load(&7).await.unwrap(), None);

        let expected = Receipt(Settled::simulated(id, 42, 3));
        assert_eq!(current.load(&7).await.unwrap(), Some(expected.clone()));

        let duplicate = recipients.deliver(stream, outcome).await;
        assert!(matches!(duplicate, Err(OriginDeliveryError::Refused(error))
            if matches!(error.downcast_ref::<SendError<Receipt>>(), Some(AggregateError::UserError(_)))));
        assert_eq!(current.load(&7).await.unwrap(), Some(expected));
    }
}
