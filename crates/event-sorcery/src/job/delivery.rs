//! Bind typed settlement to the configured stores of a single runtime.

use futures_util::future::BoxFuture;
use std::any::{Any, TypeId};
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::RwLock;

use crate::{
    AggregateError, Cons, DispatchOutcome, EventBackend, EventSourced, Job, JobRuntime, Nil,
    OriginDeliveryError, Store, StoreBuilder, StreamIdentity,
};

type DestinationMap = HashMap<(&'static str, TypeId), Arc<dyn Any + Send + Sync>>;

type SendOutcome<J> = Box<
    dyn Fn(
            StreamIdentity,
            DispatchOutcome<J>,
        ) -> BoxFuture<'static, Result<(), OriginDeliveryError>>
        + Send
        + Sync,
>;

#[derive(Debug, thiserror::Error)]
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

async fn deliver_to_store<Entity, Backend, JobType>(
    store: Arc<Store<Entity, Backend>>,
    stream: StreamIdentity,
    outcome: DispatchOutcome<JobType>,
) -> Result<(), OriginDeliveryError>
where
    Entity: EventSourced,
    Entity::Command: From<DispatchOutcome<JobType>>,
    Backend: EventBackend,
    JobType: Job,
{
    use OriginDeliveryError::{Refused, Transport};

    let id = stream
        .aggregate_id
        .parse::<Entity::Id>()
        .map_err(|_| DestinationError::InvalidId)?;

    if id.to_string() != stream.aggregate_id {
        return Err(DestinationError::NoncanonicalId.into());
    }

    store
        .send(&id, outcome.into())
        .await
        .map_err(|error| match error {
            AggregateError::UserError(_) => Refused(Box::new(error)),
            _ => Transport(Box::new(error)),
        })
}

pub trait Bind<Entity: EventSourced, Backend: EventBackend> {
    fn bind(
        store: Arc<Store<Entity, Backend>>,
        recipients: &Recipients,
    ) -> impl Future<Output = ()> + Send;
}

impl<Entity: EventSourced, Backend: EventBackend> Bind<Entity, Backend> for Nil {
    async fn bind(_: Arc<Store<Entity, Backend>>, _: &Recipients) {}
}

impl<Entity, Backend, Head, Tail> Bind<Entity, Backend> for Cons<Head, Tail>
where
    Entity: EventSourced,
    Entity::Command: From<DispatchOutcome<Head>>,
    Backend: EventBackend,
    Head: Job,
    Tail: Bind<Entity, Backend>,
{
    async fn bind(store: Arc<Store<Entity, Backend>>, recipients: &Recipients) {
        let target = store.clone();
        let delivery = Delivery::<Head> {
            send: Box::new(move |stream, outcome| {
                Box::pin(deliver_to_store(target.clone(), stream, outcome))
            }),
        };

        recipients.stores.write().await.insert(
            (Entity::AGGREGATE_TYPE, TypeId::of::<Head>()),
            Arc::new(delivery),
        );

        Tail::bind(store, recipients).await;
    }
}

impl<Backend: EventBackend> JobRuntime<Backend> {
    /// Build an entity store whose declared jobs can deliver results through this runtime.
    pub fn store<Entity: EventSourced>(&self) -> StoreBuilder<Entity, Backend>
    where
        Entity::Jobs: Bind<Entity, Backend>,
    {
        let recipients = self.recipients.clone();
        let mut builder = StoreBuilder::with_backend(self.backend.clone());
        builder.bind_jobs = Some(Box::new(move |store| {
            Box::pin(async move {
                Entity::Jobs::bind(store, &recipients).await;
            })
        }));
        builder
    }
}
