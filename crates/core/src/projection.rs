//! Synchronous folds over typed events from multiple aggregates, plus
//! shared replay and publication for deterministic projections.

use cqrs_es::persist::{EventUpcaster, SerializedEvent};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::num::{NonZeroU64, NonZeroUsize};
use thiserror::Error;
use ulid::Ulid;

use crate::{DecodeError, Dependent, EntityList};

/// Derives projection state from ordered dependency events without external effects.
///
/// Replay must use the same ordered inputs and equivalent immutable, versioned
/// configuration. Implementations must not consult mutable settings, the clock,
/// or current aggregate state, and must not dispatch commands or invoke reactors.
///
/// Direct folds do not require `Clone` or `PartialEq`. Only replay needs those bounds.
///
/// ```
/// use event_sorcery_core::{Dependent, Never, Nil, Projection};
///
/// #[derive(serde::Serialize, serde::Deserialize)]
/// struct Directory;
///
/// impl Dependent for Directory {
///     type Dependencies = Nil;
/// }
///
/// impl Projection for Directory {
///     type Error = Never;
///
///     fn apply(self, event: Never) -> Result<Self, Never> {
///         match event {}
///     }
/// }
/// ```
pub trait Projection: Dependent + Serialize + DeserializeOwned + 'static {
    /// Domain failure while applying one dependency event.
    type Error: std::error::Error + Send + Sync + 'static;

    /// Consume the checkpointed state. A failed transition discards the candidate.
    fn apply(self, event: <Self::Dependencies as EntityList>::Event) -> Result<Self, Self::Error>;
}

/// Immutable global position of a persisted event across all streams.
///
/// Ordered lexicographically by `(tx, id)`. Single-writer backends such as
/// SQLite set `tx = 0` and use `events.rowid` for `id`; PostgreSQL uses the
/// 64-bit transaction id (`xid8`) and `events.id` (`BIGSERIAL`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct EventPosition {
    /// Monotonic transaction order (`0` on single-writer backends, `xid8` on PostgreSQL).
    pub tx: u64,
    /// Monotonic event identifier (`rowid` on SQLite, `BIGSERIAL` on PostgreSQL).
    pub id: NonZeroU64,
}

impl EventPosition {
    /// Constructs a global position from raw storage integers.
    ///
    /// Returns `None` when `tx` is negative or `id` is not positive.
    #[must_use]
    pub fn from_storage(tx: i64, id: i64) -> Option<Self> {
        let tx = u64::try_from(tx).ok()?;
        let id = u64::try_from(id).ok().and_then(NonZeroU64::new)?;
        Some(Self { tx, id })
    }

    /// Converts the position into signed 64-bit storage integers.
    ///
    /// Returns `None` when either component exceeds `i64::MAX`.
    #[must_use]
    pub fn into_storage(self) -> Option<(i64, i64)> {
        let tx = i64::try_from(self.tx).ok()?;
        let id = i64::try_from(self.id.get()).ok()?;
        Some((tx, id))
    }
}

/// Drives bounded catch-up or rebuild for one [`Projection`] without owning
/// storage I/O.
pub struct ReplayDriver<'a, P: Projection> {
    mode: ReplayMode,
    head: Option<EventPosition>,
    upcasters: &'a [Box<dyn EventUpcaster>],
    limit: NonZeroUsize,
    row: Option<PublishedRow>,
    fence: RowFence,
    checkpoint: Option<EventPosition>,
    payload: Option<P>,
    finished_pages: bool,
    pending_publish: Option<Candidate>,
}

impl<'a, P: Projection + Clone + PartialEq> ReplayDriver<'a, P> {
    /// Resume the loaded row through `head`. Only a missing row uses `genesis`.
    pub fn catch_up<ReaderError, StorageError>(
        row: Option<PublishedRow>,
        head: Option<EventPosition>,
        genesis: &P,
        upcasters: &'a [Box<dyn EventUpcaster>],
        limit: NonZeroUsize,
    ) -> Result<Self, CatchUpError<ReaderError, StorageError, P::Error>> {
        let checkpoint = row.as_ref().and_then(|row| row.state.checkpoint);
        if !checkpoint_compatible(checkpoint, head) {
            return Err(CatchUpError::IncompatibleCheckpoint);
        }

        let payload = row
            .as_ref()
            .map_or_else(
                || Ok(genesis.clone()),
                |row| serde_json::from_value(row.state.payload.clone()),
            )
            .map_err(CatchUpError::DecodePayload)?;

        let fence = row
            .as_ref()
            .map_or(RowFence::Absent, |row| RowFence::At(row.version));

        let finished_pages = head.is_none() || checkpoint == head;

        Ok(Self {
            mode: ReplayMode::CatchUp,
            head,
            upcasters,
            limit,
            row,
            fence,
            checkpoint,
            payload: Some(payload),
            finished_pages,
            pending_publish: None,
        })
    }

    /// Starts a rebuild from genesis through `head`, keeping `original` as the
    /// publication fence without decoding its payload.
    pub fn rebuild<ReaderError, StorageError>(
        original: Option<PublishedCheckpoint>,
        head: Option<EventPosition>,
        genesis: &P,
        upcasters: &'a [Box<dyn EventUpcaster>],
        limit: NonZeroUsize,
    ) -> Result<Self, CatchUpError<ReaderError, StorageError, P::Error>> {
        if let Some(original) = original
            && !checkpoint_compatible(original.checkpoint, head)
        {
            return Err(CatchUpError::IncompatibleCheckpoint);
        }

        let fence = original.map_or(RowFence::Absent, |row| RowFence::At(row.version));
        let finished_pages = head.is_none();

        Ok(Self {
            mode: ReplayMode::Rebuild,
            head,
            upcasters,
            limit,
            row: None,
            fence,
            checkpoint: None,
            payload: Some(genesis.clone()),
            finished_pages,
            pending_publish: None,
        })
    }

    /// Returns the next storage action, or [`ReplayStep::Complete`] when done.
    pub fn next_step<ReaderError, StorageError>(
        &mut self,
    ) -> Result<ReplayStep, CatchUpError<ReaderError, StorageError, P::Error>> {
        if self.payload.is_none() {
            return Err(CatchUpError::RestartRequired);
        }

        if let Some(candidate) = self.pending_publish.clone() {
            return Ok(ReplayStep::Publish {
                fence: self.fence,
                candidate,
            });
        }

        if let Some(through) = self.head
            && !self.finished_pages
        {
            return Ok(ReplayStep::ReadPage(PageRequest {
                after: self.checkpoint,
                through,
                limit: self.limit,
            }));
        }

        if let Some(row) = &self.row {
            return Ok(ReplayStep::Complete(row.clone()));
        }

        let candidate = self.stage_candidate()?;
        Ok(ReplayStep::Publish {
            fence: self.fence,
            candidate,
        })
    }

    /// Validates, decodes, and folds one page returned for `request`.
    /// A short page advances only to its last event. An empty page before the captured
    /// head is unexpected. Ordering and decoding errors leave the page retryable.
    /// After a fold or candidate
    /// encoding failure, restart from durable storage.
    pub fn apply_page<ReaderError, StorageError>(
        &mut self,
        request: PageRequest,
        events: Vec<(EventPosition, SerializedEvent)>,
    ) -> Result<(), CatchUpError<ReaderError, StorageError, P::Error>> {
        use ReplayError::{Decode, Fold, OutOfOrder};

        if self.payload.is_none() {
            return Err(CatchUpError::RestartRequired);
        }

        let page_len = events.len();
        if self.pending_publish.is_some()
            || self.finished_pages
            || self.head != Some(request.through)
            || self.checkpoint != request.after
            || self.limit != request.limit
            || page_len == 0
            || page_len > self.limit.get()
        {
            return Err(CatchUpError::UnexpectedPage);
        }

        let cursor = events
            .iter()
            .try_fold(request.after, |previous, &(position, _)| {
                if previous.is_some_and(|last| position <= last) || position > request.through {
                    return Err(OutOfOrder {
                        observed: position,
                        through: request.through,
                    });
                }

                Ok(Some(position))
            })?;

        let decoded = events
            .into_iter()
            .map(|(position, stored)| {
                P::Dependencies::decode(stored, self.upcasters)
                    .map(|event| (position, event))
                    .map_err(|source| Decode {
                        position,
                        source: Box::new(source),
                    })
            })
            .collect::<Result<Vec<_>, _>>()?;

        let initial = self.payload.take().ok_or(CatchUpError::RestartRequired)?;
        self.payload = Some(decoded.into_iter().try_fold(
            initial,
            |payload, (position, event)| {
                match event {
                    None => Ok(payload),
                    Some(event) => payload
                        .apply(event)
                        .map_err(|source| Fold { position, source }),
                }
            },
        )?);

        self.checkpoint = cursor;
        self.finished_pages = cursor == Some(request.through);

        if self.mode == ReplayMode::CatchUp || self.finished_pages {
            self.stage_candidate()
                .inspect_err(|_| self.payload = None)?;
        }

        Ok(())
    }

    /// Records the durable version assigned when the staged candidate published.
    pub fn confirm_published(&mut self, version: WriteVersion) {
        if let Some(state) = self.pending_publish.take() {
            self.fence = RowFence::At(version);
            self.row = Some(PublishedRow { version, state });
        }
    }

    fn stage_candidate<ReaderError, StorageError>(
        &mut self,
    ) -> Result<Candidate, CatchUpError<ReaderError, StorageError, P::Error>> {
        let payload = self.payload.as_ref().ok_or(CatchUpError::RestartRequired)?;
        let encoded = serde_json::to_value(payload).map_err(CatchUpError::EncodePayload)?;
        let reloaded: P =
            serde_json::from_value(encoded.clone()).map_err(CatchUpError::EncodePayload)?;
        let reencoded = serde_json::to_value(&reloaded).map_err(CatchUpError::EncodePayload)?;
        if &reloaded != payload || reencoded != encoded {
            return Err(CatchUpError::LossyPayload);
        }

        let candidate = Candidate {
            checkpoint: self.checkpoint,
            payload: encoded,
        };
        self.pending_publish = Some(candidate.clone());
        Ok(candidate)
    }
}

/// Next action required from the storage adapter during catch-up or rebuild.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReplayStep {
    /// Read one bounded page of globally ordered events.
    ReadPage(PageRequest),
    /// Atomically publish the candidate state under the observed row fence.
    Publish {
        /// Optimistic row fence matching the last observed durable version.
        fence: RowFence,
        /// Validated checkpoint and JSON payload to make durable.
        candidate: Candidate,
    },
    /// Operation finished cleanly; returns the final durable row.
    Complete(PublishedRow),
}

/// One bounded page read requested by [`ReplayDriver`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PageRequest {
    /// Last validated position, or `None` at genesis.
    pub after: Option<EventPosition>,
    /// Inclusive captured boundary for this operation.
    pub through: EventPosition,
    /// Maximum events to fetch in this page.
    pub limit: NonZeroUsize,
}

/// Opaque identity of a registered projection instance.
///
/// Stored as canonical ULID text at the persistence boundary.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct ProjectionId(Ulid);

impl ProjectionId {
    /// Mints a fresh projection identity.
    #[must_use]
    pub fn generate() -> Self {
        Self(Ulid::new())
    }
}

impl std::fmt::Display for ProjectionId {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let Self(ulid) = self;
        std::fmt::Display::fmt(ulid, formatter)
    }
}

impl std::str::FromStr for ProjectionId {
    type Err = ulid::DecodeError;

    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        raw.parse().map(Self)
    }
}

/// Non-reusable token identifying one active registration revision.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RegistrationToken(
    /// Token persisted by the adapter's instance registry.
    pub Ulid,
);

/// Optimistic version of a published row, not a global event position.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WriteVersion(
    /// Positive persisted version, starting at one.
    pub NonZeroU64,
);

/// Compare-and-set condition for the projection row within an active registration.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RowFence {
    /// Insert only if no row exists.
    Absent,
    /// Update only if the durable row still has this version.
    At(WriteVersion),
}

/// Payload and checkpoint that must become durable together.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Candidate {
    /// Last applied position, including irrelevant events; `None` means genesis.
    pub checkpoint: Option<EventPosition>,
    /// JSON state after consuming the checkpoint.
    pub payload: Value,
}

/// Durable state of the registered projection instance.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PublishedRow {
    /// Version to fence the next publication.
    pub version: WriteVersion,
    /// State and checkpoint published together at this version.
    pub state: Candidate,
}

/// Durable checkpoint metadata needed to fence rebuild without reading its payload.
#[derive(Clone, Copy, Debug)]
pub struct PublishedCheckpoint {
    /// Version of the row observed before replay.
    pub version: WriteVersion,
    /// Last position covered by the durable row; `None` means genesis.
    pub checkpoint: Option<EventPosition>,
}

impl From<&PublishedRow> for PublishedCheckpoint {
    fn from(row: &PublishedRow) -> Self {
        Self {
            version: row.version,
            checkpoint: row.state.checkpoint,
        }
    }
}

/// Failure of an adapter's bounded catch-up or rebuild operation.
#[derive(Debug, Error)]
pub enum CatchUpError<ReaderError, StorageError, FoldError> {
    /// Loading registration metadata, durable inputs, or saved state failed.
    #[error("cannot load projection state")]
    Load(#[source] StorageError),
    /// Reading the global event head failed.
    #[error("cannot capture event head")]
    Head(#[source] ReaderError),
    /// The saved checkpoint is ahead of the captured event head.
    #[error("published checkpoint is ahead of the captured event head")]
    IncompatibleCheckpoint,
    /// The saved payload JSON could not be decoded into the projection type.
    #[error("cannot decode projection payload")]
    DecodePayload(#[source] serde_json::Error),
    /// The candidate payload could not be serialized to or reloaded from JSON.
    #[error("cannot serialize or reload candidate projection payload")]
    EncodePayload(#[source] serde_json::Error),
    /// Serializing and reloading the candidate payload produced an unequal value.
    #[error("projection payload changed after a JSON round trip")]
    LossyPayload,
    /// The supplied page does not match the current read action.
    #[error("unexpected projection page request")]
    UnexpectedPage,
    /// Folding or staging a page failed. Reload the durable checkpoint.
    #[error("restart replay after a failed fold or candidate encoding")]
    RestartRequired,
    /// Reading, decoding, or folding a page failed.
    #[error("projection page replay failed")]
    Replay(#[from] ReplayError<ReaderError, FoldError>),
    /// Publishing the candidate checkpoint and payload failed.
    #[error("cannot publish projection state")]
    Publish(#[source] StorageError),
}

/// Failure while reading, decoding, or applying globally ordered events.
#[derive(Debug, Error)]
pub enum ReplayError<ReaderError, FoldError> {
    /// A page of global events could not be read.
    #[error("cannot read event page through {through:?}")]
    Page {
        /// Inclusive boundary captured for this operation.
        through: EventPosition,
        /// Storage reader failure.
        #[source]
        source: ReaderError,
    },
    /// A returned event fell outside the requested `(after, through]` range
    /// or was not strictly ordered.
    #[error("event position {observed:?} is out of order for page through {through:?}")]
    OutOfOrder {
        /// Position observed out of order.
        observed: EventPosition,
        /// Inclusive boundary captured for this operation.
        through: EventPosition,
    },
    /// A declared dependency event did not decode.
    #[error("cannot decode projection input at {position:?}")]
    Decode {
        /// Position of the undecodable event.
        position: EventPosition,
        /// Dependency decode failure.
        #[source]
        source: Box<DecodeError>,
    },
    /// The projection rejected a decoded event.
    #[error("cannot fold projection input at {position:?}")]
    Fold {
        /// Position of the rejected event.
        position: EventPosition,
        /// Projection-specific fold failure.
        #[source]
        source: FoldError,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ReplayMode {
    CatchUp,
    Rebuild,
}

fn checkpoint_compatible(checkpoint: Option<EventPosition>, head: Option<EventPosition>) -> bool {
    match (checkpoint, head) {
        (None, _) => true,
        (Some(_), None) => false,
        (Some(checkpoint), Some(head)) => checkpoint <= head,
    }
}

#[cfg(test)]
mod tests {
    use cqrs_es::DomainEvent;
    use cqrs_es::persist::{EventUpcaster, SerializedEvent};
    use serde::{Deserialize, Serialize};
    use serde_json::json;
    use std::num::{NonZeroU64, NonZeroUsize};

    use super::*;
    use crate::{CompactionPolicy, Effect, EventSourced, Never, Nil, StreamIdentity, deps};

    #[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
    struct Counter {
        value: i64,
    }

    #[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
    enum CounterEvent {
        Added(i64),
    }

    impl DomainEvent for CounterEvent {
        fn event_type(&self) -> String {
            "Added".to_string()
        }

        fn event_version(&self) -> String {
            "1".to_string()
        }
    }

    #[derive(Clone, Debug, Serialize, Deserialize, thiserror::Error)]
    #[error("counter overflow")]
    struct Overflow;

    impl EventSourced for Counter {
        type Id = String;
        type Error = Overflow;
        type Command = Vec<i64>;
        type Event = CounterEvent;
        type Materialized = Nil;
        type Jobs = Nil;

        const MATERIALIZED_VIEW: Nil = Nil;
        const SCHEMA_VERSION: u64 = 1;
        const SNAPSHOT_SIZE: usize = 10;
        const AGGREGATE_TYPE: &'static str = "Counter";
        const COMPACTION_POLICY: CompactionPolicy = CompactionPolicy::Retain;

        fn originate(CounterEvent::Added(value): &Self::Event) -> Option<Self> {
            Some(Self { value: *value })
        }

        fn evolve(
            entity: &Self,
            CounterEvent::Added(delta): &Self::Event,
        ) -> Result<Option<Self>, Overflow> {
            Ok(Some(Self {
                value: entity.value.checked_add(*delta).ok_or(Overflow)?,
            }))
        }

        fn initialize(amounts: Self::Command) -> Result<Effect<Self>, Overflow> {
            Ok(Effect::Events(
                amounts.into_iter().map(CounterEvent::Added).collect(),
            ))
        }

        fn transition(&self, _: Self::Command) -> Result<Effect<Self>, Overflow> {
            Ok(Effect::Events(vec![]))
        }
    }

    #[derive(Clone, PartialEq, serde::Serialize, serde::Deserialize)]
    struct SumProjection(i64);

    impl Dependent for SumProjection {
        type Dependencies = deps![Counter];
    }

    impl Projection for SumProjection {
        type Error = Overflow;

        fn apply(self, event: <Self::Dependencies as EntityList>::Event) -> Result<Self, Overflow> {
            let (_, CounterEvent::Added(delta)) = event.into_inner();
            let Self(total) = self;
            total.checked_add(delta).map(Self).ok_or(Overflow)
        }
    }

    fn pos(id: u64) -> EventPosition {
        EventPosition {
            tx: 0,
            id: NonZeroU64::new(id).unwrap(),
        }
    }

    async fn added_events(id: &str, amounts: Vec<i64>) -> Vec<SerializedEvent> {
        let store = crate::TestStore::<Counter>::new();
        let id = id.to_owned();
        store.send(&id, amounts).await.unwrap();
        store.history(&id).await
    }

    #[tokio::test]
    async fn catch_up_folds_pages_and_publishes_each_page() {
        let a = added_events("a", vec![10, 7]).await;
        let b = added_events("b", vec![5]).await;
        let upcasters: [Box<dyn EventUpcaster>; 0] = [];
        let limit = NonZeroUsize::new(2).unwrap();
        let mut driver = ReplayDriver::catch_up::<Never, Never>(
            None,
            Some(pos(3)),
            &SumProjection(0),
            &upcasters,
            limit,
        )
        .unwrap();

        let ReplayStep::ReadPage(first) = driver.next_step::<Never, Never>().unwrap() else {
            panic!("expected first page read");
        };
        assert_eq!(first.after, None);
        assert_eq!(first.through, pos(3));

        driver
            .apply_page::<Never, Never>(first, vec![(pos(1), a[0].clone()), (pos(2), b[0].clone())])
            .unwrap();

        let ReplayStep::Publish { fence, candidate } = driver.next_step::<Never, Never>().unwrap()
        else {
            panic!("expected publish after first page");
        };
        assert_eq!(fence, RowFence::Absent);
        assert_eq!(candidate.checkpoint, Some(pos(2)));
        assert_eq!(candidate.payload, json!(15));

        driver.confirm_published(WriteVersion(NonZeroU64::new(1).unwrap()));

        let ReplayStep::ReadPage(second) = driver.next_step::<Never, Never>().unwrap() else {
            panic!("expected second page read");
        };
        assert_eq!(second.after, Some(pos(2)));

        driver
            .apply_page::<Never, Never>(second, vec![(pos(3), a[1].clone())])
            .unwrap();

        let ReplayStep::Publish { fence, candidate } = driver.next_step::<Never, Never>().unwrap()
        else {
            panic!("expected final publish");
        };
        assert_eq!(
            fence,
            RowFence::At(WriteVersion(NonZeroU64::new(1).unwrap()))
        );
        assert_eq!(candidate.checkpoint, Some(pos(3)));
        assert_eq!(candidate.payload, json!(22));

        driver.confirm_published(WriteVersion(NonZeroU64::new(2).unwrap()));
        let ReplayStep::Complete(row) = driver.next_step::<Never, Never>().unwrap() else {
            panic!("expected complete");
        };
        assert_eq!(row.state.payload, json!(22));
    }

    #[tokio::test]
    async fn rebuild_publishes_once_at_head_and_rejects_ahead_checkpoint() {
        let store = crate::TestStore::<Counter>::new();
        let id = "a".to_owned();
        store.send(&id, vec![3, 4]).await.unwrap();
        let events = store.history(&id).await;

        let upcasters: [Box<dyn EventUpcaster>; 0] = [];
        let limit = NonZeroUsize::new(1).unwrap();
        let err = ReplayDriver::catch_up::<Never, Never>(
            Some(PublishedRow {
                version: WriteVersion(NonZeroU64::new(1).unwrap()),
                state: Candidate {
                    checkpoint: Some(pos(5)),
                    payload: json!(0),
                },
            }),
            Some(pos(3)),
            &SumProjection(0),
            &upcasters,
            limit,
        );
        assert!(matches!(err, Err(CatchUpError::IncompatibleCheckpoint)));

        let ahead = PublishedCheckpoint {
            version: WriteVersion(NonZeroU64::new(1).unwrap()),
            checkpoint: Some(pos(5)),
        };

        let rebuild = ReplayDriver::rebuild::<Never, Never>(
            Some(ahead),
            Some(pos(3)),
            &SumProjection(0),
            &upcasters,
            limit,
        );

        assert!(matches!(rebuild, Err(CatchUpError::IncompatibleCheckpoint)));

        let original = PublishedCheckpoint {
            version: WriteVersion(NonZeroU64::new(4).unwrap()),
            checkpoint: Some(pos(1)),
        };
        let mut driver = ReplayDriver::rebuild::<Never, Never>(
            Some(original),
            Some(pos(2)),
            &SumProjection(0),
            &upcasters,
            limit,
        )
        .unwrap();

        let ReplayStep::ReadPage(page1) = driver.next_step::<Never, Never>().unwrap() else {
            panic!("expected page 1");
        };
        driver
            .apply_page::<Never, Never>(page1, vec![(pos(1), events[0].clone())])
            .unwrap();

        // Rebuild does not publish intermediate pages.
        let ReplayStep::ReadPage(page2) = driver.next_step::<Never, Never>().unwrap() else {
            panic!("expected page 2 without intermediate publish");
        };
        let invalid = SerializedEvent {
            event_version: "99".into(),
            ..events[1].clone()
        };

        assert!(
            matches!(driver.apply_page::<Never, Never>(page2, vec![(pos(2), invalid)]),
            Err(CatchUpError::Replay(ReplayError::Decode { position, .. })) if position == pos(2))
        );

        driver
            .apply_page::<Never, Never>(page2, vec![(pos(2), events[1].clone())])
            .unwrap();

        let ReplayStep::Publish { fence, candidate } = driver.next_step::<Never, Never>().unwrap()
        else {
            panic!("expected single final publish");
        };
        assert_eq!(fence, RowFence::At(original.version));
        assert_eq!(candidate.checkpoint, Some(pos(2)));
        assert_eq!(candidate.payload, json!(7));
    }

    #[tokio::test]
    async fn failed_fold_requires_restart_instead_of_publishing_from_default() {
        use CatchUpError::{Replay, RestartRequired};

        let store = crate::TestStore::<Counter>::new();
        let id = "a".to_owned();
        store.send(&id, vec![3, 4]).await.unwrap();
        let events = store.history(&id).await;
        let row = PublishedRow {
            version: WriteVersion(NonZeroU64::MIN),
            state: Candidate {
                checkpoint: Some(pos(1)),
                payload: json!(i64::MAX),
            },
        };

        let mut driver = ReplayDriver::catch_up::<Never, Never>(
            Some(row),
            Some(pos(2)),
            &SumProjection(0),
            &[],
            NonZeroUsize::MIN,
        )
        .unwrap();

        let ReplayStep::ReadPage(page) = driver.next_step::<Never, Never>().unwrap() else {
            panic!("expected the page after the saved checkpoint");
        };

        let next = vec![(pos(2), events[1].clone())];
        assert!(
            matches!(driver.apply_page::<Never, Never>(page, next.clone()),
            Err(Replay(ReplayError::Fold { position, source: Overflow })) if position == pos(2))
        );
        assert!(matches!(
            driver.next_step::<Never, Never>(),
            Err(RestartRequired)
        ));
        assert!(matches!(
            driver.apply_page::<Never, Never>(page, next),
            Err(RestartRequired)
        ));
    }

    #[tokio::test]
    async fn invalid_page_order_cannot_leak_a_partial_fold_into_the_next_attempt() {
        use ReplayStep::{Publish, ReadPage};

        let mut driver = ReplayDriver::catch_up::<Never, Never>(
            None,
            Some(pos(2)),
            &SumProjection(0),
            &[],
            NonZeroUsize::new(2).unwrap(),
        )
        .unwrap();
        let ReadPage(page) = driver.next_step::<Never, Never>().unwrap() else {
            panic!("expected first page");
        };

        let event = added_events("a", vec![7]).await.pop().unwrap();
        let rejected = driver.apply_page::<Never, Never>(
            page,
            vec![(pos(1), event.clone()), (pos(1), event.clone())],
        );
        assert!(
            matches!(rejected, Err(CatchUpError::Replay(ReplayError::OutOfOrder { observed, through })) if observed == pos(1) && through == pos(2))
        );

        let ReadPage(retry) = driver.next_step::<Never, Never>().unwrap() else {
            panic!("a rejected page must not publish");
        };

        assert_eq!(retry.after, None);
        assert!(matches!(
            driver.apply_page::<Never, Never>(retry, Vec::new()),
            Err(CatchUpError::UnexpectedPage)
        ));
        driver
            .apply_page::<Never, Never>(retry, vec![(pos(1), event)])
            .unwrap();
        let Publish { candidate, .. } = driver.next_step::<Never, Never>().unwrap() else {
            panic!("expected publication after retry");
        };

        assert_eq!(candidate.payload, json!(7));
        assert_eq!(candidate.checkpoint, Some(pos(1)));
    }

    #[tokio::test]
    async fn published_page_cannot_be_folded_twice() {
        let store = crate::TestStore::<Counter>::new();
        let id = "a".to_owned();
        store.send(&id, vec![3, 4]).await.unwrap();
        let events = store.history(&id).await;
        let mut driver = ReplayDriver::catch_up::<Never, Never>(
            None,
            Some(pos(2)),
            &SumProjection(0),
            &[],
            NonZeroUsize::MIN,
        )
        .unwrap();

        let ReplayStep::ReadPage(page) = driver.next_step::<Never, Never>().unwrap() else {
            panic!("expected initial read");
        };

        let first = || vec![(pos(1), events[0].clone())];
        driver.apply_page::<Never, Never>(page, first()).unwrap();
        driver.confirm_published(WriteVersion(NonZeroU64::MIN));
        assert!(matches!(
            driver.apply_page::<Never, Never>(page, first()),
            Err(CatchUpError::UnexpectedPage)
        ));
        let ReplayStep::ReadPage(next) = driver.next_step::<Never, Never>().unwrap() else {
            panic!("expected next read");
        };

        assert_eq!(next.after, Some(pos(1)));
    }

    #[tokio::test]
    async fn skipped_fold_state_cannot_advance_a_checkpoint() {
        use CatchUpError::{LossyPayload, RestartRequired};

        #[derive(Clone, PartialEq, serde::Serialize, serde::Deserialize)]
        struct Remember {
            #[serde(skip)]
            seen: bool,
        }

        impl Dependent for Remember {
            type Dependencies = deps![Counter];
        }

        impl Projection for Remember {
            type Error = Overflow;

            fn apply(self, _: <Self::Dependencies as EntityList>::Event) -> Result<Self, Overflow> {
                Ok(Self { seen: true })
            }
        }

        let store = crate::TestStore::<Counter>::new();
        let id = "a".to_owned();
        store.send(&id, vec![3, 4]).await.unwrap();
        let events = store.history(&id).await;
        let row = PublishedRow {
            version: WriteVersion(NonZeroU64::MIN),
            state: Candidate {
                checkpoint: Some(pos(1)),
                payload: json!({}),
            },
        };

        let mut driver = ReplayDriver::catch_up::<Never, Never>(
            Some(row),
            Some(pos(2)),
            &Remember { seen: false },
            &[],
            NonZeroUsize::MIN,
        )
        .unwrap();

        let ReplayStep::ReadPage(page) = driver.next_step::<Never, Never>().unwrap() else {
            panic!("expected final read");
        };

        let result = driver.apply_page::<Never, Never>(page, vec![(pos(2), events[1].clone())]);
        assert!(matches!(result, Err(LossyPayload)));
        assert!(matches!(
            driver.next_step::<Never, Never>(),
            Err(RestartRequired)
        ));
    }

    #[tokio::test]
    async fn rejected_final_candidate_cannot_complete_with_the_old_row() {
        #[derive(Clone, PartialEq, serde::Serialize, serde::Deserialize)]
        struct InvalidPayload(f64);

        impl Dependent for InvalidPayload {
            type Dependencies = deps![Counter];
        }

        impl Projection for InvalidPayload {
            type Error = Overflow;

            fn apply(self, _: <Self::Dependencies as EntityList>::Event) -> Result<Self, Overflow> {
                Ok(Self(f64::NAN))
            }
        }

        let store = crate::TestStore::<Counter>::new();
        let id = "a".to_owned();
        store.send(&id, vec![3, 4]).await.unwrap();
        let events = store.history(&id).await;
        let row = PublishedRow {
            version: WriteVersion(NonZeroU64::MIN),
            state: Candidate {
                checkpoint: Some(pos(1)),
                payload: json!(0.0),
            },
        };

        let mut driver = ReplayDriver::catch_up::<Never, Never>(
            Some(row),
            Some(pos(2)),
            &InvalidPayload(0.0),
            &[],
            NonZeroUsize::MIN,
        )
        .unwrap();

        let ReplayStep::ReadPage(page) = driver.next_step::<Never, Never>().unwrap() else {
            panic!("expected final read");
        };

        assert!(matches!(
            driver.apply_page::<Never, Never>(page, vec![(pos(2), events[1].clone())]),
            Err(CatchUpError::EncodePayload(_))
        ));
        assert!(matches!(
            driver.next_step::<Never, Never>(),
            Err(CatchUpError::RestartRequired)
        ));
    }

    #[tokio::test]
    async fn decode_error_reports_failing_position() {
        let upcasters: [Box<dyn EventUpcaster>; 0] = [];
        let mut driver = ReplayDriver::catch_up::<Never, Never>(
            None,
            Some(pos(1)),
            &SumProjection(0),
            &upcasters,
            NonZeroUsize::MIN,
        )
        .unwrap();

        let ReplayStep::ReadPage(page) = driver.next_step::<Never, Never>().unwrap() else {
            panic!("expected page");
        };
        let mut bad = added_events("a", vec![1]).await.pop().unwrap();
        bad.event_version = "99".to_string();

        let err = driver
            .apply_page::<Never, Never>(page, vec![(pos(1), bad)])
            .unwrap_err();
        assert!(matches!(
            err,
            CatchUpError::Replay(ReplayError::Decode {
                position,
                source,
            }) if position == pos(1) && matches!(
                *source,
                DecodeError::UnsupportedVersion { ref stream, sequence: 1, ref event_version }
                    if *stream == StreamIdentity::new("Counter", "a") && event_version == "99"
            )
        ));
    }

    #[tokio::test]
    async fn first_event_after_restart_extends_saved_zero_instead_of_genesis() {
        let store = crate::TestStore::<Counter>::new();
        let id = "a".to_owned();
        store.send(&id, vec![3]).await.unwrap();
        let events = store.history(&id).await;
        let saved = PublishedRow {
            version: WriteVersion(NonZeroU64::MIN),
            state: Candidate {
                checkpoint: None,
                payload: json!(0),
            },
        };

        let mut driver = ReplayDriver::catch_up::<Never, Never>(
            Some(saved),
            Some(pos(1)),
            &SumProjection(42),
            &[],
            NonZeroUsize::MIN,
        )
        .unwrap();

        let ReplayStep::ReadPage(page) = driver.next_step::<Never, Never>().unwrap() else {
            panic!("expected the first page after the saved genesis row");
        };

        driver
            .apply_page::<Never, Never>(page, vec![(pos(1), events[0].clone())])
            .unwrap();
        let ReplayStep::Publish { candidate, .. } = driver.next_step::<Never, Never>().unwrap()
        else {
            panic!("expected publication after folding the first event");
        };

        assert_eq!(
            candidate.payload,
            json!(3),
            "must add 3 to saved zero, not genesis 42"
        );
    }

    #[test]
    fn only_missing_rows_and_rebuilds_start_from_genesis() {
        let genesis = SumProjection(42);
        let saved = PublishedRow {
            version: WriteVersion(NonZeroU64::MIN),
            state: Candidate {
                checkpoint: None,
                payload: json!(0),
            },
        };

        let mut resumed = ReplayDriver::catch_up::<Never, Never>(
            Some(saved.clone()),
            None,
            &genesis,
            &[],
            NonZeroUsize::MIN,
        )
        .unwrap();

        let ReplayStep::Complete(row) = resumed.next_step::<Never, Never>().unwrap() else {
            panic!("an empty saved state at head must not be replaced");
        };

        assert_eq!(row.state.payload, saved.state.payload);

        let fresh =
            ReplayDriver::catch_up::<Never, Never>(None, None, &genesis, &[], NonZeroUsize::MIN)
                .unwrap();

        let rebuilt = ReplayDriver::rebuild::<Never, Never>(
            Some(PublishedCheckpoint {
                version: saved.version,
                checkpoint: None,
            }),
            None,
            &genesis,
            &[],
            NonZeroUsize::MIN,
        )
        .unwrap();

        for mut replay in [fresh, rebuilt] {
            let ReplayStep::Publish { candidate, .. } = replay.next_step::<Never, Never>().unwrap()
            else {
                panic!("empty history must publish the supplied genesis");
            };

            assert_eq!(candidate.payload, json!(42));
        }
    }

    #[test]
    fn event_position_storage_round_trip_and_ordering() {
        let min = EventPosition::from_storage(0, 1).unwrap();
        assert_eq!(min.into_storage(), Some((0, 1)));

        let max = EventPosition::from_storage(i64::MAX, i64::MAX).unwrap();
        assert_eq!(max.into_storage(), Some((i64::MAX, i64::MAX)));

        let earlier_tx = EventPosition::from_storage(1, 99).unwrap();
        let later_tx = EventPosition::from_storage(2, 1).unwrap();
        let same_tx_later_id = EventPosition::from_storage(2, 2).unwrap();
        assert!(min < earlier_tx);
        assert!(earlier_tx < later_tx);
        assert!(later_tx < same_tx_later_id);
        assert!(same_tx_later_id < max);
    }

    #[test]
    fn event_position_rejects_out_of_range_storage_values() {
        assert_eq!(EventPosition::from_storage(-1, 1), None);
        assert_eq!(EventPosition::from_storage(0, 0), None);
        assert_eq!(EventPosition::from_storage(0, -1), None);
        assert_eq!(EventPosition::from_storage(i64::MIN, i64::MIN), None);

        let tx_overflow = EventPosition {
            tx: u64::MAX,
            id: NonZeroU64::MIN,
        };

        assert_eq!(tx_overflow.into_storage(), None);

        let id_overflow = EventPosition {
            tx: 0,
            id: NonZeroU64::new(u64::MAX).unwrap(),
        };

        assert_eq!(id_overflow.into_storage(), None);
    }
}
