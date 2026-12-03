//! Exercise replay through the shared reader and decoder contracts.

use cqrs_es::persist::SerializedEvent;
use serde_json::json;
use std::future::{Future, ready};
use std::num::{NonZeroU64, NonZeroUsize};
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};
use ulid::Ulid;

use super::{
    Candidate, CatchUpStorage, PublishedRow, RegistrationToken, ReplayError, RowFence,
    WriteVersion, catch_up, fold_page, replay_page,
};
use crate::{
    CommittedEventReader, CommittedEventRef, CommittedHead, CommittedPosition, CommittedReadError,
    DependencyDecoder, Dependent, HistoryFault, Never, Nil, Projection, StreamIdentity,
};

struct MissingEnvelope;

impl CommittedEventReader for MissingEnvelope {
    type Error = Never;

    fn committed_head(
        &self,
    ) -> impl Future<Output = Result<CommittedHead, CommittedReadError<Never>>> {
        ready(Err(CommittedReadError::Inactive))
    }

    fn read_committed(
        &self,
        _: Option<CommittedPosition>,
        _: CommittedPosition,
        _: NonZeroUsize,
    ) -> impl Future<Output = Result<Vec<CommittedEventRef>, CommittedReadError<Never>>> {
        ready(Err(CommittedReadError::Inactive))
    }

    fn load_committed(
        &self,
        reference: &CommittedEventRef,
    ) -> impl Future<Output = Result<SerializedEvent, CommittedReadError<Never>>> {
        ready(Err(HistoryFault::MissingEnvelope(reference.position).into()))
    }
}

struct IrrelevantPage(CommittedEventRef);

impl CommittedEventReader for IrrelevantPage {
    type Error = Never;

    fn committed_head(
        &self,
    ) -> impl Future<Output = Result<CommittedHead, CommittedReadError<Never>>> {
        ready(Ok(CommittedHead::At(self.0.position)))
    }

    fn read_committed(
        &self,
        after: Option<CommittedPosition>,
        through: CommittedPosition,
        limit: NonZeroUsize,
    ) -> impl Future<Output = Result<Vec<CommittedEventRef>, CommittedReadError<Never>>> {
        assert_eq!(through, self.0.position);
        assert_eq!(limit, NonZeroUsize::MIN);
        ready(Ok(after.map_or_else(
            || vec![self.0.clone()],
            |checkpoint| {
                assert_eq!(checkpoint, through);
                vec![]
            },
        )))
    }

    fn load_committed(
        &self,
        reference: &CommittedEventRef,
    ) -> impl Future<Output = Result<SerializedEvent, CommittedReadError<Never>>> {
        assert_eq!(reference, &self.0);
        Self::load_envelope(reference)
    }
}

impl IrrelevantPage {
    fn load_envelope(
        reference: &CommittedEventRef,
    ) -> std::future::Ready<Result<SerializedEvent, CommittedReadError<Never>>> {
        ready(Ok(SerializedEvent::new(
            reference.stream.aggregate_id.clone(),
            reference.sequence.get(),
            reference.stream.aggregate_type.clone(),
            "UnrelatedEvent".into(),
            "1".into(),
            json!({}),
            json!({}),
        )))
    }
}

struct GrowingFeed {
    references: [CommittedEventRef; 3],
    head_reads: AtomicUsize,
}

impl CommittedEventReader for GrowingFeed {
    type Error = Never;

    fn committed_head(
        &self,
    ) -> impl Future<Output = Result<CommittedHead, CommittedReadError<Never>>> {
        let calls = self.head_reads.fetch_add(1, Ordering::Relaxed);
        let boundary = if calls == 0 {
            &self.references[1]
        } else {
            &self.references[2]
        };
        ready(Ok(CommittedHead::At(boundary.position)))
    }

    fn read_committed(
        &self,
        after: Option<CommittedPosition>,
        through: CommittedPosition,
        limit: NonZeroUsize,
    ) -> impl Future<Output = Result<Vec<CommittedEventRef>, CommittedReadError<Never>>> {
        let start = after.map_or(0, |cursor| {
            self.references
                .iter()
                .position(|reference| reference.position == cursor)
                .unwrap()
                + 1
        });
        let end = self
            .references
            .iter()
            .position(|reference| reference.position == through)
            .unwrap()
            + 1;
        assert_eq!(limit, NonZeroUsize::MIN);
        let expected_boundary = if self.head_reads.load(Ordering::Relaxed) == 1 {
            self.references[1].position
        } else {
            self.references[2].position
        };
        assert_eq!(through, expected_boundary);
        ready(Ok(self.references[start..end]
            .iter()
            .take(limit.get())
            .cloned()
            .collect()))
    }

    fn load_committed(
        &self,
        reference: &CommittedEventRef,
    ) -> impl Future<Output = Result<SerializedEvent, CommittedReadError<Never>>> {
        assert!(self.references.contains(reference));
        IrrelevantPage::load_envelope(reference)
    }
}

struct MemoryRow {
    token: RegistrationToken,
    row: Mutex<Option<PublishedRow>>,
}

#[derive(Debug, PartialEq, Eq, thiserror::Error)]
enum MemoryError {
    #[error("stale registration")]
    Stale,
    #[error("changed row fence")]
    Conflict,
}

impl CatchUpStorage for MemoryRow {
    type Error = MemoryError;

    fn load(
        &self,
        token: RegistrationToken,
    ) -> impl Future<Output = Result<Option<PublishedRow>, MemoryError>> + Send {
        ready(if token == self.token {
            Ok(self.row.lock().unwrap().clone())
        } else {
            Err(MemoryError::Stale)
        })
    }

    fn publish(
        &self,
        token: RegistrationToken,
        fence: RowFence,
        candidate: Candidate,
    ) -> impl Future<Output = Result<WriteVersion, MemoryError>> + Send {
        ready((|| {
            if token != self.token {
                return Err(MemoryError::Stale);
            }
            let mut row = self.row.lock().unwrap();
            let expected = row
                .as_ref()
                .map_or(RowFence::Absent, |row| RowFence::At(row.version));
            if fence != expected {
                return Err(MemoryError::Conflict);
            }
            let version = row
                .as_ref()
                .map_or(NonZeroU64::MIN, |row| row.version.0.checked_add(1).unwrap());
            let version = WriteVersion(version);
            *row = Some(PublishedRow {
                version,
                state: candidate,
            });
            drop(row);
            Ok(version)
        })())
    }
}

#[tokio::test]
async fn catch_up_publishes_irrelevant_page_once_and_resumes_without_rewriting() {
    let generation = "4647b956-0af1-47fd-89a0-6a17f81e3d4c".parse().unwrap();
    let position = CommittedPosition::from_storage(generation, 9).unwrap();
    let reader = IrrelevantPage(CommittedEventRef {
        position,
        stream: StreamIdentity::new("Undeclared", "example"),
        sequence: NonZeroUsize::MIN,
    });
    let token = RegistrationToken(Ulid::new());
    let store = MemoryRow {
        token,
        row: Mutex::new(None),
    };
    let decoder = DependencyDecoder::new(vec![]).unwrap();
    let expected = PublishedRow {
        version: WriteVersion(NonZeroU64::MIN),
        state: Candidate {
            generation: crate::FeedGeneration::from_storage(generation),
            checkpoint: Some(position),
            payload: json!(null),
        },
    };

    let first = catch_up(
        &reader,
        &store,
        token,
        &NoDependencies,
        &decoder,
        NonZeroUsize::MIN,
    )
    .await;
    assert_eq!(first.unwrap(), expected);
    assert_eq!(store.load(token).await.unwrap(), Some(expected.clone()));
    // An operation that read absence before the first publication cannot overwrite it.
    assert_eq!(
        store
            .publish(token, RowFence::Absent, expected.state.clone())
            .await,
        Err(MemoryError::Conflict)
    );
    let resumed = catch_up(
        &reader,
        &store,
        token,
        &NoDependencies,
        &decoder,
        NonZeroUsize::MIN,
    )
    .await;
    assert_eq!(resumed.unwrap(), expected);

    let stale = RegistrationToken(Ulid::new());
    let error = catch_up(
        &reader,
        &store,
        stale,
        &NoDependencies,
        &decoder,
        NonZeroUsize::MIN,
    )
    .await
    .unwrap_err();
    assert!(matches!(
        error,
        super::CatchUpError::Load(MemoryError::Stale)
    ));
    assert_eq!(store.load(token).await.unwrap(), Some(expected));
}

#[tokio::test]
async fn catch_up_keeps_one_boundary_across_gaps_and_resumes_on_the_next_run() {
    let generation = "4647b956-0af1-47fd-89a0-6a17f81e3d4c".parse().unwrap();
    let [first, captured, later] =
        [2, 9, 21].map(|position| CommittedPosition::from_storage(generation, position).unwrap());
    let reader = GrowingFeed {
        references: [first, captured, later].map(|position| CommittedEventRef {
            position,
            stream: StreamIdentity::new("Undeclared", "example"),
            sequence: NonZeroUsize::MIN,
        }),
        head_reads: AtomicUsize::new(0),
    };
    let token = RegistrationToken(Ulid::new());
    let store = MemoryRow {
        token,
        row: Mutex::new(None),
    };
    let decoder = DependencyDecoder::new(vec![]).unwrap();

    for (boundary, version, head_reads) in [(captured, 2, 1), (later, 3, 2)] {
        let row = catch_up(
            &reader,
            &store,
            token,
            &NoDependencies,
            &decoder,
            NonZeroUsize::MIN,
        )
        .await
        .unwrap();
        assert_eq!(row.state.checkpoint, Some(boundary));
        assert_eq!(row.version.0.get(), version);
        assert_eq!(store.load(token).await.unwrap(), Some(row));
        assert_eq!(reader.head_reads.load(Ordering::Relaxed), head_reads);
    }
}

struct EmptyFeed(crate::FeedGeneration);

impl CommittedEventReader for EmptyFeed {
    type Error = Never;

    fn committed_head(
        &self,
    ) -> impl Future<Output = Result<CommittedHead, CommittedReadError<Never>>> {
        ready(Ok(CommittedHead::Empty { generation: self.0 }))
    }

    fn read_committed(
        &self,
        _: Option<CommittedPosition>,
        _: CommittedPosition,
        _: NonZeroUsize,
    ) -> impl Future<Output = Result<Vec<CommittedEventRef>, CommittedReadError<Never>>> {
        ready(Err(CommittedReadError::InvalidRange))
    }

    fn load_committed(
        &self,
        _: &CommittedEventRef,
    ) -> impl Future<Output = Result<SerializedEvent, CommittedReadError<Never>>> {
        ready(Err(CommittedReadError::InvalidRange))
    }
}

#[tokio::test]
async fn empty_feed_publishes_default_once_and_rejects_incompatible_saved_state() {
    let generation = "4647b956-0af1-47fd-89a0-6a17f81e3d4c".parse().unwrap();
    let reader = EmptyFeed(crate::FeedGeneration::from_storage(generation));
    let token = RegistrationToken(Ulid::new());
    let store = MemoryRow {
        token,
        row: Mutex::new(None),
    };
    let decoder = DependencyDecoder::new(vec![]).unwrap();
    let expected = PublishedRow {
        version: WriteVersion(NonZeroU64::MIN),
        state: Candidate {
            generation: reader.0,
            checkpoint: None,
            payload: json!(null),
        },
    };

    for _ in 0..2 {
        let result = catch_up(
            &reader,
            &store,
            token,
            &NoDependencies,
            &decoder,
            NonZeroUsize::MIN,
        )
        .await
        .unwrap();
        assert_eq!(result, expected);
        assert_eq!(store.load(token).await.unwrap(), Some(expected.clone()));
    }

    let foreign = "c5800eb4-795a-41ce-96bc-8fa5489c7a98".parse().unwrap();
    for (saved_generation, checkpoint) in [
        (crate::FeedGeneration::from_storage(foreign), None),
        (
            reader.0,
            Some(CommittedPosition::from_storage(generation, 9).unwrap()),
        ),
    ] {
        let incompatible = PublishedRow {
            version: expected.version,
            state: Candidate {
                generation: saved_generation,
                checkpoint,
                payload: json!(null),
            },
        };
        *store.row.lock().unwrap() = Some(incompatible.clone());
        let error = catch_up(
            &reader,
            &store,
            token,
            &NoDependencies,
            &decoder,
            NonZeroUsize::MIN,
        )
        .await
        .unwrap_err();
        assert!(matches!(error, super::CatchUpError::IncompatibleCheckpoint));
        assert_eq!(store.load(token).await.unwrap(), Some(incompatible));
    }
}

struct NoDependencies;

impl Dependent for NoDependencies {
    type Dependencies = Nil;
}

impl Projection for NoDependencies {
    type Payload = ();
    type Error = Never;

    fn apply(&self, (): &(), event: Never) -> Result<(), Never> {
        match event {}
    }
}

#[tokio::test]
async fn irrelevant_only_page_advances_to_its_checkpoint() {
    let position =
        CommittedPosition::from_storage("4647b956-0af1-47fd-89a0-6a17f81e3d4c".parse().unwrap(), 9)
            .unwrap();
    let reader = IrrelevantPage(CommittedEventRef {
        position,
        stream: StreamIdentity::new("Undeclared", "example"),
        sequence: NonZeroUsize::MIN,
    });
    let decoder = DependencyDecoder::new(vec![]).unwrap();
    let page = replay_page(
        &reader,
        &NoDependencies,
        &decoder,
        None,
        position,
        NonZeroUsize::MIN,
        (),
    )
    .await
    .unwrap()
    .expect("a consumed page must provide a checkpoint even when no events fold");
    assert_eq!(page.checkpoint, position);
    let () = page.payload;

    let exhausted = replay_page(
        &reader,
        &NoDependencies,
        &decoder,
        Some(position),
        position,
        NonZeroUsize::MIN,
        (),
    )
    .await
    .unwrap();
    assert!(exhausted.is_none());
}

#[tokio::test]
async fn missing_envelope_is_not_skipped_for_an_undeclared_type() {
    let position =
        CommittedPosition::from_storage("4647b956-0af1-47fd-89a0-6a17f81e3d4c".parse().unwrap(), 9)
            .unwrap();
    let reference = CommittedEventRef {
        position,
        stream: StreamIdentity::new("Undeclared", "example"),
        sequence: NonZeroUsize::MIN,
    };
    let decoder = DependencyDecoder::new(vec![]).unwrap();
    let error = fold_page(
        &MissingEnvelope,
        &NoDependencies,
        &decoder,
        &[reference],
        (),
    )
    .await
    .unwrap_err();
    assert!(matches!(
        error,
        ReplayError::Envelope {
            position: failed_position,
            source: CommittedReadError::IncompleteHistory(HistoryFault::MissingEnvelope(cursor)),
        } if failed_position == position && cursor == position
    ));
}
