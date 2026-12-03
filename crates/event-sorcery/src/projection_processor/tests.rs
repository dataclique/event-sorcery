//! Exercise replay through the shared reader and decoder contracts.

use cqrs_es::persist::SerializedEvent;
use serde_json::json;
use std::future::{Future, ready};
use std::num::NonZeroUsize;

use super::{ReplayError, fold_page, replay_page};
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
