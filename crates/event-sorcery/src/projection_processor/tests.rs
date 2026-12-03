//! Exercise replay through the shared reader and decoder contracts.

use cqrs_es::persist::SerializedEvent;
use std::num::NonZeroUsize;

use super::{ReplayError, fold_page};
use crate::{
    CommittedEventReader, CommittedEventRef, CommittedHead, CommittedPosition, CommittedReadError,
    DependencyDecoder, Dependent, HistoryFault, Never, Nil, Projection, StreamIdentity,
};

struct MissingEnvelope;

impl CommittedEventReader for MissingEnvelope {
    type Error = Never;

    async fn committed_head(&self) -> Result<CommittedHead, CommittedReadError<Never>> {
        Err(CommittedReadError::Inactive)
    }

    async fn read_committed(
        &self,
        _: Option<CommittedPosition>,
        _: CommittedPosition,
        _: NonZeroUsize,
    ) -> Result<Vec<CommittedEventRef>, CommittedReadError<Never>> {
        Err(CommittedReadError::Inactive)
    }

    async fn load_committed(
        &self,
        reference: &CommittedEventRef,
    ) -> Result<SerializedEvent, CommittedReadError<Never>> {
        Err(HistoryFault::MissingEnvelope(reference.position).into())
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
