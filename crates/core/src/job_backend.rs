//! Storage contract for atomic commands and durable job operations.

use cqrs_es::persist::{PersistedEventRepository, SerializedEvent};
use serde::de::Error;
use serde::{Deserialize, Deserializer, Serialize};
use std::fmt::Display;
use std::future::Future;

use crate::{ClaimDecision, ClaimOutcome, ClaimRead, CompactionPolicy, LeaseRenewal};

/// The identity of an independent dispatch, not the ULID of its job stream.
///
/// The runtime combines `Job::KIND` and the caller-supplied `Job::Key` once for
/// both dispatch and recovery. Backends bind [`Self::as_str`] directly to the
/// lookup on the first job event. Do not serialize it a second time.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(transparent)]
pub struct DispatchKey(String);

impl DispatchKey {
    /// Encode the job kind and the stable display value of its caller key as a JSON pair.
    pub fn for_kind(kind: &str, caller_key: &impl Display) -> serde_json::Result<Self> {
        serde_json::to_string(&(kind, caller_key.to_string())).map(Self)
    }

    /// The exact text stored in the dispatch index.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl<'de> Deserialize<'de> for DispatchKey {
    fn deserialize<D: Deserializer<'de>>(decoder: D) -> Result<Self, D::Error> {
        let encoded = String::deserialize(decoder)?;
        let (kind, caller): (String, String) =
            serde_json::from_str(&encoded).map_err(D::Error::custom)?;

        let key = Self::for_kind(&kind, &caller).map_err(D::Error::custom)?;
        if key.as_str() != encoded {
            return Err(D::Error::custom("noncanonical dispatch key"));
        }

        Ok(key)
    }
}

/// A complete event-sorcery backend.
///
/// Beyond the event repository and dispatch lookup, it exposes two job-shaped
/// primitives that serialize queue ownership decisions with their writes:
/// [`claim`](Self::claim) and [`renew`](Self::renew). The event stream owns the
/// claim and its deadline; the queue is derived from that stream.
pub trait EventBackend: Clone + Send + Sync + 'static {
    /// The cqrs-es event repository. Its `persist` flushes buffered `Enqueued`
    /// events AND seeds their `job_queue_projection` rows in the same transaction that
    /// commits the triggering events (the atomic-enqueue guarantee).
    type EventRepo: PersistedEventRepository + Send + Sync + 'static;

    /// Backend-native error.
    type Error: std::error::Error + Send + Sync + 'static;

    /// Whether an unexpected settlement failure carries a lost commit acknowledgement.
    /// Backends with an explicit indeterminate commit error must recognize it here.
    fn settlement_outcome_unknown(_source: &(dyn std::error::Error + 'static)) -> bool {
        false
    }

    /// Builds the flush-aware event repository for `compaction_policy`.
    fn event_repo(&self, compaction_policy: CompactionPolicy) -> Self::EventRepo;

    /// Applies the canonical events + snapshots + `job_queue_projection` schema.
    fn migrate(&self) -> impl Future<Output = Result<(), Self::Error>> + Send;

    /// Find the stream whose first job event contains this [`DispatchKey`].
    /// Enqueue must enforce uniqueness in the same transaction as the queue seed.
    /// A missing queue row does not remove a dispatch from this lookup.
    ///
    /// ```compile_fail,E0308
    /// use event_sorcery_core::EventBackend;
    /// async fn lookup<B: EventBackend>(backend: &B) {
    ///     let _ = backend.dispatched_job("order-42").await;
    /// }
    /// ```
    fn dispatched_job(
        &self,
        key: &DispatchKey,
    ) -> impl Future<Output = Result<Option<String>, Self::Error>> + Send;

    /// Claims one job in a single write-locked transaction: re-read the row, hand
    /// the RAW row to `decide`, and enact the decision (compare-and-swap-append
    /// the event via the events UNIQUE; write the row). `decide` is crate-side
    /// and owns all `JobState`/`JobEvent` knowledge; its strongly-typed success
    /// payload `Won` rides back through the backend untouched -- so the backend
    /// stays generic and names no job type.
    fn claim<Decide, Won>(
        &self,
        job_id: &str,
        decide: Decide,
    ) -> impl Future<Output = Result<ClaimOutcome<Won>, Self::Error>> + Send
    where
        Decide: FnOnce(Option<ClaimRead>) -> ClaimDecision<Won> + Send,
        Won: Send;

    /// Extend the current claim in Unix milliseconds by appending the renewal
    /// event and updating the queue checkpoint atomically. `claim_seq` names the
    /// original claim event and does not change when the stream version advances.
    /// A deadline already covered by the current lease is a no-op; a claim
    /// that has been replaced or settled returns [`LeaseRenewal::Lost`].
    fn renew(
        &self,
        job_id: &str,
        claim_seq: i64,
        new_lease_until_ms: i64,
    ) -> impl Future<Output = Result<LeaseRenewal, Self::Error>> + Send;

    /// Standalone durable enqueue (ADR-0007): append the `Enqueued` `event` and
    /// seed its `job_queue_projection` row (`view_id = event.aggregate_id`, version 1,
    /// `payload`, no lease) in the backend's OWN transaction -- for enqueues from
    /// reactors, pollers, job-chains, and startup, which have no command commit to
    /// ride. A uniqueness violation on the event (the `view_id` already has a
    /// stream) surfaces as the backend error; callers mint a fresh id per enqueue.
    fn enqueue(
        &self,
        event: SerializedEvent,
        payload: String,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dispatch_identity_preserves_kind_and_caller_key_boundaries() {
        let key = DispatchKey::for_kind("order", &"a:b").unwrap();
        assert_eq!(key.as_str(), r#"["order","a:b"]"#);
        assert_ne!(key, DispatchKey::for_kind("order:a", &"b").unwrap());
        let stored = serde_json::to_value(&key).unwrap();
        assert_eq!(stored, serde_json::json!(r#"["order","a:b"]"#));
        assert_eq!(serde_json::from_value::<DispatchKey>(stored).unwrap(), key);
    }

    #[test]
    fn a_raw_caller_id_or_noncanonical_pair_is_not_a_dispatch_key() {
        for invalid in ["42", "not-json", r#"["order",42]"#, r#"["order", "42"]"#] {
            let error =
                serde_json::from_value::<DispatchKey>(serde_json::json!(invalid)).unwrap_err();

            assert!(error.is_data(), "{invalid}: {error}");
        }
    }
}
