# 0021. Recover job dispatches and deliver recorded verdicts

- Status: Proposed
- Date: 2026-12-20

## Context

A caller can lose the response after enqueue commits. Enqueueing again assigns a
new job ID, and the original `JobSucceeded` event contains no output. An entity
job has a different gap: the worker can learn the verdict and crash before the
origin accepts it. Retrying delivery currently requires asking the external
system for the verdict again.

## Decision

Keep one `job` stream per operation. For keyed standalone work, SQLite and
PostgreSQL enforce a unique mapping from job kind and stable key to job ID.
Commit the mapping, a versioned enqueue event containing the key, immutable
request and generated payload, and the initial queue row together. The mapping
is an index, not a second job state. Retain it with the stream independently of
queue cleanup. Use one retained `JobKeyReserved` event per `job_key` stream.
The stream ID encodes the pair of kind and key. This reuses the repository's
atomic enqueue path and stream uniqueness constraint. Restore both streams
together from backup.

On contention, read the winning stream. Compare the decoded request for equality,
not the generated payload. Return the original ID and payload on a match and a
conflict on a mismatch. Generation must not perform external work: a losing
candidate can be discarded.

`JobRuntime::load` looks up the kind and key and reads the job stream. It
returns the committed payload, job ID and status: pending, typed success,
definitive rejection or operational exhaustion. Only an absent mapping in a
healthy index means not found. An empty referenced stream, a sequence gap or
an invalid event is a read error. The reservation does not record the last
job sequence. If a restore loses the final events, a valid prefix can look
like pending work. Replay never invents a missing result.

Bind a handler to the persisted job type at worker registration. Ordinary
`StandaloneJob` pollers keep `perform` and need no output codec. For keyed and
entity jobs, reconcile by job ID on later executions without a recorded verdict.
Submit again only on `NotSubmitted`. Defer on `Indeterminate`.

Record success or rejection in a versioned job event under the current claim
fence. For keyed standalone work this ends execution. For entity jobs keep
`Effect::Dispatch` atomic with the originating event. Record the verdict and
attempt count before calling the origin port. This seals the operation but
leaves delivery outstanding. Carry the sealed verdict through deferral, renewal
and reclaim. A replacement worker retries only delivery. Acknowledge delivery
under the current claim. Neither a stale claim nor a later failure can overwrite
the verdict.

If the origin accepted the verdict before a crash, its fold absorbs a duplicate
for the same settled dispatch. If a new dispatch has replaced the failed one,
the old verdict must not settle the new job. Treat `OutcomeMismatch` as refusal,
not proof of acceptance. Retain the verdict and use the refusal backoff.

### Delivery-only claims

Only a persisted entity route authorizes native entity execution. Replay does
not infer one from the payload. Seal exhaustion of attempts or claims as a
dead-letter verdict for the origin. Allow delivery-only claims past the
execution limit until the origin accepts the verdict. This changes the
[abandonment rule](../SPEC.md#retry-deferral-and-recovery): a crash on the last
claim no longer strands a sealed verdict. A persistently refusing origin
requires operator intervention and continues to incur delivery retries.

## Alternatives Considered

### Keep the key and result on the polling row

- Pros: One indexed lookup.
- Cons: Queue cleanup removes the only evidence of a settled request.
- Rejected because: Replay must recover the same dispatch without the queue.

### Reconcile on every delivery retry

- Pros: No intermediate event for entity jobs.
- Cons: An unavailable external system can prevent delivery of a known result.
- Rejected because: A later observation cannot substitute for the original
  verdict.

## Consequences

The index and verdicts consume storage for the lifetime of the job history.
Upgrade readers and workers before enabling new writes. Old readers cannot
safely resume streams containing the new events. Deploy native workers for
routed entity and keyed jobs. The ordinary claim interface skips these jobs
even when polling lists them. External calls still need stable idempotency
keys: a crash can precede the verdict commit.

If any entity jobs predate recorded routes, stop legacy submissions and let
those workers finish delivery before upgrading. Rebuilding the queue makes
unrouted jobs visible but cannot make them eligible for native entity claims.
Their origins would remain in flight.

The C ABI and Haskell binding still expose only ordinary jobs. Extending the
shared protocol to support [routed jobs](../SPEC.md#routed-jobs) is deferred,
not a decision to give foreign workers weaker recovery guarantees.
