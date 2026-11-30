# 0017. Atomic PostgreSQL job settlement

- Status: Accepted
- Date: 2026-11-29
- Issue: [#156](https://github.com/dataclique/event-sorcery/issues/156)

## Context

Both the worker and the runtime facade settle a job through the same fenced
command. On PostgreSQL, cqrs-es commits the outcome event before dispatching the
queue projection update. If acknowledgement is interrupted between those steps,
an already-running worker can still see an expired claim and try to append at a
sequence already occupied by the outcome. Restart recovery can repair the row,
but does not prevent that split outcome while workers are running.

## Decision

Keep cqrs-es command execution and the canonical job stream. For PostgreSQL job
settlement, the repository transaction commits the event, any snapshot, and the
queue checkpoint and lease clear together. Preserve caller APIs, event and
projection formats, and SQLite behavior.

The framework owns the job fold and exposes only the encoded checkpoint and
validated settlement batch at the adapter boundary. PostgreSQL locks the queue
before appending, with a lock order compatible with claim and recovery. A
missing or invalid checkpoint fails closed; it does not prove a worker lost its
claim. A stream-version mismatch after a concurrent reclaim is an optimistic
conflict and fences settlement. A serialization failure (`40001`) or deadlock
(`40P01`) alone is a retryable transaction abort, not evidence of lost
ownership. The runtime still recovers the queue at startup, but correctness no
longer relies on a second write after commit.

## Alternatives Considered

### Repair stale rows during polling

- Pros: Reuses replay and keeps the event repository independent of queue
  writes.
- Cons: Leaves a period in which the event and queue disagree. Repair limited to
  runnable candidates can miss rows that never enter the poll result.
- Rejected because: #156 requires no partial durable outcome, not eventual
  repair.

### Add a separate settlement operation to the job backend

- Pros: Makes atomic settlement explicit in the backend interface.
- Cons: Introduces a second persistence path that must preserve cqrs-es command
  fencing, conflict handling, and snapshot semantics.
- Rejected because: The existing PostgreSQL repository already owns the event
  transaction, and no new caller or backend contract is needed for this repair.

## Consequences

Cancellation before commit leaves both writes unapplied. Cancellation while the
commit result is in flight can leave the caller uncertain, but cannot split the
event from the queue checkpoint. This is not an exactly-once guarantee for
external effects. PostgreSQL coverage must verify cancellation during the queue
write, reclaim from an already-running runtime, and settlement contention.
