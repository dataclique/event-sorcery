# 0018. Event-sourced job leases

- Status: Accepted
- Date: 2026-11-30
- Issue: [#168](https://github.com/dataclique/event-sorcery/issues/168)

## Context

[ADR 0006](0006-cqrs-native-durable-jobs.md) made renewal a projection-only
write. Losing or rebuilding the queue could lose a valid extension and make a
running job available to a replacement. The event store must be the sole
authority for both job ownership and deadlines.

## Decision

Supersede the lease exception in ADR 0006. Append `JobLeaseRenewed` and write
the derived queue checkpoint in the same transaction on PostgreSQL and SQLite.
Keep the claim ID and original claim sequence stable across renewals. A renewal
advances the stream and checkpoint versions, not the claim or attempt count. The
indexed deadline is derived from the folded event stream, including during queue
rebuild. Apalis continues to run the existing worker.

## Alternatives Considered

### Keep projection-only renewals

- Pros: Avoids adding an event for each extension.
- Cons: Replay cannot recover the effective deadline.
- Rejected because: Ownership would still depend on independently mutable data.

### Update the original claim event

- Pros: Retains one event per claim.
- Cons: Changes an already recorded fact and invalidates prior replays.
- Rejected because: The event stream is append-only.

## Consequences

Renewal adds retained events. Before upgrading, quiesce all workers and upgrade
them together. Startup rebuilds legacy checkpoints from the recorded history;
old extensions that were never recorded cannot be restored. The wire ABI and
existing claim handles do not change.

