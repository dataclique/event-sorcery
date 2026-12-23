# 0019. Committed-feed history safety

- Status: Accepted
- Issue: [#134](https://github.com/dataclique/event-sorcery/issues/134)
- Builds on [ADR 0014](0014-replayable-multi-aggregate-projections.md)

## Context

Cross-stream commit order cannot be reconstructed from existing event rows. A
reader also cannot distinguish a missing reference from a legal cursor gap by
looking at position values alone. Taking the greatest remaining reference as the
head would silently hide a deleted tail.

## Decision

Activate the first feed generation only on a provably fresh event store, under
the append lock and with old writers excluded. Refuse activation over previous
history, including snapshot-only history. Do not import or infer legacy order.

Persist a generation identity and an independent terminal anchor. Link each
reference to its predecessor and advance the anchor in the same transaction as
the events and references. Retain the full active feed and its event envelopes.
No projection checkpoint, snapshot, or schema version permits pruning them. Page
reads validate the requested interval and boundaries; verification from genesis
checks the full prefix. Do not infer the outcome of a writer's lost commit
acknowledgement from a matching event or snapshot.

The [committed feed specification](../SPEC.md#committed-event-feed) defines
validation, backup/restore, and the storage acceptance cases.

## Alternatives considered

- Backfill legacy order from timestamps or stream sequence. Neither establishes
  original commit order. An authoritative historical import would require its
  own contract and is not supported by this decision.
- Use a dense, transactionally allocated ordinal with an independent head. This
  can detect loss, but couples continuity to numbering. Predecessor links
  support position gaps without requiring a second ordinal.
- Rely on referential integrity alone. It protects event targets, but cannot
  prove that an interior or terminal feed reference still exists.

## Consequences

Existing databases with unordered history cannot activate the feed in place.
Keeping complete rebuild history increases retained storage. Writer coverage and
consistent backups remain mandatory: links and an anchor cannot detect a writer
that bypasses the entire protocol or a coherent rollback of all store metadata.
