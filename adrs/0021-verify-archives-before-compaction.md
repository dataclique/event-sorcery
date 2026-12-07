# 0021. Verify archives before SQLite compaction

- Status: Proposed
- Date: 2026-12-07
- Issue: [#109](https://github.com/dataclique/event-sorcery/issues/109)

## Context

`sqlite_es::compact_events` deletes snapshot-covered history. Consumers that
require archival need proof that the exact envelope content is durably readable
before deletion. External archive I/O cannot commit atomically with SQLite.
Snapshot coverage protects aggregate reload, but does not by itself protect
consumers that replay earlier events.

## Decision

Use a SQLite-owned archive batch. Archive-required mode is an explicit,
persisted setting for an aggregate type. It takes effect before archival starts
and fences the existing compaction entry point. The ordinary compaction path
checks the mode under the same write transaction as deletion. Upgrade or stop
legacy compaction writers before activating the requirement. Stores that do not
opt in keep the existing behavior.

1. Select a bounded, deterministic set of eligible events and commit the batch
   ID and exact stored envelope content in SQLite. Resume an existing pending
   batch before selecting another one for the same aggregate type.
2. Outside the SQLite write transaction, the application archives the batch
   under that ID and reads it back from the durable destination. Publication is
   idempotent for the same ID and content. The framework compares the complete
   readback with the selected content. The application owns destination
   durability and continued readability.
3. In a new SQLite write transaction, recheck the exact selected events,
   snapshot coverage, current retention bounds, and declared replay
   requirements. Delete only those rows and record the completed outcome in the
   same transaction. Missing or changed rows and new replay requirements prevent
   deletion; newly eligible events never enlarge the batch. A stale batch may be
   abandoned without deleting rows. A caller resolves uncertain commits by
   reading the outcome for that batch ID.

This delivery does not add archive-backed replay. If a declared consumer needs
history that the batch would remove, SQLite keeps it. The durable replay
requirement and deletion must be coordinated through the same store; a caller's
transient observation is not a sufficient gate. Registration refuses a range
when the store finds existing state or evidence of prior deletion. The
provisioner must establish that the type is new. SQLite records pruning after
migration; it does not infer freshness from empty legacy tables.

## Alternatives considered

- **Hold the SQLite write transaction through archive I/O.** This avoids
  eligibility drift until commit but blocks other writers on an external
  operation. It still needs stable retry identity if the archive write succeeds
  and the SQLite transaction rolls back.
- **Put the batch in an event-sourced job.** This reuses durable scheduling, but
  puts archive data in the job history and still needs a SQLite transaction to
  revalidate the selection and record deletion. A job may retry a batch by ID;
  it does not own the manifest or authorize deletion.

## Consequences

Batches are recoverable across interruption before verification or after SQLite
commit. SQLite retains the outcome but discards the manifest after applying or
abandoning a batch. Archive writers must tolerate retries with the same ID. An
archive may exist without a matching deletion. Direct SQL and older binaries
that do not observe the archive requirement must not perform compaction on an
opted-in store. This change does not add a PostgreSQL or binding API.
