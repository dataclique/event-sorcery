# 0020. Fence PostgreSQL committed-feed writes at the database boundary

- Status: Proposed
- Issue: [#142](https://github.com/dataclique/event-sorcery/issues/142)
- Builds on [ADR 0019](0019-committed-feed-history-safety.md)

## Context

The PostgreSQL adapter uses an application-supplied pool. Its repository and
startup recovery write directly to `events` and `snapshots`. Older writers do
not take the feed lock. Once a generation is active, an event committed outside
the feed would be invisible to replay; updating a retained envelope would also
change replay without moving its cursor. An empty schema at migration time does
not prove the database has never held events.

## Proposed decision

Separate trusted provisioning from runtime use. Provisioning creates a new
store, installs the schema and writer restrictions, and records the inactive
marker before granting runtime access. Ordinary migrations do not attest
freshness. Activation checks durable history and the writer fence, then creates
the independent anchor and activates the marker in one transaction. Opening an
active store validates and reuses the generation; it never creates a replacement
for missing metadata.

For an activated store, use a non-owner runtime role with no direct mutation or
truncate privileges on event, snapshot, or feed relations. Expose only the
transaction-bound database operations needed by the repository and startup
recovery. Those operations own the feed lock and event/reference/anchor update;
there is no standalone operation to mutate a reference or anchor. Keep validated
snapshot recovery and any job queue changes in their existing transaction.
Runtime startup verifies the installed schema rather than migrating as its
owner. Legacy repositories attempting direct writes, including independent
snapshot upserts, fail even with runtime access. Schema owners and restore
operators are trusted; this is not protection against a superuser.

Integration tests use a runtime role distinct from the test owner. They verify
activation refusal for unmarked or previously used stores, rejection of direct
writes before and after reopen, and successful command, enqueue and recovery
writes through the restricted interface. A race test covers an older writer
attempting to write during activation. Fault injection by the owner remains
separate from supported runtime operations.

## Alternatives considered

### Trust a dedicated writer role to run only the new adapter

- Pros: Preserves the existing direct-DML adapter and reduces the provisioning
  and repository change.
- Cons: PostgreSQL cannot distinguish old and new binaries with the same login.
  Direct grants also expose operations that can mutate retained history.
- Rejected because: Assigning the login to an older deployment could quietly
  produce an event missing from the feed.

### Automatically capture legacy inserts in triggers

- Pros: Preserves existing event insert statements and can cover more existing
  callers without changing the Rust writer API.
- Cons: Moves the append protocol into trigger execution for all writers and
  does not by itself restrict legacy snapshot or retention operations.
- Rejected because: The first feed contract requires refusing incompatible
  writers, not silently enrolling them.

## Consequences

Feed-enabled stores need separate provisioning and runtime access. Legacy,
non-feed stores retain their existing bootstrap path. The database write
interface must be reviewed with every new writer route. Restore must preserve
both the feed state and the access boundary before runtime is resumed.
