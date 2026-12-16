# 0007. Reactor-side durable-job enqueue, defer, dedup, fail-stop, and cancel

- Status: Accepted
- Date: 2026-06-28
- Extends [ADR-0006](0006-cqrs-native-durable-jobs.md).

## Context

A command can commit a job alongside its events. A reactor sees an event only
once it has committed. Pollers and startup tasks may have no originating command
at all. Requiring a command solely to schedule independent work would force
applications to invent domain events.

## Decision

Give standalone jobs their own enqueue transaction. `JobRuntime::enqueue` and
`enqueue_with_delay` persist the job event and queue row together. The
transaction does not include the event that prompted a reactor to enqueue.

Distinguish waiting from failure. A worker waiting for an external result can
defer work and release its slot without consuming a failure attempt.

Keep these policies separate from enqueue and deferral:

- Deduplication by job kind and application key can prevent overlapping work. It
  cannot establish whether an external effect already happened.
- A terminal failure hook can stop processing when later work depends on an
  earlier success. A concurrency limit alone does not enforce that ordering.
- Cancellation must prevent a subsequent claim from reviving cancelled work.
- Pruning terminal queue rows must preserve the history needed for audit.

The [durable job contract](../SPEC.md#durable-jobs-and-apalis) defines the
supported operations. These policy decisions do not imply that every operation
is available through the runtime.

## Alternatives considered

A separate queue for reactors would require a second implementation of claim,
retry and recovery. Routing every enqueue through a synthetic command would
couple independent jobs to an entity without closing the gap between the
original event and the enqueue.

## Consequences

Use command dispatch when the job must commit with the command. A standalone
producer must account for a crash before enqueue and for duplicate submissions
when it retries after an uncertain outcome.
