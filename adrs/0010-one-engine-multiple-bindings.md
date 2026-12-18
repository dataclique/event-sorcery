# ADR-0010: One engine with multiple language bindings

## Status

Accepted for 0.4.0.

## Context

The Rust repository already provides the authoritative implementation on top of
`cqrs-es`, Apalis, `sqlite-es`, SQLx, and SQLite. The separate Haskell
repository reproduces persistence and runtime decisions independently. That
duplicates storage, fencing, job, checkpoint, schema, and delivery behavior and
makes semantic drift a permanent risk.

## Decision

`event-sorcery` becomes a monorepo containing the existing Rust implementation,
its native Rust typed binding, and an idiomatic Haskell binding over a versioned
C ABI.

The shared engine is extracted from the current implementation. It continues to
use `cqrs-es`, Apalis, `sqlite-es`, SQLx, SQLite, and the current job and
dispatch protocols. The extraction must generalize and reuse existing writer
paths; it must not create a parallel event store, job model, queue, or set of
durable decisions.

The erased facade becomes the only production writer path. Both the existing
Rust typed API and the C ABI lower through it. Deterministic CBOR is the ABI
interchange encoding, not a replacement for the existing persistence format. The
shared conformance corpus is defined by `SPEC.md`.

## Consequences

- Engine fixes and optimizations land once and reach every binding.
- The existing Rust public surface remains supported through the extracted
  facade unless a separate, documented 0.4.0 compatibility decision changes it.
- The C ABI, deterministic interchange encodings, generated header, and
  conformance vectors become public contracts and require explicit versioning
  discipline.
- Language bindings own domain types, codecs, pure folds and handlers, job
  bodies, and language-native iteration adapters. They own no production
  persistence or durable transition decisions.
- The Haskell memory and SQLite production backends and duplicated framework
  decisions are removed rather than maintained beside the Rust engine.
- New storage backends, job protocols, and persistence formats remain outside
  this decision and require their own specification.
