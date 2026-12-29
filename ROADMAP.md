# Roadmap

## One engine, native Rust, idiomatic Haskell

The [Rust core](crates/core/) defines storage contracts without a database
driver. The [SQLite adapter](crates/sqlite-es/) owns the SQLite event
repository. The [Haskell binding](bindings/haskell/) exposes a typed domain
API and calls the Rust engine through the [C ABI](crates/ffi/).

Changes to the shared engine need to preserve observable behavior for both
native Rust callers and binding users. The
[wire vectors](bindings/haskell/conformance/) check encoding compatibility.
Durable protocol tests must also cover the storage transitions behind those
encodings.

```mermaid
flowchart TD
    characterization["Characterize existing behavior"]
    facade["Shared Rust engine"]
    parity["Native Rust behavior"]
    abi["Versioned C ABI and conformance"]
    haskell["Haskell engine binding"]
    protocols["Cross-binding durable protocols"]

    characterization --> facade
    facade --> parity
    facade --> abi
    abi --> haskell
    parity --> protocols
    haskell --> protocols
```

## TypeScript access to the shared engine

A TypeScript binding would reuse the versioned engine contract rather than
own storage or durable protocol decisions. Runtime integration, packaging and
the public TypeScript surface remain unspecified.
