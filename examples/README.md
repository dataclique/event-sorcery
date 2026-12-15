# Examples

Run a single-entity workflow or follow events across entities with reactors.

| Example               | Domain                                                                                                                    |
| --------------------- | ------------------------------------------------------------------------------------------------------------------------- |
| [`simple`](simple/)   | One entity (`SupportTicket`) with a materialized view, an injected `Clock` service, and filtered queries.                 |
| [`complex`](complex/) | Two entities (`Order`, `Inventory`) with two reactors (`StockAlert`, `AuditLog`), an injected `Notifier`, and compaction. |

## Run

Each example is a standalone Cargo project, _excluded_ from the workspace so it
mirrors what an external consumer's project layout looks like:

```bash
cargo run --manifest-path examples/simple/Cargo.toml
cargo run --manifest-path examples/complex/Cargo.toml
```

Each example carries `#[cfg(test)] mod tests` blocks next to the modules they
exercise, covering `replay`, `TestHarness`, `TestStore`, `SpyReactor`, and
`ReactorHarness`. Run all checks (fmt, clippy, nextest, the demo run) through
the helper script:

```bash
nu scripts/check-examples.nu
```

CI runs the same script.

Examples target SQLite, the backend currently bundled with this repo via
`crates/sqlite-es`. The `event-sorcery` crate is backend-agnostic in principle;
SQLite is the supported backend today.
