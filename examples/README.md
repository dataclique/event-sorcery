# Examples

Run a single-entity workflow or follow events across entities with reactors.

| Example               | Domain                                                                                                                    |
| --------------------- | ------------------------------------------------------------------------------------------------------------------------- |
| [`simple`](simple/)   | One entity (`SupportTicket`) with a materialized view, command timestamps, and filtered queries.                          |
| [`complex`](complex/) | Two entities (`Order`, `Inventory`) with two reactors (`StockAlert`, `AuditLog`), an injected `Notifier`, and compaction. |

## Run

Each example is a standalone Cargo project, _excluded_ from the workspace so it
mirrors what an external consumer's project layout looks like:

```bash
cargo run --manifest-path examples/simple/Cargo.toml
cargo run --manifest-path examples/complex/Cargo.toml
```

Run formatting, linting, tests and both demos with:

```bash
nu scripts/check-examples.nu
```

CI runs the same script.

Both examples use SQLite. For native Rust stores using PostgreSQL, see the
[PostgreSQL adapter](../crates/postgr-es/README.md).
