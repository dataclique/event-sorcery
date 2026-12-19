# Examples

Run a single-entity workflow or follow events across entities with reactors.

| Example               | Domain                                                                                                                                           |
| --------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------ |
| [`simple`](simple/)   | One entity (`SupportTicket`) with a materialized view, generated-column filtering, and durable jobs (`NotifyClosed`, `SweepStaleTickets`).       |
| [`complex`](complex/) | Two entities (`Order`, `Inventory`), two reactors (`StockAlert`, `AuditLog`), a dispatched job (`SendOrderConfirmation`), and event compaction. |

## Run

Each example is a standalone Cargo project, _excluded_ from the workspace so it
mirrors what an external consumer's project layout looks like:

```bash
cargo run --manifest-path examples/simple/Cargo.toml
cargo run --manifest-path examples/complex/Cargo.toml
```

Run formatting, linting, tests and both demos with `nix run .#check-examples` or:

```bash
nu scripts/check-examples.nu
```

CI runs the same script.

Both examples use SQLite. For native Rust stores using PostgreSQL, see the
[PostgreSQL adapter](../crates/postgr-es/README.md).
