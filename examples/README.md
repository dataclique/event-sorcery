# Examples

Runnable, end-to-end examples of the `event-sorcery` crate covering both
supported native storage backends: SQLite for the single-entity example and
PostgreSQL for the multi-entity example.

| Example               | Backend    | Domain                                                                                                                                      |
| --------------------- | ---------- | ------------------------------------------------------------------------------------------------------------------------------------------- |
| [`simple`](simple/)   | SQLite     | One entity (`SupportTicket`) with a materialized view, generated-column filtering, and durable jobs (`NotifyClosed`, `SweepStaleTickets`).  |
| [`complex`](complex/) | PostgreSQL | Two entities (`Order`, `Inventory`), two reactors (`StockAlert`, `AuditLog`), a durable confirmation worker, and native projection rebuild. |

## Prerequisites and run

Each example is a standalone Cargo project, excluded from the workspace so it
mirrors an external consumer's layout.

### Simple example (SQLite)

No external database server is required; it runs against an in-memory SQLite
database without PostgreSQL:

```bash
cargo run --manifest-path examples/simple/Cargo.toml
cargo nextest run --manifest-path examples/simple/Cargo.toml
```

### Complex example (PostgreSQL)

Requires a running PostgreSQL server and a fresh database pointed to by
`DATABASE_URL`. In the repository dev shell, start the local PostgreSQL service
with `devenv up postgres` (see [`examples/complex/README.md`](complex/README.md)
for full setup and migration details):

```bash
export DATABASE_URL="postgresql://event_sorcery_test@localhost/event_sorcery_complex?host=$PWD/.tmp/devenv/runtime/postgres"
cargo run --manifest-path examples/complex/Cargo.toml
cargo nextest run --manifest-path examples/complex/Cargo.toml
```

### Run all checks

Each example carries `#[cfg(test)] mod tests` blocks covering `replay`,
`TestHarness`, `TestStore`, `SpyReactor`, and `ReactorHarness`. Run format,
clippy, nextest, and both demos (with an isolated ephemeral PostgreSQL cluster
for `complex` and `DATABASE_URL` unset for `simple`) via:

```bash
nu scripts/check-examples.nu
```

CI runs the same script through `nix run .#check-examples`.
