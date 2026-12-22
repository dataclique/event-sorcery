# simple

Closing a `SupportTicket` dispatches `NotifyClosed`. Its status stays `Closing`
until the worker delivers a successful verdict to the store. The example queries
both `Closing` and `Closed` through a SQLite generated column.

## Prerequisites and run

No external database or PostgreSQL server is required. The demo connects to an
in-memory SQLite database (`:memory:`) and applies its committed SQLite
migrations on startup.

```bash
cargo run --manifest-path examples/simple/Cargo.toml
cargo nextest run --manifest-path examples/simple/Cargo.toml
```

The example uses a registry requirement for `cqrs-es` and patches it to the same
CQRS fork revision as event-sorcery. This exercises
[external-backend dependency alignment](../../docs/cqrs.md#cqrs-dependency-for-external-backends)
without changing the example's domain code.

## What it covers

| Capability                                                | Where                                      |
| --------------------------------------------------------- | ------------------------------------------ |
| `impl EventSourced` (all four methods)                    | `support_ticket.rs`                        |
| Typed `Id` with `Display` + `FromStr`                     | `TicketId`                                 |
| Domain error with `thiserror`                             | `SupportTicketError`                       |
| `type Materialized = Table` + `MATERIALIZED_VIEW = Table` | trait consts                               |
| Typed durable jobs: `type Jobs = jobs![...]`              | `NotifyClosed`, the `Close` handler        |
| `impl Job` + a supervised worker via the macro            | `NotifyClosed`, `build_supervised_worker!` |
| View-table SQL with a generated column                    | `migrations/*_support_ticket_view.sql`     |
| `StoreBuilder::build()` returning a tuple                 | `main.rs`                                  |
| `MaterializedView::load` and `filter`                     | `main.rs`                                  |
| `Column` constant pattern                                 | `const STATUS: Column = ...`               |

## Why these choices

**`type Materialized = Table`.** Reads go through the projection (a denormalized
SQLite table), not by replaying events on every read. Use this when you have a
read pattern that benefits from a query-shaped table -- filtering by status is
the canonical case.

**Generated column on `$.Live.status`.** The library wraps each entity in a
`Lifecycle::Live(...)` enum before serializing, so struct fields land at
`$.Live.<field>` in the JSON payload. That path is stable enough to feed a
SQLite generated column, which lets `MaterializedView::filter` push the
predicate into SQL. For enum payloads, account for each variant in the generated
expression or filter the loaded rows in Rust.

## Job execution

The `Close` handler uses `fx(self.notify.dispatch(...))`. The dispatch and
enqueue commit together. The runtime delivers the verdict through the configured ticket store.
The worker receives only the notifier. The example dispatches `SweepStaleTickets`
independently, retries with the same key and recovers its result after restart.

See [main.rs](src/main.rs) for the two worker registrations and
[support_ticket.rs](src/support_ticket.rs) for command handling.

The example returns `Completed(())` on reconciliation without checking an external
provider. This simulates success and can confirm work that never ran. For real
delivery, look up the original request and return `Unknown` while its
outcome is unknown.
