# complex

Multi-entity event-sourced example backed by PostgreSQL (`postgr-es`): an
`Order` placed/filled/cancelled aggregate with a durable confirmation job, an
`Inventory` aggregate with a PostgreSQL materialized view, and two reactors --
one watching both streams (alerts), one watching `Order` only (audit log).

## Prerequisites

- A running PostgreSQL server and a fresh database for the demo run (re-running
  against an already-populated database will reject duplicate initialization of
  `widgets` / `O-0001`).
- `DATABASE_URL` pointing to that database.

In the repository development shell, start the local PostgreSQL service and
create a fresh database for the example:

```bash
devenv up postgres
```

In a second terminal inside the development shell:

```bash
PGHOST="$PWD/.tmp/devenv/runtime/postgres"
dropdb --if-exists --host "$PGHOST" --username event_sorcery_test event_sorcery_complex
createdb --host "$PGHOST" --username event_sorcery_test event_sorcery_complex
```

Placing an order dispatches `SendOrderConfirmation`. The example waits for the
worker verdict to move `PendingConfirmation` to `Placed` before filling it.
The same worker confirms an imported order independently. Reusing its key
with a different quantity returns `DispatchError::Conflict`.

## Run

Export `DATABASE_URL` once for both the demo and the PostgreSQL test suite (the
role must be able to create isolated test databases, as provided by
`devenv up postgres`):

```bash
export DATABASE_URL="postgresql://event_sorcery_test@localhost/event_sorcery_complex?host=$PWD/.tmp/devenv/runtime/postgres"
cargo run --manifest-path examples/complex/Cargo.toml
cargo nextest run --manifest-path examples/complex/Cargo.toml
```

Or run both examples end-to-end (with an ephemeral PostgreSQL instance) via:

```bash
nu scripts/check-examples.nu
```

## Migrations

Two separate migration sets are applied on startup:

1. **Library storage migrations** (`events`, `snapshots`, `job_queue_projection`)
   are applied by `PostgresBackend::bootstrap_persistence()` using
   `postgr_es::MIGRATOR` and recorded in `_sqlx_migrations`.
2. **Application view migrations** (`migrations/*_inventory_view.sql`) create
   the PostgreSQL `inventory_view` table (`view_id TEXT PRIMARY KEY`,
   `version BIGINT NOT NULL CHECK (version > 0)`, `payload JSONB NOT NULL`) and
   are recorded in a separate history table (`_app_sqlx_migrations`) via
   `dangerous_set_table_name("_app_sqlx_migrations")`.

Keeping library and application migration history in distinct tables ensures
neither migrator rejects versions belonging to the other set.

## What it covers

| Capability                                                | Where                                   |
| --------------------------------------------------------- | --------------------------------------- |
| PostgreSQL persistence bootstrap + app view migrations    | `main.rs`, `migrations/`                |
| Two entities, `Materialized = Nil` and `= Table`          | `order.rs`, `inventory.rs`              |
| `CompactionPolicy::CompactAfterSnapshot` + snapshotting   | `order.rs`                              |
| Entity-dispatched durable job + PostgreSQL worker runtime | `order.rs`, `main.rs`                   |
| Shared identifier across entities (`Sku`)                 | `inventory.rs` owns it, `order.rs` uses |
| `deps!(Reactor, [A, B])` (multi-entity)                   | `stock_alert.rs`                        |
| `deps!(Reactor, [A])` (single-entity)                     | `audit_log.rs`                          |
| `.on(...).on(...).exhaustive()` over the entity list      | `StockAlert::react`                     |
| `OneOf::into_inner` for single-entity events              | `AuditLog::react`                       |
| Sharing one `Arc<R>` across multiple `StoreBuilder`s      | `main.rs` (`stock_alert.clone()`)       |
| Custom reactor wired alongside a PostgreSQL projection    | `StockAlert` on the `Inventory` builder |
| `StoreBuilder::with` on `Materialized = Nil`              | `AuditLog` on the `Order` builder       |
| Injected `Notifier` service                               | `stock_alert.rs`                        |
| Standalone `load_entity` helper on `PostgresBackend`      | `main.rs`                               |
| Native PostgreSQL `rebuild_all` + `load_all`              | `main.rs` (Inventory)                   |
| `SpyReactor`, `ReactorHarness`                            | `audit_log.rs`, `stock_alert.rs` tests  |

## Why these choices

**Separate library and application migrators.** `PostgresBackend::bootstrap_persistence()`
owns the canonical `postgr-es` schema, while `examples/complex/migrations/` owns
only the application's `inventory_view` table (`JSONB` payload). Using
`_app_sqlx_migrations` avoids `VersionMissing` errors when both migrators run
against the same database.

**Shared reactor via `Arc`.** A multi-entity reactor depends on multiple stores,
so the same `Arc<StockAlert>` is wired into each entity's `StoreBuilder` via
`.with()`. Cloning the `Arc` does not duplicate state -- both stores increment
the same atomics.

**`.on(...).on(...).exhaustive()`.** Each `.on()` consumes one entity from the
type-level entity list. `.exhaustive()` requires the remaining tail to be
`Never`, so missing a handler is a compile error rather than a runtime
fallthrough. Single-entity reactors get the dual `event.into_inner()` shorthand
(see `AuditLog`).

**Custom reactor + auto-projection.** `Materialized = Table` auto-wires a
`MaterializedView<Inventory, PostgresViewBackend>` reactor; you can still
register arbitrary additional reactors via `.with()`. Here `StockAlert` runs
alongside the `Inventory` projection.

**Two named `Notifier` impls (`LogNotifier`, `RecordingNotifier`)** instead of
one configurable mock with booleans -- distinct types make it obvious at the
call site which behavior is in play.

The example returns `Completed(())` on reconciliation without checking an external
provider. This simulates success and can confirm work that never ran. For real
delivery, look up the original request and return `Unknown` while its
outcome is unknown.
