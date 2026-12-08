# Event Sorcery

Event-sourcing primitives in Rust. A thin, opinionated layer on top of
[`cqrs-es`](https://crates.io/crates/cqrs-es), with SQLite and PostgreSQL
persistence.

## Crates

- **[`crates/core`](crates/core)** (`event-sorcery-core`) — shared persistence
  contracts, including snapshot compaction policy. No database driver.
- **[`crates/indexed-query`](crates/indexed-query)** — backend-neutral
  indexed-view query contracts, typed validation errors, and shared SQL
  lowering. Repositories own native argument encoding and execution. Existing
  SQLite query imports reexport the shared definitions.
- **[`crates/sqlite-es`](crates/sqlite-es)** — SQLite implementation of
  `cqrs-es`'s event repository, view repository, and `CqrsFramework` glue.
  Standalone — usable wherever you'd plug in a `cqrs-es` backend.
- **[`crates/event-sorcery`](crates/event-sorcery)** — the public framework: the
  `EventSourced` trait, `Lifecycle` adapter, typed `Store`, projections, schema
  registry, reactor, and durable job dispatch enforced by the handler signature
  (dispatch/confirm/fail lifecycles with submit/reconcile retry safety and
  outcome feedback; see
  [ADR-0008](adrs/0008-entity-scoped-durable-operations.md) and
  [ADR-0009](adrs/0009-handlers-return-events-or-one-job-dispatch.md)).
- **[`crates/event-sorcery-ffi`](crates/event-sorcery-ffi)** — C ABI over the
  shared Rust engine, with a generated C header and static library for language
  bindings.
- **[`crates/postgr-es`](crates/postgr-es)** — PostgreSQL repositories,
  migrations, and native backend integration for `event-sorcery`.

Use `event-sorcery` for the framework and select `sqlite-es` or `postgr-es` for
persistence. Pass the adapter's backend to `StoreBuilder::with_backend`. The
framework and its tests depend on neither adapter.

The serialized `Engine` and SQLite maintenance operations live in `sqlite-es`.
The FFI crate uses that adapter directly. Custom view backends can classify
retryable storage errors through `ViewBackend::is_retryable_error`.

`EventSourced` implementations must declare `SNAPSHOT_SIZE` and
`COMPACTION_POLICY`; `StandaloneJob` implementations must declare
`TERMINAL_FAILURE_MSG`. These settings have no inherited defaults. See
[implementing an entity](docs/cqrs.md#3-implement-eventsourced) for
configuration.

## Status

Data Clique Software Design FZCO maintains the open-source
[`dataclique/event-sorcery`](https://github.com/dataclique/event-sorcery)
repository. It includes the Haskell binding in 0.4.0 and the planned TypeScript
binding in 0.5.0.

The project began as a fork of the ST0x implementation. External users are
welcome, but the API surface is still in flux.

## Event retention

Aggregates can retain every event, compact snapshot-covered history, or keep a
trailing sequence window with `CompactionPolicy::RetainLast { events }`.
Compaction preserves unsnapshotted events and leaves streams without snapshots
untouched. Projected entities retain all events. See
[event compaction](docs/cqrs.md#event-compaction) for window semantics and
snapshot-recovery requirements.

SQLite callers can opt in with `sqlite_es::require_compaction_archive`, then use
`prepare_compaction_archive` to get the same durable batch on retry and
`publish_compaction_archive` to publish and read it back before deletion. The
archive adapter owns its storage format and durability. The current manifest
preserves text and integer JSON storage; SQLite `REAL` payloads or metadata are
rejected rather than archived with rounded values. If a pending batch prepared
by an earlier build contains such a value, abandon it before publishing; the
current deletion check will not delete that row. Use `compaction_archive_status`
to inspect the durable outcome after interruption. `protect_compaction_replay`
keeps a fresh aggregate type's history in SQLite when consumers still need it;
archive files are not a replay source for this API.

## Examples

Runnable end-to-end examples live in [`examples/simple`](examples/simple/) and
[`examples/complex`](examples/complex/), each with its own README. Run one with
`cargo run --manifest-path examples/simple/Cargo.toml` (or the complex
manifest). Run both examples' formatting, linting, tests, and demos with
`nix run .#check-examples`.

## Documentation

- [`docs/domain.md`](docs/domain.md) — domain terminology and naming
  conventions.
- [`docs/cqrs.md`](docs/cqrs.md) — event-sourcing patterns, the `EventSourced`
  trait, projections, typed jobs, schema registry.
- [`docs/event-sourced-job-backend-spec.md`](docs/event-sourced-job-backend-spec.md)
  — the durable-jobs backend: claim/ack/fence/lease, the worker, the concurrency
  rationale.
- [`docs/migrating-to-durable-jobs.md`](docs/migrating-to-durable-jobs.md) —
  moving an existing manual / apalis job system onto event-sorcery durable jobs:
  what's covered, the prerequisites, and the safe per-kind cutover.
- [`docs/sqlx.md`](docs/sqlx.md) — `SQLX_OFFLINE`, `query!` vs runtime queries,
  regenerating the query cache.
- [`docs/ttdd.md`](docs/ttdd.md) — type-driven TDD methodology used in this
  project.

## Development

```bash
nix develop --impure # devenv shell: Rust, GHC, Stack and development tools
cargo check --workspace
cargo nextest run --workspace
cargo test --locked --workspace --all-features --doc
```

The flake pins nixpkgs and the Rust overlay directly. Crane builds the Rust
workspace and the FFI engine used by the Haskell package. The devenv shell needs
`--impure` to resolve its working directory; standalone package and hook builds
remain pure:

```bash
nix build --no-link .#rust .#engine .#haskell
nix build --no-link .#checks.aarch64-darwin.formatting
```

Use your platform's system name for the hook check (`x86_64-linux` in CI).
Development-shell state lives under `.tmp/devenv/`.

### PostgreSQL persistence boundary

`postgr-es` extends the official `postgres-es` adapter from the temporary CQRS
fix fork with atomic job writes, recovery policy, and indexed queries. Ordinary
event, snapshot, replay, and view persistence delegate to that adapter. It
exports `PostgresBackend`, `PostgresEventRepository`, `PostgresViewRepository`,
and `MIGRATOR`. After bootstrapping persistence, unprojected entities use
`StoreBuilder::with_backend`; startup reconciles their schema in one transaction
before exposing the store. PostgreSQL tests run in the ordinary workspace suite
and require a test database.

### Local PostgreSQL

The flake pins Process Compose; devenv supplies the local PostgreSQL service.
For interactive database work, start the service with:

```bash
devenv up postgres
```

The service accepts private Unix-socket connections only. It creates the
`event_sorcery_test` database and role; that role can create isolated test
databases. PostgreSQL data lives under `.tmp/devenv/state/postgres/`. The shell
sets `DATABASE_URL` to this role and database over the private Unix socket, so
SQLx fixture tests can run after the service starts.

Linux Nix package and test checks run the database suite with an isolated
PostgreSQL service. The pinned PostgreSQL test hook does not support Darwin, so
pure Nix PostgreSQL test provisioning there remains blocked. For local tests on
Darwin, start the service above and run `cargo nextest run --workspace` in the
development shell.

See [AGENTS.md](AGENTS.md) for contribution conventions.

## License

MIT — see [LICENSE](LICENSE).
