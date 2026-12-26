# AGENTS.md

Read the
[Data Clique engineering standards](https://github.com/dataclique/workspace/blob/master/AGENTS.md)
(`../AGENTS.md` in the workspace) first. This file covers Event Sorcery
contracts, commands and exceptions.

Keep this file under 40,000 characters. Check with `wc -c AGENTS.md` after
edits. Condense examples and explanations before shortening rules.

## Start with the contract

Read [SPEC.md](SPEC.md) and [the domain glossary](docs/domain.md) before work.
Specify new behavior before implementing it. If a request conflicts with the
specification, obtain approval for the spec change first. Use the glossary's
names and check existing usage before introducing a new term.

- [CQRS patterns](docs/cqrs.md) covers `EventSourced`, lifecycle, projections,
  durable jobs and schema registration.
- [SQLx](docs/sqlx.md) covers offline builds, query macros and the `.sqlx/`
  cache.

Record significant, unsettled architecture choices in
`adrs/<index>-<proposal-name>.md`. Summarize the proposal and wait for review
before implementing it. Document non-obvious framework behavior and integration
pitfalls in the relevant `docs/` page, including why a tempting approach fails.

Plan from the desired outcome, then identify prerequisites and independent work.
For roadmap epics, use Mermaid to show how the branches converge on one
integration point. Put shared contracts first and conflict-prone work last. Each
intermediate PR must pass CI on its own. Before coding a feature, confirm its
specification, GitHub issue and implementation plan.

## Crate boundaries

This Cargo workspace builds libraries, not an application. Keep dependencies
pointing from adapters to the framework, never the reverse.

- `crates/core` (`event-sorcery-core`) owns `EventSourced`, typed stores,
  materialized views, deterministic projections, schema registration, reactors
  and driver-free persistence contracts. Keep its normal and test dependency
  graphs free of Apalis, Tower, SQLite and PostgreSQL drivers.
- `crates/job` (`event-sorcery-job`) owns durable jobs, dispatch, recovery and
  workers. Keep its normal and test dependency graphs free of SQLite and
  PostgreSQL drivers.
- The root crate (`event-sorcery`, `src/`) re-exports `event-sorcery-core` and,
  under the default `jobs` feature, `event-sorcery-job`. Keep its normal and
  test dependency graphs free of SQLite and PostgreSQL drivers.
- `crates/sqlite-es` and `crates/postgr-es` own backend repositories, migrations
  and native integration. SQLite also works as a standalone `cqrs-es` backend.
- `crates/ffi` (`event-sorcery-ffi`) provides the C ABI, generated header and
  static library for language bindings.

Group sibling modules with repeated feature or backend prefixes under one owner.
Extract a feature-gated group into a crate only when dependencies can point one
way without leaking private types or duplicating domain logic.

## Event sourcing and storage

- Use `EventSourced`, `Store` and `MaterializedView` for the application API.
  Entity events implement `DomainEvent`. Keep `Lifecycle` private.
- Build one store per entity type at startup and share it. Send commands with
  `Store::send`. At the `cqrs-es` boundary use `CqrsFramework::execute` or
  `execute_with_metadata`. Never insert events directly, assign sequences by
  hand or bypass the framework, including in fixtures.
- Keep external calls out of `initialize` and `transition`. Pass observations on
  the command. Return `Effect::Dispatch` when work must be enqueued in the same
  transaction as the entity's dispatch event. The external call itself runs in
  the worker. Log command execution in the handler, not at call sites.
- Use checked arithmetic in event handlers and projections. Return an error if a
  calculation or conversion exceeds its range or loses precision. Never clamp,
  saturate or substitute a fallback value.
- The event store (`events`) is the sole source of truth. Never introduce
  mutable, configuration, or metadata/registry SQL tables outside the event
  store (such as `projection_registry` or `projection_configuration`). Only
  `events`, `snapshots`, and rebuildable `_view` / `_projection` tables may
  exist.
- Name projection tables with `_projection`. Simple materialized views may use
  `_view`. Enforce consistent state with database constraints. Use views or
  generated columns rather than independently storing computable values.
- Generate migrations with `sqlx migrate add <name>` from the owning crate.
  Never hand-create migration files or alter the `events` table after its
  initial migration. Its schema is a public contract. Consumers apply migrations
  through `PostgresBackend::bootstrap(pool, migrator)` /
  `SqliteBackend::bootstrap(pool, migrator)` using a single `migrations/`
  directory containing the backend schema alongside their view/projection
  tables.
- Keep the canonical SQLite migrations in
  [the adapter crate](crates/sqlite-es/migrations/), not the workspace root.
  Crane vendors crate directories, so `sqlx::migrate!` must resolve from there.
  Consumers use `sqlite_es::MIGRATOR` or copy **all** migration files together.

## Local Rust conventions

- Separate external, other workspace crate and crate-local imports, in that
  order. Use one blank line between groups and none within a group.
- Use descriptive generic parameters when there are several. A lone type
  parameter may be a single letter when unambiguous.
- Keep doc comments and strings inside attribute macros within 100 characters
  per line. Use `\` continuation for long `#[error]` strings. Stable rustfmt
  does not enforce these limits.
- Use type aliases only for Clippy-reported type complexity. Prefer struct
  literals and direct field access to constructors and getters that add no
  logic.
- Do not split a flat, exhaustive transition or mapping solely to satisfy a
  length lint. If no meaningful extraction exists, request a scoped exception.
- `clippy.toml` permits `unwrap` and `expect` in tests. Give failing assertions
  diagnostic context rather than adding temporary prints. Reproduce problems
  through tests, not ad hoc scripts or speculative binary runs.

## Development and verification

The flake pins nixpkgs and rust-overlay. `nix develop --impure` enters the
`devenv` shell when it is not already loaded. CI uses pure Nix derivations for
Rust, Haskell and formatting. See [Development](README.md#development) for
package builds and [git-hooks.nix](git-hooks.nix) for hook configuration.

- Use only the workspace's configured `target/`. Never set `CARGO_TARGET_DIR` or
  pass `--target-dir`. Put other generated tooling files under `.tmp/`; `devenv`
  uses `.tmp/devenv/`.
- Add dependencies with `cargo add`, not by hand. Keep shared versions in
  `[workspace.dependencies]`, inherit them with `workspace = true` in crates and
  commit `Cargo.lock`.
- SQLite tests use `sqlite_es::testing::create_test_pool()` for isolated
  in-memory databases. For PostgreSQL and workspace tests, follow
  [Local PostgreSQL](README.md#local-postgresql). The test login needs
  `CREATEDB`. `SQLX_OFFLINE` does not replace a running test database.
- During development, scope `cargo check`, `cargo nextest run` and
  `cargo clippy` with `-p <crate>`. Use `cargo nextest run <test_name>` for a
  focused regression. Defer Clippy and the full workspace test run until
  substantive edits are complete. Never use `cargo build` for verification.

Before handing over code, run the workspace checks. Nextest runs unit and
integration tests. Run doctests separately with Cargo:

```sh
cargo check --workspace
cargo nextest run --workspace --all-features
cargo test --locked --workspace --all-features --doc
cargo clippy --workspace --all-targets --all-features
cargo fmt
```

Review the resulting diff for unrelated changes. For documentation-only work,
skip the Rust pass and verify the affected documentation instead.
