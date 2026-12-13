# Coding Conventions

**Analysis Date:** 2026-12-13

## Naming Patterns

**Files:**
- snake_case `.rs`; a module with children is `foo.rs` plus a `foo/` directory (2018 style, no `mod.rs`): `src/engine.rs` + `src/engine/anti_join.rs`, `src/server.rs` + `src/server/copy.rs`, `src/iceberg.rs` + `src/iceberg/rest.rs`.
- Integration tests are one file per area in `tests/` (`tests/sql.rs`, `tests/dml.rs`, `tests/storage.rs`).

**Functions:** snake_case, descriptive verbs (`add_set_anti_join`, `write_orders`, `hash_password`). Test names are full sentences in snake_case stating behaviour: `anti_joins_against_a_key_set_return_the_hash_joins_rows`, `delete_leaves_rows_where_the_predicate_is_null`.

**Types:** UpperCamelCase; physical operators end in `Exec` (`SetAntiJoinExec`, `ParallelMergeExec`), optimizer rules are unit structs (`SetAntiJoin`) implementing `PhysicalOptimizerRule`. Constants are SCREAMING_SNAKE (`SALES_PER_SCALE` in `src/bench.rs`).

## Code Style

**Formatting:** `cargo fmt --check` in CI (`.github/workflows/ci.yml`), default rustfmt, no `rustfmt.toml`. Edition 2024, `rust-version = "1.95"`. Imports are sorted by rustfmt (2024 style: `{DataFusionError, JoinType, Result, exec_datafusion_err, internal_err}` sorts types before macros/functions case-sensitively).

**Linting:** `cargo clippy --all-targets -- -D warnings` in CI; no `clippy.toml`, no crate-level `#![allow]`/`#![deny]`. Fix warnings rather than suppress them.

**Unsafe:** Only `src/engine/keys.rs` (`prefetch`, arch-gated asm/intrinsics). Every `unsafe` block carries a `// SAFETY:` comment.

## Import Organization

1. `std` (`use std::sync::{Arc, Mutex};`)
2. External crates, `datafusion::...` first and dominant, then `futures`, `tokio`
3. Crate-local: `use crate::engine::Engine;` / `use super::keys::{self, KeySet};`

Blank line between groups. No path aliases. Prefer `datafusion::common::{Result, ...}`, `datafusion::arrow::...` and `datafusion::parquet::...` re-exports over depending on arrow/parquet directly.

## Error Handling

- **No `.unwrap()` / `.expect()` in non-test code.** Verified: all occurrences in `src/` are inside `#[cfg(test)]` modules. Tests and `tests/*.rs` use `.unwrap()` freely.
- Engine/operator code returns `datafusion::common::Result<T>` and builds errors with DataFusion macros:
  - `internal_err!("unexpected plan for {}", op.name())` for invariant violations (`src/storage/dml.rs`, `src/storage/managed.rs`, `src/storage/sort_key.rs`).
  - `plan_err!("compaction needs storage.data_dir to be configured")` for user-facing planning problems.
  - `exec_err!("table {} already exists", ...)` for runtime user-visible failures; `not_impl_err!(...)` for unsupported SQL.
  - `exec_datafusion_err!` produces a bare `DataFusionError` for use inside `map_err`: `.map_err(|error| exec_datafusion_err!("the catalog could not be saved: {error:#}"))?`.
- Startup, config, I/O-heavy and CLI code (`src/main.rs`, `src/config.rs`, `src/cache.rs`, `src/storage.rs`, `src/bench.rs`, `src/server/auth.rs`, `src/server/tls.rs`) use `anyhow::{Result, Context, bail, ensure}`.
- Messages are lowercase, plain-English sentences without trailing period; embed causes with `{error:#}`.
- DataFusion errors map to PostgreSQL SQLSTATEs in one `match` in `src/server.rs` (~line 1772) with trailing `// 42601` style comments; extend that match for new error classes.

## Logging

No logging framework. Diagnostics use `eprintln!` (`src/storage.rs`), CLI output uses `println!` (`src/main.rs`). Operator metrics go through DataFusion `ExecutionPlanMetricsSet`/`BaselineMetrics`; server metrics live in `src/server/metrics.rs`.

## Comments

- Module docs (`//!`) open every file and explain, in prose, what the module does, why it exists and which DataFusion behaviour it replaces (see top of `src/engine/anti_join.rs`, `src/bench.rs`).
- Doc comments (`///`) are full plain-English sentences on every public item and on non-obvious private items/constants; link types with intra-doc links (`[`SetAntiJoin`]`). Avoid bullet/markdown-heavy docs; explain intent and edge cases (NULL handling, ordering).
- Inline `//` comments explain why, not what; table-driven cases carry comments for the non-obvious ones (`// A condition beyond the key, NOT IN's NULL semantics ... stay hash joins.`).
- No TODO/FIXME convention.

## Function Design

- Operators follow DataFusion's shape: a rule struct, an `*Exec` struct implementing `ExecutionPlan` + `DisplayAs`, with `Arc` children and `RecordBatchStreamAdapter` streams.
- Config-gated features: add a bool to `[engine]` in `src/config.rs` (e.g. `set_anti_joins`, default `true`) so tests can compare on/off.
- Prefer small single-purpose modules over growing `src/engine.rs`; register new rules from there.

## Module Design

**Exports:** `pub` only what `tests/` or `src/main.rs` need (`siltdb::config::Config`, `siltdb::engine::Engine`, `siltdb::server::Server`). Sibling-private helpers are `pub(crate)`/`pub(super)`. No barrel files; the parent `foo.rs` declares `mod child;`.

## Commit Messages

From `git log`:
- Subject: imperative, capitalised, no trailing period, no conventional-commit prefix, one change per commit ("Group by one integer key in one pass", "Fix an intermittent CI failure in the spill test").
- Body (for non-trivial commits): wrapped prose at ~72 columns explaining the problem with measured numbers (ms, MiB), then a `- ` bullet list of the changes, then results.
- Footer: `Co-Authored-By: ...` attribution line.
- Verified commits are pushed straight to `main`.

---

*Convention analysis: 2026-12-13*
