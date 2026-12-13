# Testing Patterns

**Analysis Date:** 2026-12-13

## Test Framework

**Runner:** built-in `cargo test`; async tests use `#[tokio::test]` (some `#[tokio::test(flavor = "multi_thread", worker_threads = 4)]`). No `rstest`, proptest, criterion or sqllogictest.
**Assertions:** `assert!`, `assert_eq!` (with the SQL/plan as message: `assert_eq!(a, b, "{sql}")`), and DataFusion's `datafusion::assert_batches_eq!` against pretty-printed tables.
**CI:** `.github/workflows/ci.yml` on push to main and PRs: `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings`, `cargo test` (ubuntu, `CARGO_PROFILE_DEV_DEBUG=0`).

```bash
cargo test                          # everything
cargo test --test sql               # one integration file
cargo test --lib engine::keys       # unit tests of a module
cargo test anti_joins -- --nocapture
```

Dev-dependencies: `tempfile`, `tokio-postgres` (+`-rustls`, `chrono`, `rust_decimal`), `rcgen` (TLS certs).

## Test File Organization

**Unit tests:** inline `#[cfg(test)] mod tests { use super::*; ... }` at the bottom of the source file (~32 modules; e.g. `src/engine/keys.rs`, `src/server/rewrite.rs`, `src/config.rs`, `src/cache.rs`, `src/server/copy.rs`, `src/iceberg/*.rs`).

**Integration tests** in `tests/`, each its own crate using only the public API:
- `tests/sql.rs` - SQL over Parquet, pushdown, spill, parallel merge, anti join, integer group-by, distinct counts versus plain engine
- `tests/dml.rs`, `tests/storage.rs`, `tests/catalog.rs`, `tests/cache.rs` - managed tables, DML, durability, catalog/`pg_catalog` queries
- `tests/server.rs` - PostgreSQL wire server driven by `tokio-postgres` (auth, TLS, cursors, COPY, types, cancel)
- `tests/iceberg.rs`, `tests/iceberg_rest.rs` - Iceberg reads (position/equality deletes, deletion vectors, REST catalog against a hand-rolled local HTTP server)
- `tests/bench.rs` - benchmark dataset generator and query suite (small scale)

**Fixtures:**
- `tests/fixtures/pg_clients/*.sql` - statements captured verbatim from psql and JDBC, loaded with `include_str!` in `tests/catalog.rs`.
- `tests/data/iceberg/` - pre-generated Iceberg warehouses (committed); regenerated with `tests/data/iceberg/generate.py` (pyiceberg, via Docker) or `generate_trino*.sh`. This Python is a generator only, not a test.
- Parquet inputs are written at test time with `ArrowWriter` into a `TempDir`.

## Test Structure

Each integration file defines local helpers at the top (`write_parquet`, `write_orders`, `run`, `run_to_string`, `planned`, `open`, `try_run`, `start_server_with`), then flat `async fn` tests, one behaviour each.

```rust
#[tokio::test]
async fn delete_leaves_rows_where_the_predicate_is_null() {
    let dir = TempDir::new().unwrap();
    let engine = open(dir.path()).await;
    run(&engine, "CREATE TABLE t (...)").await;
    ...
    assert_batches_eq!(["+---+", ...], &rows);
}
```

Servers are started on port 0 in-process (`tokio::spawn(server.run())`) and clients connect to `127.0.0.1:{port}`.

## Mocking

No mocking framework. Tests use real engines, real temp directories, real sockets, and a small in-test HTTP server for the Iceberg REST catalog. Do not introduce mocks; prefer real components.

## Correctness Against Plain DataFusion

The pattern for every custom operator/optimizer rule: build two `Engine`s from TOML config differing only in a feature flag, run the same SQL on both, assert the plan does/does not contain the custom node, and assert rendered results are identical.

```rust
let sets = engine_with(true).await;   // [engine] set_anti_joins = true
let plain = engine_with(false).await; // DataFusion's own hash join
let (plan, rows) = planned(&sets, sql).await;
assert_eq!(plan.contains("SetAntiJoinExec"), replaced, "{sql}\n{plan}");
let (_, expected) = planned(&plain, sql).await;
assert_eq!(rendered(&rows), rendered(&expected), "{sql}");
```

Seen in `tests/sql.rs` (`anti_joins_against_a_key_set_return_the_hash_joins_rows`, `integer_group_bys_return_datafusions_groups`, `large_sorts_are_merged_in_parallel_and_come_out_the_same`). Data deliberately includes NULLs, negative values, values past 32 bits, duplicates and multiple files. Include "stays DataFusion's plan" cases for unsupported shapes. Plan inspection helper `spill_count` walks metrics to assert spilling.

Unit tests of data structures compare against std equivalents (`KeySet` vs `BTreeSet` in `src/engine/keys.rs` with a seeded LCG).

## Coverage

**Requirements:** none enforced; no coverage tooling.

## Test Types

- **Unit:** pure logic (parsers, rewrites, key sets, config parsing, metadata/manifest decoding).
- **Integration:** end-to-end through `Engine` or through the wire protocol.
- **E2E / client compatibility:** `tokio-postgres` only, plus captured psql/JDBC SQL replayed in `tests/catalog.rs`. No Python wire tests; psycopg/node-postgres/pgx fixes are not exercised by real drivers in CI.
- **Benchmarks:** `siltdb bench` subcommand (`src/bench.rs`) and `scripts/compare-engines.sh` against ClickHouse/DuckDB/Trino; results in `docs/benchmark-comparison.md`. These measure speed; `tests/bench.rs` only checks the suite runs and returns rows.

## Common Patterns

**Async errors:** helpers return `Result<_, DataFusionError>` (`try_run` in `tests/storage.rs`) so tests assert on the error text/variant; `Config::parse("...")` errors are checked with `.is_err()`.

**Determinism:** data is a pure function of row number; no wall-clock or random seeds except fixed LCGs. A flaky spill test was fixed once, so keep memory-limit tests tolerant of timing.

## Coverage Gaps

- No fuzzing or property-based testing (no `proptest`, `quickcheck`, `cargo-fuzz`); randomized differential testing of custom operators vs DataFusion would catch edge cases (hash collisions, overflow, empty inputs).
- No SQL logic tests (sqllogictest/`.slt`); SQL results are asserted ad hoc.
- No TPC-H, TPC-DS or ClickBench correctness suites; only the home-grown star-schema queries in `src/bench.rs`, checked for "returns rows", not for correct values across engines.
- Custom operators in `src/engine/integer_group_by.rs` (1.5k lines), `distinct_count_exec.rs`, `parallel_merge.rs` have few unit tests (2-4 each) and rely on `tests/sql.rs` differential cases.
- `src/server.rs` (1.8k lines) has 1 unit test; coverage is via `tests/server.rs`.
- No real-driver tests (psycopg, JDBC, node-postgres, pgx); no S3/GCS/Azure object store tests (no emulators in CI); Iceberg tests depend on committed generated fixtures.
- No concurrency/crash-recovery fault injection for the durable catalog (`src/storage/durable.rs`) beyond what `tests/storage.rs` covers.
- No platform matrix: CI runs Linux x86_64 only, so the aarch64 `prefetch` path in `src/engine/keys.rs` is untested in CI.
- No coverage measurement or performance regression gates.

---

*Testing analysis: 2026-12-13*
