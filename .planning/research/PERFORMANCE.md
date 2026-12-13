# Performance, Testing and Benchmarking Research

**Project:** siltdb (Rust OLAP SQL engine on DataFusion 56)
**Researched:** 2026-12-13
**Overall confidence:** MEDIUM (DataFusion release facts and ClickBench rules verified against official pages; tool versions and competitor internals partly from training knowledge, flagged below)

## Summary

1. **Fix measurement before optimising.** The current 4,302 vs 4,536 ms "win" is inside the documented run-to-run noise (the benchmark doc itself says warm differences under ~15% are not established). Nothing about "beats ClickHouse" is credible until it is measured on dedicated x86_64 hardware, with ClickBench on c6a.4xlarge as the public yardstick and TPC-H/TPC-DS as derived (non-official) workloads.
2. **Most of the techniques that make ClickHouse and DuckDB fast are partly in DataFusion already** (Parquet filter pushdown, row-group and page pruning, bloom filters, dynamic join and TopK filters, spillable sort and aggregate, partitioned two-phase hash aggregate). DataFusion 55 (Aug 2026) reports itself fastest engine on partitioned-Parquet ClickBench on c7a.metal-48xl and second on c6a.4xlarge. siltdb should therefore get ahead by **staying close to stock DataFusion, upgrading often, and building only what DataFusion lacks** (spill-capable high-cardinality aggregation, memory discipline in sort/aggregate, string dictionary/late materialization experiments, a storage engine with skip indexes), not by adding more custom operators that tie or lose on uniform keys.
3. **Testing is the larger product risk.** Add sqllogictest (DataFusion's runner, `datafusion-sqllogictest`), TPC-H/TPC-DS answer checking, randomized differential testing of every custom operator against the stock plan, cargo-fuzz on the wire protocol/COPY parsers, kill -9 crash loops for managed tables, and memory-limit tests. Wider CI (aarch64, macOS, MSRV 1.95, cargo-deny, cargo-audit) is cheap and should come first.

## Performance gaps and techniques

"In DataFusion?" is judged against DataFusion 55 release notes (verified) plus training knowledge (flagged *). Effort is for siltdb.

| Gap (siltdb vs leader) | Technique used by ClickHouse/DuckDB | In DataFusion already? | siltdb effort |
|---|---|---|---|
| group_by_high_card: 511 vs 429 ms, 3.6 vs 1.4 GB | ClickHouse two-level hash tables (256 buckets, convert to two-level when large, parallel merge by bucket); DuckDB radix-partitioned thread-local hash tables with adaptive sizing and partition-wise merge, spill by partition | Partial: two-phase partial/final aggregate with hash repartition, spilling aggregate (sort-based), `skip_partial_aggregation` (adaptive: gives up on partial agg when cardinality ratio is high), group-values specialisations (primitive, bytes, multi-column). 55 cut multi-column memory 46% for mixed keys. No radix-partitioned, partition-wise spill. | High. Do not extend IntegerGroupByExec blindly: first enable `skip_partial_aggregation` tuning and measure per-shape; consider upstream contributions; only keep a custom operator behind a stats gate and a runtime fallback. |
| Memory (3.6 GB vs 1.4 GB) | Compact hash tables storing keys once in arenas, 8-16 byte slots, partial-then-final bounded by threads x table size | Partial (group values stored columnar; reservation accounting approximate) | Medium: measure real RSS (jemalloc/mimalloc stats), not only pool; reduce target_partitions to physical cores; allocator choice |
| count_distinct: 461 vs 365 ms | ClickHouse uniqExact with two-level sets and per-thread merge; DuckDB distinct via hash aggregate with grouping on (group, value) | Partial: single/multi distinct rewrites (`single_distinct_to_groupby`), `approx_distinct` 101x faster in 55 for many groups (approx only) | Medium: keep existing rewrite, gate on stats, differential-test |
| top_customers: 277 vs 199 ms (top-N over aggregate) | Partial sort / TopK heap with threshold pushed into scan (ClickHouse optimize_read_in_order, DuckDB top-N pushdown) | Yes: TopK operator, TopK dynamic filter into Parquet scan, row-group pruning from threshold (55: 4.2x on topk_tpch Q8, ~43% suite). Aggregate-then-topk fusion (TopK inside aggregate) was *in progress upstream; verify. | Low-Medium: upgrade DataFusion, verify dynamic filters enabled in `Engine` config, then profile |
| anti_join: 55 vs 34.5 ms | Runtime join filters (bloom / min-max / in-list built from build side, pushed to probe scan); ClickHouse hash set for IN/NOT IN | Partial: HashJoin dynamic filters (min/max and in-list/hash-table based) pushed to Parquet scan since 50-53; semi/anti index alignment fix in 55. Anti-join pushdown benefit is limited (build side rows must be kept, not dropped) | Low: existing SetAntiJoinExec works; keep, A/B on shapes |
| full_sort: ~5 GB vs 1.2 GB | External merge sort with bounded run buffers; DuckDB k-way merge with spill; ClickHouse bounded `max_bytes_before_external_sort` | Partial: spilling sort, compressed spill, 55 re-spills largest stream in smaller batches and caps merge fan-in, pluggable spill backend | Medium: adopt 55 behaviour (DataFusion 56 already includes), set sort spill reservation sensibly, bound per-partition buffers, test memory under limit |
| DuckDB ~2x faster than both | Morsel-driven parallelism (pipeline tasks pull row-group morsels), vectorised compressed execution (dictionary/RLE/constant vectors), pipeline fusion, adaptive filter order, late materialisation | Partial: DataFusion uses partition-per-file/range streams (not morsel-driven; work stealing is limited), no compressed execution (Arrow dictionary arrays are supported by many kernels), filter order adaptive in Parquet row filter (reorders by selectivity) | High, and mostly upstream. Cheapest wins: `repartition_file_min_size` (55 default tuning), `target_partitions`, many smaller row groups, file-level work balancing via range splitting |
| Scans | Late materialisation (PREWHERE), filter pushdown into decoding, page index, bloom filters, sparse primary index / zone maps | Yes: `pushdown_filters` + `reorder_filters` (late materialisation in decoder), page index pruning, bloom filter pruning, row-group stats pruning, 55: skip page index when absent, nested leaf pruning, statistics-based "filter matches all rows" skip (54). Defaults for pushdown_filters have historically been off: verify and turn on after A/B | Low: configuration plus benchmark |
| Strings (ClickBench-heavy) | ClickHouse LowCardinality dictionaries, string views; DuckDB dictionary-encoded strings and string-view style 16-byte inline | Yes for Utf8View (default for Parquet reads since ~51/52*), dictionary arrays supported partially; no dictionary-aware GROUP BY keyed on dictionary codes (*verify) | Medium (own storage can store dictionaries, then group on codes) |
| Compressed execution / skip indexes | MergeTree sparse index, skip indexes (minmax, bloom, set), projections | No (these are storage features); Parquet stats/bloom approximate | High: part of own storage engine milestone (sorted parts, zone maps) |
| Join order / stats | DuckDB cost-based join order with cardinality estimation; ClickHouse mostly syntactic but improving | Partial: join reordering is limited, statistics-driven when stats present | Medium: collect/persist table stats in managed tables |

Key lesson for roadmap: every custom operator needs (a) a statistics gate, (b) a runtime fallback to the stock plan on reservation failure, (c) A/B on at least four key shapes (skewed, uniform near-unique, uniform low-card, sorted), as the integer group-by experience showed.

### DataFusion's standing on ClickBench (verified)
- DataFusion 55.0.0 release post (2026-08-25): fastest engine for partitioned Parquet on c7a.metal-48xlarge by the combined metric; second-fastest on c6a.4xlarge. The post cautions ClickBench covers a small share of real workloads and reads local files.
- Implication: since siltdb inherits this, the first goal is parity with stock DataFusion on ClickBench (no regression from siltdb's layer: pg wire, planner rules), then lead via siltdb-specific work.

## Benchmarking plan

### Hardware and noise control
- **Stop using the dev Mac for claims.** Use it only for relative A/B within one session, with `uptime` load check gating (reject runs if load average > cores/2).
- **Reference rig:** AWS c6a.4xlarge (16 vCPU AMD EPYC, 32 GB, 500 GB gp2) to match ClickBench default; also c7a.metal-48xl or c6a.metal for scaling runs. On-demand c6a.4xlarge is roughly 0.61 USD/hour in us-east-1 (*training knowledge, verify); a 4-hour run costs about 2.5 USD, so cost is negligible. Metal instances cost roughly 7-9 USD/hour; use spot or reserve for release candidates only.
- A dedicated bare-metal box (Hetzner AX-series or similar, about 100-200 EUR/month) is the best fixed CI runner for regression tracking, because cloud VMs have noisy neighbours.
- Noise control: pin CPU governor to performance, disable SMT for A/B runs or pin consistently, `taskset`/cpuset, disable transparent hugepage variance (set explicitly), fixed jemalloc/mimalloc config, drop page cache between cold runs (`echo 3 > /proc/sys/vm/drop_caches`), run 3+ iterations alternating engines, report median plus min/max, and fail the run when spread exceeds 10%. Record `lscpu`, kernel, engine versions and configs in the result JSON.

### ClickBench (priority 1)
- Verified rules (github.com/ClickHouse/ClickBench): flat `hits` table of 99,997,497 rows; 43 queries, each run 3 times; hot = runs 2 and 3, cold = first run after clearing OS page cache (and restarting the database for "true cold"; otherwise tag `no-cold`); query result caches disabled; default settings (tuned entries must be named separately, e.g. "-tuned"); only primary key index expected, projections/materialised views are out of competition; end-to-end result delivery required; failed queries recorded null; engines may read the Athena Parquet files (single file or 100 partitions) for stateless engines.
- Submission: PR adding a directory with `benchmark.sh` (prints load time, data size, 43 lines of timings), `template.json`, `README.md`, `create.sql`, `queries.sql`, `run.sh`, helper scripts, plus `results/YYYYMMDD/<machine>.json`. New systems start in the `enthusiast` category. Single-process engines set `BENCH_CONCURRENT_DURATION=0`.
- Plan: write the siltdb `benchmark.sh` early, run internally on c6a.4xlarge in both "Parquet partitioned" and "managed table" modes, publish a PR only when results are reproducible and no queries are null. Needs wire-compat for ClickBench SQL (e.g. `REGEXP_REPLACE`, `DATE_TRUNC`, `LIKE` on URLs, `COUNT(DISTINCT)` of strings, 99M-row group by on strings); expect failures to drive correctness fixes.

### TPC-H and TPC-DS (priority 2)
- Generators: `dbgen`/`tpchgen-rs` (fast Rust generator, written by DataFusion contributors, outputs Parquet directly, *verify version) for TPC-H; DuckDB `tpch` and `tpcds` extensions (`CALL dbgen(sf=10)`, `CALL dsdgen(sf=10)`) are the easiest source of data and of **reference answers** (`tpch_answers()` for SF1 and others; for SF10/100 generate answers by running DuckDB and cross-check against ClickHouse/Trino). TPC-DS: `dsdgen` official kit, 99 queries (several need dialect rewrites; DataFusion runs a large subset).
- Scales: SF1 in CI correctness, SF10 nightly performance, SF100 on dedicated rig (memory and spill behaviour: TPC-H SF100 Parquet is about 30-40 GB).
- Answer checking: compare with tolerance on floats (1e-6 relative), exact on decimals/ints/strings, order only where ORDER BY specifies (use sqllogictest `rowsort`).
- Fair use (verified, tpc.org Fair Use Quick Reference): anything not an audited official TPC result must be labelled "derived from TPC-H/TPC-DS" and not described as TPC-H results, with environment disclosure and a not-comparable disclaimer. Never write "TPC-H score"; write "TPC-H-derived benchmark, SF10".
- Reuse DataFusion's `benchmarks/` crate (`dfbench tpch`, `clickbench`, `sort_tpch`, `topk_tpch`, h2o) as ready-made harnesses; DataFusion runs them on every release.

### In-house star schema (priority 3, keep)
- Keep as the diagnostic suite, not the headline. Add data shapes (uniform random, Zipf, sorted, low card), add a result-checksum assertion across engines (the doc notes it only checks "returns rows"), and report peak RSS from cgroup `memory.peak`.

### Cold/hot and object storage
- Report both; add an object-store benchmark (SeaweedFS or real S3 in same region) since the block cache is a differentiator and was never measured.

## Testing strategy

| Area | Tool | Notes |
|---|---|---|
| SQL semantics | sqllogictest: `sqllogictest` crate (0.28.x* ) and DataFusion's `datafusion-sqllogictest` runner; import DataFusion's `.slt` suite as a conformance baseline, then own `.slt` files for siltdb behaviours; DuckDB's `.test` files are also sqllogictest and are the richest corpus (note licence MIT, many need dialect edits) | Run over pg wire with `sqllogictest-postgres` engine (tokio-postgres) so protocol and engine are both exercised |
| Benchmark answers | TPC-H/TPC-DS answer sets via DuckDB extension; ClickBench result hashes cross-checked vs ClickHouse | Nightly |
| Differential (operators) | `proptest` (1.x) or `arbtest` generating random schemas, key distributions (NULLs, i64 extremes, duplicates, empty, single group, all-same), batch sizes, partition counts; run stock and custom plans and compare after sort; make it a library test harness reusing the existing `engine_with(flag)` pattern; seeds logged | Highest ROI given CONCERNS.md |
| Differential (whole engine) | SQLancer (Java; TLP/NoREC/PQS oracles) against a pg-wire-compatible target by pointing its PostgreSQL provider at siltdb, or adapt for DataFusion; alternatively `sqlsmith`-style generator comparing siltdb vs DuckDB/DataFusion | Medium effort, finds real planner bugs; DataFusion itself has a fuzz suite (`datafusion/core/fuzz_cases`, aggregation and join fuzzers) worth copying |
| Fuzzing | `cargo-fuzz` (libFuzzer) targets: startup message and frontend message decoding, COPY text/CSV option parser (`src/server/copy.rs`), `src/server/rewrite.rs`, config TOML parse, Iceberg manifest/metadata decoders, `catalog.toml` loader. Run 60 s in PR CI, hours nightly. Add `arbitrary` for structured inputs; OSS-Fuzz later | Also consider `afl.rs` as alternative; cargo-fuzz is simplest |
| Crash consistency | Kill loop harness: spawn siltdb, run INSERT/COPY/UPDATE/DELETE/compaction workload, `kill -9` at random points, restart, verify invariants (row counts match acknowledged commits, no orphans, no torn generation) ; fault injection via `fail` crate (failpoints at fsync, rename, dir sync); `LD_PRELOAD`/dm-flakey/CharybdeFS-style FS fault injection on Linux; `turmoil` or `madsim` (deterministic simulation) when distributed work starts | Needed before any "production-safe" claim |
| Memory limit / OOM | Integration tests under tiny `memory_limit_mb` and cgroup limit (`docker run --memory`) asserting: stock operators spill and finish; custom operators either fall back or return clean resources-exhausted error, never abort; pool returns to zero after queries (leak check using `memory_pool.reserved()`); measure RSS with `memory.peak`; test `max_spill_mb` exhaustion | |
| Concurrency | `loom` (0.7.x) on isolated sharded structures (extract state machines so loom can model them), `shuttle` as scalable alternative, stress tests with many concurrent sessions and cancel storms, `cargo miri` on the unsafe prefetch module, ThreadSanitizer nightly (`-Zsanitizer=thread`) for the operators | |
| Server hardening | Connection flood, slow-loris, oversize messages, malformed COPY; `toxiproxy` for network faults | Ties to CONCERNS.md |
| Drivers / BI | CI matrix running psycopg 3, asyncpg, JDBC (pgjdbc), node-postgres, pgx, Go lib/pq, ODBC (psqlODBC), `psql` and `pgbench -S`; BI smoke: Metabase, Grafana, Superset, DBeaver, Tableau/Power BI (manual matrix doc). Use docker-compose with scripted queries from the existing captured fixtures | |
| Compatibility corpus | DuckDB/ClickHouse test queries suites are not directly reusable; use pg_regress subsets cautiously | |

## CI and regression tracking

### CI matrix (cheap, do first)
- OS/arch: ubuntu x86_64 (current), ubuntu-24.04-arm (free aarch64 runners on public repos), macos-latest (arm64). The aarch64 `prfm` prefetch path is currently untested.
- Toolchains: stable, MSRV 1.95 (`cargo hack --rust-version` or `dtolnay/rust-toolchain@1.95`), nightly for miri/sanitizers/fuzz (scheduled).
- Hygiene: `cargo-deny` (0.18.x*), `cargo-audit` (RustSec), `cargo-machete`/`cargo-udeps`, `cargo-semver-checks` later, `cargo-nextest` for faster/flaky-aware test runs, `cargo-llvm-cov` for coverage (no gate, trend only), `Swatinem/rust-cache`.
- Jobs split: PR fast (fmt, clippy, nextest, 60 s fuzz smoke, SF0.1 slt); nightly (SF1 TPC-H/TPC-DS answers, differential proptest with large case counts, crash loop, miri, sanitizers, fuzz hours); weekly/release (SF10/100, ClickBench on dedicated rig).

### Performance regression tracking
- **How the others do it** (partly training knowledge, MEDIUM/LOW): DataFusion runs `benchmarks/` (tpch, clickbench, sort, topk) via a bot comment ("run benchmark ..." on PRs) on dedicated runners and tracks history at its public benchmark site; DuckDB publishes benchmark results of its `benchmark/` suite on its CI-driven dashboard and pushes regression checks per release; ClickHouse runs performance tests (`tests/performance/*.xml`) on every PR comparing against master with a statistical comparison (permutation test, fails on >N% significant change) and publishes ClickBench plus its own "perf" dashboards.
- **For siltdb:** (1) microbenchmarks with `criterion` or `divan` for operators, tracked by **CodSpeed** (instruction-count simulation, noise-free, works on shared runners, free for open source) or **Bencher.dev** (criterion/iai adapters, thresholds with statistical tests); (2) macro benchmarks (star schema SF1/SF10, TPC-H SF1/SF10, ClickBench subset) on the dedicated runner, results JSON uploaded to Bencher (custom `json` adapter) with alert thresholds (warn at 5%, fail at 10% on median-of-5); (3) `iai-callgrind` for deterministic instruction counts in PR CI; (4) store peak RSS per query as a tracked metric, since memory is a stated gap. Conbench (Apache Arrow) is a heavier self-hosted alternative; skip unless self-hosting is wanted.
- Run macro regression on the self-hosted bare-metal runner only; never gate PRs on shared GitHub runners' wall time.

## Prioritized recommendations

1. **(Week 1) CI breadth and hygiene:** aarch64 + macOS jobs, MSRV 1.95, cargo-deny, cargo-audit, nextest, pin toolchain.
2. **(Week 1-2) Stable benchmark rig:** one dedicated bare-metal or c6a.4xlarge runner script, result JSON with environment capture, noise gate; stop quoting laptop numbers.
3. **Randomised differential harness (proptest) for all custom operators**, covering distributions and memory-limit fallbacks; add runtime fallback to stock plan on reservation failure before any new operator work.
4. **sqllogictest over pg wire** with DataFusion's `.slt` baseline and siltdb additions; TPC-H SF1 and TPC-DS SF1 answer checks using DuckDB-generated answers.
5. **ClickBench harness (internal first, then submission PR)** and TPC-H SF10/SF100 (labelled "derived from"), compared against ClickHouse and DuckDB and stock DataFusion on the same rig.
6. **Upgrade DataFusion (55 features: dynamic filters, TopK row-group pruning, spill improvements) and re-measure** before building anything; verify Parquet `pushdown_filters`/`reorder_filters`, dynamic filter and `skip_partial_aggregation` settings in `Engine` config.
7. **Memory work:** measure RSS (cgroup peak), bound sort/aggregate buffers, set target_partitions to physical cores, allocator A/B; memory-limit integration tests.
8. **cargo-fuzz targets** for pg startup/messages, COPY, rewrite, config, Iceberg decoders; crash-injection kill -9 loop for managed tables.
9. **Regression tracking:** CodSpeed or Bencher.dev for micro, Bencher for macro on dedicated runner.
10. **Driver/BI compatibility matrix** in CI (psycopg, JDBC, node-postgres, pgx, asyncpg); SQLancer campaign; loom/shuttle on extracted state machines; later turmoil/madsim for distributed tests.
11. **Only then** evaluate heavy engine work: radix/two-level partitioned aggregate with spill (contribute upstream if possible), dictionary-coded group-by, zone maps/skip indexes in own storage.

## Sources

- DataFusion 55.0.0 release (2026-08-25): https://datafusion.apache.org/blog/2026/08/25/datafusion-55.0.0 (HIGH, fetched)
- DataFusion 54.0.0: https://datafusion.apache.org/blog/2026/06/12/datafusion-54.0.0/ ; 53.0.0: https://datafusion.apache.org/blog/2026/04/02/datafusion-53.0.0/ ; 52.0.0: https://datafusion.apache.org/blog/2026/01/12/datafusion-52.0.0 ; 49.0.0 (spill compression): https://datafusion.apache.org/blog/2025/07/28/datafusion-49.0.0 (MEDIUM, search summaries)
- Dynamic filters post: https://datafusion.apache.org/blog/2025/09/10/dynamic-filters/ (MEDIUM, title only seen)
- ClickBench README and submission rules: https://github.com/ClickHouse/ClickBench (HIGH, fetched)
- TPC Fair Use Quick Reference v1.0.0: https://www.tpc.org/TPC_Documents_Current_Versions/pdf/TPC_Fair_Use_Quick_Reference_v1.0.0.pdf (HIGH, via search summary)
- Project files read: .planning/PROJECT.md, .planning/codebase/TESTING.md, CONCERNS.md, docs/benchmark-comparison.md

## Confidence

| Area | Level | Reason |
|---|---|---|
| DataFusion 52-55 features, ClickBench standing | HIGH/MEDIUM | Official release notes fetched; 52-54 items from search summaries |
| ClickBench submission rules | HIGH | Fetched from the repo README |
| TPC fair use | HIGH | tpc.org document summary |
| ClickHouse/DuckDB internals (two-level tables, radix partitioning, morsels) | MEDIUM | Training knowledge, widely documented, not re-fetched |
| Which techniques are in DataFusion 56 specifically (skip_partial_aggregation, pushdown_filters defaults, Utf8View default, aggregate TopK fusion) | LOW-MEDIUM | Not verified against 56 docs; check config docs before acting |
| Tool versions (sqllogictest, loom, cargo-deny, tpchgen-rs), cloud prices | LOW | Training knowledge, verify at adoption time |
| DataFusion/DuckDB/ClickHouse regression-tracking practices | LOW-MEDIUM | Training knowledge; not fetched |
| Bencher.dev/CodSpeed capabilities | MEDIUM | Well known, not re-verified; search returned nothing on them |
