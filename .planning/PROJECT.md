# siltdb

## What This Is

siltdb is a vectorized OLAP SQL engine in Rust, built on Apache DataFusion and Arrow, that speaks the PostgreSQL wire protocol and keeps data in open formats (Parquet, Apache Iceberg) on local disk or object storage. It is meant to become a real product: an alternative to ClickHouse (and Oxla) that is at least as fast on standard analytical benchmarks, safe to run in production, able to own and ingest its data, easy to adopt, and able to run distributed across nodes.

Everything built up to now is tagged `v0.1.0-experimental` (commit f8d076c): it works and is tested, but carries no stability, compatibility or upgrade guarantees.

## Core Value

Fast, correct analytical SQL over open data that a team can trust in production: it never returns a wrong result, and it stays at or ahead of ClickHouse on standard benchmarks.

## Requirements

### Validated

<!-- Existing at v0.1.0-experimental. Working and tested, but experimental (not production-proven). -->

- ✓ SQL over Parquet on local disk, S3-compatible stores, GCS and Azure Blob (Hive partitions detected) — v0.1.0-experimental
- ✓ Apache Iceberg reads: table by location or REST catalog (OAuth2/token), snapshots, position deletes, v3 deletion vectors, equality deletes, field-id mapping — v0.1.0-experimental
- ✓ PostgreSQL wire protocol server: simple and extended query, COPY FROM/TO, cursors, cancel, statement timeout, pg_catalog emulation, PostgreSQL column naming — v0.1.0-experimental
- ✓ Auth (none or SCRAM-SHA-256, per-user read-only), optional/required TLS — v0.1.0-experimental
- ✓ Managed tables on local disk: CREATE TABLE, INSERT, COPY FROM, DELETE, UPDATE, TRUNCATE, background compaction, sort keys, bulk load; durable catalog.toml and generation-directory swaps — v0.1.0-experimental
- ✓ Object-store block cache (memory LRU + disk tier) with invalidation — v0.1.0-experimental
- ✓ Prometheus /metrics and /health, running_queries()/query_history() — v0.1.0-experimental
- ✓ Bounded memory pool (75% of cgroup/system memory) with DataFusion spilling for stock operators — v0.1.0-experimental
- ✓ Custom performance operators behind config flags: integer group-by, set anti-join, count distinct (few groups and multi-column rewrite), parallel sort merge — v0.1.0-experimental
- ✓ Synthetic star-schema benchmark (`siltdb bench`) and a Docker comparison script against ClickHouse, DuckDB and Trino (`scripts/compare-engines.sh`) — v0.1.0-experimental

### Active

<!-- Hypotheses for v1, to be refined by research and requirements. -->

- [ ] Production-safe: never a wrong result or crash; bounded memory with spilling in every operator; hardened server (connection limits, auth defaults, TLS); observability; upgrade and on-disk format guarantees
- [ ] Beats ClickHouse: at or ahead of ClickHouse on standard benchmarks (ClickBench, TPC-H, TPC-DS and the in-house star schema), published with reproducible scripts and run on stable hardware
- [ ] Own storage and writes: a real ingest/storage engine (sorted parts, merges, partitioning, skip indexes, and/or Iceberg writes), durability and crash safety
- [ ] Easy to adopt: packaging, docs, BI tool and driver compatibility, one-command deploy (Docker/Helm)
- [ ] Testing: correctness suites (sqllogictest, TPC-H/TPC-DS/ClickBench answers), differential fuzzing against stock DataFusion, crash/recovery, memory-limit, server hardening and concurrency tests, wider CI
- [ ] Beachhead: developers and small data teams querying Parquet/Iceberg from Postgres tools, one self-hosted binary; owner's workloads as design partner

### Out of Scope

- Distributed execution in v1 — moved to v2 (owner decision 2026-12-13); see REQUIREMENTS.md v2
- Multi-statement OLTP transactions, Postgres extension compatibility, ClickHouse dialect/protocol, a bespoke file format — see REQUIREMENTS.md Out of Scope

- Forking DataFusion — siltdb extends it through its extension points; a fork would make every upgrade a merge project

## Context

- Codebase map: `.planning/codebase/` (ARCHITECTURE, STACK, STRUCTURE, CONVENTIONS, TESTING, INTEGRATIONS, CONCERNS). About 22k lines of Rust.
- Performance state (Docker, 50M rows, 8 pinned cores, warm, last clean run): siltdb's 12-query total 4,302 ms vs ClickHouse MergeTree 4,536 ms. ClickHouse still ahead on group_by_high_card (429 vs 511 ms; 1.4 vs 3.6 GB), count_distinct (365 vs 461), top_customers (199 vs 277), anti_join_inactive (34.5 vs 55). DuckDB is about 2x faster than both. full_sort peaks at ~5 GB vs ClickHouse 1.2 GB.
- Lesson from the integer group-by work: custom operators win on skewed data but tie or lose on uniformly random near-unique keys; every operator needs a statistics gate and A/B measurement on more than one data shape.
- Benchmarking on the development Mac is unreliable when other workloads run (a 2026-12-13 three-run comparison was discarded: load average 9 to 27, every engine 3-4x slower). Benchmarks need dedicated or quiet hardware.
- Concerns (CONCERNS.md): custom operators cannot spill; trust auth by default; no connection limits; no WAL/transactions; UPDATE/DELETE rewrite whole generations; eprintln! logging only; DataFusion and pgwire upgrades break internal-API code; Linux-only CI with no audit/MSRV/release pipeline.

## Constraints

- **Tech stack**: Rust, DataFusion 56+, Arrow/Parquet, object_store, pgwire, tokio — extend DataFusion, don't fork it
- **Code quality**: no `.unwrap()`/`.expect()` in runtime paths; separated modules; unit and integration tests; `cargo fmt` and clippy clean (CI enforces)
- **Correctness**: every custom operator falls back to DataFusion's plan when its preconditions fail and is tested against DataFusion's results
- **Yardstick**: ClickHouse is the reference competitor for performance claims
- **Testing infra**: S3 tests use SeaweedFS (not MinIO, which no longer ships open-source images)
- **Workflow**: verified commits are pushed straight to main

## Key Decisions

| Decision | Rationale | Outcome |
|----------|-----------|---------|
| Build on DataFusion via extension points | Leverage a mature vectorized engine; keep upgrades possible | ✓ Good |
| PostgreSQL wire protocol as the front door | Every driver and BI tool speaks it | ✓ Good |
| Open formats (Parquet/Iceberg) as storage | Data stays readable by other tools; compute decoupled from storage | — Pending |
| Managed tables: native sorted Parquet parts + own manifest, Iceberg metadata published over them | iceberg-rust pins older DataFusion; fast small inserts and merges need own manifest (2026-12-13) | — Pending |
| Beachhead audience: developers and small data teams via Postgres tools | Market research (2026-12-13); validate with interviews | — Pending |
| "Beats ClickHouse" = ClickBench hot geomean + TPC-H-derived SF10/SF100 on dedicated hardware, published with losses and DuckDB | Current lead is inside noise (2026-12-13) | — Pending |
| Tag everything so far as v0.1.0-experimental | Separate exploratory work from the product roadmap | ✓ Good |
| Distributed execution moved to v2 | Owner decision after research (2026-12-13): first users don't need it; biggest schedule and correctness risk | — Pending |
| v1 bar: production-safe + beats ClickHouse + own storage/writes + easy to adopt | User decision (2026-12-13) | — Pending |

---
*Last updated: 2026-12-13 after research and requirements scoping*
