# Roadmap: siltdb

## Overview

Everything built before this roadmap is tagged `v0.1.0-experimental` (commit f8d076c): a single-node DataFusion engine with a Postgres front door, Parquet and Iceberg reads, a basic managed-table writer and custom performance operators. It works and is tested, but carries no stability, compatibility or upgrade guarantees.

This roadmap takes it to siltdb 1.0, a single-node product (distributed execution is v2). The order follows the dependencies: correctness evidence and benchmark methodology first, because every later change is unsafe or unmeasurable without them; memory safety and observability next, then server hardening; then the storage engine in four steps (commit protocol and parts, ingest and merges, indexes and mutations, object storage with Iceberg publication); then adoption and packaging on top of a hardened server; then performance on top of the storage engine; and published benchmark claims last. Managed tables use native sorted Parquet parts with Iceberg metadata published over them. "Beats ClickHouse" means ClickBench hot geometric mean and TPC-H-derived SF10/SF100 on dedicated hardware, published with losses and with DuckDB included.

## Phases

**Phase Numbering:**
- Integer phases (1, 2, 3): Planned milestone work
- Decimal phases (2.1, 2.2): Urgent insertions (marked with INSERTED)

- [ ] **Phase 1: Correctness and CI Foundation** - sqllogictest, differential operator tests, TPC answers, fuzz targets, broad CI, upgrade policy
- [ ] **Phase 2: Benchmark Methodology** - dedicated-hardware harness with noise gate, ClickHouse and DuckDB comparisons, ClickBench answer checks
- [ ] **Phase 3: Memory Safety and Resource Governance** - per-query caps, spill or fallback in every operator, admission, no OOM kills
- [ ] **Phase 4: Observability** - structured logs with query ids, richer EXPLAIN ANALYZE, system tables, metrics and traces
- [ ] **Phase 5: Server Hardening and Security** - safe defaults, connection limits, allow-lists, roles and privileges, audit log
- [ ] **Phase 6: Storage Core: Commit Protocol and Parts** - written protocol, MetaStore, sorted immutable parts, crash-safe commits, format versioning
- [ ] **Phase 7: Ingest and Merges** - WAL-backed small inserts, idempotent retries, background merges
- [ ] **Phase 8: Skip Indexes, Mutations and Schema Evolution** - partitioning, skip indexes, delete vectors, upserts, online schema changes
- [ ] **Phase 9: Object Storage, Backup and Iceberg Interop** - managed tables on object stores, backup and restore, Iceberg publication and catalogs
- [ ] **Phase 10: Adoption, Compatibility and Packaging** - driver and BI matrix, HTTP interface, dbt, release artifacts, docs
- [ ] **Phase 11: Performance Parity** - latest DataFusion, tuned settings, ClickBench and TPC-H at or ahead of ClickHouse, concurrency and cold-cache numbers
- [ ] **Phase 12: Publish and Release 1.0** - published reproducible results, ClickBench submission, 1.0 release with guarantees

## Phase Details

### Phase 1: Correctness and CI Foundation
**Goal**: Every change is checked against an independent oracle, so a wrong result from siltdb or a custom operator is caught before it ships.
**Depends on**: Nothing (first phase)
**Requirements**: CORR-01, CORR-02, CORR-03, CORR-05, CORR-07, CI-01, CI-02, CI-03, CI-04
**Success Criteria** (what must be TRUE):
  1. A pull request that changes any query result fails CI via the sqllogictest suite run over the PostgreSQL wire protocol.
  2. A deliberately broken custom operator (for example, wrong NULL handling in NOT IN) is caught by its randomized differential test, and the failure output includes the seed that reproduces it.
  3. TPC-H SF1 and TPC-DS SF1 queries return answers matching reference results in CI.
  4. CI builds and tests on Linux x86_64, Linux aarch64, macOS and the MSRV, and fails on a vulnerable or duplicated DataFusion/Arrow/Parquet dependency.
  5. The owner's real queries and data shapes run as a regression corpus in CI, and a scheduled job builds siltdb against DataFusion main under a written upgrade policy.
**Plans**: TBD

### Phase 2: Benchmark Methodology
**Goal**: Performance numbers are trustworthy: they come from dedicated hardware, are reproducible with one command, and are rejected when noisy.
**Depends on**: Phase 1
**Requirements**: BENCH-01, BENCH-02, BENCH-03, BENCH-04, BENCH-05, CORR-04
**Success Criteria** (what must be TRUE):
  1. One command runs siltdb, ClickHouse (tuned and documented) and DuckDB on the same dedicated machine and produces a comparison table.
  2. Each run's result file records hardware, versions, configs, cold and hot timings, memory peak and a result hash per query, and a run with more than 10% run-to-run spread is rejected.
  3. All 43 ClickBench queries run on siltdb and their results match a reference engine.
  4. A micro-benchmark regression on a pull request and a macro-benchmark regression on the dedicated runner are both visible in a tracked history.
  5. A custom operator change cannot be accepted without measurements on skewed, uniform near-unique, low-cardinality and sorted data.
**Plans**: TBD

### Phase 3: Memory Safety and Resource Governance
**Goal**: The server never dies from memory pressure: queries complete or fail cleanly, and one query cannot starve the rest.
**Depends on**: Phase 2
**Requirements**: MEM-01, MEM-02, MEM-03, MEM-04, MEM-05, MEM-06, CORR-06
**Success Criteria** (what must be TRUE):
  1. Under a hard container memory limit, the full test battery finishes without an OOM kill: each query completes or fails with a clean resources-exhausted error, and the memory pool returns to zero afterwards.
  2. Every query that fits with stock DataFusion also fits with siltdb, because each custom operator spills or falls back to DataFusion's plan.
  3. A query that exceeds its per-query cap fails alone while concurrent queries keep running; queries beyond the configured concurrency wait in the admission queue, and a statement past the default timeout is cancelled.
  4. A panic inside one query fails only that query; the server and other sessions are unaffected.
  5. At 50M rows, peak memory of full_sort and group_by_high_card is within 1.5x of ClickHouse's.
  6. A custom operator whose preconditions fail at runtime (key-range overflow, statistics that lie) returns the same results as DataFusion's plan.
**Plans**: TBD

### Phase 4: Observability
**Goal**: An operator can see what the server and each query is doing, and trace any log line to a query.
**Depends on**: Phase 3
**Requirements**: OBS-01, OBS-02, OBS-03, OBS-04
**Success Criteria** (what must be TRUE):
  1. Server output is structured JSON, and every statement-related line carries the query id.
  2. EXPLAIN ANALYZE shows per-operator time, rows, memory and spill, and marks which siltdb operators replaced DataFusion's.
  3. A user can query system tables for running and recent queries, memory per query and per pool, and table and part state.
  4. /metrics reports process RSS and spill bytes, and traces can be exported to an OpenTelemetry collector.
**Plans**: TBD

### Phase 5: Server Hardening and Security
**Goal**: A default deployment is safe to expose, and administrators control who can read what.
**Depends on**: Phase 4
**Requirements**: SEC-01, SEC-02, SEC-03, SEC-04, SEC-05, SEC-06, SEC-07
**Success Criteria** (what must be TRUE):
  1. The server refuses to start on a non-loopback address with no users unless anonymous access is explicitly enabled, and requires TLS when users exist on a non-loopback address.
  2. A connection flood, a slow startup handshake, an oversized message and a malformed COPY stream each fail safely in hardening tests without degrading other clients; repeated failed logins are throttled.
  3. /metrics binds to loopback by default, secrets load from environment variables or files, and external table locations and COPY TO targets outside the allow-list are rejected.
  4. An administrator can create roles and GRANT/REVOKE table and column privileges, and a statement touching an unprivileged object is denied.
  5. The audit log records who ran which statement and when, with literals redactable.
**Plans**: TBD

### Phase 6: Storage Core: Commit Protocol and Parts
**Goal**: Managed tables survive a kill at any moment and give every query a consistent snapshot.
**Depends on**: Phase 5
**Requirements**: STOR-01, STOR-02, STOR-03, STOR-11
**Success Criteria** (what must be TRUE):
  1. A written commit protocol (fsync ordering, crash states, recovery) exists and is reviewed before implementation code merges.
  2. Managed tables are stored as immutable sorted Parquet parts listed in a manifest committed atomically, replacing catalog.toml with a versioned MetaStore carrying an on-disk format version.
  3. A query running during concurrent writes sees one consistent snapshot from start to finish.
  4. An automated crash-injection loop that kills the process during INSERT, COPY, DELETE and UPDATE always leaves every table readable and consistent on restart.
  5. Golden-directory tests show a newer build opens data directories written by earlier builds.
**Plans**: TBD
**Research**: Needs `/gsd:research-phase` (part layout, row group size, sort-key stats, DataFusion 56 TableProvider DML hooks)

### Phase 7: Ingest and Merges
**Goal**: Frequent small inserts are durable and cheap, retries are safe, and part counts stay bounded without hurting readers.
**Depends on**: Phase 6
**Requirements**: STOR-04, STOR-05, STOR-06
**Success Criteria** (what must be TRUE):
  1. A small INSERT acknowledged to the client survives a kill -9, while a bulk load commits parts directly.
  2. A client retrying an INSERT with the same idempotency token ends with the rows present exactly once.
  3. After many small inserts, background merges reduce the part count within the configured I/O budget while concurrent queries keep running.
  4. A merge never deletes a file a running query still reads, and crash-injection during a merge leaves the table consistent.
**Plans**: TBD
**Research**: Needs `/gsd:research-phase` (merge policy, WAL and buffer design)

### Phase 8: Skip Indexes, Mutations and Schema Evolution
**Goal**: Tables are fast to filter, cheap to modify, and can change shape without rewrites.
**Depends on**: Phase 7
**Requirements**: STOR-07, STOR-08, STOR-09
**Success Criteria** (what must be TRUE):
  1. A user declares partitioning and a sort key, and EXPLAIN shows partitions and parts skipped through persisted min/max and bloom-filter indexes.
  2. DELETE and UPDATE on a large table complete by writing delete vectors without rewriting the table's data.
  3. A table declared with a primary key accepts upserts, and the latest row per key is what queries return.
  4. A user adds, drops and renames columns on a populated table without a data rewrite, and queries keep returning correct results across old and new parts.
**Plans**: TBD
**Research**: Needs `/gsd:research-phase` (skip-index sidecar format, delete-vector layout)

### Phase 9: Object Storage, Backup and Iceberg Interop
**Goal**: Managed tables can live on object storage, be backed up, and be read by other engines through Iceberg.
**Depends on**: Phase 8
**Requirements**: STOR-10, STOR-12, ICE-01, ICE-02, ICE-03
**Success Criteria** (what must be TRUE):
  1. A managed table can be created on S3-compatible storage, GCS or Azure and behaves like a local-disk table, including crash-safe commits.
  2. A user backs up a table or database to object storage, restores it, and gets identical query results.
  3. Trino, Spark and DuckDB read a siltdb managed table through its published Iceberg metadata, including rows removed by deletion vectors, without copying data.
  4. A published Iceberg snapshot can be registered in an Iceberg REST catalog, and siltdb reads tables from AWS Glue and S3 Tables catalogs.
**Plans**: TBD
**Research**: Needs `/gsd:research-phase` (iceberg-rust write API and version pin, conditional-put support per object store)

### Phase 10: Adoption, Compatibility and Packaging
**Goal**: A new user installs siltdb in one step and connects the tools they already use.
**Depends on**: Phase 9
**Requirements**: COMPAT-01, COMPAT-02, COMPAT-03, COMPAT-04, COMPAT-05, PKG-01, PKG-02, PKG-03
**Success Criteria** (what must be TRUE):
  1. CI runs psql, psycopg, asyncpg, JDBC, pgx, node-postgres and Npgsql against the server, including each driver's connect-time catalog queries.
  2. Grafana, Superset, Metabase and DBeaver connect, browse schemas and run queries, verified by replaying recorded introspection traces in CI.
  3. An unsupported PostgreSQL feature returns an honest SQLSTATE error rather than empty results, and a published compatibility matrix lists what works.
  4. A dbt model builds a siltdb table or view, and an HTTP request with SQL returns JSON, CSV or Arrow.
  5. A new user following the quick start goes from install to querying their own Parquet files in under a minute, using a signed binary, a multi-arch non-root container image or the Helm chart.
  6. Documentation covers configuration, security setup, storage, backup/restore, upgrades, the compatibility matrix and troubleshooting.
**Plans**: TBD
**Research**: Needs `/gsd:research-phase` (per-tool introspection traces, dbt and Grafana integration facts)

### Phase 11: Performance Parity
**Goal**: siltdb is at or ahead of ClickHouse on the agreed benchmarks, measured with the Phase 2 methodology.
**Depends on**: Phase 10
**Requirements**: PERF-01, PERF-02, PERF-03, PERF-04, PERF-05, PERF-06
**Success Criteria** (what must be TRUE):
  1. siltdb runs on the latest DataFusion major, and each tuning setting (filter pushdown, partial-aggregation skipping, partitions per physical core) has a measurement behind its chosen value.
  2. On the reference instance, siltdb's ClickBench hot geometric mean is at or ahead of ClickHouse's, over both partitioned Parquet and managed tables.
  3. siltdb's TPC-H-derived SF10 and SF100 total time is at or ahead of ClickHouse's on the same hardware.
  4. High-cardinality GROUP BY and COUNT(DISTINCT) on the in-house star schema run at or faster than ClickHouse with bounded, spillable memory.
  5. With 50 to 200 concurrent Postgres clients, a sustained queries-per-second rate and p99 latency are recorded, and repeat cold queries on object storage are measurably faster through the block cache.
**Plans**: TBD
**Research**: Needs `/gsd:research-phase` (DataFusion 56 settings and defaults, aggregate-TopK fusion, ClickBench function gaps)

### Phase 12: Publish and Release 1.0
**Goal**: Claims are public, reproducible and honest, and 1.0 ships with guarantees users can rely on.
**Depends on**: Phase 11
**Requirements**: REL-01, REL-02, REL-03
**Success Criteria** (what must be TRUE):
  1. A published results page shows ClickBench and TPC-H/TPC-DS-derived runs with methodology, losses, memory peaks and correctness hashes, labelled per TPC fair-use rules, and a third party reproduces them with one command.
  2. siltdb's ClickBench submission is accepted after independent reproduction.
  3. siltdb 1.0 is released under Apache-2.0 with documented format, configuration and upgrade guarantees.
**Plans**: TBD

## Progress

**Execution Order:**
Phases execute in numeric order: 1 -> 2 -> 3 -> 4 -> 5 -> 6 -> 7 -> 8 -> 9 -> 10 -> 11 -> 12

| Phase | Plans Complete | Status | Completed |
|-------|----------------|--------|-----------|
| 1. Correctness and CI Foundation | 0/TBD | Not started | - |
| 2. Benchmark Methodology | 0/TBD | Not started | - |
| 3. Memory Safety and Resource Governance | 0/TBD | Not started | - |
| 4. Observability | 0/TBD | Not started | - |
| 5. Server Hardening and Security | 0/TBD | Not started | - |
| 6. Storage Core: Commit Protocol and Parts | 0/TBD | Not started | - |
| 7. Ingest and Merges | 0/TBD | Not started | - |
| 8. Skip Indexes, Mutations and Schema Evolution | 0/TBD | Not started | - |
| 9. Object Storage, Backup and Iceberg Interop | 0/TBD | Not started | - |
| 10. Adoption, Compatibility and Packaging | 0/TBD | Not started | - |
| 11. Performance Parity | 0/TBD | Not started | - |
| 12. Publish and Release 1.0 | 0/TBD | Not started | - |
