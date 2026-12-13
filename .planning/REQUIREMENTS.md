# Requirements: siltdb

**Defined:** 2026-12-13
**Core Value:** Fast, correct analytical SQL over open data that a team can trust in production: it never returns a wrong result, and it stays at or ahead of ClickHouse on standard benchmarks.

**Scope decisions (owner, 2026-12-13, after research):**
- v1 is a single-node product. Distributed execution moves to v2.
- Managed tables use native sorted Parquet parts with siltdb's own manifest; Iceberg metadata is published over the same files.
- Beachhead: developers and small data teams querying Parquet/Iceberg from Postgres tools, one self-hosted binary; the owner's own workloads are the design partner. BI teams next, managed service later.
- "Beats ClickHouse" means at or ahead of ClickHouse on ClickBench (hot geometric mean) and on TPC-H-derived SF10/SF100, on dedicated hardware, published with losses and with DuckDB included.
- Everything before this roadmap is `v0.1.0-experimental`.

## v1 Requirements

### Correctness and Testing

- [ ] **CORR-01**: Every pull request runs a sqllogictest suite through the PostgreSQL wire protocol, seeded with DataFusion's `.slt` files and siltdb's own cases, and fails on any mismatch
- [ ] **CORR-02**: Each custom operator and optimizer rule (integer group-by, set anti-join, count distinct, multi-count-distinct rewrite, parallel merge) has a randomized differential test that compares its results with stock DataFusion's across NULL-heavy, skewed, uniform, boundary-value and lying-statistics data, random batch sizes and partition counts, with the seed logged on failure
- [ ] **CORR-03**: TPC-H SF1 and TPC-DS SF1 queries return answers matching reference results in CI
- [ ] **CORR-04**: All 43 ClickBench queries run and their results match a reference engine
- [ ] **CORR-05**: Fuzz targets exist for the wire-protocol message parser, COPY parsing and the SQL rewrite layer, and run on a schedule
- [ ] **CORR-06**: A custom operator re-checks its preconditions at runtime (overflow-checked key ranges, actual vs estimated statistics) and falls back to DataFusion's plan instead of returning a wrong result
- [ ] **CORR-07**: The owner's real queries and data shapes are captured as a regression corpus that runs in CI

### CI and Engineering

- [ ] **CI-01**: CI runs on Linux x86_64, Linux aarch64 and macOS, plus an MSRV build
- [ ] **CI-02**: CI fails on vulnerable or duplicated core dependencies (cargo-deny with DataFusion/Arrow/Parquet multiple-version bans, cargo-audit)
- [ ] **CI-03**: A written DataFusion upgrade policy exists, and a scheduled CI job builds and tests siltdb against DataFusion's main branch
- [ ] **CI-04**: The benchmark harness lives outside the shipped library (not compiled into the server binary), and `server.rs` is split into focused modules

### Benchmark Methodology

- [ ] **BENCH-01**: Benchmarks run on dedicated hardware (a ClickBench-class cloud instance for published numbers, a quiet runner for regression tracking), never on the development machine
- [ ] **BENCH-02**: A benchmark run records hardware, versions, configs, cold and hot timings, memory peak and a result-correctness hash per query, and is rejected when run-to-run spread exceeds 10%
- [ ] **BENCH-03**: Every benchmark comparison includes ClickHouse (tuned and documented) and DuckDB, run on the same machine by one reproducible command
- [ ] **BENCH-04**: Performance regressions are tracked over time: micro-benchmarks per pull request and macro-benchmarks on the dedicated runner
- [ ] **BENCH-05**: Custom operator changes are measured on at least skewed, uniform near-unique, low-cardinality and sorted data before they ship

### Memory and Resource Safety

- [ ] **MEM-01**: Every query runs under a per-query memory cap with a query id, within a server-wide pool; one query cannot starve the others
- [ ] **MEM-02**: Every custom operator either spills to disk or falls back to DataFusion's plan when memory runs short, so queries that fit with stock DataFusion also fit with siltdb
- [ ] **MEM-03**: Under a hard container memory limit, siltdb never gets OOM-killed by the test battery: queries complete or fail with a clean resources-exhausted error, and the pool returns to zero afterwards
- [ ] **MEM-04**: Peak memory of the large sort (full_sort) and high-cardinality aggregation (group_by_high_card) is within 1.5x of ClickHouse's at 50M rows
- [ ] **MEM-05**: Queries are admitted through a queue with configurable concurrency, and statements have a default timeout
- [ ] **MEM-06**: A panic inside a query fails only that query and never corrupts shared state or takes down the server

### Observability

- [ ] **OBS-01**: The server logs structured JSON (via `tracing`) with a query id on every statement-related line, replacing `eprintln!`
- [ ] **OBS-02**: EXPLAIN ANALYZE shows per-operator time, rows, memory and spill, and which siltdb operators replaced DataFusion's
- [ ] **OBS-03**: System tables expose running and recent queries, memory use per query and per pool, and table/part state
- [ ] **OBS-04**: Metrics include process RSS and spill bytes, and traces can be exported via OpenTelemetry

### Security and Server Hardening

- [ ] **SEC-01**: The server refuses to start on a non-loopback address with no users unless anonymous access is explicitly enabled, and requires TLS when users are configured on a non-loopback address
- [ ] **SEC-02**: The server enforces max connections, a startup/authentication timeout, and throttles repeated failed logins
- [ ] **SEC-03**: The metrics endpoint binds to loopback by default, and secrets can come from environment variables or files instead of plaintext config
- [ ] **SEC-04**: External table locations and COPY TO targets are limited to a configured allow-list of paths and buckets
- [ ] **SEC-05**: Administrators can create roles and GRANT/REVOKE table and column privileges, and those privileges are enforced on every statement
- [ ] **SEC-06**: An audit log records who ran which statement and when, with literals redactable
- [ ] **SEC-07**: Hardening tests cover connection floods, slow startup handshakes, oversized messages and malformed COPY streams

### Storage Engine

- [ ] **STOR-01**: A written commit protocol (fsync ordering, crash states, recovery) exists before implementation, and managed-table metadata moves from `catalog.toml` to a versioned `MetaStore` with an on-disk format version
- [ ] **STOR-02**: Managed tables store data as immutable sorted Parquet parts listed in a manifest committed atomically; readers see a consistent snapshot for the whole query
- [ ] **STOR-03**: Killing the process at any point during INSERT, COPY, DELETE, UPDATE or a merge leaves every table readable and consistent on restart, verified by an automated crash-injection test loop
- [ ] **STOR-04**: Small inserts are durable on acknowledgement through a write-ahead log and buffer, and bulk loads commit parts directly
- [ ] **STOR-05**: A client retrying an INSERT with the same idempotency token does not duplicate rows
- [ ] **STOR-06**: Background merges compact small parts within an I/O budget without blocking readers, and never delete files a running query still reads
- [ ] **STOR-07**: Users can declare partitioning and a sort key; queries skip partitions and parts using persisted min/max and bloom-filter indexes
- [ ] **STOR-08**: DELETE and UPDATE write delete vectors instead of rewriting whole tables, and tables can be declared with a primary key for upserts
- [ ] **STOR-09**: Users can add, drop and rename columns without rewriting data
- [ ] **STOR-10**: Users can back up a table or database to object storage and restore it
- [ ] **STOR-11**: A newer siltdb opens data directories written by every earlier v1 release, verified by golden-directory tests
- [ ] **STOR-12**: Managed tables can live on object storage (S3-compatible, GCS, Azure) as well as local disk

### Iceberg Interop

- [ ] **ICE-01**: siltdb publishes Iceberg metadata for managed tables (manifests, snapshots, v3 deletion vectors) so Trino, Spark and DuckDB can read them without copying data
- [ ] **ICE-02**: Published Iceberg snapshots can be registered in an Iceberg REST catalog
- [ ] **ICE-03**: siltdb reads Iceberg tables from AWS Glue and S3 Tables catalogs in addition to REST catalogs

### Adoption and Compatibility

- [ ] **COMPAT-01**: A CI matrix runs real drivers (psql, psycopg, asyncpg, JDBC, pgx, node-postgres, Npgsql) against the server, including the catalog queries each driver issues on connect
- [ ] **COMPAT-02**: Grafana, Superset, Metabase and DBeaver can connect, browse schemas and run queries, verified by recorded introspection traces replayed in CI
- [ ] **COMPAT-03**: Unsupported PostgreSQL features return an honest SQLSTATE error instead of silently empty results, and a published compatibility matrix lists what works
- [ ] **COMPAT-04**: A dbt adapter lets dbt models build siltdb managed tables and views
- [ ] **COMPAT-05**: An HTTP interface accepts SQL and returns results as JSON, CSV or Arrow

### Packaging and Docs

- [ ] **PKG-01**: Each release ships signed binaries for Linux (x86_64, aarch64) and macOS, a multi-arch non-root container image and a Helm chart
- [ ] **PKG-02**: A new user goes from install to querying their own Parquet files in under a minute by following the quick start
- [ ] **PKG-03**: Documentation covers configuration, security setup, storage, backup/restore, upgrades, the compatibility matrix and troubleshooting

### Performance

- [ ] **PERF-01**: siltdb runs on the latest DataFusion major, and its tuning settings (filter pushdown, partial-aggregation skipping, partitions per physical core) are chosen by measurement
- [ ] **PERF-02**: siltdb is at or ahead of ClickHouse on ClickBench hot geometric mean on the reference instance, over partitioned Parquet and over managed tables
- [ ] **PERF-03**: siltdb is at or ahead of ClickHouse on TPC-H-derived SF10 and SF100 total time on the same hardware
- [ ] **PERF-04**: High-cardinality GROUP BY and COUNT(DISTINCT) run at or faster than ClickHouse on the in-house star schema with bounded, spillable memory
- [ ] **PERF-05**: With 50 to 200 concurrent Postgres clients, siltdb sustains a published queries-per-second rate and p99 latency
- [ ] **PERF-06**: Cold queries on object storage are benchmarked and the block cache measurably reduces repeat-query latency

### Release

- [ ] **REL-01**: Results for ClickBench and TPC-H/TPC-DS-derived runs are published with methodology, losses, memory peaks, correctness hashes and a one-command reproduction, labelled per TPC fair-use rules
- [ ] **REL-02**: siltdb is submitted to ClickBench after independent reproduction
- [ ] **REL-03**: siltdb 1.0 is released under Apache-2.0 with documented format, configuration and upgrade guarantees

## v2 Requirements

Deferred. Tracked, not in the current roadmap.

### Distributed Execution

- **DIST-01**: A time-boxed spike runs the benchmark suite on 3-4 workers with datafusion-distributed and the custom operators, and decides go/no-go
- **DIST-02**: Queries run across multiple stateless workers over shared object storage, with results identical to single-node
- **DIST-03**: Custom operators serialize (PhysicalExtensionCodec) and run as partial/final stages
- **DIST-04**: A worker failure retries the query; cancellation and timeouts propagate to workers
- **DIST-05**: Cluster metadata uses object-store CAS or embedded Raft (decided by spike), never hand-rolled consensus
- **DIST-06**: Inter-node traffic uses mTLS

### Ingest

- **ING-01**: Streaming ingest from Kafka with exactly-once delivery
- **ING-02**: Change data capture from PostgreSQL and MySQL
- **ING-03**: TTL row expiry

### Interfaces and Security

- **IFACE-01**: Arrow Flight SQL / ADBC endpoint
- **SECV2-01**: OIDC/LDAP authentication
- **SECV2-02**: Row-level policies and column masking
- **SECV2-03**: Workload groups / resource groups per user

### Storage

- **STORV2-01**: Incremental materialized views
- **STORV2-02**: Tiered storage (hot local, cold object storage)
- **STORV2-03**: Direct writes into externally owned Iceberg tables

### Product

- **PROD-01**: Managed / BYOC service

## Out of Scope

| Feature | Reason |
|---------|--------|
| Distributed execution in v1 | Owner decision 2026-12-13: first users don't need it; it multiplies correctness and memory risk; moved to v2 |
| Multi-statement OLTP transactions | Analytical workload; snapshot-consistent single statements are enough |
| PostgreSQL extension compatibility | Not achievable outside PostgreSQL itself; compatibility is at the wire and catalog level |
| ClickHouse SQL dialect or native protocol | Postgres wire is the front door; a second dialect doubles the compatibility surface |
| A bespoke columnar file format | Parquet keeps data readable by other engines, which is the product's promise |
| Forking DataFusion | Extension points only, so upgrades stay possible |
| Hand-written consensus | Use object-store CAS or a maintained Raft crate when clusters arrive (v2) |
| Application-level encryption at rest | Rely on disk/object-store encryption |
| Writing Iceberg via iceberg-datafusion now | It pins an older DataFusion/Arrow; Iceberg metadata is published from siltdb's own parts instead |
| Claiming benchmark wins from the development machine | Results there are dominated by other workloads (2026-12-13 run discarded) |

## Traceability

Which phases cover which requirements. Updated during roadmap creation.

| Requirement | Phase | Status |
|-------------|-------|--------|
| CORR-01 | Phase 1 | Pending |
| CORR-02 | Phase 1 | Pending |
| CORR-03 | Phase 1 | Pending |
| CORR-05 | Phase 1 | Pending |
| CORR-07 | Phase 1 | Pending |
| CI-01 | Phase 1 | Pending |
| CI-02 | Phase 1 | Pending |
| CI-03 | Phase 1 | Pending |
| CI-04 | Phase 1 | Pending |
| BENCH-01 | Phase 2 | Pending |
| BENCH-02 | Phase 2 | Pending |
| BENCH-03 | Phase 2 | Pending |
| BENCH-04 | Phase 2 | Pending |
| BENCH-05 | Phase 2 | Pending |
| CORR-04 | Phase 2 | Pending |
| MEM-01 | Phase 3 | Pending |
| MEM-02 | Phase 3 | Pending |
| MEM-03 | Phase 3 | Pending |
| MEM-04 | Phase 3 | Pending |
| MEM-05 | Phase 3 | Pending |
| MEM-06 | Phase 3 | Pending |
| CORR-06 | Phase 3 | Pending |
| OBS-01 | Phase 4 | Pending |
| OBS-02 | Phase 4 | Pending |
| OBS-03 | Phase 4 | Pending |
| OBS-04 | Phase 4 | Pending |
| SEC-01 | Phase 5 | Pending |
| SEC-02 | Phase 5 | Pending |
| SEC-03 | Phase 5 | Pending |
| SEC-04 | Phase 5 | Pending |
| SEC-05 | Phase 5 | Pending |
| SEC-06 | Phase 5 | Pending |
| SEC-07 | Phase 5 | Pending |
| STOR-01 | Phase 6 | Pending |
| STOR-02 | Phase 6 | Pending |
| STOR-03 | Phase 6 | Pending |
| STOR-11 | Phase 6 | Pending |
| STOR-04 | Phase 7 | Pending |
| STOR-05 | Phase 7 | Pending |
| STOR-06 | Phase 7 | Pending |
| STOR-07 | Phase 8 | Pending |
| STOR-08 | Phase 8 | Pending |
| STOR-09 | Phase 8 | Pending |
| STOR-10 | Phase 9 | Pending |
| STOR-12 | Phase 9 | Pending |
| ICE-01 | Phase 9 | Pending |
| ICE-02 | Phase 9 | Pending |
| ICE-03 | Phase 9 | Pending |
| COMPAT-01 | Phase 10 | Pending |
| COMPAT-02 | Phase 10 | Pending |
| COMPAT-03 | Phase 10 | Pending |
| COMPAT-04 | Phase 10 | Pending |
| COMPAT-05 | Phase 10 | Pending |
| PKG-01 | Phase 10 | Pending |
| PKG-02 | Phase 10 | Pending |
| PKG-03 | Phase 10 | Pending |
| PERF-01 | Phase 11 | Pending |
| PERF-02 | Phase 11 | Pending |
| PERF-03 | Phase 11 | Pending |
| PERF-04 | Phase 11 | Pending |
| PERF-05 | Phase 11 | Pending |
| PERF-06 | Phase 11 | Pending |
| REL-01 | Phase 12 | Pending |
| REL-02 | Phase 12 | Pending |
| REL-03 | Phase 12 | Pending |

**Coverage:**
- v1 requirements: 65 total
- Mapped to phases: 65
- Unmapped: 0

---
*Requirements defined: 2026-12-13*
*Last updated: 2026-12-13 after roadmap creation (traceability filled)*
