# Feature Research

**Domain:** Production analytical (OLAP) SQL database (ClickHouse / Oxla / StarRocks / Databend / DuckDB-MotherDuck class)
**Researched:** 2026-12-13
**Confidence:** MEDIUM. The feature taxonomy is well established (HIGH). Competitor 2026 specifics came from WebSearch snippets plus official changelog pages. Several claims are flagged below as unverified.

siltdb baseline (from PROJECT.md / CONCERNS.md): DataFusion 56 SQL, Postgres wire (simple and extended, COPY, SCRAM, TLS), Parquet and Iceberg reads, managed local tables (INSERT/COPY/UPDATE/DELETE/compaction, generations, no WAL), per-user read_only only, Prometheus basics, single node. A big share of the SQL surface comes free from DataFusion; the work is in storage, ingest, security, ops and distribution.

## Feature Landscape

### Table Stakes (Users Expect These)

Missing these means a production team will not adopt, regardless of speed.

| Feature | Why Expected | Complexity | Notes |
|---------|--------------|------------|-------|
| Window functions, CTEs (incl. recursive), set ops, subqueries, ROLLUP/CUBE/GROUPING SETS | Every BI-generated query uses them | LOW | DataFusion provides most. Work is conformance: sqllogictest, TPC-DS (99 queries) pass is the gate. |
| Core type system: decimals, timestamps with tz, intervals, dates, arrays, structs, maps | Needed for any real schema | MED | DataFusion/Arrow types. The pg wire type mapping (`src/server/types.rs`) is the weak link for nested types. |
| JSON / semi-structured (JSON extraction functions, path queries) | Event and log data is JSON | MED | DataFusion has JSON functions via extension crates. A native VARIANT-style type with shredding is the 2026 direction (DuckDB 1.5 reports large JSON speedups, secondary source). Start with JSON functions plus JSON-as-string. |
| Approximate and statistical aggregates: approx_distinct (HLL), approx_percentile, percentile_cont, median, stddev, corr | Standard in all peers | LOW | Mostly in DataFusion. Add approx_topk if cheap. |
| Time-series basics: date_trunc, date_bin, time_bucket-style, generate_series, interval arithmetic, timezone handling | Dashboards and observability workloads | LOW-MED | Check pg-compatible behaviour. ASOF join and gap fill are differentiators (below). |
| Scalar UDFs (at minimum SQL macros / Rust-compiled) | Users expect to extend | MED | SQL-defined functions first (low). Sandboxed WASM or Python UDFs are a later differentiator. |
| EXPLAIN and EXPLAIN ANALYZE with per-operator rows, time, memory, spill | Required to tune and to trust a new engine | MED | DataFusion has base support. Custom operators must report metrics. Needs to be readable over pg wire. |
| Durable INSERT / multi-row INSERT / COPY FROM (CSV, Parquet, JSON) / INSERT SELECT / CTAS | Baseline ingest | LOW (exists) | Exists. Need atomicity and crash safety (WAL or part-commit protocol) to be called production. |
| Atomic, crash-safe writes (a statement either fully applies or does not) | "Never a wrong result" core value | HIGH | Today: generation swap, no WAL, no crash-injection tests. This is the foundation for everything in storage. |
| Sorted immutable parts + background merges (MergeTree-style) with sort key | This is how ClickHouse, StarRocks, Doris and Databend get write throughput and scan speed | HIGH | Depends on atomic commit metadata (manifest/catalog log). Replaces whole-generation rewrite. |
| Partitioning (by time / expression) with partition pruning and partition drop | Retention, cheap deletes, pruning | MED | Needs part metadata with min/max per partition. Hive-style detection already exists for reads. |
| Zone maps / min-max per row-group plus Bloom filters (Parquet-native) | Baseline data skipping, nearly free with Parquet | LOW-MED | Parquet page index and bloom filters supported by DataFusion. Persist stats in manifest. |
| TTL / retention (drop or delete by time) | Logs, events, compliance | MED | Easiest as partition drop; row-level TTL needs merge-time rewrite. Depends on partitioning and merges. |
| Compression codecs (ZSTD, LZ4, dictionary, delta) | Storage cost | LOW | Parquet encodings plus ZSTD level choice. Per-column codec config is optional. |
| Efficient UPDATE / DELETE (not whole-table rewrite) | ClickHouse shipped lightweight UPDATE (patch parts) in 25.7; StarRocks and Doris have primary-key tables | HIGH | Options: delete vectors (Iceberg v3 DVs already read), patch parts. Depends on part model. |
| Upsert / dedup on primary key | CDC and idempotent ingest need it | HIGH | Table model with PK (StarRocks Primary Key, Doris Unique, ClickHouse ReplacingMergeTree). Depends on merges plus delete vectors. Decide semantics early (merge-on-read vs merge-on-write). |
| Statement-level ACID, snapshot isolation for reads (reads never see partial writes) | Correctness | MED-HIGH | Snapshot per query on an immutable manifest version. Multi-statement transactions are not table stakes for OLAP (see anti-features). |
| Roles, GRANT/REVOKE (database, table, column level), SHOW GRANTS | Every enterprise evaluation asks | MED | Today only a read_only flag. Needs a persisted catalog of principals. Enforce at plan time, including views. |
| Auth hardening: refuse-open-by-default, connection limits, startup timeout, auth throttling, TLS default when remote | Production-safe | LOW-MED | Directly from CONCERNS.md; cheap, high value. |
| Encryption in transit (TLS) and at rest (via object-store SSE / disk encryption) | Compliance checkbox | LOW (in transit exists) | At rest: delegate to object-store SSE-KMS and volume encryption. App-level encryption is an anti-feature for v1. |
| Audit log (who ran what, when, result) as a queryable/structured sink | Compliance | LOW-MED | Needs structured logging (replace eprintln!). Redact literals option. |
| System tables / information_schema / pg_catalog: queries, query_log, parts, merges, metrics, settings, users, grants | ClickHouse system.* is a major reason ops teams like it | MED | running_queries()/query_history() exist; expand to parts, merges, memory, cache. |
| Structured logging, tracing, richer Prometheus metrics | Operability | LOW-MED | Replace eprintln!; add tracing crate. OpenTelemetry export optional. |
| Resource governance: per-query memory limit, query timeout default, max concurrent queries, per-user quotas, admission queue | Prevents one query killing the node (CONCERNS: single shared pool) | MED-HIGH | Needs spilling in every operator or runtime fallback first. Per-user/session memory sub-pools plus queue. |
| Spill to disk in all operators (sort, agg, join, distinct, custom ops) | Bounded memory = production-safe | HIGH | Already a v1 Active item. Custom operators need runtime fallback or spill. |
| Backup / restore (snapshot of manifest + parts; restore to point) | Ops baseline; ClickHouse has BACKUP/RESTORE | MED | Cheap if parts are immutable and on object storage: manifest snapshot plus copy/clone. Depends on manifest design. |
| Online schema evolution (ADD/DROP/RENAME column, type widen) without rewriting data | Daily operational need | MED | Field-id mapping already built for Iceberg; adopt for managed tables. ClickHouse 25.x and StarRocks 4.0 (fast schema evolution for MVs) have this. |
| Rolling upgrades and versioned on-disk format with migration | Production bar | MED-HIGH | Format version stamp plus compatibility tests from day one. Cheap now, painful later. |
| Postgres wire compatibility (broad: psql, JDBC pgjdbc, psycopg, Go pgx, node-pg) | Front-door decision; existing | MED (ongoing) | Add client matrix CI (tests/pg_clients exists). Prepared statements, binary formats, COPY BINARY gaps. |
| HTTP interface (query over HTTP, JSON/CSV/Arrow output, bulk insert) | ClickHouse users, serverless clients, Grafana, scripts | MED | Axum on top of the existing engine; auth reuse. Needed for ingest too (streaming insert). |
| Official Docker image, Helm chart, release binaries, package repos | "Easy to adopt" | LOW-MED | Release pipeline, SBOM, cargo audit. |
| BI tool compatibility: Grafana, Superset, Metabase, Tableau, Power BI, DBeaver | Adoption path for analytics | MED | Mostly via pg wire: fix pg_catalog gaps per tool. Grafana Postgres datasource and Superset SQLAlchemy postgres dialect work first; Metabase has a Postgres driver; Tableau and Power BI via PG connectors. Maintain a tested compatibility matrix. |
| dbt adapter | Data-team adoption (all peers ship one) | LOW-MED | dbt-postgres may mostly work; a thin dbt-siltdb adapter overrides incremental / materialization SQL. Needs MERGE or INSERT-overwrite semantics. |
| Materialized views (incremental, insert-triggered) | ClickHouse MV is its signature pre-aggregation tool; StarRocks and Databend have them too | HIGH | Depends on parts + atomic multi-target commit. A simpler "refresh on schedule" MV is MED. |
| Kafka ingestion (consumer, exactly-once-ish) | Streaming is the primary use case for ClickHouse; ClickHouse Cloud added exactly-once Kafka in ClickPipes (July 2026 changelog) | HIGH | Depends on idempotent/atomic writes and offsets stored transactionally. Can be an external connector first (see below). |
| Distributed query execution (scatter-gather over shards/partitions of data) | v1 decision by user | HIGH | See distributed section. |
| Replication / HA for data and catalog | Production expectation of any multi-node product | HIGH | Easiest if data lives on object storage (shared-data): durability delegated to S3, catalog via Raft or an external store. |

### Differentiators (Competitive Advantage)

Align with core value: fast, correct, open data, easy adoption.

| Feature | Value Proposition | Complexity | Notes |
|---------|-------------------|------------|-------|
| Beat ClickHouse on ClickBench / TPC-H / TPC-DS, published reproducibly | The stated product thesis | HIGH | Benchmark harness on quiet hardware, statistics-gated custom operators, per-shape A/B. ClickBench needs ClickHouse-style functions (regexp, URL functions, string heavy). |
| Open-format storage: managed tables are readable as Iceberg/Parquet by any engine | Anti lock-in; Oxla (now Redpanda SQL) is described as Iceberg-native with separated compute and storage (third-party wiki, unverified against primary source); DuckDB pushes DuckLake 1.0 (April 2026) | HIGH | Writing Iceberg (manifests, snapshots, commit via REST catalog) as the native table format would merge "own storage" with "open format". Databend added Iceberg write support in Jan 2026 (daily.dev summary). Decision needed; see Key Decision below. |
| Postgres wire plus real analytic speed | Drop-in for every Postgres driver and BI tool; ClickHouse's native protocol needs special drivers | MED (exists) | Differentiate by being a correct Postgres-protocol citizen: pg_catalog, information_schema, COPY BINARY, prepared statements. Redpanda SQL also targets Postgres dialect and wire, so this is not unique vs Oxla. |
| Arrow Flight SQL server (+ ADBC) | Zero-copy bulk reads for Python/Polars/pandas; high-throughput exports | MED | DataFusion/Arrow ecosystem has Flight SQL crates. Defer behind pg wire and HTTP. Whether ClickHouse ships it in 2026 was NOT verified; do not claim a gap. |
| Correctness story: differential fuzzing vs stock DataFusion, TPC answer checks, crash tests, published | "Never returns a wrong result" is rare marketing among OLAP engines | MED | Already in Active list. Cheap relative to its value if done early. |
| Zero-ETL ingestion connectors: Postgres CDC, MySQL CDC, Kafka | ClickHouse bought PeerDB and ships Postgres CDC via ClickPipes (GA May 2025) and a managed Postgres product (Jan 2026); this is now their growth wedge | HIGH | Depends on upsert/PK tables plus atomic batch commit. Minimum viable: logical-replication consumer for Postgres into PK tables. MySQL later. Consider integrating Debezium/Kafka instead of building native. |
| Separation of storage and compute with elastic stateless compute nodes | StarRocks shared-data, Databend, Snowflake, MotherDuck all do it | HIGH | Natural fit for siltdb's object-store plus block cache design. Needs manifest/catalog service plus cache-aware scheduling. Compute-node scaling requires distributed execution first. |
| Skip indexes beyond zone maps: bloom, set, token/n-gram, inverted (full-text), vector (ANN) | ClickHouse data-skipping indexes; StarRocks 4.0 added full-text inverted indexes on PK tables | MED each | Bloom/ngram first. Vector index only if AI workloads are a target; defer. |
| Projections / sorted copies chosen automatically by the optimizer | ClickHouse projections; large wins on mixed query shapes | HIGH | Depends on parts and MV machinery. Defer post-v1. |
| Tiered storage (hot local NVMe, cold object store) with cache-aware reads | Cost; the existing block cache is a head start | MED | Falls out of "parts on object store + local cache"; formal TTL-move policies are LOW-MED on top. |
| Workload management: resource groups, priorities, per-tenant quotas | StarRocks resource groups; Snowflake warehouses; multi-tenant analytics | MED-HIGH | Builds on admission control. Ship basic queue first, groups later. |
| Time-series extras: ASOF JOIN, gap-fill (interpolate), time_bucket, downsampling MVs | Strong fit for observability users migrating from ClickHouse/Timescale | MED | ASOF join as custom operator is moderate; DataFusion has no native ASOF join (verify at time of building). |
| Single-binary embedded-like easy start (`siltdb run` with local data dir, sample data, web console) | DuckDB-level onboarding with a server | LOW-MED | Cheap adoption lever; a small web SQL console is optional (HTTP interface needed first). |
| SSO (OIDC/JWT) and LDAP auth | Enterprise buyers; ClickHouse and StarRocks support LDAP/Kerberos | MED | OIDC/JWT tokens via pg password field are workable. Later, after RBAC. |
| Row-level security policies and column masking | Governance; ClickHouse has row policies | MED-HIGH | Plan-rewrite at analyzer level. Depends on RBAC. v1.x. |
| Query result cache / semantic cache | Dashboard refresh patterns | MED | ClickHouse has a query cache. Invalidate via manifest version; modest win. v1.x. |
| Managed cloud service | MotherDuck, ClickHouse Cloud, Snowflake business model | VERY HIGH | Product decision, not a v1 feature. Design for it (multi-tenancy hooks, metering) but do not build. |
| Table branching / tags / time travel | Databend reported table branching and tags (Jan 2026); Iceberg snapshots | MED | Time travel falls out of immutable manifests (cheap); branching is optional. |

### Anti-Features (Commonly Requested, Often Problematic)

| Feature | Why Requested | Why Problematic | Alternative |
|---------|---------------|-----------------|-------------|
| Full OLTP: multi-statement interactive transactions, row locks, serializable isolation | Postgres wire invites it; users assume Postgres semantics | Contradicts columnar, immutable-part design; huge correctness surface. ClickHouse's own transaction support is experimental and limited (no 2026 evidence found of a change; not verified). | Atomic single-statement writes, snapshot reads, atomic multi-part commits; document clearly. Offer INSERT-overwrite and atomic partition swap. |
| Postgres extension compatibility (PostGIS, pgvector, arbitrary extensions) | "It speaks Postgres" | Redpanda SQL itself states it cannot run extensions. Impossible without being Postgres. | Document the pg-wire subset; add native equivalents (spatial, vector) only on demand. |
| Native binary protocol of ClickHouse / ClickHouse SQL dialect compatibility | Easy migration pitch | Chasing a moving dialect (hundreds of functions, engines, settings) dilutes focus; ClickBench needs only a subset of functions. | Implement the functions ClickBench and common migration queries need; publish a migration guide. |
| Own custom columnar file format | Maximum speed, full control | Breaks the open-formats decision, kills interop, doubles the maintenance (readers, tools, Iceberg compatibility). | Use Parquet with tuned encodings, page indexes, bloom filters; keep Parquet-compatible parts. |
| Forking DataFusion | Fast custom changes | Already out of scope; upgrade burden. | Extension points; upstream patches. |
| Application-level encryption at rest, own KMS | Compliance requests | Heavy, error-prone, redundant with SSE-KMS / volume encryption. | Rely on object-store SSE and disk encryption; document. |
| Building a managed cloud service in v1 | Revenue path | Entire second product (control plane, billing, multi-tenancy, support). | Ship Helm/Docker and a Kubernetes operator-lite; design APIs so a managed layer can sit on top later. |
| Auto-everything real-time streaming engine (continuous queries, stream joins) | ClickHouse 26.6 added continuous queries over MergeTree (changelog snippet) | A second execution model. | Incremental MVs and Kafka ingest cover most needs; revisit post-v1. |
| Own ML/AI functions, built-in LLM calls, vector DB features | Fashionable | Off-thesis; distracts from beat-ClickHouse goal. | UDF extensibility; vector index as a later opt-in. |
| Unsandboxed arbitrary-path external tables for non-admin users | Convenience | Path-traversal / data exfiltration (CONCERNS.md) | Restrict to admin or allow-listed roots and URIs; gate on GRANT. |
| Hand-rolled distributed consensus from scratch | Control | Years of bug surface. | Use a proven Raft library, or delegate metadata to object storage with conditional writes / an external catalog (Iceberg REST, Postgres). |

## Feature Dependencies

```
Atomic commit protocol (manifest log / WAL)
    ├──requires──> versioned on-disk format
    ├──enables──> sorted parts + background merges
    │                 ├──enables──> partitioning ──enables──> TTL, partition drop/swap
    │                 ├──enables──> skip indexes (bloom/ngram) + persisted zone maps
    │                 ├──enables──> efficient UPDATE/DELETE (delete vectors / patch parts)
    │                 │                 └──enables──> PK upsert / dedup ──enables──> CDC ingest
    │                 └──enables──> materialized views ──enables──> projections (later)
    ├──enables──> backup/restore, time travel, snapshot isolation
    └──enables──> replication / shared-data distributed storage

Spill in all operators (or runtime fallback)
    └──enables──> admission control ──enables──> workload groups / quotas

RBAC (principals catalog)
    ├──enables──> GRANT / column privileges ──enables──> row policies, masking
    ├──enables──> audit log (needs structured logging)
    └──requires──> external-table path sandboxing

HTTP interface ──enables──> streaming insert, Grafana/JSON clients, Flight SQL later
Kafka / CDC connectors ──require──> idempotent atomic batch commit + PK tables
Distributed execution ──requires──> shared catalog/manifest + node membership
    ├──enables──> elastic compute (stateless workers + cache)
    └──requires (for HA)──> replicated catalog or object-store-resident catalog

Iceberg-as-native-format (decision) ──conflicts──> bespoke part/manifest format (pick one)
Custom operators ──conflict──> distributed exchange unless they have partial/final forms
```

### Dependency Notes

- **Atomic commit protocol is the keystone.** Parts, merges, upserts, MVs, backup, replication and distribution all need a versioned manifest with atomic publish. Decide it before anything else in storage.
- **Iceberg vs bespoke manifest:** choosing Iceberg as the managed-table commit protocol gives open-format interop, reuses existing Iceberg read code, and fits the "open data" thesis, but constrains update/upsert design (delete vectors from v3 are already read). A bespoke manifest is faster to build but forfeits interop. This is the largest open decision for requirements.
- **Custom operators vs distribution:** integer group-by, anti-join and distinct-count need partial/final (two-phase) variants to run across nodes. Plan this when scoping distributed work.
- **Spill precedes admission control:** limits are only meaningful if operators degrade rather than fail.
- **RBAC precedes row policies, audit and SSO.**
- **CDC precedes nothing but requires upsert**; do not start CDC before PK tables exist.

## MVP Definition

### Launch With (v1)

- [ ] Atomic, crash-safe write path with versioned manifest and on-disk format version (foundation; test with kill -9 injection)
- [ ] Sorted parts, background merges, partitioning, persisted zone maps / bloom skip indexes
- [ ] Efficient DELETE/UPDATE and primary-key upsert (delete vectors), idempotent INSERT
- [ ] Spill or runtime fallback in every operator; per-query and per-user memory limits; admission queue; default timeouts
- [ ] Hardened server: connection limits, no-open-by-default, TLS default, auth throttling, structured logs
- [ ] RBAC with GRANT/REVOKE to column level; audit log; system tables (parts, merges, queries, grants, settings); EXPLAIN ANALYZE with metrics
- [ ] Backup/restore, online ADD/DROP/RENAME column, versioned upgrades
- [ ] HTTP interface; Postgres wire client and BI matrix (Grafana, Superset, Metabase, DBeaver tested; Tableau/Power BI best-effort); dbt adapter; Docker + Helm + release binaries
- [ ] SQL conformance: sqllogictest, TPC-H, TPC-DS, ClickBench answers pass; JSON functions, approx aggregates, window/CTE all verified
- [ ] Distributed: shared-data model (storage on object store, stateless workers), distributed scatter-gather with two-phase aggregation, replicated/object-resident catalog, node failure tolerance for queries
- [ ] Published, reproducible benchmark results vs ClickHouse

### Add After Validation (v1.x)

- [ ] Kafka consumer ingest (start as a separate connector process using the HTTP/COPY path) - trigger: first streaming users
- [ ] Postgres logical-replication CDC into PK tables - trigger: demand from Postgres-centric teams
- [ ] Incremental materialized views, TTL row deletion, tiered storage policies
- [ ] Arrow Flight SQL / ADBC, OIDC/JWT/LDAP SSO, row policies and masking
- [ ] ASOF join, gap fill, ngram/inverted skip indexes, query result cache, resource groups

### Future Consideration (v2+)

- [ ] Projections with automatic selection; vector indexes; MySQL CDC; WASM/Python UDFs
- [ ] Managed cloud service, multi-tenancy metering
- [ ] Table branching; continuous queries

## Feature Prioritization Matrix

| Feature | User Value | Implementation Cost | Priority |
|---------|------------|---------------------|----------|
| Atomic commit manifest + format versioning | HIGH | HIGH | P1 |
| Sorted parts + merges + partitioning | HIGH | HIGH | P1 |
| Spill/fallback everywhere + admission control | HIGH | HIGH | P1 |
| Server hardening | HIGH | LOW | P1 |
| RBAC + audit + system tables | HIGH | MED | P1 |
| EXPLAIN ANALYZE | HIGH | MED | P1 |
| Efficient UPDATE/DELETE + PK upsert | HIGH | HIGH | P1 |
| Backup/restore, schema evolution | HIGH | MED | P1 |
| HTTP interface | HIGH | MED | P1 |
| BI matrix + dbt adapter + packaging | HIGH | MED | P1 |
| Distributed execution (shared-data) | HIGH | HIGH | P1 (user decision) |
| ClickBench/TPC conformance + benchmarks | HIGH | HIGH | P1 |
| Skip indexes (bloom) | MED | LOW-MED | P1 |
| Incremental MVs | HIGH | HIGH | P2 |
| Kafka ingest | HIGH | HIGH | P2 |
| Postgres CDC | HIGH | HIGH | P2 |
| TTL / tiered storage | MED | MED | P2 |
| Flight SQL | MED | MED | P2 |
| SSO (OIDC/LDAP) | MED | MED | P2 |
| Row policies / masking | MED | MED-HIGH | P2 |
| Resource groups | MED | MED-HIGH | P2 |
| ASOF join / gap fill | MED | MED | P3 |
| Projections, vector index, WASM UDF | LOW-MED | HIGH | P3 |
| Managed cloud | HIGH (business) | VERY HIGH | P3 |

## Competitor Feature Analysis

Confidence notes: HIGH = official docs/changelog seen via search; MED = vendor blog/snippet; LOW = third-party only or from training knowledge.

| Feature | ClickHouse | Oxla (Redpanda SQL) | StarRocks | Databend | DuckDB / MotherDuck | siltdb v1 approach |
|---------|------------|---------------------|-----------|----------|---------------------|--------------------|
| Storage engine | MergeTree family, parts, merges, projections, skip indexes (HIGH, long-standing) | C++ engine, separated compute and storage, Iceberg-native (LOW: third-party wiki) | Shared-nothing and shared-data; Primary Key tables; 4.0 released Oct 2025, 4.1 current (HIGH) | Own FUSE table format on object storage; Iceberg write added Jan 2026 (MED, daily.dev) | DuckDB file; DuckLake 1.0 (Apr 13, 2026) SQL-catalog lakehouse format (MED) | Parts + manifest on Parquet, open-format-compatible |
| Updates | Lightweight SQL UPDATE via patch parts since 25.7; patch format v2 in later release (MED, changelog) | Not found | PK tables with delete vectors, UPSERT/DELETE ordering (HIGH) | Not verified | Not primary focus; DuckLake stores small updates in catalog (MED) | Delete vectors + PK upsert |
| Postgres wire | Not a core interface (ClickHouse has its own managed Postgres product, Jan 2026, MED) | Yes, core; no PG extensions (MED, Redpanda page) | MySQL protocol | MySQL, HTTP, ClickHouse-compatible handlers (LOW) | Postgres-flavoured SQL; MotherDuck exposes its own protocol (LOW) | Core front door |
| CDC / streaming | ClickPipes: Kafka incl. exactly-once (Jul 2026), Postgres CDC GA May 2025 via PeerDB (MED/HIGH) | Redpanda streaming integration implied (LOW) | Routine Load (Kafka), Flink/Debezium connectors (LOW) | Stage/COPY, Kafka via connectors (LOW) | Extensions, MotherDuck Tower acquisition (MED) | Defer; connector-based |
| Distribution | Sharding + replication, Keeper; SharedMergeTree in Cloud | Distributed (no cluster details disclosed) | FE/BE or FE/CN shared-data | Meta service + stateless query nodes | Single node (MotherDuck: hybrid, managed) | Shared-data + stateless workers |
| Security | RBAC, row policies, LDAP/Kerberos/SSO, audit, encryption (HIGH, long-standing) | Unknown | RBAC, LDAP, resource groups (LOW) | RBAC, masking policies (LOW) | MotherDuck org/user model (LOW) | RBAC first, row policies later |
| Notable 2026 | 26.6 continuous queries over MergeTree; managed Postgres (MED) | Acquired by Redpanda (Oct 2025), GA claimed May 2026 (LOW) | 4.1 latest | Table branching, tags, spatial join, Paimon reads (MED) | DuckDB 2.0 LTS reported late 2026; Amazon agreed to acquire DuckLabs Aug 26, 2026 (MED, sources disagree on 2.0 dates) | Beat on benchmarks + correctness |

Not verified (flag for later research): ClickHouse Arrow Flight SQL status, ClickHouse transaction status in 2026, Databend workload management and stored procedures, Oxla's current feature list from a primary source, Doris specifics (only a 4.1.3 release page seen).

## Sources

- https://clickhouse.com/docs/resources/changelogs/oss/2026 (ClickHouse OSS changelog, 2026; 26.6 content via search snippet) - MED
- https://clickhouse.com/blog/postgres-cdc-year-in-review-2025, https://clickhouse.com/blog/postgres-managed-by-clickhouse, https://clickhouse.com/blog/clickpipes-postgres-to-postgres - MED
- https://clickhouse.com/docs/resources/changelogs/cloud/2026.md (Kafka exactly-once, via snippet) - MED
- https://docs.starrocks.io/releasenotes/release-4.0/ and https://docs.starrocks.io/releasenotes/release-4.1/ - MED/HIGH
- https://www.databend.com/blog/category-product/monthly-jan2026 and https://daily.dev/posts/databend-monthly-report-january-2026-table-branching-tags-spatial-indexes-chhbxcsw9 - MED
- https://ducklake.select/2026/04/13/ducklake-10/ and https://www.duckdb.org/history and https://motherduck.com/docs/about-motherduck/release-notes/ - MED
- https://redpanda.com/blog/oxla-what-is-oxla-and-why-you-should-care and https://sysdesign-wiki.pages.dev/systems/oxla/ (third-party; LOW) and https://www.cs.cmu.edu/~pavlo/blog/2026/01/2025-databases-retrospective.html - LOW/MED
- Project files: .planning/PROJECT.md, .planning/codebase/CONCERNS.md - HIGH
- General OLAP feature taxonomy from training knowledge - MEDIUM; items marked LOW above rest on it

---
*Feature research for: production OLAP SQL database*
*Researched: 2026-12-13*
