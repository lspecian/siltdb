# Project Research Summary

**Project:** siltdb
**Domain:** Production OLAP SQL database in Rust on Apache DataFusion (Postgres wire front door, open-format storage, benchmark-led against ClickHouse)
**Researched:** 2026-12-13
**Confidence:** MEDIUM (versions and release facts verified on crates.io and official pages; competitor internals, audience sizing and several DataFusion 56 behaviours are inferred or from training knowledge)

Inputs: PROJECT.md, STACK.md, FEATURES.md, ARCHITECTURE.md, PITFALLS.md, plus two extra dimensions, MARKET.md (audience and positioning) and PERFORMANCE.md (performance, testing, benchmarking).

## Executive Summary

siltdb is a single-node, 22k-line DataFusion engine with a Postgres front door, Parquet/Iceberg reads and a basic managed-table writer, tagged v0.1.0-experimental. The v1 bar set by the owner on 2026-12-13 stacks five goals: production-safe, beats ClickHouse, own storage and writes, easy to adopt, and distributed execution. Research agrees on the product shape: keep DataFusion stock and extend it, build one native storage format (sorted immutable Parquet parts plus a versioned manifest committed by CAS), ship one binary with roles so a single node is a cluster of one, and reuse proven pieces (datafusion-distributed, tracing, OpenTelemetry) instead of building a scheduler or consensus protocol.

Research is nearly unanimous on ordering. Correctness evidence comes first (sqllogictest, TPC/ClickBench answer checks, randomized differential testing of every custom operator, CI breadth), together with benchmark methodology on dedicated hardware, because the current 4,302 vs 4,536 ms "win" is inside run-to-run noise. Then memory safety (custom operators cannot spill; the process must never be OOM-killed), then server hardening, then the storage commit protocol, which is the keystone for parts, merges, mutations, backup, replication and distribution. Performance work against ClickBench/TPC-H follows, then distribution, then Iceberg writes and publication. Stay close to stock DataFusion: DataFusion 55 reports itself fastest on partitioned-Parquet ClickBench, so siltdb leads by upgrading often and building only what DataFusion lacks (spill-capable high-cardinality aggregation, memory discipline, a storage engine with skip indexes), not by adding custom operators that tie or lose on uniform keys.

The main risks are scope and credibility. Distributed execution inside v1, on top of a not-yet-built storage engine, is the largest schedule risk, and MARKET.md and PITFALLS.md both recommend sequencing it later (see Open Decisions). A public "beats ClickHouse" claim made before correctness, memory and methodology work is the largest reputation risk: siltdb is about 1.0-1.2x ClickHouse and about 2x slower than DuckDB, so the claim must be narrow, reproducible and earned on ClickBench on dedicated hardware. Mitigation: the phase order below, a hard rule of no public claim without a committed repro script, correctness hashes and a hardware record, and two early time-boxed spikes for the highest-uncertainty items (custom operators under datafusion-distributed, and object-store conditional writes for CAS).

## Open Decisions and Tensions (recorded, not overridden)

The owner's decisions stand as the working scope. The research disagrees in the places below; the roadmapper should carry these as explicit decision points.

| # | Tension | Owner decision (2026-12-13) | Research recommendation | How to carry it in the roadmap |
|---|---------|-----------------------------|-------------------------|--------------------------------|
| 1 | Distributed in v1 | v1 includes distributed execution | MARKET.md: not needed for the beachhead; make it v1.x/v2, after safety, writes and BI compatibility. PITFALLS.md (Pitfalls 4, 17): the "Ballista trap"; start only an adopt-versus-build spike early, build after correctness, memory and storage. ARCHITECTURE.md: feasible via datafusion-distributed; distributed read over external Parquet (its P2) can run in parallel with storage and de-risks the largest unknown | Keep it in v1 scope but late in the order, gated on phases 1-6. Run the spike in the phase 1 timeframe. Define a minimal v1 deliverable (shared-data, read scatter-gather over stateless workers, two-phase aggregation, whole-query retry on worker loss) and defer the rest. Add go/no-go checkpoints after the spike and after phase 6 |
| 2 | "Beats ClickHouse" | v1 includes beating ClickHouse | PITFALLS.md and PERFORMANCE.md: earn it on ClickBench (c6a.4xlarge class) on dedicated hardware, geometric mean plus per-query, cold and hot, correctness hashes, ClickHouse tuned and documented, DuckDB in every table. MARKET.md: siltdb loses a "ClickHouse killer" narrative in any public comparison; the wedge is operability and compatibility with speed "close to ClickHouse, reproducible" | Keep as a v1 acceptance criterion, defined narrowly ("at or ahead of ClickHouse on ClickBench hot geometric mean, instance X, versions Y"), published only in the last phase, with losses published too |
| 3 | Commit protocol and open format | "Own storage and writes" and "open formats" both stated; open-format decision still Pending | STACK.md and ARCHITECTURE.md: native Parquet parts plus siltdb manifest as the write path, Iceberg as an asynchronous projection (iceberg-rust 0.11 pins DF 54 / parquet 58, write path completeness unconfirmed, per-insert Iceberg commits are a weak spot). MARKET.md and FEATURES.md: Iceberg writes are the strongest open-format differentiator | Native parts as commit protocol; decide before phase 4. Parts must be plain Parquet with Iceberg-compatible stats and field ids from day one so the projection is a metadata translation |
| 4 | Metadata store for clusters | Not decided | STACK.md: object-store CAS plus leases, openraft only if needed. ARCHITECTURE.md: `MetaStore` trait, local impl first, embedded Raft for clusters, CAS as a lower tier because small frequent commits are slow. PITFALLS.md: never hand-roll consensus | Build the trait and single-node impl in phase 4; decide CAS vs Raft after a spike. Never write consensus from scratch |
| 5 | Beachhead audience | PROJECT.md: to be decided by market research | MARKET.md: developers and small data teams querying Parquet/Iceberg via Postgres clients, single-node, self-hosted; owner's workloads as design partner; BI teams second; managed last | Adopt as working assumption; validate with 5-10 interviews before roadmap lock |

## Key Findings

### Recommended Stack

Details in STACK.md. The governing constraint is the DataFusion/Arrow version pin: every crate that embeds DataFusion must match siltdb's major (DataFusion 56 / Arrow+Parquet 60.2 / object_store 0.14.2 / tonic 0.14), or the build gets two DataFusions and incompatible trait objects. Enforce with cargo-deny (`multiple-versions` deny on arrow*, datafusion*, parquet).

**Core technologies:**
- datafusion-distributed 6.0.0: distributed physical-plan execution (shuffle/coalesce/broadcast over Arrow Flight). Matches DF 56, leaves pgwire, session and logical rules in place, any node can coordinate. Ballista 56.0.0 is the fallback only if mid-query fault tolerance becomes a hard requirement. Caveats: failed queries restart from scratch; maturity outside Datadog unproven.
- datafusion-proto 56 with a `PhysicalExtensionCodec`: every custom `ExecutionPlan` (IntegerGroupBy, SetAntiJoin, DistinctCount, ParallelMerge, EqualityDelete) must serialize or stay inside one stage. This is the main hidden cost of distribution.
- Native sorted Parquet parts plus manifest via object_store 0.14.2 CAS. Do not depend on iceberg-datafusion 0.11 (DF 54), deltalake 1.1.2 or lance 15 (DF 55 / Arrow 59). Use the `iceberg` core crate for metadata types only, after verifying its write API.
- arrow-flight 60.2 (with `flight-sql`), tonic 0.14, mTLS on all inter-node traffic.
- Observability: `tracing` plus JSON subscriber replaces `eprintln!`; OpenTelemetry 0.33 set pinned together; `prometheus-client` 0.26; datafusion-tracing 56 evaluated.
- Test and release tooling: datafusion-sqllogictest 56 over the real pgwire path, proptest, cargo-fuzz, loom/shuttle, turmoil (not madsim), cargo-nextest, cargo-deny, cargo-audit, cargo-llvm-cov, cargo-dist, cargo-chef, tpchgen, criterion (not divan), insta.
- Defer or avoid: openraft 0.10.x (just left alpha), foundationdb/tikv/etcd as mandatory dependencies, Vortex as default format, extending the custom block cache (evaluate foyer), pgwire 0.43 bump (own phase, pg_clients fixtures as regression suite).

### Expected Features

Details in FEATURES.md. Much of the SQL surface is free from DataFusion; the work is storage, ingest, security, operations, adoption and distribution.

**Must have (table stakes for v1):**
- Atomic, crash-safe writes with versioned manifest and on-disk format version (keystone; kill -9 and failpoint tests)
- Sorted parts, background merges, partitioning, persisted zone maps and bloom skip indexes
- Efficient DELETE/UPDATE (delete vectors), idempotent INSERT, primary-key upsert
- Spill or runtime fallback in every operator, per-query and per-user memory limits, admission queue, default timeouts
- Hardened server: connection limits, no open-by-default, TLS default, auth throttling, structured logs
- RBAC with GRANT/REVOKE, audit log, system tables, EXPLAIN ANALYZE with spill/memory metrics
- Backup/restore, online schema evolution, versioned upgrades
- HTTP interface, Postgres driver and BI matrix (Grafana, Superset, Metabase, DBeaver tested), dbt adapter, Docker, Helm, release binaries
- SQL conformance: sqllogictest, TPC-H, TPC-DS, ClickBench answers
- Distributed (owner decision): shared-data, stateless workers, scatter-gather with two-phase aggregation, object-resident or replicated catalog, query-level failure handling
- Published, reproducible benchmarks versus ClickHouse (and DuckDB)

**Should have (differentiators):**
- A published correctness story (differential fuzzing, TPC answer checks, crash tests)
- Open-format storage readable by other engines (Iceberg projection)
- Postgres wire as a correct citizen plus single-binary onboarding
- Cache-affinity scheduling turning per-worker block caches into a partitioned distributed cache

**Defer (v1.x / v2+):**
- Kafka and Postgres CDC (separate connector first), incremental materialized views, TTL row deletion, tiered storage
- Flight SQL / ADBC, OIDC/LDAP, row policies and masking, ASOF join, gap fill, resource groups
- Projections, vector indexes, WASM UDFs, managed cloud, table branching, continuous queries
- Anti-features: full OLTP transactions, Postgres extension compatibility, ClickHouse dialect or protocol, a bespoke columnar format, app-level encryption at rest, hand-rolled consensus

### Architecture Approach

Details in ARCHITECTURE.md. One binary, roles by config (coordinator, worker, meta, ingest, merger); a single node runs every role in-process with the local MetaStore so benchmarks, tests and the cluster share one code path. Workers are stateless: the coordinator pins a table snapshot at planning time and ships part lists inside the plan. Every file is immutable and every state change is a CAS commit. Optimize once on the coordinator and ship the serialized plan; never re-run siltdb optimizer rules per worker.

**Major components:**
1. Front end (`server/*`) and Engine facade: pgwire, auth, sessions; sees only `Engine`, never workers
2. `MetaStore` trait (catalog, part manifest, leases, change feed, CAS commit): replaces `catalog.toml`
3. Table format: immutable sorted Parquet parts, stats, sort key, partitions, deletion vectors, snapshot-pinned `TableProvider`
4. Ingest (write buffer plus WAL, bulk part writes) and Merger (size-tiered merges under a lease, GC with reader pinning)
5. Resource manager: hierarchical `MemoryPool` (node, workload group, query), admission queue, spill quotas
6. Distributed planner and worker service (datafusion-distributed), operator codec, cache-affinity task assignment
7. BlockCache (per worker, keyed by part path plus etag), Iceberg reader, later an `IcebergPublisher`

Single-node refactors that gate everything: (1) MetaStore plus versioned on-disk format, (2) DDL/DML out of the `Storage::run` interception, (3) hierarchical memory pool with per-query RuntimeEnv and query id, (4) snapshot-pinned scans, (5) operator serialization with context-only runtime access, (6) structured logging with query id, (7) cluster config section, (8) split `server.rs`, move `bench.rs` out, (9) hardening. Under distribution: IntegerGroupBy runs as the partial stage, SetAntiJoin uses broadcast or co-partitioning, ParallelMerge stays on the coordinator head stage, EqualityDelete stays beside the scan.

### Critical Pitfalls

Full list of 20 in PITFALLS.md. The five that shape phase order:

1. **A custom operator or rule returns a wrong result nothing catches** (NOT IN with NULLs, IntegerGroupBy range overflow or stale footer stats, distinct-count NULL handling). Avoid with sqllogictest, a randomized differential harness (flag-on vs flag-off, NULL-heavy, skewed, boundary data, random batch sizes and partition counts, logged seeds), metamorphic oracles (TLP, NoREC), TPC/ClickBench answer checks, runtime precondition re-checks with overflow-checked arithmetic, and default-off flags until fuzzed.
2. **Memory blowups end in an OOM kill instead of a clean error or spill.** The pool tracks only reserved memory; custom operators cannot spill; full_sort is 5 GB vs 1.2 GB. Avoid with a hard-cgroup CI battery, a hierarchical pool with per-query caps, admission control, fallback or partition-spill in every custom operator, RSS metrics, and more than 25% headroom by default.
3. **Benchmark claims that do not survive scrutiny.** Avoid with dedicated hardware, cold and hot, median of 5 with a 10% spread gate, correctness hashes, documented ClickHouse tuning, geometric mean plus per-query, "derived from TPC-H" labelling, DuckDB in every table, one-command repro, and a CI regression gate on the dedicated runner only.
4. **Building the distributed layer too early and too ambitiously.** Avoid with an early time-boxed spike, a minimal defined deliverable, single-node results as the oracle (1, 2, 4 workers, forced skew), fault injection (killed worker, 10x slow worker, Zipf keys), and a codec for every custom operator.
5. **Ingest without crash consistency and exactly-once semantics.** Avoid by writing the commit protocol on paper first (fsync ordering including parent directory, F_FULLFSYNC on macOS, fsync failure is fatal), immutable uniquely named files plus a CAS manifest commit, an idempotency token from day one, crash-injection and kill -9 tests on Linux ext4/xfs, and reader pinning before GC.

Also shaping the roadmap: a written DataFusion upgrade policy with a scheduled CI job against DataFusion main (Pitfall 7); fix insecure defaults before any Docker/Helm default ships on 0.0.0.0 (Pitfall 14); format versioning and golden-directory tests from the first storage release (Pitfall 15); a tiered, tested Postgres compatibility matrix with honest SQLSTATE errors instead of "drop-in Postgres" (Pitfall 9).

## Implications for Roadmap

### Recommended Phase Order

Nine phases. Phases 1-6 ship a credible single-node product; phase 7 is the owner's distributed requirement, placed after the foundations with an early spike; phases 8-9 close the v1 bar.

### Phase 1: Correctness, CI and Benchmark Methodology Foundation
**Rationale:** Everything later is unsafe or unmeasurable without it. Distributed planners multiply wrong-result surface; the current benchmark win is inside noise.
**Delivers:** CI breadth (aarch64 Linux, macOS, MSRV 1.95, cargo-deny with multiple-version bans, cargo-audit, nextest); sqllogictest over pgwire with DataFusion's `.slt` baseline plus siltdb additions; proptest differential harness for all custom operators (multi-shape data, statistics-lie cases); TPC-H SF1 and TPC-DS SF1 answer checks (DuckDB-generated answers); internal ClickBench harness; dedicated benchmark rig with noise gate and environment-capturing result JSON; DataFusion upgrade policy and scheduled build against DataFusion main; first cargo-fuzz targets. Also: decide the beachhead audience (5-10 interviews) and record the owner's 3-5 real queries as a regression corpus.
**Avoids:** Pitfalls 1, 3 (methodology half), 7, 19.
**Time-boxed spikes in this window (no commitment):** datafusion-distributed on 3-4 workers running the 12-query suite with custom operators enabled (IntegerGroupBy partial mode, codecs, statistics for TaskEstimator); SeaweedFS conditional-put check for CAS.

### Phase 2: Memory Safety, Resource Governance and Observability
**Rationale:** Production-safe means the process never dies and queries complete or fail cleanly. Per-query pools and query ids gate worker execution, admission control and distribution.
**Delivers:** hierarchical memory pool with per-query cap and query id in RuntimeEnv; admission queue and default timeouts; spill or runtime fallback for IntegerGroupBy, SetAntiJoin, DistinctCount (fallback only before input is consumed, partition-spill after); fix full_sort (5 GB vs 1.2 GB) and group_by_high_card memory; hard-cgroup CI battery and pool-returns-to-zero leak check; RSS metrics; panic containment; `tracing` with JSON logs and query ids, per-operator metrics, EXPLAIN ANALYZE showing which siltdb operators fired and spill, system tables for queries and memory.
**Avoids:** Pitfalls 2, 16, 20.

### Phase 3: Server Hardening and Security
**Rationale:** Cheap, high value, must precede any packaging that exposes a default port; later internal ports need mTLS.
**Delivers:** refuse non-loopback bind without users, TLS required when users exist, max_connections, handshake and startup timeouts, SCRAM throttling, loopback-only `/metrics` by default, filesystem allow-list for external tables and COPY TO, secrets via env or references, redacted query logs; RBAC with GRANT/REVOKE (column level) and audit log; hardening tests (flood, slow-loris, oversized messages, malformed COPY) and parser fuzzing; pgwire isolated behind a thin trait.
**Avoids:** Pitfalls 8, 14.

### Phase 4: Storage Engine and Commit Protocol
**Rationale:** The keystone for parts, merges, mutations, backup, snapshot isolation, replication and distribution. Decide native parts vs Iceberg here and write the protocol on paper before code.
**Delivers:** commit-protocol design doc; `MetaStore` trait plus single-node impl replacing `catalog.toml`, with on-disk format version and golden-directory compatibility tests; sorted immutable Parquet parts with Iceberg-compatible stats and field ids; manifest-pinned snapshot reads; partitioning with pruning; zone maps and bloom skip indexes; background merges (size tiers, I/O budgets, reader pinning); write buffer plus WAL for small inserts, direct part commit for bulk; idempotency token on inserts; delete-vector DELETE/UPDATE and PK upsert; part-count backpressure; etag-keyed block cache; DDL/DML moved off `Storage::run`; crash-injection harness; backup/restore; online schema evolution.
**Avoids:** Pitfalls 5, 10, 11, 13, 15; sets up 6.

### Phase 5: Adoption and Compatibility
**Rationale:** "Easy to adopt" and the beachhead depend on the Postgres-compat tail and zero-friction install. Hardening must already be in so packaged defaults are safe.
**Delivers:** real-driver CI matrix (psycopg, asyncpg, JDBC, pgx, node-postgres, Npgsql, psql) replaying captured introspection traces; tested BI matrix (Grafana, Superset, Metabase, DBeaver first); AST-level pg_catalog rewrites with honest SQLSTATE errors; published compatibility matrix; HTTP interface; dbt adapter; cargo-dist binaries, multi-arch non-root container, Helm chart; "first query in 60 seconds" docs; Glue and S3 Tables catalogs as budget allows; pgwire 0.43 upgrade as its own change set.
**Avoids:** Pitfall 9.

### Phase 6: Performance Parity Against ClickBench and TPC-H
**Rationale:** Measured with the phase 1 methodology on top of the phase 4 storage engine (skip indexes and sorted parts are where ClickHouse's speed comes from). Tune stock DataFusion before adding operators.
**Delivers:** DataFusion upgrade and re-measure (dynamic filters, TopK pruning, spill improvements); verify and A/B `pushdown_filters`, `reorder_filters`, `skip_partial_aggregation`, target_partitions at physical cores, allocator; ClickBench in Parquet-partitioned and managed-table modes with function gaps closed; TPC-H SF10/SF100 (labelled "derived from"); concurrency and p99 benchmark with 50-200 Postgres clients; object-store cold/hot benchmark; every custom operator gated by statistics, runtime fallback and A/B on skewed, uniform near-unique, low-cardinality and sorted shapes; regression tracking (CodSpeed or Bencher micro; Bencher macro on dedicated runner); only then a radix/two-level spilling aggregate (upstream if possible) or dictionary-coded group-by.
**Avoids:** Pitfalls 3, 12, 18.

### Phase 7: Distributed Execution (spike go/no-go, then build)
**Rationale:** Owner requirement; sequenced after correctness, memory, storage and performance because it multiplies every wrong-result and memory risk. The phase 1 spike is the go/no-go input.
**Delivers (minimal v1 deliverable):** worker role and cluster config; datafusion-distributed integration; PhysicalExtensionCodec and partial/final forms for all custom operators (coordinator-optimized plan shipped as-is); distributed read over external Parquet/Iceberg first (no storage dependency), then managed tables on shared object storage with the cluster MetaStore from Open Decision 4; cache-affinity task assignment (rendezvous hashing on part id); mTLS and per-query tokens; cancel and timeout propagation; per-worker per-query pools; query-level retry on worker loss; skew handling (two-phase aggregation, broadcast small sides); distributed fuzz (1, 2, 4 workers, forced skew, killed worker, 10x slow worker) against the single-node oracle. Out of scope for v1: elastic autoscaling, speculative execution, task-level recovery, sharded region ownership.
**Avoids:** Pitfalls 4, 6.

### Phase 8: Iceberg Writes and Projection
**Rationale:** Fulfils the open-format promise once the part model is stable; depends on the commit protocol and on the iceberg-rust DF pin catching up (or writing metadata directly).
**Delivers:** asynchronous `IcebergPublisher` projection of committed parts (manifests, metadata.json, Puffin v3 deletion vectors reused) so Trino, Spark and DuckDB read siltdb tables without copy; REST catalog registration; concurrent compaction vs insert vs delete tests; retention window longer than the longest query; direct writes into externally owned Iceberg tables only if the official crate matures.
**Avoids:** Pitfall 5 (Iceberg half).

### Phase 9: Publish Benchmarks and Release 1.0
**Rationale:** Claims come last, after correctness, memory and methodology are proven.
**Delivers:** ClickBench submission PR (after third-party reproduction, no null queries, tuned tag where applicable); TPC-H/TPC-DS-derived results with disclaimers; ClickHouse, DuckDB and DataFusion on the same rig with documented configs; correctness hashes; cold and hot; memory peaks; honest losses; one-command repro; 1.0 format and upgrade guarantees; compatibility matrix.
**Avoids:** Pitfalls 3, 18.

### Phase Ordering Rationale

- Dependency chain: methodology (1) enables everything; per-query pool and query id (2) gate worker execution and admission; hardening (3) gates packaging (5); the commit protocol (4) gates mutations, merges, backup, Iceberg projection and shared-data distribution; performance (6) needs phase 4 skip indexes and sorted parts plus phase 1 methodology; distribution (7) needs 1-4; publication (9) needs all.
- ARCHITECTURE.md says distributed read over external data can run in parallel with storage. That is the best way to honour the owner's distributed requirement without delaying the foundation, at the cost of parallel work on a small team. Present it as an option.
- Benchmarks run after every phase; any single-node regression from new abstractions (pool hierarchy, snapshot pinning) is a blocker.
- MARKET.md's beachhead is served by phases 1-6 and 8, so a public single-node release after phase 6 is plausible and would test the audience early. This is an owner decision.

### Research Flags

Needs `/gsd:research-phase`:
- **Phase 7 (Distributed):** highest uncertainty. Custom operators under datafusion-distributed, maturity outside Datadog, API churn (1.0 to 6.0 in seven months), codec round-trips, mTLS wiring.
- **Phase 4 (Storage):** part layout (row group size, sort key stats, skip-index sidecar), merge policy, DataFusion 56 TableProvider DML hooks, conditional put support on SeaweedFS/GCS/Azure, CAS vs Raft (openraft 0.10 maturity).
- **Phase 8 (Iceberg writes):** iceberg-rust 0.11 write API and DF/Arrow pin status.
- **Phase 6 (Performance):** DataFusion 56 specifics unverified (skip_partial_aggregation, pushdown_filters defaults, aggregate-TopK fusion, Utf8View default); ClickBench function gaps.
- **Phase 5 (Adoption):** per-tool introspection traces (Tableau, Power BI); Grafana and dbt integration facts.

Standard patterns (skip research-phase): **Phase 1** (copy DataFusion's fuzz_cases and benchmarks crate), **Phase 2** (custom MemoryPool, tracing; spill design covered in ARCHITECTURE.md), **Phase 3** (standard hardening; RBAC moderate), **Phase 9** (follow ClickBench README and TPC fair-use rules).

## Key Open Questions

1. **Native parts vs Iceberg as the commit protocol.** Research recommends native parts with an Iceberg projection. Decide before phase 4. The "both" path means two metadata formats kept consistent.
2. **Beachhead audience.** Working assumption: developers and small data teams on Parquet/Iceberg via Postgres clients, owner's workloads as design partner. Unvalidated; run 5-10 interviews and a Show HN test. The owner should record real queries and data shapes.
3. **DataFusion upgrade cadence.** Majors ship every 4-8 weeks and custom operators break on most bumps. Pick a written policy now (e.g. track every second major, upgrade within three weeks, scheduled CI against DataFusion main) and bump datafusion-distributed, datafusion-proto, datafusion-tracing and arrow-flight in lockstep.
4. **Dedicated benchmark hardware.** Fund AWS c6a.4xlarge (ClickBench reference class, about 0.61 USD/hour, verify) for published numbers, a bare-metal runner (about 100-200 EUR/month) for regression tracking, and c7a/c6a metal for scaling runs. Needed in phase 1; no published number from the dev Mac.
5. **Cluster metadata store:** object-store CAS plus leases vs embedded Raft. Depends on conditional-write support and measured commit latency under small-insert load.
6. **Distributed scope and timing:** confirm the minimal v1 deliverable, the go/no-go checkpoints, and whether distributed-read runs in parallel with storage.
7. **Licensing and business model.** MARKET.md recommends Apache-2.0, monetising via support, then BYOC/managed, with an open-core boundary decided up front. Decide before first public release.
8. **DuckDB.** Include it in every published comparison and position on multi-user server, Postgres protocol, concurrency and Iceberg, not single-query supremacy.

## Confidence Assessment

| Area | Confidence | Notes |
|------|------------|-------|
| Stack | MEDIUM-HIGH | Versions and pins verified on crates.io 2026-12-13. datafusion-distributed maturity, iceberg-rust write completeness and openraft 0.10 maturity are LOW-MEDIUM |
| Features | MEDIUM | Taxonomy well established; competitor 2026 specifics from snippets and changelogs; several items unverified |
| Architecture | MEDIUM | HIGH on peer systems and DataFusion memory-pool semantics; MEDIUM on datafusion-distributed internals; LOW on custom operators under distribution. Its claim that Ballista tracks older DataFusion is stale (ballista 56.0.0 exists per STACK.md); recommendation unchanged |
| Pitfalls | MEDIUM | Training-knowledge post-mortems plus siltdb's CONCERNS.md and TESTING.md; company histories LOW, re-verify before citing |
| Market | MEDIUM-LOW | Competitor events well sourced; audience size and "no direct competitor" are inferred; beachhead not validated with users |
| Performance and testing | MEDIUM | ClickBench rules, TPC fair use and DataFusion 55 notes verified; DataFusion 56 behaviours and tool versions LOW-MEDIUM |

**Overall confidence:** MEDIUM. Independent research dimensions agree strongly on ordering and on the storage and distribution architecture. Weakest points are audience validation and custom operators under distribution.

### Gaps to Address

- Custom operators under distribution: phase 1 spike is go/no-go input; no phase 7 estimates before it.
- Conditional-write (CAS) support on SeaweedFS, GCS and Azure in object_store 0.14: verify in phase 1.
- DataFusion 56 TableProvider DML hooks and config defaults: verify at the start of phases 4 and 6.
- iceberg-rust write API and DF 56 pin status: re-check at phase 8 start.
- Audience validation: interviews and an early public single-node release; owner's workloads must be written down.
- Facts to re-check before external citation: ClickHouse Flight SQL and transaction status, Oxla/Databend/Firebolt licensing, LOW-tagged company histories.
- ClickBench function coverage (regexp, URL, string-heavy): run all 43 queries early to size the hidden correctness work.
- Cost of the Postgres-compat tail per BI tool: size phase 5 after the real-driver matrix produces first results.

## Sources

### Primary (HIGH confidence)
- crates.io API, queried 2026-12-13: datafusion, datafusion-distributed 6.0.0, ballista 56.0.0, arrow-flight 60.2.0, iceberg-datafusion 0.11.0, deltalake 1.1.2, lance 15, vortex-datafusion 0.97.0, openraft 0.10.x, tracing-opentelemetry 0.34.0, tooling versions
- DataFusion 55.0.0 release post (2026-08-25); ClickBench README and submission rules; TPC Fair Use Quick Reference
- siltdb PROJECT.md, CONCERNS.md, TESTING.md, README.md, docs/benchmark-comparison.md

### Secondary (MEDIUM confidence)
- datafusion-distributed README, docs.rs and Datadog engineering post (2026-10-01)
- Ballista 54.1.0 release post; Iceberg Rust 0.10.0 release notes
- ClickHouse SharedMergeTree docs, InfluxDB 3 storage engine docs, GreptimeDB and Databend architecture docs
- Vendor changelogs and press (ClickHouse Series D, Redpanda-Oxla, AWS-DuckLabs, Snowflake-Crunchy, EDB-Altinity)
- DataFusion 52-54 release notes (search summaries); SQLancer papers (TLP, NoREC, PQS)

### Tertiary (LOW confidence, needs validation)
- Iceberg catalog survey (author-run), small-data prevalence (analyst blog), Tinybird and MotherDuck pricing and funding trackers
- Training-knowledge descriptions of RisingWave, Arroyo, Spice.ai, LanceDB, Comet, ParadeDB and company histories (Databend, GreptimeDB, Quickwit, Firebolt)
- Cloud prices, tool versions, ClickHouse/DuckDB regression-tracking practices

Per-claim confidence tags are in STACK.md, FEATURES.md, ARCHITECTURE.md, PITFALLS.md, MARKET.md and PERFORMANCE.md in /Users/lspecian/Development/siltdb/.planning/research/.

---
*Research completed: 2026-12-13*
*Ready for roadmap: yes (with the open decisions above carried forward as explicit decision points)*
