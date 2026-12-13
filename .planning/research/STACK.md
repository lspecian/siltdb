# Stack Research

**Domain:** Production distributed OLAP SQL database in Rust on Apache DataFusion (siltdb v1)
**Researched:** 2026-12-13
**Confidence:** MEDIUM-HIGH (versions and dependency pins verified against the crates.io API on 2026-12-13; architecture comparisons of other products are partly from training data and marked as such)

Context: siltdb sits on DataFusion 56.0.0 / Arrow+Parquet 60.2.0 / object_store 0.14.2 / tonic 0.14 (already in the tree). **The single most important constraint for every choice below is the DataFusion/Arrow version pin.** Crates that embed DataFusion must match siltdb's DataFusion major, or the build ends up with two DataFusions and incompatible `ExecutionPlan`/`TableProvider` types.

## Version-pin matrix (verified on crates.io, 2026-12-13)

| Crate | Latest | Pins DataFusion | Pins Arrow/Parquet | Matches siltdb (DF 56 / Arrow 60)? |
|-------|--------|-----------------|--------------------|-------------------------------------|
| datafusion-distributed | 6.0.0 (2026-11-24) | ^56 | arrow ^60 | YES (one major per DF major: 4.0=DF55, 6.0=DF56) |
| ballista / ballista-core | 56.0.0 (2026-11-29) | ^56 | arrow-flight ^60.2, tonic ^0.14 | YES (versioned in lockstep with DF) |
| vortex-datafusion | 0.97.0 (2026-12-09) | datafusion-* ^56 | arrow ^60.1, object_store ^0.14.2 | YES (but 0.x, fast-moving) |
| iceberg / iceberg-datafusion | 0.11.0 (2026-11-03) | **^54** | **parquet ^58.4** | **NO** (two majors behind) |
| deltalake | 1.1.2 (2026-10-17) | ^55 (optional) | arrow ^59, object_store ^0.13.2 | **NO** |
| lance / lancedb | 15.0.0 / 0.42.1 | ^55 | arrow ^59.2 | **NO** |
| datafusion-proto / -substrait / -tracing | 56.0.0 | 56 | | YES |
| arrow-flight | 60.2.0 (has `flight-sql` feature) | | arrow 60 | YES |

## Recommended Stack

### Core Technologies

| Technology | Version | Purpose | Why Recommended | Confidence |
|------------|---------|---------|-----------------|------------|
| datafusion-distributed | 6.0.0 | Distributed physical-plan execution (stages, tasks, network shuffle/coalesce/broadcast) | Operates on the physical plan only, so siltdb's logical rules, `SiltQueryPlanner`, and pgwire front end stay as is. No coordinator/worker split: any node can coordinate. Arrow Flight between workers. In production at Datadog (blog 2026-10-01); v5.0.0 (2026-11-23) added distributed dynamic filters, two-step shuffle (TPC-H SF100 on 60 workers 91s to 45.5s) and fault-tolerant worker routing. Tracks DataFusion majors, so it matches DF 56 today. Extensible for custom nodes and worker routing (cache affinity). Benchmarks on 12x c5n.2xlarge: TPC-H SF100 ~42s vs Trino 93s vs Spark 261s (Datadog/own numbers, a snapshot). | MEDIUM-HIGH |
| arrow-flight (+ `flight-sql` feature) | 60.2.0 | Inter-node transport, plus optional Flight SQL client endpoint | Already the transport datafusion-distributed and Ballista use; Flight SQL gives a second front door (ADBC, JDBC, Python) at columnar speed, which pgwire (row-oriented) cannot match for bulk reads. | HIGH |
| tonic / prost | 0.14.10 / 0.14.6 | gRPC for Flight and internal control RPC | De facto Rust gRPC; arrow-flight 60 and datafusion-distributed use tonic 0.14. Keep it on 0.14 to avoid duplicate tonic. | HIGH |
| datafusion-proto | 56.0.0 | Serialize physical plans (needs a `PhysicalExtensionCodec` for every custom exec) | siltdb has 5 custom `ExecutionPlan`s (IntegerGroupBy, SetAntiJoin, DistinctCount, ParallelMerge, EqualityDelete) plus `Alternatives` logical node. Each must round-trip through a codec or be excluded from distributed stages. This is the main hidden cost of distribution. | HIGH |
| siltdb-native part layout on Parquet (custom, MergeTree-like) | n/a | Owned storage: sorted immutable parts, partitioning, background merges, skip indexes | See "Storage decision" below. | MEDIUM |
| object_store | 0.14.2 (already) | Shared storage and the commit primitive (conditional put / etag CAS) | Distributed mode needs shared storage; conditional writes give a serverless manifest commit without a consensus service. | HIGH |
| tracing + tracing-subscriber | 0.1.44 / 0.3.23 | Structured logging and spans, replaces `eprintln!` | Standard; DataFusion itself uses `log`, bridge with `tracing-log`. JSON output for log pipelines. | HIGH |
| opentelemetry, opentelemetry_sdk, opentelemetry-otlp, tracing-opentelemetry | 0.33.1 x3 / 0.34.0 | Distributed traces across nodes (propagate context in Flight headers) | tracing-opentelemetry 0.34.0 depends on opentelemetry ^0.33 (verified), so the set is consistent. Pin all four together. | HIGH |
| datafusion-tracing | 56.0.0 | Per-operator spans/metrics for DataFusion plans into OTel | Version-matched to DF 56; gives EXPLAIN-ANALYZE-grade data in traces without writing instrumentation. Evaluate before adopting (MEDIUM, unverified in depth). | MEDIUM |

### Cluster metadata and coordination (recommendation: shared-storage architecture, no external consensus service for v1)

| Technology | Version | Purpose | Why Recommended | Confidence |
|------------|---------|---------|-----------------|------------|
| Object-store manifest with conditional put (CAS) | object_store 0.14.2 | Table/part manifests, catalog state, commit protocol | This is how InfluxDB 3 (diskless Parquet in object store), Iceberg/Delta (atomic metadata swap) and Databend/Neon-style systems keep state. Removes etcd/ZooKeeper from the install story ("easy to adopt"). Needs S3 conditional writes or compatible store (SeaweedFS, MinIO fork: verify in tests). | MEDIUM-HIGH |
| openraft | 0.10.2 (0.10.0 final released 2026-11-10; 0.9.26 is the maintenance line) | Embedded 3-node consensus ONLY if needed for a catalog/lease/leader service (compaction ownership, shard assignment, local-disk mode) | The only maintained, async, production-referenced Raft crate; Databend's meta-service is built on it (from openraft README). 0.10 is days-to-weeks old as a final; API was alpha until Nov 2026, so expect churn. Defer: start with CAS + lease objects, add openraft when a feature demonstrably needs linearizable cross-object state. | MEDIUM |
| kube (kube-rs) | 5.3.0 | Kubernetes `Lease`-based leader election and worker discovery (headless Service) in Helm deployments | Cheapest HA coordinator when running on k8s; implements `RouteTaskHandler`-style worker lists from endpoints. Only behind a `k8s` feature. | MEDIUM |
| etcd-client | 0.21.1 | Optional external metadata backend | Works, but forces users to run etcd. GreptimeDB's metasrv uses etcd (or Postgres/MySQL) for this reason; that is acceptable for them, a friction point for an "easy to adopt" product. Offer only if customers ask. | MEDIUM |

### Supporting Libraries

| Library | Version | Purpose | When to Use |
|---------|---------|---------|-------------|
| pgwire | 0.43.0 (siltdb on 0.42.3) | Postgres front door | Bump deliberately (pre-1.0, API churn); do it in its own phase with the pg_clients fixtures as regression suite. |
| Ballista | 56.0.0 | Alternative distributed engine | Only if siltdb needs a stage-materializing, scheduler-driven, retry-capable batch model (ETL, long jobs). Ballista 54.1.0 notes show multi-node issues (ephemeral port exhaustion in shuffle, spill fixes) still being fixed. See "Alternatives". |
| iceberg (core only) | 0.11.0 | Iceberg metadata types, REST catalog client, manifest writing for an export/commit path | Use `iceberg` + `iceberg-catalog-rest` directly, NOT `iceberg-datafusion` (pins DF 54; the integration is also moving to a new apache/datafusion-iceberg repo per the Iceberg/DataFusion community vote, per Dremio preview Sep 2026). siltdb already has its own reader; replacing it is optional. Note `parquet ^58.4` pin: it will build a second arrow/parquet copy unless 0.12 catches up. Verify write API completeness before committing (I could not confirm append/fast-append status from release notes: LOW). |
| iceberg-catalog-glue / -s3tables / -sql | 0.11.0 | Glue, S3 Tables, JDBC-style catalogs | Only after the core-crate pin issue is resolved. Same DF/arrow caveat via transitive arrow pins. |
| vortex / vortex-datafusion | 0.97.0 | Experimental alternative columnar file format | Matches DF 56, object_store 0.14.2. Spike for ClickBench scan speed only; 0.x, format/API still moving. Do not make it the v1 on-disk default. |
| foyer | 0.22.6 | Hybrid memory+disk cache | Candidate to replace the 1,229-line custom `src/cache.rs` (used by SlateDB/RisingWave in the ecosystem, per training data; LOW on that attribution). Evaluate; do not rewrite before benchmarks show the custom cache is a problem. |
| slatedb | 0.18.1 | LSM on object store | Possible metadata/catalog KV store with no external service. Pre-1.0; spike only. |
| metrics-exporter-prometheus or prometheus-client | 0.19.0 / 0.26.0 | Replace hand-rolled `/metrics` | Pick one (prefer `prometheus-client`: OpenMetrics, no global recorder). Add histograms for query latency, spill bytes, queue time. |
| tikv-jemallocator | 0.8.0 | Heap profiling build | Keep mimalloc as default (benchmarked); offer a `--features jemalloc` build for `jeprof` heap profiling in production incident work. |
| sqlparser | 0.64.0 | Transitive via DataFusion | Do not depend directly; take whatever DF 56 pulls. |
| tpchgen / tpchgen-arrow | 4.0.0 | Fast TPC-H data generation (from DataFusion community) | Benchmark harness for TPC-H at SF100+. |
| duckdb (crate) | 1.20001.0 | Differential-test oracle and benchmark generator | Dev-dependency only (bundled build is slow; gate behind a feature). |

### Development Tools

| Tool | Version | Purpose | Notes |
|------|---------|---------|-------|
| datafusion-sqllogictest + sqllogictest / sqllogictest-engines | 56.0.0 / 0.29.1 | Correctness suite | Implement an `AsyncDB` over tokio-postgres so the suite runs through the real pgwire path. Reuse DataFusion's `.slt` files as a differential baseline (stock DF answers). Note sqllogictest 0.29.1 is from Feb 2026; check DF 56's expected version. |
| proptest | 1.12.0 | Property tests: custom-operator vs stock-plan equivalence, codec round-trips | Generate schemas + skewed/uniform key data (lesson from integer group-by: test more than one data shape). |
| cargo-fuzz + libfuzzer-sys + arbitrary | 0.13.2 / 0.4.13 / 1.5.0 | Fuzz pgwire message parsing, COPY parser, SQL rewrite layer, plan codec | Run in CI nightly. |
| loom | 0.7.3 | Exhaustive model-check of small lock/atomic protocols (ManagedTable lock, KeySet shard sync) | Only for std-sync primitives. Does not model tokio. |
| shuttle | 0.9.12 | Randomized scheduler testing for larger async/threaded state | Complements loom where loom explodes. |
| turmoil | 0.7.2 | Deterministic network simulation (partitions, delays) for distributed tests | Tokio-native. madsim (last release 2025-10) is stale; skip. |
| fail (fail-rs) | 0.5.1 (last release 2022) | Failpoints for crash/recovery tests | Still functional and the de facto choice (TiKV). Alternatively a 50-line in-tree failpoint macro to avoid a stale dependency. |
| criterion | 0.8.2 | Microbenchmarks for operators | Plus the existing `siltdb bench` for macro. divan 0.1.21 has had no release since 2025-04; do not adopt. |
| cargo-nextest | 0.9.152 | Fast, isolated test runner, retries flaky | CI default. |
| cargo-llvm-cov | 0.9.4 | Coverage | Gate on custom-operator modules. |
| insta | 1.49.0 | Snapshot tests for EXPLAIN plans and pg_catalog rewrite output | Keeps rewrite regressions visible. |
| cargo-deny | 0.22.3 | Licenses, bans, advisories, duplicate-version detection | CI gate. Especially valuable here: `bans.multiple-versions` catches the double-DataFusion/arrow problem. |
| cargo-audit | 0.23.0 | RustSec advisory scan | Overlaps with cargo-deny advisories; run as scheduled (daily) job for new advisories on the lockfile. |
| cargo-vet | 0.10.5 | Supply-chain audits | Optional, later; high ongoing cost. |
| cargo-machete | 0.10.1 | Unused deps | Cheap CI check (prefer over cargo-udeps, which needs nightly). |
| cargo-dist (dist) | 0.34.0 | Release pipeline: GitHub release tarballs, installers, checksums, Homebrew | Generates the release workflow; supports aarch64/x86_64 Linux and macOS. aws-lc-rs needs cmake on the build runner; verify musl targets, prefer glibc targets + container. |
| cargo-chef | 0.1.78 | Docker layer caching of dependency builds | Dockerfile build speed. |
| cargo-semver-checks | 0.52.0 | Only if `siltdb` is published as a library | Skip while binary-only. |

## Storage decision (the central call)

**Recommend: native, siltdb-owned part layout on Parquet files + a siltdb manifest committed via object-store CAS; Iceberg as an interchange/export format, not the primary write path.**

Why:
1. **Performance claim vs ClickHouse needs control of the layout.** MergeTree speed comes from sorted parts, primary-key sparse index, partition pruning and background merges. Iceberg/Delta are table formats designed for engine interop and snapshot isolation, not for tight sort-key control or sub-second small-batch ingest.
2. **The Iceberg and Delta Rust writers are not usable together with DF 56 today** (pin matrix above). Adopting them means sitting on DF 54/55 or running two Arrow/DataFusion trees. delta-rs 1.1.2 and Lance 15 target DF 55/Arrow 59.
3. **The write path already exists** (generation directories, compaction, sort keys). Evolving it into immutable parts + manifest is incremental; it also fixes the "UPDATE/DELETE rewrite whole generation" concern with delete bitmaps/lightweight mutations on parts.
4. Keep Parquet as the part file format (arrow/parquet 60 write support, bloom filters, page indexes for skip) so data stays "open" and Iceberg export is a manifest translation, not a data rewrite.

How comparable products do it (training knowledge unless noted):
- InfluxDB 3: WAL flushed to object store each second, Parquet persisted every ~10 min, queryable in-memory buffer, Core is single-process, Enterprise adds multi-node and a compactor (verified from InfluxData docs). Uses Flight + DataFusion + Arrow + Parquet ("FDAP").
- GreptimeDB: own LSM-ish engine (mito2) writing Parquet to object storage, metasrv with etcd/Postgres/MySQL, distributed via region routing and its own Flight-based frontend/datanode split (LOW-MEDIUM, training data).
- Databend: own fuse table format (Parquet blocks + snapshots), meta service on openraft (verified for openraft use via the openraft README), supports Iceberg as external catalog.
- RisingWave: Hummock LSM on object store, own meta node; not a DataFusion engine for batch queries (LOW-MEDIUM).
- Arroyo: DataFusion for streaming SQL; state checkpoints to object store; Rust + Kubernetes scheduler (LOW-MEDIUM).
- Sail (LakeSail): Spark Connect on DataFusion, driver + workers with stages cut at shuffle boundaries, Kubernetes mode (verified from README/docs summary). Its own distributed layer, not datafusion-distributed.
- Spice.ai: DataFusion federated query + acceleration (DuckDB/SQLite/Arrow), Flight SQL front door (training; LOW).
- LanceDB: Lance format + DataFusion; useful lesson that a purpose-built format is a product decision, not a drop-in (LOW).
- Comet: Spark accelerator using DataFusion kernels via JNI, not a database; the relevant lesson is only expression/operator reuse (LOW).
- ParadeDB/pg_analytics: Postgres extension; pg_analytics (DataFusion in Postgres) was deprecated in favor of pg_search/lakehouse integrations (LOW; not a model for siltdb).

## Distributed execution decision

**Primary: datafusion-distributed 6.0.0.** Reasons: physical-plan-level, matches siltdb's architecture (single `SessionContext`, any node can coordinate), Flight transport, dynamic-filter propagation (important to preserve siltdb's pruning wins), adaptive execution in progress, and a live release cadence aligned to DF majors.

Known limits to plan for (from project README and Datadog post):
- No intermediate result persistence: a failed query restarts from scratch (no mid-query recovery). Acceptable for interactive OLAP; document it.
- Planning depends on statistics; sources without stats may misjudge distribution.
- It is a library: worker discovery, deployment, auth between nodes, TLS/mTLS for Flight, and memory governance per worker are siltdb's job.
- Every custom `ExecutionPlan` needs codec support (datafusion-proto `PhysicalExtensionCodec`), or must be kept inside a single stage. IntegerGroupBy/anti-join run per partition and should be fine in partial-aggregate stages, but their statistics gates must be re-evaluated per-worker (statistics seen by a worker are per-task slices).
- Custom operators still cannot spill: distributed mode raises, not lowers, the importance of the spill/fallback work.

**Fallback: Ballista 56.0.0** (Apache project, scheduler + executors, shuffle files, retries). Heavier operationally (scheduler is a SPOF unless HA configured) and its own plan/serialization path; choose only if mid-query fault tolerance becomes a hard requirement.

## Installation

```toml
# Cargo.toml additions (distributed + observability)
datafusion-distributed = "6.0.0"          # check feature flags (arrow-flight, tonic are optional deps)
datafusion-proto = "56"
arrow-flight = { version = "60.2", features = ["flight-sql", "tls-aws-lc"] }
tonic = "0.14"
prost = "0.14"
tracing = "0.1.44"
tracing-subscriber = { version = "0.3.23", features = ["env-filter", "json"] }
opentelemetry = "0.33"
opentelemetry_sdk = "0.33"
opentelemetry-otlp = "0.33"
tracing-opentelemetry = "0.34"
prometheus-client = "0.26"

# [dev-dependencies]
datafusion-sqllogictest = "56"
sqllogictest = "0.29"
proptest = "1.12"
criterion = "0.8"
loom = "0.7"      # cfg(loom)
shuttle = "0.9"
turmoil = "0.7"
insta = "1"
```

```bash
cargo install --locked cargo-deny cargo-audit cargo-nextest cargo-fuzz cargo-llvm-cov cargo-machete cargo-dist
```

## Alternatives Considered

| Recommended | Alternative | When to Use Alternative |
|-------------|-------------|-------------------------|
| datafusion-distributed 6.0.0 | Ballista 56.0.0 | Need persisted shuffle and task retry for long batch jobs; accept scheduler component. |
| datafusion-distributed | Own scheduler on Flight (Sail-style) | Only if the library's plan-splitting blocks custom operators; large effort. |
| Native parts + CAS manifest | Iceberg writes via iceberg-rust | After iceberg-datafusion catches DF 56, and customers require writes visible to Spark/Trino immediately. Do it as export/commit path first. |
| Native parts + CAS manifest | delta-rs / Lance | Never as primary: DF 55 / Arrow 59 pins; Lance targets vector/ML workloads. |
| Parquet parts | Vortex | After benchmarking shows scan wins and Vortex declares format stability. |
| Object-store CAS + k8s Lease | openraft embedded | Linearizable multi-key metadata, local-disk clustering, or object store without conditional put. |
| Object-store CAS | etcd-client / FoundationDB | Customers already run them; adds an operational dependency. |
| Flight SQL + pgwire | pgwire only | Skip Flight SQL only if bulk-read performance is not a v1 goal. |
| criterion | divan | Revisit if divan resumes releases. |
| cargo-deny (gate) + cargo-audit (scheduled) | cargo-vet | Large team with audit capacity. |

## What NOT to Use

| Avoid | Why | Use Instead |
|-------|-----|-------------|
| iceberg-datafusion 0.11.0, deltalake 1.1.2, lance 15 as dependencies on DF 56 | Pin DF 54/55 and Arrow 58/59: duplicate DataFusion/Arrow trees, incompatible trait objects, bloated build | Own storage layer; `iceberg` core crate for metadata only; re-evaluate when pins reach DF 56 |
| `raft` crate 0.7.0 (tikv raft-rs) | Last release 2023-03; library implements only the consensus state machine, you build log storage, networking, snapshots | openraft 0.10.x (if consensus needed) |
| FoundationDB (`foundationdb` 0.12) | Requires native C client libs and an FDB cluster: hostile to one-command deploy | Object-store CAS |
| tikv-client 0.4.0 | Needs a TiKV+PD cluster; same adoption problem | Object-store CAS |
| etcd as a mandatory dependency | Extra stateful service to run | Optional backend only |
| madsim | Stale since 2025-10, invasive (replaces tokio) | turmoil |
| divan | No release since 2025-04 | criterion |
| cargo-udeps | Needs nightly | cargo-machete |
| Forking DataFusion to add distribution | Project decision: extend, don't fork | datafusion-distributed via extension points |
| Spark-Connect / Substrait as inter-node plan format | datafusion-distributed/datafusion-proto already ship the physical plan; Substrait loses custom nodes | datafusion-proto + PhysicalExtensionCodec |
| Keeping `eprintln!` logging | Not parseable, no levels, no trace correlation | tracing + JSON subscriber |
| Unauthenticated, plaintext Flight between nodes | Opens a second, unauthenticated data plane (siltdb already trusts clients by default) | mTLS on Flight (`tls-aws-lc` feature) plus shared-secret/bearer auth |
| A custom block cache as a moat | 1.2k lines of correctness-critical code | Evaluate foyer before extending |

## Stack Patterns by Variant

**If shared object storage is available (S3/GCS/Azure/SeaweedFS), the distributed target:**
- Stateless workers read parts from object store through the block cache; manifest CAS for commits; compaction owned via lease.
- Because workers are stateless, `datafusion-distributed` file-scan task assignment works as designed; use cache-affinity routing (consistent hashing of part ids to workers).

**If single-node with local disk (the adoption on-ramp):**
- Same part/manifest format with the `LocalFileSystem` object_store and rename-based atomic commit; no cluster services.
- Distributed requires object store (or replicated local disks via openraft, explicitly out of v1 scope).

**If running in Kubernetes:**
- Helm chart with StatefulSet (stable worker names + local NVMe cache), headless Service for worker discovery, `Lease` leader election via kube-rs.

## Packaging

- **Binary:** cargo-dist 0.34.0 for GitHub releases + checksums; add `cargo-deny` and MSRV job (rust-version 1.95) to CI; macOS aarch64 CI job (prefetch asm path).
- **Container:** multi-stage with cargo-chef; runtime `gcr.io/distroless/cc` or `debian:bookworm-slim` (current), non-root, read-only rootfs, `HEALTHCHECK` on `/health`. Publish multi-arch (amd64/arm64) to GHCR.
- **Helm:** chart in-repo (`deploy/helm/siltdb`), values for object store creds via Secret/IRSA, TLS cert Secret, PodDisruptionBudget, ServiceMonitor for Prometheus.
- **Defaults to flip before shipping:** refuse non-loopback bind without users; `tls_required` when users configured; `max_connections`; non-zero `statement_timeout`.

## Version Compatibility

| Package A | Compatible With | Notes |
|-----------|-----------------|-------|
| datafusion 56.0.0 | datafusion-distributed 6.0.0, ballista 56.0.0, datafusion-proto/-tracing 56.0.0, vortex-datafusion 0.97 | Bump all together; distributed ships a major per DF major with an upgrade guide. |
| arrow/parquet/arrow-flight 60.2.x | object_store 0.14.x, tonic 0.14 | Keep exactly one arrow major in `Cargo.lock` (cargo-deny `multiple-versions = "deny"` for arrow*, datafusion*, parquet). |
| opentelemetry 0.33.x | opentelemetry_sdk 0.33.1, otlp 0.33.1, tracing-opentelemetry 0.34.0 | Upgrade as one set. |
| iceberg 0.11.0 | arrow-array/parquet ^58.4, DF ^54 (iceberg-datafusion) | Conflicts with Arrow 60; blocked until 0.12 or equivalent. |
| deltalake 1.1.2 / lance 15 | DF 55, arrow 59 | Conflicts with Arrow 60. |
| pgwire 0.42.3 to 0.43.0 | n/a | 0.43.0 released 2026-12-05; read changelog, API break likely. |

## Open Questions / Confidence Flags

- **LOW:** whether iceberg-rust 0.11 has a complete append/overwrite/delete write path usable standalone (release notes fetched did not show it; verify in repo before relying). Also whether it will be released against DF 56 soon (integration moving to apache/datafusion-iceberg).
- **LOW-MEDIUM:** datafusion-distributed operational maturity outside Datadog (README lists no adopters; 182 stars; an older mirror said "not ready for production"). Plan a spike: run siltdb's 12-query benchmark on 3-4 workers, with custom operators enabled, before committing the roadmap to it.
- **MEDIUM:** S3-compatible stores used by siltdb's tests (SeaweedFS) must support conditional writes for CAS commits; verify.
- **MEDIUM:** openraft 0.10.x just left alpha (0.10.0 on 2026-11-10, 0.10.2 on 2026-11-30); check for known issues before adopting.
- Comparable-product descriptions for GreptimeDB, RisingWave, Arroyo, Spice.ai, LanceDB, Comet and ParadeDB are from training data (6-18 months stale); treat as LOW-MEDIUM context, not citations.

## Sources

- crates.io API (versions, publish dates, dependency requirements), queried 2026-12-13: datafusion, datafusion-distributed 6.0.0, ballista 56.0.0, arrow-flight 60.2.0, iceberg-datafusion 0.11.0, deltalake-core 1.1.2, lance-datafusion 15.0.0, lancedb 0.42.1, vortex-datafusion 0.97.0, openraft, tracing-opentelemetry 0.34.0, and all tooling versions (HIGH)
- https://github.com/datafusion-contrib/datafusion-distributed (README; releases v4.0.0, v5.0.0 via GitHub API) (HIGH-MEDIUM)
- https://www.datadoghq.com/blog/engineering/distributed-datafusion (2026-10-01; architecture, production use, limitations) (MEDIUM, vendor source)
- https://datafusion.apache.org/blog/2026/08/09/datafusion-ballista-54.1.0 (Ballista state) (MEDIUM)
- https://github.com/apache/iceberg-rust releases v0.11.0 (2026-11-03, DF 54 bump) and Dremio preview (2026-09-18) on datafusion-iceberg repo move (MEDIUM)
- https://www.influxdata.com/learn/architecture-overview-of-influxdb-3/ and docs.influxdata.com durability page (InfluxDB 3 architecture) (MEDIUM)
- https://github.com/databendlabs/openraft README (Databend meta-service uses openraft) (MEDIUM)
- https://github.com/lakehq/sail README (Sail cluster mode) (MEDIUM)
- Training knowledge for GreptimeDB, RisingWave, Arroyo, Spice.ai, LanceDB, Comet, ParadeDB (LOW)

---
*Stack research for: distributed OLAP SQL database on DataFusion (siltdb v1)*
*Researched: 2026-12-13*
