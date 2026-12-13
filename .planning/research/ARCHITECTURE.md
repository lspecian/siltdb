# Architecture Research

**Domain:** Distributed, production OLAP database built on DataFusion with its own storage (siltdb v1)
**Researched:** 2026-12-13
**Confidence:** MEDIUM overall. HIGH on how other systems are structured (vendor docs) and on the DataFusion memory model. MEDIUM on datafusion-distributed internals (docs.rs and README only; no source read). LOW on how siltdb's custom operators behave under distribution (an inference from the code map, not tested).

## Recommendation in One Page

1. **Distributed execution:** adopt `datafusion-distributed` (the datafusion-contrib library, not Ballista, not a custom shuffle). Its current release, 6.0.0 (2026-11-24), depends on `datafusion` ^56, the same major siltdb uses. It leaves the pgwire front end, the session and custom operators in siltdb's hands. Ballista is a full engine with its own scheduler and does not fit a Postgres-wire product with custom operators. Its latest releases target older DataFusion majors (54.x seen in July and August 2026).
2. **Storage:** build one native table format: immutable, sorted Parquet **parts** plus a versioned manifest held in a metadata store. Do not make Iceberg the native format. Keep Iceberg as a read source now, and add an Iceberg metadata projection of the same parts later ("both", with one source of truth).
3. **Metadata:** put all catalog and part-manifest state behind one `MetaStore` trait with compare-and-swap semantics. Ship a single-node implementation first (it replaces `catalog.toml`). Ship an embedded Raft implementation (3 nodes) for clusters. Do not depend on an external Postgres.
4. **Separation of storage and compute:** workers hold no authoritative state. Parts live on object storage or local disk. The existing `BlockCache` becomes a per-worker cache, and tasks are assigned to workers by cache affinity.
5. **Ingest:** two tiers. Bulk `COPY` and large `INSERT` write a part directly and commit it. Small inserts go through a per-node write buffer with a WAL and are flushed to parts. Background merges run as a role on any node and commit by CAS on the manifest.
6. **Resources:** replace the single global `FairSpillPool` with a pool hierarchy (node, workload group, query). DataFusion has no per-query cap or admission control, so siltdb must build both.
7. **Do first:** the single-node refactors in "Single-Node Refactors That Gate Everything" below. Three of them gate everything else: `MetaStore`, hierarchical pool with query context, and moving DDL/DML out of the `Storage::run` interception.

## Standard Architecture

### System Overview

```
 clients (psql, JDBC, BI)               future: Arrow Flight SQL
        │ pgwire                                │
┌───────▼───────────────────────────────────────▼─────────────────┐
│ FRONT END (role: coordinator)                                    │
│  server/*  auth, TLS, cancel, cursors, COPY, pg_catalog          │
│  Engine facade: parse → plan → [distribute] → execute            │
│  Admission control + workload groups (cluster-wide queue)        │
└───────┬──────────────────────┬───────────────────────┬──────────┘
        │ plan stages (gRPC /  │ DDL, commits,         │ ingest
        │ Arrow Flight)        │ snapshot lookup       │
┌───────▼──────────┐   ┌───────▼──────────┐   ┌────────▼──────────┐
│ WORKER (role)    │   │ META (role)      │   │ INGEST (role)     │
│  stage executor  │   │  MetaStore:      │   │  write buffer+WAL │
│  per-query pool  │   │  catalog, parts  │   │  flush → part     │
│  custom operators│   │  manifest, leases│   │  (any node)       │
│  BlockCache      │   │  Raft (3 nodes)  │   └────────┬──────────┘
└───────┬──────────┘   └───────▲──────────┘            │
        │                      │ CAS commit            │
        │               ┌──────┴───────────┐           │
        │               │ MERGER (role)    │           │
        │               │ merge/compact,   │           │
        │               │ mutations, GC    │           │
        │               └──────┬───────────┘           │
┌───────▼──────────────────────▼───────────────────────▼──────────┐
│ OBJECT STORE (S3/GCS/Azure) or local FS: part files (Parquet),   │
│ WAL segments (optional), external Parquet/Iceberg tables         │
└──────────────────────────────────────────────────────────────────┘
```

All roles are one binary (`siltdb serve --roles coordinator,worker,meta,ingest,merger`). A single-node deployment runs every role in-process with the single-node `MetaStore`. That keeps the single-node product, the benchmark path, and the test suite identical to the cluster code path.

### Component Boundaries

| Component | Responsibility | Communicates With | Today |
|-----------|---------------|-------------------|-------|
| Front end (`server/*`) | pgwire, auth, session state, cursors, COPY, result encoding | Engine facade only | Exists. Needs connection limits, query ids |
| Engine facade (`engine.rs`) | Builds sessions, plans, applies distributed planner, executes | Front end, MetaStore, Workers | Exists, single-process |
| Distributed planner (new, `cluster/plan.rs`) | Splits physical plan into stages at exchange boundaries; chooses task counts; pins a table snapshot per query | Engine, WorkerResolver, MetaStore | New (wraps datafusion-distributed) |
| Worker service (new, `cluster/worker.rs`) | Receives stage plan, runs it with a per-query memory pool, streams Arrow back over Flight | Coordinator, other workers (shuffle), object store, BlockCache | New |
| Custom operator codec (new) | Serializes siltdb's `*Exec` nodes through `PhysicalExtensionCodec` | Planner, Worker | New |
| MetaStore (new trait, `meta/`) | Linearizable catalog and part manifest with CAS commit; leases; change feed | Engine, Ingest, Merger, Workers (read, cached) | Replaces `catalog.toml` |
| Table format (new, `table/`) | Part file layout, stats, sort key, partitioning, deletion vectors, snapshot read (`TableProvider`) | MetaStore, object store | Evolves `ManagedTable` + `storage/*` |
| Ingest service (`ingest/`) | Write buffer, WAL, flush to part, commit | Table format, MetaStore, object store | New. `BulkLoad` is the seed |
| Merger (`merge/`) | Picks parts to merge, writes merged part, commits replacement, GCs unreferenced files | Table format, MetaStore | Evolves background compaction |
| Resource manager (`resources/`) | Hierarchical `MemoryPool`, workload groups, admission queue, spill dir quotas | Engine, Worker | Replaces global `FairSpillPool` |
| BlockCache (`cache.rs`) | Per-worker byte-range cache over `ObjectStore` | Worker scans | Exists. Add affinity hints, metrics |
| Iceberg reader | Reads external Iceberg tables | Planner as a leaf source | Exists |

### Data Flow

**Query (distributed):**
```
SQL → Engine::plan (LogicalPlan; DistinctCounts etc. logical rules)
    → MetaStore: resolve table names to snapshot ids (pinned for whole query)
    → DataFusion physical plan (SiltQueryPlanner)
    → distributed planner inserts network boundaries (NetworkShuffleExec for
      repartition, NetworkCoalesceExec to gather, NetworkBroadcastExec for
      small build sides) → stages → tasks over workers
    → coordinator streams the head stage's output to pgwire
workers: leaf stage scans parts via BlockCache (Parquet range reads),
         partial aggregate / join build, shuffle to next stage over Arrow Flight
```
Direction: data flows from object store through leaf-stage workers, up through exchange stages, and ends at the coordinator head stage. Control (plan, cancel) flows coordinator to workers. Cancellation and statement timeout must propagate to every worker (the existing `CancelRegistry` is coordinator-local today).

**Write (bulk):** client COPY → coordinator or any ingest node → sort and write one part (Parquet) to object store → `MetaStore.commit(table, add=[part], expected_version)` → visible to new snapshots. An orphan part file (crash before commit) is unreferenced and removed by GC.

**Write (small insert):** pgwire INSERT → ingest node write buffer → WAL append (fsync, or object-store segment) → ack → buffer flushes by size or age to a sorted part → commit as above.

**Merge:** Merger sees parts for a partition in the manifest → reads them, writes one sorted part → `commit(remove=[inputs], add=[merged], expected_version)`. CAS fails if an input is already gone, and the merge is discarded. Input files are deleted only after no active snapshot references them (grace period or reader registration).

**Metadata read:** workers do not call the MetaStore per query. The coordinator resolves the snapshot (part list plus stats) and ships the part list inside the plan (as the file groups of the scan node). That keeps workers stateless and the MetaStore off the hot path.

## What Other Systems Do (verified)

| System | Distributed exec | Metadata/catalog | Ingest | Source |
|--------|------------------|------------------|--------|--------|
| ClickHouse Cloud (SharedMergeTree) | Replicas read shared parts; distributed cache added after local NVMe caches | Keeper holds the table metadata layer (which parts exist, where in object storage); replicas do not talk to each other; async leaderless replication | Parts written to object storage; compute stateless as of July 2025 | clickhouse.com docs and blog |
| InfluxDB 3 (Clustered / Dedicated) | Querier builds a DataFusion plan, reads Parquet from object store, also asks ingesters for unpersisted data | Catalog is a PostgreSQL-compatible database (schema, partition locations) | Ingester: validate, partition by day, dedupe, write sorted Parquet; short-term WAL; Compactor merges and updates the catalog | docs.influxdata.com storage-engine pages |
| InfluxDB 3 Core | single node | n/a | Write buffer flushes to a WAL in object storage once per second, then acks | docs.influxdata.com |
| GreptimeDB | Frontend plans distributed queries and routes to Datanodes by region | Metasrv (control plane) holds table, datanode and region mappings | Datanode writes memtable + WAL (local Raft Engine, or Kafka as remote WAL), flushes immutable files, compacts | docs.greptime.com architecture, remote WAL |
| Databend | Stateless query nodes over object storage | `databend-meta` service using Raft for databases, tables, users | Fuse format: snapshot, segments, blocks; each insert creates a new snapshot linked to the previous | docs.databend.com, secondary blogs |

Takeaways that shape the recommendations: every system keeps compute stateless and puts commit coordination in a small strongly consistent store. Two use Raft-class services (Keeper, databend-meta), one uses a Postgres-class database (InfluxDB 3), one has a dedicated control-plane service (Metasrv). None puts the part manifest only in object-store files. Ingest that needs sub-second acks always has a WAL tier ahead of Parquet parts.

## Decisions

### 1. Distributed query execution: datafusion-distributed

**Chosen:** `datafusion-distributed` 6.0.0 (docs.rs, 2026-11-24; `datafusion`/`datafusion-proto` ^56, arrow ^60). Confidence MEDIUM.

What it gives (from README and docs.rs 2.0.0 API listing):
- A distributed plan is a normal DataFusion physical plan with extra nodes. Boundaries are `NetworkShuffleExec` (hash repartition across workers), `NetworkCoalesceExec` (gather), `NetworkBroadcastExec`. All implement a `NetworkBoundary` trait. Streaming uses Arrow Flight / tonic gRPC.
- `Stage`, `TaskKey`, `TaskCountAnnotation`, `TaskEstimator` (decide task counts per leaf, can swap leaf nodes), `WorkerResolver` (list of worker URLs, can be dynamic), `ChannelResolver`, `WorkerSessionBuilder` (build the per-query `SessionState` on a worker), `DistributedCodec` (a `PhysicalExtensionCodec`), `WorkUnitFeedProvider` for custom leaf nodes.
- Any node can act as coordinator or worker. It is a library for embedding, not an engine.

Limits that matter to siltdb:
- No intermediate-result persistence: a failed query restarts from scratch (README). Fine for v1 analytical queries (minutes), a limit for hour-long jobs. Mitigation: coordinator-level retry of idempotent reads.
- Defaults target file-based sources. Siltdb's scans are Parquet part files, so this fits.
- Not in Apache DataFusion. Maintained by andygrove and gabotechs per docs.rs. Its major version moved from 1.0.0 (2026-04-16) to 6.0.0 (2026-11-24), so expect API churn; pin the version and budget time per bump, as for DataFusion itself.

Alternatives rejected:
- **Ballista:** real scheduler/executor architecture with materialized shuffle and (per the datafusion-distributed README comparison) task recovery. 2026 releases include sort-based shuffle, experimental AQE (53.0.0) and shuffle-read connection fixes (54.1.0). It runs its own scheduler, its own session and catalog model, and its own serialization of every operator. Siltdb would become a Ballista plugin instead of a pgwire engine that owns its sessions, which costs more than it buys. Revisit only if long-running query fault tolerance becomes a hard requirement. Ballista 54.x/55 track older DataFusion than siltdb's 56 (MEDIUM; not verified for 55.0.0).
- **Custom shuffle on Arrow Flight:** DataFusion plan serialization, partitioning, backpressure, stage cut points and task sizing are all solved problems in datafusion-distributed. A custom build is months for no differentiation.

**Interaction with siltdb's custom operators (the main risk, LOW confidence, needs a spike):**

| Operator | Issue under distribution | Plan |
|----------|-------------------------|------|
| `IntegerGroupByExec` | Replaces the Partial/Final aggregate pair with one single-pass node. A single-pass node cannot span a shuffle boundary. Its group-count gate uses local statistics and the pool | Run it as the **partial** stage on each worker (per-task local aggregate), keep stock `AggregateExec(Final)` after the shuffle; or apply it only when the whole aggregate sits inside one stage (single-task stage). Needs a "partial mode" output |
| `SetAntiJoinExec` | Needs the full key set of the build side | Use `NetworkBroadcastExec` for small build sides; otherwise co-partition both sides by the key and run per-partition |
| `DistinctCountExec` / `DistinctCounts` | Logical rewrite into per-column aggregates joined on the group key. Fine logically. The exec assumes few large groups per input partition | Distribute by group key (hash shuffle) first, then apply per task |
| `ParallelMergeExec` | Final sort merge | Keep on the coordinator head stage. Each worker sorts locally, `NetworkCoalesceExec` feeds the merge |
| `EqualityDeleteExec` | Needs the delete set for a file group | Keep it in the leaf stage next to the scan (same task as the file group) |

Rules to state in the design:
- Every custom `ExecutionPlan` must be serializable through `PhysicalExtensionCodec` (`try_encode` / `try_decode`), and must be constructible on a worker from the serialized plan plus the worker's `SessionState` (built by `WorkerSessionBuilder`). Operators that capture `Arc<MemoryPool>` or runtime handles at construction must instead fetch them from `TaskContext` at execute time.
- Order of physical optimizer rules becomes: stock rules, siltdb rules, distributed planner (at the end). Open question for the spike: whether siltdb rules should rerun per stage on workers (statistics available locally) or only on the coordinator. Recommended: **coordinator only**, and the plan is shipped as-is, so behaviour is deterministic and testable.
- Statistics gates (`memory_budget = pool/4`) must use the **worker's per-query pool**, not the coordinator's, and per-task row counts (divided by task count).
- Each custom rule needs a distributed differential test: run with N workers and compare with single node and stock DataFusion results.

**Scheduling and caching:** implement `TaskEstimator` and file-group assignment so that the same part file lands on the same worker across queries (rendezvous hashing on part id over the `WorkerResolver` list). That turns each worker's `BlockCache` into a partitioned distributed cache with no cache-coherency protocol. Fall back to least loaded when the preferred worker is saturated. Not provided by the library; this is siltdb work (MEDIUM, an inference from the extension points).

### 2. Storage: native part format now, Iceberg as projection later

**Chosen:** a "silt part" is a plain Parquet file with footer statistics, sorted by the table's sort key, belonging to one partition. A table snapshot is a manifest: list of parts (path, partition, row count, min/max per column, sort-key range, size, optional bloom/skip index sidecar, optional deletion vector). Manifests live in the `MetaStore`.

Why not Iceberg as the native format:
- Official iceberg-rust 0.10.0 notes say snapshot validation for write conflicts is being added as groundwork for future RewriteDataFiles/RowDelta/Overwrite. Append exists (`FastAppendAction`); compaction is not confirmed in the official crate (a third-party crate, icepick, claims bin-pack compaction; experimental). Depending on that for the write path would put siltdb's most critical component on someone else's roadmap. (MEDIUM; no 2026 changelog found confirming otherwise.)
- Every Iceberg commit rewrites a manifest list, and small frequent commits are the known weak spot. A streaming insert path needs commit rates that file-based catalogs handle poorly. A Raft or SQL `MetaStore` handles many small CAS commits cheaply.
- Siltdb needs sort-key-aware part metadata, skip indexes and merge scheduling hints that Iceberg metadata does not carry.

Why not MergeTree wholesale: ClickHouse's own format is a custom columnar file format. Siltdb already reads Parquet with DataFusion's vectorized reader and gets compatibility with other tools. Keep Parquet as the part file format.

What to keep from MergeTree: sorted parts, partitions, background merges that only combine parts within a partition, immutable parts, part-level min/max and sparse skipping, merge-time dedup/aggregation engines (defer).

"Both" path:
- Parts are standard Parquet with Iceberg-compatible column stats and field ids from day one (siltdb already has `field_ids.rs` for reads).
- A later `IcebergPublisher` writes Iceberg metadata (manifests plus metadata.json) pointing at the same part files after each commit, as an asynchronous projection. This makes siltdb tables readable by Trino/Spark/DuckDB with no copy. Deletion vectors should use the Puffin v3 format that `iceberg/deletion_vector.rs` already reads, so the projection stays valid.
- Direct writes into externally owned Iceberg tables (siltdb as an Iceberg writer into someone else's catalog) is a separate, later feature that depends on the official crate maturing.

**Mutations (UPDATE/DELETE):** replace "rewrite the whole generation" with: DELETE writes a deletion vector sidecar per affected part (commit by CAS), UPDATE is delete plus insert of changed rows, and merges physically drop deleted rows. TRUNCATE is a manifest-only commit.

**Snapshot isolation:** a query pins `(table, version)` at planning. Workers read exactly the listed parts. Garbage collection waits until no running query holds an older version (the coordinator knows running queries; track the minimum pinned version in the MetaStore with a lease/heartbeat).

### 3. Metadata location

**Chosen:** `MetaStore` trait with linearizable single-key and multi-key CAS:

```rust
trait MetaStore {
    async fn get_table(&self, name: &TableName) -> Result<TableMeta>;
    async fn snapshot(&self, tables: &[TableName]) -> Result<Snapshot>;      // pin
    async fn commit(&self, tx: CommitTx) -> Result<Version, CommitConflict>;  // CAS on expected version
    async fn watch(&self, since: Version) -> Result<ChangeStream>;           // cache invalidation
    async fn lease(&self, key: &str, ttl: Duration) -> Result<Lease>;        // merger/ingest ownership
}
```

Implementations, in order of build:
1. **Local (single node):** file or embedded KV (SQLite or redb or a manifest log) with a version counter. Replaces `catalog.toml`. Gives an on-disk format version and crash-safe commits. Required before any cluster work.
2. **Raft (cluster):** 3 or 5 nodes running the `meta` role, state machine = the same KV, snapshots to disk. Rust crate candidate: `openraft` (training knowledge, not verified in this session; validate maturity before committing). Matches Databend (databend-meta, Raft) and ClickHouse (Keeper). No external dependency, keeps one-command deploy.
3. **Optional later:** object-store-only CAS (conditional PUT) for tiny deployments. Zero dependencies, but commit latency of object-store round trips and manifest contention make it poor for frequent small commits. Treat as a lower tier, not the default (the `object_store` crate's conditional-put support should be checked at that time).

Rejected: external Postgres/etcd as the only option (InfluxDB 3 does this and it works, but it breaks the "single binary, one-command deploy" adoption goal). Allow a Postgres-backed `MetaStore` as an optional extra only if users ask.

Caching: coordinators cache catalog entries and invalidate through `watch`. Commit path is the only strongly consistent hot path. External tables (Parquet locations, Iceberg REST catalogs) stay registered through the same `MetaStore` as table definitions, not as separate config (`tables` in the TOML becomes bootstrap only).

### 4. Separation of storage and compute and worker caching

- Workers are replaceable. Authoritative data: object store (parts) plus `MetaStore`. Local disk holds only cache and spill.
- Existing `BlockCache` (memory LRU + disk tier + invalidation on write) maps cleanly. New needs: bounded outside the query pool but inside a node memory budget (CONCERNS notes untracked memory), hit/miss per query in `query_history()`, warmup on part commit optional, and eviction aware of part deletion after merges (merged-away parts disappear; their blocks are dead weight).
- Parts are immutable, so cache entries never need invalidation by content. Key the cache by `(part path, etag/version)`. This removes most of the `InvalidatingUpload` complexity for the managed-table path.
- Affinity routing (above) gives most of a distributed cache. ClickHouse Cloud first used local per-node caches and then added a distributed cache because local caches only helped the node that created them (ClickHouse blog, July 2025); affinity is the cheaper fix for that same problem.
- Local-disk deployments keep working: the "object store" is a `LocalFileSystem` path and the cluster is one node. A shared-nothing multi-node mode on local disks is not a goal. Multi-node requires shared object storage.

### 5. Ingest path

| Path | Durability point | Visibility | Use |
|------|------------------|------------|-----|
| Bulk (`COPY`, INSERT over a size threshold, INSERT...SELECT) | Part file durable in object store, then manifest commit | At commit, atomic | Most analytical loads. No WAL needed because the commit is the durability point |
| Small insert | WAL record fsynced, then ack | After flush to a part (seconds), like ClickHouse async inserts | Application inserts, many small writers |

Design:
- **Write buffer (ingest role, any node):** per table, accumulates Arrow batches; flushes on size (e.g. 64 to 256 MiB), age, or memory pressure. Rows in the buffer are not queryable by other nodes in v1. Queryability of the buffer (InfluxDB 3 queriers ask ingesters for unpersisted data; GreptimeDB reads memtables) is a v1.x feature because it needs a query-time fan-out to ingest nodes and a staleness contract.
- **WAL:** simplest correct v1: local-disk segment files with group-commit fsync, replayed on restart. Weakness: node loss loses unflushed data. Two upgrade paths seen in the field: InfluxDB 3 Core writes WAL to object storage once per second before ack (higher latency, survives node loss), and GreptimeDB offers a Kafka remote WAL so a region can fail over without the original disk. Recommendation: local WAL in v1 with documented loss window equal to node disk loss; object-store WAL segments as the cluster-grade option. Do not introduce Kafka as a dependency.
- **Ownership:** no sharded region ownership in v1. Any ingest node may write parts for any table; correctness comes from CAS commits. This is the ClickHouse SharedMergeTree/Databend model (stateless writers, shared metadata) and avoids GreptimeDB's region-lease and failover machinery. Revisit if per-partition ordering or primary-key dedup becomes a requirement.
- **Parts per commit:** too many small parts hurts reads ("too many parts" in ClickHouse). Admission on part count per partition: delay or reject inserts past a threshold, and let the merger catch up.
- **Merger:** a role holding a lease per table partition. Merge policy by size tiers within partition; throttle IO and CPU with its own workload group so it cannot starve queries. Merged parts keep sort order, so merge is a k-way merge of sorted inputs.
- **Crash safety:** WAL replay at startup, orphan part GC (parts on object store not in the manifest and older than a grace period), and crash-injection tests at each commit step (gap named in CONCERNS).

### 6. Resource management

DataFusion facts (verified): the pool only tracks reservations made by memory-heavy operators; streaming intermediates are not tracked; `GreedyMemoryPool` is first come first served, `FairSpillPool` divides memory among spilling operators, `TrackConsumersPool` wraps another pool for diagnostics; an operator whose reservation fails must spill or error. DataFusion docs describe a pool as able to control memory across tenants in one process. No per-query cap or admission control exists in DataFusion (search found none); an in-flight DataFusion PR (#22035) explores nested sub-pools, not merged as of this research.

Design:
```
NodePool (≈75% of cgroup memory minus block-cache budget)
 └─ WorkloadGroupPool  (limit or share per group: etl, bi, adhoc, merge)
     └─ QueryPool      (per query id; hard cap; wraps FairSpillPool semantics)
```
- Implement as a custom `MemoryPool` whose `try_grow` checks the query cap, then the group cap, then the node pool, and attributes failures to the query id. A query gets its own `RuntimeEnv` (or `TaskContext` with a per-query pool) instead of sharing the global one. Workers create the per-query pool lazily when the first task of a query arrives, keyed by `TaskKey`'s query id.
- **Admission control** at the coordinator, before execution: per workload group concurrency limit and memory estimate; queue with timeout; reject with a clear SQLSTATE (53200 out of memory / 53300 too many connections) on overflow. Initial estimate from plan statistics (blocking operators times width), corrected by observed peaks in `query_history()`. Cluster-wide aggregation of node pool use is v1.x. Start with coordinator-local admission plus worker-side per-query pools as the hard backstop.
- **Workload groups:** map user or role (and later session `SET`) to a group; config in TOML for v1, `CREATE WORKLOAD GROUP` later. Groups also govern merger and ingest flushes.
- **Spill in every operator:** the largest gap. Custom operators today either run or fail with resources-exhausted. Options per operator, in order of preference: (a) partition-spill (grace-style) on reservation failure: partition input by hash into spill files and process partition by partition, for `IntegerGroupByExec`, `SetAntiJoinExec` and `DistinctCountExec`; (b) for `ParallelMergeExec`, fall back to the stock merge (already does). A "retry with the stock plan" fallback is only safe **before the operator has consumed input**, so use it for the up-front reservation (build side, key set sizing), and use partition-spill after that. Disk quota (`max_spill_mb`) and spill dir health must be per-query and per-node.
- Also lower `target_partitions` memory multiplication (CONCERNS: full_sort 5 GB vs 1.2 GB) as part of the same work. Distribution multiplies this problem, because each worker runs per-query pools concurrently.

## Single-Node Refactors That Gate Everything

| # | Refactor | Why it gates | Touches |
|---|----------|--------------|---------|
| 1 | **`MetaStore` trait replacing `catalog.toml`** and the `tokio::sync::Mutex` in `Storage`; versioned on-disk format | All cluster state, snapshots, mutations and merges need CAS commit and an upgradeable format. Also closes the "no versioned on-disk format" gap | `storage.rs`, `engine.rs` startup, `config.rs` `tables` |
| 2 | **Move DDL/DML out of the `Storage::run` interception.** Express writes as plan nodes or `TableProvider` hooks (`insert_into`; also `delete_from`/`update` where DataFusion 56 offers them: MEDIUM, verify) and a coordinator-level command layer for DDL | In a cluster the process-local `Storage::run` cannot see the cluster. DML must run as distributed plans (INSERT...SELECT scans in parallel on workers) and commit through the MetaStore | `storage.rs`, `storage/dml.rs`, `storage/managed.rs`, `engine.rs::run`, `server.rs::execute` |
| 3 | **Hierarchical memory pool + per-query `RuntimeEnv`/`QueryContext` with a query id** | Worker execution, admission control, workload groups and spill all need it. `Engine::new_session` currently shares one `RuntimeEnv`. Query id must also reach logs and cancel | `engine.rs::runtime_env`, `new_session`, `server/cancel.rs`, `server/activity.rs` |
| 4 | **Snapshot-pinned scans:** `ManagedTable` reads a version (part list) given at planning instead of a swappable generation directory under an `RwLock` | Workers must read exactly what the coordinator planned. Removes the `RwLock` swap protocol | `storage/managed.rs` |
| 5 | **Custom operator serialization + context-only runtime access** (`PhysicalExtensionCodec`, no captured pool/handles) | Required for any operator to run on a worker | `engine/*.rs` |
| 6 | **Structured logging/tracing with query id** (replace `eprintln!`) | Cannot debug a multi-node query without it | repo-wide |
| 7 | **Cluster config:** node roles, advertised address, meta peers, worker discovery; keep `deny_unknown_fields` | New section in `config.rs`; do not overload `server` | `config.rs`, `main.rs` |
| 8 | Split `server.rs` (1804 lines); move `bench.rs` out of the library | Not a gate for correctness, but every phase above edits `server.rs` | `server.rs`, `bench.rs` |
| 9 | Hardening already known (connection limits, auth defaults) | Coordinators will be network-exposed; internal worker/meta ports need mTLS | `server.rs`, `server/auth.rs`, `server/tls.rs` |

Not in the gate list because it is low risk: the pgwire front end, `BlockCache` core, Iceberg reader, and `engine/keys.rs`.

## Suggested Build Order and Dependencies

```
P0 Foundations (single node, no cluster)
   ├─ 3 per-query pool + query id + tracing (6)
   ├─ 1 MetaStore trait + local impl + on-disk format version
   └─ 5 operator codec + context-only runtime access
        │
        ├──────────────────────────────┐
        ▼                              ▼
P1 Storage engine (single node)    P2 Distributed read, static workers
   ├─ 4 snapshot-pinned scans         ├─ worker role + datafusion-distributed spike
   ├─ part format + manifest          ├─ distribute over EXTERNAL Parquet/Iceberg
   ├─ write buffer + WAL + flush      │   (needs no storage engine)
   ├─ merger, deletion-vector DML     ├─ operator-by-operator distributed rules + tests
   ├─ 2 DDL/DML off Storage::run      ├─ cache-affinity task assignment
   └─ crash-injection tests           └─ cancel/timeout propagation, mTLS
        │                              │
        └──────────────┬───────────────┘
                       ▼
P3 Cluster metadata and managed tables on object store
   ├─ Raft MetaStore (3 nodes), worker discovery/membership via MetaStore
   ├─ parts on object store; distributed scan of managed tables
   └─ DDL propagation and schema/version caching on coordinators
                       │
                       ▼
P4 Distributed write, merge and governance
   ├─ ingest role on any node, merger leases, part-count backpressure
   ├─ workload groups + admission control cluster-wide
   ├─ query retry on worker loss, rolling restart
   └─ Iceberg metadata projection (publisher)
```

Ordering rationale:
- **P0 before everything:** items 1, 3 and 5 are prerequisites of both P1 and P2. Doing the per-query pool and spill work early also advances the existing production-safety goal and the "full_sort memory" gap.
- **P1 and P2 are independent and can run in parallel.** P2 against external Parquet/Iceberg needs no new storage, so it de-risks the largest unknown (custom operators under distribution) early. It also yields a shippable "distributed over your lakehouse data" milestone.
- **P3 needs both:** a cluster MetaStore is only useful when parts exist (P1) and workers exist (P2). Do not build Raft before the single-node trait has been exercised by the storage engine, because the trait's shape will change.
- **P4 last:** distributed ingest, workload groups across the cluster, and the Iceberg projection depend on everything before them.
- **Benchmarks:** the ClickHouse comparison is single node. Run it after every phase and treat any single-node regression from the new abstractions (pool hierarchy, snapshot pinning) as a blocker. Distributed benchmarks come after P2.

Research flags:
- P2: needs a hands-on spike (custom operators under datafusion-distributed, `IntegerGroupBy` partial mode, statistics availability for `TaskEstimator`). Highest uncertainty.
- P1: needs deeper research on part layout (row group size, sort key statistics, skip index sidecar), merge policy, and DataFusion 56 `TableProvider` DML hooks.
- P3: needs a Raft library evaluation (`openraft` maturity, snapshotting, upgrade story).
- Standard patterns, unlikely to need research: P0 pool hierarchy (custom `MemoryPool` trait), tracing, admission queue.

## Patterns to Follow

### Pattern 1: Ship the plan, not the table
Coordinator resolves table names to a pinned snapshot and embeds part lists and statistics in the scan nodes. Workers never query the MetaStore. Keeps workers stateless and the MetaStore load independent of query rate.

### Pattern 2: Immutable files, CAS commits
Every file written is never modified. State changes are manifest commits with an expected version. Crash safety reduces to "orphan files are garbage" plus WAL replay.

### Pattern 3: One binary, roles by config
Same code path in single-node and cluster. A single node is a cluster of one with the local `MetaStore`.

### Pattern 4: Statistics-gated operators with a memory-aware fallback
Already used in siltdb. Extend: the gate uses the per-query pool and per-task row count, and every gated operator has spill (not just a gate).

## Anti-Patterns to Avoid

### Anti-Pattern 1: Iceberg as the hot-path metadata store
**What:** one Iceberg commit per insert batch. **Why bad:** manifest list rewrites, contention, small file explosion. **Instead:** own manifest in a CAS store, Iceberg metadata as an async projection.

### Anti-Pattern 2: Rerunning siltdb optimizer rules independently on every worker
**What:** each worker re-plans its stage fragment. **Why bad:** statistics differ per task, the plan can diverge from what the coordinator tested, and rules like `IntegerGroupBy` that rewrite across partial/final boundaries break. **Instead:** optimize once on the coordinator, ship the serialized plan.

### Anti-Pattern 3: A process-global singleton memory pool in a worker
**What:** one pool for all queries. **Why bad:** one query exhausts everyone's memory; no attribution. **Instead:** the pool hierarchy above.

### Anti-Pattern 4: Per-query MetaStore round trips from workers
**Instead:** Pattern 1.

### Anti-Pattern 5: Sharded region ownership in v1
**What:** GreptimeDB-style regions with leases and failover. **Why bad:** large control-plane build (failover, rebalancing) before there is a single-writer ordering requirement. **Instead:** stateless writers plus CAS, add ownership only when a feature needs it.

### Anti-Pattern 6: Making the pgwire layer cluster-aware
**What:** teaching `server/*` about workers. **Instead:** the coordinator is the pgwire front end and sees only `Engine`; cluster logic lives behind the facade.

## Scalability Considerations

| Concern | 1 node, 10s of GB | 3-10 nodes, TBs | 50+ nodes, 100s of TB |
|---------|-------------------|-----------------|------------------------|
| Metadata | Local `MetaStore` | 3-node Raft; part manifests cached on coordinators | Manifest size per table grows with part count: need merger pressure and manifest sharding by partition |
| Shuffle | None | Arrow Flight shuffle; no spill of shuffle data, so exchange memory needs backpressure | Large shuffles need spilled or materialized shuffle; datafusion-distributed has no materialized intermediates (Ballista does), likely the first hard limit |
| Query concurrency | Admission queue | Admission on coordinator; multiple coordinators behind a load balancer (stateless apart from sessions) | Dedicated coordinator tier, workload isolation by worker pools |
| Cache | Block cache | Affinity routing | Cache warmup and rebalancing on membership change |
| Failure | Restart | Query restart on worker loss | Task-level recovery would need Ballista-class materialization |

First bottleneck in practice: small-part explosion and merge lag (ingest outpacing merges), not query fan-out.
Second: coordinator head stage (final merge or large result serialization through pgwire), as the coordinator is single-threaded per result stream.

## Integration Points

### External Services

| Service | Integration Pattern | Notes |
|---------|---------------------|-------|
| S3/GCS/Azure | `object_store` (already used) via `CachingObjectStore` | Conditional PUT only needed for optional object-store `MetaStore` |
| Iceberg REST catalog | Existing `RestCatalog` read path | Later: publisher writes metadata for siltdb-owned tables |
| Prometheus / tracing | `/metrics` plus structured logs | Add per-node, per-query-group and merge/ingest metrics |
| BI tools/drivers | pgwire | Unchanged; Flight SQL optional later |

### Internal Boundaries

| Boundary | Communication | Notes |
|----------|---------------|-------|
| Coordinator to Worker | gRPC/Arrow Flight via datafusion-distributed; mTLS | Plan, cancel, status, result streams |
| Worker to Worker | Arrow Flight (shuffle) | Needs connection pooling (Ballista hit port exhaustion without it, 54.1.0 notes) |
| Engine to MetaStore | Trait calls (in-process or Raft client) | Only coordinator, ingest and merger call it |
| Ingest/Merger to object store | `object_store` direct | Multipart upload, retry, orphan GC |
| Engine to resources | `QueryContext` carrying pool, query id, group | One entry point, replaces global `RuntimeEnv` |

## Sources

- datafusion-distributed 6.0.0 (docs.rs, fetched): https://docs.rs/crate/datafusion-distributed/latest : version, ^56 DataFusion, no coordinator/worker split. Confidence MEDIUM.
- datafusion-distributed README and 2.0.0 API docs (fetched): https://github.com/datafusion-contrib/datafusion-distributed , https://docs.rs/datafusion-distributed/2.0.0/datafusion_distributed/ : `NetworkBoundary`, `NetworkShuffleExec`, `TaskEstimator`, `DistributedCodec`, restart-on-failure limit. Confidence MEDIUM (API may have changed by 6.0.0; guide pages for stage internals returned 404).
- Ballista 54.1.0 release post (fetched): https://datafusion.apache.org/blog/2026/08/09/datafusion-ballista-54.1.0 ; releases index (search): 53.0.0 AQE, 54.0.0, 55.0.0 listed. Confidence MEDIUM.
- ClickHouse SharedMergeTree docs: https://clickhouse.com/docs/cloud/reference/shared-merge-tree ; "No more disks" stateless compute: https://clickhouse.com/blog/clickhouse-cloud-stateless-compute . Confidence MEDIUM-HIGH (vendor docs; merge scheduling detail not retrieved).
- InfluxDB 3 storage engine: https://docs.influxdata.com/influxdb3/clustered/reference/internals/storage-engine/ ; system architecture blog https://influxdata.com/blog/influxdb-3-0-system-architecture . Confidence MEDIUM-HIGH.
- GreptimeDB architecture and remote WAL: https://docs.greptime.com/user-guide/concepts/architecture/ , https://docs.greptime.com/user-guide/deployments-administration/wal/remote-wal/configuration.md . Confidence MEDIUM.
- Databend architecture and Fuse engine: https://docs.databend.com/guides/how-databend-works/how-databend-fuse-engine-works ; secondary blogs. Confidence MEDIUM-LOW on details.
- Apache Iceberg Rust 0.10.0 release: https://iceberg.apache.org/blog/apache-iceberg-rust-0.10.0-release/ : write-conflict validation groundwork, no compaction confirmed. Confidence MEDIUM.
- DataFusion MemoryPool docs: https://docs.rs/datafusion-execution/latest/datafusion_execution/memory_pool/trait.MemoryPool.html ; nested pool exploration PR #22035. Confidence HIGH for pool semantics; absence of per-query cap/admission control is a "not found" finding (MEDIUM).
- Not verified in this session (training knowledge, LOW): openraft maturity, `object_store` conditional-put support level, DataFusion 56 `TableProvider::delete_from`/`update` availability, Context7 was unavailable (connection closed), so no library docs were checked through it.

---
*Architecture research for: distributed OLAP database on DataFusion (siltdb v1)*
*Researched: 2026-12-13*
