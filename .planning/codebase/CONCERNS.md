# Codebase Concerns

**Analysis Date:** 2026-12-13

Scope: ~22k lines of Rust (`src/`), DataFusion 56, `pgwire` 0.42, tagged v0.1.0-experimental. Findings are from code reading; benchmark figures (peak memory) come from the task brief and were not re-measured.

## Correction to a Stated Assumption

**"Read-only, no writes of its own" is not accurate.**
- Managed tables support `INSERT`, `COPY ... FROM STDIN`, `DELETE`, `UPDATE`, and background compaction (`src/storage/managed.rs`, `src/storage.rs`, `src/server/copy.rs`, `tests/dml.rs`). Files live on local disk in "generation" directories.
- Only Iceberg tables are read-only (`src/iceberg.rs`, README "Limitations"). External object-store tables are read plus `COPY ... TO` export.
- Consequence: durability, crash recovery and write concurrency are real concerns (see Fragile Areas), not out of scope.

## Tech Debt

**Custom operators cannot spill:**
- Issue: `IntegerGroupByExec` (`src/engine/integer_group_by.rs`), the distinct-count operators (`src/engine/distinct_count_exec.rs`, `src/engine/distinct_counts.rs`), `SetAntiJoinExec` (`src/engine/anti_join.rs`) and `parallel_merge` (`src/engine/parallel_merge.rs`) hold state in memory, drawn from the pool via `MemoryConsumer`/`try_resize`. When the pool is exhausted the query fails with a resources-exhausted error; no spill path exists. The module doc of `integer_group_by.rs` states this explicitly.
- Mitigation present: the planner only picks these operators when statistics bound the group count (key range or row count). If statistics are missing or wrong (stale Parquet footers, Iceberg bounds), the guard fails and queries can error instead of degrading. `parallel_merge` falls back to the plain streaming merge when the pool cannot give it room.
- Impact: queries that a spilling DataFusion plan would finish fail under `engine.memory_limit_mb`; the failure mode depends on planner estimates.
- Fix approach: make each operator fall back to the stock DataFusion plan at runtime on `try_grow` failure (as `parallel_merge` does), or implement spill-to-`spill_dir` for the shard tables.

**High memory footprint vs ClickHouse:**
- `full_sort` ~5 GB vs 1.2 GB and `group_by_high_card` 3.6 GB vs 1.4 GB at 50M rows (task brief; see `docs/benchmark-comparison.md`, `src/bench.rs`, `tests/bench.rs`).
- Likely causes: Arrow row conversion in sorts (`OwnedRow`/`Rows` in `src/engine/parallel_merge.rs` holds sorted input plus converted keys), `target_partitions` = all cores multiplying per-partition buffers (`src/engine.rs` ~line 308), FairSpillPool dividing memory per operator.
- Fix approach: bound per-partition buffers, sort with spill by default for large inputs, measure with `Engine::memory_peak()` (`src/engine.rs`). Note the pool tracks only reserved memory; untracked allocations (Arrow buffers from scans, row converters, the block cache) are not counted, so real RSS exceeds the pool.

**Large, multi-purpose files:**
- `src/server.rs` (1804 lines), `src/engine/integer_group_by.rs` (1573), `src/server/copy.rs` (1475), `src/cache.rs` (1229). `src/bench.rs` (1009 lines) is shipped inside the library/binary.
- Fix approach: split `server.rs` (handlers, timeout logic, session settings) and move `bench.rs` behind a feature or into `tests/`/`benches/`.

**Query rewriting by string/AST hacks for PostgreSQL compatibility:**
- Files: `src/server/rewrite.rs` (936 lines), `src/server/catalog.rs`, `src/server/catalog/tables.rs`, `src/server/catalog/functions.rs`. Emulated `pg_catalog` and function shims; `version()` lies about being PostgreSQL (README). Each new client/driver (BI tools, ORMs) tends to need another rewrite.
- Impact: brittle compatibility; untested clients are listed as such in the README.

**Hand-written prefetch intrinsics:**
- `src/engine/keys.rs` lines ~355-372 use `unsafe` inline asm (`prfm`) on aarch64 and `_mm_prefetch` on x86_64. This is the only `unsafe` in the tree, with SAFETY comments; low risk, but inline asm is arch-specific and untested on other targets (they fall through to a no-op).

## Known Bugs

None confirmed by code reading. The `todo`/`FIXME`/`HACK` grep over `src/` found no markers.

## Security Considerations

**Trust (no auth) when no users configured:**
- Risk: `server.users` empty means every client is accepted without a password (`src/server/auth.rs` `Startup::new` returns `Mode::Trust`; `src/config.rs` ServerConfig doc). Default bind is `127.0.0.1`, which limits exposure, but setting `host = "0.0.0.0"` (as a container will, see `Dockerfile` `EXPOSE 5432`) silently yields an open database with write access to managed tables.
- Recommendation: refuse to start (or warn loudly) when binding a non-loopback address with no users; require an explicit `allow_anonymous` flag.

**TLS optional, plaintext accepted by default:**
- `tls_required` defaults to `false` (`src/config.rs`); a server with a certificate still accepts plain connections (README). SCRAM protects the password but not query data. `SCRAM-SHA-256-PLUS` channel binding is offered only on TLS (`src/server/auth.rs`).
- Recommendation: default `tls_required = true` whenever users are configured on a non-loopback host.

**Plain-text passwords in config:**
- `UserConfig.password` accepts plaintext in the TOML (`src/config.rs` ~231; `siltdb.example.toml`). Hashed alternative exists (`password_hash`, `siltdb hash-password`). Debug output redacts both (`src/config.rs` ~248). Object-store and Iceberg REST credentials also live in the config file; keep it mode 0600 and prefer env/IAM roles.

**Coarse authorization:**
- Only a per-user `read_only` flag exists (`src/server.rs` ~600); no roles, GRANT, or per-table access. Non-read-only users see every user's statements via `running_queries()`/`query_history()` (`src/server/activity.rs`). `log_queries` writes statement text, possibly with sensitive literals, to stderr (`src/config.rs`).

**Unauthenticated, unencrypted metrics endpoint:**
- `src/server/metrics.rs` serves `/metrics` and `/health` over plain HTTP on `host:metrics_port` with no auth. It has a request-size cap (8 KiB) and a timeout, which is good, but exposes query/connection/memory telemetry to anyone who can reach it.

**No connection limits or brute-force protection:**
- `src/server.rs` accept loop (~line 190-240) spawns one task per connection with no cap, no per-IP limit, no pre-auth/startup timeout visible, and no SCRAM attempt throttling. Many idle sockets can exhaust file descriptors/memory (accept errors are only logged and the loop `continue`s immediately, which can busy-spin on EMFILE). Also each connection runs a 1-per-interval disconnect poll.
- Recommendation: add `max_connections`, a startup/auth timeout, and a short sleep on accept errors.

**Cancel keys:**
- `src/server/cancel.rs` keys cancel requests by `(pid, secret_key)` from `RandomPidSecretKeyGenerator`; strength depends on pgwire's generator. Cancel requests are unauthenticated by protocol design (as in PostgreSQL).

**No per-query resource governance beyond memory and timeout:**
- `statement_timeout_secs` defaults to `0` (unlimited) (`src/config.rs`). No per-user/query concurrency limits, no row/result-size caps; `COPY TO` and large unbounded portals (`src/server.rs` ~1469) can stream large results.

**Arbitrary paths / external tables:**
- `CREATE EXTERNAL TABLE` and `COPY ... TO` are routed through `object_store` with local `fs` enabled (`Cargo.toml` features `fs`). Any non-read-only user can reference arbitrary local paths readable by the server process and write exports to writable paths. Not path-sandboxed (verify in `src/storage.rs`/`src/server/copy.rs` before exposing to untrusted users). The Docker image runs as non-root `siltdb` user (`Dockerfile`), which helps.

## Performance Bottlenecks

**Sort and high-cardinality aggregation memory:** see Tech Debt above. Both use the full pool before failing/spilling.

**Single memory pool across all sessions:**
- `FairSpillPool` over one `RuntimeEnv` shared by all sessions (`src/engine.rs` `runtime_env`, `Engine::session`). One large query can push others into "resources exhausted"; no per-session or per-user quota. Default pool is a fixed fraction of system/cgroup memory (`DEFAULT_MEMORY_FRACTION`, `default_memory_limit`); non-pool memory (cache, buffers) is unbounded relative to it, so OOM-kill is possible before the pool errors.

**Block cache:**
- `src/cache.rs` (1229 lines) is a custom memory+disk block cache over `ObjectStore`; defaults `disk_mb = 10240`, `block_kb = 1024`. Correctness hinges on invalidation (see Fragile Areas); has no concurrent-read coalescing concerns verified.

**Planner reliance on statistics:** custom operators depend on min/max/row-count statistics; Iceberg/external tables without them fall back to the stock path with unknown memory behaviour.

## Fragile Areas

**Managed-table write path and crash safety:**
- Files: `src/storage/managed.rs`, `src/storage.rs`, `src/storage/durable.rs`.
- Why fragile: generation directory swap on compaction/`DELETE`/`UPDATE`; an `RwLock` where inserts hold it shared and replacers exclusive; reliance on `sync_all` of files/dirs and rename ordering; orphan cleanup on startup ("left by a crash mid-statement", `src/storage.rs` ~199). No write-ahead log, no transactions across statements, no multi-statement atomicity. `UPDATE`/`DELETE` rewrite whole generations (cost proportional to table size).
- Safe modification: keep every change behind `durable::` helpers; add crash-injection tests (none seen in `tests/dml.rs`).

**Poisoned-lock handling:** `PoisonError` is imported in `src/storage/managed.rs`; verify all `RwLock` users recover consistently, since a panic mid-swap could leave a generation inconsistent.

**Operator lifetime/reservation accounting:**
- `src/engine/anti_join.rs`, `src/engine/integer_group_by.rs`: manual `reservation.try_resize`, `free()`, shared `Shard` structures across tasks (`SpawnedTask`). Mistakes cause leaked reservations (pool shrinks permanently) or under-counting (OOM). Covered by unit tests inside the modules but not by memory-limit integration tests.

**Panics:**
- ~227 `unwrap()/expect()/panic!/unsafe/TODO` hits in `src/` by a coarse grep, but the large majority are in `#[cfg(test)]` code (e.g. `src/cache.rs` 830+). Production code uses `unwrap_or(NonZeroUsize::MIN)` patterns instead of unwraps (`src/engine.rs`, `src/config.rs`). Panic in a spawned connection task kills only that connection (tokio::spawn), but a panic while holding a lock or inside the custom operators' spawned tasks is the risk; no `catch_unwind` or panic hook configured. Re-run `grep -n "unwrap()\|expect(" ` limited to non-test code before relying on this.

**Postgres protocol surface:**
- `src/server/types.rs` (946 lines) maps Arrow types to pg wire types; `src/server/copy.rs` parses COPY options by hand. Binary COPY TO is unsupported (`copy.rs` ~178). Edge cases (large decimals, timestamps with tz, nested types) rely on `tests/pg_clients` coverage only.

**Iceberg reader:**
- `src/iceberg.rs`, `src/iceberg/*`: ORC/Avro data files refused; struct-field renames refused; equality-delete values held fully in memory per query (README); credentials vended by REST catalogs ignored; table-by-location picks newest metadata file which may be an uncommitted write.

## Scaling Limits

**Single node, single process:**
- No replication, sharding, distributed execution, or HA. Capacity bounded by one machine's memory and cores; `target_partitions = 0` means all cores.
- ClickHouse-class workloads (billions of rows, concurrent high QPS) need spill-capable operators, admission control, and a real storage engine.

## Dependencies at Risk

**DataFusion 56 / Arrow:** `datafusion = "56"` is a fast-moving major-version dependency; custom `ExecutionPlan` implementations and physical-optimizer rules (`src/engine/*.rs`) depend on unstable internal APIs (`MemoryPool`, `HashJoinExec`, `ProjectionExec`, `ConfigOptions`) and break on most upgrades. Budget time for each bump.

**`pgwire` 0.42 (`default-features = false`, `server-api-aws-lc-rs`):** pre-1.0, API churn; auth (SCRAM/SASL), cancel and TLS flows are built on it (`src/server/auth.rs`, `src/server/cancel.rs`, `src/server/tls.rs`). Also pulls `aws-lc-rs` (C build dependency; affects cross-compilation).

**Other pre-1.0/new majors:** `object_store` 0.14, `reqwest` 0.13, `apache-avro` 0.23, `roaring` 0.12, `sysinfo` 0.40 (cgroup detection is used for the memory default), `base64` 0.23. Edition 2024 with `rust-version = "1.95"`; CI uses `dtolnay/rust-toolchain@stable` (not pinned to the MSRV).

**Supply chain:** `Cargo.lock` is present; CI (`.github/workflows/ci.yml`) runs fmt, clippy, test only: no `cargo audit`/`cargo deny`, no MSRV job, no release/packaging pipeline.

## Missing Critical Features (vs a production OLAP database)

- **Ingest and storage engine:** no ClickHouse-style MergeTree (sorted parts, background merges, TTL, partitioning, skip indexes, projections/materialized views). Tables are plain Parquet generations; `UPDATE`/`DELETE` rewrite files.
- **Durability/transactions:** no WAL, no multi-statement transactions, no isolation guarantees beyond snapshot-at-scan on generation swap.
- **Spill for custom operators** (above); no query admission control, queues, or priorities; no per-user quotas or resource groups.
- **Access control:** no roles/GRANT/row policies; no audit log beyond optional stderr query log.
- **Operability:** no hot config reload, no backup/restore tooling, no online schema evolution documented, no structured/JSON logging (logs are `eprintln!` throughout, e.g. `src/server.rs`), no tracing/OpenTelemetry. Metrics are basic Prometheus (`src/server/metrics.rs`).
- **Protocol:** PostgreSQL wire only; no HTTP/native protocol, no Arrow Flight; limited prepared-statement/driver coverage (README lists untested tools).
- **Formats/catalogs:** Parquet only; Glue/Hive catalogs unsupported; no Iceberg writes.
- **Stability labelling:** v0.1.0-experimental; no versioned on-disk format or migration story for managed-table directories.

## Test Coverage Gaps

**Memory-limit and OOM behaviour:**
- What's not tested: end-to-end failure modes when a custom operator hits the pool limit, spill-dir exhaustion (`max_spill_mb`), cgroup-limit detection.
- Files: `src/engine.rs`, `src/engine/*.rs`; tests in `tests/sql.rs`, `tests/bench.rs`.
- Priority: High.

**Crash/recovery of managed tables:**
- What's not tested: kill -9 mid-INSERT/compaction/UPDATE, recovery of orphaned generations.
- Files: `src/storage.rs`, `src/storage/managed.rs`, `tests/dml.rs`, `tests/storage.rs`.
- Priority: High.

**Server hardening:**
- What's not tested: connection floods, slow-loris during startup, malformed startup/COPY streams, oversized messages, many concurrent cancels.
- Files: `src/server.rs`, `src/server/copy.rs`, `src/server/cancel.rs`, `tests/server.rs`.
- Priority: Medium-High (needed before any non-loopback exposure).

**Concurrency:** no loom or stress tests for the sharded shared state in operators and the `ManagedTable` lock protocol. Priority: Medium.

**Fuzzing / differential testing:** none seen; custom operators are validated against stock DataFusion only by example tests. Add randomized comparison against the unmodified plan. Priority: Medium.

**CI breadth:** Linux-only CI; macOS/aarch64 (where the asm prefetch path is the primary dev target) and x86_64 differ in code path. Priority: Low-Medium.

---

*Concerns audit: 2026-12-13*
