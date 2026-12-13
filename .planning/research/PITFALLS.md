# Pitfalls Research

**Domain:** Production distributed OLAP database built on Apache DataFusion (Rust), Postgres wire front door, open-format storage, benchmark-led positioning against ClickHouse
**Researched:** 2026-12-13
**Confidence:** MEDIUM overall. Context7 was unavailable and no live web verification was done in this run. Everything below comes from training knowledge of public post-mortems, docs and project histories, cross-checked against siltdb's own CONCERNS.md and TESTING.md. Claims about specific companies or dates are tagged LOW where they rest on memory of news or blog posts. Treat named incidents as pointers to re-verify, not as citations.

siltdb context that shapes the ranking (from PROJECT.md / CONCERNS.md / TESTING.md): 22k lines of Rust, v0.1.0-experimental, single node, custom operators that cannot spill, differential testing only by hand-written example, no sqllogictest, no fuzzing, no crash-injection tests, benchmarks run on a noisy dev Mac, DuckDB already about 2x faster than both siltdb and ClickHouse on the in-house suite, and a v1 bar that stacks four large goals (production-safe, beats ClickHouse, own storage, distributed) on a small team.

---

## Critical Pitfalls

### Pitfall 1: A custom operator or optimizer rule returns a wrong result that nothing catches

**What goes wrong:**
A hand-written `ExecutionPlan` or physical-optimizer rule silently returns wrong rows, wrong counts or wrong NULL handling on a data shape nobody tested. Wrong results are the one failure that destroys the stated core value ("never returns a wrong result"), and they are invisible to users until a dashboard disagrees with another system.

**Why it happens:**
- Every custom operator re-implements semantics that stock DataFusion already got right after years of bug reports: three-valued logic, NULL keys, NOT IN versus NOT EXISTS, empty input, duplicate keys, overflow, signed/unsigned edge cases.
- siltdb-specific high-risk spots: `SetAntiJoinExec` (NOT IN with a NULL on either side must yield zero rows, NOT EXISTS must not; an anti join on a "single integer key" is only valid for the NOT EXISTS/EXCEPT-like forms plus careful NOT IN handling), `IntegerGroupByExec` (key-range arithmetic `max - min` overflowing i64, ranges derived from stale Parquet footers or Iceberg bounds after DELETE/UPDATE, NULL group, -0.0/NaN if floats ever reach it), count-distinct rewrites (NULL exclusion, multi-column distinct where one column is NULL), `parallel_merge` (sort stability, NULLS FIRST/LAST, collation, descending nulls, Arrow `RowConverter` options).
- Statistics-gated operators are only as right as the statistics. Footer min/max can be truncated for strings, absent, or from before an UPDATE.
- Example-based tests that include "NULLs, negative values, values past 32 bits, duplicates" (TESTING.md) are a good start but cover the cases the author thought of.

**How the leaders catch it (copy these):**
- DataFusion: sqllogictest (`.slt`) corpus run on every PR, plus dedicated randomized fuzz suites (aggregate fuzz, join fuzz, sort fuzz, window fuzz) that compare an optimized path against a reference path with random batch sizes and random data. It also runs TPC-H/TPC-DS plan and answer checks.
- DuckDB: very large sqllogictest corpus (DuckDB created the `.test` dialect usage that DataFusion's runner builds on), plus SQLancer and SQLsmith-style fuzzers run continuously; most reported logic bugs in DuckDB, SQLite, MySQL, Postgres, CockroachDB and TiDB came from SQLancer (TLP, NoREC, PQS oracles; Rigger and Su papers).
- ClickHouse: stateless and stateful SQL test suites with expected-output files, an AST fuzzer and query fuzzer in CI, a "BuzzHouse" generator (LOW confidence on exact name/date), sanitizer builds (ASan, TSan, MSan, UBSan), and Jepsen-style tests for Keeper.

**How to avoid:**
1. Make the existing "two engines, one flag" pattern the central oracle, then automate it: generate random schemas, random data (NULL-heavy, skewed, uniform, empty, single-row, all-equal, boundary integers), random batch sizes, random `target_partitions`, random memory limits, and random queries from a small grammar. Run each against flag-on and flag-off engines, compare sorted result sets. Run in CI on every PR (short budget) and nightly (long budget, seeds logged and replayable).
2. Add SQLancer-style metamorphic oracles that need no reference engine: TLP (partition a predicate into TRUE/FALSE/NULL and union), NoREC (optimized versus unoptimized formulation of the same filter), and "same query with operator forced off". These also work on the distributed path later (single-node result must equal N-node result).
3. Adopt `datafusion-sqllogictest` (siltdb already depends on DataFusion; the runner is a crate) and import DataFusion's own `.slt` files as a regression corpus where they apply. Add siltdb-specific `.slt` for every operator and every Postgres-compat behaviour.
4. Add TPC-H (all 22), TPC-DS (99) and ClickBench (43) answer-checking against DuckDB or stock DataFusion as the reference, not just "returns rows". Gate CI on the small scale factor.
5. Every operator gets a runtime precondition re-check, not only a planning-time statistics check: if the observed key falls outside the planned range, fall back or error out loudly rather than index out of range or silently wrap. Overflow-checked arithmetic on every range computation.
6. Keep every custom operator behind a flag that defaults OFF until it has survived N hours of fuzzing; ship the flag list in `EXPLAIN` so bug reports are reproducible.

**Warning signs:**
- A custom operator has fewer than about 10 unit tests per 500 lines (TESTING.md: integer_group_by has 2-4 unit tests for 1.5k lines).
- Operator correctness depends on statistics but nothing tests "statistics lie" (stale footer, after UPDATE, truncated strings).
- A benchmark win appears with no matching answer-equality check.
- Results are asserted with `assert_eq!(rendered(...))` on small hand-picked data only.

**Phase to address:** Correctness-foundation phase, before any new operator work and before the "beats ClickHouse" phase. The fuzz harness should exist before distributed execution starts, because distributed planners multiply wrong-result surface (partial aggregates, repartition, exchange).

---

### Pitfall 2: Memory blowups end in an OOM kill instead of a clean error or a spill

**What goes wrong:**
The memory pool says 75% of RAM, but RSS goes past the cgroup limit and the kernel kills the process, taking every session with it. Or one large query exhausts the shared pool and unrelated queries fail with "resources exhausted". Or a custom operator errors where stock DataFusion would have spilled.

**Why it happens:**
- DataFusion's `MemoryPool` only tracks what operators explicitly reserve. Arrow buffers from scans, `RowConverter` output, decompression buffers, Parquet page caches, the block cache (`src/cache.rs`, default 10 GB disk and a memory LRU), pgwire result buffering and allocator fragmentation are mostly untracked (CONCERNS.md says this directly). Setting the pool to 75% leaves 25% for everything untracked, which is often not enough with many partitions.
- `target_partitions = all cores` multiplies per-partition buffers; sort and group-by memory scales with cores times batch size.
- FairSpillPool divides memory across all spillable consumers; custom non-spilling operators count as unspillable, which shrinks everyone else's share and makes failure depend on plan shape.
- Spill itself can blow up: sort-merge of many spill files holds one batch per file; spill directory fills the disk (`max_spill_mb` untested).
- Distributed makes it worse: a shuffle receiver buffering partitions from N senders can exceed memory with no backpressure.
- Public precedent: DataFusion has a long tail of issues about queries exceeding the pool limit or OOM despite a configured limit; ClickHouse has `max_memory_usage`, `max_bytes_before_external_group_by`, and still fields recurring "Memory limit exceeded" and OOM reports around joins and high-cardinality GROUP BY; DuckDB added buffer-manager-managed temp spill and still documents untracked-memory caveats.

**How to avoid:**
1. Pick one policy and test it: queries either complete (possibly spilled) or fail with a clean per-query error; the process never dies. Verify it with a CI job that runs under a hard cgroup limit (`docker run --memory`) and asserts the process stays alive across a battery of adversarial queries (high-card group-by, full sort, wide join, many concurrent sessions).
2. Use a global tracking allocator (jemalloc/mimalloc with stats, or a counting wrapper) to expose true RSS versus pool in `/metrics` and to drive an admission controller. Leave much more than 25% headroom by default (start at 50-60% pool and measure).
3. Every custom operator needs a runtime fallback on `try_grow` failure (to the stock DataFusion plan or to a spilling path) before it ships on by default. Treat "cannot spill" as a blocker for default-on, not a footnote.
4. Per-query and per-user memory caps in addition to the global pool, plus admission control (queue or reject when projected memory exceeds budget).
5. Cap `target_partitions` and batch size by memory, not only by cores; fix full_sort (5 GB vs 1.2 GB) and group_by_high_card (3.6 vs 1.4 GB) before claiming parity, because memory is a headline number in competitor comparisons.
6. Test spill-dir exhaustion, and spill file counts (cap fan-in).

**Warning signs:**
- `Engine::memory_peak()` is far below container RSS in the compare script.
- Benchmarks pass only with a large `memory_limit_mb`.
- Flaky spill tests (TESTING.md notes one was already fixed).
- Reservation leaks: the pool's used bytes do not return to zero when idle.

**Phase to address:** Production-safety phase (memory and admission control), before the public benchmark phase and before distributed (shuffle backpressure depends on it).

---

### Pitfall 3: Benchmark claims that do not survive scrutiny (the claim, not the engine, becomes the story)

**What goes wrong:**
siltdb publishes "faster than ClickHouse" and is immediately challenged: wrong hardware, warm-only numbers, tuned versus untuned mismatch, a synthetic suite chosen to flatter the engine, results that vary 30% run to run, or a missing correctness check. The credibility loss is larger than any speed win, and "never returns a wrong result" is the stated core value.

**Why it happens / known history:**
- ClickBench (ClickHouse-maintained, 100M-row `hits` table, 43 queries): results are run on a defined reference machine (AWS c6a.4xlarge in the main table) with a cold run followed by two hot runs, and results carry tags such as "tuned" versus not, and storage format. Controversies are about the benchmark owner being a vendor, about engines being tuned to the 43 known queries (hand-added indexes, projections, per-query settings), about some entries using different hardware or cluster sizes, and about Parquet-single-file versus partitioned modes being compared as if equal. DuckDB, DataFusion, Umbra and ClickHouse itself all differ by large factors between the single-file and partitioned Parquet categories. (MEDIUM confidence on details; re-read the current ClickBench README rules before submitting.)
- TPC rules: results labelled "TPC-H" must follow the spec and be audited; everyone else should say "derived from TPC-H" or "TPC-H-like", state scale factor, and not use "QphH" or "Power/Throughput" terms. TPC-DS and TPC-H have a benchmarking-use clause history (DeWitt clause is in vendor EULAs, not TPC rules, but similar licence wording applies to some commercial engines: check the licence of any engine you compare against).
- Vendor comparison wars (for example the Databricks versus Snowflake TPC-DS dispute in 2021, and repeated "X is 10x faster than ClickHouse" posts that used ClickHouse default settings, a single node versus a cluster, or the wrong table engine) show that comparison against a mis-configured competitor gets publicly corrected.
- Warm versus cold: warm runs hide object-store latency, Parquet footer parsing and page-cache effects. Cold runs require dropping the OS page cache (and any siltdb block cache) between queries; engines that do their own caching make this ambiguous.
- Hardware noise: PROJECT.md already records a discarded run (load average 9 to 27, everything 3-4x slower). Laptop thermal throttling, noisy cloud neighbours, CPU frequency scaling, NUMA, and Docker CPU-shares versus pinned cores all produce spurious wins and losses.
- siltdb-specific: PROJECT.md records that custom operators win on skewed data and tie or lose on uniform near-unique keys. A synthetic star schema generated by the author is the shape most likely to favour the author's operators.
- The yardstick is also off: DuckDB is about 2x faster than both. "Beats ClickHouse" is true only on a subset; a reader will ask about DuckDB.

**How to avoid:**
1. Report ClickBench exactly per its rules on the reference instance class, using ClickHouse's published numbers or a ClickHouse re-run on the same machine, with a `tuned` tag if any per-query tuning exists. Submit to the official repo only after the community can reproduce.
2. Define the claim narrowly and verifiably: "at or ahead of ClickHouse on ClickBench hot run total, geometric mean, on instance X, version Y of both" is checkable; "faster than ClickHouse" is not. Report geometric mean and per-query, never only the sum (sums are dominated by a few slow queries, which is exactly where siltdb loses).
3. Dedicated quiet hardware or a fixed cloud instance type; record CPU model, governor, kernel, load average before and after each run; reject a run if load exceeds a threshold; use interleaved ordering (A B A B), at least 5 repetitions, report median and spread. Never benchmark on the dev Mac for published numbers.
4. Always publish cold and hot, and memory peak, and result correctness (hash of each query result compared with a reference engine).
5. Run both shape families for each custom operator (skewed and uniform; low and high cardinality) and publish the losses too; keep the statistics-gated fall-back so a loss on one shape is not a regression.
6. Put scripts, versions, configs (including ClickHouse's settings and table DDL with sort key and index choices) in the repo, one command to reproduce.
7. Add a performance-regression gate in CI on a stable runner (noise-tolerant: compare to a baseline with a tolerance band), so improvements do not silently decay.

**Warning signs:**
- A benchmark number cited that is not backed by a committed script plus a hardware description.
- Run-to-run spread above about 5% on the same machine.
- "We tuned X for this query" with no tuned tag.
- Competitor numbers copied from another source instead of re-run on the same hardware.
- The in-house suite improves while ClickBench does not.

**Phase to address:** Benchmark-methodology infrastructure phase early (needed to even measure progress), then publication phase last. Do not publish claims before correctness suites (Pitfall 1) and memory fixes (Pitfall 2).

---

### Pitfall 4: Building the distributed layer too early and too ambitiously (the Ballista trap)

**What goes wrong:**
A small team starts a distributed planner, scheduler, shuffle, catalog and metadata store at the same time as the storage engine and ends up with a distributed system that is slower than single node on every query that fits one machine, has unsolved failure modes, and delays everything else.

**Why it happens / known history:**
- Ballista (the DataFusion distributed executor, started by DataFusion's original author, donated to Apache Arrow, later split into its own repository and subproject) is the closest precedent: it went through long periods of low activity, a scheduler with pluggable state (etcd/sled/in-memory) that was later simplified, shuffle that wrote everything to disk files with limited tuning, and for years lacked mature handling of skew, fault tolerance, and custom physical operators (extension nodes need explicit serialization codecs, so every custom `ExecutionPlan` must be serializable via `PhysicalExtensionCodec` or it cannot run distributed). Activity revived later with new contributors (LOW confidence on exact dates and who). The lesson holds either way: a distributed layer is a multi-year product by itself.
- siltdb's custom operators (`IntegerGroupByExec`, `SetAntiJoinExec`, count-distinct exec, `parallel_merge`) are single-node designs. In a distributed plan each needs a partial/final split, wire serialization, and semantic equivalence across the split. Several (count distinct, anti join with a key set) need broadcast or two-phase forms that do not exist today.
- Competitor lesson: ClickHouse itself ran for years as a single-node engine with simple sharding, and the sophisticated distributed work (parallel replicas, shared storage "SharedMergeTree" in cloud) came after a large user base. Many "Rust warehouse" startups (see Pitfall 17) built the cloud architecture before product-market fit.
- Scope: shuffle skew (one hot key sends most rows to one worker), stragglers (one slow node gates every query), partial failures (a worker dies mid-query: retry the stage or fail the query?), network exchange memory (no backpressure), task scheduling with data locality, cross-node cancel, and auth propagation each take months to harden.

**How to avoid:**
1. Sequence distribution after correctness, memory safety and storage. Define the minimal distributed deliverable explicitly: for example "scatter-gather over N read-only workers with fixed partition assignment, final aggregate on the coordinator, whole-query retry on failure" and refuse stretch goals (dynamic scheduling, speculative execution, elastic autoscaling) until that is proven against the fuzz oracle.
2. Do not fork or reinvent: evaluate DataFusion Ballista and `datafusion-distributed`-style projects first and decide build-versus-adopt with a time-boxed spike. If building on them, budget for the physical-plan codec for every custom operator.
3. Make the single-node result the oracle: every distributed plan is fuzz-checked against the single-node answer with 1, 2 and 4 workers and forced skew.
4. Mitigate skew: sample or histogram keys, salt hot keys, broadcast small sides, and two-phase aggregation by default (partial aggregate before shuffle). Bound shuffle memory with credit-based backpressure.
5. Mitigate stragglers and failures with explicit, tested policies: per-task timeout, bounded retry of idempotent stages, query-level deadline, clean fail on unrecoverable loss. Test with fault injection (kill a worker mid-stage, drop packets, delay one worker 10x).
6. Keep one source of truth for cluster membership and table metadata (see Pitfall 6).

**Warning signs:**
- A distributed prototype is demoed before the single-node fuzz oracle exists.
- Any custom operator lacks a serialization codec or a defined partial/final form.
- Distributed speedup is only shown on a query that is embarrassingly parallel and uniformly distributed.
- The word "elastic" or "serverless" appears in planning docs before there is a single external user.

**Phase to address:** Distributed phase must come after correctness, storage and memory phases; start with a research spike (adopt versus build) at the beginning of the roadmap but not implementation.

---

### Pitfall 5: Ingest without crash consistency and exactly-once semantics

**What goes wrong:**
After a crash, power loss or retry, the table has duplicate rows, missing rows, a half-written part, or an unreadable directory. Or an object-store commit races and one writer's data disappears.

**Why it happens:**
- Current state (CONCERNS.md): no WAL, no multi-statement atomicity, generation-directory swap relies on `sync_all` and rename ordering, no crash-injection tests, `UPDATE`/`DELETE` rewrite whole generations.
- The fsync recipe is easy to get half-right: write temp file, `fsync` the file, `rename`, then `fsync` the parent directory. Missing the last step loses the rename on power failure on ext4/xfs. Also: on macOS plain `fsync` does not flush the drive cache (use `F_FULLFSYNC`), so a Mac dev box passes tests that Linux would not; and the 2018 PostgreSQL "fsyncgate" showed that after an `fsync` error the kernel may mark dirty pages clean, so retrying `fsync` and carrying on can silently lose data (treat fsync failure as fatal for that file/process).
- Object stores have no atomic rename and no directory semantics. S3 is strongly consistent for read-after-write since 2020 and gained conditional writes (`If-None-Match`, later `If-Match`) in 2024-2025, but GCS and Azure semantics differ, and "rename" is copy plus delete (not atomic, slow, billed). Commit protocols that assume rename (Hive-style output committers) cause famous partial-output bugs. The safe pattern is: immutable data files with unique names, then a single atomic metadata commit using compare-and-swap (a conditional put of a manifest pointer, a catalog transaction, or a Raft log).
- Exactly-once ingest requires an idempotency key per batch (client-supplied token, or content hash plus offset) stored atomically with the commit. ClickHouse's Replicated MergeTree deduplicates identical insert blocks within a bounded window (so retries after the window, or non-identical re-chunking, produce duplicates), which is a well-known operational surprise. Kafka-style sources need offset commits in the same atomic step as the data.
- Iceberg writes: optimistic concurrency means concurrent commits to the same table conflict; a compaction (rewrite) that races with a delete/upsert fails or, worse with weak validation, resurrects deleted rows. Copy-on-write rewrites of large files and merge-on-read delete files each have their own read-amplification costs, and equality deletes make readers hold sets in memory (siltdb already notes this).

**How to avoid:**
1. Before building a "real" ingest engine, write the commit protocol on paper: unit of atomicity, ordering of fsyncs, what a reader sees mid-commit, what recovery does. Prefer an append-only manifest/log with CRC-checked records and a monotonic version; readers pin a version.
2. Build crash-injection tests early: a failpoint library (or a wrapper `ObjectStore`/filesystem layer that can fail, truncate or reorder at the Nth operation) run in a loop, plus `kill -9` tests in CI, plus a "power-loss simulator" that drops un-fsynced writes (dm-log-writes/LazyFS-style, or an in-process filesystem shim). After every injected crash, assert: catalog opens, row count equals the number of acknowledged commits, no orphan files visible to queries, and recovery is idempotent.
3. Treat any fsync/rename/IO error as fatal for that table; never retry-and-continue.
4. Add an idempotency token to the insert path from day one, even for single node, so distributed retries are safe later.
5. Test on Linux ext4/xfs in CI, not only on macOS.
6. For Iceberg writes: use the catalog's CAS commit, keep operations small, retry with fresh metadata and re-validate conflicts per Iceberg spec isolation level; test concurrent compaction versus insert versus delete explicitly; never GC data files newer than the retention window or still referenced by a pinned snapshot.

**Warning signs:**
- A commit path that calls `rename` on object storage.
- Tests only exercise clean shutdown.
- No recovery-time or orphan-file metrics.
- A retry anywhere in the ingest path that is not covered by an idempotency token.

**Phase to address:** Storage-engine phase (design and crash tests before features); distributed ingest and Iceberg-write phases reuse the same commit protocol.

---

### Pitfall 6: Split-brain and ad-hoc metadata in a distributed catalog

**What goes wrong:**
Two nodes both believe they own a table or partition; both commit, and the catalog diverges (lost writes, duplicate parts, two compaction jobs merging the same files). Or coordinator state is a single file (`catalog.toml`) that cannot be shared.

**Why it happens:**
- The current catalog is a durable TOML file on one node. Extending it to many nodes tempts teams to add "a small leader election" or gossip, which are exactly the parts that need formal verification and Jepsen-style testing to be correct.
- ClickHouse historically depended on ZooKeeper for replication metadata and had to build ClickHouse Keeper (a Raft implementation) and then subject it to Jepsen tests; ZooKeeper session expiry, ephemeral nodes and metadata size caused many production incidents. This is the cost of building or operating the metadata plane.

**How to avoid:**
1. Do not write a consensus protocol. Use one of: an existing library (openraft or tikv/raft-rs, accepting the integration cost), an external system (etcd, or a catalog such as an Iceberg REST catalog or Postgres), or object-store conditional writes as the single CAS point for table metadata. For v1, prefer the last two because they remove an operations burden.
2. Make leadership fenced: every metadata write carries an epoch/version, and storage rejects stale epochs.
3. Keep metadata small and versioned; data files immutable and named by content or UUID; garbage collection is the only operation that deletes, and it runs under a single fenced owner.
4. Test partitions: a network-partition harness (toxiproxy or iptables in Docker) plus a linearizability checker (Jepsen-style or a Rust model checker such as stateright/shuttle for the protocol core) before claiming HA.

**Warning signs:** Any design doc using the words "gossip", "heartbeat timeout decides leader", or "last writer wins" for table metadata; metadata operations without a version check.

**Phase to address:** Distributed phase (design) with the catalog decision made in the storage phase so the single-node commit protocol already matches.

---

### Pitfall 7: DataFusion upgrades turn into a standing tax that stalls the roadmap

**What goes wrong:**
DataFusion ships a major version about every 4 to 8 weeks (the stated cadence is roughly monthly in recent years; the user's figure is about 6 weeks). Custom `ExecutionPlan`s, optimizer rules, `TableProvider`s and `MemoryPool` users break on most bumps (API renames, signature changes, trait method additions, `ConfigOptions`, projection and statistics API changes, Arrow major bumps in lockstep, `object_store` and `parquet` bumps). Fall behind two or three versions and the catch-up becomes a multi-week project; stay current and the team spends a recurring fraction of its time on upgrades.

**Why it happens:** The extension API is public but explicitly not stable between majors; siltdb uses internal surfaces (`HashJoinExec`, `ProjectionExec`, pool traits) and plan-shape matching in optimizer rules, which is the most fragile category.

**How to avoid:**
1. Pick a policy and write it down: for example "track every second major, upgrade within 3 weeks of release, upgrade branch kept green in CI", or "pin until a feature requires bumping". Either is fine; drift is not.
2. Run a scheduled CI job building against DataFusion `main` (or the latest RC) so breakage is seen as a small diff, not a large one.
3. Reduce the surface: match plans through downcasts and small adapters in one module; avoid depending on exact plan shapes; keep custom operators in the smallest number of files with a thin compat layer.
4. Contribute upstream when siltdb needs a hook (spill support for custom aggregates, statistics APIs). Upstreamed features stop being siltdb's maintenance burden.
5. Keep the sqllogictest and fuzz suites (Pitfall 1): they are what makes an upgrade safe to merge, since upgrades change plans and sometimes results.
6. Never fork DataFusion (already a decision); also do not vendor-patch a dependency without an upstream issue link and an expiry date.

**Warning signs:** Cargo.lock pinned to a version more than 3 majors old; `[patch]` sections; upgrade PR open more than 2 weeks; a plan-text `contains("...Exec")` assertion used as the main test.

**Phase to address:** Cross-cutting infrastructure phase (CI dependency job and upgrade policy), then recurring.

---

## Moderate Pitfalls

### Pitfall 8: pgwire pre-1.0 churn and incomplete protocol semantics
**What goes wrong:** pgwire 0.42 changes auth/SASL/cancel/TLS APIs between minors; each bump rewrites `src/server/auth.rs`, `cancel.rs`, `tls.rs`. The crate also pulls `aws-lc-rs` (C toolchain, cross-compile pain).
**Prevention:** Isolate pgwire behind a thin server-facing trait; pin minor versions in `Cargo.toml`; test protocol behaviour with real drivers in CI, not only `tokio-postgres` (Pitfall 9); fuzz the startup and COPY parsers (`cargo-fuzz`) because they accept untrusted bytes; budget upgrades like DataFusion ones. Consider whether the C dependency should be switched to `ring` or rustls's default provider if cross-compilation to musl/aarch64 releases becomes painful.
**Phase:** Server hardening phase; ongoing.

### Pitfall 9: Postgres-compatibility rabbit hole (drivers, ORMs, BI introspection)
**What goes wrong:** Every client probes a different slice of `pg_catalog`, `information_schema`, session variables and type OIDs on connect. Examples: JDBC and DBeaver query `pg_type`, `pg_attribute`, `pg_namespace`, `pg_class` with `regtype`/`oid` casts and `::regclass`; psql `\d` uses `pg_get_expr`, `array_agg` on catalogs, `pg_table_is_visible`; Tableau, Metabase, Superset, Grafana, Power BI (via Npgsql), dbt-postgres and SQLAlchemy/Django issue `SHOW`/`SET` statements (`extra_float_digits`, `application_name`, `client_encoding`, `standard_conforming_strings`, `transaction_isolation`), `BEGIN`/`COMMIT`/`ROLLBACK` that must "succeed" even though there are no transactions, `SAVEPOINT`, `LISTEN`, `SELECT pg_backend_pid()`, `current_schema()`, array and `ANY($1)` parameters, and numeric/timestamp binary formats. Prepared-statement parameter type inference and binary versus text result format codes are the most common silent break (psycopg3, pgx, asyncpg, node-postgres, Npgsql each negotiate differently). Declaring `version()` something other than PostgreSQL makes some tools disable features; claiming to be PostgreSQL makes others assume unsupported features exist (extensions, `pg_stat_*`, `RETURNING`, `ON CONFLICT`, `COPY BINARY`, advisory locks).
Precedents: CockroachDB, YugabyteDB, QuestDB, Materialize, RisingWave, Redshift and Greenplum each spent years on this; the long tail never ends.
**Prevention:** Define a compatibility tier list (psql, JDBC, psycopg2/3, asyncpg, pgx, node-postgres, Npgsql, SQLAlchemy, dbt, Metabase, Grafana, DBeaver, Superset; Tableau and Power BI later) and test each with its real driver in CI via docker-compose (capture the verbatim startup/introspection SQL as fixtures, as done for psql and JDBC, and replay it). Return honest errors (`0A000 feature_not_supported`) rather than empty or wrong catalog results. Keep a published compatibility matrix; do not promise "drop-in Postgres". Prefer making a handful of tools work well over broad shallow emulation. Replace regex/string rewrites (`src/server/rewrite.rs`) with AST-level rewrites and data-driven catalog tables, each backed by a captured-trace test.
**Phase:** Adoption/compatibility phase; start the real-driver CI harness in the testing phase.

### Pitfall 10: Small files and compaction storms
**What goes wrong:** Frequent inserts create thousands of tiny Parquet files; query planning and object-store GETs dominate; metadata (Iceberg manifests, footers) grows. Compaction fixes this but, run naively, rewrites the same data repeatedly (write amplification), saturates disk and network while queries are running, evicts the block cache, and races with writers and readers. ClickHouse documents "too many parts" errors (`parts_to_throw_insert`) as a deliberate backpressure mechanism, which is a known operational pain; LSM and Iceberg users meet the same problem as "compaction debt".
**Prevention:** Batch inserts (buffer or async insert with a flush threshold on rows, bytes, time); size-tiered or leveled merge policy with a bound on write amplification and on concurrent merge bytes; merge throttling and I/O budgets separate from query budgets; backpressure on inserts when part count exceeds a limit (fail visibly instead of degrading silently); reader pinning so a merge never deletes files that an in-flight query uses; metrics for part count, merge backlog, write amplification; invalidate and prewarm the block cache after merge deliberately. Prefer row-group sizes and file sizes appropriate for object stores (hundreds of MB files, 100k+ row groups) and test with 100k small inserts, not 10 big ones.
**Phase:** Storage-engine phase.

### Pitfall 11: UPDATE/DELETE and "row-level" features copied from OLTP expectations
**What goes wrong:** Today UPDATE/DELETE rewrite whole generations (cost proportional to table size); users coming through the Postgres door will use them like OLTP and hit timeouts, lock contention (inserts hold a shared lock, replacers exclusive) or write amplification. Mutations in ClickHouse have the same reputation (asynchronous, heavy, `ALTER TABLE ... DELETE`) and lightweight deletes came years later.
**Prevention:** Decide the model (append-mostly plus delete vectors/merge-on-read plus background rewrite) before extending features; document that this is an analytics store; apply per-statement resource limits; expose mutation progress; test mutation concurrent with reads and compaction.
**Phase:** Storage-engine phase.

### Pitfall 12: Cardinality/statistics errors steering custom operators wrong
**What goes wrong:** Statistics-gated operators are chosen on estimated group counts and key ranges; wrong estimates choose a worse operator (the integer group-by already ties or loses on uniform near-unique keys) or an unspillable one that then errors.
**Prevention:** Gate on conservative bounds only (exact min/max/row-count from validated sources, never on estimates), keep a runtime check with fallback, store per-table stats in own catalog refreshed on writes, and include "statistics missing or wrong" in the fuzz generator. A/B on at least skewed, uniform, high-cardinality and low-cardinality shapes for every operator (already a lesson in PROJECT.md; make it a gate in the definition of done).
**Phase:** Performance phase.

### Pitfall 13: Block-cache invalidation bugs that serve stale or mixed-version data
**What goes wrong:** The custom cache (`src/cache.rs`) sits between Parquet reads and the object store; if keys omit the object version/etag or invalidation misses a generation swap, queries read a mix of old and new bytes (corrupt Parquet footers or silently wrong rows), a bug class that surfaces only under concurrent writes.
**Prevention:** Key by (path, etag/version, range) so staleness is impossible rather than invalidated; verify etag on open; fuzz cache plus concurrent overwrite; bound cache memory inside the tracked budget.
**Phase:** Storage phase.

### Pitfall 14: Server hardening deferred until after exposure
**What goes wrong:** Trust auth with `0.0.0.0` (Docker default), no connection cap, no startup timeout, unauthenticated `/metrics`, arbitrary local path access via external tables and `COPY TO`, plaintext allowed by default. Real-world analogues: widely-seen exposed ClickHouse, Elasticsearch, MongoDB and Redis instances found on the internet without auth.
**Prevention:** Secure defaults (refuse non-loopback bind without users; TLS required with users; `max_connections`; handshake timeout; accept-error backoff; SCRAM attempt throttling), sandbox filesystem access (allow-list of directories, or disable local `fs` unless configured), metrics bound to loopback by default, structured logs without literals by default, coarse RBAC before multi-tenant use. Add a hardening test set (connection flood, slow-loris, oversized messages, malformed COPY) and cargo-fuzz on parsers.
**Phase:** Production-safety phase, before any packaging (Docker/Helm) ships a `0.0.0.0` default.

### Pitfall 15: On-disk format and upgrade guarantees promised too early (or never)
**What goes wrong:** Shipping 1.0 without a versioned on-disk format means the first format change breaks every user's data, and distributed mixed-version clusters cannot do rolling upgrades.
**Prevention:** Version the catalog, manifest and part formats from the next release; write forward/backward compatibility tests with golden data directories from every released version in CI; define the rolling-upgrade contract for distributed (N and N-1 interoperate, including the plan serialization codec).
**Phase:** Storage phase (format) and release-engineering phase.

### Pitfall 16: Observability too thin to debug the above in the field
**What goes wrong:** `eprintln!` logging, basic metrics, no tracing, no per-query memory/spill/operator metrics, no slow-query log. Every bug in Pitfalls 1, 2, 5 and 10 becomes undebuggable at a customer.
**Prevention:** Adopt `tracing` with structured JSON, query IDs propagated across nodes, per-operator metrics exposed (DataFusion already has `MetricsSet`), `EXPLAIN ANALYZE` that shows which siltdb operators fired, system tables for parts, merges, memory and running queries.
**Phase:** Production-safety phase; needed before distributed.

---

## Minor Pitfalls

### Pitfall 17: Scope trap: building Snowflake before having users
**What goes wrong:** A small team commits to distributed execution, own storage, Iceberg writes, a managed service and full Postgres compatibility simultaneously. Precedents (LOW confidence on specifics; re-verify before citing externally): Databend (Rust, cloud-warehouse on object storage) and GreptimeDB (Rust time-series/observability) each went through major architectural rewrites and positioning changes while building a full engine plus cloud; Quickwit (Rust log search on object storage) was acquired by Datadog in early 2025 after years of building a very specialised engine; Oxla (C++, Postgres-compatible, "faster than ClickHouse" positioning) was reported acquired by Redpanda in 2025; Firebolt moved from a Presto-derived engine to a custom one, repositioned and reorganised repeatedly after strong early benchmark messaging. The common thread is that technical depth alone did not substitute for a chosen user and a narrow, repeatable use case, and that benchmark-led positioning is perishable because incumbents close gaps.
**Prevention:** PROJECT.md leaves the target audience undecided ("to be decided by market research"). Decide it before the distributed phase, and write down the first three design-partner users. Gate each big-ticket item (distributed, own ingest, managed service) on an explicit user pull signal. Prefer shipping a smaller, excellent single-node product with Iceberg/Parquet-native strengths (embedded analytics over Postgres wire) and measure adoption, then scale out. Keep a written "not now" list.
**Phase:** Roadmap-level decision at phase 0; revisit at each milestone.

### Pitfall 18: Treating DuckDB as irrelevant while claiming leadership
**What goes wrong:** siltdb is about 2x slower than DuckDB on the in-house suite. A "beats ClickHouse" message invites the obvious reply. Users self-hosting single-node analytics compare with DuckDB and ClickHouse alike.
**Prevention:** Include DuckDB in every published comparison, state clearly where siltdb is positioned (multi-user server, Postgres protocol, Iceberg, concurrency) rather than claiming raw single-query speed supremacy; check whether single-query speed is even the differentiator for the chosen audience.
**Phase:** Benchmark publication phase and positioning.

### Pitfall 19: Platform and CI gaps hide architecture-specific bugs
**What goes wrong:** CI is Linux x86_64 only while the main dev machine is aarch64 macOS with inline-asm prefetch; code paths differ. No audit/deny, no MSRV job, no release pipeline.
**Prevention:** Add an aarch64 Linux runner and a macOS job; `cargo deny`/`cargo audit`; an MSRV job pinned to `rust-version`; sanitizers (ASan/TSan via nightly) and Miri on unsafe-adjacent modules; `loom`/`shuttle` for the shard and lock protocols.
**Phase:** Testing/infra phase.

### Pitfall 20: Panic and lock-poison behaviour in long-lived servers
**What goes wrong:** A panic inside a spawned operator task while holding `RwLock` poisons the managed-table lock; subsequent queries fail or see a half-swapped generation.
**Prevention:** Use non-poisoning locks (`parking_lot`) or explicit recovery, avoid holding locks across generation swaps, install a panic hook that logs and increments a metric, convert panics in operator tasks to query errors, test with injected panics.
**Phase:** Production-safety phase.

---

## Technical Debt Patterns

| Shortcut | Immediate Benefit | Long-term Cost | When Acceptable |
|----------|-------------------|----------------|-----------------|
| Custom operator default-on without runtime fallback | Faster benchmark | OOM or wrong result in the field, cannot be un-shipped | Never for default-on; fine behind an off-by-default flag |
| Plan-shape string matching in tests (`plan.contains("XExec")`) | Easy assertions | Breaks on every DataFusion bump; no semantic coverage | Only as a secondary check next to result equality |
| Regex/AST-hack rewrites for each new BI tool | Tool X works today | Compatibility rewrites collide, silent wrong catalog results | Short-term with captured-trace test per rewrite |
| One TOML catalog file as metadata store | Simple, durable on one node | Cannot be shared or made HA; a rewrite for distributed | Single-node only; design the interface so a CAS backend can replace it |
| Retrying fsync/IO errors | Hides flaky disks | Silent data loss (fsyncgate) | Never |
| Benchmarks on the dev laptop | Fast feedback | Wrong conclusions, discarded runs | For relative A/B inside one session only, never published |
| Pinning DataFusion for months | No upgrade work | Larger, riskier jump later; stuck without upstream fixes | Short freeze before a release |
| `bench.rs` shipped in the product binary | Convenient | Larger binary, benchmark-shaped code leaks into product | Move behind a feature or to `benches/` |
| Trust auth default | Easy local start | Exposed database when containerised | Only when bound to loopback |

## Integration Gotchas

| Integration | Common Mistake | Correct Approach |
|-------------|----------------|------------------|
| S3 / GCS / Azure | Assume rename is atomic or listing is cheap and consistent across providers | Immutable uniquely named objects plus one CAS manifest commit; conditional writes where supported; test on emulators (SeaweedFS already chosen) and at least one real provider in a nightly job |
| Iceberg catalogs | Pick newest metadata file by listing (may be uncommitted); ignore vended credentials | Always go through the catalog pointer; honour commit conflicts; handle credential vending |
| Iceberg writes | Compaction and delete racing; deleting snapshot files still pinned by readers | Optimistic commit with validation, retention window longer than the longest query, orphan-file GC with a safety age |
| Parquet statistics | Use min/max from footers as exact bounds for custom operators | Treat as hints; handle truncation, missing and stale stats; verify at runtime |
| Postgres drivers | Test only with `tokio-postgres` | Real-driver matrix in CI (psycopg, asyncpg, JDBC, pgx, node-postgres, Npgsql) |
| BI tools | Implement `pg_catalog` tables lazily and return empty results | Return correct shape and honest errors; replay captured introspection traces |
| ClickHouse as comparison | Default settings, wrong table sort key, different thread counts | Tuned, documented DDL; same hardware, same data, same `max_threads`; check ClickHouse's own ClickBench DDL |
| Cgroup memory detection | Read host RAM inside a container | Read cgroup v1/v2 limit; test in CI with `--memory` |

## Performance Traps

| Trap | Symptoms | Prevention | When It Breaks |
|------|----------|------------|----------------|
| Per-partition buffers scale with cores | Memory grows with core count; sort at 5 GB | Cap partitions by memory; spill early | Many-core hosts, wide rows |
| Uniform near-unique keys on integer group-by | Ties or loses to stock/ClickHouse | Cardinality-aware gate; A/B both shapes | High-cardinality group-bys, 10M+ groups |
| Warm-only measurements | Great numbers, bad first-query latency | Report cold and hot; clear all caches | Any object-store or cold NVMe deployment |
| Many small Parquet files | High planning time, GET storms | Batch ingest, compaction with budgets | Hundreds to thousands of files per table |
| Whole-generation rewrite on UPDATE/DELETE | Mutation time grows with table size | Delete vectors plus background rewrite | Tables above a few GB |
| Skewed shuffle key | One worker at 100% and others idle; OOM on one node | Two-phase aggregation, salting, broadcast joins, skew detection | Any real-world Zipf-like key |
| Cache and merge compete for I/O | Latency spikes during compaction | Separate I/O budgets; throttle merges | Sustained ingest plus queries |
| Result streaming through one connection task | Large result sets stall or buffer in memory | Portal backpressure, row limits, bounded buffers | Result sets above RAM |

## Security Mistakes

| Mistake | Risk | Prevention |
|---------|------|------------|
| Trust auth on non-loopback | Open database with write access | Refuse to start without explicit allow flag |
| Plaintext allowed with users configured | Data and query leakage | `tls_required` default on when users exist |
| Local filesystem reachable through external tables / `COPY TO` | Read server files, write to arbitrary paths | Directory allow-list; disable `fs` by default for non-admin users |
| Query text with literals in stderr log | Sensitive data in logs | Redact literals by default; structured audit log |
| Unauthenticated `/metrics`, `/health` on all interfaces | Telemetry leak | Loopback default; optional token |
| Credentials for object stores in TOML | Secret exposure | Env/IAM/secret references; file permission check at startup |
| Inter-node traffic unauthenticated (distributed) | Any host can inject plans or read shuffle data | mTLS between nodes; signed plan fragments; per-query tokens |
| No SCRAM throttling | Brute force | Per-IP and per-user backoff |

## UX Pitfalls

| Pitfall | User Impact | Better Approach |
|---------|-------------|-----------------|
| Cryptic "resources exhausted" errors | User cannot tell whether to retry, add memory or rewrite the query | Error names the operator, memory used, and the setting to change; suggest the stock plan flag |
| Claiming Postgres compatibility broadly | Users hit unsupported features in production | Published compatibility matrix and honest SQLSTATE errors |
| `version()` that lies about being PostgreSQL | Tools enable features that do not exist | Present a clearly-labelled version string with a PG-compatible numeric prefix; document |
| No progress for long INSERT/UPDATE/compaction | Users kill and retry, causing duplicates | Progress system tables; idempotent retries |
| Benchmarks buried in a blog without a one-command repro | Distrust | `make bench` with fixed hardware instructions |

## "Looks Done But Isn't" Checklist

- [ ] **Custom operator:** Often missing runtime fallback and spill path; verify it passes the memory-limit test under a hard cgroup and falls back when the pool is exhausted.
- [ ] **Operator correctness:** Often missing randomized differential coverage; verify the fuzz harness has run for hours with NULL-heavy, skewed and boundary-value data and logged seeds.
- [ ] **Storage commit:** Often missing the parent-directory fsync and error-is-fatal handling; verify with crash-injection and a filesystem shim that drops unsynced writes.
- [ ] **Exactly-once ingest:** Often missing a durable idempotency token; verify by killing the client and server at every step and retrying.
- [ ] **Compaction:** Often missing reader pinning and I/O budget; verify concurrent query during merge never sees missing files and merge does not starve queries.
- [ ] **Distributed query:** Often missing skew, straggler and worker-death tests; verify with a killed worker, a 10x slow worker and Zipf keys, and compare against single-node results.
- [ ] **Postgres compatibility:** Often missing binary format and parameter type inference; verify with each real driver's own test of arrays, numerics, timestamps and prepared statements.
- [ ] **Benchmark claim:** Often missing cold runs, correctness hashes, competitor tuning and hardware record; verify with a repro script on a fresh cloud instance by a person who did not write it.
- [ ] **Security defaults:** Often fine on loopback only; verify the Docker image started with defaults is not an open database.
- [ ] **Upgrade story:** Often missing a golden-data compatibility test; verify that a data directory from v0.1.0 opens or fails with a clear migration message.
- [ ] **DataFusion bump:** Often green on unit tests but changes plans; verify fuzz and TPC answer checks pass before merging.

## Recovery Strategies

| Pitfall | Recovery Cost | Recovery Steps |
|---------|---------------|----------------|
| Wrong result found in the field | HIGH | Disable the operator by flag in a patch release; publish an advisory with the affected query shape; add the case to the corpus; add a `siltdb verify` tool that re-runs queries on the stock plan |
| OOM kills | MEDIUM | Lower pool fraction, cap partitions, enable admission control; add allocator stats; reproduce under cgroup in CI |
| Misleading benchmark published | HIGH (reputation) | Publish a correction quickly with new reproducible numbers; retire the claim; adopt third-party reproduction before the next claim |
| Corrupted/incomplete table after crash | HIGH | Recovery tool that reconciles manifest and files; keep immutable files so state can be rebuilt from objects; document restore |
| Split-brain commit | HIGH | Fence by epoch; reconstruct from the latest valid manifest; manual reconciliation tooling |
| DataFusion version drift | MEDIUM | Upgrade in steps one major at a time using the fuzz and answer-check suites; upstream the hooks |
| Compaction storm | LOW-MEDIUM | Throttle merge concurrency, raise batch size, pause merges during peak; add backpressure |
| Open instance exposed | HIGH | Rotate credentials, audit logs, change defaults in the next release, notify users |
| Scope blow-up | MEDIUM | Cut the roadmap to the single user-pulled capability; park distributed behind a spike |

## Pitfall-to-Phase Mapping

Suggested phase names are placeholders for the roadmapper; the ordering is the point.

| Pitfall | Prevention Phase | Verification |
|---------|------------------|--------------|
| 1 Wrong results | P1 Correctness foundation (sqllogictest, differential fuzzer, TPC/ClickBench answers) | Fuzzer runs in CI nightly with logged seeds; every operator has flag-on versus flag-off equality over generated data |
| 2 Memory / OOM | P2 Production safety: memory | Hard-cgroup CI job passes adversarial battery; pool versus RSS gap reported; custom operators have fallback |
| 3 Benchmark credibility | P3 Benchmark methodology (early), P8 Publication (late) | Third party reproduces numbers within spread on fixed hardware; correctness hashes match |
| 4 Distributed overreach | P7 Distributed (after P1 to P5), with a spike at P0 | Distributed fuzz equals single-node; fault-injection suite passes |
| 5 Crash consistency / exactly-once | P4 Storage engine | Crash-injection loop passes; acknowledged commits equal surviving rows |
| 6 Split-brain metadata | P4 (catalog interface), P7 (implementation) | Partition tests plus linearizability check |
| 7 DataFusion churn | P0/P1 infra (CI job against DataFusion main; upgrade policy) | Upgrade PR merged within policy window using green fuzz suite |
| 8 pgwire churn | P2 Server hardening | Thin abstraction; real-driver CI; parser fuzzing |
| 9 Postgres compat | P6 Adoption (harness started in P1) | Compatibility matrix; real-driver CI green |
| 10 Small files / compaction | P4 Storage engine | 100k small-insert test; write amplification and part-count metrics bounded |
| 11 Mutations | P4 Storage engine | Concurrent mutation/read/compaction tests |
| 12 Statistics errors | P5 Performance (A/B multi-shape gate) | Each operator has multi-shape A/B in definition of done |
| 13 Cache staleness | P4 Storage engine | Concurrent overwrite fuzz with etag-keyed cache |
| 14 Hardening | P2 Production safety, before P6 packaging | Hardening tests pass; default Docker image not open |
| 15 Format versioning | P4 Storage and P6 release engineering | Golden-directory compatibility test per release |
| 16 Observability | P2 Production safety | Query IDs, per-operator metrics, system tables present |
| 17 Scope trap | P0 Decide audience; each phase gate | Named design partners; "not now" list reviewed per milestone |
| 18 DuckDB comparison | P8 Publication | DuckDB in every comparison table |
| 19 CI gaps | P1 Infra | aarch64, audit, MSRV, sanitizer jobs green |
| 20 Panic/poison | P2 Production safety | Injected-panic test leaves server healthy |

Recommended ordering implied by dependencies: correctness harness and CI infra, then production safety (memory, hardening, observability), then benchmark methodology, then storage engine, then performance parity work, then adoption/packaging, then distributed, then publication of leadership claims. The "beats ClickHouse" claim should be published only after correctness, memory and methodology phases, not after the last operator win. If distributed is a hard v1 requirement, start only an adopt-versus-build spike early and keep implementation behind the storage-engine commit protocol.

## Sources

Confidence tags follow the GSD scheme. None were live-verified in this run (Context7 connection failed; no web fetch performed). Re-verify the named items before citing them outside the planning docs.

- siltdb `.planning/PROJECT.md`, `.planning/codebase/CONCERNS.md`, `.planning/codebase/TESTING.md` (HIGH, primary context).
- Apache DataFusion documentation and repository: sqllogictest runner (`datafusion-sqllogictest`), fuzz tests under `datafusion/core/tests/fuzz_cases`, memory pool and spilling docs, extension-API and upgrade guides, release cadence (MEDIUM, training knowledge).
- Rigger and Su, SQLancer papers: "Testing Database Engines via Pivoted Query Synthesis" (OSDI 2020), "Detecting Optimization Bugs in Database Engines via Non-Optimizing Reference Engine Construction" (NoREC, FSE 2020), "Finding Bugs in Database Systems via Query Partitioning" (TLP, OOPSLA 2020) (MEDIUM-HIGH).
- DuckDB testing documentation (sqllogictest dialect, fuzzing practices) (MEDIUM).
- ClickHouse docs and repo: testing and CI description, `max_memory_usage` and external aggregation settings, "too many parts" behaviour, insert deduplication window for replicated tables, Keeper and Jepsen announcements (MEDIUM).
- ClickBench repository and README (rules: reference hardware, cold plus hot runs, `tuned` tags, result submission); controversies about vendor ownership and tuning (MEDIUM; re-read current rules).
- TPC policies (fair-use / "derived from" terminology) and the 2021 Databricks/Snowflake benchmark dispute (MEDIUM).
- PostgreSQL "fsyncgate" 2018 mailing-list thread (fsync error handling) (HIGH); Linux ext4/xfs directory-fsync requirement for rename durability (HIGH); macOS `F_FULLFSYNC` semantic (HIGH).
- AWS S3 strong consistency (Dec 2020) and conditional writes (2024-2025 announcements) (MEDIUM-HIGH).
- Apache Iceberg specification (optimistic concurrency, snapshot isolation levels, delete files) and maintenance docs (expire snapshots, remove orphan files, rewrite data files) (MEDIUM-HIGH).
- Ballista project history in the DataFusion/Arrow community (donation, split into separate repository, scheduler state backends, extension codec requirement) (LOW-MEDIUM; verify dates and contributors).
- Company histories: Databend, GreptimeDB, Quickwit (Datadog acquisition, 2025), Oxla (Redpanda acquisition, 2025), Firebolt (engine and positioning changes) (LOW; from memory of news and blogs, verify before citing).
- Postgres-compatibility experience of CockroachDB, YugabyteDB, QuestDB, Materialize, RisingWave and Redshift docs about unsupported features and catalog emulation (MEDIUM).
- pgwire crate changelog (pre-1.0 API changes) (MEDIUM).

---
*Pitfalls research for: production distributed OLAP database on DataFusion (siltdb)*
*Researched: 2026-12-13*
