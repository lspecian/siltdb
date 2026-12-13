# Architecture

**Analysis Date:** 2026-12-13

## Pattern Overview

**Overall:** Single-process, single-node library crate (`siltdb`) plus a thin CLI binary. It wraps Apache DataFusion 56 with a PostgreSQL wire-protocol front end, a durable managed-table layer, an Iceberg reader, an object-store block cache, and custom optimizer rules and physical operators.

**Key Characteristics:**
- DataFusion does parsing, logical planning, optimization and execution. siltdb extends it through DataFusion extension points (optimizer rules, query planner, physical optimizer rules, `ExecutionPlan`, `TableProvider`, `TableProviderFactory`, `CatalogProvider`, `ObjectStore` wrapper, UDTFs). It does not fork DataFusion.
- `Engine` (`src/engine.rs`) is the facade over a `SessionContext`. The CLI, the server and the bench harness all use it.
- Per-connection sessions share tables, object stores and the memory pool but have their own settings (`Engine::new_session`).
- Every custom optimization is behind a boolean in `EngineConfig` (`src/config.rs`) and falls back to DataFusion's plan when its preconditions fail.
- No transactions. Writes to managed tables swap whole Parquet "generation" directories atomically.
- Crate root `src/lib.rs` exports modules: `bench`, `cache`, `config`, `engine`, `iceberg`, `server`, `storage`. The binary is `src/main.rs`.

## Layers

**CLI / entry (`src/main.rs`):**
- Purpose: parse args (clap), load config, build `Engine`, dispatch subcommand.
- Depends on: `config`, `engine`, `server`, `bench`.

**Wire protocol and session (`src/server.rs`, `src/server/*`):**
- Purpose: PostgreSQL v3 protocol via `pgwire` 0.42. Auth, TLS, simple and extended query, COPY, cursors, cancel, metrics, pg_catalog emulation.
- Contains: `Server`, `Handlers`, `Parser` (implements `QueryParser`), `QueryHandler` (implements `SimpleQueryHandler`, `ExtendedQueryHandler`, `CopyHandler`).
- Depends on: `engine::Engine`, `storage::BulkLoad`.

**Engine facade (`src/engine.rs`):**
- Purpose: build the tuned `SessionContext` (memory pool, object stores, optimizer rules, Iceberg catalogs, managed storage) and expose `parse` / `plan` / `run` / `execute`.
- Depends on: `storage`, `cache`, `iceberg`, `config`, `src/engine/*`.

**Custom planning and operators (`src/engine/*`):**
- Purpose: logical optimizer rule, query planner extension, physical optimizer rules, and custom `ExecutionPlan`s (see Key Abstractions).

**Storage (`src/storage.rs`, `src/storage/*`):**
- Purpose: managed tables under `storage.data_dir` (`CREATE TABLE`, INSERT, DELETE/UPDATE/TRUNCATE, compaction, sort keys, bulk load), recorded in `catalog.toml`.
- Interception point: `Storage::run` receives each `LogicalPlan` and handles DDL/DML itself; everything else goes to `ctx.execute_logical_plan`.

**Iceberg (`src/iceberg.rs`, `src/iceberg/*`):**
- Purpose: read-only Iceberg tables. `IcebergTableFactory` (`STORED AS ICEBERG`), `IcebergTable` (`TableProvider`), `RestCatalog` (`CatalogProvider` per configured REST catalog). Handles manifests (Avro), file pruning by column bounds, positional deletes, deletion vectors (Puffin, roaring), equality deletes, field-id column mapping.

**Object store cache (`src/cache.rs`):**
- Purpose: `BlockCache` plus `CachingObjectStore` wrapper (memory LRU and optional disk tier) around remote and optionally local stores. One cache is shared by all wrapped stores.

**Config (`src/config.rs`):**
- Purpose: serde/TOML `Config` (`engine`, `storage`, `cache`, `server`, `object_stores`, `iceberg_catalogs`, `tables`); `deny_unknown_fields`. Example: `siltdb.example.toml`.

## Data Flow

**Query over the wire (extended or simple protocol):**

1. `Server::run` (`src/server.rs`) accepts a TCP connection, spawns a task running `pgwire::process_socket`, and polls the socket for hang-up to signal cancellation. TLS via `src/server/tls.rs`; auth via `Startup` in `src/server/auth.rs` (none, or SCRAM-SHA-256).
2. `QueryHandler::do_query` (simple) or `Parser::parse_sql` (extended Parse) receives SQL. `Copy::parse` (`src/server/copy.rs`) first intercepts `COPY ... FROM STDIN / TO STDOUT`. Cursor statements (`src/server/cursors.rs`) are intercepted by `prepare_cursor`.
3. `session(&engine, client)` returns the connection's `Arc<Engine>` (made by `Engine::new_session`, stored in the pgwire session extensions).
4. `Engine::parse` splits the script with the session's SQL dialect (DataFusion `DFParserBuilder`).
5. `prepare` (`src/server.rs`): `SessionCommand::of` handles SET/SHOW/etc. locally; `rewrite::rewrite` (`src/server/rewrite.rs`) turns PostgreSQL-specific catalog SQL into plannable SQL; `Engine::plan` makes a `LogicalPlan` (`drop_index` special case, then `statement_to_plan`, then `column_names::rename` for PostgreSQL column naming). Read-only users are refused writes and other users' activity (`writes`, `activity::is_read_by`). Planning failures on catalog probes degrade to an empty result (`empty_result_columns`).
6. Planning yields `Prepared` (`Plan`, `Session`, `Cursor`, `CopyIn`, `CopyOut`). Extended protocol caches it in `Stored` and answers Describe from `placeholder_types` / `get_result_schema`; Bind substitutes parameters (`bind`, `LogicalPlan::with_param_values`).
7. `execute` calls `Engine::run`. With managed storage, `Storage::run` handles DDL/DML/`DropIndex`; otherwise `SessionContext::execute_logical_plan`. This returns a `DataFrame`.
8. DataFusion optimizes (logical rules, including `DistinctCounts` when enabled), plans physically (`SiltQueryPlanner`), then runs physical optimizer rules in order: DataFusion's defaults with `SetAntiJoin` appended, `IntegerGroupBy` inserted before `EnsureRequirements`, and `ParallelMerge` appended last.
9. `Outcome::of(&plan)` selects the result shape: `Rows` streams batches via `row_set` (encoded by `src/server/types.rs`, text or binary), `RowsWritten` collects and builds an INSERT/UPDATE/DELETE tag, `Done` returns a command tag.
10. Cancellation: `CancelRegistry` (`src/server/cancel.rs`) races every statement against a `Cancelled` future (CancelRequest, statement timeout, client disconnect); streams are wrapped with `cancel::until_cancelled`.
11. `QueryLog` (`src/server.rs`) records each statement to `Metrics` (`src/server/metrics.rs`) and `Activity` (`src/server/activity.rs`) and, optionally, stderr.

**CLI query:** `main.rs::run_query` calls `Engine::parse`, then `Engine::execute(statement)`, collects, and pretty-prints (no server rewrite layer).

**Bulk load (`COPY FROM STDIN`):** `Parser::start_load` validates, `Loading` (`src/server.rs`) streams rows. For managed tables `Engine::begin_load` returns a `BulkLoad` (`src/storage/load.rs`) that writes one Parquet file in a staging dir and renames it in on commit. Other tables accumulate batches counted against the memory pool and insert in one statement (`insert_loaded`).

**Startup (`Engine::new`):** build `SessionStateBuilder` with config, runtime env (`FairSpillPool` inside `TrackConsumersPool` inside `PeakTrackingPool`), Iceberg table factory, optimizer rules; build `SessionContext`; create `BlockCache` and register wrapped object stores (S3/GCS/Azure and optionally local); register `cache_stats()` UDTF; register Iceberg REST catalogs; open `Storage` (takes `LOCK` file); register configured Parquet `tables`; `Storage::restore` replays the recorded catalog.

**State Management:**
- Process-wide: `Engine` shared via `Arc` (`Server` -> `Parser.engine`). Memory pool and peak counter (`memory_peak`) are shared by all sessions.
- Per connection: `SessionContext` copy (settings), `SessionTimeout`, `Cursors`, `CopySlot`, `Identity`, cancel registration, all held in pgwire session extensions.
- Durable: `data_dir/catalog.toml` (tables, views, schemas, sort keys) guarded by `tokio::sync::Mutex` in `Storage`; table files under `data_dir/tables/<table>/<generation>/`.

## Key Abstractions

**`Engine` (`src/engine.rs`):** facade with `new`, `new_session`, `parse`, `plan`, `run`, `execute`, `register_parquet`, `compact_table`, `begin_load`, memory and cache metrics. Use it from any new front end.

**`DistinctCounts` + `Alternatives` + `SiltQueryPlanner` (`src/engine/distinct_counts.rs`):**
- `DistinctCounts` is an `OptimizerRule` rewriting multi-`COUNT(DISTINCT)` aggregates into one aggregate per column joined on the group key, wrapped in an `Alternatives` logical node (`UserDefinedLogicalNodeCore`) that holds both plans.
- `SiltQueryPlanner` (`QueryPlanner`) uses `DefaultPhysicalPlanner` with the `ChooseAlternative` `ExtensionPlanner`, which picks a plan using statistics (`min_rows_per_group`, `MIN_ROWS_PER_GROUP`).

**`DistinctCountExec` (`src/engine/distinct_count_exec.rs`):** one-pass `COUNT(DISTINCT)` over few large groups with typed hash sets, one task per input partition.

**`SetAntiJoin` / `SetAntiJoinExec` (`src/engine/anti_join.rs`):** `PhysicalOptimizerRule` registered via `anti_join::add_set_anti_join(&mut rules)`; replaces a hash anti join on one integer key with a sharded key set and a streaming filter.

**`IntegerGroupBy` / `IntegerGroupByExec` (`src/engine/integer_group_by.rs`):** `PhysicalOptimizerRule` turning `GROUP BY <one integer key>` with count/sum/min/max into a one-pass aggregate. Gated by statistics bounding group count to `memory_pool_bytes / 4` (`memory_budget`); runs before `EnsureRequirements`.

**`ParallelMerge` / `ParallelMergeExec` (`src/engine/parallel_merge.rs`):** replaces the final single-core `SortPreservingMergeExec` with a range-partitioned parallel merge; draws from the memory pool and falls back to the plain merge when memory is short or input is small.

**`KeySet` (`src/engine/keys.rs`):** open-addressing `u64` hash set with caller-driven prefetch, shared by the operators above. `keys::supported` lists the integer-like types handled.

**`column_names::rename` (`src/engine/column_names.rs`):** PostgreSQL `FigureColname` naming of unaliased columns.

**`ManagedTable` (`src/storage/managed.rs`):** `TableProvider` over a swappable generation directory. **`Storage`** (`src/storage.rs`) owns catalog, compaction (background as small files accumulate), sort keys (`src/storage/sort_key.rs`, `DropIndex` logical extension node, `DROP_INDEX`), DML (`src/storage/dml.rs`), fsync helpers (`src/storage/durable.rs`).

**`IcebergTable` / `RestCatalog` / `EqualityDeleteExec` (`src/iceberg.rs`, `src/iceberg/rest.rs`, `src/iceberg/equality.rs`):** Iceberg read path; `EqualityDeleteExec` is an `ExecutionPlan` placed after the scan of affected file groups.

**`Catalog` (`src/server/catalog.rs`, `catalog/tables.rs`, `catalog/functions.rs`):** installs a computed `pg_catalog` schema and PostgreSQL system functions into the `SessionContext`. **`Activity`** installs `running_queries()` and `query_history()` UDTFs.

**`BlockCache` / `CachingObjectStore` (`src/cache.rs`):** `ObjectStore` decorator; invalidates on writes (`InvalidatingUpload`), detects changed objects by version.

## Entry Points

**Binary `siltdb` (`src/main.rs`, `#[tokio::main]`, mimalloc global allocator):**
- `siltdb [-c config.toml] query <SQL | -f file> [-t NAME=LOCATION ...]`: run statements, print tables, row count and time to stderr.
- `siltdb serve [--host H] [-p PORT] [--metrics-port PORT]`: PostgreSQL wire server; CLI flags override `server.*`. Stops on Ctrl-C or SIGTERM (`shutdown_signal`).
- `siltdb bench generate --dir D [--scale N]`, `bench run --dir D [--iterations N] [--query NAME]`, `bench list`: synthetic star-schema benchmark (`src/bench.rs`).
- `siltdb hash-password`: reads a password from stdin, prints a SCRAM-SHA-256 verifier (`server::hash_password`) for `password_hash` in config. Runs before config load.

**Library:** `siltdb::engine::Engine`, `siltdb::server::Server::{bind, run}`, used by integration tests in `tests/`.

**HTTP (plain, optional):** `GET /metrics` (Prometheus) and `GET /health` on `server.metrics_port` (`src/server/metrics.rs`).

## Error Handling

**Strategy:** `anyhow::Result` with `.context(...)` for startup/config/IO paths; `DataFusionError` (`DfResult`) in planning and storage; `PgWireError` at the protocol boundary.

**Patterns:**
- `pg_error(DataFusionError) -> PgWireError` and `user_error(sqlstate, message)` (`src/server.rs`) map errors to SQLSTATE codes (for example `42601`, `0A000`, `42501`, `XX000`).
- Refusals are small enums (`copy::Refusal`, `cursors::Refusal`, `cancel::Stop`) converted by `refused`, `cursor_refused`, `stopped`.
- Custom optimizer rules decline silently (return the original plan) when preconditions are not met; operators fall back to DataFusion's way when the memory pool cannot give room.
- Failed writes leave the previous table generation intact; abandoned bulk loads are cleaned from the staging dir at open (`Unfinished` has a `Drop` impl in `src/storage.rs`).
- Accept and per-connection errors are printed to stderr and do not stop the listener.

## Cross-Cutting Concerns

**Logging:** `eprintln!` only (no logging framework). Per-statement log gated by `server.log_queries`. Metrics via `Metrics` counters; history via `Activity`.
**Validation:** config via serde `deny_unknown_fields` and checks in `Engine::new` / `Server::bind` (for example `tls_cert` and `tls_key` must be set together). Constraints in DDL are accepted but not enforced.
**Authentication:** none when no users configured, else SCRAM-SHA-256 (`src/server/auth.rs`); per-user `read_only`; TLS optional or required.
**Memory:** one bounded `FairSpillPool` (default 75% of cgroup or physical memory, `DEFAULT_MEMORY_FRACTION`) shared by all sessions; custom operators reserve through `MemoryConsumer`.
**Allocator:** mimalloc (`src/main.rs`).

---

*Architecture analysis: 2026-12-13*
