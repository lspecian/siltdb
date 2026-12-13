# Codebase Structure

**Analysis Date:** 2026-12-13

## Directory Layout

```
siltdb/
├── Cargo.toml                 # Single package `siltdb` (edition 2024, rust 1.95), lib + bin
├── Cargo.lock
├── Dockerfile
├── README.md
├── LICENSE                    # Apache-2.0
├── siltdb.example.toml        # Annotated example config
├── .github/workflows/ci.yml   # fmt --check, clippy -D warnings, cargo test
├── docs/
│   └── benchmark-comparison.md
├── scripts/
│   └── compare-engines.sh
├── src/
│   ├── main.rs                # CLI binary: query, serve, bench, hash-password
│   ├── lib.rs                 # Module list (pub mod bench, cache, config, engine, iceberg, server, storage)
│   ├── config.rs              # TOML Config structs
│   ├── engine.rs              # Engine facade over DataFusion SessionContext
│   ├── engine/                # Custom optimizer rules and physical operators
│   │   ├── anti_join.rs           # SetAntiJoin rule + SetAntiJoinExec
│   │   ├── column_names.rs        # PostgreSQL result column naming
│   │   ├── distinct_counts.rs     # DistinctCounts logical rule, Alternatives node, SiltQueryPlanner
│   │   ├── distinct_count_exec.rs # DistinctCountExec
│   │   ├── integer_group_by.rs    # IntegerGroupBy rule + IntegerGroupByExec
│   │   ├── keys.rs                # u64 key words + KeySet hash set
│   │   └── parallel_merge.rs      # ParallelMerge rule + ParallelMergeExec
│   ├── server.rs              # pgwire Server, Parser, QueryHandler, execute/prepare
│   ├── server/
│   │   ├── activity.rs        # running_queries(), query_history()
│   │   ├── auth.rs            # SCRAM-SHA-256, Startup
│   │   ├── cancel.rs          # CancelRegistry, statement timeout, disconnect
│   │   ├── catalog.rs         # pg_catalog installation
│   │   ├── catalog/
│   │   │   ├── functions.rs   # pg_* system functions
│   │   │   └── tables.rs      # pg_catalog tables computed from live catalog
│   │   ├── copy.rs            # COPY FROM STDIN / TO STDOUT parsing, text and CSV
│   │   ├── cursors.rs         # DECLARE / FETCH / CLOSE
│   │   ├── metrics.rs         # Counters, /metrics and /health HTTP
│   │   ├── rewrite.rs         # PostgreSQL-specific SQL rewrites
│   │   ├── tls.rs             # TLS acceptor
│   │   └── types.rs           # Arrow <-> PostgreSQL types, row encoding, param decoding
│   ├── storage.rs             # Storage: managed tables, catalog.toml, compaction
│   ├── storage/
│   │   ├── dml.rs             # DELETE / UPDATE / TRUNCATE (new generation)
│   │   ├── durable.rs         # fsync of files and directories
│   │   ├── load.rs            # BulkLoad streaming to Parquet
│   │   ├── managed.rs         # ManagedTable TableProvider
│   │   └── sort_key.rs        # CREATE/DROP INDEX as sort key, DropIndex node
│   ├── iceberg.rs             # IcebergTableFactory, IcebergTable
│   ├── iceberg/
│   │   ├── deletion_vector.rs # Puffin deletion vectors
│   │   ├── equality.rs        # Equality deletes, EqualityDeleteExec
│   │   ├── field_ids.rs       # Column lookup by field id
│   │   ├── manifest.rs        # Avro manifest list and manifests
│   │   ├── metadata.rs        # Table metadata JSON, schema
│   │   ├── prune.rs           # File skipping by column bounds
│   │   └── rest.rs            # REST catalog client as DataFusion catalog
│   ├── cache.rs               # BlockCache, CachingObjectStore, LRU, disk tier
│   └── bench.rs               # Synthetic dataset generator and query suite
└── tests/                     # Integration tests (one file per area)
    ├── bench.rs  cache.rs  catalog.rs  dml.rs  iceberg.rs
    ├── iceberg_rest.rs  server.rs  sql.rs  storage.rs
    ├── data/iceberg/          # Iceberg table fixtures
    └── fixtures/pg_clients/   # Captured psql and JDBC catalog queries (*.sql)
```

## Directory Purposes

**`src/engine/`:**
- Purpose: everything that changes how DataFusion plans or executes queries.
- Contains: one file per optimization (rule and its `ExecutionPlan` together), plus `keys.rs` shared helpers.
- Key files: `src/engine/integer_group_by.rs` (largest, 1573 lines), `src/engine/parallel_merge.rs`, `src/engine/anti_join.rs`.
- Modules are private (`mod ...;` in `src/engine.rs`); only `Engine` and wiring in `Engine::new` are public.

**`src/server/`:**
- Purpose: protocol-facing concerns split out of `src/server.rs` (which holds handlers and the prepare/execute pipeline).
- Key files: `src/server.rs` (1804 lines), `src/server/copy.rs`, `src/server/rewrite.rs`, `src/server/types.rs`.

**`src/storage/`:** submodules of `Storage`; `src/storage.rs` is the parent and re-exports `BulkLoad`, `DROP_INDEX`, `DropIndex`.

**`src/iceberg/`:** submodules of the Iceberg reader; parent `src/iceberg.rs` defines `FORMAT`, `IcebergTableFactory`, `IcebergTable` and re-exports `RestCatalog`.

**`tests/`:** integration tests only; they use the public library API and `tokio-postgres` clients against an in-process `Server`.

## Key File Locations

**Entry Points:**
- `src/main.rs`: CLI (`Cli`, `Command::{Query, Serve, Bench, HashPassword}`).
- `src/server.rs`: `Server::bind` / `Server::run`.
- `src/engine.rs`: `Engine::new`.

**Configuration:**
- `src/config.rs`: `Config`, `EngineConfig` (feature toggles `parallel_merge`, `split_distinct_counts`, `set_anti_joins`, `integer_group_by`), `StorageConfig`, `CacheConfig`, `ServerConfig`, `UserConfig`, `ObjectStoreConfig`, `IcebergCatalogConfig`, `TableConfig`.
- `siltdb.example.toml`: documented sample.
- `Cargo.toml`: dependencies; release profile is `opt-level=3`, thin LTO, `codegen-units=1`.

**Core Logic:**
- Optimizer wiring: `src/engine.rs` (`Engine::new`, order of rules matters).
- Statement pipeline: `prepare`, `execute`, `Parser::parse` in `src/server.rs`.
- Durable state: `src/storage.rs` (`Storage::run`, `Storage::open`, `Storage::restore`).

**Testing:**
- `tests/server.rs` (wire protocol), `tests/sql.rs` (SQL semantics), `tests/storage.rs`, `tests/dml.rs`, `tests/catalog.rs` (pg_catalog, uses `tests/fixtures/pg_clients/*.sql`), `tests/iceberg.rs`, `tests/iceberg_rest.rs`, `tests/cache.rs`, `tests/bench.rs`.
- Unit tests live inline in `src/**` (`#[cfg(test)]` modules, for example in `src/engine/distinct_counts.rs`).

## Naming Conventions

**Files:**
- snake_case `.rs`; a module with submodules is `foo.rs` plus `foo/` (no `mod.rs`).
- Operator files are named after the optimization; the executor type is `<Name>Exec` and the rule is the bare `<Name>`.
- Integration test files are named after the area under test.

**Directories:** snake_case, singular area names (`engine`, `server`, `storage`, `iceberg`).

**Types and functions:** `UpperCamelCase` types, `snake_case` functions; physical operators end in `Exec`; rules implement `OptimizerRule` or `PhysicalOptimizerRule`; module docs (`//!`) at the top of every file describe the problem and approach.

**Config keys:** snake_case TOML (`split_distinct_counts`, `server.metrics_port`).

## Where to Add New Code

**New optimizer rule or physical operator:**
- Implementation: new `src/engine/<name>.rs`; declare `mod <name>;` in `src/engine.rs`.
- Wire it in `Engine::new` (`src/engine.rs`) behind a new `bool` in `EngineConfig` (`src/config.rs`, default in `impl Default`, and document it in `siltdb.example.toml`). Physical rules go via `PhysicalOptimizer::new().rules` and `with_physical_optimizer_rules`; place relative to `EnsureRequirements` as the existing rules do. Logical rules use `with_optimizer_rule`; custom logical nodes need an `ExtensionPlanner` in `SiltQueryPlanner`.
- Reuse `src/engine/keys.rs` for integer key sets; reserve memory from the pool via `MemoryConsumer` and fall back to DataFusion's plan when it is refused.
- Tests: inline `#[cfg(test)]` comparing results with and without the rule (see `src/engine/distinct_counts.rs`), plus a case in `tests/sql.rs`.

**New wire-protocol feature or statement kind:**
- Small handler in `src/server/<feature>.rs` with `mod <feature>;` in `src/server.rs`; hook into `Parser::parse`, `QueryHandler::do_query` and the extended handler; add a `Prepared` variant if needed. Tests in `tests/server.rs`.

**New pg_catalog table or function:** `src/server/catalog/tables.rs` or `src/server/catalog/functions.rs`; add a captured client query to `tests/fixtures/pg_clients/` and cover it in `tests/catalog.rs`. PostgreSQL SQL that needs rewriting goes in `src/server/rewrite.rs`.

**New SQL statement affecting durable tables:** `Storage::run` in `src/storage.rs` (new module under `src/storage/` if large). Tests in `tests/storage.rs` or `tests/dml.rs`.

**New Iceberg capability:** `src/iceberg/<feature>.rs`, integrated in `IcebergTable::scan` area of `src/iceberg.rs`; fixtures under `tests/data/iceberg/`; tests in `tests/iceberg.rs` or `tests/iceberg_rest.rs`.

**New config option:** field in the relevant struct in `src/config.rs` (structs use `#[serde(default, deny_unknown_fields)]`), update `Default`, `siltdb.example.toml`.

**New CLI subcommand:** variant in `Command` in `src/main.rs`, with an `Args` struct; keep logic in the library.

**Utilities:** no shared utils crate or module; keep helpers private to the module that uses them, or in `src/engine/keys.rs` for operator key handling.

## Special Directories

**`target/`:** Cargo build output. Generated: yes. Committed: no.

**`tests/data/iceberg/`:** Iceberg fixture tables. Generated: no. Committed: yes.

**`tests/fixtures/pg_clients/`:** Captured psql and JDBC catalog queries. Generated: no. Committed: yes.

**`<storage.data_dir>/` (runtime):** `LOCK`, `catalog.toml`, `tables/<table>/<generation>/*.parquet`, staging dir for loads. Created by `Storage::open`; not part of the repository.

---

*Structure analysis: 2026-12-13*
