# Technology Stack

**Analysis Date:** 2026-12-13

## Languages

**Primary:**
- Rust (edition 2024, `rust-version = "1.95"`) - all engine, server and CLI code in `src/`, tests in `tests/`

**Secondary:**
- Bash - `scripts/compare-engines.sh` (benchmark comparison against ClickHouse/DuckDB/Trino in Docker)
- SQL - fixtures replaying psql/JDBC catalog queries in `tests/fixtures/pg_clients/*.sql`

## Runtime

**Environment:**
- Native binary `siltdb` (crate `siltdb` 0.1.0, tagged v0.1.0-experimental), async on tokio multi-thread runtime
- Global allocator: mimalloc (`src/main.rs`)

**Package Manager:**
- Cargo
- Lockfile: present (`Cargo.lock`; Docker build uses `--locked`)
- No `rust-toolchain` file; CI uses `dtolnay/rust-toolchain@stable`

## Frameworks

**Core (versions from `Cargo.lock`):**
- `datafusion` 56.0.0 - SQL parser, planner, optimizer, execution (custom rules/operators in `src/engine/`)
- `arrow` 60.2.0 / `parquet` 60.2.0 - columnar format and Parquet reader/writer (transitive via DataFusion)
- `pgwire` 0.42.3 (`default-features = false`, feature `server-api-aws-lc-rs`) - PostgreSQL wire protocol server (`src/server.rs`, `src/server/`)
- `object_store` 0.14.2 (features `aws`, `azure`, `fs`, `gcp`) - S3/GCS/Azure/local access (`src/engine.rs`)
- `tokio` 1.54.1 - runtime (features rt-multi-thread, macros, net, signal, fs, io-util, sync, time)
- `clap` 4.6.10 (derive) - CLI in `src/main.rs`: subcommands `query`, `serve`, `bench {generate,run,list}`, `hash-password`

**Testing:**
- Built-in `cargo test`; integration tests in `tests/*.rs`
- `tokio-postgres` 0.7.18 (+ `tokio-postgres-rustls` 0.14.0, `with-chrono-0_4`), `rust_decimal` 1.43.0, `chrono` 0.4.45, `rcgen` 0.14.10 (test certs), `rustls` 0.23, `tempfile` 3.27.0 (dev-dependencies)

**Build/Dev:**
- rustfmt + clippy (`cargo clippy --all-targets -- -D warnings`) in CI
- Release profile (`Cargo.toml`): `opt-level = 3`, `lto = "thin"`, `codegen-units = 1`

## Key Dependencies

**Critical:**
- `datafusion` 56 - core query engine; version bumps ripple through arrow/parquet/object_store
- `pgwire` 0.42.3 - protocol server and SCRAM auth primitives
- `object_store` 0.14.2 - all remote storage
- `apache-avro` 0.23.0 (snappy, zstandard) - Iceberg manifest/manifest-list parsing (`src/iceberg/manifest.rs`)
- `roaring` 0.12.0 - Iceberg deletion vectors (`src/iceberg/deletion_vector.rs`)
- `reqwest` 0.13.5 (rustls, no default features) - Iceberg REST catalog HTTP client (`src/iceberg/rest.rs`)

**Infrastructure:**
- `mimalloc` 0.1.52 - global allocator
- `sysinfo` 0.40.5 - memory/cgroup detection for default memory pool (75% of visible memory)
- `serde` 1.0.229, `serde_json` 1, `toml` 1.2.3 - config and Iceberg metadata parsing
- `anyhow` 1.0.105 - error handling; `async-trait`, `futures`, `bytes`, `url`, `base64`
- TLS: `rustls` 0.23.46 with `aws-lc-rs` 1.19.0 provider (explicit provider in `src/server/tls.rs`; needs cmake + C toolchain to build)

## Configuration

**Environment:**
- TOML config file (`siltdb.example.toml` documents every key); parsed in `src/config.rs` into `Config` with sections `[engine]`, `[storage]`, `[server]`, `[[server.user]]`, `[cache]`, `[datafusion]` (raw DataFusion options), `[[object_store]]`, `[[iceberg_catalog]]`, `[[table]]`
- CLI flags override config (`serve --host/--port/--metrics-port`)
- Cloud credentials fall back to `AWS_*`, `GOOGLE_*`, `AZURE_*` env vars (object_store `from_env`); no `.env` files in repo
- Key defaults: server `127.0.0.1:5432`, batch_size 8192, target_partitions 0 (all cores), cache memory 512 MiB / disk 10240 MiB / block 1024 KiB, compression `lz4_raw`, `compact_after_files` 16, `sync_writes` true

**Build:**
- `Cargo.toml`, `Cargo.lock`, `Dockerfile`, `.dockerignore`, `.github/workflows/ci.yml`

## Platform Requirements

**Development:**
- Rust 1.95+, C compiler (clang), CMake (aws-lc)
- Docker + python3 + curl only for `scripts/compare-engines.sh`

**Production:**
- Single process, single node, no clustering. Container image: build stage `rust:1-bookworm` (adds cmake, clang; `cargo build --release --locked --bin siltdb`), runtime `debian:bookworm-slim` with ca-certificates, non-root user `siltdb`, home/workdir `/var/lib/siltdb`, `EXPOSE 5432`, `ENTRYPOINT ["siltdb"]`, `CMD ["serve","--host","0.0.0.0"]`
- CI (`.github/workflows/ci.yml`): on push to main, PRs, manual; single job on `ubuntu-latest` running `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings`, `cargo test` with `Swatinem/rust-cache@v2`, `CARGO_PROFILE_DEV_DEBUG=0`. No release/publish workflow.

---

*Stack analysis: 2026-12-13*
