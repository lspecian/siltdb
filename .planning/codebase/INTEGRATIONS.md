# External Integrations

**Analysis Date:** 2026-12-13

## APIs & External Services

**Object storage (Parquet/Iceberg data):**
- S3 and S3-compatible (MinIO, R2, Ceph, SeaweedFS) - `s3://` URLs
  - SDK/Client: `object_store::aws::AmazonS3Builder` (`src/engine.rs`)
  - Auth: `access_key_id`/`secret_access_key` in `[[object_store]]`, else `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_REGION`, etc.; options `region`, `endpoint`, `allow_http`, `anonymous`
- Google Cloud Storage - `gs://`
  - Client: `GoogleCloudStorageBuilder::from_env()` (`src/engine.rs`)
  - Auth: `service_account_path` or `GOOGLE_APPLICATION_CREDENTIALS`/`GOOGLE_*`; verified against emulator
- Azure Blob Storage - `az://`
  - Client: `MicrosoftAzureBuilder::from_env()` (`src/engine.rs`)
  - Auth: `account`, `access_key` or `AZURE_STORAGE_ACCOUNT_NAME`/`AZURE_STORAGE_ACCOUNT_KEY`; verified against emulator
- Local filesystem - plain paths in `[[table]]`, `siltdb query -t name=path`
- Config struct: `ObjectStoreConfig` in `src/config.rs`; stores are registered into the DataFusion runtime in `src/engine.rs`
- Read-through block cache wraps remote stores: `src/cache.rs` (config `[cache]`; inspect with `SELECT * FROM cache_stats()`)

**Iceberg REST catalog:**
- Read-only; tables exposed as `<name>.<namespace>.<table>`; data files read via the configured object stores
  - Client: `reqwest` in `src/iceberg/rest.rs` (endpoints `/v1/config[?warehouse=]`, `/v1/oauth/tokens`, table loading)
  - Auth: `credential = "client_id:client_secret"` (OAuth2 client credentials, token renewed; `oauth_uri` default `<uri>/v1/oauth/tokens`, `scope`) or static bearer `token`
  - Config: `IcebergCatalogConfig` (`[[iceberg_catalog]]`: name, uri, warehouse, credential, token, oauth_uri, scope)
  - Verified against Apache's REST catalog image (`tests/iceberg_rest.rs`)
- Directory-based Iceberg: `CREATE EXTERNAL TABLE t STORED AS ICEBERG LOCATION '...'` (`src/iceberg.rs`, `src/iceberg/metadata.rs`, `manifest.rs`, `prune.rs`, `field_ids.rs`, `equality.rs`, `deletion_vector.rs`); handles position deletes, v3 deletion vectors, equality deletes; tested against tables from pyiceberg and Trino

## Data Storage

**Databases:**
- None external. Optional durable local state under `[storage] data_dir` (Parquet-backed tables, metadata) via `src/storage/` (`durable.rs`, `managed.rs`, `dml.rs`, `load.rs`, `sort_key.rs`); one process per data directory

**File Storage:**
- Local filesystem and object stores above; spill files in `engine.spill_dir` (default OS temp dir)

**Caching:**
- In-process memory tier plus optional NVMe disk tier (`cache.disk_dir`), `src/cache.rs`

## Authentication & Identity

**Auth Provider:**
- Custom, in-process (`src/server/auth.rs`)
  - No `[[server.user]]` entries: no authentication (trust)
  - With users: SCRAM-SHA-256 (and SCRAM-SHA-256-PLUS channel binding over TLS); `password_hash` in PostgreSQL format (generate with `siltdb hash-password`) or plaintext `password`; `read_only` flag restricts users to queries
  - TLS: `src/server/tls.rs` (rustls + aws-lc-rs, PEM `tls_cert`/`tls_key`, `tls_required`, ALPN for PG17 direct negotiation)

## PostgreSQL Wire Protocol Clients

- Server: `pgwire` in `src/server.rs` (simple + extended protocol, binary/text results, cancellation `src/server/cancel.rs`, COPY FROM STDIN / TO STDOUT `src/server/copy.rs`, cursors `src/server/cursors.rs`, type mapping `src/server/types.rs`, SQL rewrites for client compatibility `src/server/rewrite.rs`, `pg_catalog` emulation `src/server/catalog.rs` + `src/server/catalog/`)
- Verified clients: `psql` (including `\d`, `\dt`, `\dv`, `\dn`, `\l`), PostgreSQL JDBC, `tokio-postgres` (used in `tests/server.rs`), psycopg 3, node-postgres, pgx (Go)
- Captured client catalog queries live in `tests/fixtures/pg_clients/` (psql_*.sql, jdbc_*.sql)
- Default listen `127.0.0.1:5432`

## Monitoring & Observability

**Error Tracking:**
- None

**Metrics:**
- Optional Prometheus text endpoint, `GET /metrics` and `GET /health`, plain unauthenticated HTTP on `server.metrics_port` (`src/server/metrics.rs`); metrics prefixed `siltdb_` (connections, statements by outcome, duration histogram, rows sent, query memory, cache counters)

**Logs:**
- stderr; optional per-statement query log (`server.log_queries`); `running_queries()` and `query_history()` (last 1,000) SQL functions (`src/server/activity.rs`)

## CI/CD & Deployment

**Hosting:**
- Self-hosted binary or Docker image (`Dockerfile`, port 5432); no orchestration manifests

**CI Pipeline:**
- GitHub Actions `.github/workflows/ci.yml` (fmt, clippy, test). Tests needing external services (SeaweedFS, emulators, Trino) are not part of CI; `tests/iceberg_rest.rs` uses the Iceberg REST image

**Benchmarks:**
- `scripts/compare-engines.sh` runs ClickHouse, DuckDB, Trino in Docker for `docs/benchmark-comparison.md`

## Environment Configuration

**Required env vars:**
- None required. Optional: `AWS_*`, `GOOGLE_*`, `AZURE_*` credential variables

**Secrets location:**
- Config TOML file (`access_key_id`, `secret_access_key`, `access_key`, `credential`, `token`, `password`) or environment/service-account key files; `UserConfig` has a redacting Debug impl (`src/config.rs`)

## Webhooks & Callbacks

**Incoming:**
- None (metrics/health scrape endpoint only)

**Outgoing:**
- None

---

*Integration audit: 2026-12-13*
