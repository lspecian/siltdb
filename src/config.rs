//! TOML configuration: engine resources, object stores, and tables.
//!
//! Every section is optional; `Config::default()` is a usable configuration.
//! See `siltdb.example.toml` for an annotated example.

use std::num::{NonZeroU64, NonZeroUsize};
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use datafusion::common::parquet_config::DFParquetCompression;
use serde::Deserialize;

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Config {
    pub engine: EngineConfig,
    pub server: ServerConfig,
    pub cache: CacheConfig,
    pub storage: StorageConfig,

    /// Raw DataFusion option overrides, applied after siltdb's tuned defaults.
    /// Nested tables are flattened into dotted keys, so
    /// `[datafusion] execution.parquet.pushdown_filters = false` sets
    /// `datafusion.execution.parquet.pushdown_filters`.
    pub datafusion: toml::Table,

    #[serde(rename = "object_store")]
    pub object_stores: Vec<ObjectStoreConfig>,

    #[serde(rename = "table")]
    pub tables: Vec<TableConfig>,

    #[serde(rename = "iceberg_catalog")]
    pub iceberg_catalogs: Vec<IcebergCatalogConfig>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct EngineConfig {
    /// Partitions (and therefore cores) used per query. 0 means all cores.
    pub target_partitions: usize,

    /// Rows per record batch flowing between operators.
    pub batch_size: NonZeroUsize,

    /// Size of the query memory pool in MiB. When unset, 75% of the memory
    /// available to the process (cgroup limit if present, else physical RAM).
    pub memory_limit_mb: Option<NonZeroUsize>,

    /// Directory for spill files. When unset, the OS temp directory.
    pub spill_dir: Option<PathBuf>,

    /// Cap on total spill file size in MiB. When unset, DataFusion's default.
    pub max_spill_mb: Option<u64>,

    /// Merge the sorted partitions of a large sort on every core rather than
    /// one. Faster, and holds the sorted rows in memory while it merges;
    /// when the memory pool has no room it merges on one core as before.
    pub parallel_merge: bool,

    /// Compute several `COUNT(DISTINCT ...)` in one query one column at a
    /// time, each removing its duplicates on every core, and join the
    /// results. Faster where there are few groups; reads the input once per
    /// column.
    pub split_distinct_counts: bool,

    /// Run anti joins on one integer key (`NOT EXISTS` with an equality)
    /// against a set of the other side's distinct keys, built on every
    /// core, instead of a hash join of every row of both sides.
    pub set_anti_joins: bool,

    /// Run `GROUP BY` on one integer key with counts, sums, minimums and
    /// maximums in one pass on every core, keeping each group's key and
    /// aggregates together in one hash table, instead of two stages joined by
    /// a repartition. Used where the input's statistics bound the number of
    /// groups, by the range of the key or the count of rows, to what fits in
    /// a quarter of the memory pool, as its groups are held in memory rather
    /// than spilled.
    pub integer_group_by: bool,
}

impl Default for EngineConfig {
    fn default() -> Self {
        Self {
            target_partitions: 0,
            batch_size: NonZeroUsize::new(8192).unwrap_or(NonZeroUsize::MIN),
            memory_limit_mb: None,
            spill_dir: None,
            max_spill_mb: None,
            parallel_merge: true,
            split_distinct_counts: true,
            set_anti_joins: true,
            integer_group_by: true,
        }
    }
}

/// Durable state: managed tables and the catalog.
#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct StorageConfig {
    /// Directory owned by one siltdb process. When set, `CREATE TABLE` makes
    /// Parquet-backed tables here, and tables, views and schemas created
    /// through SQL survive a restart. When unset, they live in memory only.
    pub data_dir: Option<PathBuf>,

    /// Once a table has this many small files, they are merged into one in
    /// the background. 0 turns automatic compaction off.
    pub compact_after_files: usize,

    /// Flush table files to disk before a statement that wrote them returns,
    /// so that what a client was told is stored survives a power failure.
    /// Turning it off makes small writes faster and leaves that to the
    /// operating system's write-back.
    pub sync_writes: bool,

    /// The Parquet codec of table files: `lz4_raw` (the default), `zstd(N)`,
    /// `snappy`, `gzip(N)`, `brotli(N)` or `uncompressed`. LZ4 decodes the
    /// fastest; ZSTD's files are about a third smaller. Exports with `COPY
    /// ... TO` follow DataFusion's own setting instead.
    pub compression: String,
}

impl Default for StorageConfig {
    fn default() -> Self {
        Self {
            data_dir: None,
            compact_after_files: 16,
            sync_writes: true,
            compression: "lz4_raw".to_string(),
        }
    }
}

/// The read-through block cache in front of object stores.
#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct CacheConfig {
    /// Cache ranged reads from the `[[object_store]]` buckets.
    pub enabled: bool,

    /// Memory tier size in MiB; 0 disables the tier. This memory is separate
    /// from, and in addition to, `engine.memory_limit_mb`.
    pub memory_mb: u64,

    /// Directory for the disk tier, ideally on local NVMe. Unset disables
    /// the tier. The directory must not be shared between processes, and its
    /// cached blocks are discarded on start.
    pub disk_dir: Option<PathBuf>,

    /// Disk tier size in MiB.
    pub disk_mb: u64,

    /// Cache block size in KiB. Reads are fetched and cached in whole blocks.
    pub block_kb: NonZeroU64,

    /// Also cache local files. The OS page cache already does this for local
    /// disks; enable it for network filesystems (NFS, EFS, ...).
    pub local_files: bool,
}

impl Default for CacheConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            memory_mb: 512,
            disk_dir: None,
            disk_mb: 10 * 1024,
            block_kb: NonZeroU64::new(1024).unwrap_or(NonZeroU64::MIN),
            local_files: false,
        }
    }
}

/// The PostgreSQL wire-protocol listener.
#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ServerConfig {
    /// Address to bind. Without configured users the server does not
    /// authenticate clients, so the default accepts local connections only.
    pub host: String,
    pub port: u16,

    /// Accounts allowed to connect, authenticated with SCRAM-SHA-256. When
    /// empty, every client is accepted without a password.
    #[serde(rename = "user")]
    pub users: Vec<UserConfig>,

    /// PEM certificate chain and private key. When both are set, clients may
    /// connect over TLS.
    pub tls_cert: Option<PathBuf>,
    pub tls_key: Option<PathBuf>,

    /// Refuse connections that do not use TLS.
    pub tls_required: bool,

    /// Write one line per statement to stderr: user, duration, outcome and
    /// the statement text, which may contain sensitive literals.
    pub log_queries: bool,

    /// Stop any statement that runs longer than this many seconds; 0 means
    /// no limit. A session changes its own with `SET statement_timeout`.
    pub statement_timeout_secs: u64,

    /// Serve Prometheus metrics over plain HTTP on this port of `host`, at
    /// `/metrics`. The endpoint has no authentication. Off when unset.
    pub metrics_port: Option<u16>,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            host: "127.0.0.1".to_string(),
            port: 5432,
            users: Vec::new(),
            tls_cert: None,
            tls_key: None,
            tls_required: false,
            log_queries: false,
            statement_timeout_secs: 0,
            metrics_port: None,
        }
    }
}

/// A login accepted by the server.
#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UserConfig {
    pub name: String,
    /// The password in plain text. Set this or `password_hash`.
    #[serde(default)]
    pub password: Option<String>,
    /// The password as a SCRAM-SHA-256 verifier, in the form PostgreSQL
    /// keeps in `pg_authid.rolpassword`:
    /// `SCRAM-SHA-256$<iterations>:<salt>$<StoredKey>:<ServerKey>`.
    /// `siltdb hash-password` makes one.
    #[serde(default)]
    pub password_hash: Option<String>,

    /// Limits the user to reading: queries, `EXPLAIN` and session settings.
    /// Statements that create, change or drop anything, or write files, are
    /// refused.
    #[serde(default)]
    pub read_only: bool,
}

// Configs get logged and printed in errors; the password must not follow.
impl std::fmt::Debug for UserConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("UserConfig")
            .field("name", &self.name)
            .field("password", &self.password.as_ref().map(|_| "<redacted>"))
            .field(
                "password_hash",
                &self.password_hash.as_ref().map(|_| "<redacted>"),
            )
            .field("read_only", &self.read_only)
            .finish()
    }
}

/// An S3-compatible bucket. Anything left unset falls back to the standard
/// `AWS_*` environment variables.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ObjectStoreConfig {
    /// Bucket URL: `s3://bucket` for S3 and compatible stores,
    /// `gs://bucket` for Google Cloud Storage, `az://container` for Azure
    /// Blob Storage.
    pub url: String,
    /// S3: the region.
    pub region: Option<String>,
    /// A custom endpoint: MinIO, R2 or Ceph for S3, an emulator for Google
    /// Cloud Storage or Azure.
    pub endpoint: Option<String>,
    /// S3 credentials.
    pub access_key_id: Option<String>,
    pub secret_access_key: Option<String>,
    pub session_token: Option<String>,
    /// Google Cloud Storage: a service account key file.
    pub service_account_path: Option<String>,
    /// Azure: the storage account and its access key.
    pub account: Option<String>,
    pub access_key: Option<String>,
    /// Permit plain-HTTP endpoints (local emulators).
    #[serde(default)]
    pub allow_http: bool,
    /// Send no credentials, for public buckets and emulators.
    #[serde(default)]
    pub anonymous: bool,
}

/// An Iceberg REST catalog, whose tables are queried as
/// `<name>.<namespace>.<table>`. Its tables' files are read through the
/// configured `[[object_store]]`s.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IcebergCatalogConfig {
    /// The SQL catalog name.
    pub name: String,
    /// The catalog's base URL, such as `http://localhost:8181`.
    pub uri: String,
    /// The warehouse to ask the catalog for, if it serves several.
    pub warehouse: Option<String>,
    /// A bearer token.
    pub token: Option<String>,
    /// OAuth2 client credentials, `client_id:client_secret`, exchanged for
    /// a token at the catalog's token endpoint.
    pub credential: Option<String>,
    /// The token endpoint, by default `<uri>/v1/oauth/tokens`.
    pub oauth_uri: Option<String>,
    /// The scope to ask the token endpoint for.
    #[serde(default = "default_scope")]
    pub scope: String,
}

fn default_scope() -> String {
    "catalog".to_string()
}

/// A Parquet file or directory exposed as a SQL table.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TableConfig {
    /// Table name, optionally schema-qualified.
    pub name: String,
    /// Local path (relative paths resolve against the working directory) or
    /// an `s3://bucket/prefix` URL covered by an `[[object_store]]` entry.
    pub location: String,
}

impl Config {
    pub fn load(path: &Path) -> Result<Self> {
        let text = std::fs::read_to_string(path)
            .with_context(|| format!("reading config file {}", path.display()))?;
        Self::parse(&text).with_context(|| format!("parsing config file {}", path.display()))
    }

    pub fn parse(text: &str) -> Result<Self> {
        let config: Self = toml::from_str(text)?;
        config
            .storage
            .compression
            .parse::<DFParquetCompression>()
            .with_context(|| format!("storage.compression = {:?}", config.storage.compression))?;
        for user in &config.server.users {
            if user.password.is_some() == user.password_hash.is_some() {
                anyhow::bail!(
                    "server user {} needs exactly one of password and password_hash",
                    user.name
                );
            }
        }
        for catalog in &config.iceberg_catalogs {
            if catalog.token.is_some() && catalog.credential.is_some() {
                anyhow::bail!(
                    "iceberg_catalog {} takes a token or a credential, not both",
                    catalog.name
                );
            }
            if let Some(credential) = &catalog.credential
                && !credential.contains(':')
            {
                anyhow::bail!(
                    "iceberg_catalog {}'s credential is client_id:client_secret",
                    catalog.name
                );
            }
        }
        Ok(config)
    }

    /// The `[datafusion]` section as `(key, value)` pairs in the form
    /// DataFusion's `ConfigOptions::set` expects.
    pub fn datafusion_overrides(&self) -> Result<Vec<(String, String)>> {
        let mut out = Vec::new();
        flatten("datafusion", &self.datafusion, &mut out)?;
        Ok(out)
    }
}

fn flatten(prefix: &str, table: &toml::Table, out: &mut Vec<(String, String)>) -> Result<()> {
    for (key, value) in table {
        let key = format!("{prefix}.{key}");
        match value {
            toml::Value::Table(nested) => flatten(&key, nested, out)?,
            toml::Value::String(s) => out.push((key, s.clone())),
            toml::Value::Integer(_) | toml::Value::Float(_) | toml::Value::Boolean(_) => {
                out.push((key, value.to_string()))
            }
            other => bail!(
                "option {key} must be a string, number, or boolean, got {}",
                other.type_str()
            ),
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_config_uses_defaults() {
        let config = Config::parse("").unwrap();
        assert_eq!(config.engine.target_partitions, 0);
        assert_eq!(config.engine.batch_size.get(), 8192);
        assert!(config.engine.memory_limit_mb.is_none());
        assert_eq!(config.server.host, "127.0.0.1");
        assert_eq!(config.server.port, 5432);
        assert!(config.server.users.is_empty());
        assert!(config.server.tls_cert.is_none());
        assert!(!config.server.tls_required);
        assert!(config.storage.data_dir.is_none());
        assert_eq!(config.storage.compact_after_files, 16);
        assert!(config.storage.sync_writes);
        assert!(config.cache.enabled);
        assert_eq!(config.cache.memory_mb, 512);
        assert_eq!(config.cache.block_kb.get(), 1024);
        assert!(config.cache.disk_dir.is_none());
        assert!(config.tables.is_empty());
        assert!(config.object_stores.is_empty());
        assert!(config.datafusion_overrides().unwrap().is_empty());
    }

    #[test]
    fn parses_full_config() {
        let config = Config::parse(
            r#"
            [engine]
            target_partitions = 4
            batch_size = 4096
            memory_limit_mb = 512
            spill_dir = "/var/tmp/silt"
            max_spill_mb = 2048

            [server]
            host = "0.0.0.0"
            port = 15432

            [storage]
            data_dir = "/var/lib/siltdb"
            compact_after_files = 0
            sync_writes = false

            [cache]
            memory_mb = 64
            disk_dir = "/mnt/nvme/silt-cache"
            disk_mb = 2048
            block_kb = 4096
            local_files = true

            [[object_store]]
            url = "s3://lake"
            region = "eu-west-1"
            endpoint = "http://localhost:9000"
            allow_http = true

            [[table]]
            name = "orders"
            location = "s3://lake/orders/"

            [[table]]
            name = "customers"
            location = "data/customers.parquet"
            "#,
        )
        .unwrap();

        assert_eq!(config.engine.target_partitions, 4);
        assert_eq!(config.engine.batch_size.get(), 4096);
        assert_eq!(
            config.engine.memory_limit_mb.map(NonZeroUsize::get),
            Some(512)
        );
        assert_eq!(
            config.engine.spill_dir,
            Some(PathBuf::from("/var/tmp/silt"))
        );
        assert_eq!(config.engine.max_spill_mb, Some(2048));
        assert_eq!(config.server.host, "0.0.0.0");
        assert_eq!(config.server.port, 15432);
        assert_eq!(
            config.storage.data_dir,
            Some(PathBuf::from("/var/lib/siltdb"))
        );
        assert_eq!(config.storage.compact_after_files, 0);
        assert!(!config.storage.sync_writes);
        assert_eq!(config.cache.memory_mb, 64);
        assert_eq!(
            config.cache.disk_dir,
            Some(PathBuf::from("/mnt/nvme/silt-cache"))
        );
        assert_eq!(config.cache.disk_mb, 2048);
        assert_eq!(config.cache.block_kb.get(), 4096);
        assert!(config.cache.local_files);
        assert_eq!(config.object_stores.len(), 1);
        assert!(config.object_stores[0].allow_http);
        assert_eq!(config.tables.len(), 2);
        assert_eq!(config.tables[1].location, "data/customers.parquet");
    }

    #[test]
    fn parses_server_users_and_tls() {
        let config = Config::parse(
            r#"
            [server]
            tls_cert = "/etc/siltdb/server.crt"
            tls_key = "/etc/siltdb/server.key"
            tls_required = true
            metrics_port = 9187
            statement_timeout_secs = 300

            [[server.user]]
            name = "analyst"
            password = "s3cret"

            [[server.user]]
            name = "etl"
            password = "hunter2"
            read_only = true
            "#,
        )
        .unwrap();

        let server = &config.server;
        assert_eq!(
            server.tls_cert,
            Some(PathBuf::from("/etc/siltdb/server.crt"))
        );
        assert_eq!(
            server.tls_key,
            Some(PathBuf::from("/etc/siltdb/server.key"))
        );
        assert!(server.tls_required);
        assert_eq!(server.metrics_port, Some(9187));
        assert_eq!(server.statement_timeout_secs, 300);
        assert_eq!(server.users.len(), 2);
        assert_eq!(server.users[0].name, "analyst");
        assert_eq!(server.users[1].password.as_deref(), Some("hunter2"));
        assert!(server.users[1].read_only);
        assert!(!server.users[0].read_only);

        // Passwords stay out of debug output.
        let debug = format!("{config:?}");
        assert!(debug.contains("analyst"));
        assert!(!debug.contains("s3cret") && !debug.contains("hunter2"));

        assert!(Config::parse("[[server.user]]\nname = \"a\"").is_err());
        assert!(
            Config::parse("[[server.user]]\nname = \"a\"\npassword = \"b\"\nrole = \"x\"").is_err()
        );
    }

    #[test]
    fn flattens_datafusion_overrides() {
        let config = Config::parse(
            r#"
            [datafusion]
            execution.parquet.pushdown_filters = false
            execution.sort_spill_reservation_bytes = 1048576
            "sql_parser.dialect" = "PostgreSQL"
            "#,
        )
        .unwrap();

        let mut overrides = config.datafusion_overrides().unwrap();
        overrides.sort();
        assert_eq!(
            overrides,
            [
                ("datafusion.execution.parquet.pushdown_filters", "false"),
                (
                    "datafusion.execution.sort_spill_reservation_bytes",
                    "1048576"
                ),
                ("datafusion.sql_parser.dialect", "PostgreSQL"),
            ]
            .map(|(k, v)| (k.to_string(), v.to_string()))
        );
    }

    #[test]
    fn rejects_unknown_fields() {
        assert!(Config::parse("[engine]\nbatchsize = 1").is_err());
        assert!(
            Config::parse("[[table]]\nname = \"t\"\nlocation = \"x\"\nformat = \"csv\"").is_err()
        );
    }

    #[test]
    fn rejects_zero_sizes() {
        assert!(Config::parse("[engine]\nbatch_size = 0").is_err());
        assert!(Config::parse("[engine]\nmemory_limit_mb = 0").is_err());
        assert!(Config::parse("[cache]\nblock_kb = 0").is_err());
    }

    #[test]
    fn rejects_non_scalar_override() {
        let config = Config::parse("[datafusion]\nexecution.batch_size = [1, 2]").unwrap();
        assert!(config.datafusion_overrides().is_err());
    }
}
