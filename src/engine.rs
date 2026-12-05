//! The query engine: a DataFusion `SessionContext` tuned for analytical
//! Parquet scans, with a bounded, spill-capable memory pool.

mod anti_join;
mod column_names;
mod distinct_count_exec;
mod distinct_counts;
mod integer_group_by;
mod keys;
mod parallel_merge;

use std::collections::VecDeque;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use anyhow::{Context, Result, bail};
use datafusion::arrow::array::{ArrayRef, Float64Array, RecordBatch, UInt64Array};
use datafusion::catalog::{TableFunctionArgs, TableFunctionImpl, TableProvider};
use datafusion::common::{TableReference, plan_datafusion_err, plan_err};
use datafusion::dataframe::DataFrame;
use datafusion::datasource::MemTable;
use datafusion::error::Result as DfResult;
use datafusion::execution::memory_pool::{
    FairSpillPool, MemoryConsumer, MemoryLimit, MemoryPool, MemoryReservation, TrackConsumersPool,
};
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::execution::runtime_env::{RuntimeEnv, RuntimeEnvBuilder};
use datafusion::execution::session_state::SessionStateBuilder;
use datafusion::logical_expr::LogicalPlan;
use datafusion::physical_optimizer::optimizer::PhysicalOptimizer;
use datafusion::prelude::{SessionConfig, SessionContext};
use datafusion::sql::parser::{DFParserBuilder, Statement};
use datafusion::sql::sqlparser::ast::{ObjectType, Statement as SqlStatement};
use datafusion::sql::sqlparser::dialect::dialect_from_str;
use object_store::ClientOptions;
use object_store::ObjectStore;
use object_store::aws::AmazonS3Builder;
use object_store::azure::MicrosoftAzureBuilder;
use object_store::gcp::{GoogleCloudStorageBuilder, GoogleConfigKey};
use object_store::local::LocalFileSystem;
use url::Url;

use self::distinct_counts::{DistinctCounts, SiltQueryPlanner};
use self::integer_group_by::IntegerGroupBy;
use self::parallel_merge::ParallelMerge;
use crate::cache::{BlockCache, CacheMetrics};
use crate::config::{Config, EngineConfig, ObjectStoreConfig};
use crate::storage::{BulkLoad, Compaction, DropIndex, Storage};

const MIB: usize = 1024 * 1024;

/// Share of process-visible memory given to the query pool when no explicit
/// limit is configured. DataFusion does not track every allocation, so the
/// remainder is headroom for untracked memory and the rest of the process.
const DEFAULT_MEMORY_FRACTION: f64 = 0.75;

pub struct Engine {
    ctx: SessionContext,
    cache: Option<Arc<BlockCache>>,
    storage: Option<Arc<Storage>>,
    memory_peak: Arc<AtomicUsize>,
}

impl Engine {
    /// Builds the session, registers the configured object stores, then the
    /// configured tables (which reads their Parquet footers to infer schemas).
    pub async fn new(config: &Config) -> Result<Self> {
        let memory_peak = Arc::new(AtomicUsize::new(0));
        let mut state = SessionStateBuilder::new()
            .with_config(session_config(config)?)
            .with_runtime_env(runtime_env(&config.engine, memory_peak.clone())?)
            .with_default_features()
            .with_table_factory(
                crate::iceberg::FORMAT,
                Arc::new(crate::iceberg::IcebergTableFactory),
            );
        if config.engine.split_distinct_counts {
            state = state
                .with_optimizer_rule(Arc::new(DistinctCounts))
                .with_query_planner(Arc::new(SiltQueryPlanner::default()));
        }
        if config.engine.set_anti_joins || config.engine.integer_group_by {
            let mut rules = PhysicalOptimizer::new().rules;
            if config.engine.set_anti_joins {
                anti_join::add_set_anti_join(&mut rules);
            }
            if config.engine.integer_group_by {
                // Before distribution is enforced, so that the operator's
                // output is repartitioned only where a parent needs it.
                let before = rules
                    .iter()
                    .position(|rule| rule.name() == "EnsureRequirements")
                    .unwrap_or(rules.len());
                let rule = IntegerGroupBy {
                    memory_budget: memory_pool_bytes(&config.engine)? / 4,
                };
                rules.insert(before, Arc::new(rule));
            }
            state = state.with_physical_optimizer_rules(rules);
        }
        if config.engine.parallel_merge {
            // After DataFusion's own rules, which decide where merges go.
            state = state.with_physical_optimizer_rule(Arc::new(ParallelMerge));
        }
        let ctx = SessionContext::new_with_state(state.build());
        // One cache serves every wrapped store, so they share its budget.
        let cached =
            config.cache.enabled && (config.cache.local_files || !config.object_stores.is_empty());
        let cache = if cached {
            Some(BlockCache::new(&config.cache)?)
        } else {
            None
        };
        let wrap = |store: Arc<dyn ObjectStore>| match &cache {
            Some(cache) => cache.wrap(store),
            None => store,
        };
        for store in &config.object_stores {
            let (url, remote) = remote_store(store)?;
            ctx.register_object_store(&url, wrap(remote));
        }
        if let Some(cache) = &cache {
            if config.cache.local_files {
                let local: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new());
                ctx.register_object_store(ObjectStoreUrl::local_filesystem().as_ref(), wrap(local));
            }
            ctx.register_udtf(
                "cache_stats",
                Arc::new(CacheStatsFunction {
                    cache: cache.clone(),
                }),
            );
        }

        let views = ctx
            .state()
            .config_options()
            .execution
            .parquet
            .schema_force_view_types;
        for catalog in &config.iceberg_catalogs {
            let provider = crate::iceberg::RestCatalog::new(catalog, views)
                .with_context(|| format!("iceberg_catalog {}", catalog.name))?;
            ctx.register_catalog(&catalog.name, Arc::new(provider));
        }

        let storage = match &config.storage.data_dir {
            Some(data_dir) => Some(Arc::new(Storage::open(data_dir, &config.storage)?)),
            None => None,
        };
        let engine = Self {
            ctx,
            cache,
            storage,
            memory_peak,
        };
        for table in &config.tables {
            engine
                .register_parquet(&table.name, &table.location)
                .await?;
        }
        // After the configured tables, which recorded views may refer to.
        if let Some(storage) = &engine.storage {
            storage.restore(&engine.ctx).await;
        }
        Ok(engine)
    }

    pub fn context(&self) -> &SessionContext {
        &self.ctx
    }

    /// Registers a Parquet file or directory as a table.
    ///
    /// Goes through `CREATE EXTERNAL TABLE` so config-declared tables behave
    /// exactly like SQL-declared ones (schema and Hive-partition inference).
    pub async fn register_parquet(&self, name: &str, location: &str) -> Result<()> {
        let ddl = format!(
            "CREATE EXTERNAL TABLE {} STORED AS PARQUET LOCATION '{}'",
            TableReference::parse_str(name).to_quoted_string(),
            location.replace('\'', "''"),
        );
        self.ctx
            .sql(&ddl)
            .await
            .with_context(|| format!("registering table {name} at {location}"))?;
        Ok(())
    }

    /// A session for one client connection. It shares this engine's tables,
    /// object stores and memory pool, but has its own copy of the settings,
    /// so one connection's `SET` does not leak into the others.
    pub fn new_session(&self) -> Engine {
        Engine {
            ctx: SessionContext::new_with_state(self.ctx.state()),
            cache: self.cache.clone(),
            storage: self.storage.clone(),
            memory_peak: self.memory_peak.clone(),
        }
    }

    /// The most query memory, in bytes, reserved at one time across all
    /// sessions since the engine started or the peak was last reset.
    pub fn memory_peak(&self) -> usize {
        self.memory_peak.load(Ordering::Relaxed)
    }

    /// Query memory, in bytes, reserved right now across all sessions.
    pub fn memory_reserved(&self) -> usize {
        self.ctx.runtime_env().memory_pool.reserved()
    }

    /// The size of the query memory pool in bytes.
    pub fn memory_limit(&self) -> Option<usize> {
        match self.ctx.runtime_env().memory_pool.memory_limit() {
            MemoryLimit::Finite(bytes) => Some(bytes),
            _ => None,
        }
    }

    /// Restarts [`Engine::memory_peak`] from the current reservation.
    pub fn reset_memory_peak(&self) {
        let reserved = self.ctx.runtime_env().memory_pool.reserved();
        self.memory_peak.store(reserved, Ordering::Relaxed);
    }

    /// Merges the small files of a table created with `CREATE TABLE` into
    /// one. Returns `None` when there was nothing to merge. This also
    /// happens in the background as tables accumulate files.
    pub async fn compact_table(&self, name: &str) -> DfResult<Option<Compaction>> {
        let Some(storage) = &self.storage else {
            return plan_err!("compaction needs storage.data_dir to be configured");
        };
        storage
            .compact(&self.ctx, &TableReference::parse_str(name))
            .await
    }

    /// Starts a bulk load into a table that siltdb stores, streamed to disk
    /// and added to the table in one step on commit. `None` for any other
    /// table, which takes rows through an insert.
    pub async fn begin_load(&self, table: &TableReference) -> DfResult<Option<BulkLoad>> {
        match &self.storage {
            Some(storage) => storage.begin_load(&self.ctx, table).await,
            None => Ok(None),
        }
    }

    /// Counters of the object store cache, when one is in use. Also
    /// available in SQL as `SELECT * FROM cache_stats()`.
    pub fn cache_metrics(&self) -> Option<CacheMetrics> {
        self.cache.as_ref().map(|cache| cache.metrics())
    }

    /// Splits a SQL script into statements using the session's dialect.
    pub fn parse(&self, sql: &str) -> DfResult<VecDeque<Statement>> {
        let state = self.ctx.state();
        let parser_options = &state.config().options().sql_parser;
        let dialect = dialect_from_str(parser_options.dialect).ok_or_else(|| {
            plan_datafusion_err!("unsupported SQL dialect: {}", parser_options.dialect)
        })?;
        DFParserBuilder::new(sql)
            .with_dialect(dialect.as_ref())
            .with_recursion_limit(parser_options.recursion_limit.get())
            .build()?
            .parse_statements()
    }

    /// Plans one statement without running it.
    pub async fn plan(&self, statement: Statement) -> DfResult<LogicalPlan> {
        if let Some(drop) = drop_index(&statement) {
            if self.storage.is_none() {
                return plan_err!("indexes need storage.data_dir to be configured");
            }
            return Ok(drop);
        }
        let plan = self
            .ctx
            .state()
            .statement_to_plan(statement.clone())
            .await?;
        column_names::rename(&statement, plan)
    }

    /// Runs a plan. DDL takes effect immediately; queries run when the
    /// returned `DataFrame` is collected or streamed.
    pub async fn run(&self, plan: LogicalPlan) -> DfResult<DataFrame> {
        match &self.storage {
            Some(storage) => storage.run(&self.ctx, plan).await,
            None => self.ctx.execute_logical_plan(plan).await,
        }
    }

    /// Plans and runs one statement. See [`Engine::run`].
    pub async fn execute(&self, statement: Statement) -> DfResult<DataFrame> {
        self.run(self.plan(statement).await?).await
    }
}

fn session_config(config: &Config) -> Result<SessionConfig> {
    let engine = &config.engine;

    // Several of these match DataFusion's current defaults. They are pinned
    // anyway so an upstream default change cannot silently detune the engine.
    let mut session = SessionConfig::new()
        .with_information_schema(true)
        .with_target_partitions(engine.target_partitions) // 0 selects all cores
        .with_batch_size(engine.batch_size.get())
        .with_repartition_file_scans(true)
        .with_repartition_joins(true)
        .with_repartition_aggregations(true)
        .with_repartition_windows(true)
        .with_repartition_sorts(true)
        .with_round_robin_repartition(true)
        .with_collect_statistics(true)
        .with_parquet_pruning(true)
        .with_parquet_page_index_pruning(true)
        .with_parquet_bloom_filter_pruning(true);

    let options = session.options_mut();
    // Late materialization: evaluate predicates while decoding, cheapest and
    // most selective first, so non-matching rows are never materialized.
    options.execution.parquet.pushdown_filters = true;
    options.execution.parquet.reorder_filters = true;
    // Stop pre-aggregating in each partition once it is seen to keep more
    // than half its rows (DataFusion: 80%): hashing rows twice costs more
    // than it saves when grouping by high-cardinality keys. At 50M rows it
    // cut COUNT(DISTINCT) by 12% and a ranking window by 15%.
    options
        .execution
        .skip_partial_aggregation_probe_ratio_threshold = 0.5;

    for (key, value) in config.datafusion_overrides()? {
        options
            .set(&key, &value)
            .with_context(|| format!("applying [datafusion] option {key} = {value}"))?;
    }
    Ok(session)
}

/// The size of the query memory pool.
fn memory_pool_bytes(engine: &EngineConfig) -> Result<usize> {
    Ok(match engine.memory_limit_mb {
        Some(mb) => mb.get().saturating_mul(MIB),
        None => default_memory_limit()?,
    })
}

fn runtime_env(engine: &EngineConfig, peak: Arc<AtomicUsize>) -> Result<Arc<RuntimeEnv>> {
    let pool_bytes = memory_pool_bytes(engine)?;
    // FairSpillPool divides memory evenly among spilling operators (sorts,
    // aggregations), so one large operator cannot starve the others into
    // failing. The tracking wrapper names the top consumers in any
    // "resources exhausted" error.
    let pool = PeakTrackingPool {
        inner: TrackConsumersPool::new(
            FairSpillPool::new(pool_bytes),
            NonZeroUsize::new(5).unwrap_or(NonZeroUsize::MIN),
        ),
        peak,
    };

    let mut builder = RuntimeEnvBuilder::new().with_memory_pool(Arc::new(pool));
    if let Some(dir) = &engine.spill_dir {
        std::fs::create_dir_all(dir)
            .with_context(|| format!("creating spill directory {}", dir.display()))?;
        builder = builder.with_temp_file_path(dir);
    }
    if let Some(mb) = engine.max_spill_mb {
        builder = builder.with_max_temp_directory_size(mb.saturating_mul(MIB as u64));
    }
    builder.build_arc().context("building DataFusion runtime")
}

/// A memory pool that records the high-water mark of its reservation.
#[derive(Debug)]
struct PeakTrackingPool<P> {
    inner: P,
    peak: Arc<AtomicUsize>,
}

impl<P: MemoryPool> PeakTrackingPool<P> {
    fn record(&self) {
        self.peak
            .fetch_max(self.inner.reserved(), Ordering::Relaxed);
    }
}

impl<P: MemoryPool> std::fmt::Display for PeakTrackingPool<P> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(&self.inner, f)
    }
}

impl<P: MemoryPool> MemoryPool for PeakTrackingPool<P> {
    fn name(&self) -> &str {
        self.inner.name()
    }

    fn register(&self, consumer: &MemoryConsumer) {
        self.inner.register(consumer)
    }

    fn unregister(&self, consumer: &MemoryConsumer) {
        self.inner.unregister(consumer)
    }

    fn grow(&self, reservation: &MemoryReservation, additional: usize) {
        self.inner.grow(reservation, additional);
        self.record();
    }

    fn shrink(&self, reservation: &MemoryReservation, shrink: usize) {
        self.inner.shrink(reservation, shrink)
    }

    fn try_grow(&self, reservation: &MemoryReservation, additional: usize) -> DfResult<()> {
        self.inner.try_grow(reservation, additional)?;
        self.record();
        Ok(())
    }

    fn reserved(&self) -> usize {
        self.inner.reserved()
    }

    fn memory_limit(&self) -> MemoryLimit {
        self.inner.memory_limit()
    }
}

fn default_memory_limit() -> Result<usize> {
    let mut system = sysinfo::System::new()
        .context("detecting system memory; set engine.memory_limit_mb explicitly")?;
    system.refresh_memory();
    // Prefer the cgroup limit so a container's allowance is respected.
    let total = system
        .cgroup_limits()
        .map_or(system.total_memory(), |limits| limits.total_memory);
    Ok((total as f64 * DEFAULT_MEMORY_FRACTION) as usize)
}

/// Builds the client for one configured bucket, from its URL's scheme.
fn remote_store(store: &ObjectStoreConfig) -> Result<(Url, Arc<dyn ObjectStore>)> {
    let url = Url::parse(&store.url)
        .with_context(|| format!("invalid object store url {}", store.url))?;
    let client: Arc<dyn ObjectStore> = match url.scheme() {
        "s3" | "s3a" => s3_store(store, &url)?,
        "gs" => gcs_store(store, &url)?,
        "az" | "azure" | "abfs" | "abfss" => azure_store(store, &url)?,
        _ => bail!(
            "unsupported object store url {}: use s3://, gs:// or az://",
            store.url
        ),
    };
    Ok((url, client))
}

/// Google Cloud Storage. Credentials come from `GOOGLE_*` environment
/// variables, or the configured service account; explicit config wins.
fn gcs_store(store: &ObjectStoreConfig, url: &Url) -> Result<Arc<dyn ObjectStore>> {
    let mut builder = GoogleCloudStorageBuilder::from_env().with_url(url.as_str());
    if let Some(path) = &store.service_account_path {
        builder = builder.with_service_account_path(path);
    }
    if let Some(endpoint) = &store.endpoint {
        builder = builder.with_config(GoogleConfigKey::BaseUrl, endpoint);
    }
    if store.anonymous {
        builder = builder.with_config(GoogleConfigKey::SkipSignature, "true");
    }
    if store.allow_http {
        builder = builder.with_client_options(ClientOptions::new().with_allow_http(true));
    }
    let client = builder
        .build()
        .with_context(|| format!("configuring object store {}", store.url))?;
    Ok(Arc::new(client))
}

/// Azure Blob Storage. Credentials come from `AZURE_*` environment
/// variables, or the configured account and key; explicit config wins.
fn azure_store(store: &ObjectStoreConfig, url: &Url) -> Result<Arc<dyn ObjectStore>> {
    let mut builder = MicrosoftAzureBuilder::from_env().with_url(url.as_str());
    if let Some(account) = &store.account {
        builder = builder.with_account(account);
    }
    if let Some(key) = &store.access_key {
        builder = builder.with_access_key(key);
    }
    if let Some(endpoint) = &store.endpoint {
        builder = builder.with_endpoint(endpoint.clone());
    }
    if store.anonymous {
        builder = builder.with_skip_signature(true);
    }
    if store.allow_http {
        builder = builder.with_allow_http(true);
    }
    let client = builder
        .build()
        .with_context(|| format!("configuring object store {}", store.url))?;
    Ok(Arc::new(client))
}

/// S3 and the stores that speak its protocol.
fn s3_store(store: &ObjectStoreConfig, url: &Url) -> Result<Arc<dyn ObjectStore>> {
    // Start from AWS_* environment variables; explicit config wins.
    let mut builder = AmazonS3Builder::from_env().with_url(url.as_str());
    if let Some(region) = &store.region {
        builder = builder.with_region(region);
    }
    if let Some(endpoint) = &store.endpoint {
        builder = builder.with_endpoint(endpoint);
    }
    if let Some(key) = &store.access_key_id {
        builder = builder.with_access_key_id(key);
    }
    if let Some(secret) = &store.secret_access_key {
        builder = builder.with_secret_access_key(secret);
    }
    if let Some(token) = &store.session_token {
        builder = builder.with_token(token);
    }
    if store.allow_http {
        builder = builder.with_allow_http(true);
    }
    if store.anonymous {
        builder = builder.with_skip_signature(true);
    }

    let s3 = builder
        .build()
        .with_context(|| format!("configuring object store {}", store.url))?;
    Ok(Arc::new(s3))
}

/// The plan of a `DROP INDEX` statement, which DataFusion does not plan.
fn drop_index(statement: &Statement) -> Option<LogicalPlan> {
    let Statement::Statement(statement) = statement else {
        return None;
    };
    let SqlStatement::Drop {
        object_type: ObjectType::Index,
        if_exists,
        names,
        ..
    } = statement.as_ref()
    else {
        return None;
    };
    // Unquoted names fold to lower case, as everywhere in the engine.
    let names = names
        .iter()
        .map(|name| {
            let parts: Vec<String> = name
                .0
                .iter()
                .filter_map(|part| part.as_ident())
                .map(|ident| match ident.quote_style {
                    Some(_) => ident.value.clone(),
                    None => ident.value.to_ascii_lowercase(),
                })
                .collect();
            // An index belongs to its table's schema; only its own name is
            // kept, and index names are unique across the catalog.
            parts.last().cloned().unwrap_or_default()
        })
        .collect();
    Some(DropIndex::plan(names, *if_exists))
}

/// `cache_stats()`: the object store cache's counters as a one-row table.
#[derive(Debug)]
struct CacheStatsFunction {
    cache: Arc<BlockCache>,
}

impl std::fmt::Debug for BlockCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BlockCache")
            .field("metrics", &self.metrics())
            .finish_non_exhaustive()
    }
}

impl TableFunctionImpl for CacheStatsFunction {
    fn call_with_args(&self, _args: TableFunctionArgs) -> DfResult<Arc<dyn TableProvider>> {
        let metrics = self.cache.metrics();
        let counter = |value: u64| Arc::new(UInt64Array::from(vec![value])) as ArrayRef;
        let batch = RecordBatch::try_from_iter([
            ("memory_hits", counter(metrics.memory_hits)),
            ("disk_hits", counter(metrics.disk_hits)),
            ("misses", counter(metrics.misses)),
            (
                "hit_ratio",
                Arc::new(Float64Array::from(vec![metrics.hit_ratio()])) as ArrayRef,
            ),
            ("bytes_served", counter(metrics.bytes_served)),
            ("bytes_fetched", counter(metrics.bytes_fetched)),
            ("memory_bytes", counter(metrics.memory_bytes)),
            ("disk_bytes", counter(metrics.disk_bytes)),
        ])?;
        Ok(Arc::new(MemTable::try_new(
            batch.schema(),
            vec![vec![batch]],
        )?))
    }
}

#[cfg(test)]
mod tests {
    use datafusion::execution::object_store::ObjectStoreUrl;

    use super::*;

    #[tokio::test]
    async fn registers_configured_s3_store() {
        let config = Config::parse(
            r#"
            [[object_store]]
            url = "s3://lake"
            region = "us-east-1"
            endpoint = "http://localhost:9000"
            access_key_id = "key"
            secret_access_key = "secret"
            allow_http = true
            "#,
        )
        .unwrap();
        let engine = Engine::new(&config).await.unwrap();

        let url = ObjectStoreUrl::parse("s3://lake").unwrap();
        let store = engine.context().runtime_env().object_store(&url).unwrap();
        assert!(store.to_string().contains("lake"), "{store}");
    }

    #[tokio::test]
    async fn rejects_unsupported_store_scheme() {
        let config = Config::parse("[[object_store]]\nurl = \"ftp://lake\"").unwrap();
        let error = Engine::new(&config).await.err().unwrap();
        assert!(
            error.to_string().contains("use s3://, gs:// or az://"),
            "{error}"
        );
    }

    #[tokio::test]
    async fn registers_google_cloud_and_azure_stores() {
        let config = Config::parse(
            r#"
            [[object_store]]
            url = "gs://lake-gcs"
            endpoint = "http://localhost:4443"
            anonymous = true
            allow_http = true

            [[object_store]]
            url = "az://lake-azure"
            account = "devstoreaccount1"
            access_key = "a2V5"
            endpoint = "http://localhost:10000/devstoreaccount1"
            allow_http = true
            "#,
        )
        .unwrap();
        let engine = Engine::new(&config).await.unwrap();
        for url in ["gs://lake-gcs", "az://lake-azure"] {
            let url = ObjectStoreUrl::parse(url).unwrap();
            let store = engine.context().runtime_env().object_store(&url).unwrap();
            assert!(store.to_string().contains("lake-"), "{store}");
        }
    }

    #[tokio::test]
    async fn rejects_unknown_datafusion_option() {
        let config = Config::parse("[datafusion]\nexecution.no_such_option = 1").unwrap();
        let error = Engine::new(&config).await.err().unwrap();
        assert!(error.to_string().contains("no_such_option"), "{error}");
    }
}
