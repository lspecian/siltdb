//! Durable tables and catalog.
//!
//! With `storage.data_dir` set, `CREATE TABLE` creates a Parquet-backed table
//! under that directory instead of an in-memory one, and the tables, views
//! and schemas created through SQL are recorded in a catalog file and
//! restored when the engine starts.
//!
//! A managed table is a directory of Parquet files: `CREATE TABLE` writes an
//! empty file that carries the schema, and each `INSERT` adds files. Primary
//! key and other constraints are accepted but, as everywhere in the engine,
//! not enforced.
//!
//! Many small inserts leave many small files, which slows every scan.
//! Compaction merges a table's small files into one, in a new directory (a
//! new *generation*) that replaces the old one in a single step. Queries
//! already running keep reading the old generation, which is deleted later.
//! `DELETE`, `UPDATE` and `TRUNCATE` replace the generation the same way.

mod dml;
mod durable;
mod load;
mod managed;
mod sort_key;

pub use self::load::BulkLoad;
pub use self::sort_key::{DROP_INDEX, DropIndex};
use self::sort_key::{SortKey, sort_key_of};

use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use datafusion::arrow::datatypes::{Schema, SchemaRef};
use datafusion::catalog::TableProvider;
use datafusion::common::parquet_config::DFParquetCompression;
use datafusion::common::{
    ResolvedTableReference, SchemaReference, TableReference, exec_datafusion_err, exec_err,
    not_impl_err,
};
use datafusion::config::TableParquetOptions;
use datafusion::dataframe::{DataFrame, DataFrameWriteOptions};
use datafusion::datasource::source_as_provider;
use datafusion::error::Result as DfResult;
use datafusion::logical_expr::{
    CreateMemoryTable, DdlStatement, DmlStatement, LogicalPlan, WriteOp,
};
use datafusion::parquet::arrow::ArrowWriter;
use datafusion::prelude::SessionContext;
use serde::{Deserialize, Serialize};
use tokio::sync::Mutex;

use self::managed::{ManagedTable, parquet_files};
use crate::config::StorageConfig;

const CATALOG_FILE: &str = "catalog.toml";
const TABLES_DIR: &str = "tables";
/// A Parquet file with no rows that holds a table's schema, so a table
/// without rows still has one. It has no `.parquet` extension: a listing of
/// the table's files leaves it out, and with it in, the merged statistics
/// would lose every column's minimum and maximum, which join planning needs.
const SCHEMA_FILE: &str = "_schema";
/// Where the schema was kept before: listed with the data, see above.
const OLD_SCHEMA_FILE: &str = "00000000-schema.parquet";
/// Files below this size are merged by compaction; larger ones are kept as
/// they are, so a big table is not rewritten every time it gains a few rows.
const SMALL_FILE_BYTES: u64 = 64 * 1024 * 1024;
/// How long a replaced generation is kept for queries still reading it.
const RETIRED_GRACE: Duration = Duration::from_secs(15 * 60);

pub struct Storage {
    tables_dir: PathBuf,
    catalog_path: PathBuf,
    /// Held for the whole of each DDL statement, so the catalog file always
    /// matches what the statements did, in the order they ran.
    catalog: Mutex<Catalog>,
    /// A table is compacted in the background once it has this many small
    /// files; 0 turns that off.
    compact_after_files: usize,
    /// Whether table files are flushed to disk before a write is reported.
    sync_writes: bool,
    /// The Parquet codec of table files, as configured and as parsed.
    compression: String,
    codec: DFParquetCompression,
    /// Generations replaced by compaction, and when.
    retired: std::sync::Mutex<Vec<(PathBuf, Instant)>>,
    /// Held for the life of the process: two engines writing one data
    /// directory would overwrite each other's catalog.
    _lock: File,
}

/// What a compaction did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Compaction {
    pub files_before: usize,
    pub files_after: usize,
}

#[derive(Default, Serialize, Deserialize)]
struct Catalog {
    #[serde(default)]
    next_table_id: u64,
    /// In creation order, which is a valid order to recreate them in.
    #[serde(default, rename = "object")]
    objects: Vec<Object>,
}

#[derive(Clone, Serialize, Deserialize)]
struct Object {
    /// `catalog.schema.name`, or `catalog.schema` for a schema.
    name: String,
    kind: Kind,
    /// The statement that recreates an external table or a view.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    sql: Option<String>,
    /// A managed table's directory, relative to the tables directory.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    dir: Option<String>,
    /// The order a managed table's rows are kept in, set by `CREATE INDEX`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    sort_key: Option<SortKey>,
}

#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Kind {
    Schema,
    Table,
    ExternalTable,
    View,
}

/// The directory of a generation that is being written. Unless it is kept,
/// it is removed when this is dropped: on an error, or when the client
/// cancels the statement writing it.
struct Unfinished {
    /// Relative to the tables directory, as the catalog records it.
    name: String,
    dir: PathBuf,
}

impl Unfinished {
    fn keep(mut self) {
        self.dir = PathBuf::new();
    }
}

impl Drop for Unfinished {
    fn drop(&mut self) {
        if !self.dir.as_os_str().is_empty() {
            let _ = std::fs::remove_dir_all(&self.dir);
        }
    }
}

/// What a DDL statement does to the catalog once it has succeeded.
enum Change {
    Record(Object),
    Forget(String),
    ForgetSchema(String),
}

impl Storage {
    pub fn open(data_dir: &Path, config: &StorageConfig) -> Result<Self> {
        let tables_dir = data_dir.join(TABLES_DIR);
        std::fs::create_dir_all(&tables_dir)
            .with_context(|| format!("creating data directory {}", data_dir.display()))?;
        // Statements recorded in the catalog must keep resolving wherever the
        // process is later started from.
        let data_dir = data_dir
            .canonicalize()
            .with_context(|| format!("resolving data directory {}", data_dir.display()))?;
        let tables_dir = data_dir.join(TABLES_DIR);

        let lock_path = data_dir.join("LOCK");
        let lock = File::create(&lock_path)
            .with_context(|| format!("creating {}", lock_path.display()))?;
        if lock.try_lock().is_err() {
            bail!(
                "data directory {} is in use by another siltdb process",
                data_dir.display()
            );
        }

        let catalog_path = data_dir.join(CATALOG_FILE);
        let catalog: Catalog = match std::fs::read_to_string(&catalog_path) {
            Ok(text) => toml::from_str(&text)
                .with_context(|| format!("parsing catalog {}", catalog_path.display()))?,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Catalog::default(),
            Err(error) => {
                return Err(error)
                    .with_context(|| format!("reading catalog {}", catalog_path.display()));
            }
        };

        // Directories the catalog does not name are generations replaced by
        // compaction, or left by a crash mid-statement. Nothing reads them
        // once the process that wrote them is gone.
        let entries = std::fs::read_dir(&tables_dir)
            .with_context(|| format!("reading {}", tables_dir.display()))?;
        for entry in entries {
            let entry = entry?;
            let name = entry.file_name();
            let live = catalog
                .objects
                .iter()
                .any(|object| object.dir.as_deref().map(std::ffi::OsStr::new) == Some(&name));
            if !live && entry.file_type()?.is_dir() {
                std::fs::remove_dir_all(entry.path())
                    .with_context(|| format!("removing {}", entry.path().display()))?;
            }
        }

        Ok(Self {
            tables_dir,
            catalog_path,
            catalog: Mutex::new(catalog),
            compact_after_files: config.compact_after_files,
            sync_writes: config.sync_writes,
            compression: config.compression.clone(),
            codec: config
                .compression
                .parse()
                .with_context(|| format!("storage.compression = {:?}", config.compression))?,
            retired: std::sync::Mutex::new(Vec::new()),
            _lock: lock,
        })
    }

    /// Recreates every recorded object. One that can no longer be created
    /// (say, an external table whose bucket is unreachable) is reported and
    /// skipped; it stays in the catalog for the next start.
    pub async fn restore(&self, ctx: &SessionContext) {
        let catalog = self.catalog.lock().await;
        for object in &catalog.objects {
            let restored = match (object.kind, &object.dir, &object.sql) {
                (Kind::Table, Some(dir), _) => {
                    self.register_table(ctx, &object.name, &self.tables_dir.join(dir))
                        .await
                }
                (Kind::Schema, _, _) => {
                    let create = format!("CREATE SCHEMA IF NOT EXISTS {}", object.name);
                    ctx.sql(&create).await.map(|_| ())
                }
                (_, _, Some(sql)) => ctx.sql(sql).await.map(|_| ()),
                _ => exec_err!("its catalog entry is incomplete"),
            };
            if let Err(error) = restored {
                eprintln!(
                    "warning: could not restore {}: {}",
                    object.name,
                    error.strip_backtrace()
                );
            }
        }
    }

    /// Runs a plan, keeping the catalog in step with any DDL it performs.
    pub async fn run(
        self: &Arc<Self>,
        ctx: &SessionContext,
        plan: LogicalPlan,
    ) -> DfResult<DataFrame> {
        let ddl = match plan {
            LogicalPlan::Ddl(ddl) => ddl,
            LogicalPlan::Dml(dml) => {
                return match dml.op {
                    WriteOp::Insert(_) => self.insert(ctx, dml).await,
                    WriteOp::Delete | WriteOp::Update | WriteOp::Truncate => {
                        self.change_rows(ctx, dml).await
                    }
                    _ => ctx.execute_logical_plan(LogicalPlan::Dml(dml)).await,
                };
            }
            LogicalPlan::Extension(extension) => {
                let Some(drop) = extension.node.as_any().downcast_ref::<DropIndex>() else {
                    return ctx
                        .execute_logical_plan(LogicalPlan::Extension(extension))
                        .await;
                };
                let mut catalog = self.catalog.lock().await;
                return self.drop_index(ctx, &mut catalog, drop).await;
            }
            plan => return ctx.execute_logical_plan(plan).await,
        };
        let mut catalog = self.catalog.lock().await;
        match ddl {
            DdlStatement::CreateMemoryTable(create) if !create.temporary => {
                self.create_table(ctx, &mut catalog, create).await
            }
            DdlStatement::CreateIndex(create) => self.create_index(ctx, &mut catalog, create).await,
            ddl => {
                let change = change_of(ctx, &ddl)?;
                let frame = ctx.execute_logical_plan(LogicalPlan::Ddl(ddl)).await?;
                if let Some(change) = change {
                    self.apply(&mut catalog, change)?;
                }
                Ok(frame)
            }
        }
    }

    /// Runs an `INSERT`. Into a managed table it runs to completion here, so
    /// that the table's write lock, which the insert's plan holds shared, is
    /// released by the time the statement returns, and so that compaction
    /// can be started once the files are there.
    async fn insert(
        self: &Arc<Self>,
        ctx: &SessionContext,
        insert: DmlStatement,
    ) -> DfResult<DataFrame> {
        let provider = source_as_provider(&insert.target)?;
        if ManagedTable::of(&provider).is_none() {
            return ctx.execute_logical_plan(LogicalPlan::Dml(insert)).await;
        }
        let name = insert.table_name.clone();
        let written = ctx
            .execute_logical_plan(LogicalPlan::Dml(insert))
            .await?
            .collect()
            .await?;
        self.compact_if_due(ctx, &name, &provider);
        ctx.read_batches(written)
    }

    /// Starts compacting a managed table in the background once it has
    /// gathered enough small files, unless it is being compacted already.
    fn compact_if_due(
        self: &Arc<Self>,
        ctx: &SessionContext,
        name: &TableReference,
        provider: &Arc<dyn TableProvider>,
    ) {
        let Some(table) = ManagedTable::of(provider) else {
            return;
        };
        let small_files = small_files(&table.dir()).map_or(0, |files| files.len());
        let due = self.compact_after_files > 0 && small_files >= self.compact_after_files;
        if due && !table.compacting.swap(true, Ordering::AcqRel) {
            let storage = self.clone();
            let ctx = ctx.clone();
            let name = name.clone();
            let provider = provider.clone();
            tokio::spawn(async move {
                if let Err(error) = storage.compact(&ctx, &name).await {
                    eprintln!(
                        "warning: compacting {name} failed: {}",
                        error.strip_backtrace()
                    );
                }
                if let Some(table) = ManagedTable::of(&provider) {
                    table.compacting.store(false, Ordering::Release);
                }
            });
        }
    }

    /// Merges the small files of a managed table into one. Returns `None`
    /// when there was nothing to merge.
    pub async fn compact(
        &self,
        ctx: &SessionContext,
        name: &TableReference,
    ) -> DfResult<Option<Compaction>> {
        let provider = ctx.table_provider(name.clone()).await?;
        let Some(table) = ManagedTable::of(&provider) else {
            return exec_err!("{name} is not a table stored by siltdb");
        };
        let mut catalog = self.catalog.lock().await;
        let _exclusive = table.writes.write().await;

        let old_dir = table.dir();
        let small = small_files(&old_dir)?;
        if small.len() < 2 {
            return Ok(None);
        }
        let files_before = data_files(&old_dir)?.len();

        let resolved = resolve(ctx, name);
        let sort_key = sort_key_of(&catalog, &resolved);
        let next = self.next_generation(&mut catalog, &resolved.table);
        self.write_generation(ctx, &old_dir, &next.dir, &small, sort_key.as_ref())
            .await?;
        let files_after = data_files(&next.dir)?.len();
        self.switch_generation(ctx, &mut catalog, table, next)
            .await?;

        Ok(Some(Compaction {
            files_before,
            files_after,
        }))
    }

    /// Reserves the directory for a table's next generation.
    fn next_generation(&self, catalog: &mut Catalog, table: &str) -> Unfinished {
        let name = format!("{}-{:06}", file_safe(table), catalog.next_table_id);
        catalog.next_table_id += 1;
        Unfinished {
            dir: self.tables_dir.join(&name),
            name,
        }
    }

    /// Makes a finished generation the table's current one: in the catalog
    /// first, so that what a client was told happened survives a restart,
    /// then for new scans. The generation it replaces is removed later.
    async fn switch_generation(
        &self,
        ctx: &SessionContext,
        catalog: &mut Catalog,
        table: &ManagedTable,
        next: Unfinished,
    ) -> DfResult<()> {
        let old_dir = table.dir();
        let old_name = old_dir.file_name().and_then(|name| name.to_str());
        let entry = catalog
            .objects
            .iter()
            .position(|object| object.kind == Kind::Table && object.dir.as_deref() == old_name);
        // A statement prepared before its table was dropped still holds the
        // table, but there is nothing left to change.
        let Some(entry) = entry else {
            return exec_err!("the table no longer exists");
        };
        if self.sync_writes {
            // The new files, the directory that lists them, and the entry
            // for that directory, before the catalog points at any of it.
            let (dir, tables_dir) = (next.dir.clone(), self.tables_dir.clone());
            durable::blocking(move || {
                durable::sync_files(&dir, durable::is_carried_over)?;
                durable::sync_dir(&tables_dir)
            })
            .await?;
        }
        let generation = table.prepare(ctx, &next.dir).await?;

        let previous = catalog.objects[entry].dir.replace(next.name.clone());
        if let Err(error) = self.save(catalog) {
            catalog.objects[entry].dir = previous;
            return exec_err!("the catalog could not be saved: {error:#}");
        }
        table.install(generation);
        next.keep();
        self.retire(old_dir);
        Ok(())
    }

    /// Builds the next generation of a table in `new_dir`: the small files
    /// merged into one, in the order of the sort key if there is one, and
    /// everything else carried over unchanged.
    async fn write_generation(
        &self,
        ctx: &SessionContext,
        old_dir: &Path,
        new_dir: &Path,
        small: &[PathBuf],
        sort_key: Option<&SortKey>,
    ) -> DfResult<()> {
        std::fs::create_dir_all(new_dir)?;
        // Hard links: the large files are shared between the generations,
        // not copied, and survive the old generation's removal.
        std::fs::hard_link(old_dir.join(SCHEMA_FILE), new_dir.join(SCHEMA_FILE))?;
        for file in data_files(old_dir)? {
            if let (false, Some(file_name)) = (small.contains(&file), file.file_name()) {
                std::fs::hard_link(&file, new_dir.join(file_name))?;
            }
        }

        let locations = small
            .iter()
            .map(|file| file.display().to_string())
            .collect();
        let merged = new_dir.join(format!("compacted-{}.parquet", uuid_like()));
        let mut rows = ctx.read_table(parquet_files(ctx, locations, None, None).await?)?;
        if let Some(key) = sort_key {
            rows = rows.sort(key.sort_exprs())?;
        }
        rows.write_parquet(
            &merged.display().to_string(),
            DataFrameWriteOptions::new().with_single_file_output(true),
            Some(self.parquet_options(ctx)),
        )
        .await?;
        Ok(())
    }

    /// Queues a replaced generation for removal and removes those whose
    /// grace period is over.
    fn retire(&self, dir: PathBuf) {
        let mut retired = self
            .retired
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        retired.push((dir, Instant::now()));
        retired.retain(|(dir, since)| {
            let expired = since.elapsed() >= RETIRED_GRACE;
            if expired {
                let _ = std::fs::remove_dir_all(dir);
            }
            !expired
        });
    }

    async fn register_table(&self, ctx: &SessionContext, name: &str, dir: &Path) -> DfResult<()> {
        self.move_old_schema_file(dir)?;
        let table = ManagedTable::open(ctx, dir, self.sync_writes, &self.compression).await?;
        ctx.register_table(TableReference::parse_str(name), table)?;
        Ok(())
    }

    /// How table files are written: the session's Parquet options, with
    /// this storage's codec.
    fn parquet_options(&self, ctx: &SessionContext) -> TableParquetOptions {
        let mut options = ctx.state().table_options().parquet.clone();
        options.global.compression = Some(self.codec);
        options
    }

    /// Renames the schema file of a table written by an older version.
    fn move_old_schema_file(&self, dir: &Path) -> DfResult<()> {
        let old = dir.join(OLD_SCHEMA_FILE);
        if !old.exists() {
            return Ok(());
        }
        let new = dir.join(SCHEMA_FILE);
        if new.exists() {
            std::fs::remove_file(&old)?;
        } else {
            std::fs::rename(&old, &new)?;
        }
        if self.sync_writes {
            durable::sync_dir(dir)?;
        }
        Ok(())
    }

    async fn create_table(
        &self,
        ctx: &SessionContext,
        catalog: &mut Catalog,
        create: CreateMemoryTable,
    ) -> DfResult<DataFrame> {
        if !create.column_defaults.is_empty() {
            return not_impl_err!("column defaults are not supported on persistent tables");
        }
        let name = resolve(ctx, &create.name);
        if ctx.table_exist(create.name.clone())? {
            if create.if_not_exists {
                return ctx.read_empty();
            }
            if !create.or_replace {
                return exec_err!("table {} already exists", create.name);
            }
            ctx.deregister_table(create.name.clone())?;
            self.apply(catalog, Change::Forget(name.to_string()))?;
        }

        // `CREATE TABLE t (...)` plans an empty relation with the declared
        // columns; `CREATE TABLE t AS query` plans the query. Like
        // PostgreSQL, the columns of the latter are nullable, so later
        // inserts are not rejected over the query's incidental nullability.
        let from_query = !matches!(create.input.as_ref(), LogicalPlan::EmptyRelation(_));
        let declared = create.input.schema().as_arrow();
        let schema: SchemaRef = Arc::new(if from_query {
            Schema::new(
                declared
                    .fields()
                    .iter()
                    .map(|field| field.as_ref().clone().with_nullable(true))
                    .collect::<Vec<_>>(),
            )
        } else {
            declared.clone()
        });

        let dir_name = format!("{}-{:06}", file_safe(&name.table), catalog.next_table_id);
        catalog.next_table_id += 1;
        let dir = self.tables_dir.join(&dir_name);

        let created = self
            .populate_table(
                ctx,
                &name,
                &dir,
                schema,
                from_query.then_some(&create.input),
            )
            .await;
        if let Err(error) = created {
            // Leave nothing behind that the catalog does not know about.
            let _ = ctx.deregister_table(create.name.clone());
            let _ = std::fs::remove_dir_all(&dir);
            return Err(error);
        }

        self.apply(
            catalog,
            Change::Record(Object {
                name: name.to_string(),
                kind: Kind::Table,
                sql: None,
                dir: Some(dir_name),
                sort_key: None,
            }),
        )?;
        ctx.read_empty()
    }

    async fn populate_table(
        &self,
        ctx: &SessionContext,
        name: &ResolvedTableReference,
        dir: &Path,
        schema: SchemaRef,
        query: Option<&Arc<LogicalPlan>>,
    ) -> DfResult<()> {
        std::fs::create_dir_all(dir)?;
        let file = File::create(dir.join(SCHEMA_FILE))?;
        let file = ArrowWriter::try_new(file, schema, None)?.into_inner()?;
        if self.sync_writes {
            file.sync_all()?;
            durable::sync_dir(dir)?;
            durable::sync_dir(&self.tables_dir)?;
        }

        self.register_table(ctx, &name.to_string(), dir).await?;
        if let Some(query) = query {
            ctx.execute_logical_plan(query.as_ref().clone())
                .await?
                .write_table(&quoted(name), DataFrameWriteOptions::new())
                .await?;
        }
        Ok(())
    }

    /// Updates the catalog and writes it out.
    fn apply(&self, catalog: &mut Catalog, change: Change) -> DfResult<()> {
        let removed: Vec<Object> = match change {
            Change::Record(object) => {
                // A replaced object moves to the end: its new definition may
                // depend on objects created after the old one.
                let replaced = take_where(&mut catalog.objects, |old| old.name == object.name);
                catalog.objects.push(object);
                replaced
            }
            Change::Forget(name) => take_where(&mut catalog.objects, |old| old.name == name),
            Change::ForgetSchema(schema) => {
                let prefix = format!("{schema}.");
                take_where(&mut catalog.objects, |old| {
                    old.name == schema || old.name.starts_with(&prefix)
                })
            }
        };
        self.save(catalog)
            .map_err(|error| exec_datafusion_err!("the catalog could not be saved: {error:#}"))?;

        for object in removed {
            // Only ever a directory this module created, directly under the
            // tables directory.
            if let Some(dir) = object.dir.filter(|dir| !dir.contains(['/', '\\', '.'])) {
                let _ = std::fs::remove_dir_all(self.tables_dir.join(dir));
            }
        }
        Ok(())
    }

    /// Replaces the catalog file atomically, so a crash leaves either the old
    /// or the new catalog, never a torn one.
    fn save(&self, catalog: &Catalog) -> Result<()> {
        let text = toml::to_string(catalog).context("serializing the catalog")?;
        let temporary = self.catalog_path.with_extension("toml.tmp");
        std::fs::write(&temporary, text)
            .with_context(|| format!("writing {}", temporary.display()))?;
        File::open(&temporary)
            .and_then(|file| file.sync_all())
            .with_context(|| format!("syncing {}", temporary.display()))?;
        std::fs::rename(&temporary, &self.catalog_path)
            .with_context(|| format!("replacing {}", self.catalog_path.display()))?;
        // The rename is durable once the directory is.
        if let Some(data_dir) = self.catalog_path.parent() {
            durable::sync_dir(data_dir)
                .with_context(|| format!("syncing {}", data_dir.display()))?;
        }
        Ok(())
    }
}

/// The catalog change a statement implies, decided before it runs because
/// whether `IF NOT EXISTS` is a no-op depends on the state it runs against.
fn change_of(ctx: &SessionContext, ddl: &DdlStatement) -> DfResult<Option<Change>> {
    let record = |name: &TableReference, kind: Kind, sql: &Option<String>| {
        sql.as_ref().map(|sql| {
            Change::Record(Object {
                name: resolve(ctx, name).to_string(),
                kind,
                sql: Some(sql.clone()),
                dir: None,
                sort_key: None,
            })
        })
    };
    Ok(match ddl {
        DdlStatement::CreateExternalTable(create) => {
            let untouched = create.temporary
                || (create.if_not_exists && ctx.table_exist(create.name.clone())?);
            if untouched {
                None
            } else {
                record(&create.name, Kind::ExternalTable, &create.definition)
            }
        }
        DdlStatement::CreateView(create) if !create.temporary => {
            record(&create.name, Kind::View, &create.definition)
        }
        DdlStatement::CreateCatalogSchema(create) => Some(Change::Record(Object {
            name: resolve_schema(ctx, &create.schema_name),
            kind: Kind::Schema,
            sql: None,
            dir: None,
            sort_key: None,
        })),
        DdlStatement::DropTable(drop) => Some(Change::Forget(resolve(ctx, &drop.name).to_string())),
        DdlStatement::DropView(drop) => Some(Change::Forget(resolve(ctx, &drop.name).to_string())),
        DdlStatement::DropCatalogSchema(drop) => Some(Change::ForgetSchema(match &drop.name {
            SchemaReference::Bare { schema } => resolve_schema(ctx, schema),
            SchemaReference::Full { schema, catalog } => format!("{catalog}.{schema}"),
        })),
        _ => None,
    })
}

fn resolve(ctx: &SessionContext, name: &TableReference) -> ResolvedTableReference {
    let state = ctx.state();
    let catalog = &state.config_options().catalog;
    name.clone()
        .resolve(&catalog.default_catalog, &catalog.default_schema)
}

/// `CREATE SCHEMA` takes `schema` or `catalog.schema`.
fn resolve_schema(ctx: &SessionContext, name: &str) -> String {
    if name.contains('.') {
        return name.to_string();
    }
    let state = ctx.state();
    format!("{}.{name}", state.config_options().catalog.default_catalog)
}

fn quoted(name: &ResolvedTableReference) -> String {
    TableReference::from(name.clone()).to_quoted_string()
}

/// The Parquet files holding a table's rows, in a stable order.
fn data_files(dir: &Path) -> DfResult<Vec<PathBuf>> {
    let mut files = Vec::new();
    for entry in std::fs::read_dir(dir)? {
        let path = entry?.path();
        let parquet = path
            .extension()
            .is_some_and(|extension| extension == "parquet");
        if parquet && path.file_name().is_some_and(|name| name != OLD_SCHEMA_FILE) {
            files.push(path);
        }
    }
    files.sort();
    Ok(files)
}

/// The data files compaction would merge.
fn small_files(dir: &Path) -> DfResult<Vec<PathBuf>> {
    let mut small = Vec::new();
    for file in data_files(dir)? {
        if std::fs::metadata(&file)?.len() < SMALL_FILE_BYTES {
            small.push(file);
        }
    }
    Ok(small)
}

/// A name for a new file that will not collide with one already there.
fn uuid_like() -> String {
    use std::hash::{BuildHasher, Hasher};
    let random = std::collections::hash_map::RandomState::new()
        .build_hasher()
        .finish();
    format!("{random:016x}")
}

/// A directory-name-friendly rendering of a table name. Uniqueness comes
/// from the id appended to it, not from this.
fn file_safe(name: &str) -> String {
    name.chars()
        .take(48)
        .map(|character| {
            if character.is_ascii_alphanumeric() {
                character.to_ascii_lowercase()
            } else {
                '_'
            }
        })
        .collect()
}

/// Removes and returns the elements matching `predicate`, keeping the order
/// of the rest.
fn take_where<T>(items: &mut Vec<T>, predicate: impl Fn(&T) -> bool) -> Vec<T> {
    let (taken, kept) = std::mem::take(items)
        .into_iter()
        .partition(|item| predicate(item));
    *items = kept;
    taken
}
