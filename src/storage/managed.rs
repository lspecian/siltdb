//! The table provider behind a managed table.
//!
//! A managed table's files live in a *generation* directory. Compaction
//! writes a new generation and swaps it in here, so plans that already hold
//! this provider (prepared statements, views) see the new files on their
//! next scan, while scans already running keep reading the old ones.

use std::any::Any;
use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, PoisonError, RwLock};

use async_trait::async_trait;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::catalog::{ScanArgs, ScanResult, Session, TableProvider};
use datafusion::common::{
    DFSchema, Statistics, TableReference, internal_datafusion_err, internal_err, not_impl_err,
};
use datafusion::datasource::sink::{DataSink, DataSinkExec};
use datafusion::error::Result;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::dml::InsertOp;
use datafusion::logical_expr::{CreateExternalTable, Expr, TableProviderFilterPushDown, TableType};
use datafusion::parquet::arrow::arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions};
use datafusion::physical_plan::metrics::MetricsSet;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan};
use datafusion::prelude::SessionContext;
use futures::future::{BoxFuture, ready};

use super::durable;

#[derive(Debug)]
pub struct ManagedTable {
    schema: SchemaRef,
    current: RwLock<Generation>,
    /// Inserts hold this shared, and whatever replaces the generation
    /// (compaction, `DELETE`, `UPDATE`) holds it exclusively, so no insert
    /// can write into a generation that is being replaced.
    ///
    /// Taken after the catalog lock by anything that takes both.
    pub writes: Arc<tokio::sync::RwLock<()>>,
    /// Set while a background compaction is queued or running.
    pub compacting: AtomicBool,
    /// Whether inserted files are flushed to disk before the insert returns.
    sync_writes: bool,
    /// The Parquet codec of inserted files.
    compression: String,
}

/// One set of files holding a table's rows.
#[derive(Debug, Clone)]
pub struct Generation {
    dir: PathBuf,
    files: Arc<dyn TableProvider>,
}

impl ManagedTable {
    /// Opens the table whose current generation is `dir`.
    pub async fn open(
        ctx: &SessionContext,
        dir: &Path,
        sync_writes: bool,
        compression: &str,
    ) -> Result<Arc<Self>> {
        let schema = schema_in(dir)?;
        let files = parquet_files(
            ctx,
            vec![listing_url(dir)],
            Some(&schema),
            Some(compression),
        )
        .await?;
        Ok(Arc::new(Self {
            schema: files.schema(),
            current: RwLock::new(Generation {
                dir: dir.to_path_buf(),
                files,
            }),
            writes: Arc::new(tokio::sync::RwLock::new(())),
            compacting: AtomicBool::new(false),
            sync_writes,
            compression: compression.to_string(),
        }))
    }

    /// The directory of the current generation.
    pub fn dir(&self) -> PathBuf {
        self.generation().dir
    }

    /// Opens the generation in `dir` without switching to it, so that
    /// everything that can fail happens before [`Self::install`].
    pub async fn prepare(&self, ctx: &SessionContext, dir: &Path) -> Result<Generation> {
        let files = parquet_files(
            ctx,
            vec![listing_url(dir)],
            Some(&self.schema),
            Some(&self.compression),
        )
        .await?;
        Ok(Generation {
            dir: dir.to_path_buf(),
            files,
        })
    }

    /// Switches to `generation`. Scans planned from now on read it.
    pub fn install(&self, generation: Generation) {
        *self.current.write().unwrap_or_else(PoisonError::into_inner) = generation;
    }

    fn generation(&self) -> Generation {
        self.current
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    fn files(&self) -> Arc<dyn TableProvider> {
        self.generation().files
    }

    /// The managed table behind a provider, if it is one.
    pub fn of(provider: &Arc<dyn TableProvider>) -> Option<&Self> {
        let provider: &dyn Any = provider.as_ref();
        provider.downcast_ref()
    }
}

/// The schema kept in a table directory's schema file.
fn schema_in(dir: &Path) -> Result<SchemaRef> {
    let file = std::fs::File::open(dir.join(super::SCHEMA_FILE))?;
    let metadata = ArrowReaderMetadata::load(&file, ArrowReaderOptions::new())?;
    Ok(Arc::clone(metadata.schema()))
}

/// The name the engine files the listings of managed tables under, in its
/// cache of the files each table holds.
pub const LISTING_NAME: &str = "managed";

/// A directory location must end in `/` to be listed as one.
pub fn directory_url(dir: &Path) -> String {
    format!("{}/", dir.display())
}

/// The Parquet files in a table directory. Without the pattern, a table
/// given its schema lists every file in the directory, as DataFusion only
/// narrows the listing to `*.parquet` when it infers the schema.
fn listing_url(dir: &Path) -> String {
    format!("{}/*.parquet", dir.display())
}

/// A Parquet table over files or directories, built by the session's own
/// table factory so it behaves exactly like `CREATE EXTERNAL TABLE`. Without
/// a `schema`, the files' own is used. Rows inserted into the table are
/// written with `compression`, or DataFusion's codec without one.
pub async fn parquet_files(
    ctx: &SessionContext,
    locations: Vec<String>,
    schema: Option<&SchemaRef>,
    compression: Option<&str>,
) -> Result<Arc<dyn TableProvider>> {
    const FORMAT: &str = "PARQUET";
    let state = ctx.state();
    let factory = state
        .table_factories()
        .get(FORMAT)
        .ok_or_else(|| internal_datafusion_err!("no table factory for {FORMAT}"))?;
    let first = locations.first().cloned().unwrap_or_default();
    let schema = match schema {
        Some(schema) => DFSchema::try_from(schema.clone())?,
        None => DFSchema::empty(),
    };
    let command: CreateExternalTable = CreateExternalTable::builder(
        TableReference::bare(LISTING_NAME),
        first,
        FORMAT,
        Arc::new(schema),
    )
    .with_locations(locations)
    .with_options(
        compression
            .map(|codec| ("format.compression".to_string(), codec.to_string()))
            .into_iter()
            .collect(),
    )
    .build();
    factory.create(&state, &command).await
}

#[async_trait]
impl TableProvider for ManagedTable {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.files().scan(state, projection, filters, limit).await
    }

    fn scan_with_args<'a, 'life0, 'life1, 'async_trait>(
        &'life0 self,
        state: &'life1 dyn Session,
        args: ScanArgs<'a>,
    ) -> BoxFuture<'async_trait, Result<ScanResult>>
    where
        'a: 'async_trait,
        'life0: 'async_trait,
        'life1: 'async_trait,
        Self: 'async_trait,
    {
        let files = self.files();
        Box::pin(async move { files.scan_with_args(state, args).await })
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> Result<Vec<TableProviderFilterPushDown>> {
        self.files().supports_filters_pushdown(filters)
    }

    fn statistics(&self) -> Option<Statistics> {
        self.files().statistics()
    }

    async fn insert_into(
        &self,
        state: &dyn Session,
        input: Arc<dyn ExecutionPlan>,
        insert_op: InsertOp,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        // Taken here, not by whoever runs the statement, so that every way
        // of running an INSERT is covered, and before the generation is
        // chosen, so that the rows go into one that is not being replaced.
        let shared = self.writes.clone().read_owned().await;
        let generation = self.generation();
        let insert = generation
            .files
            .insert_into(state, input, insert_op)
            .await?;
        let plan: &dyn Any = insert.as_ref();
        let Some(plan) = plan.downcast_ref::<DataSinkExec>() else {
            return internal_err!("unexpected plan for an insert: {}", insert.name());
        };
        // The same plan, with a sink that keeps the lock for as long as the
        // plan exists.
        let sink = LockedSink {
            schema: plan.sink().schema().clone(),
            insert: insert.clone(),
            sync_into: self.sync_writes.then_some(generation.dir),
            _shared: shared,
        };
        Ok(Arc::new(DataSinkExec::new(
            plan.input().clone(),
            Arc::new(sink),
            plan.sort_order().clone(),
        )))
    }

    // Statements that change rows are run by the storage layer from their
    // logical plans. They arrive here only where a plan reaches DataFusion's
    // physical planner without passing through it.

    fn delete_from<'life0, 'life1, 'async_trait>(
        &'life0 self,
        _state: &'life1 dyn Session,
        _filters: Vec<Expr>,
    ) -> BoxFuture<'async_trait, Result<Arc<dyn ExecutionPlan>>>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        Self: 'async_trait,
    {
        Box::pin(ready(only_directly("DELETE")))
    }

    fn update<'life0, 'life1, 'async_trait>(
        &'life0 self,
        _state: &'life1 dyn Session,
        _assignments: Vec<(String, Expr)>,
        _filters: Vec<Expr>,
    ) -> BoxFuture<'async_trait, Result<Arc<dyn ExecutionPlan>>>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        Self: 'async_trait,
    {
        Box::pin(ready(only_directly("UPDATE")))
    }

    async fn truncate(&self, _state: &dyn Session) -> Result<Arc<dyn ExecutionPlan>> {
        only_directly("TRUNCATE")
    }
}

/// The sink of an insert into a managed table, holding the table's write
/// lock shared until the insert's plan is dropped.
#[derive(Debug)]
struct LockedSink {
    schema: SchemaRef,
    /// The insert as the files' own provider planned it.
    insert: Arc<dyn ExecutionPlan>,
    /// The directory the insert writes into, when its files are to be
    /// flushed to disk before it reports success.
    sync_into: Option<PathBuf>,
    _shared: tokio::sync::OwnedRwLockReadGuard<()>,
}

impl LockedSink {
    fn inner(&self) -> Result<&dyn DataSink> {
        let plan: &dyn Any = self.insert.as_ref();
        match plan.downcast_ref::<DataSinkExec>() {
            Some(plan) => Ok(plan.sink()),
            None => internal_err!("unexpected plan for an insert: {}", self.insert.name()),
        }
    }
}

impl DisplayAs for LockedSink {
    fn fmt_as(&self, format: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.inner() {
            Ok(inner) => inner.fmt_as(format, f),
            Err(_) => f.write_str("LockedSink"),
        }
    }
}

#[async_trait]
impl DataSink for LockedSink {
    fn metrics(&self) -> Option<MetricsSet> {
        self.inner().ok()?.metrics()
    }

    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    async fn write_all(
        &self,
        data: SendableRecordBatchStream,
        context: &Arc<TaskContext>,
    ) -> Result<u64> {
        let Some(dir) = self.sync_into.clone() else {
            return self.inner()?.write_all(data, context).await;
        };
        let before = durable::names(&dir)?;
        let rows = self.inner()?.write_all(data, context).await?;
        // The files this insert added. Another insert's may be among them,
        // which costs a flush and harms nothing.
        durable::blocking(move || {
            durable::sync_files(&dir, |entry| Ok(before.contains(&entry.file_name())))
        })
        .await?;
        Ok(rows)
    }
}

fn only_directly(statement: &str) -> Result<Arc<dyn ExecutionPlan>> {
    not_impl_err!(
        "{statement} can only be run as a statement of its own, not through EXPLAIN or a \
         PREPARE and EXECUTE written in SQL"
    )
}
