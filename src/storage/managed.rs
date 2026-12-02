//! The table provider behind a managed table.
//!
//! A managed table's files live in a *generation* directory. Compaction
//! writes a new generation and swaps it in here, so plans that already hold
//! this provider (prepared statements, views) see the new files on their
//! next scan, while scans already running keep reading the old ones.

use std::any::Any;
use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, PoisonError, RwLock};

use async_trait::async_trait;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::catalog::{ScanArgs, ScanResult, Session, TableProvider};
use datafusion::common::{
    DFSchema, Statistics, TableReference, internal_datafusion_err, not_impl_err,
};
use datafusion::error::Result;
use datafusion::logical_expr::dml::InsertOp;
use datafusion::logical_expr::{CreateExternalTable, Expr, TableProviderFilterPushDown, TableType};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::SessionContext;
use futures::future::{BoxFuture, ready};

#[derive(Debug)]
pub struct ManagedTable {
    schema: SchemaRef,
    current: RwLock<Generation>,
    /// Inserts hold this shared and compaction holds it exclusively, so no
    /// insert can write into a generation that is being replaced.
    pub writes: tokio::sync::RwLock<()>,
    /// Set while a background compaction is queued or running.
    pub compacting: AtomicBool,
}

/// One set of files holding a table's rows.
#[derive(Debug, Clone)]
pub struct Generation {
    dir: PathBuf,
    files: Arc<dyn TableProvider>,
}

impl ManagedTable {
    /// Opens the table whose current generation is `dir`.
    pub async fn open(ctx: &SessionContext, dir: &Path) -> Result<Arc<Self>> {
        let files = parquet_files(ctx, vec![directory_url(dir)], None).await?;
        Ok(Arc::new(Self {
            schema: files.schema(),
            current: RwLock::new(Generation {
                dir: dir.to_path_buf(),
                files,
            }),
            writes: tokio::sync::RwLock::new(()),
            compacting: AtomicBool::new(false),
        }))
    }

    /// The directory of the current generation.
    pub fn dir(&self) -> PathBuf {
        self.generation().dir
    }

    /// Opens the generation in `dir` without switching to it, so that
    /// everything that can fail happens before [`Self::install`].
    pub async fn prepare(&self, ctx: &SessionContext, dir: &Path) -> Result<Generation> {
        let files = parquet_files(ctx, vec![directory_url(dir)], Some(&self.schema)).await?;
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

/// A directory location must end in `/` to be listed as one.
pub fn directory_url(dir: &Path) -> String {
    format!("{}/", dir.display())
}

/// A Parquet table over files or directories, built by the session's own
/// table factory so it behaves exactly like `CREATE EXTERNAL TABLE`. Without
/// a `schema`, the files' own is used.
pub async fn parquet_files(
    ctx: &SessionContext,
    locations: Vec<String>,
    schema: Option<&SchemaRef>,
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
        TableReference::bare("managed"),
        first,
        FORMAT,
        Arc::new(schema),
    )
    .with_locations(locations)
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
        self.files().insert_into(state, input, insert_op).await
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

fn only_directly(statement: &str) -> Result<Arc<dyn ExecutionPlan>> {
    not_impl_err!(
        "{statement} can only be run as a statement of its own, not through EXPLAIN or a \
         PREPARE and EXECUTE written in SQL"
    )
}
