//! Bulk loads into managed tables, streamed to disk.
//!
//! A load writes its rows into one Parquet file in a staging directory as
//! they arrive, so it holds at most a row group in memory however large it
//! is. When the load is complete the file is renamed into the table's
//! current generation in one step: until then no query sees any of it, and
//! a load that fails or is abandoned leaves nothing behind. The staging
//! directory is not a generation the catalog knows, so opening the data
//! directory removes it, which clears up after a crash.

use std::fs::File;
use std::path::PathBuf;
use std::sync::Arc;

use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::catalog::TableProvider;
use datafusion::common::file_options::parquet_writer::ParquetWriterOptions;
use datafusion::common::{TableReference, exec_datafusion_err, exec_err};
use datafusion::error::Result;
use datafusion::parquet::arrow::ArrowWriter;
use datafusion::prelude::SessionContext;

use super::managed::{LISTING_NAME, ManagedTable};
use super::{Storage, durable, uuid_like};

/// Where loads write before their rows join a table, under the tables
/// directory.
const STAGING_DIR: &str = ".loading";

/// A load into a managed table, from its first row to its commit.
pub struct BulkLoad {
    storage: Arc<Storage>,
    ctx: SessionContext,
    name: TableReference,
    provider: Arc<dyn TableProvider>,
    schema: SchemaRef,
    staging: PathBuf,
    /// Taken while a write runs on a blocking thread.
    writer: Option<ArrowWriter<File>>,
    rows: u64,
    committed: bool,
}

impl Storage {
    /// Starts a load into `name`, or returns `None` when it is not a table
    /// this storage keeps; such tables are loaded through an insert.
    pub async fn begin_load(
        self: &Arc<Self>,
        ctx: &SessionContext,
        name: &TableReference,
    ) -> Result<Option<BulkLoad>> {
        let provider = ctx.table_provider(name.clone()).await?;
        if ManagedTable::of(&provider).is_none() {
            return Ok(None);
        }
        let schema = provider.schema();
        let staging_dir = self.tables_dir.join(STAGING_DIR);
        std::fs::create_dir_all(&staging_dir)?;
        let staging = staging_dir.join(format!("{}.parquet", uuid_like()));

        // Written the way the engine writes a table's files.
        let state = ctx.state();
        let mut parquet = state.table_options().parquet.clone();
        if !parquet.global.skip_arrow_metadata {
            parquet.arrow_schema(&schema);
        }
        let options = ParquetWriterOptions::try_from(&parquet)?;
        let file = File::create(&staging)?;
        // Made before the writer, so that its file is removed if the writer
        // cannot be.
        let mut load = BulkLoad {
            storage: self.clone(),
            ctx: ctx.clone(),
            name: name.clone(),
            provider,
            schema: schema.clone(),
            staging,
            writer: None,
            rows: 0,
            committed: false,
        };
        let properties = options.writer_options().clone();
        load.writer = Some(ArrowWriter::try_new(file, schema, Some(properties))?);
        Ok(Some(load))
    }
}

impl BulkLoad {
    /// Appends rows. The batch has the table's columns; one that the table
    /// declares NOT NULL must hold no NULL.
    pub async fn write(&mut self, batch: RecordBatch) -> Result<()> {
        let batch = RecordBatch::try_new(self.schema.clone(), batch.columns().to_vec())?;
        let Some(mut writer) = self.writer.take() else {
            return exec_err!("the load was ended by an earlier error");
        };
        let rows = batch.num_rows();
        let writer = tokio::task::spawn_blocking(move || {
            writer.write(&batch)?;
            Ok::<_, datafusion::parquet::errors::ParquetError>(writer)
        })
        .await
        .map_err(|error| exec_datafusion_err!("writing the load failed: {error}"))??;
        self.writer = Some(writer);
        self.rows += rows as u64;
        Ok(())
    }

    /// The memory the writer holds for the row group it is building.
    pub fn buffered_bytes(&self) -> usize {
        self.writer.as_ref().map_or(0, ArrowWriter::memory_size)
    }

    /// Adds the rows to the table and returns how many there were.
    pub async fn commit(mut self) -> Result<u64> {
        if self.rows == 0 {
            return Ok(0);
        }
        let Some(writer) = self.writer.take() else {
            return exec_err!("the load was ended by an earlier error");
        };
        let sync = self.storage.sync_writes;
        tokio::task::spawn_blocking(move || {
            let file = writer.into_inner()?;
            if sync {
                file.sync_all()?;
            }
            Ok::<_, datafusion::parquet::errors::ParquetError>(())
        })
        .await
        .map_err(|error| exec_datafusion_err!("finishing the load failed: {error}"))??;

        let Some(table) = ManagedTable::of(&self.provider) else {
            return exec_err!("{} is not a table stored by siltdb", self.name);
        };
        {
            // Held shared, as by an insert: the generation cannot be
            // replaced while the file joins it.
            let _shared = table.writes.read().await;
            let dir = table.dir();
            let Some(file_name) = self.staging.file_name() else {
                return exec_err!("the load's file has no name");
            };
            std::fs::rename(&self.staging, dir.join(file_name)).map_err(|error| {
                exec_datafusion_err!("{} could not take the loaded rows: {error}", self.name)
            })?;
            self.committed = true;
            if sync {
                durable::sync_dir(&dir)?;
            }
            // The engine caches the files it lists in a table, and the
            // new file did not come through it.
            if let Some(listings) = self.ctx.runtime_env().cache_manager.get_list_files_cache() {
                listings.drop_table_entries(&TableReference::bare(LISTING_NAME))?;
            }
        }
        self.storage
            .compact_if_due(&self.ctx, &self.name, &self.provider);
        Ok(self.rows)
    }
}

impl Drop for BulkLoad {
    fn drop(&mut self) {
        if !self.committed {
            let _ = std::fs::remove_file(&self.staging);
        }
    }
}
