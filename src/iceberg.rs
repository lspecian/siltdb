//! Reading Apache Iceberg tables.
//!
//! `CREATE EXTERNAL TABLE t STORED AS ICEBERG LOCATION '<table>'` makes a
//! table that reads an Iceberg table's current snapshot, found anew for
//! every query, so commits made elsewhere are seen by the next one. The
//! location is the table's directory, whose `metadata` directory holds its
//! metadata files, or one metadata file, which pins the table to that
//! version. `OPTIONS ('snapshot_id' '<id>')` reads an earlier snapshot.
//!
//! The reader follows the metadata to the snapshot's manifests and from
//! them to its data files, and hands those to DataFusion's Parquet scan:
//! pruning, filter pushdown and the object store cache work as they do for
//! any Parquet table. Snapshots with row-level deletes (merge-on-read) are
//! refused rather than read without them, and so are data files in formats
//! other than Parquet. Columns are matched to the data files by name, so a
//! table whose columns were renamed is refused too.

mod manifest;
mod metadata;

use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::catalog::{Session, TableProvider, TableProviderFactory};
use datafusion::common::stats::Precision;
use datafusion::common::{Result, Statistics, plan_datafusion_err, plan_err};
use datafusion::datasource::file_format::FileFormat;
use datafusion::datasource::file_format::parquet::ParquetFormat;
use datafusion::datasource::listing::{ListingTableUrl, PartitionedFile};
use datafusion::datasource::physical_plan::{FileGroup, FileScanConfigBuilder};
use datafusion::datasource::table_schema::TableSchema;
use datafusion::logical_expr::{CreateExternalTable, Expr, TableProviderFilterPushDown, TableType};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::empty::EmptyExec;
use futures::{StreamExt, TryStreamExt, stream};
use object_store::ObjectStoreExt;

use self::manifest::{DataFile, Entries};
use self::metadata::TableMetadata;

/// The `STORED AS` name of Iceberg tables.
pub const FORMAT: &str = "ICEBERG";
/// Manifests read at once.
const CONCURRENT_READS: usize = 16;

/// Makes [`IcebergTable`]s for `CREATE EXTERNAL TABLE ... STORED AS ICEBERG`.
#[derive(Debug, Default)]
pub struct IcebergTableFactory;

#[async_trait]
impl TableProviderFactory for IcebergTableFactory {
    async fn create(
        &self,
        state: &dyn Session,
        command: &CreateExternalTable,
    ) -> Result<Arc<dyn TableProvider>> {
        if !command.schema.fields().is_empty() {
            return plan_err!("an Iceberg table takes its columns from the table's metadata");
        }
        if !command.table_partition_cols.is_empty() {
            return plan_err!("an Iceberg table takes its partitioning from the table's metadata");
        }
        let mut snapshot_id = None;
        for (key, value) in &command.options {
            // DataFusion files every option under `format.`, lower-cased.
            match key.strip_prefix("format.").unwrap_or(key) {
                "snapshot_id" | "snapshot-id" => {
                    snapshot_id = Some(value.parse::<i64>().map_err(|_| {
                        plan_datafusion_err!("snapshot_id must be a snapshot's number, not {value}")
                    })?);
                }
                other => return plan_err!("unknown option {other} for an Iceberg table"),
            }
        }
        let [location] = command.locations.as_slice() else {
            return plan_err!("an Iceberg table has one location");
        };
        let table = IcebergTable::open(state, location, snapshot_id).await?;
        Ok(Arc::new(table))
    }
}

/// An Iceberg table. See the module documentation.
#[derive(Debug)]
pub struct IcebergTable {
    location: Location,
    snapshot_id: Option<i64>,
    schema: SchemaRef,
}

/// Where a table is: its directory, and the metadata file it was pinned
/// to, if any.
#[derive(Debug, Clone)]
struct Location {
    /// The table directory as given, without a trailing `/`.
    root: String,
    metadata_file: Option<String>,
}

impl Location {
    fn parse(location: &str) -> Self {
        let location = location.trim_end_matches('/');
        match location.strip_suffix(".metadata.json") {
            Some(_) => {
                let root = location
                    .rsplit_once('/')
                    .map(|(dir, _)| dir.trim_end_matches("/metadata").to_string())
                    .unwrap_or_default();
                Self {
                    root,
                    metadata_file: Some(location.to_string()),
                }
            }
            None => Self {
                root: location.to_string(),
                metadata_file: None,
            },
        }
    }

    /// A path the metadata records, moved to where the table is now when
    /// the table was written somewhere else (and copied or moved since).
    fn relocate(&self, path: &str, recorded_root: &str) -> String {
        let path = normalized(path);
        let recorded_root = normalized(recorded_root);
        let recorded_root = recorded_root.trim_end_matches('/');
        let here = normalized(&self.root);
        if recorded_root == here {
            return path;
        }
        match path.strip_prefix(recorded_root) {
            Some(rest) if rest.starts_with('/') => format!("{here}{rest}"),
            _ => path,
        }
    }
}

/// `file:/x` (as Java writes it) and plain absolute paths as `file:///x`.
fn normalized(path: &str) -> String {
    if let Some(rest) = path.strip_prefix("file:") {
        format!("file:///{}", rest.trim_start_matches('/'))
    } else if path.starts_with('/') {
        format!("file://{path}")
    } else {
        path.to_string()
    }
}

impl IcebergTable {
    async fn open(state: &dyn Session, location: &str, snapshot_id: Option<i64>) -> Result<Self> {
        let location = Location::parse(location);
        let (metadata, _) = load_metadata(state, &location).await?;
        // Fails here, not at the first query, for a snapshot that does not
        // exist.
        metadata.snapshot(snapshot_id)?;
        let views = state
            .config_options()
            .execution
            .parquet
            .schema_force_view_types;
        let schema = metadata.current_schema()?.to_arrow(views)?;
        Ok(Self {
            location,
            snapshot_id,
            schema,
        })
    }

    /// The data files of the snapshot this table reads.
    async fn data_files(&self, state: &dyn Session) -> Result<Vec<DataFile>> {
        let (metadata, _) = load_metadata(state, &self.location).await?;
        if metadata.format_version > 3 {
            return plan_err!(
                "the Iceberg table at {} has format version {}; siltdb reads 1 to 3",
                self.location.root,
                metadata.format_version
            );
        }
        let schema = metadata.current_schema()?;
        if schema.to_arrow(false)?.fields().len() != self.schema.fields().len()
            || schema
                .fields
                .iter()
                .zip(self.schema.fields())
                .any(|(field, arrow)| field.name != *arrow.name())
        {
            return plan_err!(
                "the Iceberg table at {}'s columns have changed; create the table again",
                self.location.root
            );
        }
        refuse_renames(&metadata, &self.location)?;
        let Some(snapshot) = metadata.snapshot(self.snapshot_id)? else {
            return Ok(Vec::new());
        };

        let manifests: Vec<(String, bool)> = match (&snapshot.manifest_list, &snapshot.manifests) {
            (Some(list), _) => {
                let path = self.location.relocate(list, &metadata.location);
                manifest::manifest_list(&read(state, &path).await?)?
                    .into_iter()
                    .map(|m| (m.path, m.deletes))
                    .collect()
            }
            (None, Some(paths)) => paths.iter().map(|path| (path.clone(), false)).collect(),
            (None, None) => return plan_err!("Iceberg snapshot without manifests"),
        };
        let entries: Vec<Entries> = stream::iter(manifests.into_iter().map(|(path, deletes)| {
            let path = self.location.relocate(&path, &metadata.location);
            async move {
                let mut entries = manifest::manifest(&read(state, &path).await?)?;
                if deletes {
                    entries.delete_files += entries.data_files.len();
                    entries.data_files.clear();
                }
                Ok::<_, datafusion::error::DataFusionError>(entries)
            }
        }))
        .buffered(CONCURRENT_READS)
        .try_collect()
        .await?;

        if entries.iter().any(|entries| entries.delete_files > 0) {
            return plan_err!(
                "the Iceberg table at {} has row-level deletes, which siltdb cannot apply yet; \
                 compact the table (rewrite its data files) to read it",
                self.location.root
            );
        }
        let mut files: Vec<DataFile> = entries.into_iter().flat_map(|e| e.data_files).collect();
        if let Some(file) = files
            .iter()
            .find(|file| !file.format.eq_ignore_ascii_case("parquet"))
        {
            return plan_err!(
                "the Iceberg table at {} has {} data files; siltdb reads Parquet only",
                self.location.root,
                file.format
            );
        }
        for file in &mut files {
            file.path = self.location.relocate(&file.path, &metadata.location);
        }
        Ok(files)
    }
}

/// Columns are found in data files by name: a column that had another name
/// when a file was written would read as all NULL there.
fn refuse_renames(metadata: &TableMetadata, location: &Location) -> Result<()> {
    let mut names: HashMap<i32, &str> = HashMap::new();
    let schemas = metadata.schemas.iter().chain(metadata.schema.iter());
    for field in schemas.flat_map(|schema| schema.fields.iter()) {
        if let Some(earlier) = names.insert(field.id, &field.name)
            && earlier != field.name
        {
            return plan_err!(
                "the Iceberg table at {} renamed column {earlier} to {}, which siltdb cannot \
                 read yet",
                location.root,
                field.name
            );
        }
    }
    Ok(())
}

#[async_trait]
impl TableProvider for IcebergTable {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> Result<Vec<TableProviderFilterPushDown>> {
        // The Parquet scan uses them to skip files, row groups and rows;
        // the plan filters what remains.
        Ok(vec![TableProviderFilterPushDown::Inexact; filters.len()])
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&[usize]>,
        _filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let files = self.data_files(state).await?;
        let Some(first) = files.first() else {
            let schema = match projection {
                Some(projection) => Arc::new(self.schema.project(projection)?),
                None => self.schema(),
            };
            return Ok(Arc::new(EmptyExec::new(schema)));
        };
        let store_url = ListingTableUrl::parse(&first.path)?.object_store();
        let rows: u64 = files.iter().map(|file| file.record_count).sum();
        let bytes: u64 = files.iter().map(|file| file.size).sum();
        let groups = file_groups(&files, state.config().target_partitions())?;

        let format = ParquetFormat::default().with_options(state.table_options().parquet.clone());
        let source = format.file_source(TableSchema::from(self.schema()));
        let mut statistics = Statistics::new_unknown(&self.schema);
        statistics.num_rows = Precision::Exact(usize::try_from(rows).unwrap_or(usize::MAX));
        statistics.total_byte_size =
            Precision::Inexact(usize::try_from(bytes).unwrap_or(usize::MAX));
        let config = FileScanConfigBuilder::new(store_url, source)
            .with_file_groups(groups)
            .with_statistics(statistics)
            .with_projection_indices(projection.map(<[usize]>::to_vec))?
            .with_limit(limit)
            .build();
        format.create_physical_plan(state, config).await
    }
}

/// Spreads files over `partitions` groups of about equal size.
fn file_groups(files: &[DataFile], partitions: usize) -> Result<Vec<FileGroup>> {
    let mut sorted: Vec<&DataFile> = files.iter().collect();
    sorted.sort_by_key(|file| std::cmp::Reverse(file.size));
    let count = partitions.clamp(1, files.len().max(1));
    let mut groups: Vec<(u64, Vec<PartitionedFile>)> =
        (0..count).map(|_| (0, Vec::new())).collect();
    for file in sorted {
        let url = ListingTableUrl::parse(&file.path)?;
        let entry = PartitionedFile::new(url.prefix().as_ref(), file.size);
        if let Some(smallest) = groups.iter_mut().min_by_key(|(size, _)| *size) {
            smallest.0 += file.size;
            smallest.1.push(entry);
        }
    }
    Ok(groups
        .into_iter()
        .filter(|(_, files)| !files.is_empty())
        .map(|(_, files)| FileGroup::new(files))
        .collect())
}

/// The table's metadata: from the pinned file, or else the newest in its
/// `metadata` directory. Returns where it was read from too.
async fn load_metadata(
    state: &dyn Session,
    location: &Location,
) -> Result<(TableMetadata, String)> {
    let path = match &location.metadata_file {
        Some(path) => path.clone(),
        None => newest_metadata(state, &location.root).await?,
    };
    let metadata = TableMetadata::parse(&read(state, &path).await?)?;
    Ok((metadata, path))
}

/// The metadata file with the highest version in a table's `metadata`
/// directory: `vN.metadata.json` or `NNNNN-<uuid>.metadata.json`. A catalog
/// tracks which is current; the newest is it, unless a commit failed after
/// writing its file. To be exact, give the metadata file as the location.
async fn newest_metadata(state: &dyn Session, root: &str) -> Result<String> {
    let dir = ListingTableUrl::parse(format!("{}/metadata/", normalized(root)))?;
    let store = state.runtime_env().object_store(dir.object_store())?;
    let mut newest: Option<(u64, String)> = None;
    let mut listing = store.list(Some(dir.prefix()));
    while let Some(object) = listing.next().await {
        let object = object?;
        let Some(name) = object.location.filename() else {
            continue;
        };
        let Some(stem) = name.strip_suffix(".metadata.json") else {
            continue;
        };
        let digits = stem.trim_start_matches('v');
        let digits = digits.split(['-', '.']).next().unwrap_or_default();
        let Ok(version) = digits.parse::<u64>() else {
            continue;
        };
        if newest.as_ref().is_none_or(|(best, _)| version > *best) {
            newest = Some((version, name.to_string()));
        }
    }
    match newest {
        Some((_, name)) => Ok(format!("{}/metadata/{name}", normalized(root))),
        None => plan_err!("no Iceberg table metadata under {root}/metadata"),
    }
}

/// A whole file, through the session's object stores.
async fn read(state: &dyn Session, path: &str) -> Result<Bytes> {
    let url = ListingTableUrl::parse(normalized(path))?;
    let store = state.runtime_env().object_store(url.object_store())?;
    Ok(store.get(url.prefix()).await?.bytes().await?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn locations_point_at_a_directory_or_a_metadata_file() {
        let table = Location::parse("s3://lake/db/t/");
        assert_eq!(table.root, "s3://lake/db/t");
        assert!(table.metadata_file.is_none());

        let pinned = Location::parse("s3://lake/db/t/metadata/00003-ab.metadata.json");
        assert_eq!(pinned.root, "s3://lake/db/t");
        assert_eq!(
            pinned.metadata_file.as_deref(),
            Some("s3://lake/db/t/metadata/00003-ab.metadata.json")
        );
    }

    #[test]
    fn paths_follow_a_moved_table() {
        let here = Location::parse("/data/copy/t");
        assert_eq!(
            here.relocate("file:/out/t/data/a.parquet", "file:///out/t"),
            "file:///data/copy/t/data/a.parquet"
        );
        assert_eq!(
            here.relocate("s3://elsewhere/x.parquet", "file:///out/t"),
            "s3://elsewhere/x.parquet"
        );
        let same = Location::parse("s3://lake/t");
        assert_eq!(
            same.relocate("s3://lake/t/data/a.parquet", "s3://lake/t"),
            "s3://lake/t/data/a.parquet"
        );
    }
}
