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
//! any Parquet table. Files whose column bounds, as the manifests record
//! them, rule out the query's filters are left out before any is opened.
//! Position deletes (merge-on-read, as Trino and Spark write them) and v3
//! deletion vectors are applied by skipping the deleted rows in that scan;
//! equality deletes (as Flink writes them) by dropping rows with deleted
//! values after it. Columns are found in the data files by field id, so
//! renamed columns read right in files written before the rename. Data
//! files in formats other than Parquet, and renamed fields inside structs,
//! are refused rather than read wrongly.

mod deletion_vector;
mod equality;
mod field_ids;
mod manifest;
mod metadata;
mod prune;
mod rest;

pub use rest::RestCatalog;

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use datafusion::arrow::array::{Array, AsArray};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Int64Type, SchemaRef};
use datafusion::catalog::{Session, TableProvider, TableProviderFactory};
use datafusion::common::stats::Precision;
use datafusion::common::{Result, Statistics, plan_datafusion_err, plan_err};
use datafusion::datasource::file_format::FileFormat;
use datafusion::datasource::file_format::parquet::ParquetFormat;
use datafusion::datasource::listing::{ListingTableUrl, PartitionedFile};
use datafusion::datasource::physical_plan::parquet::ParquetRowSelection;
use datafusion::datasource::physical_plan::{FileGroup, FileScanConfigBuilder};
use datafusion::datasource::table_schema::TableSchema;
use datafusion::logical_expr::{CreateExternalTable, Expr, TableProviderFilterPushDown, TableType};
use datafusion::parquet::arrow::ProjectionMask;
use datafusion::parquet::arrow::arrow_reader::{
    ParquetRecordBatchReaderBuilder, RowSelection, RowSelector,
};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::union::UnionExec;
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

    /// The table at the metadata file a catalog named, whose contents the
    /// catalog sent along.
    fn at(metadata_location: &str, metadata: &TableMetadata, views: bool) -> Result<Self> {
        Ok(Self {
            location: Location::parse(metadata_location),
            snapshot_id: None,
            schema: metadata.current_schema()?.to_arrow(views)?,
        })
    }

    /// The data files of the snapshot this table reads, and the rows of
    /// each that are deleted.
    async fn data_files(&self, state: &dyn Session) -> Result<Files> {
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
            return Ok(Files::default());
        };

        let manifests: Vec<(String, i64)> = match (&snapshot.manifest_list, &snapshot.manifests) {
            (Some(list), _) => {
                let path = self.location.relocate(list, &metadata.location);
                manifest::manifest_list(&read(state, &path).await?)?
                    .into_iter()
                    .map(|m| (m.path, m.sequence_number))
                    .collect()
            }
            (None, Some(paths)) => paths.iter().map(|path| (path.clone(), 0)).collect(),
            (None, None) => return plan_err!("Iceberg snapshot without manifests"),
        };
        let entries: Vec<Entries> = stream::iter(manifests.into_iter().map(|(path, sequence)| {
            let path = self.location.relocate(&path, &metadata.location);
            async move { manifest::manifest(&read(state, &path).await?, sequence) }
        }))
        .buffered(CONCURRENT_READS)
        .try_collect()
        .await?;

        let (mut data, mut deletes, mut equality) = (Vec::new(), Vec::new(), Vec::new());
        for entries in entries {
            data.extend(entries.data_files);
            deletes.extend(entries.position_deletes);
            equality.extend(entries.equality_deletes);
        }
        for file in data.iter().chain(&deletes).chain(&equality) {
            if !file.format.eq_ignore_ascii_case("parquet") && !is_deletion_vector(file) {
                return plan_err!(
                    "the Iceberg table at {} has {} files; siltdb reads Parquet only",
                    self.location.root,
                    file.format
                );
            }
        }
        for file in data
            .iter_mut()
            .chain(deletes.iter_mut())
            .chain(equality.iter_mut())
        {
            file.path = self.location.relocate(&file.path, &metadata.location);
        }
        let deleted = deleted_rows(state, &deletes, &self.location, &metadata.location).await?;
        Ok(Files {
            data,
            deleted,
            equality,
        })
    }
}

/// A snapshot's data files and the positions of their deleted rows.
#[derive(Debug, Default)]
struct Files {
    data: Vec<DataFile>,
    /// Sorted, distinct row positions, by data file path.
    deleted: HashMap<String, Vec<u64>>,
    /// Equality-delete files.
    equality: Vec<DataFile>,
}

/// The rows the position-delete files delete, by data file. A delete file
/// names data files by the path the table recorded, so the paths are moved
/// the same way the data files' are.
async fn deleted_rows(
    state: &dyn Session,
    files: &[DataFile],
    location: &Location,
    recorded_root: &str,
) -> Result<HashMap<String, Vec<u64>>> {
    // Made before they are streamed: a closure in the stream's type would
    // need to hold for every lifetime of its argument.
    let reads: Vec<_> = files
        .iter()
        .map(|file| positions_in(state, file, location, recorded_root))
        .collect();
    let positions: Vec<Vec<(String, u64)>> = stream::iter(reads)
        .buffered(CONCURRENT_READS)
        .try_collect()
        .await?;

    let mut deleted: HashMap<String, Vec<u64>> = HashMap::new();
    for (path, position) in positions.into_iter().flatten() {
        deleted.entry(path).or_default().push(position);
    }
    for rows in deleted.values_mut() {
        rows.sort_unstable();
        rows.dedup();
    }
    Ok(deleted)
}

/// Whether a delete file is a deletion vector: a blob in a Puffin file
/// deleting rows of one data file.
fn is_deletion_vector(file: &DataFile) -> bool {
    file.format.eq_ignore_ascii_case("puffin")
        && file.referenced_data_file.is_some()
        && file.content_offset.is_some()
        && file.content_size.is_some()
}

/// The data file paths and row positions one position-delete file, or
/// deletion vector, holds.
async fn positions_in(
    state: &dyn Session,
    file: &DataFile,
    location: &Location,
    recorded_root: &str,
) -> Result<Vec<(String, u64)>> {
    if let (Some(data_file), Some(offset), Some(size)) = (
        &file.referenced_data_file,
        file.content_offset,
        file.content_size,
    ) && is_deletion_vector(file)
    {
        let blob = read_range(state, &file.path, offset..offset + size).await?;
        let data_file = location.relocate(data_file, recorded_root);
        return Ok(deletion_vector::positions(&blob)?
            .into_iter()
            .map(|position| (data_file.clone(), position))
            .collect());
    }
    // Small files, and read once per query: whole.
    let bytes = read(state, &file.path).await?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(bytes)?;
    let column = |name: &str| {
        builder
            .schema()
            .index_of(name)
            .map_err(|_| plan_datafusion_err!("Iceberg delete file {} has no {name}", file.path))
    };
    let (path_column, pos_column) = (column("file_path")?, column("pos")?);
    let mask = ProjectionMask::roots(builder.parquet_schema(), [path_column, pos_column]);
    let mut found = Vec::new();
    for batch in builder.with_projection(mask).build()? {
        let batch = batch?;
        let paths = cast(batch.column(0), &DataType::Utf8)?;
        let paths = paths.as_string::<i32>();
        let positions = cast(batch.column(1), &DataType::Int64)?;
        let positions = positions.as_primitive::<Int64Type>();
        for row in 0..batch.num_rows() {
            if paths.is_valid(row) && positions.is_valid(row) {
                let position = u64::try_from(positions.value(row)).unwrap_or(0);
                found.push((location.relocate(paths.value(row), recorded_root), position));
            }
        }
    }
    Ok(found)
}

/// Selects every row of a file of `rows` rows but the deleted ones, which
/// are sorted and distinct.
fn selection_without(deleted: &[u64], rows: u64) -> RowSelection {
    let mut selectors = Vec::new();
    let mut next = 0;
    for &position in deleted.iter().filter(|&&position| position < rows) {
        if position > next {
            selectors.push(RowSelector::select((position - next) as usize));
        }
        match selectors.last_mut() {
            Some(last) if last.skip => last.row_count += 1,
            _ => selectors.push(RowSelector::skip(1)),
        }
        next = position + 1;
    }
    if rows > next {
        selectors.push(RowSelector::select((rows - next) as usize));
    }
    RowSelection::from(selectors)
}

/// Top-level columns are found in data files by field id, but the fields
/// of a struct by name: a struct field that had another name when a file
/// was written would read as all NULL there.
fn refuse_renames(metadata: &TableMetadata, location: &Location) -> Result<()> {
    let mut names: HashMap<i64, String> = HashMap::new();
    let schemas = metadata.schemas.iter().chain(metadata.schema.iter());
    for field in schemas.flat_map(|schema| schema.fields.iter()) {
        if let Some((earlier, name)) = renamed_inside(&field.field_type, &mut names) {
            return plan_err!(
                "the Iceberg table at {} renamed field {earlier} to {name} inside column {}, \
                 which siltdb cannot read yet",
                location.root,
                field.name
            );
        }
    }
    Ok(())
}

/// A struct field within `field_type` that `names` knows by another name,
/// as the earlier and later names.
fn renamed_inside(
    field_type: &serde_json::Value,
    names: &mut HashMap<i64, String>,
) -> Option<(String, String)> {
    let object = field_type.as_object()?;
    if let Some(fields) = object.get("fields").and_then(|f| f.as_array()) {
        for field in fields {
            if let (Some(id), Some(name)) = (
                field.get("id").and_then(|id| id.as_i64()),
                field.get("name").and_then(|name| name.as_str()),
            ) && let Some(earlier) = names.insert(id, name.to_string())
                && earlier != name
            {
                return Some((earlier, name.to_string()));
            }
            if let Some(found) = field.get("type").and_then(|t| renamed_inside(t, names)) {
                return Some(found);
            }
        }
    }
    ["element", "key", "value"]
        .iter()
        .filter_map(|key| object.get(*key))
        .find_map(|inner| renamed_inside(inner, names))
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
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let Files {
            data: files,
            deleted,
            equality,
        } = self.data_files(state).await?;
        let keep = prune::keep(state, &self.schema, &files, filters);
        let files: Vec<DataFile> = files
            .into_iter()
            .zip(keep)
            .filter_map(|(file, keep)| keep.then_some(file))
            .collect();
        let projection: Vec<usize> = match projection {
            Some(projection) => projection.to_vec(),
            None => (0..self.schema.fields().len()).collect(),
        };
        if files.is_empty() {
            return Ok(Arc::new(EmptyExec::new(Arc::new(
                self.schema.project(&projection)?,
            ))));
        }

        // Data files by the equality-delete files that apply to them.
        let mut by_deletes: Vec<(Vec<usize>, Vec<DataFile>)> = Vec::new();
        for file in files {
            let applying: Vec<usize> = (0..equality.len())
                .filter(|&i| equality::applies(&equality[i], &file))
                .collect();
            match by_deletes.iter_mut().find(|(a, _)| *a == applying) {
                Some((_, group)) => group.push(file),
                None => by_deletes.push((applying, vec![file])),
            }
        }
        let needed: HashSet<usize> = by_deletes.iter().flat_map(|(a, _)| a.clone()).collect();
        let values = self.equality_values(state, &equality, &needed).await?;

        let mut plans = Vec::new();
        for (applying, files) in by_deletes {
            if applying.is_empty() {
                plans.push(
                    self.parquet_scan(state, &files, &deleted, &projection, limit)
                        .await?,
                );
                continue;
            }
            let applying: Vec<&equality::DeleteValues> =
                applying.iter().filter_map(|i| values.get(i)).collect();
            // The scan reads the columns the deletes compare too.
            let mut scanned = projection.clone();
            for column in applying.iter().flat_map(|values| &values.columns) {
                if !scanned.contains(column) {
                    scanned.push(*column);
                }
            }
            let scan = self
                .parquet_scan(state, &files, &deleted, &scanned, None)
                .await?;
            let keys = equality::deleted_keys(&applying, &scanned, &self.schema)?;
            let mut plan: Arc<dyn ExecutionPlan> =
                Arc::new(equality::EqualityDeleteExec::new(scan, keys));
            if scanned.len() > projection.len() {
                let columns: Vec<(Arc<dyn PhysicalExpr>, String)> = projection
                    .iter()
                    .enumerate()
                    .map(|(i, column)| {
                        let name = self.schema.field(*column).name().clone();
                        (
                            Arc::new(Column::new(&name, i)) as Arc<dyn PhysicalExpr>,
                            name,
                        )
                    })
                    .collect();
                plan = Arc::new(ProjectionExec::try_new(columns, plan)?);
            }
            plans.push(plan);
        }
        UnionExec::try_new(plans)
    }
}

impl IcebergTable {
    /// The values of the equality-delete files numbered in `needed`.
    async fn equality_values(
        &self,
        state: &dyn Session,
        files: &[DataFile],
        needed: &HashSet<usize>,
    ) -> Result<HashMap<usize, equality::DeleteValues>> {
        let reads: Vec<_> = needed
            .iter()
            .map(|&i| async move {
                let file = &files[i];
                let bytes = read(state, &file.path).await?;
                Ok::<_, datafusion::error::DataFusionError>((
                    i,
                    equality::read_values(file, bytes, &self.schema)?,
                ))
            })
            .collect();
        stream::iter(reads)
            .buffered(CONCURRENT_READS)
            .try_collect()
            .await
    }

    /// A Parquet scan of `files`, reading table columns `projection`.
    async fn parquet_scan(
        &self,
        state: &dyn Session,
        files: &[DataFile],
        deleted: &HashMap<String, Vec<u64>>,
        projection: &[usize],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let Some(first) = files.first() else {
            return Ok(Arc::new(EmptyExec::new(Arc::new(
                self.schema.project(projection)?,
            ))));
        };
        let store_url = ListingTableUrl::parse(&first.path)?.object_store();
        let rows: u64 = files.iter().map(|file| file.record_count).sum();
        let bytes: u64 = files.iter().map(|file| file.size).sum();
        let deleted_rows: u64 = files
            .iter()
            .filter_map(|file| deleted.get(&file.path))
            .map(|rows| rows.len() as u64)
            .sum();
        let any_deleted = files.iter().any(|file| deleted.contains_key(&file.path));
        let groups = file_groups(files, deleted, state.config().target_partitions())?;

        let format = ParquetFormat::default().with_options(state.table_options().parquet.clone());
        let source = format.file_source(TableSchema::from(self.schema()));
        let mut statistics = Statistics::new_unknown(&self.schema);
        let live = usize::try_from(rows.saturating_sub(deleted_rows)).unwrap_or(usize::MAX);
        // Exact only without deletes: a delete file may name a row twice
        // over, and an exact count would answer COUNT(*) without a scan.
        statistics.num_rows = if any_deleted {
            Precision::Inexact(live)
        } else {
            Precision::Exact(live)
        };
        statistics.total_byte_size =
            Precision::Inexact(usize::try_from(bytes).unwrap_or(usize::MAX));
        let config = FileScanConfigBuilder::new(store_url, source)
            .with_file_groups(groups)
            .with_statistics(statistics)
            .with_expr_adapter(Some(Arc::new(field_ids::FieldIdAdapterFactory)))
            .with_projection_indices(Some(projection.to_vec()))?
            .with_limit(limit)
            .build();
        format.create_physical_plan(state, config).await
    }
}

/// Spreads files over `partitions` groups of about equal size. A file with
/// deleted rows is read without them.
fn file_groups(
    files: &[DataFile],
    deleted: &HashMap<String, Vec<u64>>,
    partitions: usize,
) -> Result<Vec<FileGroup>> {
    let mut sorted: Vec<&DataFile> = files.iter().collect();
    sorted.sort_by_key(|file| std::cmp::Reverse(file.size));
    let count = partitions.clamp(1, files.len().max(1));
    let mut groups: Vec<(u64, Vec<PartitionedFile>)> =
        (0..count).map(|_| (0, Vec::new())).collect();
    for file in sorted {
        let url = ListingTableUrl::parse(&file.path)?;
        let mut entry = PartitionedFile::new(url.prefix().as_ref(), file.size);
        if let Some(rows) = deleted.get(&file.path) {
            let selection = selection_without(rows, file.record_count);
            entry = entry.with_extension(ParquetRowSelection::new(selection));
        }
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

/// Part of a file, through the session's object stores.
async fn read_range(state: &dyn Session, path: &str, range: std::ops::Range<u64>) -> Result<Bytes> {
    let url = ListingTableUrl::parse(normalized(path))?;
    let store = state.runtime_env().object_store(url.object_store())?;
    Ok(store.get_range(url.prefix(), range).await?)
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
    fn selections_skip_exactly_the_deleted_rows() {
        let selection = selection_without(&[0, 1, 5, 9, 12], 10);
        let mut kept = Vec::new();
        let mut row = 0;
        for selector in selection.iter() {
            if !selector.skip {
                kept.extend(row..row + selector.row_count);
            }
            row += selector.row_count;
        }
        assert_eq!(kept, [2, 3, 4, 6, 7, 8]);
        assert_eq!(selection.row_count(), 6);
        assert_eq!(selection_without(&[], 4).row_count(), 4);
        assert_eq!(selection_without(&[0, 1, 2, 3], 4).row_count(), 0);
    }

    #[test]
    fn finds_fields_renamed_inside_structs() {
        let point = |name: &str| {
            serde_json::json!({"type": "list", "element-id": 5, "element":
                {"type": "struct", "fields": [{"id": 6, "name": name, "type": "double"}]}})
        };
        let mut names = HashMap::new();
        assert_eq!(renamed_inside(&point("x"), &mut names), None);
        assert_eq!(renamed_inside(&point("x"), &mut names), None);
        assert_eq!(
            renamed_inside(&point("lon"), &mut names),
            Some(("x".to_string(), "lon".to_string()))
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
