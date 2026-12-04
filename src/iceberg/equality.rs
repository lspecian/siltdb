//! Equality deletes: files of column values, each row deleting every row
//! of earlier data files with those values.
//!
//! A delete applies to data files added by earlier commits (lower sequence
//! numbers), in its own partition, or in every partition when the delete
//! file is unpartitioned. Data files are grouped by the delete files that
//! apply to them; each group's scan is followed by [`EqualityDeleteExec`],
//! which drops the rows whose values a delete file holds. Values are
//! compared as Arrow's row format encodes them, where NULL equals NULL, as
//! equality deletes compare.

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::sync::Arc;

use bytes::Bytes;
use datafusion::arrow::array::{ArrayRef, BooleanArray, RecordBatchReader};
use datafusion::arrow::compute::{cast, concat_batches, filter_record_batch};
use datafusion::arrow::datatypes::{DataType, FieldRef, SchemaRef};
use datafusion::arrow::row::{RowConverter, SortField};
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{Result, internal_err, plan_datafusion_err, plan_err};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::parquet::arrow::ProjectionMask;
use datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};
use futures::StreamExt;

use super::manifest::DataFile;
use super::metadata::FIELD_ID;

/// The values one equality-delete file deletes, in its equality columns'
/// order, as the table's types.
#[derive(Debug)]
pub struct DeleteValues {
    /// The table's columns, by position, the values are of.
    pub columns: Vec<usize>,
    pub values: Vec<ArrayRef>,
}

/// Reads an equality-delete file's columns. `bytes` is the whole file.
pub fn read_values(file: &DataFile, bytes: Bytes, schema: &SchemaRef) -> Result<DeleteValues> {
    if file.equality_ids.is_empty() {
        return plan_err!(
            "Iceberg equality-delete file {} names no columns",
            file.path
        );
    }
    let builder = ParquetRecordBatchReaderBuilder::try_new(bytes)?;
    let file_schema = Arc::clone(builder.schema());
    let mut columns = Vec::new();
    let mut in_file = Vec::new();
    for id in &file.equality_ids {
        let id_text = id.to_string();
        let has_id = |field: &&FieldRef| field.metadata().get(FIELD_ID) == Some(&id_text);
        let column = schema
            .fields()
            .iter()
            .position(|f| has_id(&f))
            .ok_or_else(|| {
                plan_datafusion_err!(
                    "Iceberg equality-delete file {} deletes by field {id}, which the table no \
                 longer has",
                    file.path
                )
            })?;
        let name = schema.field(column).name();
        let found = file_schema
            .fields()
            .iter()
            .position(|f| has_id(&f))
            .or_else(|| file_schema.index_of(name).ok())
            .ok_or_else(|| {
                plan_datafusion_err!("Iceberg equality-delete file {} has no {name}", file.path)
            })?;
        columns.push(column);
        in_file.push(found);
    }
    let mask = ProjectionMask::roots(builder.parquet_schema(), in_file.iter().copied());
    let reader = builder.with_projection(mask).build()?;
    let projected = reader.schema();
    let batches = reader.collect::<std::result::Result<Vec<_>, _>>()?;
    let batch = concat_batches(&projected, &batches)?;
    let values = in_file
        .iter()
        .zip(&columns)
        .map(|(found, column)| {
            let read = batch.column_by_name(file_schema.field(*found).name());
            let read = read.ok_or_else(|| plan_datafusion_err!("projected column missing"))?;
            Ok(cast(read, schema.field(*column).data_type())?)
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(DeleteValues { columns, values })
}

/// Whether `delete` applies to `data`.
pub fn applies(delete: &DataFile, data: &DataFile) -> bool {
    delete.sequence_number > data.sequence_number
        && (delete.partition.is_empty() || delete.partition == data.partition)
}

/// The rows a set of delete files deletes, merged by the columns they
/// delete by.
#[derive(Debug)]
struct DeletedKeys {
    /// The columns of the scan's output the keys are of.
    columns: Vec<usize>,
    types: Vec<DataType>,
    keys: HashSet<Box<[u8]>>,
}

/// Merges the values of `deletes`, whose columns are the table's, into
/// key sets for a scan whose output column `i` is table column
/// `projection[i]`.
pub fn deleted_keys(
    deletes: &[&DeleteValues],
    projection: &[usize],
    schema: &SchemaRef,
) -> Result<Arc<Vec<DeletedKeysRef>>> {
    let mut by_columns: HashMap<Vec<usize>, Vec<&DeleteValues>> = HashMap::new();
    for delete in deletes {
        by_columns
            .entry(delete.columns.clone())
            .or_default()
            .push(delete);
    }
    let mut sets = Vec::new();
    for (columns, deletes) in by_columns {
        let types: Vec<DataType> = columns
            .iter()
            .map(|c| schema.field(*c).data_type().clone())
            .collect();
        let converter = converter(&types)?;
        let mut keys = HashSet::new();
        for delete in deletes {
            let rows = converter.convert_columns(&delete.values)?;
            keys.extend(rows.iter().map(|row| Box::<[u8]>::from(row.as_ref())));
        }
        let output = columns
            .iter()
            .map(|column| {
                projection
                    .iter()
                    .position(|p| p == column)
                    .ok_or_else(|| plan_datafusion_err!("equality-delete column not scanned"))
            })
            .collect::<Result<Vec<_>>>()?;
        sets.push(DeletedKeysRef(Arc::new(DeletedKeys {
            columns: output,
            types,
            keys,
        })));
    }
    Ok(Arc::new(sets))
}

/// A shared [`DeletedKeys`].
#[derive(Debug, Clone)]
pub struct DeletedKeysRef(Arc<DeletedKeys>);

fn converter(types: &[DataType]) -> Result<RowConverter> {
    Ok(RowConverter::new(
        types.iter().cloned().map(SortField::new).collect(),
    )?)
}

/// Drops the rows of its input whose values are in a delete file.
#[derive(Debug)]
pub struct EqualityDeleteExec {
    input: Arc<dyn ExecutionPlan>,
    deleted: Arc<Vec<DeletedKeysRef>>,
}

impl EqualityDeleteExec {
    pub fn new(input: Arc<dyn ExecutionPlan>, deleted: Arc<Vec<DeletedKeysRef>>) -> Self {
        Self { input, deleted }
    }
}

impl DisplayAs for EqualityDeleteExec {
    fn fmt_as(&self, _format: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let keys: usize = self.deleted.iter().map(|set| set.0.keys.len()).sum();
        write!(f, "EqualityDeleteExec: deleted_values={keys}")
    }
}

impl ExecutionPlan for EqualityDeleteExec {
    fn name(&self) -> &'static str {
        "EqualityDeleteExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        // Dropping rows keeps the input's partitioning and order.
        self.input.properties()
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        vec![true]
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let (Some(input), true) = (children.pop(), children.is_empty()) else {
            return internal_err!("EqualityDeleteExec takes one input");
        };
        Ok(Arc::new(Self::new(input, Arc::clone(&self.deleted))))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let input = self.input.execute(partition, context)?;
        let converters = self
            .deleted
            .iter()
            .map(|set| converter(&set.0.types))
            .collect::<Result<Vec<_>>>()?;
        let deleted = Arc::clone(&self.deleted);
        let schema = self.schema();
        let stream = input.map(move |batch| {
            let batch = batch?;
            let mut keep = vec![true; batch.num_rows()];
            for (set, converter) in deleted.iter().zip(&converters) {
                let columns: Vec<ArrayRef> = set
                    .0
                    .columns
                    .iter()
                    .map(|c| Arc::clone(batch.column(*c)))
                    .collect();
                let rows = converter.convert_columns(&columns)?;
                for (row, keep) in rows.iter().zip(keep.iter_mut()) {
                    if *keep && set.0.keys.contains(row.as_ref()) {
                        *keep = false;
                    }
                }
            }
            if keep.iter().all(|k| *k) {
                return Ok(batch);
            }
            Ok(filter_record_batch(&batch, &BooleanArray::from(keep))?)
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, stream)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{Int64Array, RecordBatch, StringArray};
    use datafusion::arrow::datatypes::{Field, Schema};
    use datafusion::physical_plan::test::TestMemoryExec;

    #[tokio::test]
    async fn drops_rows_with_deleted_values_null_included() {
        let schema: SchemaRef = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("kind", DataType::Utf8, true),
        ]));
        let data = RecordBatch::try_from_iter(vec![
            (
                "id",
                Arc::new(Int64Array::from(vec![1, 2, 3, 4])) as ArrayRef,
            ),
            (
                "kind",
                Arc::new(StringArray::from(vec![
                    Some("a"),
                    None,
                    Some("b"),
                    Some("a"),
                ])),
            ),
        ])
        .unwrap();
        // Deletes id 4 by id, and every row with kind NULL by kind.
        let by_id = DeleteValues {
            columns: vec![0],
            values: vec![Arc::new(Int64Array::from(vec![4]))],
        };
        let by_kind = DeleteValues {
            columns: vec![1],
            values: vec![Arc::new(StringArray::from(vec![None::<&str>]))],
        };
        let deleted = deleted_keys(&[&by_id, &by_kind], &[0, 1], &schema).unwrap();
        let input = TestMemoryExec::try_new_exec(&[vec![data]], Arc::clone(&schema), None).unwrap();
        let exec = EqualityDeleteExec::new(input, deleted);
        let batches: Vec<RecordBatch> =
            datafusion::physical_plan::collect(Arc::new(exec), Arc::new(TaskContext::default()))
                .await
                .unwrap();
        let ids: Vec<i64> = batches
            .iter()
            .flat_map(|b| {
                b.column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .values()
                    .to_vec()
            })
            .collect();
        assert_eq!(ids, [1, 3]);
    }
}
