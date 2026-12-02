//! A parallel last step for large sorts.
//!
//! DataFusion sorts each partition on its own core and then merges the
//! sorted partitions on one, which for a sort of a whole table is most of
//! the time. This operator takes the place of that merge. Once the sorted
//! partitions are in memory it picks keys that divide the rows into ranges
//! of about equal size, merges each range on its own task, and emits the
//! ranges one after another.
//!
//! It holds the sorted input while it merges, so it draws on the memory
//! pool, and when the pool cannot give it the room, or the input is small,
//! it merges the plain way instead: one stream, bounded memory.

use std::any::Any;
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use datafusion::arrow::array::{RecordBatch, UInt32Array};
use datafusion::arrow::compute::take_record_batch;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::row::{OwnedRow, RowConverter, Rows, SortField};
use datafusion::common::runtime::SpawnedTask;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode, TreeNodeRecursion};
use datafusion::common::{exec_datafusion_err, internal_err};
use datafusion::config::ConfigOptions;
use datafusion::error::Result;
use datafusion::execution::memory_pool::{
    MemoryConsumer, MemoryLimit, MemoryPool, MemoryReservation,
};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::{LexOrdering, PhysicalExpr};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::common::spawn_buffered;
use datafusion::physical_plan::metrics::{BaselineMetrics, ExecutionPlanMetricsSet, MetricsSet};
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use datafusion::physical_plan::sorts::streaming_merge::StreamingMergeBuilder;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, PlanProperties,
};
use futures::stream::{self, BoxStream};
use futures::{StreamExt, TryStreamExt};

/// With fewer rows than this the plain merge is as fast.
const MIN_PARALLEL_ROWS: usize = 256 * 1024;
/// How many rows of each sorted partition are looked at to pick the keys
/// that divide the ranges.
const SAMPLES_PER_RUN: usize = 512;
/// The least memory left free in the pool while sorted rows are read in.
const MIN_HEADROOM_BYTES: usize = 64 * 1024 * 1024;

/// Replaces the merges of sorted partitions that have no row limit with
/// [`ParallelMergeExec`].
#[derive(Debug)]
pub struct ParallelMerge;

impl PhysicalOptimizerRule for ParallelMerge {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        plan.transform_up(|node| {
            let merge: &dyn Any = node.as_ref();
            let replaceable = merge
                .downcast_ref::<SortPreservingMergeExec>()
                // With a limit only the first rows are wanted, which the
                // plain merge delivers without reading the rest.
                .filter(|merge| merge.fetch().is_none())
                .filter(|merge| merge.input().output_partitioning().partition_count() > 1)
                .filter(|merge| !merge.properties().boundedness.is_unbounded());
            Ok(match replaceable {
                Some(merge) => Transformed::yes(Arc::new(ParallelMergeExec::new(merge.clone()))),
                None => Transformed::no(node),
            })
        })
        .data()
    }

    fn name(&self) -> &str {
        "parallel_merge"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// Merges sorted partitions into one sorted stream, like the
/// [`SortPreservingMergeExec`] it wraps, but on every core when the input is
/// large and fits in memory.
#[derive(Debug, Clone)]
pub struct ParallelMergeExec {
    /// The plain merge of the same input, which this operator stands in for
    /// and falls back on.
    merge: Arc<SortPreservingMergeExec>,
    metrics: ExecutionPlanMetricsSet,
}

impl ParallelMergeExec {
    fn new(merge: SortPreservingMergeExec) -> Self {
        Self {
            merge: Arc::new(merge),
            metrics: ExecutionPlanMetricsSet::new(),
        }
    }
}

impl DisplayAs for ParallelMergeExec {
    fn fmt_as(&self, _format: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "ParallelMergeExec: [{}]", self.merge.expr())
    }
}

impl ExecutionPlan for ParallelMergeExec {
    fn name(&self) -> &'static str {
        "ParallelMergeExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        self.merge.properties()
    }

    fn input_distribution_requirements(
        &self,
    ) -> datafusion::physical_plan::InputDistributionRequirements {
        self.merge.input_distribution_requirements()
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        self.merge.benefits_from_input_partitioning()
    }

    fn required_input_ordering(
        &self,
    ) -> Vec<Option<datafusion::physical_expr::OrderingRequirements>> {
        self.merge.required_input_ordering()
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        self.merge.maintains_input_order()
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        self.merge.children()
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        self.merge.apply_expressions(f)
    }

    fn with_new_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let (Some(input), true) = (children.pop(), children.is_empty()) else {
            return internal_err!("ParallelMergeExec takes one input");
        };
        let merge = SortPreservingMergeExec::new(self.merge.expr().clone(), input);
        Ok(Arc::new(Self::new(merge)))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let input = self.merge.input();
        let partitions = input.output_partitioning().partition_count();
        // With one input there is nothing to merge, and with a memory pool
        // too small or too full to hold sorted rows this operator has
        // nothing to add: the plain merge runs exactly as it would have.
        let pool = &context.runtime_env().memory_pool;
        if partitions < 2 || !has_headroom(pool.as_ref()) {
            return self.merge.execute(partition, context);
        }
        if partition != 0 {
            return internal_err!("ParallelMergeExec has one output partition");
        }
        let runs = (0..partitions)
            .map(|partition| input.execute(partition, context.clone()))
            .collect::<Result<Vec<_>>>()?;
        let merger = Merger {
            schema: self.schema(),
            ordering: self.merge.expr().clone(),
            batch_size: context.session_config().batch_size(),
            ranges: context.session_config().target_partitions(),
            pool: context.runtime_env().memory_pool.clone(),
            baseline: BaselineMetrics::new(&self.metrics, partition),
        };
        let merged = stream::once(merger.run(runs)).try_flatten();
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.schema(),
            merged,
        )))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }
}

type Batches = BoxStream<'static, Result<RecordBatch>>;

/// One sorted partition, read into memory as far as memory allowed.
struct Run {
    batches: Vec<RecordBatch>,
    /// What was not read, when the memory pool ran out.
    rest: Option<SendableRecordBatchStream>,
    /// Accounts for `batches`.
    reservation: MemoryReservation,
}

struct Merger {
    schema: SchemaRef,
    ordering: LexOrdering,
    batch_size: usize,
    /// How many ranges to merge at once.
    ranges: usize,
    pool: Arc<dyn MemoryPool>,
    baseline: BaselineMetrics,
}

impl Merger {
    async fn run(self, inputs: Vec<SendableRecordBatchStream>) -> Result<Batches> {
        // Set by the first reader the pool turns down; the others stop too.
        let full = Arc::new(AtomicBool::new(false));
        let readers: Vec<_> = inputs
            .into_iter()
            .enumerate()
            .map(|(index, input)| {
                let reservation =
                    MemoryConsumer::new(format!("ParallelMergeExec[{index}]")).register(&self.pool);
                SpawnedTask::spawn(read(input, reservation, self.pool.clone(), full.clone()))
            })
            .collect();
        let mut runs = Vec::with_capacity(readers.len());
        for reader in readers {
            runs.push(joined(reader).await?);
        }

        let rows: usize = runs
            .iter()
            .flat_map(|run| &run.batches)
            .map(RecordBatch::num_rows)
            .sum();
        let cut_short = runs.iter().any(|run| run.rest.is_some());
        let baseline = self.baseline.clone();
        let merged = if cut_short || rows < MIN_PARALLEL_ROWS || self.ranges < 2 {
            self.merge_as_one(runs)?
        } else {
            self.merge_in_ranges(runs)?
        };
        Ok(merged
            .inspect_ok(move |batch| baseline.record_output(batch.num_rows()))
            .boxed())
    }

    /// The plain merge: one stream over what was read and what was not.
    fn merge_as_one(self, runs: Vec<Run>) -> Result<Batches> {
        let mut streams = Vec::with_capacity(runs.len());
        for run in runs {
            let reservation = run.reservation;
            // Each batch stops being accounted for here as the merge takes
            // it, which gives the room back while the merge needs it.
            let read = stream::iter(run.batches).map(move |batch| {
                reservation.shrink(batch.get_array_memory_size().min(reservation.size()));
                Ok(batch)
            });
            let all: Batches = match run.rest {
                // On a task of its own, as the plain merge runs its inputs,
                // so that the sorts feeding it keep running side by side.
                Some(rest) => read.chain(spawn_buffered(rest, 1)).boxed(),
                None => read.boxed(),
            };
            streams.push(self.stream_of(all));
        }
        Ok(self.merge(streams)?.boxed())
    }

    /// Divides the rows into key ranges and merges each on its own task.
    fn merge_in_ranges(self, runs: Vec<Run>) -> Result<Batches> {
        let keys = Keys::new(&self.schema, &self.ordering)?;
        let mut reservations = Vec::with_capacity(runs.len());
        let runs: Vec<Vec<RecordBatch>> = runs
            .into_iter()
            .map(|run| {
                reservations.push(run.reservation);
                run.batches
            })
            .collect();
        let splitters = keys.splitters(&runs, self.ranges)?;

        // For each range, the piece of each run that falls in it.
        let mut ranges: Vec<Vec<Vec<RecordBatch>>> = vec![Vec::new(); splitters.len() + 1];
        for run in runs {
            for (range, piece) in keys.cut(run, &splitters)?.into_iter().enumerate() {
                if !piece.is_empty() {
                    ranges[range].push(piece);
                }
            }
        }

        let merger = Arc::new(self);
        let tasks: Vec<_> = ranges
            .into_iter()
            .map(|pieces| {
                let merger = merger.clone();
                SpawnedTask::spawn(async move { merger.merge_range(pieces).await })
            })
            .collect();
        // Every task is already running; they are waited for in key order.
        Ok(stream::iter(tasks)
            .then(joined)
            .map(move |merged| {
                let _held = &reservations;
                match merged {
                    Ok(batches) => stream::iter(batches.into_iter().map(Ok)).left_stream(),
                    Err(error) => stream::iter([Err(error)]).right_stream(),
                }
            })
            .flatten()
            .boxed())
    }

    /// Merges the pieces of the runs that fall in one range. Each piece is
    /// let go of as it is consumed, so the rows are not held twice.
    async fn merge_range(&self, mut pieces: Vec<Vec<RecordBatch>>) -> Result<Vec<RecordBatch>> {
        if pieces.len() < 2 {
            return Ok(pieces.pop().unwrap_or_default());
        }
        let streams = pieces
            .into_iter()
            .map(|piece| self.stream_of(stream::iter(piece.into_iter().map(Ok)).boxed()))
            .collect();
        self.merge(streams)?.try_collect().await
    }

    fn stream_of(&self, batches: Batches) -> SendableRecordBatchStream {
        Box::pin(RecordBatchStreamAdapter::new(self.schema.clone(), batches))
    }

    fn merge(&self, streams: Vec<SendableRecordBatchStream>) -> Result<SendableRecordBatchStream> {
        StreamingMergeBuilder::new()
            .with_streams(streams)
            .with_schema(self.schema.clone())
            .with_expressions(&self.ordering)
            .with_metrics(BaselineMetrics::new(&ExecutionPlanMetricsSet::new(), 0))
            .with_batch_size(self.batch_size)
            .with_reservation(MemoryConsumer::new("ParallelMergeExec[merge]").register(&self.pool))
            .build()
    }
}

/// Whether the pool has room to spare beyond what is in use. Reading stops
/// well short of the limit: what is left has to cover the plain merge, and
/// the sorts feeding it, which this operator then falls back on.
fn has_headroom(pool: &dyn MemoryPool) -> bool {
    match pool.memory_limit() {
        MemoryLimit::Finite(limit) => {
            let headroom = (limit / 5).max(MIN_HEADROOM_BYTES);
            limit.saturating_sub(pool.reserved()) >= headroom
        }
        _ => true,
    }
}

/// Reads a sorted partition into memory, until it ends or the pool is short
/// of room.
async fn read(
    mut input: SendableRecordBatchStream,
    reservation: MemoryReservation,
    pool: Arc<dyn MemoryPool>,
    full: Arc<AtomicBool>,
) -> Result<Run> {
    let mut batches = Vec::new();
    loop {
        // Checked before anything is read, so that under a tight limit
        // nothing is held that the plain merge would not hold.
        if !has_headroom(pool.as_ref()) {
            full.store(true, Ordering::Relaxed);
        }
        if full.load(Ordering::Relaxed) {
            break;
        }
        let Some(batch) = input.next().await else {
            return Ok(Run {
                batches,
                rest: None,
                reservation,
            });
        };
        let batch = batch?;
        if batch.num_rows() == 0 {
            continue;
        }
        if reservation.try_grow(batch.get_array_memory_size()).is_err() {
            full.store(true, Ordering::Relaxed);
        }
        batches.push(batch);
    }
    Ok(Run {
        batches,
        rest: Some(input),
        reservation,
    })
}

/// The result of a task, with a panic in it turned into an error.
async fn joined<T: Send + 'static>(task: SpawnedTask<Result<T>>) -> Result<T> {
    task.join()
        .await
        .map_err(|error| exec_datafusion_err!("a merge task failed: {error}"))?
}

/// The sort keys of rows, in a form that compares the way the sort orders.
struct Keys {
    expressions: Vec<Arc<dyn PhysicalExpr>>,
    converter: RowConverter,
}

impl Keys {
    fn new(schema: &SchemaRef, ordering: &LexOrdering) -> Result<Self> {
        let mut expressions = Vec::new();
        let mut fields = Vec::new();
        for sort in ordering.iter() {
            fields.push(SortField::new_with_options(
                sort.expr.data_type(schema)?,
                sort.options,
            ));
            expressions.push(sort.expr.clone());
        }
        Ok(Self {
            expressions,
            converter: RowConverter::new(fields)?,
        })
    }

    fn of(&self, batch: &RecordBatch) -> Result<Rows> {
        let mut columns = Vec::with_capacity(self.expressions.len());
        for expression in &self.expressions {
            columns.push(expression.evaluate(batch)?.into_array(batch.num_rows())?);
        }
        Ok(self.converter.convert_columns(&columns)?)
    }

    /// Keys that divide the rows of `runs` into at most `ranges` ranges of
    /// about equal size, found by looking at evenly spaced rows.
    fn splitters(&self, runs: &[Vec<RecordBatch>], ranges: usize) -> Result<Vec<OwnedRow>> {
        let mut samples = Vec::new();
        for run in runs {
            let rows: usize = run.iter().map(RecordBatch::num_rows).sum();
            let stride = (rows / SAMPLES_PER_RUN).max(1);
            // The position in the run of the next row to look at.
            let mut next = stride / 2;
            let mut start = 0;
            for batch in run {
                let end = start + batch.num_rows();
                let mut picked = Vec::new();
                while next < end {
                    picked.push((next - start) as u32);
                    next += stride;
                }
                if !picked.is_empty() {
                    let picked = take_record_batch(batch, &UInt32Array::from(picked))?;
                    let keys = self.of(&picked)?;
                    samples.extend(keys.iter().map(|key| key.owned()));
                }
                start = end;
            }
        }
        samples.sort_unstable();
        let mut splitters: Vec<OwnedRow> = (1..ranges)
            .filter_map(|range| samples.get(range * samples.len() / ranges).cloned())
            .collect();
        splitters.dedup();
        Ok(splitters)
    }

    /// Cuts a sorted run at each splitter: piece `i` holds the rows whose
    /// key is above splitter `i - 1` and not above splitter `i`. Rows with
    /// equal keys therefore stay in one piece.
    fn cut(&self, run: Vec<RecordBatch>, splitters: &[OwnedRow]) -> Result<Vec<Vec<RecordBatch>>> {
        // The key of the last row of each batch finds the batch to cut in.
        let mut last_keys = Vec::with_capacity(run.len());
        for batch in &run {
            let last = batch.slice(batch.num_rows() - 1, 1);
            last_keys.push(self.of(&last)?.row(0).owned());
        }

        let mut pieces = Vec::with_capacity(splitters.len() + 1);
        // Where the piece being cut starts: a batch and a row in it.
        let mut start = (0, 0);
        let ends = splitters.iter().map(Some).chain([None]);
        for splitter in ends {
            let end = match splitter {
                None => (run.len(), 0),
                Some(splitter) => {
                    let batch = last_keys.partition_point(|last| last <= splitter);
                    match run.get(batch) {
                        None => (run.len(), 0),
                        Some(found) => {
                            let keys = self.of(found)?;
                            let (mut low, mut high) = (0, keys.num_rows());
                            while low < high {
                                let middle = low + (high - low) / 2;
                                if keys.row(middle) <= splitter.row() {
                                    low = middle + 1;
                                } else {
                                    high = middle;
                                }
                            }
                            (batch, low)
                        }
                    }
                }
            };
            // Splitters ascend, so the cuts do; this guards the arithmetic.
            let end = end.max(start);
            pieces.push(between(&run, start, end));
            start = end;
        }
        Ok(pieces)
    }
}

/// The rows of `run` from position `start` up to position `end`, each a
/// batch index and a row in that batch.
fn between(run: &[RecordBatch], start: (usize, usize), end: (usize, usize)) -> Vec<RecordBatch> {
    let mut piece = Vec::new();
    for index in start.0..=end.0.min(run.len().saturating_sub(1)) {
        let Some(batch) = run.get(index) else {
            break;
        };
        let from = if index == start.0 { start.1 } else { 0 };
        let to = if index == end.0 {
            end.1
        } else {
            batch.num_rows()
        };
        if from == 0 && to == batch.num_rows() {
            piece.push(batch.clone());
        } else if from < to {
            piece.push(batch.slice(from, to - from));
        }
    }
    piece
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::{Int64Array, StringArray};
    use datafusion::arrow::compute::SortOptions;
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::physical_expr::PhysicalSortExpr;
    use datafusion::physical_expr::expressions::col;

    use super::*;

    fn schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("n", DataType::Int64, true),
            Field::new("tag", DataType::Utf8, false),
        ]))
    }

    fn batch(values: &[Option<i64>]) -> RecordBatch {
        let tags: Vec<String> = values.iter().map(|value| format!("{value:?}")).collect();
        RecordBatch::try_new(
            schema(),
            vec![
                Arc::new(Int64Array::from(values.to_vec())),
                Arc::new(StringArray::from(tags)),
            ],
        )
        .unwrap()
    }

    fn keys(descending: bool) -> Keys {
        let options = SortOptions {
            descending,
            nulls_first: false,
        };
        let sort = PhysicalSortExpr::new(col("n", &schema()).unwrap(), options);
        Keys::new(&schema(), &LexOrdering::new(vec![sort]).unwrap()).unwrap()
    }

    fn values(piece: &[RecordBatch]) -> Vec<Option<i64>> {
        piece
            .iter()
            .flat_map(|batch| {
                let column = batch.column(0).as_any().downcast_ref::<Int64Array>();
                column.unwrap().iter().collect::<Vec<_>>()
            })
            .collect()
    }

    /// The key of a single value.
    fn key(keys: &Keys, value: Option<i64>) -> OwnedRow {
        keys.of(&batch(&[value])).unwrap().row(0).owned()
    }

    #[test]
    fn a_run_is_cut_between_keys_and_equal_keys_stay_together() {
        let keys = keys(false);
        let run = vec![
            batch(&[Some(1), Some(2), Some(2)]),
            batch(&[Some(2), Some(5), Some(7)]),
            batch(&[Some(7), Some(9), None]),
        ];
        let splitters = [
            key(&keys, Some(0)),
            key(&keys, Some(2)),
            key(&keys, Some(7)),
        ];
        let pieces = keys.cut(run, &splitters).unwrap();
        let pieces: Vec<_> = pieces.iter().map(|piece| values(piece)).collect();
        assert_eq!(
            pieces,
            [
                vec![],
                vec![Some(1), Some(2), Some(2), Some(2)],
                vec![Some(5), Some(7), Some(7)],
                vec![Some(9), None],
            ]
        );
    }

    #[test]
    fn cuts_follow_the_sort_direction() {
        let keys = keys(true);
        let run = vec![batch(&[Some(9), Some(7), Some(7)]), batch(&[Some(3), None])];
        let pieces = keys
            .cut(run, &[key(&keys, Some(7)), key(&keys, Some(3))])
            .unwrap();
        let pieces: Vec<_> = pieces.iter().map(|piece| values(piece)).collect();
        assert_eq!(
            pieces,
            [vec![Some(9), Some(7), Some(7)], vec![Some(3)], vec![None]]
        );
    }

    #[test]
    fn splitters_divide_the_rows_evenly() {
        let keys = keys(false);
        // Two runs of 10,000 rows each, interleaved values.
        let run = |offset: i64| -> Vec<RecordBatch> {
            (0..10)
                .map(|chunk| {
                    let values: Vec<Option<i64>> = (0..1000)
                        .map(|row| Some((chunk * 1000 + row) * 2 + offset))
                        .collect();
                    batch(&values)
                })
                .collect()
        };
        let runs = vec![run(0), run(1)];
        let splitters = keys.splitters(&runs, 4).unwrap();
        assert_eq!(splitters.len(), 3);

        let mut sizes = vec![0; 4];
        for run in runs {
            for (range, piece) in keys.cut(run, &splitters).unwrap().iter().enumerate() {
                sizes[range] += values(piece).len();
            }
        }
        assert_eq!(sizes.iter().sum::<usize>(), 20_000);
        for size in sizes {
            assert!((4_000..=6_000).contains(&size), "uneven range: {size}");
        }
    }

    #[test]
    fn identical_keys_make_one_range() {
        let keys = keys(false);
        let runs = vec![vec![batch(&[Some(4); 100])], vec![batch(&[Some(4); 100])]];
        let splitters = keys.splitters(&runs, 8).unwrap();
        assert_eq!(splitters.len(), 1);
        let pieces = keys.cut(runs[0].clone(), &splitters).unwrap();
        assert_eq!(values(&pieces[0]).len(), 100);
        assert!(pieces[1].is_empty());
    }
}
