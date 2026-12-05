//! `GROUP BY` one integer key with counts, sums, minimums and maximums, in
//! one pass over the input.
//!
//! DataFusion aggregates in two stages joined by a hash repartition: each
//! partition first groups its own rows, then every group's partial state is
//! sent to the partition that owns its key and merged there. With many
//! groups, as when grouping sales by customer, the first stage merges few
//! rows and gives up, so every row crosses the repartition and is grouped
//! by DataFusion's general-purpose group table, which keeps keys apart from
//! the hash table and each aggregate's state apart from both: several cache
//! misses for every row once the groups outgrow the caches.
//!
//! This operator puts a group's key and the state of all its aggregates in
//! one row of 64-bit words, held in the slot of an open-addressing table, so
//! that finding a group and updating it touch one or two cache lines, which
//! it prefetches a few rows ahead:
//!
//! - Each input partition is read on its own task, which finds the row of
//!   each input row's group in a table of its own, then adds a batch's values
//!   to those rows one aggregate at a time.
//! - When that table holds more groups than fit in the cache, the task hands
//!   them on to the shards, tables shared by all tasks that each hold the
//!   keys of one range of hashes: it sorts them into a buffer per shard, and
//!   merges a full buffer into its shard under the shard's lock. Where the
//!   statistics show few groups, the task's table holds them all instead.
//! - If the task's table held about as many groups as it had read rows, so
//!   that gathering them locally saves nothing, the task stops: from then on
//!   each row goes to its shard's buffer directly, as a group of one.
//! - When every partition is read, each output partition emits the groups of
//!   its share of the shards.
//!
//! The tables are held in memory, drawn from the memory pool, and a query
//! whose groups do not fit fails rather than spills; the planner uses this
//! operator only where the input's statistics bound the number of groups,
//! by the range of the key or the count of rows, to a number that fits
//! comfortably. Nor does it where there may be a group for every few rows
//! and too many groups to stay in the cache: then few rows find their group
//! made, and DataFusion's states in columns move less memory than rows of a
//! table at most half full.
//!
//! A shard's table grows to any number of slots, not only powers of two,
//! and once it has made enough groups to judge their rate, it grows at once
//! to the size the rest of the input would need at that rate.

use std::fmt;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, Decimal128Array, Float64Array, Int64Array, RecordBatch,
};
use datafusion::arrow::buffer::{BooleanBuffer, NullBuffer, ScalarBuffer};
use datafusion::arrow::datatypes::{
    DataType, Decimal128Type, Float64Type, Int64Type, SchemaRef, UInt64Type,
};
use datafusion::common::runtime::SpawnedTask;
use datafusion::common::stats::Precision;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode, TreeNodeRecursion};
use datafusion::common::{DataFusionError, Result, exec_datafusion_err, internal_err};
use datafusion::config::ConfigOptions;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryReservation};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::ColumnarValue;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::{EquivalenceProperties, PhysicalExpr};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode, GroupClusteringMode};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::metrics::{BaselineMetrics, ExecutionPlanMetricsSet, MetricsSet};
use datafusion::physical_plan::statistics::{StatisticsArgs, StatisticsContext};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, Partitioning,
    PlanProperties,
};
use futures::{StreamExt, TryStreamExt, stream};
use tokio::sync::OnceCell;

use super::keys;

/// Puts [`IntegerGroupByExec`] in place of the two-stage aggregates it can
/// take. It runs before DataFusion decides where repartitions go, so the
/// operator's own output is repartitioned where a parent needs that.
#[derive(Debug)]
pub struct IntegerGroupBy {
    /// Bytes the groups of one aggregate may take, judged by the most groups
    /// the input's statistics allow.
    pub memory_budget: usize,
}

impl PhysicalOptimizerRule for IntegerGroupBy {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        plan.transform_up(|node| {
            Ok(match self.replacement(&node)? {
                Some(plan) => Transformed::yes(plan),
                None => Transformed::no(node),
            })
        })
        .data()
    }

    fn name(&self) -> &str {
        "integer_group_by"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

impl IntegerGroupBy {
    /// The plan to run `node` as, when it is the final stage of an aggregate
    /// this operator takes, directly over its partial stage.
    fn replacement(&self, node: &Arc<dyn ExecutionPlan>) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        let Some(last) = node.downcast_ref::<AggregateExec>() else {
            return Ok(None);
        };
        if !matches!(
            last.mode(),
            AggregateMode::Final | AggregateMode::FinalPartitioned
        ) || last.limit_options().is_some()
        {
            return Ok(None);
        }
        let Some(first) = last.input().downcast_ref::<AggregateExec>() else {
            return Ok(None);
        };
        let group_by = first.group_expr();
        if *first.mode() != AggregateMode::Partial
            || !matches!(first.group_clustering_mode(), GroupClusteringMode::None)
            || !group_by.is_single()
            || group_by.expr().len() != 1
        {
            return Ok(None);
        }
        let input = first.input();
        let key = Arc::clone(&group_by.expr()[0].0);
        if !keys::supported(&key.data_type(&input.schema())?) {
            return Ok(None);
        }
        let Some(mut layout) = Layout::of(first, &last.schema())? else {
            return Ok(None);
        };
        let statistics =
            StatisticsContext::new().compute(input.as_ref(), &StatisticsArgs::new())?;
        // The most groups there can be: no more than the key has values, as
        // its bounds show even when a filter has dropped rows, nor than an
        // exact count of rows.
        let values = key
            .downcast_ref::<Column>()
            .and_then(|column| statistics.column_statistics.get(column.index()))
            .and_then(|column| {
                let (min, max) = (column.min_value.get_value()?, column.max_value.get_value()?);
                max.distance(min)?.checked_add(1)
            });
        let rows = match statistics.num_rows {
            Precision::Exact(rows) => Some(rows),
            _ => None,
        };
        let Some(groups) = [values, rows].into_iter().flatten().min() else {
            return Ok(None);
        };
        if !few_enough(groups, statistics.num_rows.get_value().copied()) {
            return Ok(None);
        }
        // A table is at most half full, and holds its old rows while it grows.
        let fits = groups
            .checked_mul(layout.width * 8 * 3)
            .is_some_and(|bytes| bytes <= self.memory_budget);
        if !fits {
            return Ok(None);
        }
        // With few enough groups, each reader gathers all it meets in a
        // table of its own, as DataFusion's partial stage would.
        if groups <= MAX_LOCAL_GROUPS {
            layout.local_groups = MAX_LOCAL_GROUPS;
        }
        layout.groups = groups;
        layout.rows = rows.unwrap_or(groups);
        Ok(Some(Arc::new(IntegerGroupByExec::try_new(
            Arc::clone(input),
            key,
            layout,
            last.schema(),
        )?)))
    }
}

/// Groups past which the operator is used only where rows outnumber them
/// well: past the cache, a group per row merges little, and DataFusion's
/// states in columns move less memory than rows of a table half empty.
const CACHED_GROUPS: usize = if cfg!(test) { 1 << 20 } else { 1 << 18 };

/// Whether there may be few enough groups for the operator to beat
/// DataFusion's: few enough to stay in the cache, or a quarter of the rows
/// or less, so that most rows find their group made.
fn few_enough(groups: usize, rows: Option<usize>) -> bool {
    groups <= CACHED_GROUPS || rows.is_none_or(|rows| groups.saturating_mul(4) <= rows)
}

/// How an aggregate keeps its state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    /// Rows, or non-NULL values.
    Count,
    /// Int64 or UInt64 values, added with wrapping as DataFusion does.
    SumInteger,
    SumFloat,
    /// Decimal128 values, added with wrapping as DataFusion does.
    SumDecimal,
    /// The least of values read as signed words.
    Min,
    Max,
    MinDecimal,
    MaxDecimal,
}

impl Kind {
    /// Words of a group's row the state takes.
    fn words(self) -> usize {
        match self {
            Kind::SumDecimal | Kind::MinDecimal | Kind::MaxDecimal => 2,
            _ => 1,
        }
    }
}

#[derive(Debug, Clone)]
struct Aggregate {
    kind: Kind,
    /// What is counted, summed or compared; none for a count of rows.
    arg: Option<Arc<dyn PhysicalExpr>>,
    /// The first word of its state in a group's row.
    at: usize,
    /// The word that counts the non-NULL values the group has had, when the
    /// argument can be NULL; a group has none until it has one.
    seen: Option<usize>,
    output: DataType,
}

/// The aggregates of a group's row, which starts with the key.
#[derive(Debug, Clone)]
struct Layout {
    aggregates: Vec<Aggregate>,
    /// Words in a row.
    width: usize,
    /// The row of a group that has had no rows: an unused key, then the
    /// state each aggregate starts from.
    identity: Vec<u64>,
    /// How to merge two rows of the same group, word by word.
    merges: Vec<(Merge, usize)>,
    /// Groups a reader gathers in its own table before it hands them on to
    /// the shards.
    local_groups: usize,
    /// The most groups the statistics allow, and the rows of the input,
    /// which bound how far a shard grows at once.
    groups: usize,
    rows: usize,
}

/// How a word, or a pair of words, of two rows of the same group merges.
#[derive(Debug, Clone, Copy)]
enum Merge {
    Add,
    AddFloat,
    AddDecimal,
    Min,
    Max,
    MinDecimal,
    MaxDecimal,
}

impl Layout {
    /// The layout for the aggregates of `first`, the partial stage of an
    /// aggregate whose output is `schema`, when this operator can keep them
    /// all.
    fn of(first: &AggregateExec, schema: &SchemaRef) -> Result<Option<Self>> {
        let input = first.input().schema();
        if schema.fields().len() != 1 + first.aggr_expr().len()
            || first.filter_expr().iter().any(Option::is_some)
        {
            return Ok(None);
        }
        let mut aggregates = Vec::new();
        let mut width = 1;
        for (aggregate, field) in first.aggr_expr().iter().zip(&schema.fields()[1..]) {
            if aggregate.is_distinct() || !aggregate.order_bys().is_empty() {
                return Ok(None);
            }
            let mut args = aggregate.expressions();
            let arg = args.pop();
            if !args.is_empty() {
                return Ok(None);
            }
            let output = field.data_type().clone();
            let arg_type = match &arg {
                Some(arg) => Some(arg.data_type(&input)?),
                None => None,
            };
            let kind = match (aggregate.fun().name(), arg_type.as_ref(), &output) {
                ("count", _, DataType::Int64) => Kind::Count,
                ("sum", Some(DataType::Int64), DataType::Int64)
                | ("sum", Some(DataType::UInt64), DataType::UInt64) => Kind::SumInteger,
                ("sum", Some(DataType::Float64), DataType::Float64) => Kind::SumFloat,
                ("sum", Some(DataType::Decimal128(..)), DataType::Decimal128(..)) => {
                    Kind::SumDecimal
                }
                ("min" | "max", Some(DataType::Decimal128(..)), _)
                    if arg_type.as_ref() == Some(&output) =>
                {
                    if aggregate.fun().name() == "min" {
                        Kind::MinDecimal
                    } else {
                        Kind::MaxDecimal
                    }
                }
                // Unsigned 64-bit values do not compare as signed words.
                ("min" | "max", Some(data_type), _)
                    if keys::supported(data_type)
                        && *data_type != DataType::UInt64
                        && *data_type == output =>
                {
                    if aggregate.fun().name() == "min" {
                        Kind::Min
                    } else {
                        Kind::Max
                    }
                }
                _ => return Ok(None),
            };
            if kind != Kind::Count && arg.is_none() {
                return Ok(None);
            }
            let at = width;
            width += kind.words();
            let seen = match &arg {
                Some(arg) if kind != Kind::Count && arg.nullable(&input)? => {
                    width += 1;
                    Some(width - 1)
                }
                _ => None,
            };
            aggregates.push(Aggregate {
                kind,
                arg,
                at,
                seen,
                output,
            });
        }
        let mut identity = vec![0; width];
        identity[0] = EMPTY;
        for aggregate in &aggregates {
            let at = aggregate.at;
            match aggregate.kind {
                Kind::Min => identity[at] = i64::MAX as u64,
                Kind::Max => identity[at] = i64::MIN as u64,
                Kind::MinDecimal => set_decimal(&mut identity, at, i128::MAX),
                Kind::MaxDecimal => set_decimal(&mut identity, at, i128::MIN),
                Kind::Count | Kind::SumInteger | Kind::SumFloat | Kind::SumDecimal => {}
            }
        }
        let mut merges = Vec::new();
        for aggregate in &aggregates {
            let merge = match aggregate.kind {
                Kind::Count | Kind::SumInteger => Merge::Add,
                Kind::SumFloat => Merge::AddFloat,
                Kind::SumDecimal => Merge::AddDecimal,
                Kind::Min => Merge::Min,
                Kind::Max => Merge::Max,
                Kind::MinDecimal => Merge::MinDecimal,
                Kind::MaxDecimal => Merge::MaxDecimal,
            };
            merges.push((merge, aggregate.at));
            if let Some(seen) = aggregate.seen {
                merges.push((Merge::Add, seen));
            }
        }
        Ok(Some(Self {
            aggregates,
            width,
            identity,
            merges,
            local_groups: LOCAL_GROUPS,
            groups: 0,
            rows: 0,
        }))
    }
}

/// Groups every partition of `input` by `key` and aggregates each group,
/// into the output of the aggregate it replaced: the key, then one column
/// per aggregate.
#[derive(Debug)]
pub struct IntegerGroupByExec {
    input: Arc<dyn ExecutionPlan>,
    key: Arc<dyn PhysicalExpr>,
    layout: Layout,
    schema: SchemaRef,
    properties: Arc<PlanProperties>,
    /// Grouped once, by the first output partition to be read.
    groups: Arc<OnceCell<Arc<Groups>>>,
    metrics: ExecutionPlanMetricsSet,
}

impl IntegerGroupByExec {
    fn try_new(
        input: Arc<dyn ExecutionPlan>,
        key: Arc<dyn PhysicalExpr>,
        layout: Layout,
        schema: SchemaRef,
    ) -> Result<Self> {
        if schema.fields().len() != 1 + layout.aggregates.len() {
            return internal_err!("IntegerGroupByExec's schema does not fit its aggregates");
        }
        let partitions = input.output_partitioning().partition_count().max(1);
        let properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(Arc::clone(&schema)),
            Partitioning::UnknownPartitioning(partitions),
            EmissionType::Final,
            Boundedness::Bounded,
        ));
        Ok(Self {
            input,
            key,
            layout,
            schema,
            properties,
            groups: Arc::new(OnceCell::new()),
            metrics: ExecutionPlanMetricsSet::new(),
        })
    }
}

impl DisplayAs for IntegerGroupByExec {
    fn fmt_as(&self, _format: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let aggregates = self.schema.fields()[1..]
            .iter()
            .map(|field| field.name().as_str())
            .collect::<Vec<_>>()
            .join(", ");
        write!(
            f,
            "IntegerGroupByExec: gby=[{}], aggr=[{aggregates}]",
            self.key
        )
    }
}

impl ExecutionPlan for IntegerGroupByExec {
    fn name(&self) -> &'static str {
        "IntegerGroupByExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        let args = self
            .layout
            .aggregates
            .iter()
            .filter_map(|aggregate| aggregate.arg.as_ref());
        for expr in std::iter::once(&self.key).chain(args) {
            if f(expr)? == TreeNodeRecursion::Stop {
                return Ok(TreeNodeRecursion::Stop);
            }
        }
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let (Some(input), true) = (children.pop(), children.is_empty()) else {
            return internal_err!("IntegerGroupByExec takes one input");
        };
        Ok(Arc::new(Self::try_new(
            input,
            Arc::clone(&self.key),
            self.layout.clone(),
            Arc::clone(&self.schema),
        )?))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let outputs = self.properties.partitioning.partition_count();
        if partition >= outputs {
            return internal_err!("IntegerGroupByExec has no partition {partition}");
        }
        let grouper = Grouper {
            input: Arc::clone(&self.input),
            key: Arc::clone(&self.key),
            layout: Arc::new(self.layout.clone()),
            context: Arc::clone(&context),
            baseline: BaselineMetrics::new(&self.metrics, partition),
        };
        let cell = Arc::clone(&self.groups);
        let schema = Arc::clone(&self.schema);
        let batch_size = context.session_config().batch_size().max(1);
        let output = stream::once(async move {
            let groups = cell.get_or_try_init(|| grouper.clone().run()).await?;
            let _timer = grouper.baseline.elapsed_compute().timer();
            let mut batches = Vec::new();
            for shard in groups.shards.iter().skip(partition).step_by(outputs) {
                let mut shard = shard.lock().map_err(poisoned)?;
                let table = std::mem::replace(&mut shard.table, Table::new(&grouper.layout, 0));
                let null_row = if partition == 0 {
                    groups.null_row.lock().map_err(poisoned)?.take()
                } else {
                    None
                };
                let batch = emit(&table, null_row.as_deref(), &grouper.layout, &schema)?;
                drop(table);
                shard.reservation.free();
                let mut offset = 0;
                while offset < batch.num_rows() {
                    let length = batch_size.min(batch.num_rows() - offset);
                    batches.push(Ok(batch.slice(offset, length)));
                    offset += length;
                }
            }
            grouper
                .baseline
                .record_output(batches.iter().flatten().map(RecordBatch::num_rows).sum());
            Ok::<_, DataFusionError>(stream::iter(batches))
        })
        .try_flatten();
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&self.schema),
            output,
        )))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }
}

/// The groups of every partition, by shard.
#[derive(Debug)]
struct Groups {
    shards: Vec<Mutex<Shard>>,
    /// The group of the NULL key.
    null_row: Mutex<Option<Vec<u64>>>,
    /// Rows of the input read so far, by every reader.
    read: AtomicUsize,
}

#[derive(Debug)]
struct Shard {
    table: Table,
    reservation: MemoryReservation,
}

/// Groups a reader gathers in its own table before it hands them on to the
/// shards, unless the statistics show there are few: few enough that the
/// table stays in the cache.
const LOCAL_GROUPS: usize = if cfg!(test) { 64 } else { 1 << 14 };

/// Groups a reader may gather in its own table where the statistics show
/// there are no more: then gathering them merges every row locally that can
/// be, as DataFusion's partial stage would.
const MAX_LOCAL_GROUPS: usize = if cfg!(test) { 256 } else { 1 << 18 };

/// Rows a reader collects for a shard before it takes the shard's lock.
const FLUSH_ROWS: usize = 2048;

/// Shards per partition of the input, so that readers seldom wait for the
/// same lock.
const SHARDS_PER_PARTITION: usize = 4;

#[derive(Clone)]
struct Grouper {
    input: Arc<dyn ExecutionPlan>,
    key: Arc<dyn PhysicalExpr>,
    layout: Arc<Layout>,
    context: Arc<TaskContext>,
    baseline: BaselineMetrics,
}

impl Grouper {
    /// Reads every partition of the input, each on its own task.
    async fn run(self) -> Result<Arc<Groups>> {
        let partitions = self.input.output_partitioning().partition_count();
        let shard_count = (partitions * SHARDS_PER_PARTITION)
            .max(1)
            .next_power_of_two();
        let bits = shard_count.trailing_zeros();
        let pool = &self.context.runtime_env().memory_pool;
        let groups = Arc::new(Groups {
            shards: (0..shard_count)
                .map(|index| {
                    Mutex::new(Shard {
                        table: Table::new(&self.layout, bits),
                        reservation: MemoryConsumer::new(format!("IntegerGroupByExec[{index}]"))
                            .register(pool),
                    })
                })
                .collect(),
            null_row: Mutex::new(None),
            read: AtomicUsize::new(0),
        });
        let readers = (0..partitions)
            .map(|partition| {
                let input = self.input.execute(partition, Arc::clone(&self.context))?;
                let grouper = self.clone();
                let groups = Arc::clone(&groups);
                Ok(SpawnedTask::spawn(async move {
                    grouper.read(input, &groups, bits).await
                }))
            })
            .collect::<Result<Vec<_>>>()?;
        for reader in readers {
            reader
                .join()
                .await
                .map_err(|error| exec_datafusion_err!("a group-by task failed: {error}"))??;
        }
        Ok(groups)
    }

    /// Reads one input partition into the shared shards.
    async fn read(
        &self,
        mut input: SendableRecordBatchStream,
        groups: &Groups,
        bits: u32,
    ) -> Result<()> {
        let layout = &*self.layout;
        let width = layout.width;
        let mut local = Table::new(layout, 0);
        let mut buffers: Vec<Vec<u64>> = (0..groups.shards.len()).map(|_| Vec::new()).collect();
        let mut keys = Vec::new();
        let mut found = Vec::new();
        let mut units = Vec::new();
        // Whether gathering groups locally merges too few rows to pay, so
        // that each row goes to its shard as a group of its own.
        let mut direct = false;
        let mut rows_gathered = 0;
        let reservation = MemoryConsumer::new("IntegerGroupByExec reader")
            .register(&self.context.runtime_env().memory_pool);
        while let Some(batch) = input.next().await {
            let batch = batch?;
            let _timer = self.baseline.elapsed_compute().timer();
            let count = batch.num_rows();
            groups.read.fetch_add(count, Ordering::Relaxed);
            let key = self.key.evaluate(&batch)?.into_array(count)?;
            if direct {
                units.clear();
                for _ in 0..count {
                    units.extend_from_slice(&layout.identity);
                }
                keys::for_each_key(&key, |row, key| units[row * width] = key)?;
                found.clear();
                found.extend(0..count);
                for aggregate in &layout.aggregates {
                    update(aggregate, &batch, &mut units, width, &found)?;
                }
                let nulls = key.nulls().filter(|nulls| nulls.null_count() > 0);
                for (row, unit) in units.chunks_exact(width).enumerate() {
                    if nulls.is_some_and(|nulls| nulls.is_null(row)) {
                        local.merge_null(&layout.merges, unit);
                    } else {
                        push_row(&mut buffers[shard_of(unit[0], bits)], unit);
                    }
                }
            } else {
                local.reserve(count, 0);
                local.locate_all(&key, &mut keys, &mut found)?;
                for aggregate in &layout.aggregates {
                    update(aggregate, &batch, &mut local.rows, width, &found)?;
                }
                rows_gathered += count;
                if local.len() > layout.local_groups {
                    direct = local.len() * 2 > rows_gathered;
                    rows_gathered = 0;
                    local.drain(|row| push_row(&mut buffers[shard_of(row[0], bits)], row));
                }
            }
            let flush_rows = FLUSH_ROWS * width;
            for (buffer, shard) in buffers.iter_mut().zip(&groups.shards) {
                if buffer.len() >= flush_rows {
                    // A shard another reader holds is left for later, until
                    // its buffer is well past full.
                    let held = if buffer.len() >= 4 * flush_rows {
                        Some(shard.lock().map_err(poisoned)?)
                    } else {
                        match shard.try_lock() {
                            Ok(held) => Some(held),
                            Err(std::sync::TryLockError::WouldBlock) => None,
                            Err(std::sync::TryLockError::Poisoned(_)) => {
                                return Err(exec_datafusion_err!(
                                    "an IntegerGroupByExec reader panicked"
                                ));
                            }
                        }
                    };
                    if let Some(mut held) = held {
                        flush(buffer, &mut held, layout, &groups.read)?;
                    }
                }
            }
            let held = local.bytes()
                + (keys.capacity() + found.capacity() + units.capacity()) * 8
                + buffers
                    .iter()
                    .map(|buffer| buffer.capacity() * 8)
                    .sum::<usize>();
            reservation.try_resize(held)?;
        }
        let _timer = self.baseline.elapsed_compute().timer();
        local.drain(|row| push_row(&mut buffers[shard_of(row[0], bits)], row));
        for (buffer, shard) in buffers.iter_mut().zip(&groups.shards) {
            flush(
                buffer,
                &mut *shard.lock().map_err(poisoned)?,
                layout,
                &groups.read,
            )?;
        }
        if let Some(from) = local.null_row() {
            let mut held = groups.null_row.lock().map_err(poisoned)?;
            match &mut *held {
                Some(into) => merge(&layout.merges, into, from),
                None => *held = Some(from.to_vec()),
            }
        }
        Ok(())
    }
}

/// Appends a row to a buffer: a few words, which a call to copy them would
/// take longer to make than copying them one by one.
#[inline(always)]
fn push_row(buffer: &mut Vec<u64>, row: &[u64]) {
    for word in row {
        buffer.push(*word);
    }
}

fn poisoned<T>(_: std::sync::PoisonError<T>) -> DataFusionError {
    exec_datafusion_err!("an IntegerGroupByExec reader panicked")
}

/// Merges a reader's groups into those of their shard.
fn flush(
    buffer: &mut Vec<u64>,
    shard: &mut Shard,
    layout: &Layout,
    read: &AtomicUsize,
) -> Result<()> {
    if buffer.is_empty() {
        return Ok(());
    }
    let width = layout.width;
    let rows = buffer.len() / width;
    let Shard { table, reservation } = shard;
    table.reserve(rows, expected(table, read.load(Ordering::Relaxed), layout));
    // One pass: a group's row is merged while its cache line is at hand.
    for (row, from) in buffer.chunks_exact(width).enumerate() {
        if let Some(ahead) = buffer.get((row + keys::PREFETCH_AHEAD) * width) {
            table.prefetch(*ahead);
        }
        let group = table.locate(from[0]) * width;
        merge(&layout.merges, &mut table.rows[group..group + width], from);
    }
    buffer.clear();
    if table.bytes() > reservation.size() {
        reservation.try_resize(table.bytes())?;
    }
    Ok(())
}

/// Groups a shard has before it judges from them how many it will have.
const SAMPLE_GROUPS: usize = if cfg!(test) { 64 } else { 1 << 16 };

/// The groups a shard's table will hold once the input is read, if groups
/// keep coming at the rate they have for the `read` rows so far: so that a
/// table with many grows once or twice rather than doubling again and again.
/// No more than the statistics allow. Rows readers still hold make the rate
/// look lower than it is, which costs only a later growth.
fn expected(table: &Table, read: usize, layout: &Layout) -> usize {
    let groups = table.used.len();
    let share = |total: usize| total.checked_shr(table.skip).unwrap_or(0);
    if groups < SAMPLE_GROUPS || share(read) == 0 {
        return 0;
    }
    let rate = (groups as f64 / share(read) as f64).min(1.0);
    // Hashes spread groups unevenly over shards, by a little.
    let most = share(layout.groups).saturating_add(share(layout.groups) / 16);
    ((share(layout.rows) as f64 * rate) as usize).min(most)
}

/// Adds each row of `batch` to the aggregate's state in the row of its
/// group, `found[row]` of `rows`.
fn update(
    aggregate: &Aggregate,
    batch: &RecordBatch,
    rows: &mut [u64],
    width: usize,
    found: &[usize],
) -> Result<()> {
    let at = aggregate.at;
    let count = batch.num_rows();
    let array = match &aggregate.arg {
        None => None,
        Some(arg) => match arg.evaluate(batch)? {
            ColumnarValue::Scalar(scalar) if aggregate.kind == Kind::Count => {
                if scalar.is_null() {
                    return Ok(());
                }
                None
            }
            value => Some(value.into_array(count)?),
        },
    };
    let Some(array) = array else {
        // A count of rows.
        for group in found {
            rows[group * width + at] += 1;
        }
        return Ok(());
    };
    let nulls = array.logical_nulls().filter(|nulls| nulls.null_count() > 0);
    if aggregate.seen.is_none() && aggregate.kind != Kind::Count && nulls.is_some() {
        return internal_err!("a NULL argument to an aggregate declared not to have any");
    }
    let valid = |row: usize| nulls.as_ref().is_none_or(|nulls| nulls.is_valid(row));
    // A count's own word, or the word that counts an aggregate's values.
    let counted = if aggregate.kind == Kind::Count {
        Some(at)
    } else {
        aggregate.seen
    };
    if let Some(word) = counted {
        match &nulls {
            None => {
                for group in found {
                    rows[group * width + word] += 1;
                }
            }
            Some(_) => {
                for (row, group) in found.iter().enumerate() {
                    rows[group * width + word] += u64::from(valid(row));
                }
            }
        }
    }
    // Values under NULLs are skipped.
    macro_rules! each {
        ($values:expr, |$slot:ident, $value:ident| $body:expr) => {{
            let values = $values;
            match &nulls {
                None => {
                    for (group, $value) in found.iter().zip(values.iter()) {
                        let $slot = group * width + at;
                        $body
                    }
                }
                Some(_) => {
                    for (row, (group, $value)) in found.iter().zip(values.iter()).enumerate() {
                        if valid(row) {
                            let $slot = group * width + at;
                            $body
                        }
                    }
                }
            }
        }};
    }
    match aggregate.kind {
        Kind::Count => {}
        Kind::SumInteger => match array.data_type() {
            DataType::UInt64 => each!(
                array.as_primitive::<UInt64Type>().values(),
                |slot, value| rows[slot] = rows[slot].wrapping_add(*value)
            ),
            _ => each!(array.as_primitive::<Int64Type>().values(), |slot, value| {
                rows[slot] = rows[slot].wrapping_add(*value as u64)
            }),
        },
        Kind::SumFloat => each!(
            array.as_primitive::<Float64Type>().values(),
            |slot, value| rows[slot] = (f64::from_bits(rows[slot]) + value).to_bits()
        ),
        Kind::SumDecimal => {
            each!(
                array.as_primitive::<Decimal128Type>().values(),
                |slot, value| set_decimal(rows, slot, decimal(rows, slot).wrapping_add(*value))
            )
        }
        Kind::MinDecimal => {
            each!(
                array.as_primitive::<Decimal128Type>().values(),
                |slot, value| {
                    if *value < decimal(rows, slot) {
                        set_decimal(rows, slot, *value)
                    }
                }
            )
        }
        Kind::MaxDecimal => {
            each!(
                array.as_primitive::<Decimal128Type>().values(),
                |slot, value| {
                    if *value > decimal(rows, slot) {
                        set_decimal(rows, slot, *value)
                    }
                }
            )
        }
        Kind::Min => keys::for_each_key(&array, |row, value| {
            let slot = found[row] * width + at;
            if (value as i64) < (rows[slot] as i64) {
                rows[slot] = value;
            }
        })?,
        Kind::Max => keys::for_each_key(&array, |row, value| {
            let slot = found[row] * width + at;
            if (value as i64) > (rows[slot] as i64) {
                rows[slot] = value;
            }
        })?,
    }
    Ok(())
}

/// Merges the state of the group in row `from` into that of the same group
/// in row `into`.
#[inline]
fn merge(merges: &[(Merge, usize)], into: &mut [u64], from: &[u64]) {
    for (merge, at) in merges {
        let at = *at;
        match merge {
            Merge::Add => into[at] = into[at].wrapping_add(from[at]),
            Merge::AddFloat => {
                into[at] = (f64::from_bits(into[at]) + f64::from_bits(from[at])).to_bits();
            }
            Merge::AddDecimal => {
                set_decimal(into, at, decimal(into, at).wrapping_add(decimal(from, at)));
            }
            Merge::Min => {
                if (from[at] as i64) < (into[at] as i64) {
                    into[at] = from[at];
                }
            }
            Merge::Max => {
                if (from[at] as i64) > (into[at] as i64) {
                    into[at] = from[at];
                }
            }
            Merge::MinDecimal => {
                if decimal(from, at) < decimal(into, at) {
                    set_decimal(into, at, decimal(from, at));
                }
            }
            Merge::MaxDecimal => {
                if decimal(from, at) > decimal(into, at) {
                    set_decimal(into, at, decimal(from, at));
                }
            }
        }
    }
}

fn decimal(row: &[u64], at: usize) -> i128 {
    (u128::from(row[at]) | u128::from(row[at + 1]) << 64) as i128
}

fn set_decimal(row: &mut [u64], at: usize, value: i128) {
    row[at] = value as u64;
    row[at + 1] = (value >> 64) as u64;
}

/// The groups of a table, and the NULL key's group, as a batch of `schema`.
fn emit(
    table: &Table,
    null_row: Option<&[u64]>,
    layout: &Layout,
    schema: &SchemaRef,
) -> Result<RecordBatch> {
    let mut rows: Vec<&[u64]> = Vec::with_capacity(table.len() + 1);
    table.for_each_row(|row| rows.push(row));
    let key_nulls = null_row.map(|row| {
        rows.push(row);
        let mut valid = vec![true; rows.len()];
        valid[rows.len() - 1] = false;
        NullBuffer::from(valid)
    });
    let mut columns = Vec::with_capacity(1 + layout.aggregates.len());
    columns.push(keys::to_array(
        schema.field(0).data_type(),
        rows.iter().map(|row| row[0]),
        key_nulls,
    )?);
    for aggregate in &layout.aggregates {
        let at = aggregate.at;
        let nulls = aggregate.seen.map(|seen| {
            NullBuffer::new(BooleanBuffer::from_iter(
                rows.iter().map(|row| row[seen] != 0),
            ))
        });
        let column: ArrayRef = match aggregate.kind {
            Kind::Count => Arc::new(Int64Array::new(
                rows.iter().map(|row| row[at] as i64).collect(),
                None,
            )),
            Kind::SumInteger | Kind::Min | Kind::Max => {
                keys::to_array(&aggregate.output, rows.iter().map(|row| row[at]), nulls)?
            }
            Kind::SumFloat => Arc::new(Float64Array::new(
                rows.iter().map(|row| f64::from_bits(row[at])).collect(),
                nulls,
            )),
            Kind::SumDecimal | Kind::MinDecimal | Kind::MaxDecimal => {
                let values: ScalarBuffer<i128> = rows.iter().map(|row| decimal(row, at)).collect();
                Arc::new(
                    Decimal128Array::try_new(values, nulls)?
                        .with_data_type(aggregate.output.clone()),
                )
            }
        };
        columns.push(column);
    }
    Ok(RecordBatch::try_new(Arc::clone(schema), columns)?)
}

/// The key that marks a free slot, whose group is kept apart.
const EMPTY: u64 = u64::MAX;

/// Fibonacci hashing, whose high bits are well mixed: the highest pick a
/// key's shard, the next its slot.
fn hash(key: u64) -> u64 {
    key.wrapping_mul(0x9e37_79b9_7f4a_7c15)
}

/// Which of `1 << bits` shards `key` belongs to.
fn shard_of(key: u64, bits: u32) -> usize {
    hash(key).checked_shr(64 - bits).unwrap_or(0) as usize
}

/// Groups in rows of `width` words, the first the key and the rest the
/// state of each aggregate, in an open-addressing table with linear probing,
/// at most half full. Free rows hold [`Layout::identity`], so a new group
/// needs only its key. Two rows past the slots hold the groups of
/// [`EMPTY`], which marks free slots, and of NULL.
#[derive(Debug)]
struct Table {
    rows: Vec<u64>,
    identity: Vec<u64>,
    /// Slots in use, in the order their groups came.
    used: Vec<u32>,
    has_empty: bool,
    has_null: bool,
    /// Rows for groups, not counting the two past them.
    slots: usize,
    /// High bits of the hash that chose the table among shards.
    skip: u32,
}

impl Table {
    fn new(layout: &Layout, skip: u32) -> Self {
        let identity = layout.identity.clone();
        Self {
            rows: identity.repeat(2),
            identity,
            used: Vec::new(),
            has_empty: false,
            has_null: false,
            slots: 0,
            skip,
        }
    }

    fn width(&self) -> usize {
        self.identity.len().max(1)
    }

    fn slots(&self) -> usize {
        self.slots
    }

    fn len(&self) -> usize {
        self.used.len() + usize::from(self.has_empty) + usize::from(self.has_null)
    }

    fn bytes(&self) -> usize {
        self.rows.capacity() * 8 + self.used.capacity() * 4
    }

    /// Where the group of `key` belongs: the hash scaled to the slots, so
    /// that slots follow the order of hashes, whatever their number.
    #[inline(always)]
    fn slot(&self, key: u64) -> usize {
        Self::slot_of(key, self.skip, self.slots)
    }

    #[inline(always)]
    fn slot_of(key: u64, skip: u32, slots: usize) -> usize {
        let hash = hash(key).checked_shl(skip).unwrap_or(0);
        ((u128::from(hash) * slots as u128) >> 64) as usize
    }

    /// Makes room for `more` groups without growing, and for `expected` in
    /// all should it grow.
    fn reserve(&mut self, more: usize, expected: usize) {
        let needed = (self.used.len() + more) * 2;
        let slots = self.slots;
        if needed <= slots {
            return;
        }
        let width = self.width();
        let size = needed
            .max(slots * 2)
            .max(expected.saturating_mul(2))
            .max(1024);
        let old = std::mem::replace(&mut self.rows, self.identity.repeat(size + 2));
        self.slots = size;
        // Slots follow the order of hashes, so walking the old slots in order
        // fills the new ones in nearly increasing order too: both sides
        // stream rather than miss the cache once per group.
        self.used.clear();
        for row in old[..slots * width].chunks_exact(width) {
            if row[0] == EMPTY {
                continue;
            }
            let mut slot = Self::slot_of(row[0], self.skip, size);
            while self.rows[slot * width] != EMPTY {
                slot += 1;
                if slot == size {
                    slot = 0;
                }
            }
            self.rows[slot * width..(slot + 1) * width].copy_from_slice(row);
            self.used.push(slot as u32);
        }
        self.rows[size * width..].copy_from_slice(&old[slots * width..]);
    }

    /// Starts loading the cache line where the group of `key` is or would go.
    #[inline(always)]
    fn prefetch(&self, key: u64) {
        let width = self.width();
        let at = self.slot(key) * width;
        // A row may cross into the next cache line.
        if let (Some(first), Some(last)) = (self.rows.get(at), self.rows.get(at + width - 1)) {
            keys::prefetch(first);
            keys::prefetch(last);
        }
    }

    /// The row of the group of `key`, made if new. There must be room for a
    /// new group, from [`Self::reserve`].
    #[inline]
    fn locate(&mut self, key: u64) -> usize {
        let slots = self.slots;
        if key == EMPTY {
            self.has_empty = true;
            return slots;
        }
        let width = self.width();
        let mut slot = self.slot(key);
        loop {
            let held = self.rows[slot * width];
            if held == key {
                return slot;
            }
            if held == EMPTY {
                self.rows[slot * width] = key;
                self.used.push(slot as u32);
                return slot;
            }
            slot += 1;
            if slot == slots {
                slot = 0;
            }
        }
    }

    /// The rows of the groups of each value of `key`, into `found`; `keys`
    /// is room for the values as words. There must be room for each a new
    /// group, from [`Self::reserve`].
    fn locate_all(
        &mut self,
        key: &ArrayRef,
        keys: &mut Vec<u64>,
        found: &mut Vec<usize>,
    ) -> Result<()> {
        let count = key.len();
        keys.clear();
        keys.resize(count, EMPTY);
        keys::for_each_key(key, |row, key| keys[row] = key)?;
        found.clear();
        let nulls = key.nulls().filter(|nulls| nulls.null_count() > 0);
        let null_row = self.slots() + 1;
        for row in 0..count {
            if let Some(ahead) = keys.get(row + keys::PREFETCH_AHEAD) {
                self.prefetch(*ahead);
            }
            if nulls.is_some_and(|nulls| nulls.is_null(row)) {
                self.has_null = true;
                found.push(null_row);
            } else {
                found.push(self.locate(keys[row]));
            }
        }
        Ok(())
    }

    /// Merges `row`, the state of a group of NULL, into the table's.
    fn merge_null(&mut self, merges: &[(Merge, usize)], row: &[u64]) {
        let width = self.width();
        let at = (self.slots() + 1) * width;
        self.has_null = true;
        merge(merges, &mut self.rows[at..at + width], row);
    }

    /// The group of NULL, if it has one.
    fn null_row(&self) -> Option<&[u64]> {
        let width = self.width();
        let at = (self.slots() + 1) * width;
        self.has_null.then(|| &self.rows[at..at + width])
    }

    /// Calls `f` with each group but NULL's, and removes them.
    fn drain(&mut self, mut f: impl FnMut(&[u64])) {
        let width = self.width();
        for used in std::mem::take(&mut self.used) {
            let row = &mut self.rows[used as usize * width..(used as usize + 1) * width];
            f(row);
            row.copy_from_slice(&self.identity);
        }
        if std::mem::take(&mut self.has_empty) {
            let at = self.slots() * width;
            let row = &mut self.rows[at..at + width];
            f(row);
            row.copy_from_slice(&self.identity);
        }
    }

    /// Calls `f` with each group but NULL's.
    fn for_each_row<'a>(&'a self, mut f: impl FnMut(&'a [u64])) {
        let width = self.width();
        let slots = self.slots();
        if self.used.len() * 4 >= slots {
            // Groups were made in no order: reading the slots in order
            // streams through the table rather than missing the cache once
            // per group, at no more than four times the rows read.
            for row in self.rows[..slots * width].chunks_exact(width) {
                if row[0] != EMPTY {
                    f(row);
                }
            }
        } else {
            for used in &self.used {
                f(&self.rows[*used as usize * width..(*used as usize + 1) * width]);
            }
        }
        if self.has_empty {
            let at = self.slots() * width;
            f(&self.rows[at..at + width]);
        }
    }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::{
        Date32Array, Decimal128Array, Float64Array, Int32Array, Int64Array, StringArray,
    };
    use datafusion::arrow::datatypes::{Field, Schema};
    use datafusion::arrow::util::pretty::pretty_format_batches;
    use datafusion::datasource::MemTable;
    use datafusion::execution::session_state::SessionStateBuilder;
    use datafusion::physical_optimizer::optimizer::PhysicalOptimizer;
    use datafusion::physical_plan::displayable;
    use datafusion::prelude::{SessionConfig, SessionContext};

    use super::*;

    /// A pseudo-random sequence, the same every run.
    struct Lcg(u64);

    impl Lcg {
        fn next(&mut self, below: u64) -> u64 {
            self.0 = self
                .0
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            (self.0 >> 33) % below
        }
    }

    /// Four partitions of rows whose key `k` has thousands of values,
    /// negative ones, -1 (whose word marks free slots), the least Int64 and
    /// NULL; with nullable and non-nullable columns of each summed and
    /// compared type.
    fn partitions() -> (SchemaRef, Vec<Vec<RecordBatch>>) {
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, true),
            Field::new("small", DataType::Int32, false),
            Field::new("day", DataType::Date32, false),
            Field::new("label", DataType::Utf8, false),
            Field::new("amount", DataType::Float64, true),
            Field::new("qty", DataType::Int32, false),
            Field::new("big", DataType::Int64, true),
            Field::new("price", DataType::Decimal128(10, 2), true),
        ]));
        let mut random = Lcg(11);
        let partitions = (0..4)
            .map(|_| {
                (0..3)
                    .map(|_| {
                        let rows = 3000;
                        let mut columns: (Vec<_>, Vec<_>, Vec<_>, Vec<_>) = Default::default();
                        let mut more: (Vec<_>, Vec<_>, Vec<_>, Vec<_>) = Default::default();
                        for _ in 0..rows {
                            columns.0.push(match random.next(40) {
                                0 => None,
                                1 => Some(-1),
                                2 => Some(i64::MIN),
                                3 => Some(-(random.next(30) as i64)),
                                _ => Some(random.next(6000) as i64 * 7),
                            });
                            columns.1.push(random.next(5) as i32);
                            columns.2.push(19_000 + random.next(40) as i32);
                            columns.3.push(["x", "y"][random.next(2) as usize]);
                            more.0
                                .push((random.next(9) != 0).then(|| random.next(100) as f64));
                            more.1.push(random.next(1000) as i32 - 500);
                            more.2.push(
                                (random.next(7) != 0).then(|| i64::MAX - random.next(3) as i64),
                            );
                            more.3.push(
                                (random.next(6) != 0)
                                    .then(|| random.next(2_000_000) as i128 - 1_000_000),
                            );
                        }
                        RecordBatch::try_new(
                            Arc::clone(&schema),
                            vec![
                                Arc::new(Int64Array::from(columns.0)),
                                Arc::new(Int32Array::from(columns.1)),
                                Arc::new(Date32Array::from(columns.2)),
                                Arc::new(StringArray::from(columns.3)),
                                Arc::new(Float64Array::from(more.0)),
                                Arc::new(Int32Array::from(more.1)),
                                Arc::new(Int64Array::from(more.2)),
                                Arc::new(
                                    Decimal128Array::from(more.3)
                                        .with_precision_and_scale(10, 2)
                                        .unwrap(),
                                ),
                            ],
                        )
                        .unwrap()
                    })
                    .collect()
            })
            .collect();
        (schema, partitions)
    }

    fn context(replace: bool) -> SessionContext {
        let mut rules = PhysicalOptimizer::new().rules;
        if replace {
            let before = rules
                .iter()
                .position(|rule| rule.name() == "EnsureRequirements")
                .unwrap();
            rules.insert(
                before,
                Arc::new(IntegerGroupBy {
                    memory_budget: usize::MAX,
                }),
            );
        }
        let state = SessionStateBuilder::new()
            .with_config(SessionConfig::new().with_target_partitions(4))
            .with_default_features()
            .with_physical_optimizer_rules(rules)
            .build();
        let ctx = SessionContext::new_with_state(state);
        let (schema, partitions) = partitions();
        ctx.register_table(
            "t",
            Arc::new(MemTable::try_new(schema, partitions).unwrap()),
        )
        .unwrap();
        ctx
    }

    async fn run(ctx: &SessionContext, sql: &str) -> (String, String) {
        let frame = ctx.sql(sql).await.unwrap();
        let plan = frame.create_physical_plan().await.unwrap();
        let shown = displayable(plan.as_ref()).indent(true).to_string();
        let batches = datafusion::physical_plan::collect(plan, ctx.task_ctx())
            .await
            .unwrap();
        (shown, pretty_format_batches(&batches).unwrap().to_string())
    }

    #[tokio::test]
    async fn groups_as_datafusion_does() {
        let replaced = context(true);
        let plain = context(false);
        for (sql, replaces) in [
            (
                "SELECT k, count(*), count(amount), sum(amount), sum(qty), sum(big),
                        sum(price), min(price), max(price), min(qty), max(qty), min(day),
                        max(big)
                 FROM t GROUP BY k ORDER BY k",
                true,
            ),
            (
                "SELECT small, count(*), sum(price), min(k), max(k) FROM t
                 GROUP BY small ORDER BY small",
                true,
            ),
            (
                "SELECT day, count(label), sum(amount) FROM t GROUP BY day ORDER BY day",
                true,
            ),
            (
                "SELECT k, sum(qty) AS s FROM t GROUP BY k HAVING sum(qty) > 400
                 ORDER BY s DESC, k LIMIT 15",
                true,
            ),
            // A parent that needs the groups partitioned by key.
            (
                "SELECT a.k, a.c, b.s FROM (SELECT k, count(*) AS c FROM t GROUP BY k) a
                 JOIN (SELECT k, sum(qty) AS s FROM t GROUP BY k) b ON a.k = b.k
                 ORDER BY a.k",
                true,
            ),
            (
                "SELECT label, count(*) FROM t GROUP BY label ORDER BY label",
                false,
            ),
            (
                "SELECT k, small, count(*) FROM t GROUP BY k, small ORDER BY k, small",
                false,
            ),
            ("SELECT k, avg(qty) FROM t GROUP BY k ORDER BY k", false),
        ] {
            let (plan, rows) = run(&replaced, sql).await;
            assert_eq!(
                plan.contains("IntegerGroupByExec"),
                replaces,
                "{sql}\n{plan}"
            );
            let (_, expected) = run(&plain, sql).await;
            assert_eq!(rows, expected, "{sql}");
        }
    }

    #[test]
    fn keeps_the_keys_that_mark_free_slots_and_null_apart() {
        let layout = Layout {
            aggregates: vec![Aggregate {
                kind: Kind::Count,
                arg: None,
                at: 1,
                seen: None,
                output: DataType::Int64,
            }],
            width: 2,
            identity: vec![EMPTY, 0],
            merges: vec![(Merge::Add, 1)],
            local_groups: LOCAL_GROUPS,
            groups: 0,
            rows: 0,
        };
        let mut table = Table::new(&layout, 0);
        let keys: ArrayRef = Arc::new(Int64Array::from(vec![
            Some(-1),
            None,
            Some(5),
            Some(-1),
            None,
            None,
        ]));
        let (mut words, mut found) = (Vec::new(), Vec::new());
        for _ in 0..3 {
            table.reserve(keys.len(), 0);
            table.locate_all(&keys, &mut words, &mut found).unwrap();
            for group in &found {
                table.rows[group * 2 + 1] += 1;
            }
        }
        let mut groups = Vec::new();
        table.for_each_row(|row| groups.push(row.to_vec()));
        groups.sort();
        assert_eq!(groups, vec![vec![5, 3], vec![EMPTY, 6]]);
        assert_eq!(table.null_row(), Some(&[EMPTY, 9][..]));
        assert_eq!(table.len(), 3);

        let mut drained = Vec::new();
        table.drain(|row| drained.push(row.to_vec()));
        drained.sort();
        assert_eq!(drained, groups);
        assert_eq!(table.len(), 1);
        table.for_each_row(|_| panic!("drained"));
    }

    #[test]
    fn leaves_a_group_per_row_to_datafusion() {
        assert!(few_enough(CACHED_GROUPS, Some(CACHED_GROUPS)));
        assert!(few_enough(CACHED_GROUPS + 1, None));
        assert!(few_enough(2_500_000, Some(50_000_000)));
        assert!(few_enough(12_500_000, Some(50_000_000)));
        assert!(!few_enough(12_500_001, Some(50_000_000)));
        assert!(!few_enough(50_000_000, Some(50_000_000)));
    }

    #[test]
    fn keeps_every_group_as_a_table_grows_to_any_size() {
        let layout = Layout {
            aggregates: Vec::new(),
            width: 2,
            identity: vec![EMPTY, 0],
            merges: vec![(Merge::Add, 1)],
            local_groups: LOCAL_GROUPS,
            groups: 0,
            rows: 0,
        };
        // A shard's table, which sees only keys of its shard of eight.
        let bits = 3;
        let mut table = Table::new(&layout, bits);
        let keys: Vec<u64> = (0..200_000u64)
            .map(|key| key.wrapping_mul(7_919) ^ (key << 40))
            .filter(|key| shard_of(*key, bits) == 5)
            .collect();
        for (round, chunk) in keys.chunks(1_000).enumerate() {
            // Grows by doubling, and once at a jump to an expected size that
            // is no power of two.
            let expected = if round == 3 { 9_001 } else { 0 };
            for _ in 0..2 {
                table.reserve(chunk.len(), expected);
                for key in chunk {
                    let group = table.locate(*key) * 2;
                    table.rows[group + 1] += 1;
                }
            }
            assert!(table.used.len() * 2 <= table.slots());
        }
        assert!(!table.slots().is_power_of_two());
        let mut groups = Vec::new();
        table.for_each_row(|row| groups.push((row[0], row[1])));
        groups.sort();
        let mut wanted: Vec<(u64, u64)> = keys.iter().map(|key| (*key, 2)).collect();
        wanted.sort();
        assert_eq!(groups, wanted);
    }
}
