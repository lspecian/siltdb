//! Anti joins on one integer key, against a set of the other side's keys.
//!
//! `NOT EXISTS (SELECT ... WHERE inner.k = outer.k)` keeps the rows of one
//! side whose key the other side does not have. DataFusion runs it as a
//! hash join: both sides are repartitioned by key, and a hash table of
//! every row of one of them is built, duplicates included, though only
//! which keys occur matters. When the key is a single column of an integer
//! type, this operator instead reads the other side, on every core, into a
//! set of its distinct keys, sharded by hash, with each shard's table
//! prefetched ahead of the inserts; then it streams the kept side through
//! as it is partitioned, dropping the rows whose key is in the set. Rows
//! whose key is NULL are kept, as they match nothing, and NULL keys of the
//! other side are left out of the set.
//!
//! [`SetAntiJoin`] puts it in place of such hash joins, after DataFusion
//! has chosen the join and before it adds repartitions, so the kept side
//! keeps its partitioning and no repartitions are added for the join. Joins
//! with a filter beyond the key, or `NOT IN`'s null-aware semantics, are
//! left as they are.

use std::fmt;
use std::sync::{Arc, Mutex};

use datafusion::arrow::array::{BooleanArray, BooleanBufferBuilder, RecordBatch};
use datafusion::arrow::compute::filter_record_batch;
use datafusion::common::runtime::SpawnedTask;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode, TreeNodeRecursion};
use datafusion::common::{
    DataFusionError, JoinType, NullEquality, Result, exec_datafusion_err, internal_err,
};
use datafusion::config::ConfigOptions;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryReservation};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_optimizer::optimizer::PhysicalOptimizer;
use datafusion::physical_plan::joins::HashJoinExec;
use datafusion::physical_plan::metrics::{BaselineMetrics, ExecutionPlanMetricsSet, MetricsSet};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, PlanProperties,
};
use futures::{StreamExt, TryStreamExt, stream};
use tokio::sync::OnceCell;

use super::keys::{self, KeySet, ShardedKeySet};

/// DataFusion's physical optimizer rules with [`SetAntiJoin`] after the
/// one that chooses how joins run, and before distribution is enforced.
pub fn rules_with_set_anti_join() -> Vec<Arc<dyn PhysicalOptimizerRule + Send + Sync>> {
    let mut rules = PhysicalOptimizer::new().rules;
    let after = rules
        .iter()
        .position(|rule| rule.name() == "join_selection")
        .map_or(0, |index| index + 1);
    rules.insert(after, Arc::new(SetAntiJoin));
    rules
}

/// Puts [`SetAntiJoinExec`] in place of the hash joins it can take.
#[derive(Debug, Default)]
pub struct SetAntiJoin;

impl PhysicalOptimizerRule for SetAntiJoin {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        plan.transform_up(|node| {
            let Some(join) = node.downcast_ref::<HashJoinExec>() else {
                return Ok(Transformed::no(node));
            };
            Ok(match replacement(join)? {
                Some(plan) => Transformed::yes(plan),
                None => Transformed::no(node),
            })
        })
        .data()
    }

    fn name(&self) -> &str {
        "set_anti_join"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// The plan to run `join` as, when it is an anti join this operator takes.
fn replacement(join: &HashJoinExec) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    let (kept_is_left, set, kept) = match join.join_type {
        JoinType::LeftAnti => (true, &join.right, &join.left),
        JoinType::RightAnti => (false, &join.left, &join.right),
        _ => return Ok(None),
    };
    if join.filter.is_some()
        || join.null_aware
        || join.null_equality != NullEquality::NullEqualsNothing
        || join.on.len() != 1
    {
        return Ok(None);
    }
    let (left_key, right_key) = &join.on[0];
    let (set_key, kept_key) = if kept_is_left {
        (right_key, left_key)
    } else {
        (left_key, right_key)
    };
    let set_type = set_key.data_type(&set.schema())?;
    if !keys::supported(&set_type) || set_type != kept_key.data_type(&kept.schema())? {
        return Ok(None);
    }
    let exec: Arc<dyn ExecutionPlan> = Arc::new(SetAntiJoinExec::new(
        Arc::clone(set),
        Arc::clone(set_key),
        Arc::clone(kept),
        Arc::clone(kept_key),
    ));
    let Some(projection) = &join.projection else {
        return Ok(Some(exec));
    };
    let schema = exec.schema();
    let columns = projection
        .iter()
        .map(|index| {
            let name = schema.field(*index).name();
            (
                Arc::new(Column::new(name, *index)) as Arc<dyn PhysicalExpr>,
                name.clone(),
            )
        })
        .collect::<Vec<_>>();
    Ok(Some(Arc::new(ProjectionExec::try_new(columns, exec)?)))
}

/// The keys of the set side.
#[derive(Debug)]
struct Keys {
    set: ShardedKeySet,
    _reservations: Vec<MemoryReservation>,
}

/// Keeps the rows of `kept` whose key `set` does not have.
#[derive(Debug)]
pub struct SetAntiJoinExec {
    set: Arc<dyn ExecutionPlan>,
    set_key: Arc<dyn PhysicalExpr>,
    kept: Arc<dyn ExecutionPlan>,
    kept_key: Arc<dyn PhysicalExpr>,
    /// Read once, by the first partition to need it.
    keys: Arc<OnceCell<Arc<Keys>>>,
    metrics: ExecutionPlanMetricsSet,
}

impl SetAntiJoinExec {
    pub fn new(
        set: Arc<dyn ExecutionPlan>,
        set_key: Arc<dyn PhysicalExpr>,
        kept: Arc<dyn ExecutionPlan>,
        kept_key: Arc<dyn PhysicalExpr>,
    ) -> Self {
        Self {
            set,
            set_key,
            kept,
            kept_key,
            keys: Arc::new(OnceCell::new()),
            metrics: ExecutionPlanMetricsSet::new(),
        }
    }
}

impl DisplayAs for SetAntiJoinExec {
    fn fmt_as(&self, _format: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "SetAntiJoinExec: keep={} where not in set of {}",
            self.kept_key, self.set_key
        )
    }
}

impl ExecutionPlan for SetAntiJoinExec {
    fn name(&self) -> &'static str {
        "SetAntiJoinExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        // Dropping rows keeps the kept side's partitioning and order.
        self.kept.properties()
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        vec![false, true]
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.set, &self.kept]
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        if f(&self.set_key)? == TreeNodeRecursion::Stop {
            return Ok(TreeNodeRecursion::Stop);
        }
        f(&self.kept_key)
    }

    fn with_new_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let (Some(kept), Some(set), true) = (children.pop(), children.pop(), children.is_empty())
        else {
            return internal_err!("SetAntiJoinExec takes two inputs");
        };
        Ok(Arc::new(Self::new(
            set,
            Arc::clone(&self.set_key),
            kept,
            Arc::clone(&self.kept_key),
        )))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let kept = self.kept.execute(partition, Arc::clone(&context))?;
        let cell = Arc::clone(&self.keys);
        let set = Arc::clone(&self.set);
        let set_key = Arc::clone(&self.set_key);
        let kept_key = Arc::clone(&self.kept_key);
        let baseline = BaselineMetrics::new(&self.metrics, partition);
        let schema = self.schema();
        let reservation = MemoryConsumer::new(format!("SetAntiJoinExec buffer[{partition}]"))
            .register(&context.runtime_env().memory_pool);
        let filtered = stream::once(async move {
            let (keys, early, kept) =
                read_while_building(&cell, set, set_key, context, kept, &reservation).await?;
            let keys = Arc::clone(keys);
            // Each buffered batch with the memory reserved for it, freed as
            // it passes.
            let batches = stream::iter(early.into_iter().map(Ok))
                .chain(kept.map(|batch| batch.map(|batch| (batch, 0))));
            Ok::<_, DataFusionError>(batches.map(move |batch| {
                let (batch, reserved) = batch?;
                reservation.shrink(reserved.min(reservation.size()));
                let _timer = baseline.elapsed_compute().timer();
                let output = drop_matches(&batch, &kept_key, &keys)?;
                baseline.record_output(output.num_rows());
                Ok(output)
            }))
        })
        .try_flatten();
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, filtered)))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }
}

/// The keys of the set side, once read, and the batches of the kept side
/// read meanwhile, as far as the memory pool had room for them, so that
/// its reading overlaps the building of the set; then the rest of it.
async fn read_while_building<'a>(
    cell: &'a OnceCell<Arc<Keys>>,
    set: Arc<dyn ExecutionPlan>,
    set_key: Arc<dyn PhysicalExpr>,
    context: Arc<TaskContext>,
    mut kept: SendableRecordBatchStream,
    reservation: &MemoryReservation,
) -> Result<(
    &'a Arc<Keys>,
    Vec<(RecordBatch, usize)>,
    SendableRecordBatchStream,
)> {
    let build = cell.get_or_try_init(|| read_keys(set, set_key, context));
    tokio::pin!(build);
    let mut early = Vec::new();
    let mut reading = true;
    let keys = loop {
        tokio::select! {
            biased;
            keys = &mut build => break keys?,
            batch = kept.next(), if reading => match batch {
                Some(batch) => {
                    let batch = batch?;
                    let size = batch.get_array_memory_size();
                    if reservation.try_grow(size).is_ok() {
                        early.push((batch, size));
                    } else {
                        early.push((batch, 0));
                        reading = false;
                    }
                }
                None => reading = false,
            },
        }
    };
    Ok((keys, early, kept))
}

/// The rows of `batch` whose key is not in `keys`.
fn drop_matches(
    batch: &RecordBatch,
    key: &Arc<dyn PhysicalExpr>,
    keys: &Keys,
) -> Result<RecordBatch> {
    let array = key.evaluate(batch)?.into_array(batch.num_rows())?;
    let mut found = Vec::with_capacity(batch.num_rows());
    keys::for_each_key(&array, |row, key| found.push((row as u32, key)))?;
    let mut keep = BooleanBufferBuilder::new(batch.num_rows());
    keep.append_n(batch.num_rows(), true);
    let mut dropped = false;
    for index in 0..found.len() {
        if let Some((_, ahead)) = found.get(index + keys::PREFETCH_AHEAD) {
            keys.set.prefetch(*ahead);
        }
        let (row, key) = found[index];
        if keys.set.contains(key) {
            keep.set_bit(row as usize, false);
            dropped = true;
        }
    }
    if !dropped {
        return Ok(batch.clone());
    }
    Ok(filter_record_batch(
        batch,
        &BooleanArray::new(keep.finish(), None),
    )?)
}

/// Keys a reader collects for a shard before it takes the shard's lock.
const FLUSH_KEYS: usize = 4096;

/// Shards per partition of the set side, so that readers seldom wait for
/// the same lock.
const SHARDS_PER_PARTITION: usize = 4;

struct Shard {
    keys: KeySet,
    reservation: MemoryReservation,
}

/// Reads every partition of `set`, each on its own task, into shards of
/// the distinct non-NULL values of `key`.
async fn read_keys(
    set: Arc<dyn ExecutionPlan>,
    key: Arc<dyn PhysicalExpr>,
    context: Arc<TaskContext>,
) -> Result<Arc<Keys>> {
    let partitions = set.output_partitioning().partition_count();
    let pool = &context.runtime_env().memory_pool;
    let finder = Arc::new(ShardedKeySet::new(partitions * SHARDS_PER_PARTITION));
    let shards: Arc<Vec<Mutex<Shard>>> = Arc::new(
        ShardedKeySet::new(partitions * SHARDS_PER_PARTITION)
            .into_shards()
            .into_iter()
            .enumerate()
            .map(|(index, keys)| {
                Mutex::new(Shard {
                    keys,
                    reservation: MemoryConsumer::new(format!("SetAntiJoinExec[{index}]"))
                        .register(pool),
                })
            })
            .collect(),
    );
    let readers = (0..partitions)
        .map(|partition| {
            let input = set.execute(partition, Arc::clone(&context))?;
            let key = Arc::clone(&key);
            let shards = Arc::clone(&shards);
            let finder = Arc::clone(&finder);
            Ok(SpawnedTask::spawn(read_partition(
                input, key, shards, finder,
            )))
        })
        .collect::<Result<Vec<_>>>()?;
    for reader in readers {
        reader
            .join()
            .await
            .map_err(|error| exec_datafusion_err!("an anti-join reader failed: {error}"))??;
    }
    let Ok(shards) = Arc::try_unwrap(shards) else {
        return internal_err!("an anti-join reader outlived its task");
    };
    let mut sets = Vec::with_capacity(shards.len());
    let mut reservations = Vec::with_capacity(shards.len());
    for shard in shards {
        let shard = shard.into_inner().map_err(poisoned)?;
        sets.push(shard.keys);
        reservations.push(shard.reservation);
    }
    Ok(Arc::new(Keys {
        set: ShardedKeySet::from_shards(sets),
        _reservations: reservations,
    }))
}

async fn read_partition(
    mut input: SendableRecordBatchStream,
    key: Arc<dyn PhysicalExpr>,
    shards: Arc<Vec<Mutex<Shard>>>,
    finder: Arc<ShardedKeySet>,
) -> Result<()> {
    let mut buffers: Vec<Vec<u64>> = (0..shards.len()).map(|_| Vec::new()).collect();
    while let Some(batch) = input.next().await {
        let batch = batch?;
        let array = key.evaluate(&batch)?.into_array(batch.num_rows())?;
        keys::for_each_key(&array, |_, key| {
            buffers[finder.shard_of(key)].push(key);
        })?;
        for (buffer, shard) in buffers.iter_mut().zip(shards.iter()) {
            if buffer.len() >= FLUSH_KEYS {
                flush(buffer, shard)?;
            }
        }
    }
    for (buffer, shard) in buffers.iter_mut().zip(shards.iter()) {
        flush(buffer, shard)?;
    }
    Ok(())
}

fn flush(buffer: &mut Vec<u64>, shard: &Mutex<Shard>) -> Result<()> {
    if buffer.is_empty() {
        return Ok(());
    }
    let mut shard = shard.lock().map_err(poisoned)?;
    let Shard { keys, reservation } = &mut *shard;
    keys.reserve(buffer.len());
    let held = keys.capacity() * keys::SLOT_BYTES;
    if held > reservation.size() {
        reservation.try_resize(held)?;
    }
    for index in 0..buffer.len() {
        if let Some(ahead) = buffer.get(index + keys::PREFETCH_AHEAD) {
            keys.prefetch(*ahead);
        }
        keys.insert(buffer[index]);
    }
    buffer.clear();
    Ok(())
}

fn poisoned<T>(_: std::sync::PoisonError<T>) -> DataFusionError {
    exec_datafusion_err!("an anti-join reader panicked")
}
