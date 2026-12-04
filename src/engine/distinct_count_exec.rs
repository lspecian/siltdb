//! `COUNT(DISTINCT ...)` over few large groups, in one pass over the input.
//!
//! DataFusion counts distinct values by grouping on the group keys and the
//! counted value together, in two stages joined by a hash repartition of
//! every row. The first stage gives up on input whose first rows are
//! nearly all distinct, which on data clustered by date they are, so every
//! row goes through the generic, row-encoded group-by. When the input has
//! many rows per group, as when counting customers per quarter, this
//! operator does the same work in one pass with typed hash sets:
//!
//! - Each input partition is read on its own task, which numbers the groups
//!   it meets, maps its numbers to ones common to all tasks (rarely, as
//!   groups are few), and sorts each `(group, value)` pair into a buffer by
//!   a hash of the value.
//! - A full buffer is added, under a lock, to the set of its counted column
//!   and hash shard, which all tasks share, and each pair the set did not
//!   hold adds one to its group's count. Equal pairs always go to the same
//!   set, so each is counted once.
//! - When every partition is read, the counts of the shards are added up
//!   for each group.
//!
//! A pair whose value fits in 32 bits is packed into one 64-bit key, held
//! in an open-addressing table whose slots are prefetched ahead of the
//! inserts: the sets are far larger than the caches, and waiting for each
//! slot in turn was most of the time.
//!
//! Only values of fixed-width types of up to 64 bits are counted this way;
//! [`supported`] says which. The sets are held in memory, drawn from the
//! memory pool, and a query whose sets do not fit fails rather than spills,
//! as DataFusion's distinct accumulators do. The planner uses this operator
//! only where the statistics promise few groups.

use std::fmt;
use std::hash::{BuildHasher, Hasher};
use std::sync::{Arc, Mutex};

use datafusion::arrow::array::{Array, ArrayRef, AsArray, Int64Array, RecordBatch, UInt32Array};
use datafusion::arrow::compute::take;
use datafusion::arrow::datatypes::{
    ArrowPrimitiveType, DataType, Date32Type, Date64Type, DurationMicrosecondType,
    DurationMillisecondType, DurationNanosecondType, DurationSecondType, Int8Type, Int16Type,
    Int32Type, Int64Type, Schema, SchemaRef, Time32MillisecondType, Time32SecondType,
    Time64MicrosecondType, Time64NanosecondType, TimeUnit, TimestampMicrosecondType,
    TimestampMillisecondType, TimestampNanosecondType, TimestampSecondType, UInt8Type, UInt16Type,
    UInt32Type, UInt64Type,
};
use datafusion::common::runtime::SpawnedTask;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{DataFusionError, Result, exec_datafusion_err, internal_err};
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryReservation};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::EmitTo;
use datafusion::physical_expr::{EquivalenceProperties, PhysicalExpr};
use datafusion::physical_plan::aggregates::group_values::{GroupValues, new_group_values};
use datafusion::physical_plan::aggregates::order::GroupClustering;
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::metrics::{BaselineMetrics, ExecutionPlanMetricsSet, MetricsSet};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, Partitioning,
    PlanProperties,
};
use futures::{StreamExt, stream};

/// Whether values of this type can be counted by [`DistinctCountExec`].
pub fn supported(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Date32
            | DataType::Date64
            | DataType::Time32(_)
            | DataType::Time64(_)
            | DataType::Timestamp(_, _)
            | DataType::Duration(_)
    )
}

/// Counts the distinct values of each of `values` for each group of
/// `groups`, over every partition of `input`, into one partition of the
/// group keys followed by one count per value.
#[derive(Debug)]
pub struct DistinctCountExec {
    input: Arc<dyn ExecutionPlan>,
    groups: Vec<Arc<dyn PhysicalExpr>>,
    values: Vec<Arc<dyn PhysicalExpr>>,
    schema: SchemaRef,
    properties: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
}

impl DistinctCountExec {
    /// `schema` is the output: one field per group expression, then an
    /// Int64 count per value expression.
    pub fn try_new(
        input: Arc<dyn ExecutionPlan>,
        groups: Vec<Arc<dyn PhysicalExpr>>,
        values: Vec<Arc<dyn PhysicalExpr>>,
        schema: SchemaRef,
    ) -> Result<Self> {
        if schema.fields().len() != groups.len() + values.len() {
            return internal_err!("DistinctCountExec's schema does not fit its expressions");
        }
        for value in &values {
            let data_type = value.data_type(&input.schema())?;
            if !supported(&data_type) {
                return internal_err!("DistinctCountExec cannot count {data_type}");
            }
        }
        let properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(Arc::clone(&schema)),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Final,
            Boundedness::Bounded,
        ));
        Ok(Self {
            input,
            groups,
            values,
            schema,
            properties,
            metrics: ExecutionPlanMetricsSet::new(),
        })
    }
}

impl DisplayAs for DistinctCountExec {
    fn fmt_as(&self, _format: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let list = |exprs: &[Arc<dyn PhysicalExpr>]| {
            exprs
                .iter()
                .map(|expr| expr.to_string())
                .collect::<Vec<_>>()
                .join(", ")
        };
        write!(
            f,
            "DistinctCountExec: gby=[{}], count_distinct=[{}]",
            list(&self.groups),
            list(&self.values)
        )
    }
}

impl ExecutionPlan for DistinctCountExec {
    fn name(&self) -> &'static str {
        "DistinctCountExec"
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
        for expr in self.groups.iter().chain(&self.values) {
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
            return internal_err!("DistinctCountExec takes one input");
        };
        Ok(Arc::new(Self::try_new(
            input,
            self.groups.clone(),
            self.values.clone(),
            Arc::clone(&self.schema),
        )?))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        if partition != 0 {
            return internal_err!("DistinctCountExec has one output partition");
        }
        let partitions = self.input.output_partitioning().partition_count();
        let inputs = (0..partitions)
            .map(|partition| self.input.execute(partition, Arc::clone(&context)))
            .collect::<Result<Vec<_>>>()?;
        let group_schema = Arc::new(Schema::new(
            self.schema.fields()[..self.groups.len()].to_vec(),
        ));
        let counter = Counter {
            groups: self.groups.clone(),
            values: self.values.clone(),
            group_schema,
            schema: Arc::clone(&self.schema),
            context,
            baseline: BaselineMetrics::new(&self.metrics, partition),
        };
        let output = stream::once(counter.run(inputs));
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&self.schema),
            output,
        )))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }
}

/// A group number and a value.
type Pair = (u32, u64);
type PairSet = std::collections::HashSet<Pair, Mix>;
/// Pairs whose value fits in 32 bits, the group number in the high half.
type PackedSet = KeySet;

/// The pairs of one counted column whose values hash to one shard, from
/// every partition, and how many of them each group has.
struct Shard {
    /// Pairs whose value fits in 32 bits, packed into half the room.
    packed: PackedSet,
    pairs: PairSet,
    counts: Vec<i64>,
    reservation: MemoryReservation,
}

/// Pairs a reader collects for a shard before it takes the shard's lock.
const FLUSH_PAIRS: usize = 4096;

/// Bytes a set takes per slot of its table, with its control byte.
const PACKED_SLOT_BYTES: usize = 8;
const PAIR_SLOT_BYTES: usize = 17;

/// Shards per partition of the input, so that readers seldom wait for the
/// same lock.
const SHARDS_PER_PARTITION: usize = 4;

/// What the readers share.
struct Shared {
    /// Group keys, numbered the same for every reader.
    groups: Mutex<Box<dyn GroupValues>>,
    /// By counted column, then by shard.
    shards: Vec<Vec<Mutex<Shard>>>,
}

#[derive(Clone)]
struct Counter {
    groups: Vec<Arc<dyn PhysicalExpr>>,
    values: Vec<Arc<dyn PhysicalExpr>>,
    group_schema: SchemaRef,
    schema: SchemaRef,
    context: Arc<TaskContext>,
    baseline: BaselineMetrics,
}

impl Counter {
    async fn run(self, inputs: Vec<SendableRecordBatchStream>) -> Result<RecordBatch> {
        let shards = (inputs.len() * SHARDS_PER_PARTITION).max(1);
        let pool = &self.context.runtime_env().memory_pool;
        let shared = Arc::new(Shared {
            groups: Mutex::new(new_group_values(
                Arc::clone(&self.group_schema),
                &GroupClustering::None,
            )?),
            shards: (0..self.values.len())
                .map(|column| {
                    (0..shards)
                        .map(|shard| {
                            Mutex::new(Shard {
                                packed: PackedSet::default(),
                                pairs: PairSet::default(),
                                counts: Vec::new(),
                                reservation: MemoryConsumer::new(format!(
                                    "DistinctCountExec[{column}, {shard}]"
                                ))
                                .register(pool),
                            })
                        })
                        .collect()
                })
                .collect(),
        });
        let readers: Vec<_> = inputs
            .into_iter()
            .map(|input| {
                let counter = self.clone();
                let shared = Arc::clone(&shared);
                SpawnedTask::spawn(async move { counter.read(input, &shared).await })
            })
            .collect();
        for reader in readers {
            joined(reader).await?;
        }

        let _timer = self.baseline.elapsed_compute().timer();
        let Ok(shared) = Arc::try_unwrap(shared) else {
            return internal_err!("a DistinctCountExec reader outlived its task");
        };
        let mut groups = shared.groups.into_inner().map_err(poisoned)?;
        let group_count = if self.groups.is_empty() {
            1
        } else {
            groups.len()
        };
        let mut output: Vec<ArrayRef> = if self.groups.is_empty() {
            Vec::new()
        } else {
            groups.emit(EmitTo::All)?
        };
        for column in shared.shards {
            let mut counts = vec![0i64; group_count];
            for shard in column {
                let shard = shard.into_inner().map_err(poisoned)?;
                for (total, count) in counts.iter_mut().zip(shard.counts) {
                    *total += count;
                }
            }
            output.push(Arc::new(Int64Array::from(counts)));
        }
        let batch = RecordBatch::try_new(Arc::clone(&self.schema), output)?;
        self.baseline.record_output(batch.num_rows());
        Ok(batch)
    }

    /// Reads one input partition into the shared shards.
    async fn read(&self, mut input: SendableRecordBatchStream, shared: &Shared) -> Result<()> {
        let shards = shared.shards.first().map_or(1, Vec::len);
        let mut local = new_group_values(Arc::clone(&self.group_schema), &GroupClustering::None)?;
        // The shared number of each of this reader's groups.
        let mut common: Vec<u32> = if self.groups.is_empty() {
            vec![0]
        } else {
            Vec::new()
        };
        let mut buffers: Vec<Vec<Vec<Pair>>> = (0..self.values.len())
            .map(|_| (0..shards).map(|_| Vec::new()).collect())
            .collect();
        let mut numbers = Vec::new();
        let mut firsts = Vec::new();
        while let Some(batch) = input.next().await {
            let batch = batch?;
            let _timer = self.baseline.elapsed_compute().timer();
            if self.groups.is_empty() {
                numbers.clear();
                numbers.resize(batch.num_rows(), 0);
            } else {
                let keys = self
                    .groups
                    .iter()
                    .map(|expr| expr.evaluate(&batch)?.into_array(batch.num_rows()))
                    .collect::<Result<Vec<_>>>()?;
                let known = common.len();
                local.intern(&keys, &mut numbers)?;
                if local.len() > known {
                    // Number the new groups in common, from the row each
                    // first appears in.
                    firsts.clear();
                    firsts.resize(local.len() - known, u32::MAX);
                    for (row, number) in numbers.iter().enumerate() {
                        if let Some(first) = number.checked_sub(known)
                            && firsts[first] == u32::MAX
                        {
                            firsts[first] = row as u32;
                        }
                    }
                    let rows = UInt32Array::from(firsts.clone());
                    let new_keys = keys
                        .iter()
                        .map(|keys| Ok(take(keys, &rows, None)?))
                        .collect::<Result<Vec<_>>>()?;
                    let mut numbered = Vec::new();
                    shared
                        .groups
                        .lock()
                        .map_err(poisoned)?
                        .intern(&new_keys, &mut numbered)?;
                    for number in numbered {
                        common.push(group_number(number)?);
                    }
                }
            }
            for ((value, buffers), column) in
                self.values.iter().zip(&mut buffers).zip(&shared.shards)
            {
                let array = value.evaluate(&batch)?.into_array(batch.num_rows())?;
                scatter(&array, &numbers, &common, buffers)?;
                for (buffer, shard) in buffers.iter_mut().zip(column) {
                    if buffer.len() >= FLUSH_PAIRS {
                        flush(buffer, shard)?;
                    }
                }
            }
        }
        let _timer = self.baseline.elapsed_compute().timer();
        for (buffers, column) in buffers.iter_mut().zip(&shared.shards) {
            for (buffer, shard) in buffers.iter_mut().zip(column) {
                flush(buffer, shard)?;
            }
        }
        Ok(())
    }
}

fn group_number(number: usize) -> Result<u32> {
    // The last number is kept free, so no packed pair is `KeySet`'s empty
    // slot.
    u32::try_from(number)
        .ok()
        .filter(|number| *number < u32::MAX)
        .ok_or_else(|| exec_datafusion_err!("too many groups to count distinct"))
}

fn poisoned<T>(_: std::sync::PoisonError<T>) -> DataFusionError {
    exec_datafusion_err!("a DistinctCountExec reader panicked")
}

/// How many pairs ahead [`flush`] asks for a slot's cache line.
const PREFETCH_AHEAD: usize = 32;

fn pack(group: u32, value: u32) -> u64 {
    u64::from(group) << 32 | u64::from(value)
}

/// Adds a reader's pairs to their shard, counting the ones it did not hold.
fn flush(buffer: &mut Vec<Pair>, shard: &Mutex<Shard>) -> Result<()> {
    if buffer.is_empty() {
        return Ok(());
    }
    let mut shard = shard.lock().map_err(poisoned)?;
    let Shard {
        packed,
        pairs,
        counts,
        reservation,
    } = &mut *shard;
    packed.reserve(buffer.len());
    for index in 0..buffer.len() {
        // The slot of a pair further on, so that its cache line is on its
        // way by the time it is inserted.
        if let Some((group, value)) = buffer.get(index + PREFETCH_AHEAD)
            && let Ok(value) = u32::try_from(*value)
        {
            packed.prefetch(pack(*group, value));
        }
        let (group, value) = buffer[index];
        let new = match u32::try_from(value) {
            Ok(value) => packed.insert(pack(group, value)),
            Err(_) => pairs.insert((group, value)),
        };
        if new {
            let group = group as usize;
            if group >= counts.len() {
                counts.resize(group + 1, 0);
            }
            counts[group] += 1;
        }
    }
    buffer.clear();
    let held = packed.capacity() * PACKED_SLOT_BYTES + pairs.capacity() * PAIR_SLOT_BYTES;
    if held > reservation.size() {
        reservation.try_resize(held)?;
    }
    Ok(())
}

/// Puts the non-NULL values of `array`, with the common number of their
/// row's group, into the buffer of the shard their hash picks.
fn scatter(
    array: &ArrayRef,
    numbers: &[usize],
    common: &[u32],
    buffers: &mut [Vec<Pair>],
) -> Result<()> {
    macro_rules! typed {
        ($t:ty) => {
            scatter_primitive::<$t>(array, numbers, common, buffers, |v| v as u64)
        };
        ($t:ty, signed) => {
            scatter_primitive::<$t>(array, numbers, common, buffers, |v| v as i64 as u64)
        };
    }
    match array.data_type() {
        DataType::Int8 => typed!(Int8Type, signed),
        DataType::Int16 => typed!(Int16Type, signed),
        DataType::Int32 => typed!(Int32Type, signed),
        DataType::Int64 => typed!(Int64Type, signed),
        DataType::UInt8 => typed!(UInt8Type),
        DataType::UInt16 => typed!(UInt16Type),
        DataType::UInt32 => typed!(UInt32Type),
        DataType::UInt64 => typed!(UInt64Type),
        DataType::Date32 => typed!(Date32Type, signed),
        DataType::Date64 => typed!(Date64Type, signed),
        DataType::Time32(TimeUnit::Second) => typed!(Time32SecondType, signed),
        DataType::Time32(_) => typed!(Time32MillisecondType, signed),
        DataType::Time64(TimeUnit::Microsecond) => typed!(Time64MicrosecondType, signed),
        DataType::Time64(_) => typed!(Time64NanosecondType, signed),
        DataType::Timestamp(TimeUnit::Second, _) => typed!(TimestampSecondType, signed),
        DataType::Timestamp(TimeUnit::Millisecond, _) => typed!(TimestampMillisecondType, signed),
        DataType::Timestamp(TimeUnit::Microsecond, _) => typed!(TimestampMicrosecondType, signed),
        DataType::Timestamp(TimeUnit::Nanosecond, _) => typed!(TimestampNanosecondType, signed),
        DataType::Duration(TimeUnit::Second) => typed!(DurationSecondType, signed),
        DataType::Duration(TimeUnit::Millisecond) => typed!(DurationMillisecondType, signed),
        DataType::Duration(TimeUnit::Microsecond) => typed!(DurationMicrosecondType, signed),
        DataType::Duration(TimeUnit::Nanosecond) => typed!(DurationNanosecondType, signed),
        other => internal_err!("DistinctCountExec cannot count {other}"),
    }
}

fn scatter_primitive<T: ArrowPrimitiveType>(
    array: &ArrayRef,
    numbers: &[usize],
    common: &[u32],
    buffers: &mut [Vec<Pair>],
    bits: impl Fn(T::Native) -> u64,
) -> Result<()> {
    let array = array.as_primitive::<T>();
    let values = array.values();
    let shards = buffers.len() as u128;
    let mut add = |row: usize| -> Result<()> {
        let value = bits(values[row]);
        let shard = ((u128::from(spread(value)) * shards) >> 64) as usize;
        let group = common
            .get(numbers[row])
            .ok_or_else(|| exec_datafusion_err!("a group without a common number"))?;
        buffers[shard].push((*group, value));
        Ok(())
    };
    match array.nulls().filter(|nulls| nulls.null_count() > 0) {
        Some(nulls) => {
            for row in nulls.valid_indices() {
                add(row)?;
            }
        }
        None => {
            for row in 0..array.len() {
                add(row)?;
            }
        }
    }
    Ok(())
}

/// A set of 64-bit keys other than `u64::MAX`: open addressing with linear
/// probing, at most half full.
struct KeySet {
    slots: Vec<u64>,
    len: usize,
    /// 64 less the log of the number of slots.
    shift: u32,
}

const EMPTY: u64 = u64::MAX;

impl Default for KeySet {
    fn default() -> Self {
        Self {
            slots: Vec::new(),
            len: 0,
            shift: 64,
        }
    }
}

impl KeySet {
    fn capacity(&self) -> usize {
        self.slots.len()
    }

    fn slot(&self, key: u64) -> usize {
        (key.wrapping_mul(0x9e37_79b9_7f4a_7c15) >> self.shift) as usize
    }

    /// Makes room for `more` keys without growing.
    fn reserve(&mut self, more: usize) {
        let needed = (self.len + more) * 2;
        if needed <= self.slots.len() {
            return;
        }
        let size = needed.next_power_of_two().max(1024);
        let old = std::mem::replace(&mut self.slots, vec![EMPTY; size]);
        self.shift = 64 - size.trailing_zeros();
        let mask = size - 1;
        for key in old.into_iter().filter(|key| *key != EMPTY) {
            let mut slot = self.slot(key);
            while self.slots[slot] != EMPTY {
                slot = (slot + 1) & mask;
            }
            self.slots[slot] = key;
        }
    }

    /// Starts loading the cache line where `key` would go.
    fn prefetch(&self, key: u64) {
        if let Some(slot) = self.slots.get(self.slot(key)) {
            prefetch(slot);
        }
    }

    /// Adds `key`, which must not be `EMPTY`, returning whether it was new.
    /// There must be room, from [`Self::reserve`].
    fn insert(&mut self, key: u64) -> bool {
        let mask = self.slots.len() - 1;
        let mut slot = self.slot(key);
        loop {
            let held = self.slots[slot];
            if held == key {
                return false;
            }
            if held == EMPTY {
                self.slots[slot] = key;
                self.len += 1;
                return true;
            }
            slot = (slot + 1) & mask;
        }
    }
}

/// A hint to load the cache line holding `value`; it reads nothing.
#[inline(always)]
fn prefetch(value: &u64) {
    #[cfg(target_arch = "aarch64")]
    // SAFETY: a prefetch is a hint that touches no memory the program can
    // see and cannot fault; the address is that of a live reference.
    unsafe {
        std::arch::asm!(
            "prfm pldl1keep, [{0}]",
            in(reg) value as *const u64,
            options(nostack, readonly, preserves_flags)
        );
    }
    #[cfg(target_arch = "x86_64")]
    // SAFETY: as above.
    unsafe {
        std::arch::x86_64::_mm_prefetch::<{ std::arch::x86_64::_MM_HINT_T0 }>(
            (value as *const u64).cast(),
        );
    }
    #[cfg(not(any(target_arch = "aarch64", target_arch = "x86_64")))]
    let _ = value;
}

/// Mixes the bits of a value so that its high bits pick a set evenly.
fn spread(value: u64) -> u64 {
    let product = u128::from(value ^ 0x9e37_79b9_7f4a_7c15) * 0xd6e8_feb8_6659_fd93;
    (product as u64) ^ ((product >> 64) as u64)
}

/// A fast hash for pairs of integers, mixed with a different constant from
/// [`spread`] so that pairs of one set do not share the high bits that
/// picked it.
#[derive(Default, Clone, Copy)]
struct Mix;

struct MixHasher(u64);

impl BuildHasher for Mix {
    type Hasher = MixHasher;

    fn build_hasher(&self) -> MixHasher {
        MixHasher(0x243f_6a88_85a3_08d3)
    }
}

impl MixHasher {
    fn add(&mut self, word: u64) {
        self.0 = (self.0.rotate_left(23) ^ word).wrapping_mul(0x5851_f42d_4c95_7f2d);
    }
}

impl Hasher for MixHasher {
    fn write(&mut self, bytes: &[u8]) {
        for chunk in bytes.chunks(8) {
            let mut word = [0u8; 8];
            word[..chunk.len()].copy_from_slice(chunk);
            self.add(u64::from_le_bytes(word));
        }
    }

    fn write_u32(&mut self, word: u32) {
        self.add(u64::from(word));
    }

    fn write_u64(&mut self, word: u64) {
        self.add(word);
    }

    fn finish(&self) -> u64 {
        let product = u128::from(self.0) * 0x9fb2_1c65_1e98_df25;
        (product as u64) ^ ((product >> 64) as u64)
    }
}

/// The result of a task, with a panic in it turned into an error.
async fn joined<T: Send + 'static>(task: SpawnedTask<Result<T>>) -> Result<T> {
    task.join()
        .await
        .map_err(|error| exec_datafusion_err!("a distinct-count task failed: {error}"))?
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};

    use datafusion::arrow::array::StringArray;
    use datafusion::arrow::datatypes::Field;
    use datafusion::physical_expr::expressions::col;
    use datafusion::physical_plan::test::TestMemoryExec;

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

    type Expected = BTreeMap<Option<String>, (BTreeSet<i64>, BTreeSet<i64>)>;

    /// Partitions of batches of a string group key, an Int64 whose values
    /// span negative numbers and ones past 32 bits, and an Int32, both with
    /// NULLs; and the distinct values of each group, worked out plainly.
    fn input(partitions: usize, batches: usize, rows: usize) -> (Vec<Vec<RecordBatch>>, Expected) {
        let schema = Arc::new(Schema::new(vec![
            Field::new("g", DataType::Utf8, true),
            Field::new("wide", DataType::Int64, true),
            Field::new("narrow", DataType::Int32, true),
        ]));
        let mut random = Lcg(7);
        let mut expected = Expected::new();
        let data = (0..partitions)
            .map(|_| {
                (0..batches)
                    .map(|_| {
                        let mut g = Vec::new();
                        let mut wide = Vec::new();
                        let mut narrow = Vec::new();
                        for _ in 0..rows {
                            let key = match random.next(5) {
                                4 => None,
                                k => Some(format!("g{k}")),
                            };
                            let w = match random.next(10) {
                                0 => None,
                                1 => Some(-(random.next(50) as i64)),
                                2 => Some(u32::MAX as i64 + random.next(50) as i64),
                                _ => Some(random.next(3000) as i64),
                            };
                            let n = (random.next(8) != 0).then(|| random.next(400) as i32 - 200);
                            let entry = expected.entry(key.clone()).or_default();
                            entry.0.extend(w);
                            entry.1.extend(n.map(i64::from));
                            g.push(key);
                            wide.push(w);
                            narrow.push(n);
                        }
                        RecordBatch::try_new(
                            Arc::clone(&schema),
                            vec![
                                Arc::new(StringArray::from(g)),
                                Arc::new(Int64Array::from(wide)),
                                Arc::new(datafusion::arrow::array::Int32Array::from(narrow)),
                            ],
                        )
                        .unwrap()
                    })
                    .collect()
            })
            .collect();
        (data, expected)
    }

    async fn count(
        data: &[Vec<RecordBatch>],
        grouped: bool,
    ) -> BTreeMap<Option<String>, (i64, i64)> {
        let schema = data[0][0].schema();
        let input = TestMemoryExec::try_new_exec(data, Arc::clone(&schema), None).unwrap();
        let groups = if grouped {
            vec![col("g", &schema).unwrap()]
        } else {
            Vec::new()
        };
        let mut fields = Vec::new();
        if grouped {
            fields.push(Field::new("g", DataType::Utf8, true));
        }
        fields.push(Field::new("wide", DataType::Int64, false));
        fields.push(Field::new("narrow", DataType::Int64, false));
        let exec = DistinctCountExec::try_new(
            input,
            groups,
            vec![
                col("wide", &schema).unwrap(),
                col("narrow", &schema).unwrap(),
            ],
            Arc::new(Schema::new(fields)),
        )
        .unwrap();
        let batches =
            datafusion::physical_plan::collect(Arc::new(exec), Arc::new(TaskContext::default()))
                .await
                .unwrap();
        let mut counted = BTreeMap::new();
        for batch in batches {
            let counts = |column: usize| batch.column(column).as_primitive::<Int64Type>().clone();
            let offset = usize::from(grouped);
            let (wide, narrow) = (counts(offset), counts(offset + 1));
            for row in 0..batch.num_rows() {
                let key = grouped
                    .then(|| {
                        let keys = batch.column(0).as_string::<i32>();
                        keys.is_valid(row).then(|| keys.value(row).to_string())
                    })
                    .flatten();
                counted.insert(key, (wide.value(row), narrow.value(row)));
            }
        }
        counted
    }

    #[tokio::test]
    async fn counts_each_groups_distinct_values_across_partitions() {
        let (data, expected) = input(4, 3, 2000);
        let counted = count(&data, true).await;
        let expected: BTreeMap<_, _> = expected
            .into_iter()
            .map(|(key, (wide, narrow))| (key, (wide.len() as i64, narrow.len() as i64)))
            .collect();
        assert_eq!(counted, expected);
    }

    #[tokio::test]
    async fn counts_without_groups_even_with_no_rows() {
        let (data, expected) = input(3, 2, 500);
        let wide: BTreeSet<i64> = expected.values().flat_map(|(w, _)| w.clone()).collect();
        let narrow: BTreeSet<i64> = expected.values().flat_map(|(_, n)| n.clone()).collect();
        assert_eq!(
            count(&data, false).await,
            BTreeMap::from([(None, (wide.len() as i64, narrow.len() as i64))])
        );

        let empty: Vec<Vec<RecordBatch>> = data
            .iter()
            .map(|batches| vec![batches[0].slice(0, 0)])
            .collect();
        assert_eq!(count(&empty, false).await, BTreeMap::from([(None, (0, 0))]));
        assert!(count(&empty, true).await.is_empty());
    }

    #[test]
    fn key_set_grows_and_finds_what_it_holds() {
        let mut set = KeySet::default();
        let mut random = Lcg(3);
        let mut plain = BTreeSet::new();
        for _ in 0..20 {
            set.reserve(1000);
            for _ in 0..1000 {
                let key = random.next(30_000) << 20;
                assert_eq!(set.insert(key), plain.insert(key));
            }
        }
        assert_eq!(set.len, plain.len());
        assert!(set.capacity() >= 2 * plain.len());
    }
}
