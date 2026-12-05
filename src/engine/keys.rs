//! Integer-like keys as 64-bit words, and a hash set of them, for siltdb's
//! own operators.
//!
//! Values of the fixed-width types [`supported`] lists are read as `u64`,
//! signed ones sign-extended, so that two values of one type are equal
//! exactly when their words are. [`KeySet`] holds such words in an
//! open-addressing table whose slots callers prefetch ahead of use: the
//! sets these operators build are far larger than the caches, and waiting
//! for each slot in turn is most of their cost otherwise.

use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, ArrowPrimitiveType, AsArray, PrimitiveArray};
use datafusion::arrow::buffer::{NullBuffer, ScalarBuffer};
use datafusion::arrow::datatypes::{
    DataType, Date32Type, Date64Type, DurationMicrosecondType, DurationMillisecondType,
    DurationNanosecondType, DurationSecondType, Int8Type, Int16Type, Int32Type, Int64Type,
    Time32MillisecondType, Time32SecondType, Time64MicrosecondType, Time64NanosecondType, TimeUnit,
    TimestampMicrosecondType, TimestampMillisecondType, TimestampNanosecondType,
    TimestampSecondType, UInt8Type, UInt16Type, UInt32Type, UInt64Type,
};
use datafusion::common::{Result, internal_err};

/// Whether values of this type can be read as keys.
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

/// Calls `f` with the row and the key of each non-NULL value of `array`.
pub fn for_each_key(array: &ArrayRef, f: impl FnMut(usize, u64)) -> Result<()> {
    macro_rules! typed {
        ($t:ty) => {
            primitive::<$t>(array, f, |v| v as u64)
        };
        ($t:ty, signed) => {
            primitive::<$t>(array, f, |v| v as i64 as u64)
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
        other => internal_err!("{other} values cannot be read as keys"),
    }
}

/// An array of `data_type` holding `keys`, the words [`for_each_key`] reads
/// values of that type as.
pub fn to_array(
    data_type: &DataType,
    keys: impl ExactSizeIterator<Item = u64>,
    nulls: Option<NullBuffer>,
) -> Result<ArrayRef> {
    macro_rules! typed {
        ($t:ty, $native:ty) => {{
            let values: ScalarBuffer<$native> = keys.map(|key| key as $native).collect();
            let array = PrimitiveArray::<$t>::try_new(values, nulls)?;
            Ok(Arc::new(array.with_data_type(data_type.clone())) as ArrayRef)
        }};
    }
    match data_type {
        DataType::Int8 => typed!(Int8Type, i8),
        DataType::Int16 => typed!(Int16Type, i16),
        DataType::Int32 => typed!(Int32Type, i32),
        DataType::Int64 => typed!(Int64Type, i64),
        DataType::UInt8 => typed!(UInt8Type, u8),
        DataType::UInt16 => typed!(UInt16Type, u16),
        DataType::UInt32 => typed!(UInt32Type, u32),
        DataType::UInt64 => typed!(UInt64Type, u64),
        DataType::Date32 => typed!(Date32Type, i32),
        DataType::Date64 => typed!(Date64Type, i64),
        DataType::Time32(TimeUnit::Second) => typed!(Time32SecondType, i32),
        DataType::Time32(_) => typed!(Time32MillisecondType, i32),
        DataType::Time64(TimeUnit::Microsecond) => typed!(Time64MicrosecondType, i64),
        DataType::Time64(_) => typed!(Time64NanosecondType, i64),
        DataType::Timestamp(TimeUnit::Second, _) => typed!(TimestampSecondType, i64),
        DataType::Timestamp(TimeUnit::Millisecond, _) => typed!(TimestampMillisecondType, i64),
        DataType::Timestamp(TimeUnit::Microsecond, _) => typed!(TimestampMicrosecondType, i64),
        DataType::Timestamp(TimeUnit::Nanosecond, _) => typed!(TimestampNanosecondType, i64),
        DataType::Duration(TimeUnit::Second) => typed!(DurationSecondType, i64),
        DataType::Duration(TimeUnit::Millisecond) => typed!(DurationMillisecondType, i64),
        DataType::Duration(TimeUnit::Microsecond) => typed!(DurationMicrosecondType, i64),
        DataType::Duration(TimeUnit::Nanosecond) => typed!(DurationNanosecondType, i64),
        other => internal_err!("keys cannot be read back as {other} values"),
    }
}

fn primitive<T: ArrowPrimitiveType>(
    array: &ArrayRef,
    mut f: impl FnMut(usize, u64),
    bits: impl Fn(T::Native) -> u64,
) -> Result<()> {
    let array = array.as_primitive::<T>();
    let values = array.values();
    match array.nulls().filter(|nulls| nulls.null_count() > 0) {
        Some(nulls) => {
            for row in nulls.valid_indices() {
                f(row, bits(values[row]));
            }
        }
        None => {
            for (row, value) in values.iter().enumerate() {
                f(row, bits(*value));
            }
        }
    }
    Ok(())
}

/// Which of `shards` a key belongs to, by a hash of it unrelated to the
/// one [`KeySet`] places keys by.
pub fn shard_of(key: u64, shards: usize) -> usize {
    let product = u128::from(key ^ 0x9e37_79b9_7f4a_7c15) * 0xd6e8_feb8_6659_fd93;
    let spread = (product as u64) ^ ((product >> 64) as u64);
    ((u128::from(spread) * shards as u128) >> 64) as usize
}

/// A set of 64-bit keys: open addressing with linear probing, at most half
/// full.
#[derive(Debug)]
pub struct KeySet {
    slots: Vec<u64>,
    /// Keys in `slots`.
    len: usize,
    /// Whether the set holds [`EMPTY`], which marks free slots and so is
    /// kept out of them.
    holds_empty: bool,
    /// 64 less the log of the number of slots.
    shift: u32,
    /// High bits of a key's hash that are not used to place it, because
    /// they chose this set among the shards of a [`ShardedKeySet`].
    skip: u32,
}

const EMPTY: u64 = u64::MAX;

/// Bytes a set takes for each slot of its table.
pub const SLOT_BYTES: usize = 8;

impl Default for KeySet {
    fn default() -> Self {
        Self {
            slots: Vec::new(),
            len: 0,
            holds_empty: false,
            shift: 64,
            skip: 0,
        }
    }
}

impl KeySet {
    pub fn capacity(&self) -> usize {
        self.slots.len()
    }

    #[cfg(test)]
    pub fn len(&self) -> usize {
        self.len + usize::from(self.holds_empty)
    }

    fn slot(&self, key: u64) -> usize {
        self.slot_of_hash(hash(key))
    }

    fn slot_of_hash(&self, hash: u64) -> usize {
        // A shift of 64 places everything in slot 0 of an empty table.
        ((hash << self.skip).checked_shr(self.shift).unwrap_or(0)) as usize
    }

    /// Makes room for `more` keys without growing.
    pub fn reserve(&mut self, more: usize) {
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

    /// Starts loading the cache line where `key` is or would go.
    #[inline(always)]
    pub fn prefetch(&self, key: u64) {
        if let Some(slot) = self.slots.get(self.slot(key)) {
            prefetch(slot);
        }
    }

    /// Adds `key`, returning whether it was new. There must be room for
    /// it, from [`Self::reserve`].
    pub fn insert(&mut self, key: u64) -> bool {
        if key == EMPTY {
            return !std::mem::replace(&mut self.holds_empty, true);
        }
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

    #[cfg(test)]
    pub fn contains(&self, key: u64) -> bool {
        self.contains_hashed(key, hash(key))
    }

    /// [`Self::contains`], for a key whose [`hash`] is in hand.
    fn contains_hashed(&self, key: u64, hash: u64) -> bool {
        if key == EMPTY {
            return self.holds_empty;
        }
        if self.slots.is_empty() {
            return false;
        }
        let mask = self.slots.len() - 1;
        let mut slot = self.slot_of_hash(hash);
        loop {
            let held = self.slots[slot];
            if held == key {
                return true;
            }
            if held == EMPTY {
                return false;
            }
            slot = (slot + 1) & mask;
        }
    }
}

/// The hash a [`KeySet`] places a key by: Fibonacci hashing, whose high
/// bits are well mixed.
fn hash(key: u64) -> u64 {
    key.wrapping_mul(0x9e37_79b9_7f4a_7c15)
}

/// Keys in a power of two of [`KeySet`]s, chosen by the high bits of the
/// hash that places them, so one multiplication finds both the set and the
/// slot.
#[derive(Debug)]
pub struct ShardedKeySet {
    shards: Vec<KeySet>,
    bits: u32,
}

impl ShardedKeySet {
    /// At least `shards` empty sets.
    pub fn new(shards: usize) -> Self {
        let count = shards.max(1).next_power_of_two();
        let bits = count.trailing_zeros();
        let shards = (0..count)
            .map(|_| KeySet {
                skip: bits,
                ..KeySet::default()
            })
            .collect();
        Self { shards, bits }
    }

    #[cfg(test)]
    pub fn shard_count(&self) -> usize {
        self.shards.len()
    }

    /// The shard `key` belongs in.
    pub fn shard_of(&self, key: u64) -> usize {
        hash(key).checked_shr(64 - self.bits).unwrap_or(0) as usize
    }

    pub fn into_shards(self) -> Vec<KeySet> {
        self.shards
    }

    /// The sets [`Self::into_shards`] gave, with what was added to them.
    pub fn from_shards(shards: Vec<KeySet>) -> Self {
        let bits = shards.len().max(1).trailing_zeros();
        Self { shards, bits }
    }

    #[inline(always)]
    pub fn prefetch(&self, key: u64) {
        let hash = hash(key);
        let shard = &self.shards[hash.checked_shr(64 - self.bits).unwrap_or(0) as usize];
        if let Some(slot) = shard.slots.get(shard.slot_of_hash(hash)) {
            prefetch(slot);
        }
    }

    pub fn contains(&self, key: u64) -> bool {
        let hash = hash(key);
        self.shards[hash.checked_shr(64 - self.bits).unwrap_or(0) as usize]
            .contains_hashed(key, hash)
    }
}

/// How many keys ahead of the one in hand to prefetch the slot of.
pub const PREFETCH_AHEAD: usize = 32;

/// A hint to load the cache line holding `value`; it reads nothing.
#[inline(always)]
pub fn prefetch(value: &u64) {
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

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::sync::Arc;

    use datafusion::arrow::array::{Int32Array, UInt64Array};

    use super::*;

    #[test]
    fn grows_and_finds_what_it_holds() {
        let mut set = KeySet::default();
        let mut state = 3u64;
        let mut plain = BTreeSet::new();
        assert!(!set.contains(5));
        for _ in 0..20 {
            set.reserve(1001);
            for _ in 0..1000 {
                state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
                let key = ((state >> 33) % 30_000) << 20;
                assert_eq!(set.insert(key), plain.insert(key));
            }
            assert_eq!(set.insert(u64::MAX), plain.insert(u64::MAX));
        }
        assert_eq!(set.len(), plain.len());
        assert!(set.capacity() >= 2 * plain.len());

        let finder = ShardedKeySet::new(5);
        assert_eq!(finder.shard_count(), 8);
        let mut parts = ShardedKeySet::new(5).into_shards();
        for key in &plain {
            let shard = &mut parts[finder.shard_of(*key)];
            shard.reserve(1);
            shard.insert(*key);
        }
        let sharded = ShardedKeySet::from_shards(parts);
        for key in plain.iter().copied().chain([7, 1 << 40]) {
            assert_eq!(sharded.contains(key), plain.contains(&key), "{key}");
        }
        for key in [0, 1 << 20, 29_999 << 20, u64::MAX, 7] {
            assert_eq!(set.contains(key), plain.contains(&key), "{key}");
        }
    }

    #[test]
    fn reads_signed_values_sign_extended_and_skips_nulls() {
        let mut keys = Vec::new();
        let array: ArrayRef = Arc::new(Int32Array::from(vec![Some(-1), None, Some(2)]));
        for_each_key(&array, |row, key| keys.push((row, key))).unwrap();
        assert_eq!(keys, [(0, u64::MAX), (2, 2)]);

        let unsigned: ArrayRef = Arc::new(UInt64Array::from(vec![u64::MAX]));
        let mut seen = Vec::new();
        for_each_key(&unsigned, |_, key| seen.push(key)).unwrap();
        assert_eq!(seen, [u64::MAX]);
    }
}
