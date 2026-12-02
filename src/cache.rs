//! Read-through block cache for object stores.
//!
//! [`CachingObjectStore`] wraps any [`ObjectStore`] and serves ranged reads
//! from fixed-size blocks kept in memory and, optionally, in a directory on
//! local disk. Parquet scans issue many small ranged reads (footer, page
//! index, column chunks); once a block has been fetched, later reads of any
//! range inside it cost no request to the underlying store.
//!
//! Blocks are keyed by the object's identity (ETag, or modification time,
//! plus size), learned from every listing, `HEAD` and `GET` that passes
//! through. A replaced object therefore misses the cache instead of serving
//! stale bytes, as soon as the replacement has been observed.

use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::ops::Range;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use anyhow::{Context, bail};
use async_trait::async_trait;
use bytes::{Bytes, BytesMut};
use futures::future::{BoxFuture, FutureExt, Shared};
use futures::stream::{self, BoxStream, StreamExt, TryStreamExt};
use object_store::path::Path;
use object_store::{
    Attributes, CopyOptions, Error, GetOptions, GetRange, GetResult, GetResultPayload, ListResult,
    MultipartUpload, ObjectMeta, ObjectStore, ObjectStoreExt, PutMultipartOptions, PutOptions,
    PutPayload, PutResult, RenameOptions, Result, UploadPart,
};

use crate::config::CacheConfig;

const STORE: &str = "CachingObjectStore";

/// Blocks of one read fetched from the underlying store at the same time.
const FETCH_CONCURRENCY: usize = 16;

/// Objects whose identity is remembered, per wrapped store.
const TRACKED_OBJECTS: u64 = 1 << 16;

/// A snapshot of the cache's counters. Hits and misses count blocks.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CacheMetrics {
    pub memory_hits: u64,
    pub disk_hits: u64,
    pub misses: u64,
    /// Bytes returned to readers by the cache, wherever they came from.
    pub bytes_served: u64,
    /// Bytes fetched from the underlying stores to fill misses.
    pub bytes_fetched: u64,
    /// Bytes currently held by each tier.
    pub memory_bytes: u64,
    pub disk_bytes: u64,
}

impl CacheMetrics {
    /// Fraction of block lookups answered without the underlying store.
    pub fn hit_ratio(&self) -> f64 {
        let hits = self.memory_hits + self.disk_hits;
        match hits + self.misses {
            0 => 0.0,
            lookups => hits as f64 / lookups as f64,
        }
    }
}

#[derive(Default)]
struct Counters {
    memory_hits: AtomicU64,
    disk_hits: AtomicU64,
    misses: AtomicU64,
    bytes_served: AtomicU64,
    bytes_fetched: AtomicU64,
}

/// The block storage and counters shared by every store wrapped with
/// [`BlockCache::wrap`], so all buckets draw on one memory and disk budget.
pub struct BlockCache {
    block_size: u64,
    memory: Mutex<Lru<BlockKey, Bytes>>,
    disk: Option<DiskTier>,
    counters: Counters,
    next_store: AtomicU32,
}

impl BlockCache {
    pub fn new(config: &CacheConfig) -> anyhow::Result<Arc<Self>> {
        const KIB: u64 = 1024;
        let disk = config
            .disk_dir
            .clone()
            .map(|dir| (dir, config.disk_mb.saturating_mul(KIB * KIB)));
        Self::with_limits(
            config.block_kb.get().saturating_mul(KIB),
            config.memory_mb.saturating_mul(KIB * KIB),
            disk,
        )
    }

    /// `disk` is the directory of the disk tier and its capacity in bytes.
    pub fn with_limits(
        block_size: u64,
        memory_bytes: u64,
        disk: Option<(PathBuf, u64)>,
    ) -> anyhow::Result<Arc<Self>> {
        if block_size == 0 {
            bail!("cache block size must be greater than zero");
        }
        let disk = disk
            .map(|(dir, capacity)| DiskTier::open(dir, capacity))
            .transpose()?;
        Ok(Arc::new(Self {
            block_size,
            memory: Mutex::new(Lru::new(memory_bytes)),
            disk,
            counters: Counters::default(),
            next_store: AtomicU32::new(0),
        }))
    }

    /// Wraps `inner` so its ranged reads go through this cache.
    pub fn wrap(self: &Arc<Self>, inner: Arc<dyn ObjectStore>) -> Arc<dyn ObjectStore> {
        Arc::new(CachingObjectStore {
            state: Arc::new(State {
                inner,
                cache: self.clone(),
                store: self.next_store.fetch_add(1, Ordering::Relaxed),
                metas: Mutex::new(Lru::new(TRACKED_OBJECTS)),
                inflight: Mutex::new(HashMap::new()),
            }),
        })
    }

    pub fn metrics(&self) -> CacheMetrics {
        let load = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
        CacheMetrics {
            memory_hits: load(&self.counters.memory_hits),
            disk_hits: load(&self.counters.disk_hits),
            misses: load(&self.counters.misses),
            bytes_served: load(&self.counters.bytes_served),
            bytes_fetched: load(&self.counters.bytes_fetched),
            memory_bytes: lock(&self.memory).weight,
            disk_bytes: self
                .disk
                .as_ref()
                .map_or(0, |disk| lock(&disk.index).weight),
        }
    }

    fn memory_get(&self, key: &BlockKey) -> Option<Bytes> {
        let block = lock(&self.memory).get(key).cloned()?;
        self.counters.memory_hits.fetch_add(1, Ordering::Relaxed);
        Some(block)
    }

    fn memory_put(&self, key: BlockKey, block: Bytes) {
        let weight = block.len() as u64;
        lock(&self.memory).insert(key, block, weight);
    }
}

/// A poisoned lock only means another thread panicked mid-update of plain
/// bookkeeping; the cache stays usable.
fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct BlockKey {
    store: u32,
    path: Path,
    version: u64,
    block: u64,
}

/// Identifies one version of an object.
///
/// Uses the ETag when the store provides one. Otherwise the modification
/// time, at one-second resolution because stores report it more precisely in
/// listings than in `GET` responses.
fn version_of(meta: &ObjectMeta) -> u64 {
    let mut hasher = DefaultHasher::new();
    meta.size.hash(&mut hasher);
    match &meta.e_tag {
        Some(e_tag) => e_tag.hash(&mut hasher),
        None => meta.last_modified.timestamp().hash(&mut hasher),
    }
    hasher.finish()
}

/// A map bounded by total weight that evicts the least recently used entry.
struct Lru<K, V> {
    entries: HashMap<K, LruEntry<V>>,
    /// Keys by the tick of their last use; the first is evicted next.
    recency: BTreeMap<u64, K>,
    clock: u64,
    weight: u64,
    capacity: u64,
}

struct LruEntry<V> {
    value: V,
    weight: u64,
    tick: u64,
}

impl<K: Clone + Eq + Hash, V> Lru<K, V> {
    fn new(capacity: u64) -> Self {
        Self {
            entries: HashMap::new(),
            recency: BTreeMap::new(),
            clock: 0,
            weight: 0,
            capacity,
        }
    }

    /// Looks up `key` and marks it most recently used.
    fn get(&mut self, key: &K) -> Option<&V> {
        let entry = self.entries.get_mut(key)?;
        self.recency.remove(&entry.tick);
        self.clock += 1;
        entry.tick = self.clock;
        self.recency.insert(entry.tick, key.clone());
        Some(&entry.value)
    }

    /// Inserts `value` and returns every value that no longer fits: the
    /// entry it replaces, the entries evicted to make room, or `value`
    /// itself when it is heavier than the whole capacity.
    fn insert(&mut self, key: K, value: V, weight: u64) -> Vec<V> {
        let mut displaced = Vec::new();
        displaced.extend(self.remove(&key));
        if weight > self.capacity {
            displaced.push(value);
            return displaced;
        }
        while self.weight + weight > self.capacity {
            let Some((_, oldest)) = self.recency.pop_first() else {
                break;
            };
            if let Some(entry) = self.entries.remove(&oldest) {
                self.weight -= entry.weight;
                displaced.push(entry.value);
            }
        }
        self.clock += 1;
        self.recency.insert(self.clock, key.clone());
        self.entries.insert(
            key,
            LruEntry {
                value,
                weight,
                tick: self.clock,
            },
        );
        self.weight += weight;
        displaced
    }

    fn remove(&mut self, key: &K) -> Option<V> {
        let entry = self.entries.remove(key)?;
        self.recency.remove(&entry.tick);
        self.weight -= entry.weight;
        Some(entry.value)
    }
}

/// Blocks stored as one file each in a directory this process owns.
///
/// The index lives in memory, so the directory's contents are only
/// meaningful to the process that wrote them and are discarded on start.
struct DiskTier {
    dir: PathBuf,
    index: Mutex<Lru<BlockKey, DiskBlock>>,
    next_file: AtomicU64,
    /// Held for the life of the process: two processes sharing the directory
    /// would overwrite each other's block files.
    _lock: std::fs::File,
}

#[derive(Clone, Copy)]
struct DiskBlock {
    file: u64,
    len: u64,
}

impl DiskTier {
    const BLOCK_EXTENSION: &str = "blk";

    fn open(dir: PathBuf, capacity: u64) -> anyhow::Result<Self> {
        std::fs::create_dir_all(&dir)
            .with_context(|| format!("creating cache directory {}", dir.display()))?;
        let lock_path = dir.join("LOCK");
        let lock = std::fs::File::create(&lock_path)
            .with_context(|| format!("creating {}", lock_path.display()))?;
        if lock.try_lock().is_err() {
            bail!(
                "cache directory {} is in use by another process",
                dir.display()
            );
        }

        // Blocks left behind by a previous run have no index entry.
        let entries = std::fs::read_dir(&dir)
            .with_context(|| format!("reading cache directory {}", dir.display()))?;
        for entry in entries {
            let path = entry?.path();
            if path
                .extension()
                .is_some_and(|ext| ext == Self::BLOCK_EXTENSION)
            {
                std::fs::remove_file(&path)
                    .with_context(|| format!("removing stale cache block {}", path.display()))?;
            }
        }

        Ok(Self {
            dir,
            index: Mutex::new(Lru::new(capacity)),
            next_file: AtomicU64::new(0),
            _lock: lock,
        })
    }

    fn path(&self, file: u64) -> PathBuf {
        self.dir
            .join(format!("{file:016x}.{}", Self::BLOCK_EXTENSION))
    }

    async fn get(&self, key: &BlockKey) -> Option<Bytes> {
        let block = lock(&self.index).get(key).copied()?;
        match tokio::fs::read(self.path(block.file)).await {
            Ok(data) if data.len() as u64 == block.len => Some(Bytes::from(data)),
            // Evicted between the lookup and the read, or damaged: drop the
            // entry and let the caller fetch the block again.
            _ => {
                let stale = lock(&self.index).remove(key);
                if let Some(stale) = stale {
                    let _ = tokio::fs::remove_file(self.path(stale.file)).await;
                }
                None
            }
        }
    }

    /// Stores a block. Failures (a full or failing disk) only cost the cache
    /// entry, so they are not reported.
    async fn put(&self, key: BlockKey, data: &Bytes) {
        let file = self.next_file.fetch_add(1, Ordering::Relaxed);
        let path = self.path(file);
        if tokio::fs::write(&path, data).await.is_err() {
            let _ = tokio::fs::remove_file(&path).await;
            return;
        }
        // Indexed only once fully written, so readers never see a partial file.
        let block = DiskBlock {
            file,
            len: data.len() as u64,
        };
        let displaced = lock(&self.index).insert(key, block, block.len);
        for block in displaced {
            let _ = tokio::fs::remove_file(self.path(block.file)).await;
        }
    }
}

/// An in-flight block load, shared by every reader waiting for that block.
type Load = Shared<BoxFuture<'static, std::result::Result<Bytes, Arc<Error>>>>;

struct State {
    inner: Arc<dyn ObjectStore>,
    cache: Arc<BlockCache>,
    /// Distinguishes this store's objects from other stores in the cache.
    store: u32,
    /// The most recently observed metadata of each object.
    metas: Mutex<Lru<Path, ObjectMeta>>,
    inflight: Mutex<HashMap<BlockKey, Load>>,
}

impl State {
    fn observe(&self, meta: &ObjectMeta) {
        lock(&self.metas).insert(meta.location.clone(), meta.clone(), 1);
    }

    fn forget(&self, location: &Path) {
        lock(&self.metas).remove(location);
    }

    async fn meta(&self, location: &Path) -> Result<ObjectMeta> {
        let known = lock(&self.metas).get(location).cloned();
        if let Some(meta) = known {
            return Ok(meta);
        }
        let meta = self.inner.head(location).await?;
        self.observe(&meta);
        Ok(meta)
    }

    /// Reads one requested range, with the metadata it was resolved against.
    ///
    /// If a block fetch finds the object replaced, the metadata has been
    /// refreshed, and one second attempt reads the new version consistently.
    async fn read_range(
        self: &Arc<Self>,
        location: &Path,
        requested: &GetRange,
    ) -> Result<(ObjectMeta, Range<u64>, Bytes)> {
        match self.try_read_range(location, requested).await {
            Err(Error::Precondition { .. }) => self.try_read_range(location, requested).await,
            result => result,
        }
    }

    async fn try_read_range(
        self: &Arc<Self>,
        location: &Path,
        requested: &GetRange,
    ) -> Result<(ObjectMeta, Range<u64>, Bytes)> {
        let meta = self.meta(location).await?;
        let range = requested.as_range(meta.size).map_err(invalid_range)?;
        let bytes = self.read(&meta, range.clone()).await?;
        Ok((meta, range, bytes))
    }

    /// Reads several ranges concurrently; retried like [`Self::read_range`].
    async fn read_ranges(
        self: &Arc<Self>,
        location: &Path,
        ranges: &[Range<u64>],
    ) -> Result<Vec<Bytes>> {
        match self.try_read_ranges(location, ranges).await {
            Err(Error::Precondition { .. }) => self.try_read_ranges(location, ranges).await,
            result => result,
        }
    }

    async fn try_read_ranges(
        self: &Arc<Self>,
        location: &Path,
        ranges: &[Range<u64>],
    ) -> Result<Vec<Bytes>> {
        let meta = self.meta(location).await?;
        let mut resolved = Vec::with_capacity(ranges.len());
        for range in ranges {
            let range = GetRange::Bounded(range.clone());
            resolved.push(range.as_range(meta.size).map_err(invalid_range)?);
        }
        let meta = &meta;
        stream::iter(resolved)
            .map(|range| self.read(meta, range))
            .buffered(FETCH_CONCURRENCY)
            .try_collect()
            .await
    }

    /// Reads `range` of the object described by `meta`.
    async fn read(self: &Arc<Self>, meta: &ObjectMeta, range: Range<u64>) -> Result<Bytes> {
        if range.is_empty() {
            return Ok(Bytes::new());
        }
        let block_size = self.cache.block_size;
        let version = version_of(meta);
        let first = range.start / block_size;
        let last = (range.end - 1) / block_size;
        let blocks: Vec<Bytes> = stream::iter(first..=last)
            .map(|block| self.block(meta, version, block))
            .buffered(FETCH_CONCURRENCY)
            .try_collect()
            .await?;

        let offset = (range.start - first * block_size) as usize;
        let length = (range.end - range.start) as usize;
        let bytes = match blocks.as_slice() {
            // The common case, a read inside one block, copies nothing.
            [block] if offset + length <= block.len() => block.slice(offset..offset + length),
            _ => {
                let mut joined = BytesMut::with_capacity(length);
                let mut skip = offset;
                for block in &blocks {
                    let take = (length - joined.len()).min(block.len().saturating_sub(skip));
                    joined.extend_from_slice(&block[skip.min(block.len())..][..take]);
                    skip = 0;
                }
                if joined.len() != length {
                    return Err(changed(&meta.location));
                }
                joined.freeze()
            }
        };
        self.cache
            .counters
            .bytes_served
            .fetch_add(length as u64, Ordering::Relaxed);
        Ok(bytes)
    }

    async fn block(self: &Arc<Self>, meta: &ObjectMeta, version: u64, block: u64) -> Result<Bytes> {
        let key = BlockKey {
            store: self.store,
            path: meta.location.clone(),
            version,
            block,
        };
        if let Some(bytes) = self.cache.memory_get(&key) {
            return Ok(bytes);
        }
        let load = {
            let mut inflight = lock(&self.inflight);
            match inflight.get(&key) {
                Some(load) => load.clone(),
                None => {
                    let load = self.spawn_load(key.clone(), meta.clone());
                    inflight.insert(key, load.clone());
                    load
                }
            }
        };
        load.await.map_err(|error| unshare(&error))
    }

    /// Starts loading a block on its own task, so the load completes and
    /// unregisters itself even if every query waiting on it is cancelled.
    fn spawn_load(self: &Arc<Self>, key: BlockKey, meta: ObjectMeta) -> Load {
        let state = self.clone();
        let task = tokio::spawn(async move {
            let result = state.load(&key, &meta).await;
            lock(&state.inflight).remove(&key);
            result.map_err(Arc::new)
        });
        async move {
            match task.await {
                Ok(result) => result,
                Err(source) => Err(Arc::new(Error::JoinError { source })),
            }
        }
        .boxed()
        .shared()
    }

    async fn load(&self, key: &BlockKey, meta: &ObjectMeta) -> Result<Bytes> {
        let cache = &self.cache;
        // A load that finished between the caller's lookup and now.
        if let Some(bytes) = cache.memory_get(key) {
            return Ok(bytes);
        }
        if let Some(disk) = &cache.disk
            && let Some(bytes) = disk.get(key).await
        {
            cache.counters.disk_hits.fetch_add(1, Ordering::Relaxed);
            cache.memory_put(key.clone(), bytes.clone());
            return Ok(bytes);
        }

        let start = key.block * cache.block_size;
        let end = (start + cache.block_size).min(meta.size);
        let options = GetOptions {
            range: Some(GetRange::Bounded(start..end)),
            ..Default::default()
        };
        let response = self.inner.get_opts(&meta.location, options).await?;
        let current = response.meta.clone();
        let bytes = response.bytes().await?;
        if version_of(&current) != key.version || bytes.len() as u64 != end - start {
            // Replaced since `meta` was observed. Caching these bytes under
            // the old version would mix two objects.
            self.observe(&current);
            return Err(changed(&meta.location));
        }

        cache.counters.misses.fetch_add(1, Ordering::Relaxed);
        cache
            .counters
            .bytes_fetched
            .fetch_add(bytes.len() as u64, Ordering::Relaxed);
        cache.memory_put(key.clone(), bytes.clone());
        if let Some(disk) = &cache.disk {
            disk.put(key.clone(), &bytes).await;
        }
        Ok(bytes)
    }
}

/// The object no longer matches the metadata a read started from.
fn changed(location: &Path) -> Error {
    Error::Precondition {
        path: location.to_string(),
        source: "object changed while it was being read".into(),
    }
}

/// Rebuilds an owned error from one shared between the waiters of a load,
/// keeping the kinds callers act on.
fn unshare(error: &Arc<Error>) -> Error {
    let source = Box::new(SharedError(error.clone()));
    match error.as_ref() {
        Error::NotFound { path, .. } => Error::NotFound {
            path: path.clone(),
            source,
        },
        Error::Precondition { path, .. } => Error::Precondition {
            path: path.clone(),
            source,
        },
        _ => Error::Generic {
            store: STORE,
            source,
        },
    }
}

#[derive(Debug)]
struct SharedError(Arc<Error>);

impl fmt::Display for SharedError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl std::error::Error for SharedError {}

/// Whether the cache can answer a request: a plain ranged read of the
/// current version. Everything else needs the store's own semantics.
fn cacheable(options: &GetOptions) -> Option<&GetRange> {
    let unconditional = options.if_match.is_none()
        && options.if_none_match.is_none()
        && options.if_modified_since.is_none()
        && options.if_unmodified_since.is_none()
        && options.version.is_none();
    match &options.range {
        Some(range) if unconditional && !options.head => Some(range),
        _ => None,
    }
}

fn invalid_range(error: impl std::error::Error + Send + Sync + 'static) -> Error {
    Error::Generic {
        store: STORE,
        source: Box::new(error),
    }
}

/// An [`ObjectStore`] whose ranged reads are served through a [`BlockCache`].
/// Created by [`BlockCache::wrap`].
pub struct CachingObjectStore {
    state: Arc<State>,
}

impl fmt::Display for CachingObjectStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{STORE}({})", self.state.inner)
    }
}

impl fmt::Debug for CachingObjectStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct(STORE)
            .field("inner", &self.state.inner)
            .finish_non_exhaustive()
    }
}

#[async_trait]
impl ObjectStore for CachingObjectStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> Result<PutResult> {
        let result = self.state.inner.put_opts(location, payload, opts).await;
        self.state.forget(location);
        result
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        let upload = self.state.inner.put_multipart_opts(location, opts).await?;
        Ok(Box::new(InvalidatingUpload {
            upload,
            state: self.state.clone(),
            location: location.clone(),
        }))
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        let Some(requested) = cacheable(&options) else {
            let current_version = options.version.is_none();
            let result = self.state.inner.get_opts(location, options).await?;
            if current_version {
                self.state.observe(&result.meta);
            }
            return Ok(result);
        };

        let (meta, range, bytes) = self.state.read_range(location, requested).await?;
        Ok(GetResult {
            payload: GetResultPayload::Stream(stream::iter([Ok(bytes)]).boxed()),
            meta,
            range,
            attributes: Attributes::default(),
            extensions: Default::default(),
        })
    }

    async fn get_ranges(&self, location: &Path, ranges: &[Range<u64>]) -> Result<Vec<Bytes>> {
        self.state.read_ranges(location, ranges).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        let state = self.state.clone();
        self.state
            .inner
            .delete_stream(locations)
            .inspect_ok(move |location| state.forget(location))
            .boxed()
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        let state = self.state.clone();
        self.state
            .inner
            .list(prefix)
            .inspect_ok(move |meta| state.observe(meta))
            .boxed()
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, Result<ObjectMeta>> {
        let state = self.state.clone();
        self.state
            .inner
            .list_with_offset(prefix, offset)
            .inspect_ok(move |meta| state.observe(meta))
            .boxed()
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        let result = self.state.inner.list_with_delimiter(prefix).await?;
        for meta in &result.objects {
            self.state.observe(meta);
        }
        Ok(result)
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
        let result = self.state.inner.copy_opts(from, to, options).await;
        self.state.forget(to);
        result
    }

    async fn rename_opts(&self, from: &Path, to: &Path, options: RenameOptions) -> Result<()> {
        let result = self.state.inner.rename_opts(from, to, options).await;
        self.state.forget(from);
        self.state.forget(to);
        result
    }
}

/// A multipart upload that drops the object's remembered identity when it
/// completes, so the next read looks the new object up.
#[derive(Debug)]
struct InvalidatingUpload {
    upload: Box<dyn MultipartUpload>,
    state: Arc<State>,
    location: Path,
}

impl fmt::Debug for State {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("State")
            .field("inner", &self.inner)
            .finish_non_exhaustive()
    }
}

#[async_trait]
impl MultipartUpload for InvalidatingUpload {
    fn put_part(&mut self, data: PutPayload) -> UploadPart {
        self.upload.put_part(data)
    }

    async fn complete(&mut self) -> Result<PutResult> {
        let result = self.upload.complete().await;
        self.state.forget(&self.location);
        result
    }

    async fn abort(&mut self) -> Result<()> {
        self.upload.abort().await
    }
}

#[cfg(test)]
mod tests {
    use object_store::memory::InMemory;
    use tempfile::TempDir;

    use super::*;

    const BLOCK: u64 = 16;

    fn payload(len: usize, seed: u8) -> Bytes {
        (0..len)
            .map(|i| (i as u8).wrapping_mul(31).wrapping_add(seed))
            .collect()
    }

    fn path() -> Path {
        Path::from("data/part-0.parquet")
    }

    /// A store holding `data` at [`path`], and a cached view of it.
    async fn cached(
        cache: &Arc<BlockCache>,
        data: &Bytes,
    ) -> (Arc<InMemory>, Arc<dyn ObjectStore>) {
        let inner = Arc::new(InMemory::new());
        inner.put(&path(), data.clone().into()).await.unwrap();
        let store = cache.wrap(inner.clone());
        (inner, store)
    }

    fn memory_cache(memory_bytes: u64) -> Arc<BlockCache> {
        BlockCache::with_limits(BLOCK, memory_bytes, None).unwrap()
    }

    fn block_files(dir: &TempDir) -> usize {
        std::fs::read_dir(dir.path())
            .unwrap()
            .filter(|entry| {
                let path = entry.as_ref().unwrap().path();
                path.extension().is_some_and(|ext| ext == "blk")
            })
            .count()
    }

    #[tokio::test]
    async fn reads_match_the_object_across_block_boundaries() {
        let data = payload(100, 0);
        let cache = memory_cache(1 << 20);
        let (_, store) = cached(&cache, &data).await;

        for range in [0..1, 0..16, 15..17, 16..32, 5..100, 99..100, 0..100, 31..33] {
            let bytes = store.get_range(&path(), range.clone()).await.unwrap();
            assert_eq!(
                bytes,
                data.slice(range.start as usize..range.end as usize),
                "{range:?}"
            );
        }
    }

    #[tokio::test]
    async fn repeated_reads_do_not_touch_the_store() {
        let data = payload(100, 0);
        let cache = memory_cache(1 << 20);
        let (inner, store) = cached(&cache, &data).await;

        assert_eq!(
            store.get_range(&path(), 10..50).await.unwrap(),
            data.slice(10..50)
        );
        let cold = cache.metrics();
        assert_eq!((cold.misses, cold.memory_hits), (4, 0));
        assert_eq!(cold.bytes_fetched, 64);
        assert_eq!(cold.bytes_served, 40);

        // With the object gone from the store, only the cache can answer.
        inner.delete(&path()).await.unwrap();
        assert_eq!(
            store.get_range(&path(), 10..50).await.unwrap(),
            data.slice(10..50)
        );
        assert_eq!(
            store.get_range(&path(), 20..60).await.unwrap(),
            data.slice(20..60)
        );
        let warm = cache.metrics();
        assert_eq!(warm.misses, 4);
        assert_eq!(warm.memory_hits, 7);
        assert_eq!(warm.bytes_fetched, 64);
        assert!(warm.hit_ratio() > 0.6);
    }

    #[tokio::test]
    async fn only_missing_blocks_are_fetched() {
        let data = payload(100, 0);
        let cache = memory_cache(1 << 20);
        let (_, store) = cached(&cache, &data).await;

        store.get_range(&path(), 0..16).await.unwrap();
        store.get_range(&path(), 0..48).await.unwrap();

        let metrics = cache.metrics();
        assert_eq!((metrics.misses, metrics.memory_hits), (3, 1));
        assert_eq!(metrics.bytes_fetched, 48);
    }

    #[tokio::test]
    async fn the_last_block_is_shorter() {
        let data = payload(40, 0);
        let cache = memory_cache(1 << 20);
        let (_, store) = cached(&cache, &data).await;

        assert_eq!(
            store.get_range(&path(), 30..40).await.unwrap(),
            data.slice(30..40)
        );
        assert_eq!(cache.metrics().bytes_fetched, 16 + 8);
        // Reads past the end are clamped, like the underlying store does.
        assert_eq!(
            store.get_range(&path(), 30..400).await.unwrap(),
            data.slice(30..40)
        );
        assert!(store.get_range(&path(), 40..50).await.is_err());
    }

    #[tokio::test]
    async fn memory_tier_evicts_the_least_recently_used_block() {
        let data = payload(64, 0);
        let cache = memory_cache(2 * BLOCK);
        let (_, store) = cached(&cache, &data).await;

        store.get_range(&path(), 0..16).await.unwrap(); // block 0
        store.get_range(&path(), 16..32).await.unwrap(); // block 1
        store.get_range(&path(), 0..16).await.unwrap(); // block 0 is now the most recent
        store.get_range(&path(), 32..48).await.unwrap(); // block 2 evicts block 1
        assert_eq!(cache.metrics().misses, 3);
        assert_eq!(cache.metrics().memory_bytes, 2 * BLOCK);

        store.get_range(&path(), 0..16).await.unwrap();
        assert_eq!(cache.metrics().misses, 3, "block 0 should still be cached");
        store.get_range(&path(), 16..32).await.unwrap();
        assert_eq!(
            cache.metrics().misses,
            4,
            "block 1 should have been evicted"
        );
    }

    #[tokio::test]
    async fn disk_tier_serves_blocks_memory_cannot_hold() {
        let dir = TempDir::new().unwrap();
        let data = payload(100, 0);
        let cache =
            BlockCache::with_limits(BLOCK, 0, Some((dir.path().to_path_buf(), 1 << 20))).unwrap();
        let (inner, store) = cached(&cache, &data).await;

        assert_eq!(store.get_range(&path(), 0..100).await.unwrap(), data);
        assert_eq!(block_files(&dir), 7);
        assert_eq!(cache.metrics().disk_bytes, 100);

        inner.delete(&path()).await.unwrap();
        assert_eq!(store.get_range(&path(), 0..100).await.unwrap(), data);
        let metrics = cache.metrics();
        assert_eq!(
            (metrics.misses, metrics.disk_hits, metrics.memory_hits),
            (7, 7, 0)
        );
        assert_eq!(metrics.memory_bytes, 0);
    }

    #[tokio::test]
    async fn disk_blocks_are_promoted_to_memory() {
        let dir = TempDir::new().unwrap();
        let data = payload(64, 0);
        // Memory holds one block, disk holds everything.
        let cache =
            BlockCache::with_limits(BLOCK, BLOCK, Some((dir.path().to_path_buf(), 1 << 20)))
                .unwrap();
        let (_, store) = cached(&cache, &data).await;

        store.get_range(&path(), 0..16).await.unwrap();
        store.get_range(&path(), 16..32).await.unwrap(); // memory now holds block 1 only
        store.get_range(&path(), 0..16).await.unwrap(); // block 0: disk, then memory
        store.get_range(&path(), 0..16).await.unwrap(); // block 0: memory
        let metrics = cache.metrics();
        assert_eq!(
            (metrics.misses, metrics.disk_hits, metrics.memory_hits),
            (2, 1, 1)
        );
    }

    #[tokio::test]
    async fn disk_tier_evicts_and_deletes_block_files() {
        let dir = TempDir::new().unwrap();
        let data = payload(64, 0);
        let cache =
            BlockCache::with_limits(BLOCK, 0, Some((dir.path().to_path_buf(), 2 * BLOCK))).unwrap();
        let (_, store) = cached(&cache, &data).await;

        assert_eq!(store.get_range(&path(), 0..64).await.unwrap(), data);
        assert_eq!(block_files(&dir), 2);
        assert_eq!(cache.metrics().disk_bytes, 2 * BLOCK);
    }

    #[tokio::test]
    async fn a_lost_block_file_is_fetched_again() {
        let dir = TempDir::new().unwrap();
        let data = payload(32, 0);
        let cache =
            BlockCache::with_limits(BLOCK, 0, Some((dir.path().to_path_buf(), 1 << 20))).unwrap();
        let (_, store) = cached(&cache, &data).await;

        store.get_range(&path(), 0..32).await.unwrap();
        for entry in std::fs::read_dir(dir.path()).unwrap() {
            let file = entry.unwrap().path();
            if file.extension().is_some_and(|ext| ext == "blk") {
                std::fs::remove_file(file).unwrap();
            }
        }

        assert_eq!(store.get_range(&path(), 0..32).await.unwrap(), data);
        assert_eq!(cache.metrics().misses, 4);
    }

    #[tokio::test]
    async fn cache_directory_is_exclusive_and_starts_empty() {
        let dir = TempDir::new().unwrap();
        std::fs::write(dir.path().join("0000000000000000.blk"), b"stale").unwrap();
        std::fs::write(dir.path().join("unrelated.txt"), b"keep").unwrap();

        let disk = || Some((dir.path().to_path_buf(), 1 << 20));
        let cache = BlockCache::with_limits(BLOCK, 0, disk()).unwrap();
        assert_eq!(block_files(&dir), 0);
        assert!(dir.path().join("unrelated.txt").exists());

        let second = BlockCache::with_limits(BLOCK, 0, disk());
        assert!(second.is_err_and(|error| error.to_string().contains("in use")));

        drop(cache);
        assert!(BlockCache::with_limits(BLOCK, 0, disk()).is_ok());
    }

    #[tokio::test]
    async fn writes_through_the_cache_are_visible() {
        let old = payload(64, 0);
        let new = payload(80, 7);
        let cache = memory_cache(1 << 20);
        let (_, store) = cached(&cache, &old).await;
        assert_eq!(store.get_range(&path(), 0..64).await.unwrap(), old);

        store.put(&path(), new.clone().into()).await.unwrap();
        assert_eq!(store.get_range(&path(), 0..80).await.unwrap(), new);

        let mut upload = store.put_multipart(&path()).await.unwrap();
        upload.put_part(old.clone().into()).await.unwrap();
        upload.complete().await.unwrap();
        assert_eq!(store.get_range(&path(), 0..64).await.unwrap(), old);

        store.delete(&path()).await.unwrap();
        let missing = store.get_range(&path(), 0..64).await.unwrap_err();
        assert!(matches!(missing, Error::NotFound { .. }), "{missing}");
    }

    #[tokio::test]
    async fn an_object_replaced_behind_the_cache_is_detected_on_fetch() {
        let old = payload(64, 0);
        let new = payload(64, 7);
        let cache = memory_cache(1 << 20);
        let (inner, store) = cached(&cache, &old).await;
        assert_eq!(
            store.get_range(&path(), 0..16).await.unwrap(),
            old.slice(0..16)
        );

        // Block 0 is cached from the old object; block 1 has to be fetched
        // and comes from the new one. The read must not mix the two.
        inner.put(&path(), new.clone().into()).await.unwrap();
        assert_eq!(
            store.get_range(&path(), 0..48).await.unwrap(),
            new.slice(0..48)
        );
        assert_eq!(
            store.get_ranges(&path(), &[0..8, 40..64]).await.unwrap(),
            [new.slice(0..8), new.slice(40..64)]
        );
    }

    #[tokio::test]
    async fn listing_reveals_a_replaced_object() {
        let old = payload(64, 0);
        let new = payload(64, 7);
        let cache = memory_cache(1 << 20);
        let (inner, store) = cached(&cache, &old).await;
        assert_eq!(store.get_range(&path(), 0..64).await.unwrap(), old);

        inner.put(&path(), new.clone().into()).await.unwrap();
        // Fully cached, and nothing has told the cache about the new object.
        assert_eq!(store.get_range(&path(), 0..64).await.unwrap(), old);

        // A query lists a table's files before reading them.
        let listed: Vec<ObjectMeta> = store.list(None).try_collect().await.unwrap();
        assert_eq!(listed.len(), 1);
        assert_eq!(store.get_range(&path(), 0..64).await.unwrap(), new);

        // HEAD has the same effect.
        inner.put(&path(), old.clone().into()).await.unwrap();
        store.head(&path()).await.unwrap();
        assert_eq!(store.get_range(&path(), 0..64).await.unwrap(), old);
    }

    #[tokio::test]
    async fn suffix_offset_and_multi_range_reads() {
        let data = payload(100, 0);
        let cache = memory_cache(1 << 20);
        let (_, store) = cached(&cache, &data).await;
        let ranged = |range| GetOptions {
            range: Some(range),
            ..Default::default()
        };

        let suffix = store
            .get_opts(&path(), ranged(GetRange::Suffix(10)))
            .await
            .unwrap();
        assert_eq!(suffix.range, 90..100);
        assert_eq!(suffix.meta.size, 100);
        assert_eq!(suffix.bytes().await.unwrap(), data.slice(90..100));

        let offset = store
            .get_opts(&path(), ranged(GetRange::Offset(95)))
            .await
            .unwrap();
        assert_eq!(offset.bytes().await.unwrap(), data.slice(95..100));

        let ranges = [0..4, 14..18, 60..100, 3..5];
        let parts = store.get_ranges(&path(), &ranges).await.unwrap();
        for (part, range) in parts.iter().zip(ranges) {
            assert_eq!(part, &data.slice(range.start as usize..range.end as usize));
        }
    }

    #[tokio::test]
    async fn requests_the_cache_cannot_answer_pass_through() {
        let data = payload(100, 0);
        let cache = memory_cache(1 << 20);
        let (_, store) = cached(&cache, &data).await;

        // Whole-object reads stream from the store and are not cached.
        assert_eq!(
            store.get(&path()).await.unwrap().bytes().await.unwrap(),
            data
        );
        assert_eq!(store.head(&path()).await.unwrap().size, 100);
        let conditional = GetOptions {
            range: Some(GetRange::Bounded(0..10)),
            if_none_match: Some("no-such-etag".to_string()),
            ..Default::default()
        };
        let result = store.get_opts(&path(), conditional).await.unwrap();
        assert_eq!(result.bytes().await.unwrap(), data.slice(0..10));
        assert_eq!(cache.metrics(), CacheMetrics::default());

        let missing = store
            .get_range(&Path::from("data/missing.parquet"), 0..10)
            .await
            .unwrap_err();
        assert!(matches!(missing, Error::NotFound { .. }), "{missing}");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_readers_share_one_fetch_per_block() {
        let data = payload(64, 0);
        let cache = memory_cache(1 << 20);
        let (_, store) = cached(&cache, &data).await;

        let readers: Vec<_> = (0..64)
            .map(|_| {
                let store = store.clone();
                tokio::spawn(async move { store.get_range(&path(), 0..64).await })
            })
            .collect();
        for reader in readers {
            assert_eq!(reader.await.unwrap().unwrap(), data);
        }
        assert_eq!(cache.metrics().misses, 4);
        assert_eq!(cache.metrics().bytes_fetched, 64);
    }

    #[tokio::test]
    async fn stores_sharing_a_cache_keep_their_objects_apart() {
        let cache = memory_cache(1 << 20);
        let first_data = payload(32, 0);
        let second_data = payload(32, 7);
        let (_, first) = cached(&cache, &first_data).await;
        let (_, second) = cached(&cache, &second_data).await;

        assert_eq!(first.get_range(&path(), 0..32).await.unwrap(), first_data);
        assert_eq!(second.get_range(&path(), 0..32).await.unwrap(), second_data);
        assert_eq!(first.get_range(&path(), 0..32).await.unwrap(), first_data);
        assert_eq!(cache.metrics().misses, 4);
    }

    #[test]
    fn lru_evicts_by_weight_in_recency_order() {
        let mut lru = Lru::new(10);
        assert!(lru.insert("a", 1, 4).is_empty());
        assert!(lru.insert("b", 2, 4).is_empty());
        assert_eq!(lru.get(&"a"), Some(&1));
        // Needs 4 more: "b" is the least recently used.
        assert_eq!(lru.insert("c", 3, 4), [2]);
        assert_eq!(lru.weight, 8);
        assert_eq!(lru.get(&"b"), None);

        // Replacing an entry returns the old value and reuses its weight.
        assert_eq!(lru.insert("a", 10, 6), [1]);
        assert_eq!(lru.weight, 10);
        // Too heavy to ever fit: handed straight back, nothing evicted.
        assert_eq!(lru.insert("d", 4, 11), [4]);
        assert_eq!(lru.weight, 10);
        assert_eq!(lru.remove(&"c"), Some(3));
        assert_eq!(lru.weight, 6);
    }
}
