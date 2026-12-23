//! Two-level immutable RAM metadata/manifest cache (`L7a`).
//!
//! Default budget is 32 MiB per DuckDB `DatabaseInstance` (configurable via
//! `SET duckice_meta_cache_bytes`, `0` disables caching completely):
//! - Tier 1 (~3/8, 12 MiB default): compact extracted snapshot axes and
//!   per-`(repo, snapshot, variable, init, stat)` layer reference tables
//!   (~260 KiB per WN3 `(var, init)` instead of 18 MiB unpacked FlatBuffers).
//! - Tier 2 (~5/8, 20 MiB default): raw immutable HTTP response bytes for
//!   `snapshots/*`, `manifests/*`, and `repo@snap:<id>` (strictly for explicit
//!   `Version::Snapshot(id)` — `Version::Main` NEVER caches `/repo` and variable
//!   data `chunks/*` are NEVER cached here).

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};

use bytes::Bytes;
use icechunk::format::manifest::Checksum;
use quick_cache::sync::Cache;
use quick_cache::{Lifecycle, Weighter};

use crate::array::ArrayShape;
use crate::tile_cache::TileCacheCounters;

pub const DEFAULT_META_CACHE_BYTES: u64 = 32 * 1024 * 1024;
pub const MAX_META_CACHE_BYTES: u64 = 256 * 1024 * 1024;

/// Shared snapshot returned by `duckice_cache_stats()`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CacheStatsSnapshot {
    pub entries: u64,
    pub bytes: u64,
    pub max_bytes: u64,
    pub hits: u64,
    pub misses: u64,
    pub evictions: u64,
}

#[derive(Clone, Debug, Default)]
struct EvictCounter(Arc<AtomicU64>);

impl<K, V> Lifecycle<K, V> for EvictCounter {
    type RequestState = ();

    fn on_evict(&self, _state: &mut Self::RequestState, _key: K, _val: V) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}

#[derive(Clone, Debug, Hash, PartialEq, Eq)]
pub enum Tier1Key {
    Axes {
        repo_uri: Arc<str>,
        snapshot_id: Arc<str>,
        statistical: bool,
    },
    LayerTable {
        repo_uri: Arc<str>,
        snapshot_id: Arc<str>,
        variable: Arc<str>,
        init_index: u64,
        stat_index: u64,
    },
}

/// Compact extracted virtual/inline/missing layer reference (prefix-interned).
#[derive(Clone, Debug)]
pub enum CompactLayerRef {
    Missing,
    Virtual {
        prefix: Arc<str>,
        suffix: Box<str>,
        start: u64,
        end: u64,
        checksum: Option<Checksum>,
    },
    Inline(Bytes),
    Native {
        length: u64,
    },
}

impl CompactLayerRef {
    pub fn estimated_bytes(&self) -> u64 {
        match self {
            Self::Missing => 16,
            Self::Virtual { suffix, checksum, .. } => {
                48 + suffix.len() as u64
                    + match checksum {
                        Some(Checksum::ETag(e)) => e.0.len() as u64 + 8,
                        Some(Checksum::LastModified(_)) => 16,
                        None => 0,
                    }
            }
            Self::Inline(b) => 32 + b.len() as u64,
            Self::Native { .. } => 24,
        }
    }
}

#[derive(Clone, Debug)]
pub struct CachedAxes {
    pub init_shape: ArrayShape,
    pub lead_shape: ArrayShape,
    pub lat_shape: ArrayShape,
    pub lon_shape: ArrayShape,
    pub stat_shape: Option<ArrayShape>,
    pub init_values: Arc<[i64]>,
    pub lead_values: Arc<[f64]>,
    pub lat_values: Arc<[f64]>,
    pub lon_values: Arc<[f64]>,
    pub stat_labels: Option<Arc<[String]>>,
    pub weight_bytes: u64,
}

impl CachedAxes {
    pub fn estimated_bytes(&self) -> u64 {
        let stats_len = self
            .stat_labels
            .as_ref()
            .map(|s| s.iter().map(|l| l.len() as u64 + 24).sum::<u64>())
            .unwrap_or(0);
        256 + (self.init_values.len() + self.lead_values.len() + self.lat_values.len() + self.lon_values.len())
            as u64
            * 8
            + stats_len
    }
}

#[derive(Clone, Debug)]
pub struct CompactLayerTable {
    pub entries: Arc<std::collections::BTreeMap<u64, CompactLayerRef>>,
    pub weight_bytes: u64,
}

#[derive(Clone, Debug)]
pub enum Tier1Value {
    Axes(Arc<CachedAxes>),
    Layers(Arc<CompactLayerTable>),
}

impl Tier1Value {
    fn weight(&self) -> u64 {
        match self {
            Self::Axes(a) => a.weight_bytes.max(1),
            Self::Layers(l) => l.weight_bytes.max(1),
        }
    }
}

#[derive(Clone, Copy, Default)]
struct Tier1Weighter;

impl Weighter<Tier1Key, Tier1Value> for Tier1Weighter {
    fn weight(&self, key: &Tier1Key, val: &Tier1Value) -> u64 {
        let key_bytes = match key {
            Tier1Key::Axes {
                repo_uri,
                snapshot_id,
                ..
            } => repo_uri.len() + snapshot_id.len() + 32,
            Tier1Key::LayerTable {
                repo_uri,
                snapshot_id,
                variable,
                ..
            } => repo_uri.len() + snapshot_id.len() + variable.len() + 48,
        } as u64;
        key_bytes.saturating_add(val.weight()).max(1)
    }
}

#[derive(Clone, Debug, Hash, PartialEq, Eq)]
pub struct Tier2Key {
    pub repo_uri: Arc<str>,
    pub object_key: Arc<str>,
    pub range_header: Option<Arc<str>>,
}

#[derive(Clone, Debug)]
pub struct CachedHttpObject {
    pub status: u16,
    pub content_range: Option<String>,
    pub content_type: Option<String>,
    pub etag: Option<String>,
    pub last_modified: Option<String>,
    pub body: Bytes,
}

impl CachedHttpObject {
    fn weight(&self) -> u64 {
        64 + self.body.len() as u64
            + self.content_range.as_ref().map_or(0, |s| s.len() as u64)
            + self.content_type.as_ref().map_or(0, |s| s.len() as u64)
            + self.etag.as_ref().map_or(0, |s| s.len() as u64)
            + self.last_modified.as_ref().map_or(0, |s| s.len() as u64)
    }
}

#[derive(Clone, Copy, Default)]
struct Tier2Weighter;

impl Weighter<Tier2Key, CachedHttpObject> for Tier2Weighter {
    fn weight(&self, key: &Tier2Key, val: &CachedHttpObject) -> u64 {
        let key_bytes = key.repo_uri.len() as u64
            + key.object_key.len() as u64
            + key.range_header.as_ref().map_or(0, |s| s.len() as u64)
            + 32;
        key_bytes.saturating_add(val.weight()).max(1)
    }
}

type Tier1Cache = Cache<
    Tier1Key,
    Tier1Value,
    Tier1Weighter,
    std::collections::hash_map::RandomState,
    EvictCounter,
>;
type Tier2Cache = Cache<
    Tier2Key,
    CachedHttpObject,
    Tier2Weighter,
    std::collections::hash_map::RandomState,
    EvictCounter,
>;

struct CacheInner {
    cap_bytes: u64,
    tier1: Tier1Cache,
    tier2: Tier2Cache,
}

impl CacheInner {
    fn new(cap_bytes: u64, evictions: Arc<AtomicU64>) -> Self {
        let tier1_cap = (cap_bytes.saturating_mul(3) / 8).max(u64::from(cap_bytes > 0));
        let tier2_cap = cap_bytes.saturating_sub(tier1_cap);
        let tier1 = Cache::with(
            128,
            tier1_cap,
            Tier1Weighter,
            std::collections::hash_map::RandomState::new(),
            EvictCounter(Arc::clone(&evictions)),
        );
        let tier2 = Cache::with(
            64,
            tier2_cap,
            Tier2Weighter,
            std::collections::hash_map::RandomState::new(),
            EvictCounter(evictions),
        );
        Self {
            cap_bytes,
            tier1,
            tier2,
        }
    }
}

/// Per-`DatabaseInstance` immutable metadata cache plus tile cache counters.
pub struct MetaCache {
    inner: RwLock<CacheInner>,
    hits: AtomicU64,
    misses: AtomicU64,
    evictions: Arc<AtomicU64>,
    pub tile_counters: Arc<TileCacheCounters>,
}

impl std::fmt::Debug for MetaCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MetaCache")
            .field("hits", &self.hits.load(Ordering::Relaxed))
            .field("misses", &self.misses.load(Ordering::Relaxed))
            .field("evictions", &self.evictions.load(Ordering::Relaxed))
            .finish_non_exhaustive()
    }
}

impl Default for MetaCache {
    fn default() -> Self {
        Self::new(DEFAULT_META_CACHE_BYTES)
    }
}

impl MetaCache {
    pub fn new(cap_bytes: u64) -> Self {
        let evictions = Arc::new(AtomicU64::new(0));
        Self {
            inner: RwLock::new(CacheInner::new(cap_bytes.min(MAX_META_CACHE_BYTES), evictions.clone())),
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
            evictions,
            tile_counters: Arc::new(TileCacheCounters::default()),
        }
    }

    /// Ensure the cache matches the live `meta_cache_bytes` setting.
    /// Returns `false` when caching is disabled (`cap_bytes == 0`).
    fn ensure_cap(&self, requested_cap: u64) -> bool {
        let cap = requested_cap.min(MAX_META_CACHE_BYTES);
        if cap == 0 {
            return false;
        }
        if let Ok(guard) = self.inner.read() {
            if guard.cap_bytes == cap {
                return true;
            }
        }
        if let Ok(mut guard) = self.inner.write() {
            if guard.cap_bytes != cap {
                *guard = CacheInner::new(cap, Arc::clone(&self.evictions));
            }
        }
        true
    }

    pub fn get_axes(&self, cap: u64, key: &Tier1Key) -> Option<Arc<CachedAxes>> {
        if !self.ensure_cap(cap) {
            return None;
        }
        let guard = self.inner.read().ok()?;
        match guard.tier1.get(key) {
            Some(Tier1Value::Axes(axes)) => {
                self.hits.fetch_add(1, Ordering::Relaxed);
                Some(axes)
            }
            _ => {
                self.misses.fetch_add(1, Ordering::Relaxed);
                None
            }
        }
    }

    pub fn insert_axes(&self, cap: u64, key: Tier1Key, axes: Arc<CachedAxes>) {
        if !self.ensure_cap(cap) {
            return;
        }
        if let Ok(guard) = self.inner.read() {
            guard.tier1.insert(key, Tier1Value::Axes(axes));
        }
    }

    pub fn get_layers(&self, cap: u64, key: &Tier1Key) -> Option<Arc<CompactLayerTable>> {
        if !self.ensure_cap(cap) {
            return None;
        }
        let guard = self.inner.read().ok()?;
        match guard.tier1.get(key) {
            Some(Tier1Value::Layers(table)) => {
                self.hits.fetch_add(1, Ordering::Relaxed);
                Some(table)
            }
            _ => {
                self.misses.fetch_add(1, Ordering::Relaxed);
                None
            }
        }
    }

    pub fn insert_layers(&self, cap: u64, key: Tier1Key, table: Arc<CompactLayerTable>) {
        if !self.ensure_cap(cap) {
            return;
        }
        if let Ok(guard) = self.inner.read() {
            guard.tier1.insert(key, Tier1Value::Layers(table));
        }
    }

    pub fn get_object(&self, cap: u64, key: &Tier2Key) -> Option<CachedHttpObject> {
        if !self.ensure_cap(cap) {
            return None;
        }
        let guard = self.inner.read().ok()?;
        match guard.tier2.get(key) {
            Some(obj) => {
                self.hits.fetch_add(1, Ordering::Relaxed);
                Some(obj)
            }
            None => {
                self.misses.fetch_add(1, Ordering::Relaxed);
                None
            }
        }
    }

    pub fn insert_object(&self, cap: u64, key: Tier2Key, obj: CachedHttpObject) {
        if !self.ensure_cap(cap) {
            return;
        }
        let tier2_cap = cap.min(MAX_META_CACHE_BYTES).saturating_sub(cap.min(MAX_META_CACHE_BYTES).saturating_mul(3) / 8);
        if obj.weight() > tier2_cap {
            return;
        }
        if let Ok(guard) = self.inner.read() {
            guard.tier2.insert(key, obj);
        }
    }

    pub fn clear(&self) {
        if let Ok(guard) = self.inner.read() {
            guard.tier1.clear();
            guard.tier2.clear();
        }
        self.hits.store(0, Ordering::Relaxed);
        self.misses.store(0, Ordering::Relaxed);
        self.evictions.store(0, Ordering::Relaxed);
    }

    pub fn stats(&self, live_cap: u64) -> CacheStatsSnapshot {
        let cap = live_cap.min(MAX_META_CACHE_BYTES);
        if cap == 0 {
            return CacheStatsSnapshot {
                max_bytes: 0,
                ..CacheStatsSnapshot::default()
            };
        }
        let Ok(guard) = self.inner.read() else {
            return CacheStatsSnapshot::default();
        };
        CacheStatsSnapshot {
            entries: (guard.tier1.len() + guard.tier2.len()) as u64,
            bytes: guard.tier1.weight().saturating_add(guard.tier2.weight()),
            max_bytes: guard.cap_bytes,
            hits: self.hits.load(Ordering::Relaxed),
            misses: self.misses.load(Ordering::Relaxed),
            evictions: self.evictions.load(Ordering::Relaxed),
        }
    }
}

/// Per-execution policy for Tier 2 immutable HTTP metadata caching.
#[derive(Clone)]
pub struct ObjectCachePolicy {
    pub cache: Arc<MetaCache>,
    pub repo_uri: Arc<str>,
    pub max_bytes: u64,
    /// `Some(snapshot_id)` only for `Version::Snapshot(id)`. `None` for
    /// `Version::Main` guarantees `/repo` is always fetched live.
    pub explicit_snapshot: Option<Arc<str>>,
}

impl std::fmt::Debug for ObjectCachePolicy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ObjectCachePolicy")
            .field("max_bytes", &self.max_bytes)
            .field("explicit_snapshot", &self.explicit_snapshot.is_some())
            .finish_non_exhaustive()
    }
}
