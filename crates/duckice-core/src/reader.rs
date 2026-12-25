//! Bounded read pipeline: coordinates → block plan → decoded rows (T024).
//!
//! The reader drives one execution. It shares the Icechunk store opened by
//! [`crate::session`], plans unique logical chunk tasks with [`crate::blocks`]
//! and decodes each task once through zarrs' sharding partial decoder, so a
//! request only fetches the inner-chunk byte ranges it needs (Range requests
//! through the instrumented `HttpStore`). Every decoded buffer is accounted
//! against a 128 MiB per-execution budget and every tracked task runs under
//! the database-wide decode permits.

use std::collections::BTreeMap;
use std::fmt;
use std::future::Future;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;
use zarrs::array::{Array, CodecOptions};
use zarrs::storage::AsyncReadableStorageTraits;
use zarrs_chunk_grid::ArraySubset;

use crate::array::{ArrayShape, DataArray, LayoutError};
use crate::blocks::{
    chunks_per_shard, minimum_block_point_bytes, plan_blocks_with_budget, table_bytes, BlockError,
    BlockPlan, BlockSelection, GridPoint, GridShape,
};
use crate::coordinates::{
    matching_lead_times, select_init_time, validate_latitude, validate_longitude, Axis, BBox,
    CoordinateError, LeadTimeMatch, MatchMode, ValidatedAxis,
};
use crate::membership::{
    build_point_membership_with_budget, MembershipError, MAX_MEMBERSHIP_BYTES,
};
use crate::runtime::{Execution, RuntimeError};
use crate::session::{redact, OpenRepository, SessionError, Version};

mod statistical;

/// Decoded variable bytes plus buffers may not exceed this per execution.
pub const MAX_DECODE_BUFFER_BYTES: u64 = 128 * 1024 * 1024;

/// Request-level error: the union of every upstream error with its FFI code.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReaderError {
    Session(SessionError),
    Layout(LayoutError),
    Coordinates(CoordinateError),
    Blocks(BlockError),
    Runtime(String),
    /// Code 9: the decode/buffer budget was exceeded.
    Budget(String),
}

impl ReaderError {
    pub fn code(&self) -> u32 {
        match self {
            Self::Session(error) => error.code(),
            Self::Layout(_) => 6,
            Self::Coordinates(error) => error.code(),
            Self::Blocks(BlockError::Budget) => 9,
            Self::Blocks(_) => 7,
            Self::Runtime(_) => 9,
            Self::Budget(_) => 9,
        }
    }
}

impl fmt::Display for ReaderError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Session(error) => write!(formatter, "{error}"),
            Self::Layout(error) => write!(formatter, "{error}"),
            Self::Coordinates(error) => write!(formatter, "{error}"),
            Self::Blocks(error) => write!(formatter, "selection cannot be planned: {error}"),
            Self::Runtime(message) => write!(formatter, "{message}"),
            Self::Budget(message) => write!(formatter, "resource budget exceeded: {message}"),
        }
    }
}

impl std::error::Error for ReaderError {}

impl From<SessionError> for ReaderError {
    fn from(error: SessionError) -> Self {
        Self::Session(error)
    }
}
impl From<LayoutError> for ReaderError {
    fn from(error: LayoutError) -> Self {
        Self::Layout(error)
    }
}
impl From<CoordinateError> for ReaderError {
    fn from(error: CoordinateError) -> Self {
        Self::Coordinates(error)
    }
}
impl From<BlockError> for ReaderError {
    fn from(error: BlockError) -> Self {
        Self::Blocks(error)
    }
}
impl From<RuntimeError> for ReaderError {
    fn from(error: RuntimeError) -> Self {
        Self::Runtime(error.to_string())
    }
}
impl From<MembershipError> for ReaderError {
    fn from(error: MembershipError) -> Self {
        Self::Budget(error.to_string())
    }
}

/// Station metadata preserved alongside resolved source coordinates.
#[derive(Clone, Debug, PartialEq)]
pub struct PointMeta {
    pub id: String,
    pub requested_lat: f64,
    pub requested_lon: f64,
}

/// Spatial selection accepted by [`MultiReader`].
#[derive(Clone, Debug, PartialEq)]
pub enum MultiSelection {
    Point {
        lat: f64,
        lon: f64,
        mode: MatchMode,
    },
    Bbox(BBox),
    Regions {
        membership: crate::membership::Membership,
        region_ids: Vec<String>,
    },
    Points {
        points: Vec<PointMeta>,
        mode: MatchMode,
    },
}

/// Query parameters for multi-variable and/or batch-point columnar reads.
#[derive(Clone, Debug)]
pub struct MultiReadQuery<'a> {
    pub variables: &'a [String],
    pub statistic: Option<&'a str>,
    pub statistics: &'a [String],
    pub projected_var_mask: Option<u64>,
    pub init_micros: i64,
    pub min_lead_sec: i64,
    pub max_lead_sec: i64,
    pub selection: &'a MultiSelection,
    pub meta_cache: Option<Arc<crate::cache::MetaCache>>,
    pub meta_cache_bytes: u64,
    pub tile_cache: Option<crate::tile_cache::TileCache>,
}

/// Dense columnar result buffer produced by [`MultiReader::read_all`].
///
/// Avoids per-row heap allocations: each variable owns one contiguous
/// `Vec<f32>` of length `row_count` and one validity bitmap (`1` = valid) of
/// length `row_count.div_ceil(8)`.
#[derive(Clone, Debug, PartialEq)]
pub struct ColumnarResult {
    pub repo_uri: String,
    pub snapshot_id: String,
    pub variables: Vec<String>,
    pub units: Vec<Option<String>>,
    pub init_micros: i64,
    pub row_count: usize,
    pub lead_time_sec: Vec<i64>,
    pub valid_time_micros: Vec<i64>,
    pub latitude: Vec<f64>,
    pub longitude: Vec<f64>,
    pub region_ids: Vec<String>,
    pub points: Vec<PointMeta>,
    /// Index into `region_ids` (for `Regions`) or `points` (for `Points`); empty otherwise.
    pub entity_indices: Vec<u32>,
    /// Per-variable value columns, each of length `row_count`.
    pub values: Vec<Vec<f32>>,
    /// Per-variable validity bitmaps (1 = valid), each `row_count.div_ceil(8)` bytes.
    pub validities: Vec<Vec<u8>>,
    /// Per-batch statistic label when `statistics := [...]` is active (emitted as CONSTANT column).
    pub statistic: Option<String>,
}

/// Precomputed chunk byte offset and output row range for O(1) scatter
/// during statistical layer decode (eliminates per-point binary search).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct StatisticalPoint {
    pub(crate) byte_offset: usize,
    pub(crate) row_start: u32,
    pub(crate) row_end: u32,
}

/// Shared execution-scoped byte budget with async release notifications so
/// `duckice_release_batch` immediately unblocks the streaming ring.
#[derive(Debug)]
pub struct BudgetTracker {
    used: AtomicU64,
    peak: AtomicU64,
    limit: u64,
    notify: Notify,
}

impl BudgetTracker {
    pub fn new(limit: u64) -> Arc<Self> {
        Arc::new(Self {
            used: AtomicU64::new(0),
            peak: AtomicU64::new(0),
            limit,
            notify: Notify::new(),
        })
    }

    pub fn try_reserve(self: &Arc<Self>, bytes: u64) -> Option<BudgetLease> {
        self.reserve_raw(bytes)?;
        Some(BudgetLease {
            inner: Arc::new(BudgetLeaseInner {
                tracker: Arc::clone(self),
                bytes: AtomicU64::new(bytes),
            }),
        })
    }

    fn reserve_raw(&self, bytes: u64) -> Option<()> {
        let mut cur = self.used.load(Ordering::Acquire);
        loop {
            let next = cur.checked_add(bytes)?;
            if next > self.limit {
                return None;
            }
            match self
                .used
                .compare_exchange_weak(cur, next, Ordering::AcqRel, Ordering::Acquire)
            {
                Ok(_) => {
                    self.peak.fetch_max(next, Ordering::AcqRel);
                    return Some(());
                }
                Err(actual) => cur = actual,
            }
        }
    }

    fn release(&self, bytes: u64) {
        if bytes > 0 {
            self.used.fetch_sub(bytes, Ordering::AcqRel);
            self.notify.notify_waiters();
        }
    }

    pub fn notified(&self) -> tokio::sync::futures::Notified<'_> {
        self.notify.notified()
    }

    pub fn peak(&self) -> u64 {
        self.peak.load(Ordering::Acquire)
    }

    pub fn used(&self) -> u64 {
        self.used.load(Ordering::Acquire)
    }
}

/// Cloneable lease keeping its reserved bytes charged until the last clone
/// (for example across DuckDB batches referencing one window) is dropped.
#[derive(Clone, Debug)]
pub struct BudgetLease {
    inner: Arc<BudgetLeaseInner>,
}

impl BudgetLease {
    pub fn try_add(&self, extra: u64) -> Result<(), ReaderError> {
        if self.inner.tracker.reserve_raw(extra).is_none() {
            return Err(ReaderError::Budget(
                "zstd window exceeds decode buffer budget".into(),
            ));
        }
        self.inner.bytes.fetch_add(extra, Ordering::AcqRel);
        Ok(())
    }
}

#[derive(Debug)]
struct BudgetLeaseInner {
    tracker: Arc<BudgetTracker>,
    bytes: AtomicU64,
}

impl Drop for BudgetLeaseInner {
    fn drop(&mut self) {
        self.tracker.release(self.bytes.load(Ordering::Acquire));
    }
}

struct PlannedVariable<S>
where
    S: AsyncReadableStorageTraits + 'static,
{
    data: Arc<DataArray<S>>,
    shape: GridShape,
    chunk_shape: GridShape,
    projected: bool,
    statistical_layer: Option<crate::statistic::Layer>,
    /// Indexed by `[stat_pos][lead_pos]` for statistical layers; empty if unprojected or native.
    layer_sources: Vec<Vec<crate::statistic::LayerSource>>,
    decode_scratch_bytes: u64,
    spatial_points: Arc<[StatisticalPoint]>,
    blocks: BlockPlan,
}

/// A native subset is dense. A statistical layer yields only the selected
/// points, in the same order as the block task's point slots.
struct DenseSubset {
    lat_start: u64,
    lon_start: u64,
    row_stride: usize,
    lead_stride: usize,
}

/// The source points in grid order and the rows that each point contributes
/// to every lead. Entity indices and offsets are only needed for attribution.
#[derive(Default)]
struct SpatialPlan {
    points: Vec<GridPoint>,
    offsets: Vec<usize>,
    latitude: Vec<f64>,
    longitude: Vec<f64>,
    entities: Vec<u32>,
}

impl SpatialPlan {
    fn bytes(
        point_count: usize,
        rows_per_lead: usize,
        attributed: bool,
    ) -> Result<u64, BlockError> {
        let point_bytes = table_bytes::<GridPoint>(point_count)?;
        let coord_bytes = table_bytes::<[f64; 2]>(rows_per_lead)?;
        let entity_bytes = if attributed {
            table_bytes::<usize>(point_count)?
                .checked_add(table_bytes::<u32>(rows_per_lead)?)
                .ok_or(BlockError::Budget)?
        } else {
            0
        };
        point_bytes
            .checked_add(coord_bytes)
            .and_then(|bytes| bytes.checked_add(entity_bytes))
            .ok_or(BlockError::Budget)
    }

    fn accounted_bytes(&self) -> Result<u64, BlockError> {
        Self::bytes(
            self.points.len(),
            self.latitude.len(),
            !self.offsets.is_empty(),
        )
    }

    fn with_capacity(point_count: usize, rows_per_lead: usize, attributed: bool) -> Self {
        Self {
            points: Vec::with_capacity(point_count),
            offsets: if attributed {
                Vec::with_capacity(point_count)
            } else {
                Vec::new()
            },
            latitude: Vec::with_capacity(rows_per_lead),
            longitude: Vec::with_capacity(rows_per_lead),
            entities: if attributed {
                Vec::with_capacity(rows_per_lead)
            } else {
                Vec::new()
            },
        }
    }

    fn select(
        selection: &MultiSelection,
        latitude: ValidatedAxis<'_>,
        longitude: ValidatedAxis<'_>,
        has_leads: bool,
        max_bytes: u64,
    ) -> Result<Self, ReaderError> {
        let resolved_point = |lat, lon, mode| -> Result<(u64, u64), CoordinateError> {
            let row = latitude.select(lat, mode)?;
            let col = longitude.select(lon, mode)?;
            Ok((row as u64, col as u64))
        };
        let lats = latitude.values();
        let lons = longitude.values();
        match selection {
            MultiSelection::Point { lat, lon, mode } => {
                let (row, col) = resolved_point(*lat, *lon, *mode)?;
                if !has_leads {
                    return Ok(Self::default());
                }
                max_bytes
                    .checked_sub(Self::bytes(1, 1, false)?)
                    .ok_or(BlockError::Budget)?;
                Ok(Self {
                    points: vec![GridPoint::new(row, col)],
                    latitude: vec![lats[row as usize]],
                    longitude: vec![lons[col as usize]],
                    ..Self::default()
                })
            }
            MultiSelection::Bbox(bbox) if has_leads => {
                let Some(rows) = latitude.range(bbox.south(), bbox.north()) else {
                    return Ok(Self::default());
                };
                let columns = longitude.ranges(bbox.west(), bbox.east());
                let point_count = rows
                    .len()
                    .checked_mul(columns.clone().map(|span| span.len()).sum())
                    .ok_or(BlockError::Budget)?;
                let spatial_bytes = Self::bytes(point_count, point_count, false)?;
                let planner_bytes = minimum_block_point_bytes(point_count)?;
                max_bytes
                    .checked_sub(spatial_bytes)
                    .and_then(|bytes| bytes.checked_sub(planner_bytes))
                    .ok_or(BlockError::Budget)?;
                let mut spatial = Self::with_capacity(point_count, point_count, false);
                for row in rows {
                    for col in columns.clone().flatten() {
                        spatial.points.push(GridPoint::new(row as u64, col as u64));
                        spatial.latitude.push(lats[row]);
                        spatial.longitude.push(lons[col]);
                    }
                }
                Ok(spatial)
            }
            MultiSelection::Regions { membership, .. } if has_leads => {
                Self::attributed(&membership.points, lats, lons, max_bytes)
            }
            MultiSelection::Points { points, mode } => {
                let mut indices = points
                    .iter()
                    .map(|point| resolved_point(point.requested_lat, point.requested_lon, *mode));
                if !has_leads {
                    indices.try_for_each(|index| index.map(|_| ()))?;
                    return Ok(Self::default());
                }
                let resolved_bytes = table_bytes::<(u64, u64)>(points.len())?;
                let membership_budget = max_bytes
                    .checked_sub(resolved_bytes)
                    .ok_or(BlockError::Budget)?;
                let mut resolved = Vec::with_capacity(points.len());
                for index in indices {
                    resolved.push(index?);
                }
                let membership = build_point_membership_with_budget(&resolved, membership_budget)?;
                drop(resolved);
                let attribution_budget = max_bytes
                    .checked_sub(membership.accounted_bytes())
                    .ok_or(BlockError::Budget)?;
                Self::attributed(&membership.points, lats, lons, attribution_budget)
            }
            MultiSelection::Bbox(_) | MultiSelection::Regions { .. } => Ok(Self::default()),
        }
    }

    fn attributed(
        points: &BTreeMap<(u64, u64), Vec<u32>>,
        latitude: &[f64],
        longitude: &[f64],
        max_bytes: u64,
    ) -> Result<Self, ReaderError> {
        let rows_per_lead = points
            .values()
            .try_fold(0usize, |rows, ids| rows.checked_add(ids.len()))
            .ok_or(BlockError::Budget)?;
        max_bytes
            .checked_sub(Self::bytes(points.len(), rows_per_lead, true)?)
            .ok_or(BlockError::Budget)?;
        let mut spatial = Self::with_capacity(points.len(), rows_per_lead, true);
        for (&(row, col), ids) in points {
            spatial.points.push(GridPoint::new(row, col));
            spatial.offsets.push(spatial.entities.len());
            spatial
                .latitude
                .extend(std::iter::repeat_n(latitude[row as usize], ids.len()));
            spatial
                .longitude
                .extend(std::iter::repeat_n(longitude[col as usize], ids.len()));
            spatial.entities.extend_from_slice(ids);
        }
        Ok(spatial)
    }

    fn point_rows(&self, point: GridPoint) -> Option<std::ops::Range<usize>> {
        let pos = self.points.binary_search(&point).ok()?;
        if self.offsets.is_empty() {
            Some(pos..pos + 1)
        } else {
            let end = self
                .offsets
                .get(pos + 1)
                .copied()
                .unwrap_or(self.latitude.len());
            Some(self.offsets[pos]..end)
        }
    }
}

/// Multi-variable / batch-point reader sharing one repository open and one
/// read of all four coordinate arrays.
pub struct MultiReader<S>
where
    S: AsyncReadableStorageTraits + 'static,
{
    variables: Vec<PlannedVariable<S>>,
    repo_uri: String,
    snapshot_id: String,
    init_index: u64,
    init_micros: i64,
    leads: Vec<LeadTimeMatch>,
    spatial: SpatialPlan,
    row_count: usize,
    region_ids: Vec<String>,
    points: Vec<PointMeta>,
    statistic_labels: Vec<String>,
    statistic_indices: Vec<u64>,
    emit_statistic_in_batch: bool,
    projected_var_count: usize,
    max_decode_work_bytes: u64,
    projected_buffer_bytes: u64,
    session: Option<Arc<icechunk::session::Session>>,
    transport_execution: Option<crate::transport::ExecutionContext>,
    tile_cache: Option<crate::tile_cache::TileCache>,
}

impl<S> MultiReader<S>
where
    S: AsyncReadableStorageTraits + 'static,
{
    pub async fn plan(
        repo: &OpenRepository,
        store: Arc<S>,
        query: &MultiReadQuery<'_>,
    ) -> Result<Self, ReaderError> {
        Self::plan_inner(repo, store, query, None, false).await
    }

    pub async fn plan_streaming(
        repo: &OpenRepository,
        store: Arc<S>,
        query: &MultiReadQuery<'_>,
    ) -> Result<Self, ReaderError> {
        Self::plan_inner(repo, store, query, None, true).await
    }

    pub async fn plan_with_axes(
        repo: &OpenRepository,
        store: Arc<S>,
        query: &MultiReadQuery<'_>,
        axes: &GridAxes,
    ) -> Result<Self, ReaderError> {
        Self::plan_inner(repo, store, query, Some(axes), false).await
    }

    pub async fn plan_with_axes_streaming(
        repo: &OpenRepository,
        store: Arc<S>,
        query: &MultiReadQuery<'_>,
        axes: &GridAxes,
    ) -> Result<Self, ReaderError> {
        Self::plan_inner(repo, store, query, Some(axes), true).await
    }

    async fn plan_inner(
        repo: &OpenRepository,
        store: Arc<S>,
        query: &MultiReadQuery<'_>,
        predecoded_axes: Option<&GridAxes>,
        streaming: bool,
    ) -> Result<Self, ReaderError> {
        if query.variables.is_empty() {
            return Err(LayoutError::new("", "at least one variable is required").into());
        }
        if query.statistic.is_some() && !query.statistics.is_empty() {
            return Err(LayoutError::new("", "statistic and statistics are mutually exclusive").into());
        }
        let requested_stats: Vec<String> = if !query.statistics.is_empty() {
            query.statistics.to_vec()
        } else if let Some(s) = query.statistic {
            vec![s.to_owned()]
        } else {
            Vec::new()
        };
        let has_statistic = !requested_stats.is_empty();
        let emit_statistic_in_batch = !query.statistics.is_empty();
        let stat_selector = has_statistic.then_some("statistic");
        let (lat_name, lon_name) = spatial_names(stat_selector);
        let repo_uri_base = repo.repo_uri().strip_suffix('/').unwrap_or(repo.repo_uri());
        let snapshot_id_str = repo.snapshot_id().to_string();
        let axes_cache_key = crate::cache::Tier1Key::Axes {
            repo_uri: Arc::from(repo_uri_base),
            snapshot_id: Arc::from(snapshot_id_str.as_str()),
            statistical: has_statistic,
        };
        let cached_axes = query
            .meta_cache
            .as_ref()
            .filter(|_| query.meta_cache_bytes > 0)
            .and_then(|c| c.get_axes(query.meta_cache_bytes, &axes_cache_key));

        let (
            init_shape,
            lead_shape,
            lat_shape,
            lon_shape,
            stat_shape_opt,
            stat_labels_opt,
            lat_values,
            lon_values,
            init_values_cached,
            lead_values_cached,
            init_arr_opt,
            lead_arr_opt,
        ) = if let Some(cached) = cached_axes {
            (
                cached.init_shape.clone(),
                cached.lead_shape.clone(),
                cached.lat_shape.clone(),
                cached.lon_shape.clone(),
                cached.stat_shape.clone(),
                cached.stat_labels.clone(),
                cached.lat_values.to_vec(),
                cached.lon_values.to_vec(),
                Some(cached.init_values.to_vec()),
                Some(cached.lead_values.to_vec()),
                None,
                None,
            )
        } else {
            let init_fut = async {
                crate::array::open_coordinate(Arc::clone(&store), "init_time")
                    .await
                    .map_err(ReaderError::from)
            };
            let lead_fut = async {
                crate::array::open_coordinate(Arc::clone(&store), "lead_time")
                    .await
                    .map_err(ReaderError::from)
            };
            let stat_fut = async {
                if has_statistic {
                    let axis = crate::array::open_coordinate(Arc::clone(&store), "statistic").await?;
                    let mut labels = Vec::with_capacity(axis.shape.shape[0] as usize);
                    let mut seen = std::collections::HashSet::new();
                    let mut index = 0u64;
                    for chunk in 0..axis.array.chunk_grid_shape()[0] {
                        let chunk_labels: Vec<String> = axis
                            .array
                            .async_retrieve_chunk_if_exists(&[chunk])
                            .await
                            .map_err(|e| {
                                SessionError::Transport(redact(&format!(
                                    "reading statistic failed: {e}"
                                )))
                            })?
                            .ok_or_else(|| {
                                LayoutError::new(
                                    "statistic",
                                    format!("missing coordinate chunk {chunk}"),
                                )
                            })?;
                        for label in chunk_labels
                            .into_iter()
                            .take((axis.shape.shape[0] - index) as usize)
                        {
                            if label.trim().is_empty() || !seen.insert(label.clone()) {
                                return Err(LayoutError::new(
                                    "statistic",
                                    "statistic coordinate contains blank or duplicate labels",
                                )
                                .into());
                            }
                            labels.push(label);
                            index += 1;
                        }
                    }
                    Ok::<_, ReaderError>(Some((axis.shape, Arc::<[String]>::from(labels))))
                } else {
                    Ok(None)
                }
            };
            let spatial_fut = async {
                match predecoded_axes {
                    Some(axes) => Ok((
                        crate::array::ArrayShape {
                            shape: vec![axes.latitude.len() as u64],
                            dimension_names: vec![lat_name.to_owned()],
                        },
                        crate::array::ArrayShape {
                            shape: vec![axes.longitude.len() as u64],
                            dimension_names: vec![lon_name.to_owned()],
                        },
                        axes.latitude.iter().map(|(_, v)| *v).collect::<Vec<f64>>(),
                        axes.longitude.iter().map(|(_, v)| *v).collect::<Vec<f64>>(),
                    )),
                    None => {
                        let [(lat_shape, lat_values), (lon_shape, lon_values)] =
                            read_spatial_axes(&store, stat_selector).await?;
                        Ok((lat_shape, lon_shape, lat_values, lon_values))
                    }
                }
            };
            let (init, lead, stat_opt, (lat_shape, lon_shape, lat_values, lon_values)) =
                tokio::try_join!(init_fut, lead_fut, stat_fut, spatial_fut)?;
            let (stat_shape_opt, stat_labels_opt) = match stat_opt {
                Some((s, l)) => (Some(s), Some(l)),
                None => (None, None),
            };
            (
                init.shape,
                lead.shape,
                lat_shape,
                lon_shape,
                stat_shape_opt,
                stat_labels_opt,
                lat_values,
                lon_values,
                None,
                None,
                Some(init.array),
                Some(lead.array),
            )
        };

        let statistic_sel = match (stat_shape_opt.as_ref(), stat_labels_opt.as_ref()) {
            (Some(shape), Some(labels)) => {
                let mut indices = Vec::with_capacity(requested_stats.len());
                for req in &requested_stats {
                    let pos = labels
                        .iter()
                        .position(|l| l == req)
                        .ok_or_else(|| {
                            crate::coordinates::CoordinateError::from(
                                crate::coordinates::SelectionError::StatisticNotFound,
                            )
                        })?;
                    indices.push(pos as u64);
                }
                Some((shape.clone(), indices))
            }
            _ => None,
        };
        let mut coordinates = Vec::with_capacity(5);
        coordinates.push(init_shape.clone());
        let statistic_indices: Vec<u64> = match statistic_sel {
            Some((shape, indices)) => {
                coordinates.push(shape);
                indices
            }
            None => Vec::new(),
        };
        let is_statistical = !statistic_indices.is_empty();
        let latitude = ValidatedAxis::new(&lat_values, Axis::Latitude)?;
        let longitude = if is_statistical {
            ValidatedAxis::from_x(&lon_values)?
        } else {
            ValidatedAxis::new(&lon_values, Axis::Longitude)?
        };
        coordinates.extend([lead_shape.clone(), lat_shape.clone(), lon_shape.clone()]);

        let variable_count = query.variables.len();
        let var_projected: Vec<bool> = (0..variable_count)
            .map(|i| {
                query
                    .projected_var_mask
                    .is_none_or(|mask| i < 64 && (mask >> i) & 1 != 0)
            })
            .collect();
        let projected_var_count = var_projected.iter().filter(|&&p| p).count();
        let data_array_bytes = table_bytes::<DataArray<S>>(variable_count)?;
        let variable_plan_bytes = table_bytes::<PlannedVariable<S>>(variable_count)?;
        let mut remaining_task_budget = MAX_MEMBERSHIP_BYTES
            .checked_sub(data_array_bytes)
            .and_then(|bytes| bytes.checked_sub(variable_plan_bytes))
            .ok_or(BlockError::Budget)?;
        // Validate every variable against the shared coordinates concurrently
        // with reading init_time and lead_time chunks (no variable chunk reads
        // occur until all metadata checks pass — even for unprojected variables).
        let open_vars_fut = async {
            let mut set = tokio::task::JoinSet::new();
            for (idx, var_name) in query.variables.iter().enumerate() {
                let store = Arc::clone(&store);
                let name = var_name.clone();
                let coords = coordinates.clone();
                set.spawn(async move {
                    let data = crate::array::open_data(store, &name, &coords).await?;
                    Ok::<_, ReaderError>((idx, data))
                });
            }
            let mut slots: Vec<Option<DataArray<S>>> =
                (0..variable_count).map(|_| None).collect();
            while let Some(joined) = set.join_next().await {
                let (idx, data) = joined.map_err(|e| {
                    ReaderError::Session(SessionError::Transport(redact(&format!(
                        "opening variable metadata failed: {e}"
                    ))))
                })??;
                slots[idx] = Some(data);
            }
            Ok::<_, ReaderError>(
                slots
                    .into_iter()
                    .map(|item| item.expect("every variable slot populated"))
                    .collect::<Vec<_>>(),
            )
        };
        let read_init_fut = async {
            match init_values_cached {
                Some(v) => Ok(v),
                None => read_i64(init_arr_opt.as_ref().expect("init array present")).await,
            }
        };
        let read_lead_fut = async {
            match lead_values_cached {
                Some(v) => Ok(v),
                None => read_f64(lead_arr_opt.as_ref().expect("lead array present")).await,
            }
        };
        let (data_arrays, init_values, lead_values) =
            tokio::try_join!(open_vars_fut, read_init_fut, read_lead_fut)?;

        if init_arr_opt.is_some() {
            if let Some(cache) = query.meta_cache.as_ref().filter(|_| query.meta_cache_bytes > 0) {
                let mut cached = crate::cache::CachedAxes {
                    init_shape,
                    lead_shape,
                    lat_shape,
                    lon_shape,
                    stat_shape: stat_shape_opt,
                    init_values: Arc::from(init_values.as_slice()),
                    lead_values: Arc::from(lead_values.as_slice()),
                    lat_values: Arc::from(lat_values.as_slice()),
                    lon_values: Arc::from(lon_values.as_slice()),
                    stat_labels: stat_labels_opt,
                    weight_bytes: 0,
                };
                cached.weight_bytes = cached.estimated_bytes();
                cache.insert_axes(query.meta_cache_bytes, axes_cache_key, Arc::new(cached));
            }
        }

        let init_match = select_init_time(&init_values, query.init_micros)?;
        let matched_leads =
            matching_lead_times(&lead_values, query.min_lead_sec, query.max_lead_sec)?;
        let lead_count = matched_leads
            .clone()
            .try_fold(0usize, |count, lead| lead.map(|_| count + 1))?;
        let lead_bytes = table_bytes::<LeadTimeMatch>(lead_count)?;
        let input_lead_bytes = table_bytes::<u64>(lead_count)?;
        remaining_task_budget = remaining_task_budget
            .checked_sub(lead_bytes)
            .and_then(|bytes| bytes.checked_sub(input_lead_bytes))
            .ok_or(BlockError::Budget)?;
        let (region_ids, points): (&[String], &[PointMeta]) = match query.selection {
            MultiSelection::Regions {
                membership,
                region_ids,
            } => {
                remaining_task_budget = remaining_task_budget
                    .checked_sub(membership.accounted_bytes())
                    .ok_or(BlockError::Budget)?;
                (region_ids, &[])
            }
            MultiSelection::Points { points, .. } => (&[], points),
            _ => (&[], &[]),
        };
        let spatial = SpatialPlan::select(
            query.selection,
            latitude,
            longitude,
            lead_count != 0,
            remaining_task_budget,
        )?;
        remaining_task_budget = remaining_task_budget
            .checked_sub(spatial.accounted_bytes()?)
            .ok_or(BlockError::Budget)?;
        let row_count = lead_count
            .checked_mul(spatial.latitude.len())
            .ok_or_else(|| ReaderError::Budget("row count overflow".into()))?;
        let active_leads = if row_count == 0 { 0 } else { lead_count };
        if is_statistical {
            let total_layers = active_leads
                .checked_mul(statistic_indices.len())
                .ok_or(BlockError::Budget)?;
            remaining_task_budget = statistical::reserve_layer_size_tables(
                remaining_task_budget,
                total_layers,
                projected_var_count,
            )?;
        }
        let mut leads = Vec::with_capacity(active_leads);
        let mut lead_indices = Vec::with_capacity(active_leads);
        for lead_match in matched_leads.take(active_leads) {
            let lead_match = lead_match?;
            lead_indices.push(lead_match.index as u64);
            leads.push(lead_match);
        }
        drop(lead_values);
        drop(lat_values);
        drop(lon_values);

        let repo_uri = repo.repo_uri().to_owned();
        let snapshot_id = repo.snapshot_id().to_string();
        let rows_per_lead = spatial.latitude.len();
        let var_meta: Vec<(String, Option<String>)> = data_arrays
            .iter()
            .map(|data| (data.name.clone(), data.units.clone()))
            .collect();
        let estimate_for_leads = |window_lead_count: usize| -> Result<u64, ReaderError> {
            let window_rows = window_lead_count
                .checked_mul(rows_per_lead)
                .ok_or_else(|| ReaderError::Budget("row count overflow".into()))?;
            ResultLayout {
                row_count: window_rows,
                repo_uri: &repo_uri,
                snapshot_id: &snapshot_id,
                region_ids,
                points,
                projected_var_count,
            }
            .estimate(
                var_meta
                    .iter()
                    .map(|(name, units)| (name.as_str(), units.as_deref())),
                &spatial.entities,
            )
        };
        let stream_statistical = streaming && is_statistical && row_count > 0;
        let full_result_bytes = if stream_statistical {
            0
        } else {
            estimate_for_leads(lead_count)?
        };

        let mut planned_vars = Vec::with_capacity(variable_count);
        let mut max_decode_work_bytes = 0;
        let mut projected_buffer_bytes = if stream_statistical {
            0
        } else {
            check_decode_budget(full_result_bytes, max_decode_work_bytes)?
        };
        let mut var_shapes = Vec::with_capacity(variable_count);
        let mut resolve_set = tokio::task::JoinSet::new();
        for (idx, data) in data_arrays.into_iter().enumerate() {
            let projected = var_projected[idx];
            // A selected statistic is constant within each emitted batch. The
            // planner only needs the other four axes, with physical indices kept unchanged.
            let shape = match data.array.shape() {
                &[init, _, lead, y, x] => GridShape::new(init, lead, y, x),
                lengths => GridShape::from_slice(lengths)
                    .ok_or_else(|| LayoutError::new(&data.name, "invalid forecast shape"))?,
            };
            let outer = chunk_shape_of(&data)?;
            let statistical_layer = is_statistical.then_some(data.layer).flatten();
            if statistical_layer.is_some() && projected && active_leads > 0 {
                for (stat_pos, &stat_index) in statistic_indices.iter().enumerate() {
                    let session = repo.session();
                    let repo_uri_arg = repo_uri.clone();
                    let snap_arg = snapshot_id.clone();
                    let is_wn3 = repo.is_wn3();
                    let name = data.name.clone();
                    let init_index = init_match.index as u64;
                    let leads = lead_indices.clone();
                    let meta_cache = query.meta_cache.clone();
                    let meta_cache_bytes = query.meta_cache_bytes;
                    resolve_set.spawn(async move {
                        let sources = crate::statistic::resolve_layers_cached(
                            session.as_ref(),
                            &repo_uri_arg,
                            &snap_arg,
                            is_wn3,
                            &name,
                            outer,
                            init_index,
                            stat_index,
                            &leads,
                            meta_cache.as_ref(),
                            meta_cache_bytes,
                        )
                        .await?;
                        Ok::<_, ReaderError>((idx, stat_pos, sources))
                    });
                }
            }
            var_shapes.push((data, shape, outer, statistical_layer, projected));
        }
        let mut resolved_sources: Vec<Vec<Vec<crate::statistic::LayerSource>>> = (0..variable_count)
            .map(|idx| {
                if is_statistical && var_projected[idx] && active_leads > 0 {
                    vec![Vec::new(); statistic_indices.len()]
                } else {
                    Vec::new()
                }
            })
            .collect();
        while let Some(joined) = resolve_set.join_next().await {
            let (idx, stat_pos, sources) = joined.map_err(|e| {
                ReaderError::Session(SessionError::Transport(redact(&format!(
                    "resolving statistical layer manifest failed: {e}"
                ))))
            })??;
            resolved_sources[idx][stat_pos] = sources;
        }
        for ((data, shape, outer, statistical_layer, projected), layer_sources) in
            var_shapes.into_iter().zip(resolved_sources)
        {
            if is_statistical {
                if !projected || row_count == 0 {
                    planned_vars.push(PlannedVariable {
                        data: Arc::new(data),
                        shape,
                        chunk_shape: outer,
                        projected,
                        statistical_layer,
                        layer_sources: Vec::new(),
                        decode_scratch_bytes: 0,
                        spatial_points: Arc::from([]),
                        blocks: BlockPlan {
                            tasks: Vec::new(),
                            shards: Vec::new(),
                        },
                    });
                    continue;
                }
                let decode_scratch_bytes =
                    crate::statistic::decode_scratch_bytes(outer, spatial.points.len())?;
                // Streaming Zstd holds only `decode_scratch_bytes` (3.5 MiB +
                // selected point output), not the full compressed layer.
                let decode_work_bytes = decode_scratch_bytes;
                max_decode_work_bytes = max_decode_work_bytes.max(decode_work_bytes);
                if !stream_statistical {
                    projected_buffer_bytes =
                        check_decode_budget(full_result_bytes, max_decode_work_bytes)?;
                }
                // Statistical layers have one global spatial chunk `[1, 1, y, x]`,
                // so planning one lead yields the canonical chunk-ordered point slots
                // without duplicating them across every lead. Precompute byte offsets
                // and output row ranges once for O(1) scatter during decode.
                let single_lead = [lead_indices[0]];
                let single_plan = plan_variable_blocks(
                    &BlockSelection {
                        shape,
                        chunk_shape: outer,
                        init_index: init_match.index as u64,
                        lead_indices: &single_lead,
                        points: &spatial.points,
                        shard_shape: None,
                    },
                    &mut remaining_task_budget,
                )?;
                debug_assert_eq!(single_plan.tasks.len(), 1);
                let stride_lon = outer.longitude;
                let pts: Vec<StatisticalPoint> = single_plan
                    .tasks
                    .into_iter()
                    .next()
                    .map(|task| {
                        task.points
                            .into_iter()
                            .map(|pt| {
                                let byte_offset =
                                    (pt.local_lat * stride_lon + pt.local_lon) as usize * 4;
                                let range = spatial.point_rows(pt.source).ok_or(
                                    BlockError::PointOutOfRange {
                                        point: pt.source,
                                        shape,
                                    },
                                )?;
                                let row_start = u32::try_from(range.start).map_err(|_| {
                                    ReaderError::Budget("row offset overflow".into())
                                })?;
                                let row_end = u32::try_from(range.end).map_err(|_| {
                                    ReaderError::Budget("row offset overflow".into())
                                })?;
                                Ok::<_, ReaderError>(StatisticalPoint {
                                    byte_offset,
                                    row_start,
                                    row_end,
                                })
                            })
                            .collect::<Result<Vec<_>, _>>()
                    })
                    .transpose()?
                    .unwrap_or_default();
                let spatial_points: Arc<[StatisticalPoint]> = Arc::from(pts);
                planned_vars.push(PlannedVariable {
                    data: Arc::new(data),
                    shape,
                    chunk_shape: outer,
                    projected,
                    statistical_layer,
                    layer_sources,
                    decode_scratch_bytes,
                    spatial_points,
                    blocks: BlockPlan {
                        tasks: Vec::new(),
                        shards: Vec::new(),
                    },
                });
            } else {
                let inner = shard_shape_of(&data)?;
                let chunk_shape = inner.unwrap_or(outer);
                let shard_shape = inner.map(|_| outer);
                if !projected {
                    planned_vars.push(PlannedVariable {
                        data: Arc::new(data),
                        shape,
                        chunk_shape,
                        projected: false,
                        statistical_layer: None,
                        layer_sources: Vec::new(),
                        decode_scratch_bytes: 0,
                        spatial_points: Arc::from([]),
                        blocks: BlockPlan {
                            tasks: Vec::new(),
                            shards: Vec::new(),
                        },
                    });
                    continue;
                }
                let bytes = if row_count == 0 {
                    0
                } else {
                    // Native codecs can hold the logical chunk, a subset and a
                    // scratch copy. Sharded decoding also holds the shard index.
                    let chunk_bytes = checked_grid_bytes(chunk_shape, 3 * size_of::<f32>() as u64)?;
                    let index_bytes = shard_shape
                        .map(|shard| {
                            checked_grid_bytes(chunks_per_shard(chunk_shape, shard)?, 3 * 16)
                        })
                        .transpose()?
                        .unwrap_or(0);
                    chunk_bytes
                        .checked_add(index_bytes)
                        .ok_or_else(|| ReaderError::Budget("decoder buffer size overflow".into()))?
                };
                max_decode_work_bytes = max_decode_work_bytes.max(bytes);
                projected_buffer_bytes =
                    check_decode_budget(full_result_bytes, max_decode_work_bytes)?;
                let blocks = plan_variable_blocks(
                    &BlockSelection {
                        shape,
                        chunk_shape,
                        init_index: init_match.index as u64,
                        lead_indices: &lead_indices,
                        points: &spatial.points,
                        shard_shape,
                    },
                    &mut remaining_task_budget,
                )?;
                planned_vars.push(PlannedVariable {
                    data: Arc::new(data),
                    shape,
                    chunk_shape,
                    projected: true,
                    statistical_layer: None,
                    layer_sources: Vec::new(),
                    decode_scratch_bytes: 0,
                    spatial_points: Arc::from([]),
                    blocks,
                });
            }
        }

        if stream_statistical {
            let layout = ResultLayout {
                row_count,
                repo_uri: &repo_uri,
                snapshot_id: &snapshot_id,
                region_ids,
                points,
                projected_var_count,
            };
            let overhead = layout.estimate_overhead(
                var_meta
                    .iter()
                    .map(|(name, units)| (name.as_str(), units.as_deref())),
                &spatial.entities,
            )?;
            let one_lead =
                layout.estimate_per_lead(rows_per_lead, projected_var_count, &spatial.entities)?;
            let min_result = overhead
                .checked_add(one_lead)
                .ok_or_else(|| ReaderError::Budget("result buffer size overflow".into()))?;
            projected_buffer_bytes = check_decode_budget(min_result, max_decode_work_bytes)?;
        }

        let total_rows = if is_statistical {
            row_count
                .checked_mul(statistic_indices.len())
                .ok_or_else(|| ReaderError::Budget("row count overflow".into()))?
        } else {
            row_count
        };

        Ok(Self {
            variables: planned_vars,
            repo_uri,
            snapshot_id,
            init_index: init_match.index as u64,
            init_micros: query.init_micros,
            leads,
            spatial,
            row_count: total_rows,
            region_ids: region_ids.to_vec(),
            points: points.to_vec(),
            statistic_labels: requested_stats,
            statistic_indices,
            emit_statistic_in_batch,
            projected_var_count,
            max_decode_work_bytes,
            projected_buffer_bytes,
            session: Some(repo.session()),
            transport_execution: Some(repo.execution().clone()),
            tile_cache: query.tile_cache.clone(),
        })
    }

    /// The (index, value) pairs of the latitude and longitude axes, using Tier 1 cache when enabled.
    pub async fn read_axes_cached(
        repo_uri: &str,
        snapshot_id: &str,
        store: &Arc<S>,
        statistic: Option<&str>,
        meta_cache: Option<&Arc<crate::cache::MetaCache>>,
        meta_cache_bytes: u64,
    ) -> Result<GridAxes, ReaderError> {
        if let Some(cache) = meta_cache.filter(|_| meta_cache_bytes > 0) {
            let key = crate::cache::Tier1Key::Axes {
                repo_uri: Arc::from(repo_uri.strip_suffix('/').unwrap_or(repo_uri)),
                snapshot_id: Arc::from(snapshot_id),
                statistical: statistic.is_some(),
            };
            if let Some(axes) = cache.get_axes(meta_cache_bytes, &key) {
                return Ok(GridAxes {
                    latitude: axes
                        .lat_values
                        .iter()
                        .copied()
                        .enumerate()
                        .map(|(i, v)| (i as u64, v))
                        .collect(),
                    longitude: axes
                        .lon_values
                        .iter()
                        .copied()
                        .enumerate()
                        .map(|(i, v)| (i as u64, v))
                        .collect(),
                });
            }
        }
        Self::read_axes(store, statistic).await
    }

    /// The (index, value) pairs of the latitude and longitude axes.
    pub async fn read_axes(
        store: &Arc<S>,
        statistic: Option<&str>,
    ) -> Result<GridAxes, ReaderError> {
        let [(_, lats), (_, lons)] = read_spatial_axes(store, statistic).await?;
        validate_latitude(&lats)?;
        if statistic.is_some() {
            ValidatedAxis::from_x(&lons)?;
        } else {
            validate_longitude(&lons)?;
        }
        Ok(GridAxes {
            latitude: lats
                .into_iter()
                .enumerate()
                .map(|(i, v)| (i as u64, v))
                .collect(),
            longitude: lons
                .into_iter()
                .enumerate()
                .map(|(i, v)| (i as u64, v))
                .collect(),
        })
    }

    pub fn repo_uri(&self) -> &str {
        &self.repo_uri
    }

    pub fn snapshot_id(&self) -> &str {
        &self.snapshot_id
    }

    pub fn row_count(&self) -> usize {
        self.row_count
    }

    fn is_statistical(&self) -> bool {
        self.variables
            .first()
            .is_some_and(|v| v.statistical_layer.is_some())
    }

    fn estimate_window_bytes(&self, window_lead_count: usize) -> Result<u64, ReaderError> {
        let rows_per_lead = self.spatial.latitude.len();
        let window_rows = window_lead_count
            .checked_mul(rows_per_lead)
            .ok_or_else(|| ReaderError::Budget("row count overflow".into()))?;
        ResultLayout {
            row_count: window_rows,
            repo_uri: &self.repo_uri,
            snapshot_id: &self.snapshot_id,
            region_ids: &self.region_ids,
            points: &self.points,
            projected_var_count: self.projected_var_count,
        }
        .estimate(
            self.variables
                .iter()
                .map(|v| (v.data.name.as_str(), v.data.units.as_deref())),
            &self.spatial.entities,
        )
    }

    fn build_window(
        &self,
        leads: &[LeadTimeMatch],
        statistic_label: Option<&str>,
    ) -> Result<ColumnarResult, ReaderError> {
        let rows_per_lead = self.spatial.latitude.len();
        let window_rows = leads
            .len()
            .checked_mul(rows_per_lead)
            .ok_or_else(|| ReaderError::Budget("row count overflow".into()))?;
        let mut lead_time_sec = Vec::with_capacity(window_rows);
        let mut valid_time_micros_col = Vec::with_capacity(window_rows);
        let mut latitude = Vec::with_capacity(window_rows);
        let mut longitude = Vec::with_capacity(window_rows);
        let mut entity_indices = if self.spatial.entities.is_empty() {
            Vec::new()
        } else {
            Vec::with_capacity(window_rows)
        };
        for lead in leads {
            let valid = crate::coordinates::valid_time_micros(self.init_micros, lead.seconds)?;
            lead_time_sec.extend(std::iter::repeat_n(lead.seconds, rows_per_lead));
            valid_time_micros_col.extend(std::iter::repeat_n(valid, rows_per_lead));
            latitude.extend_from_slice(&self.spatial.latitude);
            longitude.extend_from_slice(&self.spatial.longitude);
            entity_indices.extend_from_slice(&self.spatial.entities);
        }
        Ok(ColumnarResult {
            repo_uri: self.repo_uri.clone(),
            snapshot_id: self.snapshot_id.clone(),
            variables: self.variables.iter().map(|v| v.data.name.clone()).collect(),
            units: self.variables.iter().map(|v| v.data.units.clone()).collect(),
            init_micros: self.init_micros,
            row_count: window_rows,
            lead_time_sec,
            valid_time_micros: valid_time_micros_col,
            latitude,
            longitude,
            region_ids: self.region_ids.clone(),
            points: self.points.clone(),
            entity_indices,
            values: self
                .variables
                .iter()
                .map(|v| {
                    if v.projected {
                        vec![f32::NAN; window_rows]
                    } else {
                        Vec::new()
                    }
                })
                .collect(),
            validities: self
                .variables
                .iter()
                .map(|v| {
                    if v.projected {
                        vec![0; window_rows.div_ceil(8)]
                    } else {
                        Vec::new()
                    }
                })
                .collect(),
            statistic: if self.emit_statistic_in_batch {
                statistic_label.map(str::to_owned)
            } else {
                None
            },
        })
    }

    /// Stream statistical forecasts continuously in lead order with no
    /// 24-lead barrier. Each emitted lead carries a `BudgetLease` charged
    /// against the 128 MiB budget until DuckDB releases its last batch.
    /// Native four-dimensional scans emit once with `lease = None`.
    pub async fn read_windows<E, F, Fut>(
        &self,
        execution: &Execution,
        cancel_token: Option<&CancellationToken>,
        mut emit: F,
    ) -> Result<ReadStats, E>
    where
        E: From<ReaderError>,
        F: FnMut(ColumnarResult, Option<BudgetLease>) -> Fut,
        Fut: Future<Output = Result<(), E>>,
    {
        if self.row_count == 0 {
            let mut stats = ReadStats {
                peak_buffer_bytes: self.projected_buffer_bytes,
                ..ReadStats::default()
            };
            if let Some(texec) = &self.transport_execution {
                stats.apply_transport_stats(texec.stats_snapshot());
            }
            return Ok(stats);
        }
        if !self.is_statistical() {
            let (result, stats) = self.read_all(execution).await?;
            if result.row_count > 0 {
                emit(result, None).await?;
            }
            return Ok(stats);
        }
        let mut stats = self
            .read_statistical_stream(execution, cancel_token, emit)
            .await?;
        if let Some(texec) = &self.transport_execution {
            stats.apply_transport_stats(texec.stats_snapshot());
        }
        Ok(stats)
    }

    /// Decode every planned chunk of every variable once into dense columnar
    /// buffers, enforcing the database decode permits and 128 MiB budget.
    pub async fn read_all(
        &self,
        execution: &Execution,
    ) -> Result<(ColumnarResult, ReadStats), ReaderError> {
        let mut stats = ReadStats {
            peak_buffer_bytes: self.projected_buffer_bytes,
            ..ReadStats::default()
        };
        if self.is_statistical() && self.row_count > 0 {
            let full_result_bytes = self.estimate_window_bytes(self.leads.len())?;
            let projected = check_decode_budget(full_result_bytes, self.max_decode_work_bytes)?;
            stats.peak_buffer_bytes = stats.peak_buffer_bytes.max(projected);
            let result = self
                .read_statistical_window(
                    0..self.leads.len(),
                    full_result_bytes,
                    execution,
                    None,
                    &mut stats,
                )
                .await?;
            if let Some(texec) = &self.transport_execution {
                stats.apply_transport_stats(texec.stats_snapshot());
            }
            return Ok((result, stats));
        }

        let rows_per_lead = self.spatial.latitude.len();
        let mut result = self.build_window(&self.leads, self.statistic_labels.first().map(String::as_str))?;
        let options = CodecOptions::default();

        let mut local_decode_wait_us = 0u64;
        for (var_idx, var) in self.variables.iter().enumerate() {
            if !var.projected {
                continue;
            }
            let col_values = &mut result.values[var_idx];
            let col_validity = &mut result.validities[var_idx];
            for task in &var.blocks.tasks {
                let wait_started = std::time::Instant::now();
                let _permit = execution.acquire_decode_permit().await?;
                let wait_us = wait_started.elapsed().as_micros().min(u64::MAX as u128) as u64;
                local_decode_wait_us = local_decode_wait_us.saturating_add(wait_us);
                if let Some(texec) = &self.transport_execution {
                    texec.record_decode_wait_us(wait_us);
                }
                let shape = task.shape.to_array();
                let (lat_lo, lat_hi, lon_lo, lon_hi) = task.points.iter().fold(
                    (u64::MAX, 0, u64::MAX, 0),
                    |(lat_lo, lat_hi, lon_lo, lon_hi), point| {
                        (
                            lat_lo.min(point.local_lat),
                            lat_hi.max(point.local_lat + 1),
                            lon_lo.min(point.local_lon),
                            lon_hi.max(point.local_lon + 1),
                        )
                    },
                );
                let lat_extent = lat_hi - lat_lo;
                let lon_extent = lon_hi - lon_lo;
                let extent = [1u64, shape[1], lat_extent, lon_extent];
                let elements = extent
                    .iter()
                    .try_fold(1u64, |acc, n| acc.checked_mul(*n))
                    .ok_or_else(|| ReaderError::Budget("chunk size overflow".into()))?;
                let mut offsets = task.offsets(var.chunk_shape);
                offsets[0] = self.init_index;
                offsets[2] += lat_lo;
                offsets[3] += lon_lo;
                let end: Vec<u64> = std::iter::zip(offsets, extent)
                    .map(|(o, n)| o + n)
                    .collect();
                let subset = ArraySubset::new_with_start_end_exc(offsets.to_vec(), end)
                    .map_err(|error| {
                        ReaderError::Layout(LayoutError::new(
                            &var.data.name,
                            format!("invalid chunk subset: {error}"),
                        ))
                    })?;
                let decoded: Vec<f32> = var
                    .data
                    .array
                    .async_retrieve_array_subset_opt(&subset, &options)
                    .await
                    .map_err(|error| {
                        ReaderError::Session(SessionError::Transport(redact(&format!(
                            "decoding chunk {:?} failed: {error}",
                            task.key.indices
                        ))))
                    })?;
                if decoded.len() as u64 != elements {
                    return Err(ReaderError::Layout(LayoutError::new(
                        &var.data.name,
                        format!("decoded {} elements, expected {elements}", decoded.len()),
                    )));
                }
                let dense = DenseSubset {
                    lat_start: lat_lo,
                    lon_start: lon_lo,
                    row_stride: lon_extent as usize,
                    lead_stride: (lon_extent * lat_extent) as usize,
                };
                for lead in &task.leads {
                    let lead_pos = self
                        .leads
                        .binary_search_by_key(&lead.source_index, |matched| matched.index as u64)
                        .map_err(|_| BlockError::LeadIndexOutOfRange {
                            index: lead.source_index,
                            len: var.shape.lead_time,
                        })?;
                    let row_lead_base = lead_pos * rows_per_lead;
                    for point in &task.points {
                        let index = lead.local_index as usize * dense.lead_stride
                            + (point.local_lat - dense.lat_start) as usize * dense.row_stride
                            + (point.local_lon - dense.lon_start) as usize;
                        let value = decoded[index];
                        if !crate::array::is_missing(value, &var.data.missing_values) {
                            let point_rows = self.spatial.point_rows(point.source).ok_or(
                                BlockError::PointOutOfRange {
                                    point: point.source,
                                    shape: var.shape,
                                },
                            )?;
                            for offset in point_rows {
                                let row_idx = row_lead_base + offset;
                                col_values[row_idx] = value;
                                col_validity[row_idx / 8] |= 1 << (row_idx % 8);
                            }
                        }
                    }
                }
                stats.decoded_chunks += 1;
                stats.decoded_elements += decoded.len();
            }
        }
        stats.decode_wait_ms = local_decode_wait_us / 1000;
        if let Some(texec) = &self.transport_execution {
            stats.apply_transport_stats(texec.stats_snapshot());
        }

        Ok((result, stats))
    }
}

/// Per-execution read statistics (SC-005 accounting).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ReadStats {
    /// Logical chunk tasks that were decoded (each exactly once).
    pub decoded_chunks: usize,
    /// Decoded f32 elements held for output.
    pub decoded_elements: usize,
    /// Requests dispatched through the transport during this execution.
    pub dispatched_requests: u64,
    /// Peak bytes accounted against [`MAX_DECODE_BUFFER_BYTES`].
    pub peak_buffer_bytes: u64,
    /// Compressed bytes fetched from statistical forecast layers.
    pub fetched_bytes: u64,
    /// Cumulative fetch duration across statistical layer requests (microseconds).
    pub fetch_us: u64,
    /// Cumulative decode duration across statistical layer decodes (microseconds).
    pub decode_us: u64,
    /// Peak concurrent HTTPS requests admitted for this execution.
    pub peak_in_flight_requests: u64,
    /// Number of HTTPS request timeouts observed during this execution.
    pub request_timeout_count: u64,
    /// Number of retry attempts issued for transient request failures.
    pub request_retry_count: u64,
    /// Duration of the slowest request (milliseconds).
    pub max_request_duration_ms: u64,
    /// Cumulative time spent waiting for decode permits (milliseconds).
    pub decode_wait_ms: u64,
    /// Cumulative time spent waiting on network I/O (milliseconds).
    pub network_read_ms: u64,
}

impl ReadStats {
    pub fn apply_transport_stats(&mut self, transport: crate::transport::TransportStats) {
        self.peak_in_flight_requests = transport.peak_in_flight_requests;
        self.request_timeout_count = transport.request_timeout_count;
        self.request_retry_count = transport.request_retry_count;
        self.max_request_duration_ms = transport.max_request_duration_ms;
        self.decode_wait_ms = transport.decode_wait_ms;
        self.network_read_ms = transport.network_read_ms;
    }
}

/// Pre-decoded latitude/longitude axes returned by [`MultiReader::read_axes`].
pub struct GridAxes {
    pub latitude: Vec<(u64, f64)>,
    pub longitude: Vec<(u64, f64)>,
}

struct ResultLayout<'a> {
    row_count: usize,
    repo_uri: &'a str,
    snapshot_id: &'a str,
    region_ids: &'a [String],
    points: &'a [PointMeta],
    projected_var_count: usize,
}

impl ResultLayout<'_> {
    fn estimate_overhead<'a>(
        &self,
        mut variables: impl ExactSizeIterator<Item = (&'a str, Option<&'a str>)>,
        entities: &[u32],
    ) -> Result<u64, ReaderError> {
        let overflow = || ReaderError::Budget("result buffer size overflow".into());
        let variable_count = variables.len() as u64;
        let text_bytes = |t: &str| t.len() as u64;
        let header_bytes = text_bytes(self.repo_uri)
            .checked_add(text_bytes(self.snapshot_id))
            .ok_or_else(overflow)?;
        let variable_bytes = variables
            .try_fold(0u64, |bytes, (name, units)| {
                bytes
                    .checked_add(text_bytes(name))?
                    .checked_add(units.map_or(0, text_bytes))
            })
            .ok_or_else(overflow)?;
        let entity_metadata = self
            .region_ids
            .iter()
            .map(String::as_str)
            .chain(self.points.iter().map(|point| point.id.as_str()))
            .try_fold(0u64, |bytes, id| bytes.checked_add(text_bytes(id)))
            .ok_or_else(overflow)?;
        let entity_metadata = entity_metadata
            .checked_add(
                (self.region_ids.len() as u64)
                    .checked_mul(size_of::<String>() as u64)
                    .ok_or_else(overflow)?,
            )
            .and_then(|bytes| {
                bytes.checked_add(
                    (self.points.len() as u64).checked_mul(size_of::<PointMeta>() as u64)?,
                )
            })
            .ok_or_else(overflow)?;
        let variable_headers = (size_of::<String>()
            + size_of::<Option<String>>()
            + size_of::<Vec<f32>>()
            + size_of::<Vec<u8>>()) as u64;
        let fixed_bytes = variable_headers
            .checked_mul(variable_count)
            .and_then(|bytes| bytes.checked_add(variable_bytes))
            .and_then(|bytes| bytes.checked_add(header_bytes.checked_mul(2)?))
            .and_then(|bytes| bytes.checked_add(entity_metadata.checked_mul(2)?))
            .ok_or_else(overflow)?;
        if self.row_count == 0 {
            return Ok(fixed_bytes);
        }
        let attributed = !entities.is_empty();
        let staged_rows = (self.row_count as u64)
            .min((crate::runtime::MAX_BUFFERED_BATCHES as u64) * 4096);
        let requested_coord_bytes = if self.points.is_empty() { 0u64 } else { 16 };
        let max_entity_id_len = entities
            .iter()
            .map(|&entity| {
                if self.points.is_empty() {
                    text_bytes(&self.region_ids[entity as usize])
                } else {
                    text_bytes(&self.points[entity as usize].id)
                }
            })
            .max()
            .unwrap_or(0);
        let entity_staging_per_row = if attributed {
            8u64.checked_add(max_entity_id_len).ok_or_else(overflow)?
        } else {
            0
        };
        let batch_staging_bytes = requested_coord_bytes
            .checked_add(entity_staging_per_row)
            .and_then(|per_row| per_row.checked_mul(staged_rows))
            .ok_or_else(overflow)?;
        fixed_bytes
            .checked_add(batch_staging_bytes)
            .and_then(|bytes| bytes.checked_add(4096))
            .ok_or_else(overflow)
    }

    fn estimate_per_lead(
        &self,
        rows_per_lead: usize,
        variable_count: usize,
        entities: &[u32],
    ) -> Result<u64, ReaderError> {
        let overflow = || ReaderError::Budget("result buffer size overflow".into());
        let attributed = !entities.is_empty();
        let row_bytes = 32u64 + if attributed { 4 } else { 0 };
        let columnar_bytes = (rows_per_lead as u64)
            .checked_mul(row_bytes)
            .ok_or_else(overflow)?;
        let value_bytes = (rows_per_lead as u64)
            .checked_mul(size_of::<f32>() as u64)
            .and_then(|bytes| bytes.checked_add(rows_per_lead.div_ceil(8) as u64))
            .and_then(|bytes| bytes.checked_mul(variable_count as u64))
            .ok_or_else(overflow)?;
        columnar_bytes.checked_add(value_bytes).ok_or_else(overflow)
    }

    fn estimate<'a>(
        &self,
        mut variables: impl ExactSizeIterator<Item = (&'a str, Option<&'a str>)>,
        entities: &[u32],
    ) -> Result<u64, ReaderError> {
        let overflow = || ReaderError::Budget("result buffer size overflow".into());
        let overhead = self.estimate_overhead(variables.by_ref(), entities)?;
        if self.row_count == 0 {
            return Ok(overhead);
        }
        let body = self.estimate_per_lead(self.row_count, self.projected_var_count, entities)?;
        overhead.checked_add(body).ok_or_else(overflow)
    }
}

fn plan_variable_blocks(
    selection: &BlockSelection<'_>,
    remaining_bytes: &mut u64,
) -> Result<BlockPlan, BlockError> {
    let (blocks, retained_bytes) = plan_blocks_with_budget(selection, *remaining_bytes)?;
    *remaining_bytes -= retained_bytes;
    Ok(blocks)
}

fn check_decode_budget(result_bytes: u64, decode_work_bytes: u64) -> Result<u64, ReaderError> {
    let projected_buffer_bytes = result_bytes
        .checked_add(decode_work_bytes)
        .ok_or_else(|| ReaderError::Budget("buffer size overflow".into()))?;
    if projected_buffer_bytes > MAX_DECODE_BUFFER_BYTES {
        return Err(ReaderError::Budget(format!(
            "decoding and buffering would require {projected_buffer_bytes} bytes (limit {MAX_DECODE_BUFFER_BYTES})"
        )));
    }
    Ok(projected_buffer_bytes)
}

fn spatial_names(statistic: Option<&str>) -> (&'static str, &'static str) {
    if statistic.is_some() {
        ("y", "x")
    } else {
        ("latitude", "longitude")
    }
}

async fn read_spatial_axes<S: AsyncReadableStorageTraits + 'static>(
    store: &Arc<S>,
    statistic: Option<&str>,
) -> Result<[(ArrayShape, Vec<f64>); 2], ReaderError> {
    let (lat_name, lon_name) = spatial_names(statistic);
    let (latitude, longitude) = tokio::try_join!(
        crate::array::open_coordinate(Arc::clone(store), lat_name),
        crate::array::open_coordinate(Arc::clone(store), lon_name),
    )?;
    let (lats, mut lons) = tokio::try_join!(read_f64(&latitude.array), read_f64(&longitude.array))?;
    if statistic.is_some() {
        for x in &mut lons {
            if !(0.0..360.0).contains(x) {
                return Err(LayoutError::new("x", "expected longitudes in [0,360)").into());
            }
            if *x >= 180.0 {
                *x -= 360.0;
            }
        }
    }
    Ok([(latitude.shape, lats), (longitude.shape, lons)])
}

/// Read a whole coordinate array as `i64` (init_time) or `f64`.
async fn read_i64<S: AsyncReadableStorageTraits + 'static>(
    array: &Array<S>,
) -> Result<Vec<i64>, ReaderError> {
    let n = array.shape()[0];
    let subset = ArraySubset::new_with_start_end_exc(vec![0], vec![n])
        .map_err(|e| ReaderError::Layout(LayoutError::new("init_time", e.to_string())))?;
    array
        .async_retrieve_array_subset_opt(&subset, &CodecOptions::default())
        .await
        .map_err(|error| {
            ReaderError::Session(SessionError::Transport(redact(&format!(
                "reading coordinate failed: {error}"
            ))))
        })
}

async fn read_f64<S: AsyncReadableStorageTraits + 'static>(
    array: &Array<S>,
) -> Result<Vec<f64>, ReaderError> {
    let n = array.shape()[0];
    let subset = ArraySubset::new_with_start_end_exc(vec![0], vec![n])
        .map_err(|e| ReaderError::Layout(LayoutError::new("coordinate", e.to_string())))?;
    array
        .async_retrieve_array_subset_opt(&subset, &CodecOptions::default())
        .await
        .map_err(|error| {
            ReaderError::Session(SessionError::Transport(redact(&format!(
                "reading coordinate failed: {error}"
            ))))
        })
}

/// Inner logical chunk shape of the data array (the zarr `chunk_shape`).
fn chunk_shape_of<S: AsyncReadableStorageTraits + 'static>(
    data: &DataArray<S>,
) -> Result<GridShape, ReaderError> {
    let grid = data.array.chunk_grid();
    let shape = grid
        .chunk_shape(&[0; 5][..data.array.shape().len()])
        .map_err(|e| ReaderError::Layout(LayoutError::new(&data.name, e.to_string())))?;
    let shape = shape.ok_or_else(|| {
        ReaderError::Layout(LayoutError::new(&data.name, "regular chunk grid required"))
    })?;
    if let &[_, _, _, y, x] = data.array.shape() {
        let layer = GridShape::new(1, 1, y, x);
        if !shape.iter().map(|v| v.get()).eq([1, 1, 1, y, x]) {
            return Err(LayoutError::new(
                &data.name,
                "expected one spatial layer per statistic and lead chunk",
            )
            .into());
        }
        return Ok(layer);
    }
    Ok(GridShape::from_array(std::array::from_fn(|i| {
        shape[i].get()
    })))
}

fn checked_grid_bytes(shape: GridShape, element_bytes: u64) -> Result<u64, ReaderError> {
    shape
        .to_array()
        .into_iter()
        .try_fold(element_bytes, u64::checked_mul)
        .ok_or_else(|| ReaderError::Budget("decoder buffer size overflow".into()))
}

/// Inner logical chunk shape when the physical grid addresses shards.
fn shard_shape_of<S: AsyncReadableStorageTraits + 'static>(
    data: &DataArray<S>,
) -> Result<Option<GridShape>, ReaderError> {
    let codecs = data.array.codecs();
    let metadata = codecs.create_metadatas(&zarrs::array::CodecMetadataOptions::default());
    for codec in &metadata {
        if codec.name() == "sharding_indexed" {
            let chunk_shape = codec
                .configuration()
                .and_then(|config| serde_json::to_value(config).ok())
                .and_then(|value| {
                    value
                        .get("chunk_shape")
                        .and_then(|v| v.as_array())
                        .map(|a| a.to_vec())
                })
                .ok_or_else(|| {
                    ReaderError::Layout(LayoutError::new(
                        &data.name,
                        "shard without inner chunk shape",
                    ))
                })?;
            let inner = chunk_shape
                .iter()
                .map(|size| size.as_u64())
                .collect::<Option<Vec<_>>>()
                .and_then(|sizes| GridShape::from_slice(&sizes))
                .ok_or_else(|| {
                    LayoutError::new(&data.name, "inner chunk shape must have four integer axes")
                })?;
            return Ok(Some(inner));
        }
    }
    Ok(None)
}

/// Open once, read coordinates once, validate all requested variables, and
/// decode into dense columnar buffers.
pub async fn read_multi(
    repo_uri: &str,
    version: &Version,
    execution: &crate::transport::ExecutionContext,
    runtime_execution: &Execution,
    query: &MultiReadQuery<'_>,
) -> Result<(ColumnarResult, ReadStats), ReaderError> {
    let repo = OpenRepository::open(repo_uri, version, execution).await?;
    let store = repo.store();
    let reader = MultiReader::plan(&repo, store, query).await?;
    let (result, mut stats) = reader.read_all(runtime_execution).await?;
    stats.dispatched_requests = execution.last_dispatch_sequence();
    Ok((result, stats))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reader_error_codes_follow_the_ffi_contract() {
        assert_eq!(
            ReaderError::Session(SessionError::Transport(String::new())).code(),
            4
        );
        assert_eq!(
            ReaderError::Session(SessionError::Snapshot(String::new())).code(),
            5
        );
        assert_eq!(ReaderError::Layout(LayoutError::new("v", "x")).code(), 6);
        assert_eq!(
            ReaderError::Coordinates(CoordinateError::Selection(
                crate::coordinates::SelectionError::InitTimeNotFound,
            ))
            .code(),
            7
        );
        assert_eq!(ReaderError::Budget(String::new()).code(), 9);
        assert_eq!(
            ReaderError::Runtime(RuntimeError::Closing.to_string()).code(),
            9
        );
    }

    #[test]
    fn reader_error_maps_membership_budget_to_resource() {
        let error = ReaderError::from(MembershipError::Budget("full".into()));
        assert_eq!(error.code(), 9);
    }

    #[test]
    fn planning_budget_counts_point_slots_across_variables() {
        let leads: Vec<_> = (0..16).collect();
        let points: Vec<_> = (0..128)
            .flat_map(|row| (0..128).map(move |col| GridPoint::new(row, col)))
            .collect();
        let selection = BlockSelection {
            shape: GridShape::new(1, 16, 128, 128),
            chunk_shape: GridShape::new(1, 1, 128, 128),
            init_index: 0,
            lead_indices: &leads,
            points: &points,
            shard_shape: Some(GridShape::new(1, 16, 128, 128)),
        };
        let mut budget =
            MAX_MEMBERSHIP_BYTES - SpatialPlan::bytes(points.len(), points.len(), false).unwrap();
        let mut plans = Vec::new();
        for _ in 0..7 {
            plans.push(plan_variable_blocks(&selection, &mut budget).unwrap());
        }
        let point_slots: usize = plans
            .iter()
            .flat_map(|plan| &plan.tasks)
            .map(|task| task.points.len())
            .sum();
        assert_eq!(point_slots, 7 * 16 * 128 * 128);
        // Each variable retains 8 MiB in point slots alone; nine need 72 MiB.
        for _ in 7..9 {
            assert_eq!(
                plan_variable_blocks(&selection, &mut budget),
                Err(BlockError::Budget)
            );
        }
        let empty = BlockSelection {
            lead_indices: &[],
            points: &[],
            ..selection
        };
        assert!(plan_variable_blocks(&empty, &mut 0).unwrap().is_empty());
    }

    #[test]
    fn oversized_bbox_is_rejected_only_when_leads_match() {
        let values: Vec<_> = (0..1024).map(|i| i as f64 / 8.0 - 64.0).collect();
        let lat = ValidatedAxis::new(&values, Axis::Latitude).unwrap();
        let lon = ValidatedAxis::new(&values, Axis::Longitude).unwrap();
        let bbox = MultiSelection::Bbox(BBox::new(-180.0, -90.0, 180.0, 90.0).unwrap());
        assert!(matches!(
            SpatialPlan::select(&bbox, lat, lon, true, MAX_MEMBERSHIP_BYTES),
            Err(ReaderError::Blocks(BlockError::Budget))
        ));
        let empty = SpatialPlan::select(&bbox, lat, lon, false, 0).unwrap();
        assert!(empty.points.is_empty());
        assert!(empty.latitude.is_empty());

        let missing_point = MultiSelection::Point {
            lat: 75.0,
            lon: 0.0,
            mode: MatchMode::Exact,
        };
        assert!(matches!(
            SpatialPlan::select(&missing_point, lat, lon, false, 0),
            Err(ReaderError::Coordinates(CoordinateError::Selection(
                crate::coordinates::SelectionError::PointNotFound {
                    axis: Axis::Latitude
                }
            )))
        ));
    }

    #[test]
    fn result_budget_counts_each_variable_bitmap_and_station_id() {
        let points = [PointMeta {
            id: "a".into(),
            requested_lat: 0.0,
            requested_lon: 0.0,
        }];
        let layout = ResultLayout {
            row_count: 9,
            repo_uri: "repo",
            snapshot_id: "snapshot",
            region_ids: &[],
            points: &points,
            projected_var_count: 1,
        };
        let narrow = layout.estimate([("", None)].into_iter(), &[0]).unwrap();
        let wide_layout = ResultLayout {
            projected_var_count: 9,
            ..layout
        };
        let wide = wide_layout.estimate([("", None); 9].into_iter(), &[0]).unwrap();
        let column_headers = size_of::<String>()
            + size_of::<Option<String>>()
            + size_of::<Vec<f32>>()
            + size_of::<Vec<u8>>();
        assert_eq!(
            wide - narrow,
            8 * (column_headers + 9 * size_of::<f32>() + 2) as u64
        );

        let longer_id = [PointMeta {
            id: "abc".into(),
            ..points[0].clone()
        }];
        let longer_layout = ResultLayout {
            points: &longer_id,
            ..wide_layout
        };
        let larger = longer_layout
            .estimate([("", None); 9].into_iter(), &[0])
            .unwrap();
        // Growing station id by 2 B adds 2 * staged_rows (9) + 2 * entity_metadata (2).
        assert_eq!(larger - wide, 2 * (9 + 2));
        let decode_bytes = MAX_DECODE_BUFFER_BYTES - wide;
        assert_eq!(
            check_decode_budget(wide, decode_bytes),
            Ok(MAX_DECODE_BUFFER_BYTES)
        );
        assert!(matches!(
            check_decode_budget(larger, decode_bytes),
            Err(ReaderError::Budget(_))
        ));
    }

    #[test]
    fn wn3_005_regions10_1lead_budget_stays_under_25_mib() {
        const MIB: u64 = 1024 * 1024;
        let region_ids: Vec<String> = (0..10).map(|i| format!("region_{i}")).collect();
        let row_count = 262_144usize;
        let entities: Vec<u32> = (0..row_count).map(|i| (i % 10) as u32).collect();
        let layout = ResultLayout {
            row_count,
            repo_uri: "https://google-weathernext3.r2.dynamical.org/google-weathernext3-forecast-15-day-0-05-degree-virtual/v0.2.0.icechunk",
            snapshot_id: "0123456789ABCDEFGHJK",
            region_ids: &region_ids,
            points: &[],
            projected_var_count: 1,
        };
        let result_bytes = layout
            .estimate([("2m_temperature", Some("K"))].into_iter(), &entities)
            .unwrap();
        let scratch = crate::statistic::decode_scratch_bytes(
            GridShape::new(1, 1, 3601, 7200),
            row_count,
        )
        .unwrap();
        assert!(
            result_bytes + scratch <= 25 * MIB,
            "expected <= 25 MiB, got result={result_bytes} scratch={scratch}"
        );
    }

    #[tokio::test]
    async fn statistical_window_fetches_layers_concurrently_and_reports_stats() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::sync::Barrier;
        use zarrs::storage::{
            byte_range::ByteRangeIterator, store::AsyncMemoryStore, AsyncMaybeBytesIterator,
            StorageError, StoreKey,
        };

        struct BarrierStore {
            inner: Arc<AsyncMemoryStore>,
            barrier: Arc<Barrier>,
            hits: AtomicUsize,
        }

        #[async_trait::async_trait]
        impl AsyncReadableStorageTraits for BarrierStore {
            async fn get_partial_many<'a>(
                &'a self,
                key: &StoreKey,
                byte_ranges: ByteRangeIterator<'a>,
            ) -> Result<AsyncMaybeBytesIterator<'a>, StorageError> {
                if key.as_str().starts_with("wind/c/") && self.hits.fetch_add(1, Ordering::SeqCst) < 2
                {
                    let _ = tokio::time::timeout(
                        std::time::Duration::from_secs(3),
                        self.barrier.wait(),
                    )
                    .await
                    .expect("statistical layer fetches must run concurrently");
                }
                self.inner.get_partial_many(key, byte_ranges).await
            }

            async fn size_key(&self, key: &StoreKey) -> Result<Option<u64>, StorageError> {
                self.inner.size_key(key).await
            }

            fn supports_get_partial(&self) -> bool {
                self.inner.supports_get_partial()
            }
        }

        let memory = AsyncMemoryStore::new();
        let meta = serde_json::json!({
            "zarr_format": 3,
            "node_type": "array",
            "shape": [1, 1, 3, 1, 2],
            "data_type": "float32",
            "chunk_grid": {"name": "regular", "configuration": {"chunk_shape": [1, 1, 1, 1, 2]}},
            "chunk_key_encoding": {"name": "default", "configuration": {"separator": "/"}},
            "fill_value": "NaN",
            "codecs": [
                {"name": "scale_offset", "configuration": {"scale": 2.0, "offset": 10.0}},
                {"name": "bytes", "configuration": {"endian": "little"}},
                {"name": "zstd", "configuration": {"level": 3, "checksum": false}}
            ],
            "dimension_names": ["init_time", "statistic", "lead_time", "y", "x"],
            "attributes": {"units": "m s-1"}
        });
        let raw_meta = serde_json::to_vec(&meta).unwrap();
        let store = Arc::new(memory);
        use zarrs::storage::AsyncWritableStorageTraits;
        store
            .set(&StoreKey::new("wind/zarr.json").unwrap(), raw_meta.into())
            .await
            .unwrap();
        let mut expected_bytes = 0u64;
        let mut sources = Vec::new();
        for (lead, pair) in [(0u64, [2.0f32, 6.0f32]), (1u64, [f32::NAN, 10.0f32])] {
            let mut raw = Vec::with_capacity(8);
            for v in pair {
                raw.extend_from_slice(&v.to_le_bytes());
            }
            let compressed = zstd::bulk::compress(&raw, 3).unwrap();
            expected_bytes += compressed.len() as u64;
            let key = StoreKey::new(format!("wind/c/0/0/{lead}/0/0")).unwrap();
            sources.push(crate::statistic::LayerSource::StoreFallback {
                key: key.clone(),
                length: compressed.len() as u64,
            });
            store.set(&key, compressed.into()).await.unwrap();
        }
        // Lead 2 intentionally omitted to exercise missing-chunk fill path.
        sources.push(crate::statistic::LayerSource::Missing);

        let wrapped = Arc::new(BarrierStore {
            inner: Arc::clone(&store),
            barrier: Arc::new(Barrier::new(2)),
            hits: AtomicUsize::new(0),
        });
        let coords = vec![
            ArrayShape {
                shape: vec![1],
                dimension_names: vec!["init_time".into()],
            },
            ArrayShape {
                shape: vec![1],
                dimension_names: vec!["statistic".into()],
            },
            ArrayShape {
                shape: vec![3],
                dimension_names: vec!["lead_time".into()],
            },
            ArrayShape {
                shape: vec![1],
                dimension_names: vec!["y".into()],
            },
            ArrayShape {
                shape: vec![2],
                dimension_names: vec!["x".into()],
            },
        ];
        let data = crate::array::open_data(Arc::clone(&wrapped), "wind", &coords)
            .await
            .unwrap();
        let shape = GridShape::new(1, 3, 1, 2);
        let outer = GridShape::new(1, 1, 1, 2);
        let layer = data.layer.unwrap();
        let scratch = crate::statistic::decode_scratch_bytes(outer, 2).unwrap();
        let spatial_points: Arc<[StatisticalPoint]> = Arc::from([
            StatisticalPoint {
                byte_offset: 0,
                row_start: 0,
                row_end: 1,
            },
            StatisticalPoint {
                byte_offset: 4,
                row_start: 1,
                row_end: 2,
            },
        ]);
        let reader = MultiReader {
            variables: vec![PlannedVariable {
                data: Arc::new(data),
                shape,
                chunk_shape: outer,
                projected: true,
                statistical_layer: Some(layer),
                layer_sources: vec![sources],
                decode_scratch_bytes: scratch,
                spatial_points,
                blocks: BlockPlan {
                    tasks: Vec::new(),
                    shards: Vec::new(),
                },
            }],
            repo_uri: "https://example.test/repo".into(),
            snapshot_id: "snap".into(),
            init_index: 0,
            init_micros: 0,
            leads: vec![
                LeadTimeMatch {
                    index: 0,
                    seconds: 3600,
                },
                LeadTimeMatch {
                    index: 1,
                    seconds: 7200,
                },
                LeadTimeMatch {
                    index: 2,
                    seconds: 10800,
                },
            ],
            spatial: SpatialPlan {
                points: vec![GridPoint::new(0, 0), GridPoint::new(0, 1)],
                offsets: Vec::new(),
                latitude: vec![0.0, 0.0],
                longitude: vec![-180.0, -179.9],
                entities: Vec::new(),
            },
            row_count: 6,
            region_ids: Vec::new(),
            points: Vec::new(),
            statistic_labels: vec!["mean".into()],
            statistic_indices: vec![0],
            emit_statistic_in_batch: false,
            projected_var_count: 1,
            max_decode_work_bytes: scratch,
            projected_buffer_bytes: scratch,
            session: None,
            transport_execution: None,
            tile_cache: None,
        };
        let runtime = crate::runtime::DatabaseRuntime::new().unwrap();
        let execution = runtime.begin_execution().unwrap();
        let mut windows = 0;
        let stats: ReadStats = reader
            .read_windows::<ReaderError, _, _>(&execution, None, |window, lease| {
                assert!(lease.is_some());
                assert_eq!(window.row_count, 2);
                match windows {
                    0 => {
                        assert_eq!(window.values[0][0], 11.0);
                        assert_eq!(window.values[0][1], 13.0);
                    }
                    1 => {
                        assert!(window.values[0][0].is_nan());
                        assert_eq!(window.values[0][1], 15.0);
                    }
                    2 => {
                        assert!(window.values[0].iter().all(|value| value.is_nan()));
                    }
                    _ => panic!("unexpected fourth lead"),
                }
                windows += 1;
                async { Ok(()) }
            })
            .await
            .unwrap();
        assert_eq!(windows, 3);
        assert_eq!(stats.decoded_chunks, 3);
        assert_eq!(stats.fetched_bytes, expected_bytes);
        drop(execution);
        std::thread::spawn(move || runtime.shutdown())
            .join()
            .unwrap()
            .unwrap();
    }
}
