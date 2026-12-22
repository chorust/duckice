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
use std::sync::Arc;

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
#[derive(Clone, Debug, PartialEq)]
pub struct MultiReadQuery<'a> {
    pub variables: &'a [String],
    pub statistic: Option<&'a str>,
    pub init_micros: i64,
    pub min_lead_sec: i64,
    pub max_lead_sec: i64,
    pub selection: &'a MultiSelection,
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
}

struct PlannedVariable<S>
where
    S: AsyncReadableStorageTraits + 'static,
{
    data: DataArray<S>,
    shape: GridShape,
    chunk_shape: GridShape,
    statistical_layer: Option<(crate::statistic::Layer, u64)>,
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
    projected_buffer_bytes: u64,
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
        Self::plan_inner(repo, store, query, None).await
    }

    pub async fn plan_with_axes(
        repo: &OpenRepository,
        store: Arc<S>,
        query: &MultiReadQuery<'_>,
        axes: &GridAxes,
    ) -> Result<Self, ReaderError> {
        Self::plan_inner(repo, store, query, Some(axes)).await
    }

    async fn plan_inner(
        repo: &OpenRepository,
        store: Arc<S>,
        query: &MultiReadQuery<'_>,
        predecoded_axes: Option<&GridAxes>,
    ) -> Result<Self, ReaderError> {
        if query.variables.is_empty() {
            return Err(LayoutError::new("", "at least one variable is required").into());
        }
        let init = crate::array::open_coordinate(Arc::clone(&store), "init_time").await?;
        let lead = crate::array::open_coordinate(Arc::clone(&store), "lead_time").await?;
        let (lat_name, lon_name) = spatial_names(query.statistic);
        let mut coordinates = Vec::with_capacity(5);
        coordinates.push(init.shape);
        let statistic_index = if let Some(requested) = query.statistic {
            let (shape, index) = crate::statistic::select(Arc::clone(&store), requested).await?;
            coordinates.push(shape);
            Some(index)
        } else {
            None
        };
        let (lat_shape, lon_shape, lat_values, lon_values) = match predecoded_axes {
            Some(axes) => (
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
            ),
            None => {
                let [(lat_shape, lat_values), (lon_shape, lon_values)] =
                    read_spatial_axes(&store, query.statistic).await?;
                (lat_shape, lon_shape, lat_values, lon_values)
            }
        };
        let latitude = ValidatedAxis::new(&lat_values, Axis::Latitude)?;
        let longitude = if statistic_index.is_some() {
            ValidatedAxis::from_x(&lon_values)?
        } else {
            ValidatedAxis::new(&lon_values, Axis::Longitude)?
        };
        coordinates.extend([lead.shape, lat_shape, lon_shape]);

        let variable_count = query.variables.len();
        let data_array_bytes = table_bytes::<DataArray<S>>(variable_count)?;
        let variable_plan_bytes = table_bytes::<PlannedVariable<S>>(variable_count)?;
        let mut remaining_task_budget = MAX_MEMBERSHIP_BYTES
            .checked_sub(data_array_bytes)
            .and_then(|bytes| bytes.checked_sub(variable_plan_bytes))
            .ok_or(BlockError::Budget)?;
        // Validate every variable against the shared coordinates before taking
        // an empty-selection shortcut or reading any variable data blocks.
        let mut data_arrays = Vec::with_capacity(variable_count);
        for var_name in query.variables {
            let data = crate::array::open_data(Arc::clone(&store), var_name, &coordinates).await?;
            data_arrays.push(data);
        }

        let init_match = select_init_time(&read_i64(&init.array).await?, query.init_micros)?;
        let lead_values = read_f64(&lead.array).await?;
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
        let result_bytes = ResultLayout {
            row_count,
            lead_count,
            repo_uri: &repo_uri,
            snapshot_id: &snapshot_id,
            region_ids,
            points,
        }
        .estimate(
            data_arrays
                .iter()
                .map(|data| (data.name.as_str(), data.units.as_deref())),
            &spatial.entities,
        )?;

        let mut planned_vars = Vec::with_capacity(variable_count);
        let mut max_decode_work_bytes = 0;
        let mut projected_buffer_bytes = check_decode_budget(result_bytes, max_decode_work_bytes)?;
        for data in data_arrays {
            // A selected statistic is constant throughout a scan. The planner only
            // needs the other four axes, with physical indices kept unchanged.
            let shape = match data.array.shape() {
                &[init, _, lead, y, x] => GridShape::new(init, lead, y, x),
                lengths => GridShape::from_slice(lengths)
                    .ok_or_else(|| LayoutError::new(&data.name, "invalid forecast shape"))?,
            };
            let outer = chunk_shape_of(&data)?;
            let statistical_layer = data.layer.zip(statistic_index);
            let (chunk_shape, shard_shape, decode_work_bytes) = if let Some((_, index)) =
                statistical_layer
            {
                let bytes = crate::statistic::working_bytes(
                    &data.array,
                    outer,
                    init_match.index as u64,
                    index,
                    &lead_indices,
                    spatial.points.len(),
                )
                .await?;
                (outer, None, bytes)
            } else {
                let inner = shard_shape_of(&data)?;
                let chunk_shape = inner.unwrap_or(outer);
                let shard_shape = inner.map(|_| outer);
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
                (chunk_shape, shard_shape, bytes)
            };
            max_decode_work_bytes = max_decode_work_bytes.max(decode_work_bytes);
            projected_buffer_bytes = check_decode_budget(result_bytes, max_decode_work_bytes)?;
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
                data,
                shape,
                chunk_shape,
                statistical_layer,
                blocks,
            });
        }

        Ok(Self {
            variables: planned_vars,
            repo_uri,
            snapshot_id,
            init_index: init_match.index as u64,
            init_micros: query.init_micros,
            leads,
            spatial,
            row_count,
            region_ids: region_ids.to_vec(),
            points: points.to_vec(),
            projected_buffer_bytes,
        })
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
        let variable_names: Vec<String> =
            self.variables.iter().map(|v| v.data.name.clone()).collect();
        let units: Vec<Option<String>> = self
            .variables
            .iter()
            .map(|v| v.data.units.clone())
            .collect();

        let mut lead_time_sec = Vec::with_capacity(self.row_count);
        let mut valid_time_micros_col = Vec::with_capacity(self.row_count);
        let mut latitude = Vec::with_capacity(self.row_count);
        let mut longitude = Vec::with_capacity(self.row_count);
        let mut entity_indices = if self.spatial.entities.is_empty() {
            Vec::new()
        } else {
            Vec::with_capacity(self.row_count)
        };
        let rows_per_lead = self.spatial.latitude.len();
        for lead in &self.leads {
            let valid = crate::coordinates::valid_time_micros(self.init_micros, lead.seconds)?;
            lead_time_sec.extend(std::iter::repeat_n(lead.seconds, rows_per_lead));
            valid_time_micros_col.extend(std::iter::repeat_n(valid, rows_per_lead));
            latitude.extend_from_slice(&self.spatial.latitude);
            longitude.extend_from_slice(&self.spatial.longitude);
            entity_indices.extend_from_slice(&self.spatial.entities);
        }

        let validity_bytes = self.row_count.div_ceil(8);
        let mut all_values = Vec::with_capacity(self.variables.len());
        let mut all_validities = Vec::with_capacity(self.variables.len());
        let options = CodecOptions::default();

        for var in &self.variables {
            let mut col_values = vec![f32::NAN; self.row_count];
            let mut col_validity = vec![0u8; validity_bytes];
            for task in &var.blocks.tasks {
                let _permit = execution.acquire_decode_permit().await?;
                let (decoded, dense) = if let Some((layer, index)) = var.statistical_layer {
                    let samples = layer.samples(&var.data, index, task, execution).await?;
                    (samples, None)
                } else {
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
                    (
                        decoded,
                        Some(DenseSubset {
                            lat_start: lat_lo,
                            lon_start: lon_lo,
                            row_stride: lon_extent as usize,
                            lead_stride: (lon_extent * lat_extent) as usize,
                        }),
                    )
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
                    for (i, point) in task.points.iter().enumerate() {
                        let index = dense.as_ref().map_or(i, |subset| {
                            lead.local_index as usize * subset.lead_stride
                                + (point.local_lat - subset.lat_start) as usize * subset.row_stride
                                + (point.local_lon - subset.lon_start) as usize
                        });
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
            all_values.push(col_values);
            all_validities.push(col_validity);
        }

        Ok((
            ColumnarResult {
                repo_uri: self.repo_uri.clone(),
                snapshot_id: self.snapshot_id.clone(),
                variables: variable_names,
                units,
                init_micros: self.init_micros,
                row_count: self.row_count,
                lead_time_sec,
                valid_time_micros: valid_time_micros_col,
                latitude,
                longitude,
                region_ids: self.region_ids.clone(),
                points: self.points.clone(),
                entity_indices,
                values: all_values,
                validities: all_validities,
            },
            stats,
        ))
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
}

/// Pre-decoded latitude/longitude axes returned by [`MultiReader::read_axes`].
pub struct GridAxes {
    pub latitude: Vec<(u64, f64)>,
    pub longitude: Vec<(u64, f64)>,
}

struct ResultLayout<'a> {
    row_count: usize,
    lead_count: usize,
    repo_uri: &'a str,
    snapshot_id: &'a str,
    region_ids: &'a [String],
    points: &'a [PointMeta],
}

impl ResultLayout<'_> {
    fn estimate<'a>(
        &self,
        mut variables: impl ExactSizeIterator<Item = (&'a str, Option<&'a str>)>,
        entities: &[u32],
    ) -> Result<u64, ReaderError> {
        let overflow = || ReaderError::Budget("result buffer size overflow".into());
        let variable_count = variables.len() as u64;
        let value_bytes = (self.row_count as u64)
            .checked_mul(size_of::<f32>() as u64)
            .and_then(|bytes| bytes.checked_add(self.row_count.div_ceil(8) as u64))
            .and_then(|bytes| bytes.checked_mul(variable_count))
            .ok_or_else(overflow)?;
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
        // Retain the per-row allowance for coordinates, batch encoding and
        // repeated string columns, and add the exact size of every value column.
        let row_text_bytes = header_bytes
            .checked_add(if variable_count == 1 {
                variable_bytes
            } else {
                0
            })
            .ok_or_else(overflow)?;
        let requested_coord_bytes = if self.points.is_empty() { 0 } else { 16 };
        let base_bytes = row_text_bytes
            .checked_mul(2)
            .and_then(|bytes| bytes.checked_add(128 + requested_coord_bytes))
            .and_then(|bytes| bytes.checked_mul(self.row_count as u64))
            .ok_or_else(overflow)?;
        let entity_bytes = entities
            .iter()
            .try_fold(0u64, |bytes, &entity| {
                let id = if self.points.is_empty() {
                    &self.region_ids[entity as usize]
                } else {
                    &self.points[entity as usize].id
                };
                bytes.checked_add(text_bytes(id).checked_mul(3)?)
            })
            .and_then(|bytes| bytes.checked_mul(self.lead_count as u64))
            .ok_or_else(overflow)?;
        fixed_bytes
            .checked_add(base_bytes)
            .and_then(|bytes| bytes.checked_add(entity_bytes))
            .and_then(|bytes| bytes.checked_add(value_bytes))
            .and_then(|bytes| bytes.checked_add(4096))
            .ok_or_else(overflow)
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
    let latitude = crate::array::open_coordinate(Arc::clone(store), lat_name).await?;
    let longitude = crate::array::open_coordinate(Arc::clone(store), lon_name).await?;
    let lats = read_f64(&latitude.array).await?;
    let mut lons = read_f64(&longitude.array).await?;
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
            lead_count: 9,
            repo_uri: "repo",
            snapshot_id: "snapshot",
            region_ids: &[],
            points: &points,
        };
        let narrow = layout.estimate([("", None)].into_iter(), &[0]).unwrap();
        let wide = layout.estimate([("", None); 9].into_iter(), &[0]).unwrap();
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
            ..layout
        };
        let larger = longer_layout
            .estimate([("", None); 9].into_iter(), &[0])
            .unwrap();
        assert_eq!(larger - wide, 2 * (9 * 3 + 2));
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
}
