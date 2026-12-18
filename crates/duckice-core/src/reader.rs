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

use crate::array::{DataArray, LayoutError};
use crate::blocks::{
    block_input_bytes, chunks_per_shard, plan_blocks_with_budget, BlockError, BlockPlan,
    BlockSelection, GridPoint, GridShape,
};
use crate::coordinates::{
    select_bbox, select_init_time, select_lead_times, select_point, validate_latitude,
    validate_longitude, BBox, CoordinateError, GridWindow, LeadTimeMatch,
};
use crate::membership::MAX_MEMBERSHIP_BYTES;
use crate::runtime::{Execution, RuntimeError};
use crate::session::{redact, OpenRepository, SessionError, Version};

/// Decoded variable bytes plus buffers may not exceed this per execution.
pub const MAX_DECODE_BUFFER_BYTES: u64 = 128 * 1024 * 1024;

/// One output row of `read_icechunk` (without `region_id`, which M2 appends).
#[derive(Clone, Debug, PartialEq)]
pub struct OutputRow {
    pub lead_time_sec: i64,
    pub valid_time_micros: i64,
    pub latitude: f64,
    pub longitude: f64,
    pub value: Option<f32>,
    /// `Some` for `read_icechunk_regions`, `None` for point/bbox scans.
    pub region_id: Option<String>,
}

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

/// Spatial selection accepted by the reader.
#[derive(Clone, Debug, PartialEq)]
pub enum Selection {
    Point {
        lat: f64,
        lon: f64,
    },
    Bbox(BBox),
    /// Region scan: the membership table (grid point -> region indices) and
    /// the region ids in list order. Built by `crate::membership` on the
    /// calling thread before the async read starts.
    Regions {
        membership: crate::membership::Membership,
        region_ids: Vec<String>,
    },
}

/// Immutable result of the planning phase, shared by all decode tasks.
pub struct Plan {
    pub init_index: u64,
    pub init_micros: i64,
    pub leads: Vec<LeadTimeMatch>,
    pub latitude: Vec<(u64, f64)>,
    pub longitude: Vec<(u64, f64)>,
    pub blocks: BlockPlan,
    /// `Some` for region scans: every (lat, lon) point with its region set.
    pub membership: Option<crate::membership::Membership>,
    pub region_ids: Vec<String>,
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

/// Query parameters shared by point, bbox, and region reads.
#[derive(Clone, Debug, PartialEq)]
pub struct ReadQuery<'a> {
    pub variable: &'a str,
    pub init_micros: i64,
    pub min_lead_sec: i64,
    pub max_lead_sec: i64,
    pub selection: &'a Selection,
}

/// Pre-decoded latitude/longitude axes returned by [`Reader::read_axes`].
pub struct GridAxes {
    pub latitude: Vec<(u64, f64)>,
    pub longitude: Vec<(u64, f64)>,
}

/// The reader for one execution.
pub struct Reader<S>
where
    S: AsyncReadableStorageTraits + 'static,
{
    data: DataArray<S>,
    shape: GridShape,
    chunk_shape: GridShape,
    plan: Plan,
    units: Option<String>,
    repo_uri: String,
    snapshot_id: String,
    decode_work_bytes: u64,
}

impl<S> Reader<S>
where
    S: AsyncReadableStorageTraits + 'static,
{
    /// Plan the read: open coordinates and the variable, validate layouts,
    /// resolve the init instant, the lead window and the spatial selection.
    pub async fn plan(
        repo: &OpenRepository,
        store: Arc<S>,
        query: &ReadQuery<'_>,
    ) -> Result<Self, ReaderError> {
        Self::plan_inner(repo, store, query, None).await
    }

    /// Plan using already-decoded coordinate axes (region scans decode the
    /// axes first to build membership on the calling thread).
    pub async fn plan_with_axes(
        repo: &OpenRepository,
        store: Arc<S>,
        query: &ReadQuery<'_>,
        axes: &GridAxes,
    ) -> Result<Self, ReaderError> {
        Self::plan_inner(repo, store, query, Some(axes)).await
    }

    async fn plan_inner(
        repo: &OpenRepository,
        store: Arc<S>,
        query: &ReadQuery<'_>,
        predecoded_axes: Option<&GridAxes>,
    ) -> Result<Self, ReaderError> {
        let init = crate::array::open_coordinate(Arc::clone(&store), "init_time").await?;
        let lead = crate::array::open_coordinate(Arc::clone(&store), "lead_time").await?;
        let (lat_shape, lon_shape, lat_values, lon_values) = match predecoded_axes {
            Some(axes) => (
                crate::array::ArrayShape {
                    shape: vec![axes.latitude.len() as u64],
                    dimension_names: vec!["latitude".to_owned()],
                },
                crate::array::ArrayShape {
                    shape: vec![axes.longitude.len() as u64],
                    dimension_names: vec!["longitude".to_owned()],
                },
                axes.latitude.iter().map(|(_, v)| *v).collect::<Vec<f64>>(),
                axes.longitude.iter().map(|(_, v)| *v).collect::<Vec<f64>>(),
            ),
            None => {
                let latitude =
                    crate::array::open_coordinate(Arc::clone(&store), "latitude").await?;
                let longitude =
                    crate::array::open_coordinate(Arc::clone(&store), "longitude").await?;
                let lat_values = read_f64(&latitude.array).await?;
                let lon_values = read_f64(&longitude.array).await?;
                validate_latitude(&lat_values)?;
                validate_longitude(&lon_values)?;
                (latitude.shape, longitude.shape, lat_values, lon_values)
            }
        };
        let coordinates = [init.shape.clone(), lead.shape.clone(), lat_shape, lon_shape];
        let data =
            crate::array::open_data(Arc::clone(&store), query.variable, &coordinates).await?;
        let units = data.units.clone();

        let init_values = read_i64(&init.array).await?;
        let lead_values = read_f64(&lead.array).await?;
        let init_match = select_init_time(&init_values, query.init_micros)?;
        let leads = select_lead_times(&lead_values, query.min_lead_sec, query.max_lead_sec)?;

        type AxisSelection = Vec<(u64, f64)>;
        let (lat_sel, lon_sel, membership, region_ids): (
            AxisSelection,
            AxisSelection,
            Option<crate::membership::Membership>,
            Vec<String>,
        ) = match query.selection {
            Selection::Point { lat, lon } => {
                let point = select_point(&lat_values, &lon_values, *lat, *lon)?;
                (
                    vec![(point.row as u64, lat_values[point.row])],
                    vec![(point.column as u64, lon_values[point.column])],
                    None,
                    Vec::new(),
                )
            }
            Selection::Bbox(bbox) => match select_bbox(&lat_values, &lon_values, bbox)? {
                Some(GridWindow { rows, columns }) => (
                    rows.into_iter()
                        .map(|i| (i as u64, lat_values[i]))
                        .collect(),
                    columns
                        .into_iter()
                        .map(|i| (i as u64, lon_values[i]))
                        .collect(),
                    None,
                    Vec::new(),
                ),
                None => (Vec::new(), Vec::new(), None, Vec::new()),
            },
            Selection::Regions {
                membership,
                region_ids,
            } => {
                if membership.accounted_bytes() > MAX_MEMBERSHIP_BYTES / 2 {
                    return Err(BlockError::Budget.into());
                }
                let (lats, lons) = match predecoded_axes {
                    Some(axes) => (axes.latitude.clone(), axes.longitude.clone()),
                    None => {
                        let mut lats: AxisSelection = Vec::new();
                        let mut lons: AxisSelection = Vec::new();
                        for (lat, lon) in membership.points.keys() {
                            if !lats.iter().any(|(i, _)| i == lat) {
                                lats.push((*lat, lat_values[*lat as usize]));
                            }
                            if !lons.iter().any(|(i, _)| i == lon) {
                                lons.push((*lon, lon_values[*lon as usize]));
                            }
                        }
                        (lats, lons)
                    }
                };
                (lats, lons, Some(membership.clone()), region_ids.clone())
            }
        };

        let membership_bytes = membership
            .as_ref()
            .map_or(0, |table| table.accounted_bytes() * 2);
        let point_count = match &membership {
            _ if leads.is_empty() => 0,
            Some(table) => table.points.len(),
            None => lat_sel
                .len()
                .checked_mul(lon_sel.len())
                .ok_or(BlockError::Budget)?,
        };
        let task_budget = MAX_MEMBERSHIP_BYTES - membership_bytes;
        block_input_bytes(point_count, leads.len(), task_budget)?;
        let points: Vec<GridPoint> = match &membership {
            _ if point_count == 0 => Vec::new(),
            Some(table) => table
                .points
                .keys()
                .map(|(lat, lon)| GridPoint::new(*lat, *lon))
                .collect(),
            None => lat_sel
                .iter()
                .flat_map(|(lat, _)| {
                    lon_sel
                        .iter()
                        .map(move |(lon, _)| GridPoint::new(*lat, *lon))
                })
                .collect(),
        };
        let shape = GridShape::from_slice(&data.shape.shape)
            .ok_or_else(|| LayoutError::new(query.variable, "shape is not four-dimensional"))?;
        let outer = chunk_shape_of(&data)?;
        let inner = shard_shape_of(&data)?;
        let chunk_shape = inner.unwrap_or(outer);
        let shard_shape = inner.map(|_| outer);
        let blocks = plan_blocks_with_budget(
            &BlockSelection {
                shape,
                chunk_shape,
                init_index: init_match.index as u64,
                lead_indices: &leads
                    .iter()
                    .map(|lead| lead.index as u64)
                    .collect::<Vec<_>>(),
                points: &points,
                shard_shape,
            },
            task_budget,
        )?;
        let decode_work_bytes = if blocks.tasks.is_empty() {
            0
        } else {
            // The codec can hold a full inner block, the subset and a scratch
            // copy. A sharded decode also holds its physical shard index.
            let chunk_bytes = checked_grid_bytes(chunk_shape, 3 * size_of::<f32>() as u64)?;
            let index_bytes = shard_shape
                .map(|shard| checked_grid_bytes(chunks_per_shard(chunk_shape, shard)?, 3 * 16))
                .transpose()?
                .unwrap_or(0);
            chunk_bytes
                .checked_add(index_bytes)
                .ok_or_else(|| ReaderError::Budget("decoder buffer size overflow".into()))?
        };

        Ok(Self {
            data,
            shape,
            chunk_shape,
            plan: Plan {
                init_index: init_match.index as u64,
                init_micros: query.init_micros,
                leads,
                latitude: lat_sel,
                longitude: lon_sel,
                blocks,
                membership,
                region_ids,
            },
            units,
            repo_uri: repo.repo_uri().to_owned(),
            snapshot_id: repo.snapshot_id().to_string(),
            decode_work_bytes,
        })
    }

    /// The (index, value) pairs of the latitude and longitude axes.
    pub async fn read_axes(store: &Arc<S>) -> Result<GridAxes, ReaderError> {
        let latitude = crate::array::open_coordinate(Arc::clone(store), "latitude").await?;
        let longitude = crate::array::open_coordinate(Arc::clone(store), "longitude").await?;
        let lats = read_f64(&latitude.array).await?;
        let lons = read_f64(&longitude.array).await?;
        validate_latitude(&lats)?;
        validate_longitude(&lons)?;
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

    pub fn plan_data(&self) -> &Plan {
        &self.plan
    }

    pub fn units(&self) -> Option<&str> {
        self.units.as_deref()
    }

    pub fn repo_uri(&self) -> &str {
        &self.repo_uri
    }

    pub fn snapshot_id(&self) -> &str {
        &self.snapshot_id
    }

    /// Decode every planned chunk exactly once and produce all rows.
    ///
    /// Each logical chunk is retrieved with the array subset API, which for a
    /// sharded array goes through the sharding partial decoder and only
    /// fetches the inner-chunk byte ranges that intersect the subset. A chunk
    /// is decoded once no matter how many points or leads it serves. Decoded
    /// bytes are accounted against [`MAX_DECODE_BUFFER_BYTES`] for the life of
    /// the call, and every decode holds one of the database-wide permits.
    pub async fn read_all(
        &self,
        execution: &Execution,
    ) -> Result<(Vec<OutputRow>, ReadStats), ReaderError> {
        let projected_bytes = self
            .result_buffer_bytes()?
            .checked_add(self.decode_work_bytes)
            .ok_or_else(|| ReaderError::Budget("buffer size overflow".into()))?;
        if projected_bytes > MAX_DECODE_BUFFER_BYTES {
            return Err(ReaderError::Budget(format!("decoding and buffering would require {projected_bytes} bytes (limit {MAX_DECODE_BUFFER_BYTES})")));
        }
        let mut stats = ReadStats {
            peak_buffer_bytes: projected_bytes,
            ..ReadStats::default()
        };
        // Keyed by (lead seconds, latitude index, longitude index) so a point
        // or lead that appears in two edge chunks is still emitted once.
        // Region index 0 doubles as "no region" for point and bbox scans.
        let mut rows: BTreeMap<(i64, u64, u64, u32), OutputRow> = BTreeMap::new();
        let options = CodecOptions::default();
        let chunk_shape = self.chunk_shape;
        let lead_by_source: BTreeMap<u64, i64> = self
            .plan
            .leads
            .iter()
            .map(|lead| (lead.index as u64, lead.seconds))
            .collect();
        let lat_by_source: BTreeMap<u64, f64> = self.plan.latitude.iter().copied().collect();
        let lon_by_source: BTreeMap<u64, f64> = self.plan.longitude.iter().copied().collect();
        for task in &self.plan.blocks.tasks {
            let _permit = execution.acquire_decode_permit().await?;
            let shape = task.shape.to_array();
            // Decoded bytes actually held for this task. The subset spans all
            // of the task's leads but only the bounding box of its points on
            // the lat/lon axes, so the sharding partial decoder fetches just
            // the intersecting inner-chunk byte ranges. Account that extent.
            let (lat_lo, lat_hi) = task
                .points
                .iter()
                .fold((u64::MAX, u64::MIN), |(lo, hi), p| {
                    (lo.min(p.local_lat), hi.max(p.local_lat + 1))
                });
            let (lon_lo, lon_hi) = task
                .points
                .iter()
                .fold((u64::MAX, u64::MIN), |(lo, hi), p| {
                    (lo.min(p.local_lon), hi.max(p.local_lon + 1))
                });
            let (lat_lo, lat_hi) = if task.points.is_empty() {
                (0, shape[2])
            } else {
                (lat_lo, lat_hi)
            };
            let (lon_lo, lon_hi) = if task.points.is_empty() {
                (0, shape[3])
            } else {
                (lon_lo, lon_hi)
            };
            let lat_extent = lat_hi.saturating_sub(lat_lo).min(shape[2]).max(1);
            let lon_extent = lon_hi.saturating_sub(lon_lo).min(shape[3]).max(1);
            let extent = [1u64, shape[1].max(1), lat_extent, lon_extent];
            let elements = extent
                .iter()
                .try_fold(1u64, |acc, n| acc.checked_mul(*n))
                .ok_or_else(|| ReaderError::Budget("chunk size overflow".into()))?;

            // Only the selected init_time slice is read (extent 1 at
            // `init_index`), all leads of the task, and the bounding box of
            // the task's points on the lat/lon axes. The bounding box may
            // include unselected points, but it keeps one decode per chunk
            // task and the scatter only reads the selected indices.
            let chunk_offsets = task.offsets(chunk_shape);
            let mut offsets = chunk_offsets;
            offsets[0] = self.plan.init_index;
            offsets[2] += lat_lo;
            offsets[3] += lon_lo;
            let end: Vec<u64> = std::iter::zip(offsets, extent)
                .map(|(o, n)| o + n)
                .collect();
            let subset =
                ArraySubset::new_with_start_end_exc(offsets.to_vec(), end).map_err(|error| {
                    ReaderError::Layout(LayoutError::new(
                        &self.data.name,
                        format!("invalid chunk subset: {error}"),
                    ))
                })?;
            let values: Vec<f32> = self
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
            // Decoded values are laid out as [lead][lat][lon] within the
            // selected subset (init axis has length 1).
            let stride_lat = lon_extent as usize;
            let lat_width = lat_extent as usize;
            if values.len() as u64 != elements {
                return Err(ReaderError::Layout(LayoutError::new(
                    &self.data.name,
                    format!("decoded {} elements, expected {elements}", values.len()),
                )));
            }
            for lead in &task.leads {
                let seconds =
                    lead_by_source
                        .get(&lead.source_index)
                        .copied()
                        .ok_or(ReaderError::Blocks(BlockError::LeadIndexOutOfRange {
                            index: lead.source_index,
                            len: self.shape.lead_time,
                        }))?;
                let valid = crate::coordinates::valid_time_micros(self.plan.init_micros, seconds)?;
                let lead_base = (lead.local_index as usize) * (lat_width * stride_lat);
                for point in &task.points {
                    let value = values[lead_base
                        + (point.local_lat - lat_lo) as usize * stride_lat
                        + (point.local_lon - lon_lo) as usize];
                    let latitude = lat_by_source.get(&point.source.lat).copied().ok_or(
                        ReaderError::Blocks(BlockError::PointOutOfRange {
                            point: point.source,
                            shape: self.shape,
                        }),
                    )?;
                    let longitude = lon_by_source.get(&point.source.lon).copied().ok_or(
                        ReaderError::Blocks(BlockError::PointOutOfRange {
                            point: point.source,
                            shape: self.shape,
                        }),
                    )?;
                    let missing = crate::array::is_missing(value, &self.data.missing_values);
                    // One row per region the point belongs to; a point in no
                    // region of a region scan never reaches the plan.
                    let regions_for_point: &[u32] = match &self.plan.membership {
                        Some(table) => table
                            .points
                            .get(&(point.source.lat, point.source.lon))
                            .map(Vec::as_slice)
                            .unwrap_or(&[]),
                        None => &[0],
                    };
                    for &region in regions_for_point {
                        let region_id = self.plan.region_ids.get(region as usize).cloned();
                        let entry = rows
                            .entry((seconds, point.source.lat, point.source.lon, region))
                            .or_insert_with(|| OutputRow {
                                lead_time_sec: seconds,
                                valid_time_micros: valid,
                                latitude,
                                longitude,
                                value: None,
                                region_id,
                            });
                        if entry.value.is_none() && !missing {
                            entry.value = Some(value);
                        }
                    }
                }
            }
            stats.decoded_chunks += 1;
            stats.decoded_elements += values.len();
        }
        // Order rows by lead, then by the source order of latitude and
        // longitude (descending latitude stays descending).
        let lat_rank: BTreeMap<u64, usize> = self
            .plan
            .latitude
            .iter()
            .enumerate()
            .map(|(rank, (index, _))| (*index, rank))
            .collect();
        let lon_rank: BTreeMap<u64, usize> = self
            .plan
            .longitude
            .iter()
            .enumerate()
            .map(|(rank, (index, _))| (*index, rank))
            .collect();
        let mut ordered: Vec<OutputRow> = rows.into_values().collect();
        ordered.sort_by(|a, b| {
            let (a_lat, b_lat) = (
                self.source_index_of(a.latitude, true),
                self.source_index_of(b.latitude, true),
            );
            let (a_lon, b_lon) = (
                self.source_index_of(a.longitude, false),
                self.source_index_of(b.longitude, false),
            );
            a.lead_time_sec.cmp(&b.lead_time_sec).then_with(|| {
                lat_rank
                    .get(&a_lat)
                    .cmp(&lat_rank.get(&b_lat))
                    .then_with(|| lon_rank.get(&a_lon).cmp(&lon_rank.get(&b_lon)))
            })
        });
        Ok((ordered, stats))
    }

    fn result_buffer_bytes(&self) -> Result<u64, ReaderError> {
        if self.plan.blocks.tasks.is_empty() {
            return Ok(0);
        }
        let overflow = || ReaderError::Budget("result buffer size overflow".into());
        let metadata = [
            self.repo_uri.as_str(),
            self.snapshot_id.as_str(),
            self.data.name.as_str(),
            self.units.as_deref().unwrap_or(""),
        ];
        // Allow for row/map storage, sorting, column offsets, validity,
        // encoder scratch space and the capacity of growing byte vectors.
        let per_row = metadata
            .iter()
            .try_fold(448u64, |bytes, field| {
                bytes.checked_add((field.len() as u64).checked_mul(2)?)
            })
            .ok_or_else(overflow)?;
        let per_lead = match &self.plan.membership {
            Some(table) => table
                .points_per_region
                .iter()
                .zip(&self.plan.region_ids)
                .try_fold(0u64, |bytes, (&count, id)| {
                    let row_bytes = per_row.checked_add((id.len() as u64).checked_mul(3)?)?;
                    bytes.checked_add(row_bytes.checked_mul(count as u64)?)
                }),
            None => per_row
                .checked_mul(self.plan.latitude.len() as u64)
                .and_then(|bytes| bytes.checked_mul(self.plan.longitude.len() as u64)),
        }
        .ok_or_else(overflow)?;
        per_lead
            .checked_mul(self.plan.leads.len() as u64)
            .and_then(|bytes| bytes.checked_add(4096))
            .ok_or_else(overflow)
    }

    fn source_index_of(&self, value: f64, latitude: bool) -> u64 {
        let source = if latitude {
            &self.plan.latitude
        } else {
            &self.plan.longitude
        };
        source
            .iter()
            .find(|(_, v)| *v == value)
            .map(|(i, _)| *i)
            .unwrap_or(0)
    }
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
        .chunk_shape(&[0, 0, 0, 0])
        .map_err(|e| ReaderError::Layout(LayoutError::new(&data.name, e.to_string())))?;
    let shape = shape.ok_or_else(|| {
        ReaderError::Layout(LayoutError::new(&data.name, "regular chunk grid required"))
    })?;
    GridShape::from_slice(&shape.iter().map(|v| v.get()).collect::<Vec<u64>>()).ok_or_else(|| {
        ReaderError::Layout(LayoutError::new(
            &data.name,
            "chunk shape is not four-dimensional",
        ))
    })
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

/// Convenience wrapper used by the FFI layer: open, plan and read.
pub async fn read(
    repo_uri: &str,
    version: &Version,
    execution: &crate::transport::ExecutionContext,
    runtime_execution: &Execution,
    query: &ReadQuery<'_>,
) -> Result<(Vec<OutputRow>, ReadStats, String, String, Option<String>), ReaderError> {
    let repo = OpenRepository::open(repo_uri, version, execution).await?;
    let store = repo.store();
    let reader = Reader::plan(&repo, store, query).await?;
    let (rows, mut stats) = reader.read_all(runtime_execution).await?;
    stats.dispatched_requests = execution.last_dispatch_sequence();
    Ok((
        rows,
        stats,
        reader.repo_uri().to_owned(),
        reader.snapshot_id().to_owned(),
        reader.units().map(str::to_owned),
    ))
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
}
