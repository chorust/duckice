//! Logical block planning: selected coordinates to unique chunk tasks.
//!
//! [`plan_blocks`] is the pure step between coordinate selection and the reader.
//! It never touches the network. It maps the selected source indices of one
//! `init_time` slice onto the inner logical chunks of the
//! `init_time x lead_time x latitude x longitude` array and, when a physical
//! shard shape is known, groups the resulting keys by the outer shard that
//! stores them.
//!
//! Invariants come from `specs/001-read-icechunk/data-model.md` (块任务) and
//! `specs/001-read-icechunk/research.md` (远程数组、快照与取消):
//!
//! * A [`ChunkKey`] is `[init_chunk, lead_chunk, lat_chunk, lon_chunk]` of the
//!   inner logical layout. Logical chunks and outer shards are numbered
//!   separately: `shard = chunk / chunks_per_shard`.
//! * The last chunk on an axis uses the edge length implied by the real array
//!   shape, never the nominal chunk length. With the validated sample
//!   `chunks = [1, 105, 121, 121]` and `209` lead times the second lead chunk
//!   holds `104` values, and the origin point over all lead times produces
//!   exactly two logical chunks (`0..=104` and `105..=208`).
//! * No task exists when no lead index matches or no point is selected.
//! * Every key appears once. Points and lead indices are deduplicated, and one
//!   chunk yields only the combinations that were actually selected.
//! * The task order is lexicographic on the key, independent of the input order.
//!
//! The sample layout `[1, 105, 121, 121]` inside shard `[1, 210, 726, 726]`
//! gives `chunks_per_shard = [1, 2, 6, 6]`; the caller therefore sees two lead
//! chunks and up to `36` latitude/longitude chunks per physical shard, which is
//! what lets one shard decode serve a whole region and time window.

/// Number of axes of the supported grid, and the length of [`ChunkIndices`].
pub const AXIS_COUNT: usize = 4;

/// Chunk or shard indices in array-axis order
/// `init_time, lead_time, latitude, longitude`.
pub type ChunkIndices = [u64; AXIS_COUNT];

/// Axis lengths of the grid, either in elements or in logical chunks.
///
/// The same record describes the full array shape and the inner logical chunk
/// shape; the field names follow the axis order recorded in the data model.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct GridShape {
    pub init_time: u64,
    pub lead_time: u64,
    pub latitude: u64,
    pub longitude: u64,
}

impl GridShape {
    /// Build a shape from the four axis lengths.
    pub const fn new(init_time: u64, lead_time: u64, latitude: u64, longitude: u64) -> Self {
        Self {
            init_time,
            lead_time,
            latitude,
            longitude,
        }
    }

    /// Build a shape from values in [`ChunkIndices`] order.
    pub const fn from_array(lengths: ChunkIndices) -> Self {
        Self::new(lengths[0], lengths[1], lengths[2], lengths[3])
    }

    /// Build a shape from a validated four-element array shape, e.g. the
    /// `shape` vector of [`crate::array::ArrayShape`]. Extra or missing axes
    /// belong to unsupported layouts and yield `None`.
    pub fn from_slice(lengths: &[u64]) -> Option<Self> {
        let lengths: ChunkIndices = lengths.try_into().ok()?;
        Some(Self::from_array(lengths))
    }

    /// Axis lengths in [`ChunkIndices`] order.
    pub const fn to_array(self) -> ChunkIndices {
        [
            self.init_time,
            self.lead_time,
            self.latitude,
            self.longitude,
        ]
    }

    /// Number of logical chunks per axis for this array shape.
    ///
    /// Empty axes yield zero chunks; the last chunk of a non-empty axis is
    /// shorter than `chunk_shape` whenever the division has a remainder.
    pub fn chunk_count(self, chunk_shape: Self) -> Result<Self, BlockError> {
        let chunk_lengths = chunk_shape.to_array();
        if let Some(axis) = zero_axis(chunk_lengths) {
            return Err(BlockError::ZeroChunkAxis { axis });
        }
        let lengths = self.to_array();
        Ok(Self::from_array(std::array::from_fn(|axis| {
            lengths[axis].div_ceil(chunk_lengths[axis])
        })))
    }
}

impl std::fmt::Display for GridShape {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            formatter,
            "{}x{}x{}x{}",
            self.init_time, self.lead_time, self.latitude, self.longitude
        )
    }
}

/// One selected grid point, as source `(latitude, longitude)` indices.
///
/// These are indices into the two spatial coordinate axes, not coordinates. Two
/// points are identical when both indices match; the plan deduplicates them and
/// keeps one [`PointSlot`] per identical pair within each task.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct GridPoint {
    pub lat: u64,
    pub lon: u64,
}

impl GridPoint {
    /// Build a point from source `(latitude, longitude)` indices.
    pub const fn new(lat: u64, lon: u64) -> Self {
        Self { lat, lon }
    }
}

/// Logical chunk indices of one decode task, ordered lexicographically.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ChunkKey {
    /// `[init_chunk, lead_chunk, lat_chunk, lon_chunk]` in the inner layout.
    pub indices: ChunkIndices,
}

impl ChunkKey {
    /// Build a key from its four logical chunk indices.
    pub const fn new(indices: ChunkIndices) -> Self {
        Self { indices }
    }
}

/// One selected lead index inside its logical chunk.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LeadSlot {
    /// Index into the array's `lead_time` axis.
    pub source_index: u64,
    /// Offset inside the logical lead chunk, below the chunk's edge length.
    pub local_index: u64,
}

/// One selected grid point inside its logical chunk.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PointSlot {
    /// Source point, kept so decoded values can be mapped back to the grid.
    pub source: GridPoint,
    /// Offset inside the logical chunk on the latitude axis.
    pub local_lat: u64,
    /// Offset inside the logical chunk on the longitude axis.
    pub local_lon: u64,
}

/// One unique logical chunk plus exactly what must be read from it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChunkTask {
    /// Unique logical chunk key; appears once in a [`BlockPlan`].
    pub key: ChunkKey,
    /// Actual chunk lengths after clamping the edge chunk to the array shape.
    pub shape: GridShape,
    /// Selected leads in ascending local order.
    pub leads: Vec<LeadSlot>,
    /// Selected points ordered by local latitude, then local longitude.
    pub points: Vec<PointSlot>,
}

impl ChunkTask {
    /// Element offset of this logical chunk on every array axis.
    pub fn offsets(&self, chunk_shape: GridShape) -> ChunkIndices {
        let chunk_lengths = chunk_shape.to_array();
        std::array::from_fn(|axis| self.key.indices[axis].saturating_mul(chunk_lengths[axis]))
    }
}

/// One outer shard, holding the tasks that share `chunk_index / chunks_per_shard`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShardGroup {
    /// `[init_shard, lead_shard, lat_shard, lon_shard]` of the physical shard.
    pub indices: ChunkIndices,
    /// Positions in [`BlockPlan::tasks`], ascending and therefore lexicographic.
    pub task_indices: Vec<usize>,
}

/// Deterministic block plan for one selected `init_time` slice.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BlockPlan {
    /// Unique logical chunk tasks in lexicographic key order.
    pub tasks: Vec<ChunkTask>,
    /// Shard groups in lexicographic shard order; empty without a shard shape.
    pub shards: Vec<ShardGroup>,
}

impl BlockPlan {
    /// Number of unique logical chunk tasks.
    pub fn len(&self) -> usize {
        self.tasks.len()
    }

    /// Whether no lead index or no point produced a task.
    pub fn is_empty(&self) -> bool {
        self.tasks.is_empty()
    }

    /// Look a task up by its logical key.
    pub fn task(&self, key: ChunkKey) -> Option<&ChunkTask> {
        self.tasks
            .binary_search_by_key(&key.indices, |task| task.key.indices)
            .ok()
            .map(|position| &self.tasks[position])
    }

    /// Tasks belonging to one shard group, in task order.
    pub fn tasks_in_shard<'a>(
        &'a self,
        group: &'a ShardGroup,
    ) -> impl Iterator<Item = &'a ChunkTask> + 'a {
        group
            .task_indices
            .iter()
            .map(|&position| &self.tasks[position])
    }
}

/// Selected source indices that the planner maps onto logical chunk tasks.
#[derive(Debug, Clone, Copy)]
pub struct BlockSelection<'a> {
    /// Full array shape in elements.
    pub shape: GridShape,
    /// Inner logical chunk shape in elements (the zarr `chunks`, not `shards`).
    pub chunk_shape: GridShape,
    /// Index of the single selected `init_time` value.
    pub init_index: u64,
    /// Selected `lead_time` indices; order and duplicates do not matter.
    pub lead_indices: &'a [u64],
    /// Selected grid points; identical points are deduplicated.
    pub points: &'a [GridPoint],
    /// Physical shard shape in elements, `None` for unsharded arrays.
    pub shard_shape: Option<GridShape>,
}

/// Rejected planning input; all variants describe a layout or selection bug.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BlockError {
    /// Planning would exceed the mask and task budget.
    Budget,
    /// A logical chunk axis is zero and cannot partition the array.
    ZeroChunkAxis { axis: usize },
    /// A shard axis is zero.
    ZeroShardAxis { axis: usize },
    /// The shard shape is not an integral multiple of the chunk shape.
    ShardNotChunkMultiple { axis: usize },
    /// The selected init index is outside the array.
    InitIndexOutOfRange { index: u64, len: u64 },
    /// A selected lead index is outside the array.
    LeadIndexOutOfRange { index: u64, len: u64 },
    /// A selected point is outside the array grid.
    PointOutOfRange { point: GridPoint, shape: GridShape },
}

impl std::fmt::Display for BlockError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Budget => write!(formatter, "block plan exceeds the mask and task budget"),
            Self::ZeroChunkAxis { axis } => {
                write!(formatter, "logical chunk axis {axis} is zero")
            }
            Self::ZeroShardAxis { axis } => write!(formatter, "shard axis {axis} is zero"),
            Self::ShardNotChunkMultiple { axis } => write!(
                formatter,
                "shard axis {axis} is not an integral multiple of the logical chunk"
            ),
            Self::InitIndexOutOfRange { index, len } => write!(
                formatter,
                "init index {index} is outside the {len}-long init_time axis"
            ),
            Self::LeadIndexOutOfRange { index, len } => write!(
                formatter,
                "lead index {index} is outside the {len}-long lead_time axis"
            ),
            Self::PointOutOfRange { point, shape } => write!(
                formatter,
                "point ({}, {}) is outside the {shape} grid",
                point.lat, point.lon
            ),
        }
    }
}

impl std::error::Error for BlockError {}

/// Chunks of the inner layout per outer shard, per axis.
///
/// Both shapes are in elements, so `[1, 210, 726, 726]` shards over
/// `[1, 105, 121, 121]` chunks give `[1, 2, 6, 6]`. Zarr requires the shard
/// shape to be an integral multiple of the chunk shape.
pub fn chunks_per_shard(
    chunk_shape: GridShape,
    shard_shape: GridShape,
) -> Result<GridShape, BlockError> {
    let chunk_lengths = chunk_shape.to_array();
    let shard_lengths = shard_shape.to_array();
    if let Some(axis) = zero_axis(chunk_lengths) {
        return Err(BlockError::ZeroChunkAxis { axis });
    }
    if let Some(axis) = zero_axis(shard_lengths) {
        return Err(BlockError::ZeroShardAxis { axis });
    }
    for (axis, (&shard, &chunk)) in shard_lengths.iter().zip(&chunk_lengths).enumerate() {
        if shard % chunk != 0 {
            return Err(BlockError::ShardNotChunkMultiple { axis });
        }
    }
    Ok(GridShape::from_array(std::array::from_fn(|axis| {
        shard_lengths[axis] / chunk_lengths[axis]
    })))
}

/// Map the selected indices onto unique logical chunk tasks.
///
/// One task is produced per distinct `(lead chunk, lat chunk, lon chunk)` that
/// contains at least one selection, with the single `init_chunk` in front of
/// the key. Chunk lengths are clamped to the real array shape, leads and points
/// carry their local offsets, and duplicate selections collapse onto one slot.
/// When `selection.shard_shape` is set the same tasks are additionally grouped
/// by `chunk_index / chunks_per_shard` without dropping the logical keys.
pub fn plan_blocks(selection: &BlockSelection<'_>) -> Result<BlockPlan, BlockError> {
    plan_blocks_with_budget(selection, crate::membership::MAX_MEMBERSHIP_BYTES)
        .map(|(plan, _)| plan)
}

pub(crate) fn table_bytes<T>(len: usize) -> Result<u64, BlockError> {
    (len as u64)
        .checked_mul(size_of::<T>() as u64)
        .ok_or(BlockError::Budget)
}

/// Space required for the sorted points and at least one copy in task slots.
pub(crate) fn minimum_block_point_bytes(points: usize) -> Result<u64, BlockError> {
    table_bytes::<[PointSlot; 2]>(points)
}

/// Bound the planner's peak allocation and report the bytes retained by its
/// result, so callers can keep earlier variables' plans in the same budget.
pub(crate) fn plan_blocks_with_budget(
    selection: &BlockSelection<'_>,
    max_bytes: u64,
) -> Result<(BlockPlan, u64), BlockError> {
    let shape = selection.shape;
    let chunk = selection.chunk_shape;
    if let Some(axis) = zero_axis(chunk.to_array()) {
        return Err(BlockError::ZeroChunkAxis { axis });
    }
    if selection.init_index >= shape.init_time {
        return Err(BlockError::InitIndexOutOfRange {
            index: selection.init_index,
            len: shape.init_time,
        });
    }

    let lead_chunk = |index: u64| index / chunk.lead_time;
    let point_origin = |slot: PointSlot| {
        (
            slot.source.lat - slot.local_lat,
            slot.source.lon - slot.local_lon,
        )
    };
    let sorted_bytes = table_bytes::<u64>(selection.lead_indices.len())?
        .checked_add(table_bytes::<PointSlot>(selection.points.len())?)
        .ok_or(BlockError::Budget)?;
    let task_budget = max_bytes
        .checked_sub(sorted_bytes)
        .ok_or(BlockError::Budget)?;

    let mut leads = selection.lead_indices.to_vec();
    leads.sort_unstable();
    if let Some(index) = leads
        .iter()
        .copied()
        .find(|&index| index >= shape.lead_time)
    {
        return Err(BlockError::LeadIndexOutOfRange {
            index,
            len: shape.lead_time,
        });
    }
    leads.dedup();

    if let Some(point) = selection
        .points
        .iter()
        .copied()
        .filter(|point| point.lat >= shape.latitude || point.lon >= shape.longitude)
        .min()
    {
        return Err(BlockError::PointOutOfRange { point, shape });
    }
    let mut points: Vec<_> = selection
        .points
        .iter()
        .map(|&point| PointSlot {
            source: point,
            local_lat: point.lat % chunk.latitude,
            local_lon: point.lon % chunk.longitude,
        })
        .collect();
    points.sort_unstable_by_key(|&slot| (point_origin(slot), slot.source));
    points.dedup();

    let per_shard = selection
        .shard_shape
        .map(|shard| chunks_per_shard(chunk, shard).map(GridShape::to_array))
        .transpose()?;
    let lead_groups = || leads.chunk_by(|&a, &b| lead_chunk(a) == lead_chunk(b));
    let point_groups = || points.chunk_by(|&a, &b| point_origin(a) == point_origin(b));
    let lead_group_count = lead_groups().count();
    let point_group_count = point_groups().count();
    let task_count = lead_group_count
        .checked_mul(point_group_count)
        .ok_or(BlockError::Budget)?;
    let lead_slots = leads
        .len()
        .checked_mul(point_group_count)
        .ok_or(BlockError::Budget)?;
    let point_slots = points
        .len()
        .checked_mul(lead_group_count)
        .ok_or(BlockError::Budget)?;
    let point_bytes = table_bytes::<PointSlot>(point_slots)?;
    let task_bytes = table_bytes::<ChunkTask>(task_count)?
        .checked_add(table_bytes::<LeadSlot>(lead_slots)?)
        .and_then(|bytes| bytes.checked_add(point_bytes))
        .filter(|&bytes| bytes <= task_budget)
        .ok_or(BlockError::Budget)?;

    let mut tasks = Vec::with_capacity(task_count);
    let init_chunk = selection.init_index / chunk.init_time;
    for selected_leads in lead_groups() {
        for selected_points in point_groups() {
            let (lat_start, lon_start) = point_origin(selected_points[0]);
            let indices = [
                init_chunk,
                lead_chunk(selected_leads[0]),
                lat_start / chunk.latitude,
                lon_start / chunk.longitude,
            ];
            tasks.push(ChunkTask {
                key: ChunkKey::new(indices),
                shape: edge_shape(shape, chunk, indices),
                leads: selected_leads
                    .iter()
                    .map(|&index| LeadSlot {
                        source_index: index,
                        local_index: index % chunk.lead_time,
                    })
                    .collect(),
                points: selected_points.to_vec(),
            });
        }
    }
    drop(leads);
    drop(points);

    let (shards, shard_bytes) = match per_shard {
        Some(per_shard) => group_shards(&tasks, per_shard, max_bytes - task_bytes)?,
        None => (Vec::new(), 0),
    };
    Ok((BlockPlan { tasks, shards }, task_bytes + shard_bytes))
}

fn group_shards(
    tasks: &[ChunkTask],
    per_shard: ChunkIndices,
    max_bytes: u64,
) -> Result<(Vec<ShardGroup>, u64), BlockError> {
    let index_bytes = table_bytes::<(ChunkIndices, usize)>(tasks.len())?;
    let shard_budget = max_bytes
        .checked_sub(index_bytes)
        .ok_or(BlockError::Budget)?;
    let mut by_shard: Vec<_> = tasks
        .iter()
        .enumerate()
        .map(|(position, task)| {
            let shard: ChunkIndices =
                std::array::from_fn(|axis| task.key.indices[axis] / per_shard[axis]);
            (shard, position)
        })
        .collect();
    by_shard.sort_unstable();
    let groups = || by_shard.chunk_by(|a, b| a.0 == b.0);
    let group_count = groups().count();
    let shard_bytes = table_bytes::<ShardGroup>(group_count)?
        .checked_add(table_bytes::<usize>(tasks.len())?)
        .filter(|&bytes| bytes <= shard_budget)
        .ok_or(BlockError::Budget)?;
    let mut shards = Vec::with_capacity(group_count);
    for group in groups() {
        shards.push(ShardGroup {
            indices: group[0].0,
            task_indices: group.iter().map(|&(_, position)| position).collect(),
        });
    }
    Ok((shards, shard_bytes))
}

fn edge_shape(shape: GridShape, chunk: GridShape, indices: ChunkIndices) -> GridShape {
    let lengths = shape.to_array();
    let chunk_lengths = chunk.to_array();
    GridShape::from_array(std::array::from_fn(|axis| {
        edge_length(lengths[axis], chunk_lengths[axis], indices[axis])
    }))
}

/// Length of chunk `chunk_index` on an axis that is `axis_len` elements long.
fn edge_length(axis_len: u64, chunk_len: u64, chunk_index: u64) -> u64 {
    // `chunk_index` is bounded by the axis chunk count computed from the same
    // lengths, so the product cannot pass `axis_len`; saturating keeps the
    // arithmetic total for any caller that builds a key by hand.
    let start = chunk_index.saturating_mul(chunk_len);
    axis_len.saturating_sub(start).min(chunk_len)
}

fn zero_axis(lengths: ChunkIndices) -> Option<usize> {
    lengths.iter().position(|&length| length == 0)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Validated sample layout: 209 lead times, 721 x 1440 grid, inner logical
    /// chunk `[1, 105, 121, 121]` (research.md, 首版编码兼容矩阵).
    fn sample_shape() -> GridShape {
        GridShape::from_slice(&[1, 209, 721, 1440]).expect("four axes")
    }

    fn sample_chunk() -> GridShape {
        GridShape::new(1, 105, 121, 121)
    }

    fn sample_selection<'a>(leads: &'a [u64], points: &'a [GridPoint]) -> BlockSelection<'a> {
        BlockSelection {
            shape: sample_shape(),
            chunk_shape: sample_chunk(),
            init_index: 0,
            lead_indices: leads,
            points,
            shard_shape: None,
        }
    }

    /// Sample lead schedule: hourly to 120 h (indices 0..=120), then every 3 h,
    /// so index 121 is 123 h and the count of leads at or below 121 h is 121.
    fn sample_lead_hours(index: u64) -> u64 {
        if index <= 120 {
            index
        } else {
            120 + 3 * (index - 120)
        }
    }

    #[test]
    fn shape_helpers_keep_axis_order() {
        // The validated array shape arrives as a four-element vector.
        let shape = GridShape::from_slice(&[1, 209, 721, 1440]).expect("four axes");
        assert_eq!(shape, GridShape::new(1, 209, 721, 1440));
        assert_eq!(shape.to_array(), [1, 209, 721, 1440]);
        assert_eq!(GridShape::from_array([1, 209, 721, 1440]), shape);
        assert_eq!(shape.to_string(), "1x209x721x1440");
        // Extra, missing or empty axes belong to rejected layouts.
        assert_eq!(GridShape::from_slice(&[1, 209, 721]), None);
        assert_eq!(GridShape::from_slice(&[1, 209, 721, 1440, 1]), None);
        assert_eq!(GridShape::from_slice(&[]), None);
    }

    #[test]
    fn origin_point_all_leads_spans_two_lead_chunks() {
        let leads: Vec<u64> = (0..209).collect();
        let points = [GridPoint::new(0, 0)];
        let plan = plan_blocks(&sample_selection(&leads, &points)).expect("sample plan");

        // 209 lead values over a lead chunk of 105 are exactly two chunks,
        // 0..=104 and 105..=208, with the edge chunk clamped to 104.
        assert_eq!(plan.len(), 2);
        let keys: Vec<ChunkIndices> = plan.tasks.iter().map(|task| task.key.indices).collect();
        assert_eq!(keys, vec![[0, 0, 0, 0], [0, 1, 0, 0]]);

        let first = &plan.tasks[0];
        assert_eq!(first.shape, GridShape::new(1, 105, 121, 121));
        assert_eq!(first.leads.len(), 105);
        assert_eq!(first.leads.first().unwrap().source_index, 0);
        assert_eq!(first.leads.last().unwrap().source_index, 104);
        assert_eq!(first.leads.last().unwrap().local_index, 104);

        let second = &plan.tasks[1];
        assert_eq!(second.shape, GridShape::new(1, 104, 121, 121));
        assert_eq!(second.leads.len(), 104);
        assert_eq!(second.leads.first().unwrap().source_index, 105);
        assert_eq!(second.leads.first().unwrap().local_index, 0);
        assert_eq!(second.leads.last().unwrap().source_index, 208);
        assert_eq!(second.leads.last().unwrap().local_index, 103);

        // The origin point sits at the first offset of one spatial chunk.
        for task in &plan.tasks {
            assert_eq!(
                task.points,
                vec![PointSlot {
                    source: GridPoint::new(0, 0),
                    local_lat: 0,
                    local_lon: 0,
                }]
            );
        }
        assert_eq!(plan.tasks[0].offsets(sample_chunk()), [0, 0, 0, 0]);
        assert_eq!(plan.tasks[1].offsets(sample_chunk()), [0, 105, 0, 0]);
    }

    #[test]
    fn lead_window_120_to_144_hours_skips_the_first_lead_chunk() {
        let window: Vec<u64> = (0..209)
            .filter(|&index| (120..=144).contains(&sample_lead_hours(index)))
            .collect();
        // 120 h, then 123..=144 h every 3 h: nine leads, all inside 105..=208.
        assert_eq!(window, vec![120, 121, 122, 123, 124, 125, 126, 127, 128]);
        assert_eq!(sample_lead_hours(121), 123);
        assert_eq!(sample_lead_hours(128), 144);

        let points = [GridPoint::new(0, 0)];
        let plan = plan_blocks(&sample_selection(&window, &points)).expect("window plan");
        assert_eq!(plan.len(), 1);
        let task = &plan.tasks[0];
        assert_eq!(task.key.indices, [0, 1, 0, 0]);
        assert_eq!(task.shape.lead_time, 104);
        let locals: Vec<u64> = task.leads.iter().map(|slot| slot.local_index).collect();
        assert_eq!(locals, (15..=23).collect::<Vec<_>>());
        let hours: Vec<u64> = task
            .leads
            .iter()
            .map(|slot| sample_lead_hours(slot.source_index))
            .collect();
        assert_eq!(hours, (120..=144).step_by(3).collect::<Vec<_>>());

        // Control: the same point over every lead does include the first chunk.
        let all: Vec<u64> = (0..209).collect();
        let full = plan_blocks(&sample_selection(&all, &points)).expect("full plan");
        assert!(full.tasks.iter().any(|task| task.key.indices[1] == 0));
        assert!(plan.tasks.iter().all(|task| task.key.indices[1] != 0));
    }

    #[test]
    fn edge_chunks_use_the_actual_array_lengths() {
        let shape = sample_shape();
        let chunk = sample_chunk();
        assert_eq!(209 % 105, 104);
        assert_eq!(
            shape.chunk_count(chunk).expect("chunk count"),
            GridShape::new(1, 2, 6, 12)
        );

        // Last latitude and longitude index of the real 721 x 1440 grid.
        let leads = [208u64];
        let points = [GridPoint::new(720, 1439)];
        let plan = plan_blocks(&sample_selection(&leads, &points)).expect("edge plan");
        assert_eq!(plan.len(), 1);
        let task = &plan.tasks[0];
        assert_eq!(task.key.indices, [0, 1, 5, 11]);
        assert_eq!(task.shape, GridShape::new(1, 104, 116, 109));
        assert_eq!(task.offsets(chunk), [0, 105, 605, 1331]);
        assert_eq!(task.points.len(), 1);
        assert_eq!(task.points[0].local_lat, 720 - 605);
        assert_eq!(task.points[0].local_lon, 1439 - 1331);
        assert_eq!(task.leads[0].local_index, 208 - 105);
    }

    #[test]
    fn shard_groups_hold_two_lat_lon_chunks_per_shard() {
        let chunk = sample_chunk();
        let shard = GridShape::new(1, 105, 242, 242);
        assert_eq!(
            chunks_per_shard(chunk, shard).expect("shard division"),
            GridShape::new(1, 1, 2, 2)
        );

        let leads = [0u64, 105];
        let points = [
            GridPoint::new(0, 0),
            GridPoint::new(121, 121),
            GridPoint::new(242, 242),
            GridPoint::new(363, 363),
        ];
        let plan = plan_blocks(&BlockSelection {
            shard_shape: Some(shard),
            ..sample_selection(&leads, &points)
        })
        .expect("sharded plan");

        assert_eq!(plan.len(), 8);
        let groups: Vec<(ChunkIndices, Vec<usize>)> = plan
            .shards
            .iter()
            .map(|group| (group.indices, group.task_indices.clone()))
            .collect();
        assert_eq!(
            groups,
            vec![
                ([0, 0, 0, 0], vec![0, 1]),
                ([0, 0, 1, 1], vec![2, 3]),
                ([0, 1, 0, 0], vec![4, 5]),
                ([0, 1, 1, 1], vec![6, 7]),
            ]
        );

        // Two latitude/longitude chunks share each shard; the lead chunks do not.
        let first: Vec<(u64, u64)> = plan
            .tasks_in_shard(&plan.shards[0])
            .map(|task| (task.key.indices[2], task.key.indices[3]))
            .collect();
        assert_eq!(first, vec![(0, 0), (1, 1)]);
        let lead_shards: Vec<u64> = plan
            .tasks_in_shard(&plan.shards[3])
            .map(|task| task.key.indices[1])
            .collect();
        assert_eq!(lead_shards, vec![1, 1]);
        assert!(plan
            .shards
            .iter()
            .all(|group| group.task_indices.len() == 2));
    }

    #[test]
    fn real_sample_shard_shape_merges_points_of_one_chunk() {
        // Research sample: shard [1, 210, 726, 726] over chunk [1, 105, 121, 121].
        let chunk = sample_chunk();
        let shard = GridShape::new(1, 210, 726, 726);
        assert_eq!(
            chunks_per_shard(chunk, shard).expect("shard division"),
            GridShape::new(1, 2, 6, 6)
        );

        let leads = [0u64];
        let points = [
            GridPoint::new(605, 1331),
            GridPoint::new(0, 0),
            GridPoint::new(720, 1439),
        ];
        let plan = plan_blocks(&BlockSelection {
            shard_shape: Some(shard),
            ..sample_selection(&leads, &points)
        })
        .expect("sample shard plan");

        // (605, 1331) and (720, 1439) share chunk (5, 11) and therefore one task.
        assert_eq!(plan.len(), 2);
        assert_eq!(plan.tasks[0].key.indices, [0, 0, 0, 0]);
        assert_eq!(plan.tasks[1].key.indices, [0, 0, 5, 11]);
        let shared = &plan.tasks[1];
        assert_eq!(shared.points.len(), 2);
        assert_eq!(shared.points[0].local_lat, 0);
        assert_eq!(shared.points[1].local_lat, 115);
        assert_eq!(shared.points[1].local_lon, 108);
        let shards: Vec<ChunkIndices> = plan.shards.iter().map(|group| group.indices).collect();
        assert_eq!(shards, vec![[0, 0, 0, 0], [0, 0, 0, 1]]);
        assert_eq!(plan.shards[1].task_indices, vec![1]);
    }

    #[test]
    fn duplicate_points_and_leads_produce_one_task_per_key() {
        let leads = [105u64, 0, 105];
        let points = [
            GridPoint::new(5, 7),
            GridPoint::new(5, 7),
            GridPoint::new(0, 0),
            GridPoint::new(0, 0),
        ];
        let plan = plan_blocks(&sample_selection(&leads, &points)).expect("dedup plan");

        // Two lead chunks times one (lat, lon) chunk; every key appears once.
        assert_eq!(plan.len(), 2);
        assert_eq!(plan.tasks[0].key.indices, [0, 0, 0, 0]);
        assert_eq!(plan.tasks[1].key.indices, [0, 1, 0, 0]);
        for task in &plan.tasks {
            assert_eq!(task.leads.len(), 1);
            assert_eq!(task.points.len(), 2);
            let sources: Vec<GridPoint> = task.points.iter().map(|slot| slot.source).collect();
            assert_eq!(sources, vec![GridPoint::new(0, 0), GridPoint::new(5, 7)]);
        }
        assert_eq!(plan.tasks[1].leads[0].source_index, 105);
        assert_eq!(plan.tasks[1].leads[0].local_index, 0);
        assert_eq!(plan.tasks[0].leads[0].local_index, 0);

        // The same key cannot be produced twice from repeated selections.
        let keys: Vec<ChunkIndices> = plan.tasks.iter().map(|task| task.key.indices).collect();
        let mut unique = keys.clone();
        unique.dedup();
        assert_eq!(keys, unique);
    }

    #[test]
    fn no_leads_or_no_points_produce_no_tasks() {
        let points = [GridPoint::new(10, 10)];
        let empty_leads: [u64; 0] = [];
        let plan = plan_blocks(&sample_selection(&empty_leads, &points)).expect("no lead plan");
        assert!(plan.is_empty());
        assert!(plan.tasks.is_empty());
        assert!(plan.shards.is_empty());

        let leads = [0u64, 208];
        let empty_points: [GridPoint; 0] = [];
        let plan = plan_blocks(&sample_selection(&leads, &empty_points)).expect("no point plan");
        assert_eq!(plan.len(), 0);
        assert!(plan.shards.is_empty());
    }

    #[test]
    fn tasks_are_lexicographic_and_input_order_independent() {
        let leads = [208u64, 105, 0, 104];
        let points = [
            GridPoint::new(363, 0),
            GridPoint::new(0, 1439),
            GridPoint::new(0, 0),
        ];
        let plan = plan_blocks(&sample_selection(&leads, &points)).expect("ordered plan");

        let mut reversed_leads = leads;
        reversed_leads.reverse();
        let mut reversed_points = points;
        reversed_points.reverse();
        let reversed = plan_blocks(&sample_selection(&reversed_leads, &reversed_points))
            .expect("reversed plan");
        assert_eq!(plan, reversed);

        let keys: Vec<ChunkIndices> = plan.tasks.iter().map(|task| task.key.indices).collect();
        let mut sorted = keys.clone();
        sorted.sort_unstable();
        assert_eq!(keys, sorted);
        for task in &plan.tasks {
            assert_eq!(plan.task(task.key), Some(task));
        }
        let mut locals: Vec<u64> = plan.tasks[0].leads.iter().map(|s| s.local_index).collect();
        let ascending = locals.clone();
        locals.sort_unstable();
        assert_eq!(locals, ascending);
    }

    #[test]
    fn retained_plan_size_includes_nested_task_and_shard_vectors() {
        let leads = [0, 2, 3];
        let points = [GridPoint::new(0, 0), GridPoint::new(2, 1)];
        let selection = BlockSelection {
            shape: GridShape::new(1, 4, 4, 4),
            chunk_shape: GridShape::new(1, 2, 2, 2),
            init_index: 0,
            lead_indices: &leads,
            points: &points,
            shard_shape: Some(GridShape::new(1, 2, 4, 4)),
        };
        let (plan, retained) = plan_blocks_with_budget(&selection, u64::MAX).unwrap();
        let actual = plan.tasks.capacity() * size_of::<ChunkTask>()
            + plan
                .tasks
                .iter()
                .map(|task| {
                    task.leads.capacity() * size_of::<LeadSlot>()
                        + task.points.capacity() * size_of::<PointSlot>()
                })
                .sum::<usize>()
            + plan.shards.capacity() * size_of::<ShardGroup>()
            + plan
                .shards
                .iter()
                .map(|group| group.task_indices.capacity() * size_of::<usize>())
                .sum::<usize>();
        assert_eq!(retained, actual as u64);
        let shard_scratch = table_bytes::<(ChunkIndices, usize)>(plan.len()).unwrap();
        assert_eq!(
            plan_blocks_with_budget(&selection, retained + shard_scratch - 1),
            Err(BlockError::Budget)
        );
        assert_eq!(
            plan_blocks_with_budget(&selection, retained + shard_scratch),
            Ok((plan, retained))
        );
    }

    #[test]
    fn invalid_selections_are_rejected() {
        let leads = [0u64];
        let points = [GridPoint::new(0, 0)];

        let plan = plan_blocks(&BlockSelection {
            chunk_shape: GridShape::new(0, 105, 121, 121),
            ..sample_selection(&leads, &points)
        });
        assert_eq!(plan.unwrap_err(), BlockError::ZeroChunkAxis { axis: 0 });

        let plan = plan_blocks(&BlockSelection {
            init_index: 1,
            ..sample_selection(&leads, &points)
        });
        assert_eq!(
            plan.unwrap_err(),
            BlockError::InitIndexOutOfRange { index: 1, len: 1 }
        );

        let bad_leads = [0u64, 104, 209];
        let plan = plan_blocks(&sample_selection(&bad_leads, &points));
        assert_eq!(
            plan.unwrap_err(),
            BlockError::LeadIndexOutOfRange {
                index: 209,
                len: 209
            }
        );

        let bad_points = [GridPoint::new(720, 1440), GridPoint::new(721, 0)];
        let plan = plan_blocks(&sample_selection(&leads, &bad_points));
        assert_eq!(
            plan.unwrap_err(),
            BlockError::PointOutOfRange {
                point: GridPoint::new(720, 1440),
                shape: sample_shape(),
            }
        );

        let plan = plan_blocks(&BlockSelection {
            shard_shape: Some(GridShape::new(1, 210, 250, 242)),
            ..sample_selection(&leads, &points)
        });
        assert_eq!(
            plan.unwrap_err(),
            BlockError::ShardNotChunkMultiple { axis: 2 }
        );

        let plan = plan_blocks(&BlockSelection {
            shard_shape: Some(GridShape::new(1, 0, 242, 242)),
            ..sample_selection(&leads, &points)
        });
        assert_eq!(plan.unwrap_err(), BlockError::ZeroShardAxis { axis: 1 });

        assert_eq!(
            sample_shape().chunk_count(GridShape::new(1, 0, 121, 121)),
            Err(BlockError::ZeroChunkAxis { axis: 1 })
        );
        assert_eq!(
            chunks_per_shard(sample_chunk(), GridShape::new(1, 100, 242, 242)),
            Err(BlockError::ShardNotChunkMultiple { axis: 1 })
        );
    }
}
