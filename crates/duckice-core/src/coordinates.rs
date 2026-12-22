//! Coordinate and time-axis validation for the four-dimensional forecast grid.
//!
//! The source dimensions are `init_time` (int64 UTC epoch seconds with the
//! proleptic Gregorian calendar, whose days are always 86,400 seconds, so no
//! leap-second table is applied), `lead_time` (float64 seconds), `latitude`
//! and `longitude` (float64 degrees). The rules follow the coding matrix in
//! `specs/001-read-icechunk/research.md` and the closed-range semantics of
//! `specs/001-read-icechunk/contracts/sql-interface.md`:
//!
//! * `init_time` seconds convert to epoch microseconds with a checked multiply.
//!   The requested UTC instant must match exactly one source value; a missing
//!   instant is a selection error and a duplicated one is a layout error.
//! * `lead_time` accepts only finite, non-negative, exactly integral seconds up
//!   to 2^53-1; 1800 is valid and 0.5 is not. Actual source indices are kept,
//!   so non-uniform lead times are never inferred from their position.
//! * `latitude` and `longitude` are finite, strictly monotonic one-dimensional
//!   axes. Latitude stays within [-90, 90] and longitude within [-180, 180).
//!   Point selection is an exact value match, never the nearest grid point. A
//!   rectangle selects a closed index span on each axis, handles descending
//!   latitude and treats an eastern bound of 180 degrees as the domain edge
//!   without wrapping to or duplicating -180.
//! * `valid_time` is `init_time_us + lead_seconds * 1_000_000`, computed with
//!   checked arithmetic.
//!
//! Every failure is either a layout error (FFI code 6, the source axis is not
//! usable) or a selection error (FFI code 7, the request does not match the
//! source). Messages are static, so diagnostics never echo source values,
//! URLs or credentials.

use std::fmt;

/// FFI error code for an unsupported source layout.
pub const LAYOUT_CODE: u32 = 6;
/// FFI error code for an unusable selection.
pub const SELECTION_CODE: u32 = 7;
/// Microseconds in one second.
pub const MICROS_PER_SECOND: i64 = 1_000_000;
/// Largest lead time, in seconds, that an f64 represents exactly: 2^53 - 1.
pub const MAX_EXACT_LEAD_SECONDS: f64 = 9_007_199_254_740_991.0;

const LATITUDE_MIN: f64 = -90.0;
const LATITUDE_MAX: f64 = 90.0;
const LONGITUDE_MIN: f64 = -180.0;
const LONGITUDE_MAX: f64 = 180.0;

/// The two spatial coordinate axes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Axis {
    Latitude,
    Longitude,
}

impl Axis {
    /// Stable axis name used by bindings and diagnostics.
    pub const fn name(self) -> &'static str {
        match self {
            Self::Latitude => "latitude",
            Self::Longitude => "longitude",
        }
    }

    fn contains(self, value: f64) -> bool {
        match self {
            // Latitude includes both poles.
            Self::Latitude => (LATITUDE_MIN..=LATITUDE_MAX).contains(&value),
            // Longitude excludes the antimeridian duplicate at +180.
            Self::Longitude => (LONGITUDE_MIN..LONGITUDE_MAX).contains(&value),
        }
    }
}

/// Strict ordering of a validated coordinate axis.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AxisOrder {
    Ascending,
    Descending,
}

/// Closed index span `start..=end` over a source coordinate axis.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct IndexRange {
    start: usize,
    end: usize,
}

impl IndexRange {
    /// Build a closed span. Returns `None` when `end < start` (empty span).
    pub fn new(start: usize, end: usize) -> Option<Self> {
        if start <= end {
            Some(Self { start, end })
        } else {
            None
        }
    }

    /// First selected source index.
    pub const fn start(&self) -> usize {
        self.start
    }

    /// Last selected source index, inclusive.
    pub const fn end(&self) -> usize {
        self.end
    }

    /// Number of selected indices; always at least one.
    pub const fn len(&self) -> usize {
        self.end - self.start + 1
    }

    /// Whether the span contains no indices. Spans are non-empty by
    /// construction, so this exists only for API completeness.
    pub const fn is_empty(&self) -> bool {
        false
    }

    /// Iterate the selected indices in source order.
    pub fn iter(&self) -> impl Iterator<Item = usize> + '_ {
        self.start..=self.end
    }
}

impl IntoIterator for IndexRange {
    type Item = usize;
    type IntoIter = std::ops::RangeInclusive<usize>;

    fn into_iter(self) -> Self::IntoIter {
        self.start..=self.end
    }
}

/// One matched `init_time` value with its actual source index.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct InitTimeMatch {
    pub index: usize,
    pub utc_micros: i64,
}

/// One matched `lead_time` value with its actual source index.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LeadTimeMatch {
    pub index: usize,
    pub seconds: i64,
}

/// Point-matching strategy for coordinate lookups.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum MatchMode {
    /// Exact value match (`-0.0 == 0.0`); missing point is a selection error.
    #[default]
    Exact,
    /// Nearest grid point per axis (periodic 360° on longitude; ties pick the
    /// smaller source array index).
    Nearest,
}

/// One matched grid point, given as source row and column indices.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct GridPoint {
    pub row: usize,
    pub column: usize,
}

/// Closed rectangle over the grid, given as source row and column spans.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct GridWindow {
    pub rows: IndexRange,
    pub columns: IndexRange,
}

/// A validated bounding box with closed bounds.
///
/// `west` and the latitudes stay inside their coordinate domain, `east` may
/// additionally be 180 degrees, which selects up to the largest stored
/// longitude without wrapping around.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct BBox {
    west: f64,
    south: f64,
    east: f64,
    north: f64,
}

impl BBox {
    /// Validate the four bounds: all finite, west <= east, south <= north and
    /// inside the contract domains (longitude [-180, 180), latitude [-90, 90],
    /// with an eastern bound of exactly 180 allowed).
    pub fn new(west: f64, south: f64, east: f64, north: f64) -> Result<Self, CoordinateError> {
        validate_bounds(Axis::Longitude, west, east)?;
        validate_bounds(Axis::Latitude, south, north)?;
        Ok(Self {
            west,
            south,
            east,
            north,
        })
    }

    pub const fn west(&self) -> f64 {
        self.west
    }

    pub const fn south(&self) -> f64 {
        self.south
    }

    pub const fn east(&self) -> f64 {
        self.east
    }

    pub const fn north(&self) -> f64 {
        self.north
    }
}

/// A source layout that cannot be read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LayoutError {
    /// The axis is empty.
    EmptyCoordinateAxis { axis: Axis },
    /// The axis holds NaN or an infinity.
    NonFiniteCoordinate { axis: Axis },
    /// The axis holds a value outside the contract domain.
    CoordinateOutOfRange { axis: Axis },
    /// The axis is neither strictly ascending nor strictly descending.
    NotStrictlyMonotonic { axis: Axis },
    /// `init_time` seconds do not fit in epoch microseconds.
    InitTimeMicrosOverflow,
    /// The requested `init_time` instant occurs more than once.
    DuplicateInitTime,
    /// A `lead_time` value is non-finite, negative, fractional or too large.
    InvalidLeadTime,
    /// `valid_time` arithmetic leaves the epoch microsecond range.
    ValidTimeOverflow,
}

/// A request that does not match the source coordinates.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SelectionError {
    /// The requested ensemble statistic is absent from this snapshot.
    StatisticNotFound,
    /// The requested UTC instant is absent from `init_time`.
    InitTimeNotFound,
    /// The lead-time bounds are negative, inverted or not from i64 seconds.
    LeadTimeRangeInvalid,
    /// A point coordinate is non-finite or outside its domain.
    PointOutOfRange { axis: Axis },
    /// A point coordinate has no exact match in the source axis.
    PointNotFound { axis: Axis },
    /// The rectangle bounds are non-finite, inverted or outside the domain.
    InvalidBBox,
}

/// Coordinate validation failure, classified with the FFI v1 error codes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CoordinateError {
    Layout(LayoutError),
    Selection(SelectionError),
}

impl CoordinateError {
    /// FFI v1 error code: 6 for layout, 7 for selection.
    pub const fn code(&self) -> u32 {
        match self {
            Self::Layout(_) => LAYOUT_CODE,
            Self::Selection(_) => SELECTION_CODE,
        }
    }
}

impl From<LayoutError> for CoordinateError {
    fn from(error: LayoutError) -> Self {
        Self::Layout(error)
    }
}

impl From<SelectionError> for CoordinateError {
    fn from(error: SelectionError) -> Self {
        Self::Selection(error)
    }
}

impl fmt::Display for CoordinateError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let message = match self {
            Self::Layout(error) => match error {
                LayoutError::EmptyCoordinateAxis { .. } => "coordinate axis is empty",
                LayoutError::NonFiniteCoordinate { .. } => {
                    "coordinate axis contains a non-finite value"
                }
                LayoutError::CoordinateOutOfRange { .. } => {
                    "coordinate axis value is outside the supported domain"
                }
                LayoutError::NotStrictlyMonotonic { .. } => {
                    "coordinate axis is not strictly monotonic"
                }
                LayoutError::InitTimeMicrosOverflow => {
                    "init_time seconds cannot be converted to epoch microseconds"
                }
                LayoutError::DuplicateInitTime => {
                    "init_time instant occurs more than once in the source axis"
                }
                LayoutError::InvalidLeadTime => {
                    "lead_time seconds must be finite, non-negative integers within the exact \
                     float range"
                }
                LayoutError::ValidTimeOverflow => {
                    "valid_time arithmetic overflows epoch microseconds"
                }
            },
            Self::Selection(error) => match error {
                SelectionError::StatisticNotFound => {
                    "requested statistic is not present in the source axis"
                }
                SelectionError::InitTimeNotFound => {
                    "init_time instant is not present in the source axis"
                }
                SelectionError::LeadTimeRangeInvalid => {
                    "lead_time bounds must be non-negative integer seconds with the lower bound \
                     not above the upper bound"
                }
                SelectionError::PointOutOfRange { .. } => {
                    "point coordinate is not finite or outside the supported domain"
                }
                SelectionError::PointNotFound { .. } => {
                    "point coordinate is not present in the source axis"
                }
                SelectionError::InvalidBBox => {
                    "spatial bounds must be finite, inside the coordinate domain and not inverted"
                }
            },
        };
        formatter.write_str(message)
    }
}

impl std::error::Error for CoordinateError {}

/// Convert `init_time` epoch seconds to epoch microseconds.
///
/// Overflow is a layout error; the value is never truncated.
pub fn init_time_micros(seconds_since_epoch: i64) -> Result<i64, CoordinateError> {
    seconds_since_epoch
        .checked_mul(MICROS_PER_SECOND)
        .ok_or(LayoutError::InitTimeMicrosOverflow.into())
}

/// Find the unique source index whose `init_time` equals the requested UTC
/// instant in epoch microseconds.
///
/// Every axis value is converted with a checked multiply first, so an
/// unrepresentable axis is a layout error. A missing instant is a selection
/// error; an instant stored twice is a layout error.
pub fn select_init_time(
    seconds_since_epoch: &[i64],
    requested_utc_micros: i64,
) -> Result<InitTimeMatch, CoordinateError> {
    let mut matched: Option<InitTimeMatch> = None;
    for (index, &seconds) in seconds_since_epoch.iter().enumerate() {
        let utc_micros = init_time_micros(seconds)?;
        if utc_micros == requested_utc_micros {
            if matched.is_some() {
                return Err(LayoutError::DuplicateInitTime.into());
            }
            matched = Some(InitTimeMatch { index, utc_micros });
        }
    }
    matched.ok_or(SelectionError::InitTimeNotFound.into())
}

/// Validate one `lead_time` value and return its integer seconds.
///
/// Accepts finite, non-negative, exactly integral values up to 2^53-1; any
/// other value is a layout error.
pub fn lead_time_seconds(value: f64) -> Result<i64, CoordinateError> {
    if !value.is_finite() || value < 0.0 || value > MAX_EXACT_LEAD_SECONDS || value.trunc() != value
    {
        return Err(LayoutError::InvalidLeadTime.into());
    }
    // The value is integral and within 2^53-1, so the cast is exact.
    Ok(value as i64)
}

/// Select every source `lead_time` whose actual seconds fall in the closed
/// integer-second range `[min_seconds, max_seconds]`.
///
/// The returned matches keep their real source indices; positions are never
/// used to infer lead times. No match is `Ok` with an empty vector. Invalid
/// axis values are layout errors, and inverted or negative bounds are
/// selection errors.
pub fn select_lead_times(
    lead_seconds: &[f64],
    min_seconds: i64,
    max_seconds: i64,
) -> Result<Vec<LeadTimeMatch>, CoordinateError> {
    matching_lead_times(lead_seconds, min_seconds, max_seconds)?.collect()
}

pub(crate) fn matching_lead_times(
    lead_seconds: &[f64],
    min_seconds: i64,
    max_seconds: i64,
) -> Result<
    impl Iterator<Item = Result<LeadTimeMatch, CoordinateError>> + Clone + '_,
    CoordinateError,
> {
    if min_seconds < 0 || max_seconds < 0 || min_seconds > max_seconds {
        return Err(SelectionError::LeadTimeRangeInvalid.into());
    }
    Ok(lead_seconds
        .iter()
        .enumerate()
        .filter_map(move |(index, &value)| match lead_time_seconds(value) {
            Ok(seconds) if (min_seconds..=max_seconds).contains(&seconds) => {
                Some(Ok(LeadTimeMatch { index, seconds }))
            }
            Ok(_) => None,
            Err(error) => Some(Err(error)),
        }))
}

/// Convert lead seconds to microseconds with a checked multiply.
pub fn lead_time_micros(seconds: i64) -> Result<i64, CoordinateError> {
    seconds
        .checked_mul(MICROS_PER_SECOND)
        .ok_or(LayoutError::ValidTimeOverflow.into())
}

/// Compute `valid_time` in epoch microseconds from `init_time` microseconds and
/// lead seconds, checking both the multiply and the addition.
pub fn valid_time_micros(init_time_micros: i64, lead_seconds: i64) -> Result<i64, CoordinateError> {
    let offset = lead_time_micros(lead_seconds)?;
    init_time_micros
        .checked_add(offset)
        .ok_or(LayoutError::ValidTimeOverflow.into())
}

/// Validate a latitude axis and report its strict order.
pub fn validate_latitude(values: &[f64]) -> Result<AxisOrder, CoordinateError> {
    validate_axis(values, Axis::Latitude)
}

/// Validate a longitude axis and report its strict order.
pub fn validate_longitude(values: &[f64]) -> Result<AxisOrder, CoordinateError> {
    validate_axis(values, Axis::Longitude)
}

/// Find the source index of an exact latitude value.
///
/// Matching is exact: no tolerance, rounding or nearest-point fallback is
/// applied. Signed zeros compare equal because `-0.0` and `0.0` denote the
/// same degree value, and a stored NaN can never match because the axis is
/// rejected earlier as a layout error.
pub fn select_latitude_point(latitude: &[f64], value: f64) -> Result<usize, CoordinateError> {
    point_index(latitude, Axis::Latitude, value, MatchMode::Exact)
}

/// Find the source index of an exact longitude value; see
/// [`select_latitude_point`] for the matching rules.
pub fn select_longitude_point(longitude: &[f64], value: f64) -> Result<usize, CoordinateError> {
    point_index(longitude, Axis::Longitude, value, MatchMode::Exact)
}

/// Select both source indices for one exact grid point.
pub fn select_point(
    latitude: &[f64],
    longitude: &[f64],
    lat: f64,
    lon: f64,
) -> Result<GridPoint, CoordinateError> {
    Ok(GridPoint {
        row: select_latitude_point(latitude, lat)?,
        column: select_longitude_point(longitude, lon)?,
    })
}

/// Validate the latitude axis and find the nearest source index. Ties pick
/// the smaller source index for either source order.
pub fn select_nearest_latitude(latitude: &[f64], value: f64) -> Result<usize, CoordinateError> {
    point_index(latitude, Axis::Latitude, value, MatchMode::Nearest)
}

/// Validate the longitude axis and find the nearest source index using 360°
/// periodic distance. Ties pick the smaller source index for either order.
pub fn select_nearest_longitude(longitude: &[f64], value: f64) -> Result<usize, CoordinateError> {
    point_index(longitude, Axis::Longitude, value, MatchMode::Nearest)
}

/// Select both source indices for a point under the requested [`MatchMode`].
pub fn select_point_with_mode(
    latitude: &[f64],
    longitude: &[f64],
    lat: f64,
    lon: f64,
    mode: MatchMode,
) -> Result<GridPoint, CoordinateError> {
    match mode {
        MatchMode::Exact => select_point(latitude, longitude, lat, lon),
        MatchMode::Nearest => Ok(GridPoint {
            row: select_nearest_latitude(latitude, lat)?,
            column: select_nearest_longitude(longitude, lon)?,
        }),
    }
}

/// Select the closed latitude span inside `[south, north]`, for ascending and
/// descending axes alike. `Ok(None)` means no grid point intersects the band.
pub fn select_latitude_range(
    latitude: &[f64],
    south: f64,
    north: f64,
) -> Result<Option<IndexRange>, CoordinateError> {
    validate_bounds(Axis::Latitude, south, north)?;
    let order = validate_latitude(latitude)?;
    Ok(range_inside(order, latitude, south, north))
}

/// Select the closed longitude span inside `[west, east]`.
///
/// An eastern bound of 180 degrees selects up to the largest stored longitude
/// and never wraps to -180, so no point is returned twice. `Ok(None)` means no
/// grid point intersects the band.
pub fn select_longitude_range(
    longitude: &[f64],
    west: f64,
    east: f64,
) -> Result<Option<IndexRange>, CoordinateError> {
    validate_bounds(Axis::Longitude, west, east)?;
    let order = validate_longitude(longitude)?;
    Ok(range_inside(order, longitude, west, east))
}

/// Select the closed rectangle over both axes. `Ok(None)` means the rectangle
/// intersects no grid point, which yields zero rows rather than an error.
pub fn select_bbox(
    latitude: &[f64],
    longitude: &[f64],
    bbox: &BBox,
) -> Result<Option<GridWindow>, CoordinateError> {
    let Some(rows) = select_latitude_range(latitude, bbox.south, bbox.north)? else {
        return Ok(None);
    };
    let Some(columns) = select_longitude_range(longitude, bbox.west, bbox.east)? else {
        return Ok(None);
    };
    Ok(Some(GridWindow { rows, columns }))
}

fn validate_axis(values: &[f64], axis: Axis) -> Result<AxisOrder, CoordinateError> {
    if values.is_empty() {
        return Err(LayoutError::EmptyCoordinateAxis { axis }.into());
    }
    for &value in values {
        if !value.is_finite() {
            return Err(LayoutError::NonFiniteCoordinate { axis }.into());
        }
        if !axis.contains(value) {
            return Err(LayoutError::CoordinateOutOfRange { axis }.into());
        }
    }
    let first = values[0];
    if values.len() == 1 {
        return Ok(AxisOrder::Ascending);
    }
    let order = if values[1] > first {
        AxisOrder::Ascending
    } else if values[1] < first {
        AxisOrder::Descending
    } else {
        return Err(LayoutError::NotStrictlyMonotonic { axis }.into());
    };
    let mut previous = first;
    for &value in &values[1..] {
        let monotonic = match order {
            AxisOrder::Ascending => value > previous,
            AxisOrder::Descending => value < previous,
        };
        if !monotonic {
            return Err(LayoutError::NotStrictlyMonotonic { axis }.into());
        }
        previous = value;
    }
    Ok(order)
}

/// An ordered source axis borrowed for any number of lookups after validation.
#[derive(Clone, Copy)]
pub(crate) struct ValidatedAxis<'a> {
    values: &'a [f64],
    axis: Axis,
    order: AxisOrder,
    // Normalized [0,360) longitudes form two ordered runs in source order.
    split: usize,
}

impl<'a> ValidatedAxis<'a> {
    pub(crate) fn new(values: &'a [f64], axis: Axis) -> Result<Self, CoordinateError> {
        let order = validate_axis(values, axis)?;
        Ok(Self {
            values,
            axis,
            order,
            split: values.len(),
        })
    }

    pub(crate) fn from_x(values: &'a [f64]) -> Result<Self, CoordinateError> {
        let first_negative = values.first().is_some_and(|&x| x < 0.0);
        let Some(split) = values.iter().position(|&x| (x < 0.0) != first_negative) else {
            return Self::new(values, Axis::Longitude);
        };
        let order = if first_negative {
            AxisOrder::Descending
        } else {
            AxisOrder::Ascending
        };
        let invalid_order = || LayoutError::NotStrictlyMonotonic {
            axis: Axis::Longitude,
        };
        let (first, second) = values.split_at(split);
        for run in [first, second] {
            let run_order = validate_longitude(run)?;
            if run.len() > 1 && run_order != order {
                return Err(invalid_order().into());
            }
        }
        if (second[second.len() - 1] < 0.0) == first_negative {
            return Err(invalid_order().into());
        }
        Ok(Self {
            values,
            axis: Axis::Longitude,
            order,
            split,
        })
    }

    fn runs(self) -> impl Iterator<Item = (usize, Self)> + Clone + 'a {
        let (first, second) = self.values.split_at(self.split);
        [(0, first), (self.split, second)]
            .into_iter()
            .filter(|(_, run)| !run.is_empty())
            .map(move |(offset, values)| {
                (
                    offset,
                    Self {
                        values,
                        split: values.len(),
                        ..self
                    },
                )
            })
    }

    pub(crate) fn ranges(
        self,
        low: f64,
        high: f64,
    ) -> impl Iterator<Item = IndexRange> + Clone + 'a {
        self.runs().filter_map(move |(offset, run)| {
            let span = run.range(low, high)?;
            IndexRange::new(offset + span.start(), offset + span.end())
        })
    }

    pub(crate) fn values(&self) -> &'a [f64] {
        self.values
    }

    pub(crate) fn range(&self, low: f64, high: f64) -> Option<IndexRange> {
        range_inside(self.order, self.values, low, high)
    }

    pub(crate) fn select(&self, value: f64, mode: MatchMode) -> Result<usize, CoordinateError> {
        validate_point_value(self.axis, value)?;
        if self.split == self.values.len() {
            return self.index_at(value, mode);
        }
        let distance = |i: usize| {
            let d = (self.values[i] - value).abs();
            d.min(360.0 - d)
        };
        self.runs()
            .filter_map(|(offset, run)| run.index_at(value, mode).ok().map(|i| offset + i))
            .min_by(|&a, &b| distance(a).total_cmp(&distance(b)).then(a.cmp(&b)))
            .ok_or_else(|| SelectionError::PointNotFound { axis: self.axis }.into())
    }

    fn index_at(&self, value: f64, mode: MatchMode) -> Result<usize, CoordinateError> {
        let pos = insertion_point(self.order, self.values, value);
        if mode == MatchMode::Exact {
            return if self.values.get(pos) == Some(&value) {
                Ok(pos)
            } else {
                Err(SelectionError::PointNotFound { axis: self.axis }.into())
            };
        }

        let last = self.values.len() - 1;
        let neighbors = [pos.saturating_sub(1), pos.min(last)];
        let distance = |idx: usize| {
            let distance = (self.values[idx] - value).abs();
            match self.axis {
                Axis::Latitude => distance,
                Axis::Longitude => distance.min(360.0 - distance),
            }
        };
        // For periodic longitude, the ends can also be the closest values.
        let endpoints = (self.axis == Axis::Longitude).then_some([0, last]);
        let mut best = neighbors[0];
        let mut best_distance = distance(best);
        for candidate in neighbors
            .into_iter()
            .skip(1)
            .chain(endpoints.into_iter().flatten())
        {
            let d = distance(candidate);
            if d < best_distance || (d == best_distance && candidate < best) {
                best = candidate;
                best_distance = d;
            }
        }
        Ok(best)
    }
}

fn point_index(
    values: &[f64],
    axis: Axis,
    value: f64,
    mode: MatchMode,
) -> Result<usize, CoordinateError> {
    validate_point_value(axis, value)?;
    ValidatedAxis::new(values, axis)?.index_at(value, mode)
}

fn validate_bounds(axis: Axis, low: f64, high: f64) -> Result<(), CoordinateError> {
    if !low.is_finite() || !high.is_finite() {
        return Err(SelectionError::InvalidBBox.into());
    }
    let west_ok = axis.contains(low);
    // An eastern bound of exactly 180 closes the longitude domain; no stored
    // coordinate can equal it, because source longitudes stay below 180.
    let high_in_domain = match axis {
        Axis::Latitude => axis.contains(high),
        Axis::Longitude => (LONGITUDE_MIN..=LONGITUDE_MAX).contains(&high),
    };
    if !west_ok || !high_in_domain || low > high {
        return Err(SelectionError::InvalidBBox.into());
    }
    Ok(())
}

fn validate_point_value(axis: Axis, value: f64) -> Result<(), CoordinateError> {
    if !value.is_finite() || !axis.contains(value) {
        return Err(SelectionError::PointOutOfRange { axis }.into());
    }
    Ok(())
}

fn insertion_point(order: AxisOrder, values: &[f64], value: f64) -> usize {
    match order {
        AxisOrder::Ascending => values.partition_point(|&candidate| candidate < value),
        AxisOrder::Descending => values.partition_point(|&candidate| candidate > value),
    }
}

fn range_inside(order: AxisOrder, values: &[f64], low: f64, high: f64) -> Option<IndexRange> {
    let start = match order {
        AxisOrder::Ascending => values.partition_point(|&value| value < low),
        AxisOrder::Descending => values.partition_point(|&value| value > high),
    };
    let end_exclusive = match order {
        AxisOrder::Ascending => values.partition_point(|&value| value <= high),
        AxisOrder::Descending => values.partition_point(|&value| value >= low),
    };
    if start < end_exclusive {
        IndexRange::new(start, end_exclusive - 1)
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const HOUR_SECONDS: i64 = 3_600;
    const INIT_2025_01_01_UTC_SECONDS: i64 = 1_735_689_600;
    const INIT_2025_01_01_UTC_MICROS: i64 = 1_735_689_600_000_000;

    fn hit_indices(matches: &[LeadTimeMatch]) -> Vec<usize> {
        matches.iter().map(|entry| entry.index).collect()
    }

    #[test]
    fn init_time_seconds_convert_to_micros_with_sign_and_overflow_checks() {
        assert_eq!(init_time_micros(0).unwrap(), 0);
        assert_eq!(
            init_time_micros(INIT_2025_01_01_UTC_SECONDS).unwrap(),
            INIT_2025_01_01_UTC_MICROS
        );
        assert_eq!(init_time_micros(-1).unwrap(), -1_000_000);
        assert_eq!(
            init_time_micros(i64::MAX),
            Err(LayoutError::InitTimeMicrosOverflow.into())
        );
        assert_eq!(
            init_time_micros(i64::MIN),
            Err(LayoutError::InitTimeMicrosOverflow.into())
        );
        let largest = i64::MAX / MICROS_PER_SECOND;
        assert!(init_time_micros(largest).is_ok());
        assert!(init_time_micros(largest + 1).is_err());
    }

    #[test]
    fn init_time_selection_matches_the_exact_instant_and_keeps_the_index() {
        let axis = [
            INIT_2025_01_01_UTC_SECONDS,
            INIT_2025_01_01_UTC_SECONDS + 6 * HOUR_SECONDS,
            INIT_2025_01_01_UTC_SECONDS + 12 * HOUR_SECONDS,
        ];
        let matched = select_init_time(
            &axis,
            INIT_2025_01_01_UTC_MICROS + 6 * HOUR_SECONDS * 1_000_000,
        )
        .unwrap();
        assert_eq!(
            matched,
            InitTimeMatch {
                index: 1,
                utc_micros: INIT_2025_01_01_UTC_MICROS + 6 * HOUR_SECONDS * 1_000_000,
            }
        );
    }

    #[test]
    fn init_time_absent_is_a_selection_error() {
        let axis = [INIT_2025_01_01_UTC_SECONDS];
        assert_eq!(
            select_init_time(&axis, INIT_2025_01_01_UTC_MICROS + 1),
            Err(SelectionError::InitTimeNotFound.into())
        );
        assert_eq!(
            CoordinateError::Selection(SelectionError::InitTimeNotFound).code(),
            7
        );
    }

    #[test]
    fn duplicated_init_time_instant_is_a_layout_error() {
        let axis = [INIT_2025_01_01_UTC_SECONDS, INIT_2025_01_01_UTC_SECONDS];
        let error = select_init_time(&axis, INIT_2025_01_01_UTC_MICROS).unwrap_err();
        assert_eq!(error, LayoutError::DuplicateInitTime.into());
        assert_eq!(error.code(), 6);
    }

    #[test]
    fn unrepresentable_init_time_axis_is_a_layout_error_even_when_not_requested() {
        let axis = [INIT_2025_01_01_UTC_SECONDS, i64::MAX];
        assert_eq!(
            select_init_time(&axis, INIT_2025_01_01_UTC_MICROS),
            Err(LayoutError::InitTimeMicrosOverflow.into())
        );
    }

    #[test]
    fn lead_time_accepts_exact_integer_seconds_including_1800_and_rejects_0_5() {
        assert_eq!(lead_time_seconds(0.0).unwrap(), 0);
        assert_eq!(lead_time_seconds(1800.0).unwrap(), 1800);
        assert_eq!(
            lead_time_seconds(MAX_EXACT_LEAD_SECONDS).unwrap(),
            9_007_199_254_740_991
        );
        for invalid in [
            0.5,
            -1.0,
            f64::NAN,
            f64::INFINITY,
            f64::NEG_INFINITY,
            9_007_199_254_740_992.0,
        ] {
            assert_eq!(
                lead_time_seconds(invalid),
                Err(LayoutError::InvalidLeadTime.into()),
                "value {invalid} must be rejected"
            );
        }
    }

    #[test]
    fn select_lead_times_keeps_non_uniform_source_indices() {
        // Non-uniform: 0 s, 1800 s, 123 h, 119 h, 120 h and 125 h.
        let axis = [0.0, 1800.0, 442_800.0, 428_400.0, 432_000.0, 450_000.0];
        let matches = select_lead_times(&axis, 120 * HOUR_SECONDS, 124 * HOUR_SECONDS).unwrap();
        assert_eq!(hit_indices(&matches), vec![2, 4]);
        assert_eq!(matches[0].seconds, 123 * HOUR_SECONDS);
        assert_eq!(matches[1].seconds, 120 * HOUR_SECONDS);
    }

    #[test]
    fn lead_time_range_is_closed_on_both_bounds() {
        let axis = [432_000.0, 446_400.0];
        let matches = select_lead_times(&axis, 120 * HOUR_SECONDS, 124 * HOUR_SECONDS).unwrap();
        assert_eq!(hit_indices(&matches), vec![0, 1]);
        assert_eq!(matches[1].seconds, 124 * HOUR_SECONDS);
    }

    #[test]
    fn empty_lead_time_selection_is_ok_and_empty() {
        let axis = [0.0, 1800.0, 3600.0];
        let matches = select_lead_times(&axis, 120 * HOUR_SECONDS, 124 * HOUR_SECONDS).unwrap();
        assert!(matches.is_empty());
        assert_eq!(
            hit_indices(&select_lead_times(&[], 0, 0).unwrap()),
            Vec::<usize>::new()
        );
    }

    #[test]
    fn invalid_lead_time_axis_and_inverted_bounds_are_classified() {
        assert_eq!(
            select_lead_times(&[0.0, 0.5], 0, 3600),
            Err(LayoutError::InvalidLeadTime.into())
        );
        assert_eq!(
            select_lead_times(&[0.0], 10, 5),
            Err(SelectionError::LeadTimeRangeInvalid.into())
        );
        assert_eq!(
            select_lead_times(&[0.0], -1, 5),
            Err(SelectionError::LeadTimeRangeInvalid.into())
        );
    }

    #[test]
    fn valid_time_is_checked_on_multiply_and_addition() {
        assert_eq!(
            valid_time_micros(INIT_2025_01_01_UTC_MICROS, 432_000).unwrap(),
            INIT_2025_01_01_UTC_MICROS + 432_000_000_000
        );
        assert_eq!(
            valid_time_micros(INIT_2025_01_01_UTC_MICROS, 0).unwrap(),
            INIT_2025_01_01_UTC_MICROS
        );
        assert_eq!(
            lead_time_micros(i64::MAX / MICROS_PER_SECOND).unwrap(),
            (i64::MAX / MICROS_PER_SECOND) * MICROS_PER_SECOND
        );
        assert_eq!(
            lead_time_micros(i64::MAX / MICROS_PER_SECOND + 1),
            Err(LayoutError::ValidTimeOverflow.into())
        );
        assert_eq!(
            valid_time_micros(i64::MAX, 1),
            Err(LayoutError::ValidTimeOverflow.into())
        );
        assert_eq!(
            valid_time_micros(i64::MIN, -1),
            Err(LayoutError::ValidTimeOverflow.into())
        );
        assert_eq!(
            CoordinateError::Layout(LayoutError::ValidTimeOverflow).code(),
            6
        );
    }

    #[test]
    fn descending_latitude_is_accepted_and_reported() {
        let latitude = [90.0, 45.0, 0.0, -45.0, -90.0];
        assert_eq!(validate_latitude(&latitude), Ok(AxisOrder::Descending));
        assert_eq!(select_latitude_point(&latitude, 0.0).unwrap(), 2);
        assert_eq!(select_latitude_point(&latitude, 90.0).unwrap(), 0);
        assert_eq!(select_latitude_point(&latitude, -90.0).unwrap(), 4);
    }

    #[test]
    fn ascending_longitude_is_accepted_and_reported() {
        let longitude = [-180.0, -90.0, 0.0, 90.0, 179.5];
        assert_eq!(validate_longitude(&longitude), Ok(AxisOrder::Ascending));
        assert_eq!(select_longitude_point(&longitude, -180.0).unwrap(), 0);
        assert_eq!(select_longitude_point(&longitude, 179.5).unwrap(), 4);
    }

    #[test]
    fn exact_point_miss_never_falls_back_to_the_nearest_grid_point() {
        let latitude = [-90.0, -45.0, 0.0, 45.0, 90.0];
        let longitude = [-180.0, -90.0, 0.0, 90.0, 179.5];
        assert_eq!(
            select_latitude_point(&latitude, 0.1),
            Err(SelectionError::PointNotFound {
                axis: Axis::Latitude
            }
            .into())
        );
        assert_eq!(
            select_longitude_point(&longitude, 0.25),
            Err(SelectionError::PointNotFound {
                axis: Axis::Longitude
            }
            .into())
        );
        assert_eq!(
            select_point(&latitude, &longitude, 0.0, 90.0).unwrap(),
            GridPoint { row: 2, column: 3 }
        );
    }

    #[test]
    fn point_outside_the_coordinate_domain_is_a_selection_error() {
        let latitude = [-90.0, 0.0, 90.0];
        let longitude = [-180.0, 0.0, 179.5];
        assert_eq!(
            select_latitude_point(&latitude, 90.1),
            Err(SelectionError::PointOutOfRange {
                axis: Axis::Latitude
            }
            .into())
        );
        // Longitude stops below +180, which only a bounding-box east may reach.
        assert_eq!(
            select_longitude_point(&longitude, 180.0),
            Err(SelectionError::PointOutOfRange {
                axis: Axis::Longitude
            }
            .into())
        );
        assert_eq!(
            select_longitude_point(&longitude, f64::NAN),
            Err(SelectionError::PointOutOfRange {
                axis: Axis::Longitude
            }
            .into())
        );
    }

    #[test]
    fn non_monotonic_duplicated_or_unusable_axes_are_layout_errors() {
        let axis = Axis::Latitude;
        assert_eq!(
            validate_latitude(&[0.0, 1.0, 0.5]),
            Err(LayoutError::NotStrictlyMonotonic { axis }.into())
        );
        assert_eq!(
            validate_latitude(&[0.0, 0.0]),
            Err(LayoutError::NotStrictlyMonotonic { axis }.into())
        );
        assert_eq!(
            validate_latitude(&[]),
            Err(LayoutError::EmptyCoordinateAxis { axis }.into())
        );
        assert_eq!(
            validate_latitude(&[0.0, f64::NAN]),
            Err(LayoutError::NonFiniteCoordinate { axis }.into())
        );
        assert_eq!(
            validate_latitude(&[0.0, 90.5]),
            Err(LayoutError::CoordinateOutOfRange { axis }.into())
        );
        assert_eq!(
            validate_longitude(&[0.0, 180.0]),
            Err(LayoutError::CoordinateOutOfRange {
                axis: Axis::Longitude
            }
            .into())
        );
        assert_eq!(
            validate_longitude(&[-180.0, -90.0]),
            Ok(AxisOrder::Ascending)
        );
    }

    #[test]
    fn latitude_range_works_on_both_orders() {
        let descending = [90.0, 45.0, 0.0, -45.0, -90.0];
        let rows = select_latitude_range(&descending, 0.0, 45.0)
            .unwrap()
            .unwrap();
        assert_eq!((rows.start(), rows.end()), (1, 2));
        assert_eq!(rows.iter().collect::<Vec<_>>(), vec![1, 2]);

        let ascending = [-90.0, -45.0, 0.0, 45.0, 90.0];
        let rows = select_latitude_range(&ascending, 0.0, 45.0)
            .unwrap()
            .unwrap();
        assert_eq!((rows.start(), rows.end()), (2, 3));
        assert_eq!(rows.iter().collect::<Vec<_>>(), vec![2, 3]);
    }

    #[test]
    fn longitude_range_works_on_both_orders() {
        let ascending = [-180.0, -90.0, 0.0, 90.0, 179.5];
        let columns = select_longitude_range(&ascending, -90.0, 90.0)
            .unwrap()
            .unwrap();
        assert_eq!(columns.iter().collect::<Vec<_>>(), vec![1, 2, 3]);

        let descending = [179.5, 90.0, 0.0, -90.0, -180.0];
        let columns = select_longitude_range(&descending, -90.0, 90.0)
            .unwrap()
            .unwrap();
        assert_eq!(columns.iter().collect::<Vec<_>>(), vec![1, 2, 3]);
    }

    #[test]
    fn bbox_selects_closed_spans_on_both_axis_orders() {
        let bbox = BBox::new(-90.0, 0.0, 90.0, 45.0).unwrap();
        assert_eq!(
            (bbox.west(), bbox.south(), bbox.east(), bbox.north()),
            (-90.0, 0.0, 90.0, 45.0)
        );

        let descending_latitude = [90.0, 45.0, 0.0, -45.0, -90.0];
        let ascending_longitude = [-180.0, -90.0, 0.0, 90.0, 179.5];
        let window = select_bbox(&descending_latitude, &ascending_longitude, &bbox)
            .unwrap()
            .unwrap();
        assert_eq!(window.rows.iter().collect::<Vec<_>>(), vec![1, 2]);
        assert_eq!(window.columns.iter().collect::<Vec<_>>(), vec![1, 2, 3]);

        let ascending_latitude = [-90.0, -45.0, 0.0, 45.0, 90.0];
        let descending_longitude = [179.5, 90.0, 0.0, -90.0, -180.0];
        let window = select_bbox(&ascending_latitude, &descending_longitude, &bbox)
            .unwrap()
            .unwrap();
        assert_eq!(window.rows.iter().collect::<Vec<_>>(), vec![2, 3]);
        assert_eq!(window.columns.iter().collect::<Vec<_>>(), vec![1, 2, 3]);
    }

    #[test]
    fn bbox_east_at_180_does_not_wrap_or_duplicate_points() {
        let ascending = [-180.0, -90.0, 0.0, 90.0, 179.5];
        let full = BBox::new(-180.0, -90.0, 180.0, 90.0).unwrap();
        let columns = select_longitude_range(&ascending, full.west(), full.east())
            .unwrap()
            .unwrap();
        assert_eq!(columns.iter().collect::<Vec<_>>(), vec![0, 1, 2, 3, 4]);

        let east_half = BBox::new(90.0, -90.0, 180.0, 90.0).unwrap();
        let columns = select_longitude_range(&ascending, east_half.west(), east_half.east())
            .unwrap()
            .unwrap();
        assert_eq!(columns.iter().collect::<Vec<_>>(), vec![3, 4]);

        let descending = [179.5, 90.0, 0.0, -90.0, -180.0];
        let columns = select_longitude_range(&descending, full.west(), full.east())
            .unwrap()
            .unwrap();
        assert_eq!(columns.iter().collect::<Vec<_>>(), vec![0, 1, 2, 3, 4]);
    }

    #[test]
    fn bbox_without_intersecting_grid_points_is_empty_not_an_error() {
        let latitude = [-90.0, -45.0, 0.0, 45.0, 90.0];
        let longitude = [-180.0, 0.0, 179.5];
        let bbox = BBox::new(-10.0, 10.0, 10.0, 20.0).unwrap();
        assert_eq!(select_bbox(&latitude, &longitude, &bbox), Ok(None));
    }

    #[test]
    fn invalid_bbox_bounds_are_selection_errors() {
        assert_eq!(
            BBox::new(10.0, 0.0, -10.0, 20.0),
            Err(SelectionError::InvalidBBox.into())
        );
        assert_eq!(
            BBox::new(0.0, 20.0, 10.0, 10.0),
            Err(SelectionError::InvalidBBox.into())
        );
        assert_eq!(
            BBox::new(0.0, 0.0, 180.1, 20.0),
            Err(SelectionError::InvalidBBox.into())
        );
        assert_eq!(
            BBox::new(-180.1, 0.0, 10.0, 20.0),
            Err(SelectionError::InvalidBBox.into())
        );
        assert_eq!(
            BBox::new(0.0, 0.0, f64::NAN, 20.0),
            Err(SelectionError::InvalidBBox.into())
        );
        assert!(BBox::new(-180.0, -90.0, 180.0, 90.0).is_ok());
    }

    #[test]
    fn error_codes_follow_the_ffi_numbering() {
        let layout: CoordinateError = LayoutError::InvalidLeadTime.into();
        let selection: CoordinateError = SelectionError::InitTimeNotFound.into();
        assert_eq!(layout.code(), 6);
        assert_eq!(selection.code(), 7);
        assert_eq!(LAYOUT_CODE, 6);
        assert_eq!(SELECTION_CODE, 7);
    }

    #[test]
    fn diagnostics_stay_static_and_redacted() {
        let messages = [
            CoordinateError::Layout(LayoutError::NonFiniteCoordinate {
                axis: Axis::Latitude,
            })
            .to_string(),
            CoordinateError::Selection(SelectionError::PointNotFound {
                axis: Axis::Longitude,
            })
            .to_string(),
        ];
        for message in messages {
            assert!(!message.contains("http"));
            assert!(!message.contains("://"));
            assert!(!message.contains('%'));
        }
    }

    #[test]
    fn nearest_latitude_handles_ascending_descending_clamping_and_ties() {
        let asc = [-1.0, 0.0, 1.0, 2.0];
        assert_eq!(select_nearest_latitude(&asc, -5.0).unwrap(), 0);
        assert_eq!(select_nearest_latitude(&asc, 9.0).unwrap(), 3);
        assert_eq!(select_nearest_latitude(&asc, 0.4).unwrap(), 1);
        assert_eq!(select_nearest_latitude(&asc, 0.6).unwrap(), 2);
        // Equidistant tie picks smaller source index (1 over 2).
        assert_eq!(select_nearest_latitude(&asc, 0.5).unwrap(), 1);

        let desc = [2.0, 1.0, 0.0, -1.0];
        assert_eq!(select_nearest_latitude(&desc, 5.0).unwrap(), 0);
        assert_eq!(select_nearest_latitude(&desc, -5.0).unwrap(), 3);
        assert_eq!(select_nearest_latitude(&desc, 0.6).unwrap(), 1);
        assert_eq!(select_nearest_latitude(&desc, 0.4).unwrap(), 2);
        // Descending equidistant tie still picks smaller source index (1 over 2).
        assert_eq!(select_nearest_latitude(&desc, 0.5).unwrap(), 1);

        assert_eq!(select_nearest_latitude(&[34.25], 10.0).unwrap(), 0);
        assert_eq!(
            select_nearest_latitude(&asc, 90.1),
            Err(SelectionError::PointOutOfRange {
                axis: Axis::Latitude
            }
            .into())
        );
        assert_eq!(
            select_nearest_latitude(&asc, f64::NAN),
            Err(SelectionError::PointOutOfRange {
                axis: Axis::Latitude
            }
            .into())
        );
    }

    #[test]
    fn nearest_longitude_handles_periodic_seam_and_ties() {
        // 0.25 degree global grid [-180.0, ..., 179.75]
        let mut axis = Vec::with_capacity(1440);
        for i in 0..1440 {
            axis.push(-180.0 + (i as f64) * 0.25);
        }
        assert_eq!(select_nearest_longitude(&axis, 179.9).unwrap(), 0);
        assert_eq!(select_nearest_longitude(&axis, 179.85).unwrap(), 1439);
        // Exact seam midpoint between 179.75 (idx 1439) and -180.0 (idx 0): picks idx 0.
        assert_eq!(select_nearest_longitude(&axis, 179.875).unwrap(), 0);

        let symmetric = [-179.75, 0.0, 179.75];
        assert_eq!(select_nearest_longitude(&symmetric, -180.0).unwrap(), 0);
        assert_eq!(select_nearest_longitude(&symmetric, -179.9).unwrap(), 0);
        assert_eq!(select_nearest_longitude(&symmetric, 179.9).unwrap(), 2);

        let desc = [179.75, 0.0, -180.0];
        assert_eq!(select_nearest_longitude(&desc, 179.9).unwrap(), 2);
        assert_eq!(select_nearest_longitude(&desc, 179.875).unwrap(), 0);

        assert_eq!(
            select_nearest_longitude(&symmetric, 180.0),
            Err(SelectionError::PointOutOfRange {
                axis: Axis::Longitude
            }
            .into())
        );
    }

    #[test]
    fn validated_axes_preserve_ties_and_standalone_lookups_validate_axes() {
        let latitude = ValidatedAxis::new(&[4.0, 2.0, -0.0, -2.0], Axis::Latitude).unwrap();
        assert_eq!(latitude.select(0.0, MatchMode::Exact), Ok(2));
        assert_eq!(latitude.select(3.0, MatchMode::Nearest), Ok(0));
        assert_eq!(latitude.select(1.0, MatchMode::Nearest), Ok(1));
        let longitude = ValidatedAxis::new(&[179.0, 0.0, -180.0], Axis::Longitude).unwrap();
        assert_eq!(longitude.select(179.5, MatchMode::Nearest), Ok(0));
        assert_eq!(longitude.select(179.75, MatchMode::Nearest), Ok(2));

        let malformed = [1.0, 0.0, 2.0];
        let error = LayoutError::NotStrictlyMonotonic {
            axis: Axis::Latitude,
        }
        .into();
        assert_eq!(select_latitude_point(&malformed, 1.0), Err(error));
        assert_eq!(select_nearest_latitude(&malformed, 1.0), Err(error));
    }

    #[test]
    fn select_point_with_mode_dispatches_exact_and_nearest() {
        let lat = [1.0, 0.0, -1.0];
        let lon = [-180.0, 0.0, 179.5];
        assert!(select_point_with_mode(&lat, &lon, 0.2, 179.8, MatchMode::Exact).is_err());
        assert_eq!(
            select_point_with_mode(&lat, &lon, 0.2, 179.8, MatchMode::Nearest).unwrap(),
            GridPoint { row: 1, column: 0 }
        );
    }
}
