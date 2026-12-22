//! Validated, owned scan request types and geometry input budget preflight.
//!
//! This module enforces the offline input rules from
//! `specs/001-read-icechunk/contracts/sql-interface.md` and
//! `specs/001-read-icechunk/contracts/ffi-interface.md`:
//!
//! * Source exclusivity: either a direct anonymous HTTPS repository URL
//!   without `catalog_url`, or a collection ID paired with an HTTPS
//!   `catalog_url`. Userinfo, fragments, non-HTTPS schemes, and URL leakage in
//!   error messages are rejected.
//! * Version (`Main` or non-empty explicit snapshot ID), single root-group
//!   `Variable` (rejecting empty names and path traversal), UTC epoch
//!   microseconds `InitTime`, and checked non-negative `LeadHours` range.
//! * Exactly one `SpatialSelection` (`Point`, `Bbox`, or `Regions`).
//! * Geometry input budget preflight using a zero-allocation read-only WKB
//!   counter for standard 2D `Polygon` (3) and `MultiPolygon` (6).

use std::collections::HashSet;
use std::fmt;

use url::Url;

/// Byte unit of 1 MiB (2^20 bytes).
pub const MIB: u64 = 1024 * 1024;
/// Maximum raw WKB byte length for a single region (1 MiB).
pub const PER_REGION_MAX_WKB_BYTES: u64 = MIB;
/// Maximum coordinate pairs across all rings for a single region.
pub const PER_REGION_MAX_PAIRS: u64 = 65_536;
/// Maximum estimated preprocessing memory `G` for a single region (2 MiB).
pub const PER_REGION_MAX_PREPROCESS_BYTES: u64 = 2 * MIB;
/// Maximum combined raw WKB byte length across all regions in one scan (16 MiB).
pub const PER_SCAN_MAX_WKB_BYTES: u64 = 16 * MIB;
/// Maximum combined coordinate pairs across all regions in one scan.
pub const PER_SCAN_MAX_PAIRS: u64 = 1_048_576;
/// Maximum combined input + preprocessing working budget `B` in one scan (64 MiB).
pub const PER_SCAN_MAX_BUDGET_BYTES: u64 = 64 * MIB;
/// Minimum number of regions in a `read_icechunk_regions` scan.
pub const MIN_REGIONS: usize = 1;
/// Maximum number of regions in a `read_icechunk_regions` scan.
pub const MAX_REGIONS: usize = 4096;
/// Maximum number of variables in a wide-table scan.
pub const MAX_VARIABLES: usize = 64;
/// Minimum number of stations in a `points` scan.
pub const MIN_POINTS: usize = 1;
/// Maximum number of stations in a `points` scan.
pub const MAX_POINTS: usize = 4096;
/// Maximum UTF-8 byte length of a single station ID.
pub const PER_POINT_MAX_ID_BYTES: u64 = 1024;
/// Maximum combined UTF-8 byte length of all station IDs in one scan (4 MiB).
pub const PER_SCAN_MAX_POINT_ID_BYTES: u64 = 4 * MIB;

/// Output column layout class for wide-table reserved column collision checks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OutputKind {
    PointOrBbox,
    Points,
    Regions,
}

const BASE_WIDE_RESERVED_COLUMNS: &[&str] = &[
    "repo_uri",
    "snapshot_id",
    "init_time",
    "lead_time_sec",
    "valid_time",
    "latitude",
    "longitude",
];
const POINTS_WIDE_RESERVED_COLUMNS: &[&str] =
    &["point_id", "requested_latitude", "requested_longitude"];
const REGIONS_WIDE_RESERVED_COLUMNS: &[&str] = &["region_id"];

/// Return true if `name` collides (ASCII case-insensitively) with any metadata
/// column emitted in wide-table mode for `output_kind`.
pub fn is_reserved_wide_column(name: &str, output_kind: OutputKind, has_statistic: bool) -> bool {
    let lower = name.to_ascii_lowercase();
    if BASE_WIDE_RESERVED_COLUMNS.contains(&lower.as_str())
        || (has_statistic && lower == "statistic")
    {
        return true;
    }
    match output_kind {
        OutputKind::PointOrBbox => false,
        OutputKind::Points => POINTS_WIDE_RESERVED_COLUMNS.contains(&lower.as_str()),
        OutputKind::Regions => REGIONS_WIDE_RESERVED_COLUMNS.contains(&lower.as_str()),
    }
}

/// Required `region_crs` value in v1.
pub const REGION_CRS_GRID_LONLAT: &str = "grid_lonlat";
/// Required `method` value in v1.
pub const REGION_METHOD_POINTS: &str = "points";
/// Seconds per hour for `LeadHours` conversion.
pub const SECONDS_PER_HOUR: i64 = 3600;

const WKB_BYTE_ORDER_BIG_ENDIAN: u8 = 0;
const WKB_BYTE_ORDER_LITTLE_ENDIAN: u8 = 1;
const WKB_TYPE_POLYGON: u32 = 3;
const WKB_TYPE_MULTI_POLYGON: u32 = 6;
const WKB_MIN_POLYGON_HEADER_BYTES: u64 = 9; // byte order (1) + type (4) + num_rings (4)
const WKB_MIN_RING_HEADER_BYTES: u64 = 4; // num_points (4)
const WKB_COORD_PAIR_BYTES: u64 = 16; // two IEEE-754 f64 values

/// Error codes matching `specs/001-read-icechunk/contracts/ffi-interface.md`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u32)]
pub enum ErrorCode {
    Source = 1,
    Snapshot = 5,
    Selection = 7,
    RegionInput = 8,
    Resource = 9,
}

impl ErrorCode {
    /// Numeric ABI error code.
    pub const fn as_u32(self) -> u32 {
        self as u32
    }
}

/// Validation or preflight budget error produced while building a request.
///
/// Any remote URL mentioned in an error is redacted to its origin (`scheme://host[:port]`)
/// so query strings, paths, fragments, and credentials never appear in `Display` or `Debug`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RequestError {
    code: ErrorCode,
    message: String,
}

impl RequestError {
    fn new(code: ErrorCode, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }

    fn source(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::Source, message)
    }

    fn snapshot(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::Snapshot, message)
    }

    fn selection(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::Selection, message)
    }

    fn region_input(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::RegionInput, message)
    }

    fn resource(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::Resource, message)
    }

    /// FFI error category code.
    pub const fn code(&self) -> ErrorCode {
        self.code
    }

    /// Numeric FFI error code (`1`, `5`, `7`, `8`, or `9`).
    pub const fn ffi_code(&self) -> u32 {
        self.code.as_u32()
    }
}

impl fmt::Display for RequestError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for RequestError {}

/// Redact a URL string to its origin (`scheme://host[:port]`), omitting any
/// credentials, path, query string, or fragment.
pub fn redact_url_to_origin(raw: &str) -> String {
    match Url::parse(raw) {
        Ok(url) => redact_parsed_url(&url),
        Err(_) => "<invalid-url>".to_owned(),
    }
}

fn redact_parsed_url(url: &Url) -> String {
    let origin = url.origin();
    if origin.is_tuple() {
        origin.ascii_serialization()
    } else {
        format!("{}://<redacted>", url.scheme())
    }
}

fn validate_https_url(raw: &str, role: &str) -> Result<Url, RequestError> {
    if raw.trim().is_empty() {
        return Err(RequestError::source(format!(
            "{role} URL must not be empty"
        )));
    }
    let url = Url::parse(raw)
        .map_err(|_| RequestError::source(format!("invalid {role} URL (<invalid-url>)")))?;
    let origin = redact_parsed_url(&url);
    if url.scheme() != "https" {
        return Err(RequestError::source(format!(
            "{role} URL at {origin} must use HTTPS"
        )));
    }
    if url.host_str().is_none_or(str::is_empty) {
        return Err(RequestError::source(format!(
            "{role} URL at {origin} is missing a host"
        )));
    }
    if !url.username().is_empty() || url.password().is_some() {
        return Err(RequestError::source(format!(
            "{role} URL at {origin} must not contain userinfo credentials"
        )));
    }
    if url.fragment().is_some() {
        return Err(RequestError::source(format!(
            "{role} URL at {origin} must not contain a URI fragment"
        )));
    }
    Ok(url)
}

/// Exclusive scan data source: either a direct HTTPS Icechunk repository URL
/// or a STAC collection ID resolved via an explicit HTTPS `catalog_url`.
#[derive(Clone, PartialEq, Eq)]
pub enum Source {
    DirectRepo {
        repo_url: Url,
    },
    Collection {
        collection_id: String,
        catalog_url: Url,
    },
}

impl Source {
    /// Construct a direct anonymous HTTPS repository source.
    pub fn direct_repo(repo_url: &str) -> Result<Self, RequestError> {
        let repo_url = validate_https_url(repo_url, "repository")?;
        Ok(Self::DirectRepo { repo_url })
    }

    /// Construct a collection ID + explicit HTTPS STAC catalog URL source.
    pub fn collection(collection_id: &str, catalog_url: &str) -> Result<Self, RequestError> {
        if collection_id.trim().is_empty() {
            return Err(RequestError::source("collection_id must not be empty"));
        }
        if looks_like_uri_with_scheme(collection_id) {
            let origin = redact_url_to_origin(collection_id);
            return Err(RequestError::source(format!(
                "non-HTTPS URI scheme at {origin} cannot be used as collection_id"
            )));
        }
        let catalog_url = validate_https_url(catalog_url, "catalog")?;
        Ok(Self::Collection {
            collection_id: collection_id.to_owned(),
            catalog_url,
        })
    }

    /// Parse SQL `source` and optional `catalog_url` arguments while enforcing
    /// mutual exclusivity and rejecting non-HTTPS URI schemes.
    pub fn from_sql_inputs(source: &str, catalog_url: Option<&str>) -> Result<Self, RequestError> {
        if source.trim().is_empty() {
            return Err(RequestError::source("source must not be empty"));
        }
        if looks_like_uri_with_scheme(source) {
            let repo_url = validate_https_url(source, "repository")?;
            if catalog_url.is_some() {
                let origin = redact_parsed_url(&repo_url);
                return Err(RequestError::source(format!(
                    "direct repository URL at {origin} must not specify catalog_url"
                )));
            }
            return Ok(Self::DirectRepo { repo_url });
        }

        let Some(catalog_url) = catalog_url else {
            return Err(RequestError::source(
                "collection_id source requires an explicit catalog_url",
            ));
        };
        Self::collection(source, catalog_url)
    }

    /// Direct repository URL, if this is a `DirectRepo` source.
    pub fn repo_url(&self) -> Option<&Url> {
        match self {
            Self::DirectRepo { repo_url } => Some(repo_url),
            Self::Collection { .. } => None,
        }
    }

    /// Explicit catalog URL, if this is a `Collection` source.
    pub fn catalog_url(&self) -> Option<&Url> {
        match self {
            Self::DirectRepo { .. } => None,
            Self::Collection { catalog_url, .. } => Some(catalog_url),
        }
    }

    /// Collection ID, if this is a `Collection` source.
    pub fn collection_id(&self) -> Option<&str> {
        match self {
            Self::DirectRepo { .. } => None,
            Self::Collection { collection_id, .. } => Some(collection_id),
        }
    }

    /// Origin-redacted URL suitable for safe diagnostics.
    pub fn redacted_origin(&self) -> String {
        match self {
            Self::DirectRepo { repo_url } => redact_parsed_url(repo_url),
            Self::Collection { catalog_url, .. } => redact_parsed_url(catalog_url),
        }
    }
}

impl fmt::Debug for Source {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::DirectRepo { repo_url } => f
                .debug_struct("DirectRepo")
                .field("origin", &redact_parsed_url(repo_url))
                .finish(),
            Self::Collection {
                collection_id,
                catalog_url,
            } => f
                .debug_struct("Collection")
                .field("collection_id", collection_id)
                .field("catalog_origin", &redact_parsed_url(catalog_url))
                .finish(),
        }
    }
}

impl fmt::Display for Source {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::DirectRepo { repo_url } => {
                write!(f, "DirectRepo({})", redact_parsed_url(repo_url))
            }
            Self::Collection {
                collection_id,
                catalog_url,
            } => write!(
                f,
                "Collection({collection_id} @ {})",
                redact_parsed_url(catalog_url)
            ),
        }
    }
}

fn looks_like_uri_with_scheme(raw: &str) -> bool {
    raw.contains("://") || Url::parse(raw).is_ok()
}

/// Snapshot version to pin for the scan execution.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Version {
    Main,
    Snapshot(String),
}

impl Version {
    /// Validate an optional snapshot ID; `None` selects `Main` at scan start.
    pub fn from_optional(snapshot_id: Option<&str>) -> Result<Self, RequestError> {
        match snapshot_id {
            None => Ok(Self::Main),
            Some(id) => Self::snapshot(id),
        }
    }

    /// Construct an explicit snapshot version, rejecting empty or blank IDs.
    pub fn snapshot(snapshot_id: &str) -> Result<Self, RequestError> {
        if snapshot_id.is_empty() || snapshot_id.trim().is_empty() || snapshot_id.contains('\0') {
            return Err(RequestError::snapshot(
                "explicit snapshot_id must be a non-empty string",
            ));
        }
        Ok(Self::Snapshot(snapshot_id.to_owned()))
    }

    /// Explicit snapshot ID, if set.
    pub fn snapshot_id(&self) -> Option<&str> {
        match self {
            Self::Main => None,
            Self::Snapshot(id) => Some(id.as_str()),
        }
    }
}

/// Validated single root-group variable name (no path traversal or separators).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Variable(String);

impl Variable {
    /// Validate a root-group variable name, rejecting empty/blank strings,
    /// path separators (`/` and `\`), `.`, `..`, and embedded NUL bytes.
    pub fn parse(name: &str) -> Result<Self, RequestError> {
        Self::validate_name(name)?;
        Ok(Self(name.to_owned()))
    }

    fn validate_name(name: &str) -> Result<(), RequestError> {
        if name.trim().is_empty() {
            return Err(RequestError::selection("variable name must not be empty"));
        }
        if name.contains('/')
            || name.contains('\\')
            || name == "."
            || name.contains("..")
            || name.contains('\0')
        {
            return Err(RequestError::selection(
                "variable must be a single root-group name without path traversal",
            ));
        }
        Ok(())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl AsRef<str> for Variable {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for Variable {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Validated non-empty list of variables (`1..=64`) for wide-table scans.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VariableList(Vec<Variable>);

impl VariableList {
    /// Validate a wide-table column name without allocating an owned variable.
    pub fn validate_name(name: &str) -> Result<(), RequestError> {
        Variable::validate_name(name)?;
        if name.chars().any(char::is_control) {
            return Err(RequestError::selection(
                "variable name must not contain control characters",
            ));
        }
        Ok(())
    }

    /// Validate a wide-table variable list: `1..=64` valid root-group names,
    /// unique ASCII case-insensitively, and disjoint from metadata column names.
    pub fn parse_wide<'a>(
        names: impl IntoIterator<Item = &'a str>,
        output_kind: OutputKind,
        has_statistic: bool,
    ) -> Result<Self, RequestError> {
        let mut parsed = Vec::new();
        let mut seen = HashSet::new();
        for name in names {
            if parsed.len() >= MAX_VARIABLES {
                return Err(RequestError::resource(
                    "variables list exceeds the maximum of 64 variables",
                ));
            }
            Self::validate_name(name)?;
            if is_reserved_wide_column(name, output_kind, has_statistic) {
                return Err(RequestError::selection(format!(
                    "variable name '{name}' collides with a wide-table metadata column",
                )));
            }
            let key = name.to_ascii_lowercase();
            if !seen.insert(key) {
                return Err(RequestError::selection(
                    "variables list contains duplicate names (case-insensitive)",
                ));
            }
            parsed.push(Variable(name.to_owned()));
        }
        if parsed.is_empty() {
            return Err(RequestError::selection(
                "variables list must contain at least one variable",
            ));
        }
        Ok(Self(parsed))
    }

    pub fn as_slice(&self) -> &[Variable] {
        &self.0
    }

    pub fn len(&self) -> usize {
        self.0.len()
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn into_strings(self) -> Vec<String> {
        self.0.into_iter().map(|v| v.0).collect()
    }
}

/// Validate that a station ID contains a non-whitespace character.
pub fn validate_point_id(id: &str) -> Result<(), RequestError> {
    if id.trim().is_empty() {
        return Err(RequestError::selection("point id must be non-blank"));
    }
    Ok(())
}

/// Validate batch `points` count (`1..=4096`), non-blank unique IDs, ID byte
/// budgets (`<= 1024 B` each, `<= 4 MiB` total), and coordinate domains before
/// any network access or allocation of owned station buffers.
pub fn preflight_points(points: &[(&str, f64, f64)]) -> Result<(), RequestError> {
    if points.is_empty() {
        return Err(RequestError::selection(
            "points list must contain between 1 and 4096 entries",
        ));
    }
    if points.len() > MAX_POINTS {
        return Err(RequestError::resource(
            "points list exceeds the maximum of 4096 entries",
        ));
    }
    let mut total_id_bytes: u64 = 0;
    for &(id, lat, lon) in points {
        validate_point_id(id)?;
        let id_bytes = id.len() as u64;
        if id_bytes > PER_POINT_MAX_ID_BYTES {
            return Err(RequestError::resource(
                "point id exceeds per-point 1024 byte limit",
            ));
        }
        total_id_bytes = total_id_bytes
            .checked_add(id_bytes)
            .ok_or_else(|| RequestError::resource("point id byte total overflow"))?;
        if total_id_bytes > PER_SCAN_MAX_POINT_ID_BYTES {
            return Err(RequestError::resource(
                "total point id bytes exceed per-scan 4 MiB limit",
            ));
        }
        validate_lat(lat, "point latitude")?;
        validate_lon_half_open(lon, "point longitude")?;
    }
    let mut seen: HashSet<&str> = HashSet::with_capacity(points.len());
    for &(id, _, _) in points {
        if !seen.insert(id) {
            return Err(RequestError::selection("point ids must be unique"));
        }
    }
    Ok(())
}

/// Exact UTC initialization instant represented as epoch microseconds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct InitTime {
    utc_micros: i64,
}

impl InitTime {
    pub const fn from_utc_micros(utc_micros: i64) -> Self {
        Self { utc_micros }
    }

    pub const fn utc_micros(self) -> i64 {
        self.utc_micros
    }
}

/// Closed non-negative lead-hour interval `[min, max]` with checked conversion
/// to `i64` seconds (`* 3600`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LeadHours {
    pub min: i64,
    pub max: i64,
}

impl LeadHours {
    /// Construct and validate `[min, max]` lead hours.
    pub fn new(min: i64, max: i64) -> Result<Self, RequestError> {
        if min < 0 || max < 0 {
            return Err(RequestError::selection(
                "lead_hours and min_lead_hours must be non-negative integers",
            ));
        }
        if max < min {
            return Err(RequestError::selection(
                "lead_hours upper bound must be greater than or equal to min_lead_hours",
            ));
        }
        let range = Self { min, max };
        range.seconds_range()?;
        Ok(range)
    }

    /// Construct `[0, max]` lead hours (matching SQL default `min_lead_hours = 0`).
    pub fn from_max(max: i64) -> Result<Self, RequestError> {
        Self::new(0, max)
    }

    /// Validate that both bounds fit in `i64` seconds without overflow and
    /// return `[min_sec, max_sec]`.
    pub fn seconds_range(self) -> Result<(i64, i64), RequestError> {
        if self.min < 0 || self.max < 0 || self.max < self.min {
            return Err(RequestError::selection(
                "lead_hours bounds must satisfy 0 <= min <= max",
            ));
        }
        let min_sec = self.min.checked_mul(SECONDS_PER_HOUR).ok_or_else(|| {
            RequestError::selection("min_lead_hours overflows i64 seconds conversion")
        })?;
        let max_sec = self.max.checked_mul(SECONDS_PER_HOUR).ok_or_else(|| {
            RequestError::selection("lead_hours overflows i64 seconds conversion")
        })?;
        Ok((min_sec, max_sec))
    }

    /// Lower bound in seconds (after validation).
    pub fn min_seconds(self) -> Result<i64, RequestError> {
        self.seconds_range().map(|(min_sec, _)| min_sec)
    }

    /// Upper bound in seconds (after validation).
    pub fn max_seconds(self) -> Result<i64, RequestError> {
        self.seconds_range().map(|(_, max_sec)| max_sec)
    }

    /// Closed-interval membership check against an integer lead time in seconds.
    pub fn contains_seconds(self, lead_sec: i64) -> Result<bool, RequestError> {
        let (min_sec, max_sec) = self.seconds_range()?;
        Ok(lead_sec >= min_sec && lead_sec <= max_sec)
    }
}

/// Owned polygon/multipolygon region input.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RegionInput {
    pub id: String,
    pub wkb: Vec<u8>,
}

/// Unvalidated raw spatial parameters used to enforce mutual exclusivity
/// ("exactly one spatial selection") across point, bbox, and regions inputs.
#[derive(Debug, Clone, Default)]
pub struct SpatialSelectionParts<'a> {
    pub latitude: Option<f64>,
    pub longitude: Option<f64>,
    pub bbox: Option<[f64; 4]>,
    pub regions: Option<Vec<RegionInput>>,
    pub region_crs: Option<&'a str>,
    pub method: Option<&'a str>,
}

/// Exclusive spatial selection for `read_icechunk` / `read_icechunk_regions`.
#[derive(Debug, Clone, PartialEq)]
pub enum SpatialSelection {
    Point {
        lat: f64,
        lon: f64,
    },
    Bbox {
        west: f64,
        south: f64,
        east: f64,
        north: f64,
    },
    Regions {
        region_crs: String,
        method: String,
        regions: Vec<RegionInput>,
    },
}

impl SpatialSelection {
    /// Construct and validate an exact point selection (`lat in [-90, 90]`, `lon in [-180, 180)`).
    pub fn point(lat: f64, lon: f64) -> Result<Self, RequestError> {
        validate_lat(lat, "latitude")?;
        validate_lon_half_open(lon, "longitude")?;
        Ok(Self::Point { lat, lon })
    }

    /// Construct and validate a closed bounding box (`west in [-180, 180)`,
    /// `east in [-180, 180]`, `south..=north in [-90, 90]`, `west <= east`, `south <= north`).
    pub fn bbox(west: f64, south: f64, east: f64, north: f64) -> Result<Self, RequestError> {
        validate_lon_half_open(west, "bbox west")?;
        validate_lon_closed_east(east, "bbox east")?;
        validate_lat(south, "bbox south")?;
        validate_lat(north, "bbox north")?;
        if west > east {
            return Err(RequestError::selection(
                "bbox requires west <= east (antimeridian wrapping is not supported)",
            ));
        }
        if south > north {
            return Err(RequestError::selection("bbox requires south <= north"));
        }
        Ok(Self::Bbox {
            west,
            south,
            east,
            north,
        })
    }

    /// Construct and validate a region-list selection, including `region_crs`,
    /// `method`, region count `1..=4096`, unique non-blank IDs, read-only WKB
    /// validation, and geometry budget preflight.
    pub fn regions(
        region_crs: &str,
        method: Option<&str>,
        regions: Vec<RegionInput>,
    ) -> Result<Self, RequestError> {
        let method = method.unwrap_or(REGION_METHOD_POINTS);
        let selection = Self::Regions {
            region_crs: region_crs.to_owned(),
            method: method.to_owned(),
            regions,
        };
        selection.validate()?;
        Ok(selection)
    }

    /// Construct a `SpatialSelection` from optional SQL/FFI parts, enforcing
    /// that exactly one selection kind is provided (no half-pair coordinates,
    /// no missing selection, no conflicting selections).
    pub fn from_parts(parts: SpatialSelectionParts<'_>) -> Result<Self, RequestError> {
        let has_lat = parts.latitude.is_some();
        let has_lon = parts.longitude.is_some();
        if has_lat != has_lon {
            return Err(RequestError::selection(
                "latitude and longitude must be provided together",
            ));
        }
        let has_point = has_lat && has_lon;
        let has_bbox = parts.bbox.is_some();
        let has_regions =
            parts.regions.is_some() || parts.region_crs.is_some() || parts.method.is_some();

        let selected_count =
            usize::from(has_point) + usize::from(has_bbox) + usize::from(has_regions);
        if selected_count == 0 {
            return Err(RequestError::selection(
                "exactly one spatial selection (point, bbox, or regions) is required",
            ));
        }
        if selected_count > 1 {
            return Err(RequestError::selection(
                "only one spatial selection (point, bbox, or regions) may be specified",
            ));
        }

        if let (Some(lat), Some(lon)) = (parts.latitude, parts.longitude) {
            return Self::point(lat, lon);
        }
        if let Some([west, south, east, north]) = parts.bbox {
            return Self::bbox(west, south, east, north);
        }

        let Some(regions) = parts.regions else {
            return Err(RequestError::region_input("regions list is required"));
        };
        let Some(region_crs) = parts.region_crs else {
            return Err(RequestError::region_input("region_crs is required"));
        };
        Self::regions(region_crs, parts.method, regions)
    }

    /// Validate all invariants of the spatial selection, including geometry
    /// input budget preflight for `Regions`.
    pub fn validate(&self) -> Result<(), RequestError> {
        match self {
            Self::Point { lat, lon } => {
                validate_lat(*lat, "latitude")?;
                validate_lon_half_open(*lon, "longitude")?;
                Ok(())
            }
            Self::Bbox {
                west,
                south,
                east,
                north,
            } => {
                validate_lon_half_open(*west, "bbox west")?;
                validate_lon_closed_east(*east, "bbox east")?;
                validate_lat(*south, "bbox south")?;
                validate_lat(*north, "bbox north")?;
                if west > east {
                    return Err(RequestError::selection(
                        "bbox requires west <= east (antimeridian wrapping is not supported)",
                    ));
                }
                if south > north {
                    return Err(RequestError::selection("bbox requires south <= north"));
                }
                Ok(())
            }
            Self::Regions {
                region_crs,
                method,
                regions,
            } => {
                if region_crs != REGION_CRS_GRID_LONLAT {
                    return Err(RequestError::region_input(format!(
                        "region_crs must be '{REGION_CRS_GRID_LONLAT}'"
                    )));
                }
                if method != REGION_METHOD_POINTS {
                    return Err(RequestError::region_input(format!(
                        "method must be '{REGION_METHOD_POINTS}'"
                    )));
                }
                preflight_region_inputs(regions).map(|_| ())
            }
        }
    }
}

fn validate_lat(lat: f64, label: &str) -> Result<(), RequestError> {
    if !lat.is_finite() || !(-90.0..=90.0).contains(&lat) {
        return Err(RequestError::selection(format!(
            "{label} must be finite and within [-90, 90]"
        )));
    }
    Ok(())
}

fn validate_lon_half_open(lon: f64, label: &str) -> Result<(), RequestError> {
    if !lon.is_finite() || !(-180.0..180.0).contains(&lon) {
        return Err(RequestError::selection(format!(
            "{label} must be finite and within [-180, 180)"
        )));
    }
    Ok(())
}

fn validate_lon_closed_east(lon: f64, label: &str) -> Result<(), RequestError> {
    if !lon.is_finite() || !(-180.0..=180.0).contains(&lon) {
        return Err(RequestError::selection(format!(
            "{label} must be finite and within [-180, 180]"
        )));
    }
    Ok(())
}

/// Complete validated, owned scan request for `read_icechunk` and `read_icechunk_regions`.
#[derive(Debug, Clone, PartialEq)]
pub struct ReadRequest {
    source: Source,
    version: Version,
    variable: Variable,
    init_time: InitTime,
    lead_hours: LeadHours,
    spatial: SpatialSelection,
}

impl ReadRequest {
    /// Construct and validate a complete owned `ReadRequest`.
    pub fn new(
        source: Source,
        version: Version,
        variable: Variable,
        init_time: InitTime,
        lead_hours: LeadHours,
        spatial: SpatialSelection,
    ) -> Result<Self, RequestError> {
        if let Version::Snapshot(ref id) = version {
            Version::snapshot(id)?;
        }
        Variable::parse(variable.as_str())?;
        lead_hours.seconds_range()?;
        spatial.validate()?;
        Ok(Self {
            source,
            version,
            variable,
            init_time,
            lead_hours,
            spatial,
        })
    }

    pub fn source(&self) -> &Source {
        &self.source
    }

    pub fn version(&self) -> &Version {
        &self.version
    }

    pub fn variable(&self) -> &Variable {
        &self.variable
    }

    pub fn init_time(&self) -> InitTime {
        self.init_time
    }

    pub fn lead_hours(&self) -> LeadHours {
        self.lead_hours
    }

    pub fn spatial(&self) -> &SpatialSelection {
        &self.spatial
    }

    pub fn into_parts(
        self,
    ) -> (
        Source,
        Version,
        Variable,
        InitTime,
        LeadHours,
        SpatialSelection,
    ) {
        (
            self.source,
            self.version,
            self.variable,
            self.init_time,
            self.lead_hours,
            self.spatial,
        )
    }
}

/// Counts returned by the zero-allocation read-only WKB counter.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WkbCounts {
    pub coordinate_pairs: u64,
    pub rings: u64,
    pub polygons: u64,
}

/// Geometry budget usage calculated for one region.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RegionBudgetUsage {
    pub wkb_bytes: u64,
    pub counts: WkbCounts,
    pub preprocess_bytes_g: u64,
    pub total_bytes_b: u64,
}

/// Geometry budget summary across all regions in a scan.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ScanBudgetSummary {
    pub region_count: usize,
    pub total_wkb_bytes: u64,
    pub total_coordinate_pairs: u64,
    pub total_rings: u64,
    pub total_polygons: u64,
    pub total_budget_bytes_b: u64,
}

/// Count coordinate pairs, rings, and polygons in a standard 2D WKB `Polygon`
/// (type `3`) or `MultiPolygon` (type `6`) without allocating.
///
/// Validates byte order (`0` big-endian or `1` little-endian), exact 2D type
/// codes, non-empty counts, remaining byte lengths before traversing child
/// counts, and absence of trailing bytes. Truncation or count mismatches return
/// `ErrorCode::RegionInput`.
pub fn count_wkb(wkb: &[u8]) -> Result<WkbCounts, RequestError> {
    let mut cursor = WkbCursor::new(wkb);
    let counts = cursor.read_geometry()?;
    if cursor.remaining() != 0 {
        return Err(RequestError::region_input(
            "WKB contains trailing bytes after geometry",
        ));
    }
    Ok(counts)
}

/// Compute `G = 24 * pairs + 64 * rings + 128 * polygons` with checked integer arithmetic.
pub fn compute_region_preprocess_g(counts: WkbCounts) -> Result<u64, RequestError> {
    let pairs_term = counts
        .coordinate_pairs
        .checked_mul(24)
        .ok_or_else(|| RequestError::resource("geometry preprocessing estimate G overflowed"))?;
    let rings_term = counts
        .rings
        .checked_mul(64)
        .ok_or_else(|| RequestError::resource("geometry preprocessing estimate G overflowed"))?;
    let polys_term = counts
        .polygons
        .checked_mul(128)
        .ok_or_else(|| RequestError::resource("geometry preprocessing estimate G overflowed"))?;
    pairs_term
        .checked_add(rings_term)
        .and_then(|sum| sum.checked_add(polys_term))
        .ok_or_else(|| RequestError::resource("geometry preprocessing estimate G overflowed"))
}

/// Check per-region geometry input budget limits and compute `G` and per-region `B`.
pub fn check_region_budget(
    id_utf8_bytes: u64,
    wkb_bytes: u64,
    counts: WkbCounts,
) -> Result<RegionBudgetUsage, RequestError> {
    if wkb_bytes > PER_REGION_MAX_WKB_BYTES {
        return Err(RequestError::resource(
            "region WKB byte length exceeds per-region 1 MiB limit",
        ));
    }
    if counts.coordinate_pairs > PER_REGION_MAX_PAIRS {
        return Err(RequestError::resource(
            "region coordinate pair count exceeds per-region 65,536 limit",
        ));
    }
    let preprocess_bytes_g = compute_region_preprocess_g(counts)?;
    if preprocess_bytes_g > PER_REGION_MAX_PREPROCESS_BYTES {
        return Err(RequestError::resource(
            "region geometry preprocessing estimate exceeds 2 MiB limit",
        ));
    }
    let id_plus_wkb = id_utf8_bytes
        .checked_add(wkb_bytes)
        .ok_or_else(|| RequestError::resource("region budget B arithmetic overflow"))?;
    let doubled = id_plus_wkb
        .checked_mul(2)
        .ok_or_else(|| RequestError::resource("region budget B arithmetic overflow"))?;
    let total_bytes_b = doubled
        .checked_add(preprocess_bytes_g)
        .and_then(|v| v.checked_add(128))
        .ok_or_else(|| RequestError::resource("region budget B arithmetic overflow"))?;

    Ok(RegionBudgetUsage {
        wkb_bytes,
        counts,
        preprocess_bytes_g,
        total_bytes_b,
    })
}

/// Validate per-region and per-scan geometry budgets for pre-counted regions.
pub fn check_scan_budget<I>(entries: I) -> Result<ScanBudgetSummary, RequestError>
where
    I: IntoIterator<Item = (u64, u64, WkbCounts)>,
{
    let mut region_count: usize = 0;
    let mut total_wkb_bytes: u64 = 0;
    let mut total_coordinate_pairs: u64 = 0;
    let mut total_rings: u64 = 0;
    let mut total_polygons: u64 = 0;
    let mut total_budget_bytes_b: u64 = 0;

    for (id_utf8_bytes, wkb_bytes, counts) in entries {
        region_count = region_count
            .checked_add(1)
            .ok_or_else(|| RequestError::resource("region count overflow"))?;
        let usage = check_region_budget(id_utf8_bytes, wkb_bytes, counts)?;

        total_wkb_bytes = total_wkb_bytes
            .checked_add(usage.wkb_bytes)
            .ok_or_else(|| RequestError::resource("scan WKB byte total overflow"))?;
        if total_wkb_bytes > PER_SCAN_MAX_WKB_BYTES {
            return Err(RequestError::resource(
                "total WKB byte length exceeds per-scan 16 MiB limit",
            ));
        }

        total_coordinate_pairs = total_coordinate_pairs
            .checked_add(usage.counts.coordinate_pairs)
            .ok_or_else(|| RequestError::resource("scan coordinate pair total overflow"))?;
        if total_coordinate_pairs > PER_SCAN_MAX_PAIRS {
            return Err(RequestError::resource(
                "total coordinate pair count exceeds per-scan 1,048,576 limit",
            ));
        }

        total_rings = total_rings
            .checked_add(usage.counts.rings)
            .ok_or_else(|| RequestError::resource("scan ring count total overflow"))?;
        total_polygons = total_polygons
            .checked_add(usage.counts.polygons)
            .ok_or_else(|| RequestError::resource("scan polygon count total overflow"))?;

        total_budget_bytes_b = total_budget_bytes_b
            .checked_add(usage.total_bytes_b)
            .ok_or_else(|| RequestError::resource("scan geometry budget B overflow"))?;
        if total_budget_bytes_b > PER_SCAN_MAX_BUDGET_BYTES {
            return Err(RequestError::resource(
                "geometry input and preprocessing budget B exceeds 64 MiB limit",
            ));
        }
    }

    Ok(ScanBudgetSummary {
        region_count,
        total_wkb_bytes,
        total_coordinate_pairs,
        total_rings,
        total_polygons,
        total_budget_bytes_b,
    })
}

/// Preflight region list length, IDs, byte lengths, read-only WKB counts, and
/// geometry budget limits over owned `RegionInput` entries.
pub fn preflight_region_inputs(regions: &[RegionInput]) -> Result<ScanBudgetSummary, RequestError> {
    preflight_regions_iter(regions.iter().map(|r| (r.id.as_str(), r.wkb.as_slice())))
}

/// Preflight region list length, IDs, byte lengths, read-only WKB counts, and
/// geometry budget limits over borrowed `(&str, &[u8])` slices before copying
/// payloads into owned buffers.
pub fn preflight_regions<'a>(
    regions: &[(&'a str, &'a [u8])],
) -> Result<ScanBudgetSummary, RequestError> {
    preflight_regions_iter(regions.iter().copied())
}

fn preflight_regions_iter<'a, I>(regions: I) -> Result<ScanBudgetSummary, RequestError>
where
    I: IntoIterator<Item = (&'a str, &'a [u8])> + Clone,
{
    // Pass 1: inspect list count and raw byte lengths before hashing IDs or walking WKB bytes.
    let mut count: usize = 0;
    let mut raw_total_wkb: u64 = 0;
    let mut raw_base_b: u64 = 0;

    for (id, wkb) in regions.clone() {
        count = count
            .checked_add(1)
            .ok_or_else(|| RequestError::resource("region count overflow"))?;
        if count > MAX_REGIONS {
            return Err(RequestError::region_input(format!(
                "regions count exceeds maximum of {MAX_REGIONS}"
            )));
        }

        let wkb_len = u64::try_from(wkb.len())
            .map_err(|_| RequestError::resource("region WKB byte length overflow"))?;
        if wkb_len > PER_REGION_MAX_WKB_BYTES {
            return Err(RequestError::resource(
                "region WKB byte length exceeds per-region 1 MiB limit",
            ));
        }

        raw_total_wkb = raw_total_wkb
            .checked_add(wkb_len)
            .ok_or_else(|| RequestError::resource("scan WKB byte total overflow"))?;
        if raw_total_wkb > PER_SCAN_MAX_WKB_BYTES {
            return Err(RequestError::resource(
                "total WKB byte length exceeds per-scan 16 MiB limit",
            ));
        }

        let id_len = u64::try_from(id.len())
            .map_err(|_| RequestError::resource("region ID byte length overflow"))?;
        let base_entry_b = id_len
            .checked_add(wkb_len)
            .and_then(|s| s.checked_mul(2))
            .and_then(|s| s.checked_add(128))
            .ok_or_else(|| RequestError::resource("scan geometry budget B overflow"))?;
        raw_base_b = raw_base_b
            .checked_add(base_entry_b)
            .ok_or_else(|| RequestError::resource("scan geometry budget B overflow"))?;
        if raw_base_b > PER_SCAN_MAX_BUDGET_BYTES {
            return Err(RequestError::resource(
                "geometry input and preprocessing budget B exceeds 64 MiB limit",
            ));
        }
    }

    if count < MIN_REGIONS {
        return Err(RequestError::region_input(format!(
            "regions list must contain at least {MIN_REGIONS} region"
        )));
    }

    // Validate IDs are non-blank and unique by exact string.
    let mut seen_ids = HashSet::with_capacity(count);
    for (id, _) in regions.clone() {
        if id.is_empty() || id.trim().is_empty() {
            return Err(RequestError::region_input(
                "region id must be a non-blank string",
            ));
        }
        if !seen_ids.insert(id) {
            return Err(RequestError::region_input("region ids must be unique"));
        }
    }

    // Pass 2: walk each WKB with a read-only cursor (zero allocations) and
    // accumulate exact counts and budgets.
    let mut total_wkb_bytes: u64 = 0;
    let mut total_coordinate_pairs: u64 = 0;
    let mut total_rings: u64 = 0;
    let mut total_polygons: u64 = 0;
    let mut total_budget_bytes_b: u64 = 0;

    for (id, wkb) in regions {
        let counts = count_wkb(wkb)?;
        let id_len = u64::try_from(id.len())
            .map_err(|_| RequestError::resource("region ID byte length overflow"))?;
        let wkb_len = u64::try_from(wkb.len())
            .map_err(|_| RequestError::resource("region WKB byte length overflow"))?;
        let usage = check_region_budget(id_len, wkb_len, counts)?;

        total_wkb_bytes = total_wkb_bytes
            .checked_add(usage.wkb_bytes)
            .ok_or_else(|| RequestError::resource("scan WKB byte total overflow"))?;
        if total_wkb_bytes > PER_SCAN_MAX_WKB_BYTES {
            return Err(RequestError::resource(
                "total WKB byte length exceeds per-scan 16 MiB limit",
            ));
        }

        total_coordinate_pairs = total_coordinate_pairs
            .checked_add(usage.counts.coordinate_pairs)
            .ok_or_else(|| RequestError::resource("scan coordinate pair total overflow"))?;
        if total_coordinate_pairs > PER_SCAN_MAX_PAIRS {
            return Err(RequestError::resource(
                "total coordinate pair count exceeds per-scan 1,048,576 limit",
            ));
        }

        total_rings = total_rings
            .checked_add(usage.counts.rings)
            .ok_or_else(|| RequestError::resource("scan ring count total overflow"))?;
        total_polygons = total_polygons
            .checked_add(usage.counts.polygons)
            .ok_or_else(|| RequestError::resource("scan polygon count total overflow"))?;

        total_budget_bytes_b = total_budget_bytes_b
            .checked_add(usage.total_bytes_b)
            .ok_or_else(|| RequestError::resource("scan geometry budget B overflow"))?;
        if total_budget_bytes_b > PER_SCAN_MAX_BUDGET_BYTES {
            return Err(RequestError::resource(
                "geometry input and preprocessing budget B exceeds 64 MiB limit",
            ));
        }
    }

    Ok(ScanBudgetSummary {
        region_count: count,
        total_wkb_bytes,
        total_coordinate_pairs,
        total_rings,
        total_polygons,
        total_budget_bytes_b,
    })
}

#[derive(Clone, Copy)]
enum ByteOrder {
    BigEndian,
    LittleEndian,
}

struct WkbCursor<'a> {
    bytes: &'a [u8],
    offset: usize,
}

impl<'a> WkbCursor<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, offset: 0 }
    }

    fn remaining(&self) -> usize {
        self.bytes.len() - self.offset
    }

    fn read_u8(&mut self) -> Result<u8, RequestError> {
        let Some(&b) = self.bytes.get(self.offset) else {
            return Err(RequestError::region_input("WKB is truncated"));
        };
        self.offset += 1;
        Ok(b)
    }

    fn read_byte_order(&mut self) -> Result<ByteOrder, RequestError> {
        match self.read_u8()? {
            WKB_BYTE_ORDER_BIG_ENDIAN => Ok(ByteOrder::BigEndian),
            WKB_BYTE_ORDER_LITTLE_ENDIAN => Ok(ByteOrder::LittleEndian),
            _ => Err(RequestError::region_input("invalid WKB byte order flag")),
        }
    }

    fn read_u32(&mut self, order: ByteOrder) -> Result<u32, RequestError> {
        let end = self
            .offset
            .checked_add(4)
            .ok_or_else(|| RequestError::region_input("WKB offset overflow"))?;
        let Some(slice) = self.bytes.get(self.offset..end) else {
            return Err(RequestError::region_input("WKB is truncated"));
        };
        self.offset = end;
        let arr: [u8; 4] = [slice[0], slice[1], slice[2], slice[3]];
        Ok(match order {
            ByteOrder::BigEndian => u32::from_be_bytes(arr),
            ByteOrder::LittleEndian => u32::from_le_bytes(arr),
        })
    }

    fn skip_bytes(&mut self, count: u64) -> Result<(), RequestError> {
        let remaining = u64::try_from(self.remaining())
            .map_err(|_| RequestError::region_input("WKB remaining length mismatch"))?;
        if count > remaining {
            return Err(RequestError::region_input(
                "WKB count exceeds remaining bytes",
            ));
        }
        let count_usize = usize::try_from(count)
            .map_err(|_| RequestError::region_input("WKB count exceeds remaining bytes"))?;
        self.offset += count_usize;
        Ok(())
    }

    fn read_geometry(&mut self) -> Result<WkbCounts, RequestError> {
        let order = self.read_byte_order()?;
        let geom_type = self.read_u32(order)?;
        match geom_type {
            WKB_TYPE_POLYGON => self.read_polygon_body(order),
            WKB_TYPE_MULTI_POLYGON => self.read_multipolygon_body(order),
            _ => Err(RequestError::region_input(
                "WKB must be standard 2D Polygon (3) or MultiPolygon (6)",
            )),
        }
    }

    fn read_polygon_component(&mut self) -> Result<WkbCounts, RequestError> {
        let order = self.read_byte_order()?;
        let geom_type = self.read_u32(order)?;
        if geom_type != WKB_TYPE_POLYGON {
            return Err(RequestError::region_input(
                "MultiPolygon member must be standard 2D Polygon (3)",
            ));
        }
        self.read_polygon_body(order)
    }

    fn read_polygon_body(&mut self, order: ByteOrder) -> Result<WkbCounts, RequestError> {
        let num_rings = self.read_u32(order)?;
        if num_rings == 0 {
            return Err(RequestError::region_input("empty Polygon WKB is rejected"));
        }
        let min_bytes = u64::from(num_rings)
            .checked_mul(WKB_MIN_RING_HEADER_BYTES)
            .ok_or_else(|| RequestError::region_input("WKB ring count overflow"))?;
        let remaining = u64::try_from(self.remaining())
            .map_err(|_| RequestError::region_input("WKB remaining length mismatch"))?;
        if min_bytes > remaining {
            return Err(RequestError::region_input(
                "WKB polygon ring count exceeds remaining bytes",
            ));
        }

        let mut total_pairs: u64 = 0;
        for _ in 0..num_rings {
            let num_points = self.read_u32(order)?;
            if num_points == 0 {
                return Err(RequestError::region_input(
                    "empty ring in Polygon WKB is rejected",
                ));
            }
            let coord_bytes = u64::from(num_points)
                .checked_mul(WKB_COORD_PAIR_BYTES)
                .ok_or_else(|| RequestError::region_input("WKB point byte count overflow"))?;
            self.skip_bytes(coord_bytes)?;
            total_pairs = total_pairs
                .checked_add(u64::from(num_points))
                .ok_or_else(|| RequestError::resource("WKB coordinate pair count overflow"))?;
        }

        Ok(WkbCounts {
            coordinate_pairs: total_pairs,
            rings: u64::from(num_rings),
            polygons: 1,
        })
    }

    fn read_multipolygon_body(&mut self, order: ByteOrder) -> Result<WkbCounts, RequestError> {
        let num_polygons = self.read_u32(order)?;
        if num_polygons == 0 {
            return Err(RequestError::region_input(
                "empty MultiPolygon WKB is rejected",
            ));
        }
        let min_bytes = u64::from(num_polygons)
            .checked_mul(WKB_MIN_POLYGON_HEADER_BYTES)
            .ok_or_else(|| RequestError::region_input("WKB polygon count overflow"))?;
        let remaining = u64::try_from(self.remaining())
            .map_err(|_| RequestError::region_input("WKB remaining length mismatch"))?;
        if min_bytes > remaining {
            return Err(RequestError::region_input(
                "WKB multipolygon count exceeds remaining bytes",
            ));
        }

        let mut total_pairs: u64 = 0;
        let mut total_rings: u64 = 0;
        for _ in 0..num_polygons {
            let child = self.read_polygon_component()?;
            total_pairs = total_pairs
                .checked_add(child.coordinate_pairs)
                .ok_or_else(|| RequestError::resource("WKB coordinate pair count overflow"))?;
            total_rings = total_rings
                .checked_add(child.rings)
                .ok_or_else(|| RequestError::resource("WKB ring count overflow"))?;
        }

        Ok(WkbCounts {
            coordinate_pairs: total_pairs,
            rings: total_rings,
            polygons: u64::from(num_polygons),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn push_u32(buf: &mut Vec<u8>, v: u32, little_endian: bool) {
        if little_endian {
            buf.extend_from_slice(&v.to_le_bytes());
        } else {
            buf.extend_from_slice(&v.to_be_bytes());
        }
    }

    fn push_f64(buf: &mut Vec<u8>, v: f64, little_endian: bool) {
        if little_endian {
            buf.extend_from_slice(&v.to_le_bytes());
        } else {
            buf.extend_from_slice(&v.to_be_bytes());
        }
    }

    fn make_polygon_wkb(rings: &[usize], little_endian: bool) -> Vec<u8> {
        let mut buf = Vec::new();
        buf.push(if little_endian {
            WKB_BYTE_ORDER_LITTLE_ENDIAN
        } else {
            WKB_BYTE_ORDER_BIG_ENDIAN
        });
        push_u32(&mut buf, WKB_TYPE_POLYGON, little_endian);
        push_u32(&mut buf, rings.len() as u32, little_endian);
        for &n_pts in rings {
            push_u32(&mut buf, n_pts as u32, little_endian);
            for i in 0..n_pts {
                push_f64(&mut buf, i as f64, little_endian);
                push_f64(&mut buf, i as f64, little_endian);
            }
        }
        buf
    }

    fn make_multipolygon_wkb(polys: &[(&[usize], bool)], outer_little_endian: bool) -> Vec<u8> {
        let mut buf = Vec::new();
        buf.push(if outer_little_endian {
            WKB_BYTE_ORDER_LITTLE_ENDIAN
        } else {
            WKB_BYTE_ORDER_BIG_ENDIAN
        });
        push_u32(&mut buf, WKB_TYPE_MULTI_POLYGON, outer_little_endian);
        push_u32(&mut buf, polys.len() as u32, outer_little_endian);
        for &(rings, poly_le) in polys {
            buf.extend_from_slice(&make_polygon_wkb(rings, poly_le));
        }
        buf
    }

    #[test]
    fn source_rules_and_redaction() {
        let direct = Source::from_sql_inputs(
            "https://data.dynamical.org/noaa/gfs/latest.icechunk/?token=supersecret",
            None,
        )
        .unwrap();
        assert_eq!(
            direct.repo_url().unwrap().as_str(),
            "https://data.dynamical.org/noaa/gfs/latest.icechunk/?token=supersecret"
        );
        assert_eq!(direct.redacted_origin(), "https://data.dynamical.org");
        assert!(!format!("{direct}").contains("supersecret"));
        assert!(!format!("{direct:?}").contains("supersecret"));

        let collection = Source::from_sql_inputs(
            "noaa-gfs-forecast",
            Some("https://stac.dynamical.org/catalog.json"),
        )
        .unwrap();
        assert_eq!(collection.collection_id(), Some("noaa-gfs-forecast"));
        assert_eq!(
            collection.catalog_url().unwrap().as_str(),
            "https://stac.dynamical.org/catalog.json"
        );

        // Conflicting source: direct URI + catalog_url
        let err = Source::from_sql_inputs(
            "https://data.dynamical.org/repo?secret=abc",
            Some("https://stac.dynamical.org/catalog.json"),
        )
        .unwrap_err();
        assert_eq!(err.code(), ErrorCode::Source);
        assert_eq!(err.ffi_code(), 1);
        assert!(!err.to_string().contains("secret=abc"));

        // Collection ID missing catalog_url
        let err = Source::from_sql_inputs("noaa-gfs-forecast", None).unwrap_err();
        assert_eq!(err.code(), ErrorCode::Source);

        // Blank source or catalog
        assert_eq!(
            Source::from_sql_inputs("   ", None).unwrap_err().code(),
            ErrorCode::Source
        );
        assert_eq!(
            Source::from_sql_inputs("noaa-gfs", Some("   "))
                .unwrap_err()
                .code(),
            ErrorCode::Source
        );

        // Non-HTTPS schemes must be rejected and never treated as collection IDs
        for bad in [
            "http://user:pass@example.com/repo?api_key=123",
            "s3://my-bucket/repo?token=xyz",
            "gs://bucket/path",
            "file:///tmp/repo",
            "ftp://example.com/repo",
            "http:example.com",
            "s3:bucket",
            "https://",
        ] {
            let err = Source::from_sql_inputs(bad, None).unwrap_err();
            assert_eq!(err.code(), ErrorCode::Source, "for {bad}");
            assert!(!err.to_string().contains("pass"));
            assert!(!err.to_string().contains("123"));
            assert!(!err.to_string().contains("xyz"));

            let err_with_cat =
                Source::from_sql_inputs(bad, Some("https://stac.example.com/cat.json"))
                    .unwrap_err();
            assert_eq!(err_with_cat.code(), ErrorCode::Source, "with cat for {bad}");
        }

        // Userinfo and fragment rejections with strict redaction
        for bad_https in [
            "https://alice:hunter2@example.com/repo?secret_q=1",
            "https://alice@example.com/repo?secret_q=1",
            "https://:hunter2@example.com/repo?secret_q=1",
            "https://example.com/repo?secret_q=1#secretfrag",
            "https://example.com/repo#",
            "https://alice:hunter2@bad host/?secret_q=1",
        ] {
            let err = Source::from_sql_inputs(bad_https, None).unwrap_err();
            assert_eq!(err.code(), ErrorCode::Source, "for {bad_https}");
            let msg = err.to_string();
            let dbg = format!("{err:?}");
            for leak in ["alice", "hunter2", "secret_q", "secretfrag"] {
                assert!(!msg.contains(leak), "Display leaked {leak}: {msg}");
                assert!(!dbg.contains(leak), "Debug leaked {leak}: {dbg}");
            }

            let err_cat = Source::from_sql_inputs("noaa-gfs", Some(bad_https)).unwrap_err();
            assert_eq!(err_cat.code(), ErrorCode::Source, "cat for {bad_https}");
            let msg = err_cat.to_string();
            for leak in ["alice", "hunter2", "secret_q", "secretfrag"] {
                assert!(!msg.contains(leak), "Catalog error leaked {leak}: {msg}");
            }
        }

        assert_eq!(
            redact_url_to_origin("https://alice:hunter2@example.com:8443/path?secret=1#frag"),
            "https://example.com:8443"
        );
        assert_eq!(
            redact_url_to_origin("s3://bucket/path?secret=1"),
            "s3://<redacted>"
        );
        assert_eq!(redact_url_to_origin("not a url"), "<invalid-url>");
    }

    #[test]
    fn version_and_variable_validation() {
        assert_eq!(Version::from_optional(None).unwrap(), Version::Main);
        assert_eq!(
            Version::from_optional(Some("74SR2FAATS3DC9PB21Q0")).unwrap(),
            Version::Snapshot("74SR2FAATS3DC9PB21Q0".to_owned())
        );
        for bad in ["", "   ", "\t", "snap\0id"] {
            let err = Version::from_optional(Some(bad)).unwrap_err();
            assert_eq!(err.code(), ErrorCode::Snapshot);
            assert_eq!(err.ffi_code(), 5);
        }

        for good in [
            "temperature_2m",
            "u10",
            "precip.1h",
            "var-name",
            "a\nb",
            "a\u{0085}b",
        ] {
            assert_eq!(Variable::parse(good).unwrap().as_str(), good);
        }
        for bad in [
            "",
            "   ",
            "/",
            "group/var",
            "/temp",
            "temp/",
            "group\\var",
            ".",
            "..",
            "../temp",
            "temp/..",
            "a..b",
            "temp\0",
        ] {
            let err = Variable::parse(bad).unwrap_err();
            assert_eq!(err.code(), ErrorCode::Selection, "for {bad:?}");
            assert_eq!(err.ffi_code(), 7);
        }
    }

    #[test]
    fn init_time_and_lead_hours_overflow() {
        let exact = InitTime::from_utc_micros(1_735_689_600_123_456);
        assert_eq!(exact.utc_micros(), 1_735_689_600_123_456);
        let pre_epoch = InitTime::from_utc_micros(-1_000_000);
        assert_eq!(pre_epoch.utc_micros(), -1_000_000);

        let range = LeadHours::from_max(384).unwrap();
        assert_eq!(range.seconds_range().unwrap(), (0, 384 * 3600));
        assert!(range.contains_seconds(0).unwrap());
        assert!(range.contains_seconds(1800).unwrap());
        assert!(range.contains_seconds(384 * 3600).unwrap());
        assert!(!range.contains_seconds(384 * 3600 + 1).unwrap());

        let max_valid_hour = i64::MAX / SECONDS_PER_HOUR;
        let max_range = LeadHours::new(max_valid_hour, max_valid_hour).unwrap();
        assert_eq!(
            max_range.seconds_range().unwrap(),
            (max_valid_hour * 3600, max_valid_hour * 3600)
        );

        // Overflow checks
        for (min, max) in [
            (0, max_valid_hour + 1),
            (0, i64::MAX),
            (max_valid_hour + 1, max_valid_hour + 1),
            (i64::MAX, i64::MAX),
            (-1, 10),
            (0, -1),
            (10, 9),
        ] {
            let err = LeadHours::new(min, max).unwrap_err();
            assert_eq!(err.code(), ErrorCode::Selection, "for ({min}, {max})");
        }
    }

    #[test]
    fn spatial_selection_exclusivity_point_and_bbox() {
        // Point boundaries
        assert!(SpatialSelection::point(-90.0, -180.0).is_ok());
        assert!(SpatialSelection::point(90.0, 179.9999999).is_ok());
        assert!(SpatialSelection::point(-0.0, -0.0).is_ok());
        for (lat, lon) in [
            (-90.0001, 0.0),
            (90.0001, 0.0),
            (0.0, -180.0001),
            (0.0, 180.0),
            (f64::NAN, 0.0),
            (0.0, f64::NAN),
            (f64::INFINITY, 0.0),
            (0.0, f64::NEG_INFINITY),
        ] {
            assert_eq!(
                SpatialSelection::point(lat, lon).unwrap_err().code(),
                ErrorCode::Selection
            );
        }

        // Bbox boundaries
        assert!(SpatialSelection::bbox(-180.0, -90.0, 180.0, 90.0).is_ok());
        assert!(SpatialSelection::bbox(10.0, 20.0, 10.0, 20.0).is_ok());
        assert!(SpatialSelection::bbox(-180.0, 0.0, -180.0, 0.0).is_ok());
        for (w, s, e, n) in [
            (180.0, 0.0, 180.0, 10.0),   // west cannot be 180
            (-180.1, 0.0, 0.0, 10.0),    // west out of range
            (0.0, 0.0, 180.1, 10.0),     // east out of range
            (0.0, -90.1, 10.0, 10.0),    // south out of range
            (0.0, 0.0, 10.0, 90.1),      // north out of range
            (10.0, 0.0, -10.0, 10.0),    // west > east
            (0.0, 20.0, 10.0, 10.0),     // south > north
            (f64::NAN, 0.0, 10.0, 10.0), // NaN
            (0.0, 0.0, f64::INFINITY, 10.0),
        ] {
            assert_eq!(
                SpatialSelection::bbox(w, s, e, n).unwrap_err().code(),
                ErrorCode::Selection,
                "for bbox ({w}, {s}, {e}, {n})"
            );
        }

        // Exclusivity and half-pairs
        assert_eq!(
            SpatialSelection::from_parts(SpatialSelectionParts::default())
                .unwrap_err()
                .code(),
            ErrorCode::Selection
        );
        assert_eq!(
            SpatialSelection::from_parts(SpatialSelectionParts {
                latitude: Some(10.0),
                ..Default::default()
            })
            .unwrap_err()
            .code(),
            ErrorCode::Selection
        );
        assert_eq!(
            SpatialSelection::from_parts(SpatialSelectionParts {
                longitude: Some(10.0),
                ..Default::default()
            })
            .unwrap_err()
            .code(),
            ErrorCode::Selection
        );
        assert_eq!(
            SpatialSelection::from_parts(SpatialSelectionParts {
                latitude: Some(0.0),
                longitude: Some(0.0),
                bbox: Some([-1.0, -1.0, 1.0, 1.0]),
                ..Default::default()
            })
            .unwrap_err()
            .code(),
            ErrorCode::Selection
        );
        assert_eq!(
            SpatialSelection::from_parts(SpatialSelectionParts {
                bbox: Some([-1.0, -1.0, 1.0, 1.0]),
                region_crs: Some("grid_lonlat"),
                ..Default::default()
            })
            .unwrap_err()
            .code(),
            ErrorCode::Selection
        );
    }

    #[test]
    fn wkb_counter_supports_polygon_multipolygon_and_both_byte_orders() {
        for little_endian in [true, false] {
            let poly = make_polygon_wkb(&[5, 4], little_endian);
            assert_eq!(
                count_wkb(&poly).unwrap(),
                WkbCounts {
                    coordinate_pairs: 9,
                    rings: 2,
                    polygons: 1,
                }
            );
        }

        // Mixed-endian MultiPolygon (big-endian outer, LE + BE child polygons)
        let r1: &[usize] = &[4];
        let r2: &[usize] = &[5, 4];
        let mp = make_multipolygon_wkb(&[(r1, true), (r2, false)], false);
        assert_eq!(
            count_wkb(&mp).unwrap(),
            WkbCounts {
                coordinate_pairs: 13,
                rings: 3,
                polygons: 2,
            }
        );

        let mp_le = make_multipolygon_wkb(&[(r1, true), (r2, true)], true);
        assert_eq!(
            count_wkb(&mp_le).unwrap(),
            WkbCounts {
                coordinate_pairs: 13,
                rings: 3,
                polygons: 2,
            }
        );
    }

    #[test]
    fn wkb_counter_rejects_truncation_trailing_ewkb_empty_and_lying_counts() {
        // Empty and truncated
        assert_eq!(count_wkb(&[]).unwrap_err().code(), ErrorCode::RegionInput);
        let valid = make_polygon_wkb(&[4], true);
        for cut in 1..valid.len() {
            assert_eq!(
                count_wkb(&valid[..cut]).unwrap_err().code(),
                ErrorCode::RegionInput,
                "cut at {cut}"
            );
        }

        // Trailing bytes
        let mut with_trailing = valid.clone();
        with_trailing.push(0);
        assert_eq!(
            count_wkb(&with_trailing).unwrap_err().code(),
            ErrorCode::RegionInput
        );

        // Invalid byte order
        let mut bad_order = valid.clone();
        bad_order[0] = 2;
        assert_eq!(
            count_wkb(&bad_order).unwrap_err().code(),
            ErrorCode::RegionInput
        );

        // Non-2D / EWKB / non-polygon types
        for bad_type in [1u32, 2, 4, 5, 7, 1003, 2003, 3003, 0x2000_0003, 0x8000_0003] {
            let mut wkb = vec![WKB_BYTE_ORDER_LITTLE_ENDIAN];
            push_u32(&mut wkb, bad_type, true);
            push_u32(&mut wkb, 1, true);
            push_u32(&mut wkb, 4, true);
            wkb.resize(wkb.len() + 64, 0);
            assert_eq!(
                count_wkb(&wkb).unwrap_err().code(),
                ErrorCode::RegionInput,
                "bad type {bad_type:#x}"
            );
        }

        // Empty polygon / empty multipolygon / empty ring
        assert_eq!(
            count_wkb(&make_polygon_wkb(&[], true)).unwrap_err().code(),
            ErrorCode::RegionInput
        );
        assert_eq!(
            count_wkb(&make_polygon_wkb(&[0], true)).unwrap_err().code(),
            ErrorCode::RegionInput
        );
        assert_eq!(
            count_wkb(&make_multipolygon_wkb(&[], true))
                .unwrap_err()
                .code(),
            ErrorCode::RegionInput
        );

        // MultiPolygon containing a nested MultiPolygon instead of Polygon
        let mut nested_mp = vec![WKB_BYTE_ORDER_LITTLE_ENDIAN];
        push_u32(&mut nested_mp, WKB_TYPE_MULTI_POLYGON, true);
        push_u32(&mut nested_mp, 1, true);
        nested_mp.extend_from_slice(&make_multipolygon_wkb(&[(&[4], true)], true));
        assert_eq!(
            count_wkb(&nested_mp).unwrap_err().code(),
            ErrorCode::RegionInput
        );

        // Lying header counts (u32::MAX) must fail immediately without allocating
        let mut lying_rings = vec![WKB_BYTE_ORDER_LITTLE_ENDIAN];
        push_u32(&mut lying_rings, WKB_TYPE_POLYGON, true);
        push_u32(&mut lying_rings, u32::MAX, true);
        assert_eq!(
            count_wkb(&lying_rings).unwrap_err().code(),
            ErrorCode::RegionInput
        );

        let mut lying_polys = vec![WKB_BYTE_ORDER_LITTLE_ENDIAN];
        push_u32(&mut lying_polys, WKB_TYPE_MULTI_POLYGON, true);
        push_u32(&mut lying_polys, u32::MAX, true);
        assert_eq!(
            count_wkb(&lying_polys).unwrap_err().code(),
            ErrorCode::RegionInput
        );

        let mut lying_pts = vec![WKB_BYTE_ORDER_LITTLE_ENDIAN];
        push_u32(&mut lying_pts, WKB_TYPE_POLYGON, true);
        push_u32(&mut lying_pts, 1, true);
        push_u32(&mut lying_pts, u32::MAX, true);
        assert_eq!(
            count_wkb(&lying_pts).unwrap_err().code(),
            ErrorCode::RegionInput
        );
    }

    #[test]
    fn regions_metadata_and_id_rules() {
        let valid_wkb = make_polygon_wkb(&[4], true);
        let mk_regions = |n: usize| -> Vec<RegionInput> {
            (0..n)
                .map(|i| RegionInput {
                    id: format!("r_{i}"),
                    wkb: valid_wkb.clone(),
                })
                .collect()
        };

        // region_crs and method
        assert_eq!(
            SpatialSelection::regions("EPSG:4326", None, mk_regions(1))
                .unwrap_err()
                .code(),
            ErrorCode::RegionInput
        );
        assert_eq!(
            SpatialSelection::regions("grid_lonlat", Some("centroid"), mk_regions(1))
                .unwrap_err()
                .code(),
            ErrorCode::RegionInput
        );
        assert!(SpatialSelection::regions("grid_lonlat", None, mk_regions(1)).is_ok());
        assert!(SpatialSelection::regions("grid_lonlat", Some("points"), mk_regions(1)).is_ok());

        // Count 0 vs 4096 vs 4097
        assert_eq!(
            SpatialSelection::regions("grid_lonlat", None, vec![])
                .unwrap_err()
                .code(),
            ErrorCode::RegionInput
        );
        assert!(SpatialSelection::regions("grid_lonlat", None, mk_regions(4096)).is_ok());
        assert_eq!(
            SpatialSelection::regions("grid_lonlat", None, mk_regions(4097))
                .unwrap_err()
                .code(),
            ErrorCode::RegionInput
        );

        // Blank and duplicate IDs (exact string uniqueness)
        for blank in ["", " ", "\t\n"] {
            assert_eq!(
                SpatialSelection::regions(
                    "grid_lonlat",
                    None,
                    vec![RegionInput {
                        id: blank.to_owned(),
                        wkb: valid_wkb.clone(),
                    }],
                )
                .unwrap_err()
                .code(),
                ErrorCode::RegionInput
            );
        }
        assert_eq!(
            SpatialSelection::regions(
                "grid_lonlat",
                None,
                vec![
                    RegionInput {
                        id: "dup".to_owned(),
                        wkb: valid_wkb.clone(),
                    },
                    RegionInput {
                        id: "dup".to_owned(),
                        wkb: valid_wkb.clone(),
                    },
                ],
            )
            .unwrap_err()
            .code(),
            ErrorCode::RegionInput
        );
        // Exact string distinct even if leading space differs
        assert!(SpatialSelection::regions(
            "grid_lonlat",
            None,
            vec![
                RegionInput {
                    id: "dup".to_owned(),
                    wkb: valid_wkb.clone(),
                },
                RegionInput {
                    id: " dup".to_owned(),
                    wkb: valid_wkb,
                },
            ],
        )
        .is_ok());
    }

    #[test]
    fn budget_thresholds_exact_and_one_over_with_real_wkb() {
        // 1) Per-region WKB == 1 MiB (1_048_576 bytes) exact vs 1 MiB + 16 / + 1:
        // MultiPolygon of 3 polygons (1 ring each): header = 9 + 3*9 + 3*4 = 48 bytes.
        // 65_533 pairs * 16 = 1_048_528 bytes => total = 1_048_576 bytes (1 MiB exact).
        let exact_1mib_wkb =
            make_multipolygon_wkb(&[(&[4], true), (&[4], true), (&[65_525], true)], true);
        assert_eq!(exact_1mib_wkb.len() as u64, PER_REGION_MAX_WKB_BYTES);
        let summary = preflight_regions(&[("exact_1mib", &exact_1mib_wkb)]).unwrap();
        assert_eq!(summary.total_wkb_bytes, PER_REGION_MAX_WKB_BYTES);
        assert_eq!(summary.total_coordinate_pairs, 65_533);

        let over_1mib_wkb =
            make_multipolygon_wkb(&[(&[4], true), (&[4], true), (&[65_526], true)], true);
        assert_eq!(over_1mib_wkb.len() as u64, PER_REGION_MAX_WKB_BYTES + 16);
        assert_eq!(
            preflight_regions(&[("over_1mib", &over_1mib_wkb)])
                .unwrap_err()
                .code(),
            ErrorCode::Resource
        );
        let raw_over_one_byte = vec![0xFFu8; (PER_REGION_MAX_WKB_BYTES + 1) as usize];
        assert_eq!(
            preflight_regions(&[("over_1mib_raw", &raw_over_one_byte)])
                .unwrap_err()
                .code(),
            ErrorCode::Resource
        );

        // 2) Per-region G == 2 MiB (2_097_152) exact vs one point over (while WKB <= 1 MiB & pairs <= 65_536):
        // 13_103 rings of 4 pts + 1 ring of 20 pts => 13_104 rings, 52_432 pairs, 1 polygon.
        // G = 24*52_432 + 64*13_104 + 128 = 2_097_152 bytes exact!
        let mut rings_exact_g = vec![4usize; 13_103];
        rings_exact_g.push(20);
        let exact_g_wkb = make_polygon_wkb(&rings_exact_g, true);
        assert!(exact_g_wkb.len() as u64 <= PER_REGION_MAX_WKB_BYTES);
        let g_summary = preflight_regions(&[("exact_g", &exact_g_wkb)]).unwrap();
        assert_eq!(g_summary.total_coordinate_pairs, 52_432);

        let mut rings_over_g = vec![4usize; 13_103];
        rings_over_g.push(21);
        let over_g_wkb = make_polygon_wkb(&rings_over_g, true);
        assert!(over_g_wkb.len() as u64 <= PER_REGION_MAX_WKB_BYTES);
        assert_eq!(
            preflight_regions(&[("over_g", &over_g_wkb)])
                .unwrap_err()
                .code(),
            ErrorCode::Resource
        );

        // 3) Per-scan WKB == 16 MiB (16 * 1_048_576) exact vs over:
        let sixteen_ids: Vec<String> = (0..16).map(|i| format!("r{i:02}")).collect();
        let sixteen_refs: Vec<(&str, &[u8])> = sixteen_ids
            .iter()
            .map(|id| (id.as_str(), exact_1mib_wkb.as_slice()))
            .collect();
        let scan_16mib = preflight_regions(&sixteen_refs).unwrap();
        assert_eq!(scan_16mib.total_wkb_bytes, PER_SCAN_MAX_WKB_BYTES);

        let tiny_wkb = make_polygon_wkb(&[4], true);
        let mut seventeen_refs = sixteen_refs;
        seventeen_refs.push(("r16", &tiny_wkb));
        assert_eq!(
            preflight_regions(&seventeen_refs).unwrap_err().code(),
            ErrorCode::Resource
        );

        // 4) Per-scan budget B == 64 MiB (67_108_864) exact vs over (while WKB < 16 MiB & pairs < 1_048_576):
        // 16 regions, each with 10_000-point Polygon (wkb = 160_013, G = 240_192) and id_len = 1_816_979:
        // per-region B = 2*(1_816_979 + 160_013) + 240_192 + 128 = 4_194_304 = 4 MiB; 16 * 4 MiB = 64 MiB exact!
        let wkb_10k = make_polygon_wkb(&[10_000], true);
        let ids_exact_b: Vec<String> = (0..16)
            .map(|i| format!("id_{i:02}_{}", "x".repeat(1_816_979 - 6)))
            .collect();
        let refs_exact_b: Vec<(&str, &[u8])> = ids_exact_b
            .iter()
            .map(|id| (id.as_str(), wkb_10k.as_slice()))
            .collect();
        let exact_b_summary = preflight_regions(&refs_exact_b).unwrap();
        assert_eq!(
            exact_b_summary.total_budget_bytes_b,
            PER_SCAN_MAX_BUDGET_BYTES
        );

        let mut ids_over_b = ids_exact_b;
        ids_over_b[0].push('y');
        let refs_over_b: Vec<(&str, &[u8])> = ids_over_b
            .iter()
            .map(|id| (id.as_str(), wkb_10k.as_slice()))
            .collect();
        assert_eq!(
            preflight_regions(&refs_over_b).unwrap_err().code(),
            ErrorCode::Resource
        );
    }

    #[test]
    fn budget_helper_thresholds_exact_and_overflow() {
        // Per-region pairs: exact 65_536 vs 65_537
        let at_region_pairs = WkbCounts {
            coordinate_pairs: PER_REGION_MAX_PAIRS,
            rings: 1,
            polygons: 1,
        };
        assert!(check_region_budget(4, 1024, at_region_pairs).is_ok());
        assert_eq!(
            check_region_budget(
                4,
                1024,
                WkbCounts {
                    coordinate_pairs: PER_REGION_MAX_PAIRS + 1,
                    rings: 1,
                    polygons: 1,
                },
            )
            .unwrap_err()
            .code(),
            ErrorCode::Resource
        );

        // Per-region G: exact 2 MiB vs 2 MiB + 1
        assert_eq!(
            compute_region_preprocess_g(WkbCounts {
                coordinate_pairs: 52_432,
                rings: 13_104,
                polygons: 1,
            })
            .unwrap(),
            PER_REGION_MAX_PREPROCESS_BYTES
        );
        assert_eq!(
            check_region_budget(
                4,
                1024,
                WkbCounts {
                    coordinate_pairs: 52_432,
                    rings: 13_104,
                    polygons: 2,
                },
            )
            .unwrap_err()
            .code(),
            ErrorCode::Resource
        );

        // Per-scan pairs: exact 1_048_576 (16 * 65_536) vs 1_048_577
        let mut exact_scan_pairs = vec![(4u64, 1024u64, at_region_pairs); 16];
        let summary = check_scan_budget(exact_scan_pairs.iter().copied()).unwrap();
        assert_eq!(summary.total_coordinate_pairs, PER_SCAN_MAX_PAIRS);

        exact_scan_pairs.push((
            4,
            16,
            WkbCounts {
                coordinate_pairs: 1,
                rings: 1,
                polygons: 1,
            },
        ));
        assert_eq!(
            check_scan_budget(exact_scan_pairs).unwrap_err().code(),
            ErrorCode::Resource
        );

        // Arithmetic overflow checks -> Resource (9)
        for bad_counts in [
            WkbCounts {
                coordinate_pairs: u64::MAX,
                rings: 1,
                polygons: 1,
            },
            WkbCounts {
                coordinate_pairs: 1,
                rings: u64::MAX,
                polygons: 1,
            },
            WkbCounts {
                coordinate_pairs: 1,
                rings: 1,
                polygons: u64::MAX,
            },
        ] {
            assert_eq!(
                compute_region_preprocess_g(bad_counts).unwrap_err().code(),
                ErrorCode::Resource
            );
        }
        assert_eq!(
            check_region_budget(
                u64::MAX,
                16,
                WkbCounts {
                    coordinate_pairs: 4,
                    rings: 1,
                    polygons: 1,
                },
            )
            .unwrap_err()
            .code(),
            ErrorCode::Resource
        );
    }

    #[test]
    fn full_read_request_construction() {
        let req = ReadRequest::new(
            Source::direct_repo("https://data.dynamical.org/noaa/gfs/latest.icechunk/").unwrap(),
            Version::snapshot("74SR2FAATS3DC9PB21Q0").unwrap(),
            Variable::parse("temperature_2m").unwrap(),
            InitTime::from_utc_micros(1_735_689_600_000_000),
            LeadHours::from_max(384).unwrap(),
            SpatialSelection::point(0.0, 0.0).unwrap(),
        )
        .unwrap();
        assert_eq!(req.variable().as_str(), "temperature_2m");
        assert_eq!(req.version().snapshot_id(), Some("74SR2FAATS3DC9PB21Q0"));
        assert_eq!(req.lead_hours().max_seconds().unwrap(), 384 * 3600);

        // Unvalidated enum literal passed to ReadRequest::new is still validated
        let bad_req = ReadRequest::new(
            Source::collection("noaa-gfs", "https://stac.dynamical.org/catalog.json").unwrap(),
            Version::Main,
            Variable::parse("temperature_2m").unwrap(),
            InitTime::from_utc_micros(0),
            LeadHours::new(0, 12).unwrap(),
            SpatialSelection::Regions {
                region_crs: "grid_lonlat".to_owned(),
                method: "points".to_owned(),
                regions: vec![RegionInput {
                    id: "bad".to_owned(),
                    wkb: vec![1, 3, 0, 0, 0],
                }],
            },
        );
        assert_eq!(bad_req.unwrap_err().code(), ErrorCode::RegionInput);
    }

    #[test]
    fn wide_variable_list_enforces_limits_uniqueness_and_reserved_columns() {
        let ok = VariableList::parse_wide(
            ["temperature_2m", "wind_u_10m", "region_id", "StatIsTic"],
            OutputKind::PointOrBbox,
            false,
        )
        .unwrap();
        assert_eq!(ok.len(), 4);

        assert_eq!(
            VariableList::parse_wide([], OutputKind::PointOrBbox, false)
                .unwrap_err()
                .code(),
            ErrorCode::Selection
        );
        let too_many: Vec<String> = (0..65).map(|i| format!("v{i}")).collect();
        assert_eq!(
            VariableList::parse_wide(
                too_many.iter().map(String::as_str),
                OutputKind::PointOrBbox,
                false
            )
            .unwrap_err()
            .code(),
            ErrorCode::Resource
        );
        assert_eq!(
            VariableList::parse_wide(["t2m", "T2M"], OutputKind::PointOrBbox, false)
                .unwrap_err()
                .code(),
            ErrorCode::Selection
        );
        assert_eq!(
            VariableList::parse_wide(["Latitude"], OutputKind::PointOrBbox, false)
                .unwrap_err()
                .code(),
            ErrorCode::Selection
        );
        assert_eq!(
            VariableList::parse_wide(["POINT_ID"], OutputKind::Points, false)
                .unwrap_err()
                .code(),
            ErrorCode::Selection
        );
        assert!(VariableList::parse_wide(["point_id"], OutputKind::Regions, false).is_ok());
        assert_eq!(
            VariableList::parse_wide(["region_id"], OutputKind::Regions, false)
                .unwrap_err()
                .code(),
            ErrorCode::Selection
        );
        for name in [
            "bad\nname",
            "bad\u{0085}name",
            "\u{00a0}\u{2003}",
            "StatIsTic",
        ] {
            assert_eq!(
                VariableList::parse_wide([name], OutputKind::PointOrBbox, true)
                    .unwrap_err()
                    .code(),
                ErrorCode::Selection
            );
        }
    }

    #[test]
    fn preflight_points_validates_count_ids_budgets_and_domain() {
        preflight_points(&[("s1", 34.2, 108.9), ("S1", -90.0, -180.0)]).unwrap();
        assert_eq!(
            preflight_points(&[]).unwrap_err().code(),
            ErrorCode::Selection
        );
        let too_many: Vec<String> = (0..4097).map(|i| format!("s{i}")).collect();
        let refs: Vec<(&str, f64, f64)> = too_many.iter().map(|s| (s.as_str(), 0.0, 0.0)).collect();
        assert_eq!(
            preflight_points(&refs).unwrap_err().code(),
            ErrorCode::Resource
        );
        let long_id = "x".repeat(1025);
        assert_eq!(
            preflight_points(&[(long_id.as_str(), 0.0, 0.0)])
                .unwrap_err()
                .code(),
            ErrorCode::Resource
        );
        assert_eq!(
            preflight_points(&[("dup", 0.0, 0.0), ("dup", 1.0, 1.0)])
                .unwrap_err()
                .code(),
            ErrorCode::Selection
        );
        assert_eq!(
            preflight_points(&[(" \u{00a0}\u{2003}", 0.0, 0.0)])
                .unwrap_err()
                .code(),
            ErrorCode::Selection
        );
        assert_eq!(
            preflight_points(&[("edge", 0.0, 180.0)])
                .unwrap_err()
                .code(),
            ErrorCode::Selection
        );
        assert_eq!(
            preflight_points(&[("nan", f64::NAN, 0.0)])
                .unwrap_err()
                .code(),
            ErrorCode::Selection
        );
        let big_id = "a".repeat(1024);
        let many_big: Vec<String> = (0..4096)
            .map(|i| format!("{i:04}{}", &big_id[..1020]))
            .collect();
        let big_refs: Vec<(&str, f64, f64)> =
            many_big.iter().map(|s| (s.as_str(), 0.0, 0.0)).collect();
        // Exactly 4096 * 1024 = 4 MiB is allowed.
        preflight_points(&big_refs).unwrap();
    }
}
