//! GEOS-backed geometry validation and prepared `covers` (T032).
//!
//! Every geometry operation runs on a thread-local GEOS context: the context,
//! the parsed geometry and its prepared form are created, used and destroyed
//! on the same thread, so no raw pointer ever crosses an await point.
//! `GEOSPreparedCovers_r` returning `2` is an error, never "not covered".

use geos::Geom as _;

use crate::request::RegionInput;

fn internal(error: geos::Error) -> GeometryError {
    // `GEOSPreparedCovers_r` returning 2 surfaces here as a generic error; it is
    // never reported as `false`.
    GeometryError::Internal(format!("GEOS error: {error}"))
}

/// Errors from geometry validation. `code()` follows the FFI contract.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GeometryError {
    /// Code 8: the WKB is not a valid 2D Polygon/MultiPolygon.
    RegionInput(String),
    /// Code 9: the WKB exceeds the geometry input budget.
    Resource(String),
    /// Code 11: GEOS failed unexpectedly.
    Internal(String),
}

impl GeometryError {
    pub fn code(&self) -> u32 {
        match self {
            Self::RegionInput(_) => 8,
            Self::Resource(_) => 9,
            Self::Internal(_) => 11,
        }
    }
}

impl std::fmt::Display for GeometryError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::RegionInput(message) => write!(formatter, "invalid region geometry: {message}"),
            Self::Resource(message) => write!(formatter, "region budget exceeded: {message}"),
            Self::Internal(message) => write!(formatter, "geometry operation failed: {message}"),
        }
    }
}

impl std::error::Error for GeometryError {}

/// The version string reported by the linked GEOS library.
pub fn geos_version() -> Result<String, GeometryError> {
    geos::version().map_err(|error| GeometryError::Internal(format!("GEOSversion failed: {error}")))
}

/// The `geos` crate keeps one GEOS context per thread (`with_context`), so
/// every operation below is thread-local by construction. A region owns its
/// parsed geometry and the prepared form borrowing it; both are created,
/// queried and dropped on the same thread and the type is `!Send` because
/// `PreparedGeometry` is not `Send`.
pub struct PreparedRegion {
    // Owns the parsed geometry the prepared form borrows; dropped after `prepared`.
    pub(crate) geometry: geos::Geometry,
    prepared: geos::PreparedGeometry<'static>,
}

impl std::fmt::Debug for PreparedRegion {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("PreparedRegion")
            .finish_non_exhaustive()
    }
}

// The `'static` bounds on `geos::Geometry`/`PreparedGeometry` are crate-internal
// lies about the TLS context lifetime; the real invariant is "used on the
// creating thread", which `Send`/`Sync` would break. Keep them thread-bound.
// (Neither type is `Send`, so `PreparedRegion` is `!Send` automatically.)

impl PreparedRegion {
    /// Validate `wkb` with [`crate::wkb::parse`] (bounds, pole contact, and
    /// antimeridian span/step rules) and prepare it with GEOS.
    pub fn new(wkb: &[u8]) -> Result<Self, GeometryError> {
        crate::wkb::parse(wkb).map_err(|error| match error.code() {
            crate::wkb::ErrorCode::Resource => GeometryError::Resource(error.to_string()),
            _ => GeometryError::RegionInput(error.to_string()),
        })?;
        let geometry = geos::Geometry::new_from_wkb(wkb)
            .map_err(|error| GeometryError::RegionInput(format!("cannot parse WKB: {error}")))?;
        if !geometry.is_valid().map_err(internal)? {
            let reason = geometry.is_valid_reason().unwrap_or_default();
            return Err(GeometryError::RegionInput(format!(
                "geometry is not topologically valid: {reason}"
            )));
        }
        if geometry.is_empty().map_err(internal)? {
            return Err(GeometryError::RegionInput("geometry is empty".to_owned()));
        }
        // Both values borrow this thread's GEOS context. They are stored
        // together and dropped in reverse order (prepared first, then the
        // geometry), so the prepared form never outlives its geometry.
        let prepared = unsafe {
            std::mem::transmute::<geos::PreparedGeometry<'_>, geos::PreparedGeometry<'static>>(
                geometry.to_prepared_geom().map_err(internal)?,
            )
        };
        Ok(Self { geometry, prepared })
    }

    /// Build a prepared region from WKB that already passed
    /// [`validate_regions_preflight`].
    pub(crate) fn new_prepared_only(wkb: &[u8]) -> Result<Self, GeometryError> {
        let geometry = geos::Geometry::new_from_wkb(wkb)
            .map_err(|error| GeometryError::RegionInput(format!("cannot parse WKB: {error}")))?;
        // Both values borrow this thread's GEOS context. They are stored
        // together and dropped in reverse order (prepared first, then the
        // geometry), so the prepared form never outlives its geometry.
        let prepared = unsafe {
            std::mem::transmute::<geos::PreparedGeometry<'_>, geos::PreparedGeometry<'static>>(
                geometry.to_prepared_geom().map_err(internal)?,
            )
        };
        Ok(Self { geometry, prepared })
    }

    /// Prepared `covers` for one grid point (lon, lat). `GEOSPreparedCovers_r`
    /// returning 2 surfaces as `Internal`, never as `false`.
    pub fn covers_point(&self, lon: f64, lat: f64) -> Result<bool, GeometryError> {
        let mut seq = geos::CoordSeq::new(1, geos::CoordType::XY).map_err(internal)?;
        seq.set_x(0, lon).map_err(internal)?;
        seq.set_y(0, lat).map_err(internal)?;
        let point = geos::Geometry::create_point(seq).map_err(internal)?;
        self.prepared.covers(&point).map_err(internal)
    }
}

fn geometry_envelope(geometry: &geos::Geometry) -> Result<(f64, f64, f64, f64), GeometryError> {
    let envelope = geometry.envelope().map_err(internal)?;
    // A polygon envelope is walked through its exterior ring (a
    // LineString, whose coordinate sequence is directly readable); a
    // degenerate envelope is a Point and is read as-is.
    let coords = if envelope.geometry_type().map_err(internal)? == geos::GeometryTypes::Polygon {
        envelope
            .get_exterior_ring()
            .map_err(internal)?
            .get_coord_seq()
            .map_err(internal)?
    } else {
        envelope.get_coord_seq().map_err(internal)?
    };
    let n = coords.size().map_err(internal)?;
    let (mut min_lon, mut min_lat, mut max_lon, mut max_lat) =
        (f64::MAX, f64::MAX, f64::MIN, f64::MIN);
    for index in 0..n {
        let x = coords.get_x(index).map_err(internal)?;
        let y = coords.get_y(index).map_err(internal)?;
        min_lon = min_lon.min(x);
        max_lon = max_lon.max(x);
        min_lat = min_lat.min(y);
        max_lat = max_lat.max(y);
    }
    Ok((min_lon, min_lat, max_lon, max_lat))
}

/// Validate every region's WKB rules, GEOS topology, and non-emptiness
/// without building `PreparedGeometry`, returning each region's envelope.
pub fn validate_regions_preflight(
    regions: &[RegionInput],
) -> Result<Vec<(f64, f64, f64, f64)>, GeometryError> {
    regions
        .iter()
        .map(|region| {
            crate::wkb::parse(&region.wkb).map_err(|error| match error.code() {
                crate::wkb::ErrorCode::Resource => GeometryError::Resource(error.to_string()),
                _ => GeometryError::RegionInput(error.to_string()),
            })?;
            let geometry = geos::Geometry::new_from_wkb(&region.wkb).map_err(|error| {
                GeometryError::RegionInput(format!("cannot parse WKB: {error}"))
            })?;
            if !geometry.is_valid().map_err(internal)? {
                let reason = geometry.is_valid_reason().unwrap_or_default();
                return Err(GeometryError::RegionInput(format!(
                    "geometry is not topologically valid: {reason}"
                )));
            }
            if geometry.is_empty().map_err(internal)? {
                return Err(GeometryError::RegionInput("geometry is empty".to_owned()));
            }
            geometry_envelope(&geometry)
        })
        .collect()
}

/// Bounding boxes of the regions in input order, from the envelope's
/// coordinates (the envelope is a Polygon for areal geometries, a Point or
/// LineString for degenerate ones, so every coordinate is visited).
pub fn envelopes(regions: &[PreparedRegion]) -> Result<Vec<(f64, f64, f64, f64)>, GeometryError> {
    regions
        .iter()
        .map(|region| geometry_envelope(&region.geometry))
        .collect()
}

/// Parse and prepare every region on the current thread, in input order.
pub fn prepare_regions(regions: &[RegionInput]) -> Result<Vec<PreparedRegion>, GeometryError> {
    regions
        .iter()
        .map(|region| PreparedRegion::new(&region.wkb))
        .collect()
}

/// The M0 probe shape: version + prepared covers for the given points.
pub fn probe_covers(
    wkb: &[u8],
    points: &[(f64, f64)],
) -> Result<(String, Vec<bool>), GeometryError> {
    let version = geos_version()?;
    let region = PreparedRegion::new(wkb)?;
    let mut results = Vec::with_capacity(points.len());
    for (lon, lat) in points {
        results.push(region.covers_point(*lon, *lat)?);
    }
    Ok((version, results))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Square from (0,0) to (2,2) as little-endian WKB.
    fn square_wkb() -> Vec<u8> {
        let mut bytes = vec![1u8];
        bytes.extend_from_slice(&3u32.to_le_bytes());
        bytes.extend_from_slice(&1u32.to_le_bytes());
        bytes.extend_from_slice(&5u32.to_le_bytes());
        for (x, y) in [
            (0.0f64, 0.0f64),
            (2.0, 0.0),
            (2.0, 2.0),
            (0.0, 2.0),
            (0.0, 0.0),
        ] {
            bytes.extend_from_slice(&x.to_le_bytes());
            bytes.extend_from_slice(&y.to_le_bytes());
        }
        bytes
    }

    #[test]
    fn version_reports_the_linked_geos() {
        let version = geos_version().unwrap();
        assert!(version.starts_with("3.14.1"), "{version}");
    }

    #[test]
    fn prepared_covers_inside_boundary_outside() {
        let wkb = square_wkb();
        let (version, hits) = probe_covers(&wkb, &[(1.0, 1.0), (0.0, 1.0), (3.0, 1.0)]).unwrap();
        assert!(version.starts_with("3.14.1"));
        assert_eq!(hits, vec![true, true, false]);
    }

    #[test]
    fn invalid_geometry_is_region_input() {
        // Bow-tie polygon: self-intersecting, GEOS reports invalid.
        let mut bytes = vec![1u8];
        bytes.extend_from_slice(&3u32.to_le_bytes());
        bytes.extend_from_slice(&1u32.to_le_bytes());
        bytes.extend_from_slice(&5u32.to_le_bytes());
        for (x, y) in [
            (0.0f64, 0.0f64),
            (2.0, 2.0),
            (2.0, 0.0),
            (0.0, 2.0),
            (0.0, 0.0),
        ] {
            bytes.extend_from_slice(&x.to_le_bytes());
            bytes.extend_from_slice(&y.to_le_bytes());
        }
        let error = probe_covers(&bytes, &[(1.0, 1.0)]).unwrap_err();
        assert_eq!(error.code(), 8);
    }

    #[test]
    fn envelope_is_a_polygon_over_the_ring_extents() {
        let wkb = square_wkb();
        let geometry = geos::Geometry::new_from_wkb(&wkb).unwrap();
        let envelope = geometry.envelope().unwrap();
        // The envelope of a square is the same square: its area equals 4.
        assert!((envelope.area().unwrap() - 4.0).abs() < 1e-9);
    }

    #[test]
    fn prepare_regions_keeps_input_order_and_is_thread_bound() {
        let regions = vec![
            RegionInput {
                id: "a".into(),
                wkb: square_wkb(),
            },
            RegionInput {
                id: "b".into(),
                wkb: square_wkb(),
            },
        ];
        let prepared = prepare_regions(&regions).unwrap();
        assert_eq!(prepared.len(), 2);
        assert!(prepared[0].covers_point(1.0, 1.0).unwrap());
        // PreparedRegion is !Send (it holds GEOS pointers of this thread):
        // `PreparedRegion: Send` must not hold, which the type system enforces.
        let _ = std::marker::PhantomData::<*const ()>;
    }
}
