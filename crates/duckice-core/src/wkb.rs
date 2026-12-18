//! Standard 2D WKB preflight and longitude/latitude polygon parsing.
//!
//! [`precheck`] reuses the read-only counter and per-region budget check in
//! [`crate::request`]. [`parse`] adds the coordinate and ring checks needed
//! before constructing a GEOS geometry.

use std::fmt;

use crate::request::{check_region_budget, RequestError};
pub use crate::request::{count_wkb, ErrorCode, WkbCounts};

const WKB_BYTE_ORDER_BIG_ENDIAN: u8 = 0;
const WKB_BYTE_ORDER_LITTLE_ENDIAN: u8 = 1;
const WKB_TYPE_POLYGON: u32 = 3;
const WKB_TYPE_MULTI_POLYGON: u32 = 6;
const WKB_COORDINATE_BYTES: u64 = 16;

/// A WKB validation error with the SQL/FFI error category.
///
/// The message is static so wrapping errors from the reused preflight helpers
/// adds no allocation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WkbError {
    code: ErrorCode,
    message: &'static str,
}

impl WkbError {
    const fn region_input(message: &'static str) -> Self {
        Self {
            code: ErrorCode::RegionInput,
            message,
        }
    }

    const fn resource(message: &'static str) -> Self {
        Self {
            code: ErrorCode::Resource,
            message,
        }
    }

    /// SQL/FFI error category.
    pub const fn code(self) -> ErrorCode {
        self.code
    }

    /// Numeric FFI error category (`8` for invalid geometry, `9` for budget).
    pub const fn ffi_code(self) -> u32 {
        self.code.as_u32()
    }

    /// Static diagnostic message.
    pub const fn message(self) -> &'static str {
        self.message
    }
}

impl fmt::Display for WkbError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.message)
    }
}

impl std::error::Error for WkbError {}

fn from_count_error(_: RequestError) -> WkbError {
    WkbError::region_input("invalid or unsupported WKB geometry")
}

fn from_budget_error(_: RequestError) -> WkbError {
    WkbError::resource("WKB exceeds the region input budget")
}

/// Count and validate a WKB geometry without allocating on success.
///
/// This reuses `request::count_wkb` to validate byte order, 2D geometry types,
/// non-empty counts, remaining byte lengths, and trailing bytes. It then runs
/// the existing per-region budget preflight, including checked computation of
/// `G = 24 * coordinate_pairs + 64 * rings + 128 * polygons`.
pub fn precheck(wkb: &[u8]) -> Result<WkbCounts, WkbError> {
    let wkb_bytes = u64::try_from(wkb.len())
        .map_err(|_| WkbError::resource("WKB byte length exceeds the region input budget"))?;
    if wkb_bytes > crate::request::PER_REGION_MAX_WKB_BYTES {
        check_region_budget(
            0,
            wkb_bytes,
            WkbCounts {
                coordinate_pairs: 0,
                rings: 0,
                polygons: 0,
            },
        )
        .map_err(from_budget_error)?;
    }
    let counts = count_wkb(wkb).map_err(from_count_error)?;
    check_region_budget(0, wkb_bytes, counts).map_err(from_budget_error)?;
    Ok(counts)
}

/// A longitude/latitude pair from a parsed WKB geometry.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct WkbCoordinate {
    pub longitude: f64,
    pub latitude: f64,
}

/// A polygon whose first ring is the shell and whose later rings are holes.
#[derive(Debug, Clone, PartialEq)]
pub struct WkbPolygon {
    pub rings: Vec<Vec<WkbCoordinate>>,
}

/// A standard 2D WKB Polygon or MultiPolygon.
#[derive(Debug, Clone, PartialEq)]
pub enum WkbGeometry {
    Polygon(WkbPolygon),
    MultiPolygon(Vec<WkbPolygon>),
}

/// Parse a standard 2D WKB Polygon or MultiPolygon into owned coordinates.
///
/// The parser checks ring size and closure, consecutive duplicate coordinates,
/// finite longitude/latitude values, the lon/lat ranges, pole contact, and
/// antimeridian spans. Polygon topology, including whether a hole lies inside
/// its shell, is left to GEOS.
pub fn parse(wkb: &[u8]) -> Result<WkbGeometry, WkbError> {
    precheck(wkb)?;
    let mut cursor = WkbCursor::new(wkb);
    let geometry = cursor.read_geometry()?;
    if cursor.remaining() != 0 {
        return Err(WkbError::region_input(
            "WKB contains trailing bytes after geometry",
        ));
    }
    Ok(geometry)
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

    fn read_byte_order(&mut self) -> Result<ByteOrder, WkbError> {
        match self.read_u8()? {
            WKB_BYTE_ORDER_BIG_ENDIAN => Ok(ByteOrder::BigEndian),
            WKB_BYTE_ORDER_LITTLE_ENDIAN => Ok(ByteOrder::LittleEndian),
            _ => Err(WkbError::region_input("invalid WKB byte order flag")),
        }
    }

    fn read_u8(&mut self) -> Result<u8, WkbError> {
        let Some(&value) = self.bytes.get(self.offset) else {
            return Err(WkbError::region_input("WKB is truncated"));
        };
        self.offset += 1;
        Ok(value)
    }

    fn read_u32(&mut self, order: ByteOrder) -> Result<u32, WkbError> {
        let end = self
            .offset
            .checked_add(4)
            .ok_or_else(|| WkbError::region_input("WKB offset overflow"))?;
        let Some(bytes) = self.bytes.get(self.offset..end) else {
            return Err(WkbError::region_input("WKB is truncated"));
        };
        self.offset = end;
        let bytes = [bytes[0], bytes[1], bytes[2], bytes[3]];
        Ok(match order {
            ByteOrder::BigEndian => u32::from_be_bytes(bytes),
            ByteOrder::LittleEndian => u32::from_le_bytes(bytes),
        })
    }

    fn read_f64(&mut self, order: ByteOrder) -> Result<f64, WkbError> {
        let end = self
            .offset
            .checked_add(8)
            .ok_or_else(|| WkbError::region_input("WKB offset overflow"))?;
        let Some(bytes) = self.bytes.get(self.offset..end) else {
            return Err(WkbError::region_input("WKB is truncated"));
        };
        self.offset = end;
        let bytes = [
            bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
        ];
        let bits = match order {
            ByteOrder::BigEndian => u64::from_be_bytes(bytes),
            ByteOrder::LittleEndian => u64::from_le_bytes(bytes),
        };
        Ok(f64::from_bits(bits))
    }

    fn read_geometry(&mut self) -> Result<WkbGeometry, WkbError> {
        let order = self.read_byte_order()?;
        match self.read_u32(order)? {
            WKB_TYPE_POLYGON => self.read_polygon_body(order).map(WkbGeometry::Polygon),
            WKB_TYPE_MULTI_POLYGON => {
                let count = self.read_u32(order)?;
                if count == 0 {
                    return Err(WkbError::region_input("empty MultiPolygon WKB is rejected"));
                }
                let capacity = usize::try_from(count)
                    .map_err(|_| WkbError::region_input("WKB polygon count is too large"))?;
                let mut polygons = Vec::with_capacity(capacity);
                for _ in 0..count {
                    polygons.push(self.read_polygon_component()?);
                }
                Ok(WkbGeometry::MultiPolygon(polygons))
            }
            _ => Err(WkbError::region_input(
                "WKB must be standard 2D Polygon (3) or MultiPolygon (6)",
            )),
        }
    }

    fn read_polygon_component(&mut self) -> Result<WkbPolygon, WkbError> {
        let order = self.read_byte_order()?;
        if self.read_u32(order)? != WKB_TYPE_POLYGON {
            return Err(WkbError::region_input(
                "MultiPolygon member must be a standard 2D Polygon",
            ));
        }
        self.read_polygon_body(order)
    }

    fn read_polygon_body(&mut self, order: ByteOrder) -> Result<WkbPolygon, WkbError> {
        let ring_count = self.read_u32(order)?;
        if ring_count == 0 {
            return Err(WkbError::region_input("empty Polygon WKB is rejected"));
        }
        let capacity = usize::try_from(ring_count)
            .map_err(|_| WkbError::region_input("WKB ring count is too large"))?;
        let mut rings = Vec::with_capacity(capacity);
        for _ in 0..ring_count {
            rings.push(self.read_ring(order)?);
        }
        Ok(WkbPolygon { rings })
    }

    fn read_ring(&mut self, order: ByteOrder) -> Result<Vec<WkbCoordinate>, WkbError> {
        let point_count = self.read_u32(order)?;
        if point_count < 4 {
            return Err(WkbError::region_input(
                "WKB rings must contain at least four coordinate pairs",
            ));
        }
        let byte_count = u64::from(point_count)
            .checked_mul(WKB_COORDINATE_BYTES)
            .ok_or_else(|| WkbError::region_input("WKB point byte count overflow"))?;
        if byte_count > self.remaining() as u64 {
            return Err(WkbError::region_input(
                "WKB ring point count exceeds remaining bytes",
            ));
        }
        let capacity = usize::try_from(point_count)
            .map_err(|_| WkbError::region_input("WKB point count is too large"))?;
        let mut points: Vec<WkbCoordinate> = Vec::with_capacity(capacity);
        let mut min_longitude = f64::INFINITY;
        let mut max_longitude = f64::NEG_INFINITY;

        for _ in 0..point_count {
            let coordinate = WkbCoordinate {
                longitude: self.read_f64(order)?,
                latitude: self.read_f64(order)?,
            };
            validate_coordinate(coordinate)?;
            if let Some(previous) = points.last().copied() {
                if previous == coordinate {
                    return Err(WkbError::region_input(
                        "WKB rings must not contain consecutive repeated coordinates",
                    ));
                }
                if (coordinate.longitude - previous.longitude).abs() >= 180.0 {
                    return Err(WkbError::region_input(
                        "WKB ring has an adjacent longitude difference of 180 degrees or more",
                    ));
                }
            }
            min_longitude = min_longitude.min(coordinate.longitude);
            max_longitude = max_longitude.max(coordinate.longitude);
            points.push(coordinate);
        }

        if points.first() != points.last() {
            return Err(WkbError::region_input("WKB rings must be exactly closed"));
        }
        if max_longitude - min_longitude >= 180.0 {
            return Err(WkbError::region_input(
                "WKB ring longitude span must be less than 180 degrees",
            ));
        }
        Ok(points)
    }
}

fn validate_coordinate(coordinate: WkbCoordinate) -> Result<(), WkbError> {
    let longitude = coordinate.longitude;
    let latitude = coordinate.latitude;
    if !longitude.is_finite() || !latitude.is_finite() {
        return Err(WkbError::region_input(
            "WKB coordinates must be finite longitude/latitude values",
        ));
    }
    if !(-180.0..=180.0).contains(&longitude) || !(-90.0..=90.0).contains(&latitude) {
        return Err(WkbError::region_input(
            "WKB coordinates are outside longitude/latitude bounds",
        ));
    }
    if latitude == -90.0 || latitude == 90.0 {
        return Err(WkbError::region_input(
            "WKB rings must not touch either pole",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn push_u32(bytes: &mut Vec<u8>, value: u32, little_endian: bool) {
        if little_endian {
            bytes.extend_from_slice(&value.to_le_bytes());
        } else {
            bytes.extend_from_slice(&value.to_be_bytes());
        }
    }

    fn push_f64(bytes: &mut Vec<u8>, value: f64, little_endian: bool) {
        if little_endian {
            bytes.extend_from_slice(&value.to_le_bytes());
        } else {
            bytes.extend_from_slice(&value.to_be_bytes());
        }
    }

    fn polygon_wkb(rings: &[&[(f64, f64)]], little_endian: bool) -> Vec<u8> {
        let mut bytes = vec![if little_endian {
            WKB_BYTE_ORDER_LITTLE_ENDIAN
        } else {
            WKB_BYTE_ORDER_BIG_ENDIAN
        }];
        push_u32(&mut bytes, WKB_TYPE_POLYGON, little_endian);
        push_u32(&mut bytes, rings.len() as u32, little_endian);
        for ring in rings {
            push_u32(&mut bytes, ring.len() as u32, little_endian);
            for &(longitude, latitude) in *ring {
                push_f64(&mut bytes, longitude, little_endian);
                push_f64(&mut bytes, latitude, little_endian);
            }
        }
        bytes
    }

    fn multipolygon_wkb(polygons: &[(&[(f64, f64)], bool)], little_endian: bool) -> Vec<u8> {
        let mut bytes = vec![if little_endian {
            WKB_BYTE_ORDER_LITTLE_ENDIAN
        } else {
            WKB_BYTE_ORDER_BIG_ENDIAN
        }];
        push_u32(&mut bytes, WKB_TYPE_MULTI_POLYGON, little_endian);
        push_u32(&mut bytes, polygons.len() as u32, little_endian);
        for (ring, polygon_little_endian) in polygons {
            bytes.extend_from_slice(&polygon_wkb(&[ring], *polygon_little_endian));
        }
        bytes
    }

    fn square() -> [(f64, f64); 5] {
        [(0.0, 0.0), (1.0, 0.0), (1.0, 1.0), (0.0, 1.0), (0.0, 0.0)]
    }

    fn assert_region_input(wkb: &[u8]) {
        let error = parse(wkb).expect_err("geometry should be rejected");
        assert_eq!(error.code(), ErrorCode::RegionInput, "{error}");
        assert_eq!(error.ffi_code(), 8);
    }

    fn raw_polygon_with_counts(ring_counts: &[u32], little_endian: bool) -> Vec<u8> {
        let mut bytes = vec![if little_endian {
            WKB_BYTE_ORDER_LITTLE_ENDIAN
        } else {
            WKB_BYTE_ORDER_BIG_ENDIAN
        }];
        push_u32(&mut bytes, WKB_TYPE_POLYGON, little_endian);
        push_u32(&mut bytes, ring_counts.len() as u32, little_endian);
        for &point_count in ring_counts {
            push_u32(&mut bytes, point_count, little_endian);
            bytes.resize(bytes.len() + point_count as usize * 16, 0);
        }
        bytes
    }

    fn raw_multipolygon_with_point_counts(point_counts: &[u32], little_endian: bool) -> Vec<u8> {
        let mut bytes = vec![if little_endian {
            WKB_BYTE_ORDER_LITTLE_ENDIAN
        } else {
            WKB_BYTE_ORDER_BIG_ENDIAN
        }];
        push_u32(&mut bytes, WKB_TYPE_MULTI_POLYGON, little_endian);
        push_u32(&mut bytes, point_counts.len() as u32, little_endian);
        for &point_count in point_counts {
            bytes.push(if little_endian {
                WKB_BYTE_ORDER_LITTLE_ENDIAN
            } else {
                WKB_BYTE_ORDER_BIG_ENDIAN
            });
            push_u32(&mut bytes, WKB_TYPE_POLYGON, little_endian);
            push_u32(&mut bytes, 1, little_endian);
            push_u32(&mut bytes, point_count, little_endian);
            bytes.resize(bytes.len() + point_count as usize * 16, 0);
        }
        bytes
    }

    #[test]
    fn parses_valid_square_in_both_byte_orders() {
        let ring = square();
        for little_endian in [false, true] {
            let geometry = parse(&polygon_wkb(&[&ring], little_endian)).unwrap();
            assert_eq!(
                geometry,
                WkbGeometry::Polygon(WkbPolygon {
                    rings: vec![ring
                        .iter()
                        .map(|&(longitude, latitude)| WkbCoordinate {
                            longitude,
                            latitude,
                        })
                        .collect()],
                })
            );
        }
    }

    #[test]
    fn parses_valid_multipolygon_with_two_parts_and_mixed_byte_orders() {
        let first = square();
        let second = [
            (10.0, 10.0),
            (11.0, 10.0),
            (11.0, 11.0),
            (10.0, 11.0),
            (10.0, 10.0),
        ];
        let bytes = multipolygon_wkb(&[(&first, true), (&second, false)], false);
        let geometry = parse(&bytes).unwrap();
        let WkbGeometry::MultiPolygon(polygons) = geometry else {
            panic!("expected a MultiPolygon");
        };
        assert_eq!(polygons.len(), 2);
        assert_eq!(polygons[0].rings[0].len(), 5);
        assert_eq!(polygons[1].rings[0].len(), 5);
        assert_eq!(polygons[0].rings[0][0].longitude, 0.0);
        assert_eq!(polygons[1].rings[0][0].longitude, 10.0);
    }

    #[test]
    fn rejects_truncated_wkb_invalid_byte_order_and_trailing_bytes() {
        let valid = polygon_wkb(&[&square()], true);
        for cut in 0..valid.len() {
            assert_region_input(&valid[..cut]);
        }
        let mut invalid_order = valid.clone();
        invalid_order[0] = 2;
        assert_region_input(&invalid_order);

        let mut trailing = valid;
        trailing.push(0);
        assert_region_input(&trailing);
    }

    #[test]
    fn rejects_unsupported_and_non_2d_geometry_types() {
        for geometry_type in [
            1,
            2,
            4,
            5,
            7,
            1003,
            2003,
            3003,
            0x2000_0003,
            0x4000_0003,
            0x8000_0003,
            0xA000_0003,
            0xC000_0003,
            0xE000_0003,
        ] {
            let mut bytes = vec![WKB_BYTE_ORDER_LITTLE_ENDIAN];
            push_u32(&mut bytes, geometry_type, true);
            assert_region_input(&bytes);
        }
    }

    #[test]
    fn rejects_empty_polygon_multipolygon_and_rings() {
        assert_region_input(&polygon_wkb(&[], true));
        assert_region_input(&multipolygon_wkb(&[], true));
        let three_points = [(0.0, 0.0), (1.0, 0.0), (0.0, 0.0)];
        assert_region_input(&polygon_wkb(&[&three_points], true));
        let empty_ring = raw_polygon_with_counts(&[0], true);
        assert_region_input(&empty_ring);
    }

    #[test]
    fn rejects_unclosed_and_consecutive_duplicate_ring_coordinates() {
        let unclosed = [(0.0, 0.0), (1.0, 0.0), (1.0, 1.0), (0.0, 1.0)];
        assert_region_input(&polygon_wkb(&[&unclosed], true));

        let repeated = [(0.0, 0.0), (1.0, 0.0), (1.0, 0.0), (0.0, 1.0), (0.0, 0.0)];
        assert_region_input(&polygon_wkb(&[&repeated], true));
    }

    #[test]
    fn rejects_non_finite_and_out_of_range_coordinates() {
        for invalid in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            let ring = [
                (0.0, 0.0),
                (1.0, 0.0),
                (1.0, 1.0),
                (0.0, invalid),
                (0.0, 0.0),
            ];
            assert_region_input(&polygon_wkb(&[&ring], true));
        }

        for longitude in [-180.000_001, 180.000_001] {
            let ring = [
                (longitude, 0.0),
                (longitude + 0.5, 0.0),
                (longitude + 0.5, 1.0),
                (longitude, 1.0),
                (longitude, 0.0),
            ];
            assert_region_input(&polygon_wkb(&[&ring], true));
        }

        for latitude in [-90.000_001, 90.000_001] {
            let ring = [
                (0.0, latitude),
                (1.0, latitude),
                (1.0, latitude + 0.5),
                (0.0, latitude + 0.5),
                (0.0, latitude),
            ];
            assert_region_input(&polygon_wkb(&[&ring], true));
        }
    }

    #[test]
    fn rejects_rings_that_touch_either_pole() {
        for latitude in [-90.0, 90.0] {
            let ring = [
                (0.0, latitude),
                (1.0, latitude),
                (1.0, latitude / 2.0),
                (0.0, latitude / 2.0),
                (0.0, latitude),
            ];
            assert_region_input(&polygon_wkb(&[&ring], true));
        }
    }

    #[test]
    fn rejects_longitude_spans_and_adjacent_differences_of_180_degrees() {
        let exact_span = [
            (-90.0, 0.0),
            (-20.0, 0.0),
            (90.0, 0.0),
            (20.0, 10.0),
            (-90.0, 10.0),
            (-90.0, 0.0),
        ];
        assert_region_input(&polygon_wkb(&[&exact_span], true));

        let wider_span = [
            (-100.0, 0.0),
            (-20.0, 0.0),
            (100.0, 0.0),
            (20.0, 10.0),
            (-100.0, 10.0),
            (-100.0, 0.0),
        ];
        assert_region_input(&polygon_wkb(&[&wider_span], true));

        let adjacent_difference = [
            (0.0, 0.0),
            (180.0, 0.0),
            (180.0, 10.0),
            (0.0, 10.0),
            (0.0, 0.0),
        ];
        assert_region_input(&polygon_wkb(&[&adjacent_difference], true));
    }

    #[test]
    fn rejects_nested_multipolygon_members() {
        let mut nested = vec![WKB_BYTE_ORDER_LITTLE_ENDIAN];
        push_u32(&mut nested, WKB_TYPE_MULTI_POLYGON, true);
        push_u32(&mut nested, 1, true);
        nested.extend_from_slice(&multipolygon_wkb(&[(&square(), true)], true));
        assert_region_input(&nested);
    }

    #[test]
    fn leaves_hole_topology_validation_to_geos() {
        let shell = square();
        let outside_hole = [
            (10.0, 10.0),
            (11.0, 10.0),
            (11.0, 11.0),
            (10.0, 11.0),
            (10.0, 10.0),
        ];
        let geometry = parse(&polygon_wkb(&[&shell, &outside_hole], true)).unwrap();
        let WkbGeometry::Polygon(polygon) = geometry else {
            panic!("expected a Polygon");
        };
        assert_eq!(polygon.rings.len(), 2);
    }

    #[test]
    fn precheck_reuses_counts_and_budget_limits_at_and_one_over_thresholds() {
        let exact_wkb = raw_multipolygon_with_point_counts(&[4, 4, 65_525], true);
        assert_eq!(
            exact_wkb.len() as u64,
            crate::request::PER_REGION_MAX_WKB_BYTES
        );
        let exact = precheck(&exact_wkb).unwrap();
        assert_eq!(exact.coordinate_pairs, 65_533);

        let over_wkb = raw_multipolygon_with_point_counts(&[4, 4, 65_526], true);
        assert_eq!(
            over_wkb.len() as u64,
            crate::request::PER_REGION_MAX_WKB_BYTES + 16
        );
        let error = precheck(&over_wkb).unwrap_err();
        assert_eq!(error.code(), ErrorCode::Resource);
        assert_eq!(error.ffi_code(), 9);

        let oversized_malformed =
            vec![0xFF; (crate::request::PER_REGION_MAX_WKB_BYTES + 1) as usize];
        let error = precheck(&oversized_malformed).unwrap_err();
        assert_eq!(error.code(), ErrorCode::Resource);
        assert_eq!(error.ffi_code(), 9);

        let exact_g = raw_polygon_with_counts(
            &[1; 9_038]
                .iter()
                .copied()
                .chain([54_234])
                .collect::<Vec<_>>(),
            true,
        );
        assert_eq!(precheck(&exact_g).unwrap().rings, 9_039);
        let over_g = raw_polygon_with_counts(
            &[1; 9_037]
                .iter()
                .copied()
                .chain([54_238])
                .collect::<Vec<_>>(),
            true,
        );
        let error = precheck(&over_g).unwrap_err();
        assert_eq!(error.code(), ErrorCode::Resource);
        assert_eq!(error.ffi_code(), 9);

        let at_pairs = crate::request::WkbCounts {
            coordinate_pairs: crate::request::PER_REGION_MAX_PAIRS,
            rings: 1,
            polygons: 1,
        };
        assert!(check_region_budget(0, 0, at_pairs).is_ok());
        let over_pairs = crate::request::WkbCounts {
            coordinate_pairs: crate::request::PER_REGION_MAX_PAIRS + 1,
            ..at_pairs
        };
        let error = check_region_budget(0, 0, over_pairs).unwrap_err();
        assert_eq!(from_budget_error(error).code(), ErrorCode::Resource);
    }
}
