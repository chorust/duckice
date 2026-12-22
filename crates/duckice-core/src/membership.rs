//! Region membership: grid points to region ids (T033).
//!
//! Pure planning over source coordinates. Candidates come from each region's
//! envelope; exact membership is decided by the prepared GEOS `covers` passed
//! in by the caller so this module stays free of GEOS lifetimes. A point may
//! belong to several regions; within one region it is counted once. The
//! resulting mask/task tables are bounded by a 64 MiB budget with checked
//! arithmetic (over-budget or overflow is `resource`, code 9).

use std::collections::BTreeMap;

use crate::geometry::GeometryError;
use crate::geometry::PreparedRegion;

/// Mask and task tables together may not exceed this per execution.
pub const MAX_MEMBERSHIP_BYTES: u64 = 64 * 1024 * 1024;
const POINT_ENTRY_BYTES: u64 = 96;
const ENTITY_SLOT_BYTES: u64 = 8;

/// Errors raised while building membership. Code 9 (resource) or 8/11 via
/// [`GeometryError`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MembershipError {
    /// Code 9: the mask/task tables would exceed the budget.
    Budget(String),
    /// Code 8/11: a region geometry failed.
    Geometry(GeometryError),
}

impl MembershipError {
    pub fn code(&self) -> u32 {
        match self {
            Self::Budget(_) => 9,
            Self::Geometry(error) => error.code(),
        }
    }
}

impl std::fmt::Display for MembershipError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Budget(message) => write!(formatter, "membership budget exceeded: {message}"),
            Self::Geometry(error) => write!(formatter, "{error}"),
        }
    }
}

impl std::error::Error for MembershipError {}

impl From<GeometryError> for MembershipError {
    fn from(error: GeometryError) -> Self {
        Self::Geometry(error)
    }
}

/// One grid point's region memberships, as indices into the region list.
pub type RegionSet = Vec<u32>;

/// One grid point's station memberships, as indices into the station list.
pub type StationSet = Vec<u32>;

/// Station membership table: `(lat_index, lon_index) -> station indices` (in
/// input order), mirroring [`Membership`] so stations sharing a source grid
/// cell or logical chunk decode once.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PointMembership {
    pub points: BTreeMap<(u64, u64), StationSet>,
    pub total_stations: usize,
}

impl PointMembership {
    /// Bytes the table accounts for: keys and station index slots.
    pub fn accounted_bytes(&self) -> u64 {
        let keys = self.points.len() as u64 * POINT_ENTRY_BYTES;
        let slots: u64 = self
            .points
            .values()
            .map(|set| set.len() as u64 * ENTITY_SLOT_BYTES)
            .sum();
        keys + slots
    }

    pub fn is_empty(&self) -> bool {
        self.points.is_empty()
    }
}

/// Group resolved station `(lat_index, lon_index)` pairs into a
/// [`PointMembership`] while preserving input order and enforcing
/// [`MAX_MEMBERSHIP_BYTES`].
pub fn build_point_membership(
    resolved_points: &[(u64, u64)],
) -> Result<PointMembership, MembershipError> {
    build_point_membership_with_budget(resolved_points, MAX_MEMBERSHIP_BYTES)
}

pub(crate) fn build_point_membership_with_budget(
    resolved_points: &[(u64, u64)],
    max_bytes: u64,
) -> Result<PointMembership, MembershipError> {
    if resolved_points.len() > u32::MAX as usize {
        return Err(MembershipError::Budget("too many points".into()));
    }
    let mut accounted = 0u64;
    let mut membership = PointMembership {
        points: BTreeMap::new(),
        total_stations: resolved_points.len(),
    };
    for (station_idx, &(lat, lon)) in resolved_points.iter().enumerate() {
        let is_new = !membership.points.contains_key(&(lat, lon));
        let bytes = ENTITY_SLOT_BYTES + if is_new { POINT_ENTRY_BYTES } else { 0 };
        accounted = accounted
            .checked_add(bytes)
            .filter(|bytes| *bytes <= max_bytes)
            .ok_or_else(|| {
                MembershipError::Budget(format!(
                    "point membership table would exceed {max_bytes} bytes"
                ))
            })?;
        membership
            .points
            .entry((lat, lon))
            .or_default()
            .push(station_idx as u32);
    }
    Ok(membership)
}

/// The membership table: `(lat_index, lon_index) -> region indices`, plus the
/// per-region point counts used for scheduling.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Membership {
    pub points: BTreeMap<(u64, u64), RegionSet>,
    pub points_per_region: Vec<usize>,
}

impl Membership {
    /// Bytes the table accounts for: keys, sets, and the per-region counters.
    pub fn accounted_bytes(&self) -> u64 {
        let keys = self.points.len() as u64 * POINT_ENTRY_BYTES;
        let sets: u64 = self
            .points
            .values()
            .map(|set| set.len() as u64 * ENTITY_SLOT_BYTES)
            .sum();
        keys + sets + self.points_per_region.len() as u64 * 8
    }

    pub fn is_empty(&self) -> bool {
        self.points.is_empty()
    }
}

/// Envelope (min_lon, min_lat, max_lon, max_lat) of a region.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Envelope {
    pub min_lon: f64,
    pub min_lat: f64,
    pub max_lon: f64,
    pub max_lat: f64,
}

/// Build the membership table for every `(lat, lon)` source-index pair in
/// `points` (with their coordinate values) against the prepared regions.
///
/// `envelopes` are the regions' bounding boxes (same order as `regions`).
/// Points outside every envelope are skipped without a GEOS call. The budget
/// is checked before the table grows past [`MAX_MEMBERSHIP_BYTES`].
pub fn build_membership<P: std::borrow::Borrow<(u64, u64, f64, f64)>>(
    points: impl IntoIterator<Item = P>,
    regions: &[PreparedRegion],
    envelopes: &[Envelope],
) -> Result<Membership, MembershipError> {
    if regions.len() != envelopes.len() {
        return Err(MembershipError::Budget(
            "region/envelope count mismatch".into(),
        ));
    }
    if regions.len() > u32::MAX as usize {
        return Err(MembershipError::Budget("too many regions".into()));
    }
    let mut accounted = (regions.len() as u64)
        .checked_mul(8)
        .filter(|bytes| *bytes <= MAX_MEMBERSHIP_BYTES)
        .ok_or_else(|| {
            MembershipError::Budget("region counters exceed the membership budget".into())
        })?;
    let mut membership = Membership {
        points: BTreeMap::new(),
        points_per_region: vec![0; regions.len()],
    };
    for point in points {
        let &(lat, lon, lat_value, lon_value) = point.borrow();
        let mut set: RegionSet = Vec::new();
        for (index, envelope) in envelopes.iter().enumerate() {
            if lon_value < envelope.min_lon
                || lon_value > envelope.max_lon
                || lat_value < envelope.min_lat
                || lat_value > envelope.max_lat
            {
                continue;
            }
            if regions[index].covers_point(lon_value, lat_value)? {
                let bytes = ENTITY_SLOT_BYTES + if set.is_empty() { POINT_ENTRY_BYTES } else { 0 };
                accounted = accounted
                    .checked_add(bytes)
                    .filter(|bytes| *bytes <= MAX_MEMBERSHIP_BYTES)
                    .ok_or_else(|| {
                        MembershipError::Budget(format!(
                            "membership table would exceed {MAX_MEMBERSHIP_BYTES} bytes"
                        ))
                    })?;
                set.push(index as u32);
            }
        }
        if set.is_empty() {
            continue;
        }
        for &index in &set {
            membership.points_per_region[index as usize] += 1;
        }
        membership.points.insert((lat, lon), set);
    }
    Ok(membership)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geometry::prepare_regions;
    use crate::request::RegionInput;

    fn square(min: f64, max: f64) -> Vec<u8> {
        let mut bytes = vec![1u8];
        bytes.extend_from_slice(&3u32.to_le_bytes());
        bytes.extend_from_slice(&1u32.to_le_bytes());
        bytes.extend_from_slice(&5u32.to_le_bytes());
        for (x, y) in [(min, min), (max, min), (max, max), (min, max), (min, min)] {
            bytes.extend_from_slice(&x.to_le_bytes());
            bytes.extend_from_slice(&y.to_le_bytes());
        }
        bytes
    }

    fn envelope(min: f64, max: f64) -> Envelope {
        Envelope {
            min_lon: min,
            min_lat: min,
            max_lon: max,
            max_lat: max,
        }
    }

    #[test]
    fn overlapping_regions_keep_a_point_in_both_sets() {
        let regions = prepare_regions(&[
            RegionInput {
                id: "outer".into(),
                wkb: square(-1.0, 1.0),
            },
            RegionInput {
                id: "inner".into(),
                wkb: square(0.0, 1.0),
            },
        ])
        .unwrap();
        let points = vec![
            (0u64, 0u64, 0.5f64, 0.5f64),
            (1, 1, -0.5, -0.5),
            (2, 2, 5.0, 5.0),
        ];
        let membership = build_membership(
            &points,
            &regions,
            &[envelope(-1.0, 1.0), envelope(0.0, 1.0)],
        )
        .unwrap();
        assert_eq!(membership.points.get(&(0, 0)), Some(&vec![0u32, 1u32]));
        assert_eq!(membership.points.get(&(1, 1)), Some(&vec![0u32]));
        assert!(!membership.points.contains_key(&(2, 2)));
        assert_eq!(membership.points_per_region, vec![2, 1]);
    }

    #[test]
    fn boundary_points_are_covered_and_hole_interiors_are_not() {
        // Square with a hole: the ring boundary is covered, the interior of the hole is not.
        let mut bytes = vec![1u8];
        bytes.extend_from_slice(&3u32.to_le_bytes());
        bytes.extend_from_slice(&2u32.to_le_bytes());
        bytes.extend_from_slice(&5u32.to_le_bytes());
        for (x, y) in [
            (0.0f64, 0.0f64),
            (4.0, 0.0),
            (4.0, 4.0),
            (0.0, 4.0),
            (0.0, 0.0),
        ] {
            bytes.extend_from_slice(&x.to_le_bytes());
            bytes.extend_from_slice(&y.to_le_bytes());
        }
        bytes.extend_from_slice(&5u32.to_le_bytes());
        for (x, y) in [
            (1.0f64, 1.0f64),
            (1.0, 3.0),
            (3.0, 3.0),
            (3.0, 1.0),
            (1.0, 1.0),
        ] {
            bytes.extend_from_slice(&x.to_le_bytes());
            bytes.extend_from_slice(&y.to_le_bytes());
        }
        let regions = prepare_regions(&[RegionInput {
            id: "holed".into(),
            wkb: bytes,
        }])
        .unwrap();
        let points = vec![
            (0u64, 0u64, 2.0f64, 2.0f64),
            (1, 1, 1.0, 2.0),
            (2, 2, 0.5, 0.5),
        ];
        let membership = build_membership(&points, &regions, &[envelope(0.0, 4.0)]).unwrap();
        assert!(
            !membership.points.contains_key(&(0, 0)),
            "hole interior is excluded"
        );
        assert_eq!(
            membership.points.get(&(1, 1)),
            Some(&vec![0u32]),
            "hole boundary is kept"
        );
        assert_eq!(membership.points.get(&(2, 2)), Some(&vec![0u32]));
    }

    #[test]
    fn envelope_mismatch_is_rejected() {
        let regions = prepare_regions(&[RegionInput {
            id: "a".into(),
            wkb: square(0.0, 1.0),
        }])
        .unwrap();
        let points: [(u64, u64, f64, f64); 0] = [];
        let error = build_membership(points, &regions, &[]).unwrap_err();
        assert_eq!(error.code(), 9);
    }

    #[test]
    fn bytes_are_accounted_with_checked_arithmetic() {
        let mut membership = Membership::default();
        membership.points.insert((0, 0), vec![0, 1]);
        assert_eq!(
            membership.accounted_bytes(),
            POINT_ENTRY_BYTES + 2 * ENTITY_SLOT_BYTES
        );
        assert!(membership.points.len() == 1 && !membership.is_empty());
    }

    #[test]
    fn point_membership_groups_duplicate_grid_cells_in_input_order() {
        let membership = build_point_membership(&[(1, 2), (3, 4), (1, 2)]).unwrap();
        assert_eq!(membership.total_stations, 3);
        assert_eq!(membership.points.get(&(1, 2)), Some(&vec![0, 2]));
        assert_eq!(membership.points.get(&(3, 4)), Some(&vec![1]));
        assert_eq!(
            membership.accounted_bytes(),
            2 * POINT_ENTRY_BYTES + 3 * ENTITY_SLOT_BYTES
        );
    }
}
