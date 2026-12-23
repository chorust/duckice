//! Region membership: grid points to region ids (T033).
//!
//! Pure planning over source coordinates. Candidates come from each region's
//! envelope; exact membership is decided by the prepared GEOS `covers` passed
//! in by the caller so this module stays free of GEOS lifetimes. A point may
//! belong to several regions; within one region it is counted once. The
//! resulting mask/task tables are bounded by a 64 MiB budget with checked
//! arithmetic (over-budget or overflow is `resource`, code 9).

use std::collections::BTreeMap;

use crate::coordinates::{Axis, ValidatedAxis};
use crate::geometry::GeometryError;
use crate::geometry::PreparedRegion;
use crate::request::RegionInput;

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

/// Build region membership by slicing monotonic coordinate axes against each
/// region's envelope instead of scanning the entire global grid.
///
/// `regions` must already have passed [`crate::geometry::validate_regions_preflight`],
/// and `envelopes` must match `regions` in order. `wrapped_lon` enables the
/// two-run longitude split used by WN3 `[0, 360) -> [-180, 180)` axes.
/// Returns `Ok(None)` when `is_cancelled` triggers before completion.
pub fn build_membership_for_regions(
    lat_values: &[f64],
    lon_values: &[f64],
    wrapped_lon: bool,
    regions: &[RegionInput],
    envelopes: &[Envelope],
    mut is_cancelled: impl FnMut() -> bool,
) -> Result<Option<Membership>, MembershipError> {
    if regions.len() != envelopes.len() {
        return Err(MembershipError::Budget(
            "region/envelope count mismatch".into(),
        ));
    }
    if regions.len() > u32::MAX as usize {
        return Err(MembershipError::Budget("too many regions".into()));
    }
    let latitude = ValidatedAxis::new(lat_values, Axis::Latitude)
        .map_err(|e| GeometryError::Internal(e.to_string()))?;
    let longitude = if wrapped_lon {
        ValidatedAxis::from_x(lon_values)
    } else {
        ValidatedAxis::new(lon_values, Axis::Longitude)
    }
    .map_err(|e| GeometryError::Internal(e.to_string()))?;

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
    const CANCEL_CHECK_STRIDE: usize = 4096;
    let mut checked_points: usize = 0;

    for (region_idx, (region, envelope)) in regions.iter().zip(envelopes).enumerate() {
        if is_cancelled() {
            return Ok(None);
        }
        let Some(lat_range) = latitude.range(envelope.min_lat, envelope.max_lat) else {
            continue;
        };
        let mut lon_spans = longitude.ranges(envelope.min_lon, envelope.max_lon);
        let Some(first_lon_span) = lon_spans.next() else {
            continue;
        };
        let prepared = PreparedRegion::new_prepared_only(&region.wkb)?;
        let lon_spans = std::iter::once(first_lon_span).chain(lon_spans);
        for lat_i in lat_range {
            let lat_value = lat_values[lat_i];
            for lon_span in lon_spans.clone() {
                for lon_i in lon_span {
                    if checked_points.is_multiple_of(CANCEL_CHECK_STRIDE) && is_cancelled() {
                        return Ok(None);
                    }
                    checked_points += 1;
                    let lon_value = lon_values[lon_i];
                    if prepared.covers_point(lon_value, lat_value)? {
                        let key = (lat_i as u64, lon_i as u64);
                        let is_new = !membership.points.contains_key(&key);
                        let bytes = ENTITY_SLOT_BYTES + if is_new { POINT_ENTRY_BYTES } else { 0 };
                        accounted = accounted
                            .checked_add(bytes)
                            .filter(|bytes| *bytes <= MAX_MEMBERSHIP_BYTES)
                            .ok_or_else(|| {
                                MembershipError::Budget(format!(
                                    "membership table would exceed {MAX_MEMBERSHIP_BYTES} bytes"
                                ))
                            })?;
                        membership.points.entry(key).or_default().push(region_idx as u32);
                        membership.points_per_region[region_idx] += 1;
                    }
                }
            }
        }
    }
    Ok(Some(membership))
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

    #[test]
    fn inverted_membership_matches_full_scan_on_asc_desc_and_wrapped_axes() {
        let poly_greenwich = square(-1.0, 1.0);
        let poly_hole = {
            let mut bytes = vec![1u8];
            bytes.extend_from_slice(&3u32.to_le_bytes());
            bytes.extend_from_slice(&2u32.to_le_bytes());
            bytes.extend_from_slice(&5u32.to_le_bytes());
            for (x, y) in [(-2.0f64, -2.0f64), (2.0, -2.0), (2.0, 2.0), (-2.0, 2.0), (-2.0, -2.0)] {
                bytes.extend_from_slice(&x.to_le_bytes());
                bytes.extend_from_slice(&y.to_le_bytes());
            }
            bytes.extend_from_slice(&5u32.to_le_bytes());
            for (x, y) in [(-0.5f64, -0.5f64), (-0.5, 0.5), (0.5, 0.5), (0.5, -0.5), (-0.5, -0.5)] {
                bytes.extend_from_slice(&x.to_le_bytes());
                bytes.extend_from_slice(&y.to_le_bytes());
            }
            bytes
        };
        let poly_miss = square(20.0, 21.0);
        let inputs = vec![
            RegionInput {
                id: "greenwich".into(),
                wkb: poly_greenwich,
            },
            RegionInput {
                id: "hole".into(),
                wkb: poly_hole,
            },
            RegionInput {
                id: "miss".into(),
                wkb: poly_miss,
            },
        ];
        let raw_envs = crate::geometry::validate_regions_preflight(&inputs).unwrap();
        let envs: Vec<Envelope> = raw_envs
            .into_iter()
            .map(|(min_lon, min_lat, max_lon, max_lat)| Envelope {
                min_lon,
                min_lat,
                max_lon,
                max_lat,
            })
            .collect();
        let prepared = prepare_regions(&inputs).unwrap();

        let lats_asc: Vec<f64> = (-5..=5).map(|i| i as f64 * 0.5).collect();
        let lats_desc: Vec<f64> = lats_asc.iter().copied().rev().collect();
        let lons_std: Vec<f64> = (-6..=6).map(|i| i as f64 * 0.5).collect();
        // Normalized WN3 [0, 360) -> [-180, 180) split into [0..=3] followed by [-3..=-0.5].
        let lons_wrapped: Vec<f64> = (0..=6)
            .map(|i| i as f64 * 0.5)
            .chain((-6..=-1).map(|i| i as f64 * 0.5))
            .collect();

        for (lats, lons, wrapped) in [
            (&lats_asc, &lons_std, false),
            (&lats_desc, &lons_std, false),
            (&lats_asc, &lons_wrapped, true),
            (&lats_desc, &lons_wrapped, true),
        ] {
            let pts: Vec<(u64, u64, f64, f64)> = lats
                .iter()
                .enumerate()
                .flat_map(|(li, &lv)| {
                    lons.iter()
                        .enumerate()
                        .map(move |(xi, &xv)| (li as u64, xi as u64, lv, xv))
                })
                .collect();
            let expected = build_membership(pts, &prepared, &envs).unwrap();
            let actual =
                build_membership_for_regions(lats, lons, wrapped, &inputs, &envs, || false)
                    .unwrap()
                    .expect("not cancelled");
            assert_eq!(actual, expected);
        }

        // Verify cancellation hook exits early with Ok(None).
        let cancelled =
            build_membership_for_regions(&lats_asc, &lons_std, false, &inputs, &envs, || true)
                .unwrap();
        assert_eq!(cancelled, None);
    }

    #[test]
    fn inverted_membership_scales_on_wn3_005_axes() {
        let lats: Vec<f64> = (0..3601).map(|i| -90.0 + i as f64 * 0.05).collect();
        let lons: Vec<f64> = (0..3600)
            .map(|i| i as f64 * 0.05)
            .chain((3600..7200).map(|i| i as f64 * 0.05 - 360.0))
            .collect();
        let inputs: Vec<RegionInput> = (0..10)
            .map(|k| RegionInput {
                id: format!("r{k}"),
                wkb: square(k as f64 * 2.0 - 1.0, k as f64 * 2.0 - 0.5),
            })
            .collect();
        let raw_envs = crate::geometry::validate_regions_preflight(&inputs).unwrap();
        let envs: Vec<Envelope> = raw_envs
            .into_iter()
            .map(|(min_lon, min_lat, max_lon, max_lat)| Envelope {
                min_lon,
                min_lat,
                max_lon,
                max_lat,
            })
            .collect();
        let started = std::time::Instant::now();
        let membership =
            build_membership_for_regions(&lats, &lons, true, &inputs, &envs, || false)
                .unwrap()
                .expect("not cancelled");
        let elapsed = started.elapsed();
        assert!(
            membership.points_per_region.iter().all(|&n| n == 121),
            "each 0.5x0.5 deg square on 0.05 deg grid covers 11x11=121 points: {:?}",
            membership.points_per_region
        );
        assert!(elapsed.as_millis() < 50, "unexpectedly slow: {elapsed:?}");
    }
}
