//! C-compatible records and validation helpers for the internal ABI.

use std::fmt;
use std::mem::{align_of, offset_of, size_of};
use std::slice;

use duckice_core::request::{
    MAX_POINTS, MAX_VARIABLES, PER_POINT_MAX_ID_BYTES, PER_SCAN_MAX_POINT_ID_BYTES,
};

pub(crate) const ABI_VERSION: u32 = 6;
pub(crate) const MAX_EXECUTION_TIMEOUT_SEC: u64 = 86_400;
pub(crate) const MAX_META_CACHE_BYTES: u64 = 256 * 1024 * 1024;
pub(crate) const MAX_STATISTICS: u64 = 64;
pub(crate) const MAX_IN_FLIGHT_REQUESTS_LIMIT: u64 =
    duckice_core::transport::MAX_MAX_IN_FLIGHT_REQUESTS as u64;
pub(crate) const MAX_REQUEST_TIMEOUT_SEC: u64 = 86_400;
pub(crate) const MAX_REQUEST_MAX_RETRIES: u64 =
    duckice_core::transport::MAX_REQUEST_MAX_RETRIES as u64;
pub(crate) const STATUS_OK: u32 = 0;
pub(crate) const STATUS_PENDING: u32 = 1;
pub(crate) const STATUS_BATCH: u32 = 2;
pub(crate) const STATUS_END: u32 = 3;
pub(crate) const STATUS_ERROR: u32 = 4;

pub(crate) const OP_CATALOG: u32 = 1;
pub(crate) const OP_VARIABLES: u32 = 2;
pub(crate) const OP_POINT: u32 = 3;
pub(crate) const OP_BBOX: u32 = 4;
pub(crate) const OP_REGIONS: u32 = 5;
pub(crate) const OP_POINTS: u32 = 6;
#[cfg(feature = "test-probes")]
pub(crate) const OP_TEST_HTTPS: u32 = 100;
#[cfg(feature = "test-probes")]
pub(crate) const OP_TEST_GEOS: u32 = 101;

pub(crate) const COLUMN_BIGINT: u32 = 1;
pub(crate) const COLUMN_TIMESTAMPTZ: u32 = 2;
pub(crate) const COLUMN_DOUBLE: u32 = 3;
pub(crate) const COLUMN_FLOAT: u32 = 4;
pub(crate) const COLUMN_VARCHAR: u32 = 5;
pub(crate) const COLUMN_VARCHAR_LIST: u32 = 6;

pub(crate) const FLAG_COLLECTION_ID: u32 = 1;
pub(crate) const FLAG_EXPLICIT_SNAPSHOT: u32 = 2;
pub(crate) const FLAG_MATCH_NEAREST: u32 = 4;
pub(crate) const FLAG_WIDE_VARIABLES: u32 = 8;
pub(crate) const FLAG_PROJECTED_VARS: u32 = 16;
pub(crate) const FLAG_REQUEST_OPTIONS: u32 = 32;

pub(crate) const COLUMN_FLAG_CONSTANT: u32 = 1;

pub(crate) const ERROR_SOURCE: u32 = 1;
pub(crate) const ERROR_CATALOG: u32 = 2;
#[allow(dead_code)]
pub(crate) const ERROR_ACCESS: u32 = 3;
#[allow(dead_code)]
pub(crate) const ERROR_TRANSPORT: u32 = 4;
#[allow(dead_code)]
pub(crate) const ERROR_SNAPSHOT: u32 = 5;
#[allow(dead_code)]
pub(crate) const ERROR_LAYOUT: u32 = 6;
pub(crate) const ERROR_SELECTION: u32 = 7;
pub(crate) const ERROR_REGION_INPUT: u32 = 8;
pub(crate) const ERROR_RESOURCE: u32 = 9;
pub(crate) const ERROR_CANCELLED: u32 = 10;
pub(crate) const ERROR_INTERNAL: u32 = 11;

#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub(crate) struct Bytes {
    pub(crate) ptr: *const u8,
    pub(crate) len: u64,
}

impl Bytes {
    /// Borrow an ABI byte range after checking its length and pointer.
    ///
    /// # Safety
    /// A non-empty range must stay readable while the slice is borrowed.
    pub(crate) unsafe fn as_slice(&self) -> Result<&[u8], AbiError> {
        let len = usize::try_from(self.len).map_err(|_| AbiError::LengthOverflow)?;
        if len > isize::MAX as usize {
            return Err(AbiError::LengthOverflow);
        }
        if len == 0 {
            return Ok(&[]);
        }
        if self.ptr.is_null() {
            return Err(AbiError::NullPointer("non-empty bytes"));
        }
        // SAFETY: The caller upholds the documented readable-memory contract.
        Ok(unsafe { slice::from_raw_parts(self.ptr, len) })
    }

    /// Copy an ABI byte slice before its caller may release the source memory.
    ///
    /// # Safety
    /// A non-empty range must stay readable during this call.
    unsafe fn copy_to_vec(&self) -> Result<Vec<u8>, AbiError> {
        Ok(unsafe { self.as_slice()? }.to_vec())
    }
}

/// Validate the supplied label without changing how it matches the coordinate.
///
/// # Safety
/// Non-empty bytes must stay readable while the label is borrowed.
pub(crate) unsafe fn parse_statistic(bytes: &Bytes) -> Result<&str, AbiError> {
    std::str::from_utf8(unsafe { bytes.as_slice()? })
        .ok()
        .filter(|name| !name.trim().is_empty())
        .ok_or(AbiError::InvalidStatistic)
}

#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub(crate) struct Region {
    pub(crate) id: Bytes,
    pub(crate) wkb: Bytes,
}

#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub(crate) struct Point {
    pub(crate) id: Bytes,
    pub(crate) latitude: f64,
    pub(crate) longitude: f64,
}

#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub(crate) struct Request {
    pub(crate) abi: u32,
    pub(crate) size: u32,
    pub(crate) op: u32,
    pub(crate) flags: u32,
    pub(crate) source: Bytes,
    pub(crate) catalog_url: Bytes,
    pub(crate) snapshot_id: Bytes,
    pub(crate) variable: Bytes,
    pub(crate) variables: *const Bytes,
    pub(crate) variable_count: u64,
    pub(crate) init_us: i64,
    pub(crate) min_sec: i64,
    pub(crate) max_sec: i64,
    pub(crate) xy: [f64; 4],
    pub(crate) regions: *const Region,
    pub(crate) region_count: u64,
    pub(crate) points: *const Point,
    pub(crate) point_count: u64,
    pub(crate) statistic: Bytes,
    pub(crate) execution_timeout_sec: u64,
    pub(crate) projected_var_mask: u64,
    pub(crate) statistics: *const Bytes,
    pub(crate) statistic_count: u64,
    pub(crate) meta_cache_bytes: u64,
    pub(crate) cache_dir: Bytes,
    pub(crate) cache_max_bytes: u64,
    pub(crate) max_in_flight_requests: u64,
    pub(crate) request_timeout_sec: u64,
    pub(crate) request_max_retries: u64,
}

impl Request {
    pub(crate) fn validate_header(&self) -> Result<(), AbiError> {
        if self.abi != ABI_VERSION {
            return Err(AbiError::VersionMismatch {
                expected: ABI_VERSION,
                actual: self.abi,
            });
        }
        if usize::try_from(self.size).ok() != Some(size_of::<Self>()) {
            return Err(AbiError::SizeMismatch {
                expected: size_of::<Self>(),
                actual: self.size,
            });
        }
        let known_flags = FLAG_COLLECTION_ID
            | FLAG_EXPLICIT_SNAPSHOT
            | FLAG_MATCH_NEAREST
            | FLAG_WIDE_VARIABLES
            | FLAG_PROJECTED_VARS
            | FLAG_REQUEST_OPTIONS;
        if self.flags & !known_flags != 0 {
            return Err(AbiError::UnknownFlags(self.flags));
        }
        let op_valid = matches!(
            self.op,
            OP_CATALOG | OP_VARIABLES | OP_POINT | OP_BBOX | OP_REGIONS | OP_POINTS
        ) || cfg!(feature = "test-probes") && matches!(self.op, 100 | 101)
            // Synthetic op used by the FFI unit tests' own producers.
            || cfg!(test) && self.op == 77;
        if !op_valid {
            return Err(AbiError::UnknownOperation(self.op));
        }
        if self.region_count > 0 && self.regions.is_null() {
            return Err(AbiError::NullPointer("regions"));
        }
        // GEOS probe (test builds) carries its single polygon in the region table.
        let regions_expected =
            self.op == OP_REGIONS || cfg!(feature = "test-probes") && self.op == 101;
        if !regions_expected && self.region_count != 0 {
            return Err(AbiError::UnexpectedRegions);
        }
        if self.op == OP_REGIONS && self.region_count == 0 {
            return Err(AbiError::NullPointer("regions"));
        }
        if self.point_count > 0 && self.points.is_null() {
            return Err(AbiError::NullPointer("points"));
        }
        if self.op != OP_POINTS && self.point_count != 0 {
            return Err(AbiError::UnexpectedPoints);
        }
        if self.op == OP_POINTS && self.point_count == 0 {
            return Err(AbiError::NullPointer("points"));
        }
        if self.variable_count > 0 && self.variables.is_null() {
            return Err(AbiError::NullPointer("variables"));
        }
        let is_read_op = matches!(self.op, OP_POINT | OP_BBOX | OP_REGIONS | OP_POINTS);
        if !is_read_op && self.flags & FLAG_EXPLICIT_SNAPSHOT != 0 {
            return Err(AbiError::UnexpectedSnapshotFlag);
        }
        if !is_read_op && self.statistic.len != 0 {
            return Err(AbiError::InvalidStatistic);
        }
        if !is_read_op && self.flags & FLAG_WIDE_VARIABLES != 0 {
            return Err(AbiError::InvalidVariables);
        }
        if self.flags & FLAG_MATCH_NEAREST != 0 && !matches!(self.op, OP_POINT | OP_POINTS) {
            return Err(AbiError::UnexpectedMatchFlag);
        }
        if self.flags & FLAG_WIDE_VARIABLES != 0 {
            if self.variable.len != 0 || self.variable_count == 0 {
                return Err(AbiError::InvalidVariables);
            }
        } else if self.variable_count != 0 {
            return Err(AbiError::InvalidVariables);
        }
        if self.variable_count > MAX_VARIABLES as u64 {
            return Err(AbiError::InputLimit(
                "variables list exceeds the maximum of 64 entries",
            ));
        }
        if self.point_count > MAX_POINTS as u64 {
            return Err(AbiError::InputLimit(
                "points list exceeds the maximum of 4096 entries",
            ));
        }
        if !is_read_op && self.execution_timeout_sec != 0 {
            return Err(AbiError::InputLimit(
                "execution_timeout_sec is only supported on read operations",
            ));
        }
        if self.execution_timeout_sec > MAX_EXECUTION_TIMEOUT_SEC {
            return Err(AbiError::InputLimit(
                "execution_timeout_sec exceeds the maximum of 86400 seconds",
            ));
        }
        if self.flags & FLAG_PROJECTED_VARS != 0 {
            if !is_read_op {
                return Err(AbiError::UnknownFlags(self.flags));
            }
            let allowed_mask = if self.flags & FLAG_WIDE_VARIABLES != 0 {
                if self.variable_count == 64 {
                    u64::MAX
                } else {
                    (1u64 << self.variable_count) - 1
                }
            } else {
                1u64
            };
            if self.projected_var_mask & !allowed_mask != 0 {
                return Err(AbiError::InvalidVariables);
            }
        } else if self.projected_var_mask != 0 {
            return Err(AbiError::InvalidVariables);
        }
        if self.statistic_count > 0 && self.statistics.is_null() {
            return Err(AbiError::NullPointer("statistics"));
        }
        if self.statistic_count == 0 && !self.statistics.is_null() {
            return Err(AbiError::InvalidStatistic);
        }
        if !is_read_op && (self.statistic_count != 0 || self.meta_cache_bytes != 0 || self.cache_dir.len != 0 || self.cache_max_bytes != 0) {
            return Err(AbiError::InputLimit(
                "projection, statistics, and cache options are only supported on read operations",
            ));
        }
        if self.statistic_count > MAX_STATISTICS {
            return Err(AbiError::InputLimit(
                "statistics list exceeds the maximum of 64 entries",
            ));
        }
        if self.statistic_count > 0 && self.statistic.len != 0 {
            return Err(AbiError::InvalidStatistic);
        }
        if self.meta_cache_bytes > MAX_META_CACHE_BYTES {
            return Err(AbiError::InputLimit(
                "meta_cache_bytes exceeds the maximum of 256 MiB",
            ));
        }
        if self.flags & FLAG_REQUEST_OPTIONS != 0 {
            if self.max_in_flight_requests == 0
                || self.max_in_flight_requests > MAX_IN_FLIGHT_REQUESTS_LIMIT
            {
                return Err(AbiError::InputLimit(
                    "duckice_max_in_flight_requests must be between 1 and 64",
                ));
            }
            if self.request_timeout_sec == 0 || self.request_timeout_sec > MAX_REQUEST_TIMEOUT_SEC {
                return Err(AbiError::InputLimit(
                    "duckice_request_timeout_sec must be between 1 and 86400",
                ));
            }
            if self.request_max_retries > MAX_REQUEST_MAX_RETRIES {
                return Err(AbiError::InputLimit(
                    "duckice_request_max_retries must be between 0 and 10",
                ));
            }
        } else if self.max_in_flight_requests != 0
            || self.request_timeout_sec != 0
            || self.request_max_retries != 0
        {
            return Err(AbiError::UnexpectedRequestOptions);
        }
        Ok(())
    }

    /// Copy all request byte fields before returning control to the C++ caller.
    ///
    /// # Safety
    /// Every non-empty byte field, variable list, region table, and point table
    /// must be valid for reading.
    pub(crate) unsafe fn copy_inputs(&self) -> Result<CopiedRequest, AbiError> {
        self.validate_header()?;
        let point_count = self.point_count as usize;
        let points = if point_count == 0 {
            &[]
        } else {
            // SAFETY: The header bounded the count and the caller supplies the array.
            unsafe { slice::from_raw_parts(self.points, point_count) }
        };
        // Check the borrowed lengths before allocating any owned input buffers.
        let mut total_id_bytes = 0u64;
        for point in points {
            if point.id.len > PER_POINT_MAX_ID_BYTES {
                return Err(AbiError::InputLimit(
                    "point id exceeds per-point 1024 byte limit",
                ));
            }
            total_id_bytes = total_id_bytes
                .checked_add(point.id.len)
                .filter(|&total| total <= PER_SCAN_MAX_POINT_ID_BYTES)
                .ok_or(AbiError::InputLimit(
                    "total point id bytes exceed per-scan 4 MiB limit",
                ))?;
        }
        let statistic = if self.statistic.ptr.is_null() && self.statistic.len == 0 {
            None
        } else {
            Some(unsafe { parse_statistic(&self.statistic)? }.to_owned())
        };
        let stat_count = self.statistic_count as usize;
        let mut statistics = Vec::with_capacity(stat_count);
        if stat_count > 0 {
            let mut seen = std::collections::HashSet::with_capacity(stat_count);
            for item in unsafe { slice::from_raw_parts(self.statistics, stat_count) } {
                let label = unsafe { parse_statistic(item)? };
                if !seen.insert(label) {
                    return Err(AbiError::InvalidStatistic);
                }
                statistics.push(label.to_owned());
            }
        }
        let source = unsafe { self.source.copy_to_vec()? };
        let catalog_url = unsafe { self.catalog_url.copy_to_vec()? };
        let snapshot_id = unsafe { self.snapshot_id.copy_to_vec()? };
        let variable = unsafe { self.variable.copy_to_vec()? };
        let variable_count = self.variable_count as usize;
        let mut variables = Vec::with_capacity(variable_count);
        if variable_count > 0 {
            for item in unsafe { slice::from_raw_parts(self.variables, variable_count) } {
                variables.push(unsafe { item.copy_to_vec()? });
            }
        }
        let region_count =
            usize::try_from(self.region_count).map_err(|_| AbiError::LengthOverflow)?;
        let mut regions = Vec::with_capacity(region_count);
        if region_count > 0 {
            // SAFETY: The caller promises a valid region array of region_count entries.
            for region in unsafe { slice::from_raw_parts(self.regions, region_count) } {
                regions.push(CopiedRegion {
                    id: unsafe { region.id.copy_to_vec()? },
                    wkb: unsafe { region.wkb.copy_to_vec()? },
                });
            }
        }
        let mut copied_points = Vec::with_capacity(point_count);
        for point in points {
            copied_points.push(CopiedPoint {
                id: unsafe { point.id.copy_to_vec()? },
                latitude: point.latitude,
                longitude: point.longitude,
            });
        }
        let cache_dir = unsafe { self.cache_dir.copy_to_vec()? };
        Ok(CopiedRequest {
            op: self.op,
            flags: self.flags,
            source,
            catalog_url,
            snapshot_id,
            variable,
            variables,
            init_us: self.init_us,
            min_sec: self.min_sec,
            max_sec: self.max_sec,
            xy: self.xy,
            regions,
            points: copied_points,
            statistic,
            statistics,
            execution_timeout_sec: self.execution_timeout_sec,
            projected_var_mask: (self.flags & FLAG_PROJECTED_VARS != 0)
                .then_some(self.projected_var_mask),
            meta_cache_bytes: self.meta_cache_bytes,
            cache_dir,
            cache_max_bytes: self.cache_max_bytes,
            request_options: (self.flags & FLAG_REQUEST_OPTIONS != 0).then_some(
                CopiedRequestOptions {
                    max_in_flight_requests: self.max_in_flight_requests,
                    request_timeout_sec: self.request_timeout_sec,
                    request_max_retries: self.request_max_retries,
                },
            ),
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct CopiedRequestOptions {
    pub(crate) max_in_flight_requests: u64,
    pub(crate) request_timeout_sec: u64,
    pub(crate) request_max_retries: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct CopiedRegion {
    pub(crate) id: Vec<u8>,
    pub(crate) wkb: Vec<u8>,
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct CopiedPoint {
    pub(crate) id: Vec<u8>,
    pub(crate) latitude: f64,
    pub(crate) longitude: f64,
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct CopiedRequest {
    pub(crate) op: u32,
    pub(crate) flags: u32,
    pub(crate) source: Vec<u8>,
    pub(crate) catalog_url: Vec<u8>,
    pub(crate) snapshot_id: Vec<u8>,
    pub(crate) variable: Vec<u8>,
    pub(crate) variables: Vec<Vec<u8>>,
    pub(crate) init_us: i64,
    pub(crate) min_sec: i64,
    pub(crate) max_sec: i64,
    pub(crate) xy: [f64; 4],
    pub(crate) regions: Vec<CopiedRegion>,
    pub(crate) points: Vec<CopiedPoint>,
    pub(crate) statistic: Option<String>,
    pub(crate) statistics: Vec<String>,
    pub(crate) execution_timeout_sec: u64,
    pub(crate) projected_var_mask: Option<u64>,
    pub(crate) meta_cache_bytes: u64,
    pub(crate) cache_dir: Vec<u8>,
    pub(crate) cache_max_bytes: u64,
    pub(crate) request_options: Option<CopiedRequestOptions>,
}

#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub(crate) struct Column {
    pub(crate) kind: u32,
    pub(crate) flags: u32,
    pub(crate) count: u64,
    pub(crate) validity: *const u8,
    pub(crate) data: *const u8,
    pub(crate) data_bytes: u64,
    pub(crate) offsets: *const u64,
    pub(crate) child: *const Column,
}

impl Column {
    /// Validate the record's shape and all offset values.
    ///
    /// # Safety
    /// `offsets`, `child`, and non-null data pointers must reference valid memory.
    pub(crate) unsafe fn validate(&self) -> Result<(), AbiError> {
        if self.flags & !COLUMN_FLAG_CONSTANT != 0 {
            return Err(AbiError::InvalidColumnFlags(self.flags));
        }
        let is_constant = self.flags & COLUMN_FLAG_CONSTANT != 0;
        let logical_count = usize::try_from(self.count).map_err(|_| AbiError::LengthOverflow)?;
        let physical_count = if is_constant { 1usize } else { logical_count };
        match self.kind {
            COLUMN_BIGINT | COLUMN_TIMESTAMPTZ | COLUMN_DOUBLE | COLUMN_FLOAT => {
                let width: u64 = match self.kind {
                    COLUMN_BIGINT | COLUMN_TIMESTAMPTZ | COLUMN_DOUBLE => 8,
                    COLUMN_FLOAT => 4,
                    _ => unreachable!(),
                };
                let expected = (physical_count as u64)
                    .checked_mul(width)
                    .ok_or(AbiError::LengthOverflow)?;
                if self.data_bytes != expected {
                    return Err(AbiError::DataLengthMismatch {
                        expected,
                        actual: self.data_bytes,
                    });
                }
                if physical_count > 0 && self.data.is_null() {
                    return Err(AbiError::NullPointer("column data"));
                }
                if !self.offsets.is_null() || !self.child.is_null() {
                    return Err(AbiError::UnexpectedNestedData);
                }
            }
            COLUMN_VARCHAR => {
                if physical_count > 0 && self.data.is_null() && self.data_bytes > 0 {
                    return Err(AbiError::NullPointer("varchar data"));
                }
                if self.offsets.is_null() {
                    return Err(AbiError::NullPointer("varchar offsets"));
                }
                if !self.child.is_null() {
                    return Err(AbiError::UnexpectedNestedData);
                }
                let offsets_len = physical_count
                    .checked_add(1)
                    .ok_or(AbiError::LengthOverflow)?;
                // SAFETY: The caller guarantees offsets points to physical_count + 1 readable u64 values.
                let offsets = unsafe { slice::from_raw_parts(self.offsets, offsets_len) };
                validate_offsets(offsets, self.data_bytes)?;
            }
            COLUMN_VARCHAR_LIST => {
                if is_constant {
                    return Err(AbiError::InvalidColumnFlags(self.flags));
                }
                if !self.data.is_null() || self.data_bytes != 0 {
                    return Err(AbiError::UnexpectedNestedData);
                }
                if self.offsets.is_null() || self.child.is_null() {
                    return Err(AbiError::NullPointer("list offsets or child"));
                }
                let offsets_len = logical_count
                    .checked_add(1)
                    .ok_or(AbiError::LengthOverflow)?;
                // SAFETY: The caller guarantees offsets points to count + 1 readable u64 values.
                let offsets = unsafe { slice::from_raw_parts(self.offsets, offsets_len) };
                let child = unsafe { &*self.child };
                if child.kind != COLUMN_VARCHAR || child.flags != 0 {
                    return Err(AbiError::InvalidChildKind(child.kind));
                }
                unsafe { child.validate()? };
                validate_offsets(offsets, child.count)?;
            }
            other => return Err(AbiError::UnknownColumnKind(other)),
        }
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn is_valid(&self, row: u64) -> Result<bool, AbiError> {
        if row >= self.count {
            return Err(AbiError::RowOutOfRange);
        }
        if self.validity.is_null() {
            return Ok(true);
        }
        let target = if self.flags & COLUMN_FLAG_CONSTANT != 0 {
            0
        } else {
            row
        };
        let index = usize::try_from(target / 8).map_err(|_| AbiError::LengthOverflow)?;
        // SAFETY: The ABI contract allocates ceil(physical_count / 8) bytes for validity.
        let byte = unsafe { *self.validity.add(index) };
        Ok(byte & (1 << (target % 8)) != 0)
    }
}

fn validate_offsets(offsets: &[u64], upper_bound: u64) -> Result<(), AbiError> {
    if offsets.first().copied() != Some(0) {
        return Err(AbiError::InvalidOffsets);
    }
    let mut previous = 0;
    for &offset in offsets {
        if offset < previous || offset > upper_bound {
            return Err(AbiError::InvalidOffsets);
        }
        previous = offset;
    }
    if offsets.last().copied() != Some(upper_bound) {
        return Err(AbiError::InvalidOffsets);
    }
    Ok(())
}

#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub(crate) struct Batch {
    pub(crate) rows: u64,
    pub(crate) column_count: u64,
    pub(crate) columns: *const Column,
}

impl Batch {
    /// Validate every column and enforce the shared row count.
    ///
    /// # Safety
    /// `columns` points to `column_count` valid Column records.
    pub(crate) unsafe fn validate(&self) -> Result<(), AbiError> {
        if self.rows == 0 || self.column_count == 0 || self.columns.is_null() {
            return Err(AbiError::EmptyBatch);
        }
        let column_count =
            usize::try_from(self.column_count).map_err(|_| AbiError::LengthOverflow)?;
        // SAFETY: The caller promises a valid array of column_count entries.
        for column in unsafe { slice::from_raw_parts(self.columns, column_count) } {
            if column.count != self.rows {
                return Err(AbiError::ColumnRowCountMismatch {
                    expected: self.rows,
                    actual: column.count,
                });
            }
            unsafe { column.validate()? };
        }
        Ok(())
    }
}

#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub(crate) struct Error {
    pub(crate) code: u32,
    pub(crate) reserved: u32,
    pub(crate) message: Bytes,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct CacheStats {
    pub(crate) entries: u64,
    pub(crate) bytes: u64,
    pub(crate) max_bytes: u64,
    pub(crate) hits: u64,
    pub(crate) misses: u64,
    pub(crate) evictions: u64,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct RuntimeStats {
    pub(crate) peak_in_flight_requests: u64,
    pub(crate) request_timeout_count: u64,
    pub(crate) request_retry_count: u64,
    pub(crate) max_request_duration_ms: u64,
    pub(crate) decode_wait_ms: u64,
    pub(crate) network_read_ms: u64,
}

impl From<duckice_core::transport::TransportStats> for RuntimeStats {
    fn from(stats: duckice_core::transport::TransportStats) -> Self {
        Self {
            peak_in_flight_requests: stats.peak_in_flight_requests,
            request_timeout_count: stats.request_timeout_count,
            request_retry_count: stats.request_retry_count,
            max_request_duration_ms: stats.max_request_duration_ms,
            decode_wait_ms: stats.decode_wait_ms,
            network_read_ms: stats.network_read_ms,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum AbiError {
    VersionMismatch {
        expected: u32,
        actual: u32,
    },
    SizeMismatch {
        expected: usize,
        actual: u32,
    },
    LengthOverflow,
    NullPointer(&'static str),
    UnknownFlags(u32),
    UnknownOperation(u32),
    UnexpectedRegions,
    UnexpectedPoints,
    UnexpectedSnapshotFlag,
    UnexpectedMatchFlag,
    UnexpectedRequestOptions,
    InvalidStatistic,
    InvalidVariables,
    InputLimit(&'static str),
    InvalidColumnFlags(u32),
    DataLengthMismatch {
        expected: u64,
        actual: u64,
    },
    UnexpectedNestedData,
    UnknownColumnKind(u32),
    InvalidChildKind(u32),
    InvalidOffsets,
    #[cfg(test)]
    RowOutOfRange,
    EmptyBatch,
    ColumnRowCountMismatch {
        expected: u64,
        actual: u64,
    },
}

impl fmt::Display for AbiError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{self:?}")
    }
}

impl std::error::Error for AbiError {}

#[allow(dead_code)]
const _: () = {
    assert!(size_of::<Bytes>() == 16);
    assert!(align_of::<Bytes>() == 8);
    assert!(size_of::<Region>() == 32);
    assert!(align_of::<Region>() == 8);
    assert!(size_of::<Point>() == 32);
    assert!(align_of::<Point>() == 8);
    assert!(offset_of!(Point, id) == 0);
    assert!(offset_of!(Point, latitude) == 16);
    assert!(offset_of!(Point, longitude) == 24);
    assert!(size_of::<Request>() == 288);
    assert!(align_of::<Request>() == 8);
    assert!(offset_of!(Request, variables) == 80);
    assert!(offset_of!(Request, init_us) == 96);
    assert!(offset_of!(Request, regions) == 152);
    assert!(offset_of!(Request, points) == 168);
    assert!(offset_of!(Request, statistic) == 184);
    assert!(offset_of!(Request, execution_timeout_sec) == 200);
    assert!(offset_of!(Request, projected_var_mask) == 208);
    assert!(offset_of!(Request, statistics) == 216);
    assert!(offset_of!(Request, statistic_count) == 224);
    assert!(offset_of!(Request, meta_cache_bytes) == 232);
    assert!(offset_of!(Request, cache_dir) == 240);
    assert!(offset_of!(Request, cache_max_bytes) == 256);
    assert!(offset_of!(Request, max_in_flight_requests) == 264);
    assert!(offset_of!(Request, request_timeout_sec) == 272);
    assert!(offset_of!(Request, request_max_retries) == 280);
    assert!(size_of::<RuntimeStats>() == 48);
    assert!(align_of::<RuntimeStats>() == 8);
    assert!(size_of::<Column>() == 56);
    assert!(align_of::<Column>() == 8);
    assert!(size_of::<Batch>() == 24);
    assert!(align_of::<Batch>() == 8);
    assert!(size_of::<Error>() == 24);
    assert!(align_of::<Error>() == 8);
};

#[cfg(test)]
mod tests {
    use super::*;
    use std::ptr;

    fn empty_bytes() -> Bytes {
        Bytes {
            ptr: ptr::null(),
            len: 0,
        }
    }

    fn valid_request() -> Request {
        Request {
            abi: ABI_VERSION,
            size: size_of::<Request>() as u32,
            op: OP_POINT,
            flags: 0,
            source: empty_bytes(),
            catalog_url: empty_bytes(),
            snapshot_id: empty_bytes(),
            variable: empty_bytes(),
            variables: ptr::null(),
            variable_count: 0,
            init_us: 0,
            min_sec: 0,
            max_sec: 3600,
            xy: [0.0; 4],
            regions: ptr::null(),
            region_count: 0,
            points: ptr::null(),
            point_count: 0,
            statistic: empty_bytes(),
            execution_timeout_sec: 0,
            projected_var_mask: 0,
            statistics: ptr::null(),
            statistic_count: 0,
            meta_cache_bytes: 0,
            cache_dir: empty_bytes(),
            cache_max_bytes: 0,
            max_in_flight_requests: 0,
            request_timeout_sec: 0,
            request_max_retries: 0,
        }
    }

    #[test]
    fn request_header_rejects_version_and_size_before_copying() {
        let mut request = valid_request();
        request.abi = 1;
        assert!(matches!(
            request.validate_header(),
            Err(AbiError::VersionMismatch { .. })
        ));
        request.abi = ABI_VERSION;
        request.size -= 1;
        assert!(matches!(
            request.validate_header(),
            Err(AbiError::SizeMismatch { .. })
        ));
    }

    #[test]
    fn request_header_validates_wide_variables_points_and_match_flags() {
        let mut request = valid_request();
        request.flags = FLAG_WIDE_VARIABLES;
        assert_eq!(request.validate_header(), Err(AbiError::InvalidVariables));

        let var = b"temperature_2m";
        let vars = [Bytes {
            ptr: var.as_ptr(),
            len: var.len() as u64,
        }];
        request.variables = vars.as_ptr();
        request.variable_count = 1;
        request.validate_header().unwrap();

        request.variable = vars[0];
        assert_eq!(request.validate_header(), Err(AbiError::InvalidVariables));

        request.variable = empty_bytes();
        request.op = OP_BBOX;
        request.flags = FLAG_WIDE_VARIABLES | FLAG_MATCH_NEAREST;
        assert_eq!(
            request.validate_header(),
            Err(AbiError::UnexpectedMatchFlag)
        );

        request.op = OP_POINTS;
        assert_eq!(
            request.validate_header(),
            Err(AbiError::NullPointer("points"))
        );
        let id = b"st-1";
        let pts = [Point {
            id: Bytes {
                ptr: id.as_ptr(),
                len: id.len() as u64,
            },
            latitude: 34.25,
            longitude: 108.95,
        }];
        request.points = pts.as_ptr();
        request.point_count = 1;
        let copied = unsafe { request.copy_inputs() }.unwrap();
        assert_eq!(copied.variables, vec![b"temperature_2m".to_vec()]);
        assert_eq!(copied.points[0].id, b"st-1");
        assert_eq!(copied.points[0].latitude, 34.25);
        assert_eq!(copied.points[0].longitude, 108.95);
    }

    #[test]
    fn request_header_validates_execution_timeout_sec() {
        let mut request = valid_request();
        request.execution_timeout_sec = MAX_EXECUTION_TIMEOUT_SEC;
        request.validate_header().unwrap();
        assert_eq!(
            unsafe { request.copy_inputs() }.unwrap().execution_timeout_sec,
            MAX_EXECUTION_TIMEOUT_SEC
        );
        request.execution_timeout_sec = MAX_EXECUTION_TIMEOUT_SEC + 1;
        assert!(matches!(
            request.validate_header(),
            Err(AbiError::InputLimit(_))
        ));
        request.op = OP_CATALOG;
        request.execution_timeout_sec = 10;
        assert!(matches!(
            request.validate_header(),
            Err(AbiError::InputLimit(_))
        ));
    }

    #[test]
    fn statistic_distinguishes_omission_from_invalid_labels() {
        let mut request = valid_request();
        assert!(unsafe { request.copy_inputs() }
            .unwrap()
            .statistic
            .is_none());
        for label in [b"".as_slice(), b" \t", "\u{2003}".as_bytes(), b"\xff"] {
            request.statistic = Bytes {
                ptr: label.as_ptr(),
                len: label.len() as u64,
            };
            assert_eq!(
                unsafe { request.copy_inputs() },
                Err(AbiError::InvalidStatistic)
            );
        }
        request.op = OP_CATALOG;
        request.statistic = Bytes {
            ptr: b"mean".as_ptr(),
            len: 4,
        };
        assert_eq!(request.validate_header(), Err(AbiError::InvalidStatistic));
    }

    #[test]
    fn input_bytes_are_owned_after_copy() {
        let source = *b"abc\0xyz";
        let request = Request {
            source: Bytes {
                ptr: source.as_ptr(),
                len: source.len() as u64,
            },
            ..valid_request()
        };
        let copied = unsafe { request.copy_inputs() }.unwrap();
        assert_eq!(copied.source, b"abc\0xyz");
    }

    #[test]
    fn varchar_offsets_must_be_monotone_and_end_at_data_length() {
        let data = b"abc";
        let good = [0, 1, 3];
        let column = Column {
            kind: COLUMN_VARCHAR,
            flags: 0,
            count: 2,
            validity: ptr::null(),
            data: data.as_ptr(),
            data_bytes: data.len() as u64,
            offsets: good.as_ptr(),
            child: ptr::null(),
        };
        unsafe { column.validate() }.unwrap();

        let bad = [0, 2, 1];
        let column = Column {
            offsets: bad.as_ptr(),
            ..column
        };
        assert_eq!(unsafe { column.validate() }, Err(AbiError::InvalidOffsets));
    }

    #[test]
    fn list_offsets_end_at_child_element_count_and_validate_child() {
        let bytes = b"a";
        let child_offsets = [0, 1];
        let child = Column {
            kind: COLUMN_VARCHAR,
            flags: 0,
            count: 1,
            validity: ptr::null(),
            data: bytes.as_ptr(),
            data_bytes: 1,
            offsets: child_offsets.as_ptr(),
            child: ptr::null(),
        };
        let list_offsets = [0, 1, 1];
        let list = Column {
            kind: COLUMN_VARCHAR_LIST,
            flags: 0,
            count: 2,
            validity: ptr::null(),
            data: ptr::null(),
            data_bytes: 0,
            offsets: list_offsets.as_ptr(),
            child: &child,
        };
        unsafe { list.validate() }.unwrap();
        let bad = [0, 2, 2];
        let list = Column {
            offsets: bad.as_ptr(),
            ..list
        };
        assert_eq!(unsafe { list.validate() }, Err(AbiError::InvalidOffsets));
    }

    #[test]
    fn constant_columns_validate_single_physical_value_and_reject_lists() {
        let text = b"repo";
        let offsets = [0, 4];
        let col = Column {
            kind: COLUMN_VARCHAR,
            flags: COLUMN_FLAG_CONSTANT,
            count: 4096,
            validity: ptr::null(),
            data: text.as_ptr(),
            data_bytes: 4,
            offsets: offsets.as_ptr(),
            child: ptr::null(),
        };
        unsafe { col.validate() }.unwrap();
        assert!(col.is_valid(4095).unwrap());

        let null_validity = [0u8];
        let null_col = Column {
            validity: null_validity.as_ptr(),
            data: ptr::null(),
            data_bytes: 0,
            offsets: [0u64, 0u64].as_ptr(),
            ..col
        };
        unsafe { null_col.validate() }.unwrap();
        assert!(!null_col.is_valid(0).unwrap());
        assert!(!null_col.is_valid(4095).unwrap());

        let bad_flag = Column { flags: 2, ..col };
        assert_eq!(
            unsafe { bad_flag.validate() },
            Err(AbiError::InvalidColumnFlags(2))
        );

        let list_col = Column {
            kind: COLUMN_VARCHAR_LIST,
            flags: COLUMN_FLAG_CONSTANT,
            count: 4,
            validity: ptr::null(),
            data: ptr::null(),
            data_bytes: 0,
            offsets: [0u64, 0u64].as_ptr(),
            child: &col,
        };
        assert_eq!(
            unsafe { list_col.validate() },
            Err(AbiError::InvalidColumnFlags(COLUMN_FLAG_CONSTANT))
        );
    }

    #[test]
    fn request_header_validates_abi_v5_tail_fields() {
        let mut req = valid_request();
        req.projected_var_mask = 1;
        assert_eq!(req.validate_header(), Err(AbiError::InvalidVariables));
        req.flags = FLAG_PROJECTED_VARS;
        req.validate_header().unwrap();
        req.projected_var_mask = 0; // count(*) on single-var
        req.validate_header().unwrap();
        req.projected_var_mask = 2; // out of range for single-var
        assert_eq!(req.validate_header(), Err(AbiError::InvalidVariables));
        req.projected_var_mask = 0;
        req.statistic_count = 1;
        assert_eq!(req.validate_header(), Err(AbiError::NullPointer("statistics")));
        let s = [Bytes { ptr: b"mean".as_ptr(), len: 4 }];
        req.statistics = s.as_ptr();
        req.validate_header().unwrap();
        req.statistic = Bytes { ptr: b"p10".as_ptr(), len: 3 };
        assert_eq!(req.validate_header(), Err(AbiError::InvalidStatistic));
        req.statistic = empty_bytes();
        let dup = [s[0], s[0]];
        req.statistics = dup.as_ptr();
        req.statistic_count = 2;
        assert_eq!(unsafe { req.copy_inputs() }, Err(AbiError::InvalidStatistic));
        let ok = [s[0], Bytes { ptr: b"p90".as_ptr(), len: 3 }];
        req.statistics = ok.as_ptr();
        assert_eq!(
            unsafe { req.copy_inputs() }.unwrap().statistics,
            vec!["mean".to_owned(), "p90".to_owned()]
        );
        req.statistics = ptr::null();
        req.statistic_count = 0;
        req.meta_cache_bytes = MAX_META_CACHE_BYTES + 1;
        assert!(matches!(req.validate_header(), Err(AbiError::InputLimit(_))));
    }

    #[test]
    fn request_header_validates_request_options() {
        let mut req = valid_request();
        req.max_in_flight_requests = 4;
        assert_eq!(req.validate_header(), Err(AbiError::UnexpectedRequestOptions));

        req.flags = FLAG_REQUEST_OPTIONS;
        req.max_in_flight_requests = 4;
        req.request_timeout_sec = 120;
        req.request_max_retries = 0; // explicit 0 disables retries
        let copied = unsafe { req.copy_inputs() }.unwrap();
        assert_eq!(
            copied.request_options,
            Some(CopiedRequestOptions {
                max_in_flight_requests: 4,
                request_timeout_sec: 120,
                request_max_retries: 0,
            })
        );

        req.max_in_flight_requests = 0;
        assert!(matches!(req.validate_header(), Err(AbiError::InputLimit(_))));
        req.max_in_flight_requests = MAX_IN_FLIGHT_REQUESTS_LIMIT + 1;
        assert!(matches!(req.validate_header(), Err(AbiError::InputLimit(_))));
        req.max_in_flight_requests = 8;
        req.request_timeout_sec = 0;
        assert!(matches!(req.validate_header(), Err(AbiError::InputLimit(_))));
        req.request_timeout_sec = MAX_REQUEST_TIMEOUT_SEC + 1;
        assert!(matches!(req.validate_header(), Err(AbiError::InputLimit(_))));
        req.request_timeout_sec = 120;
        req.request_max_retries = MAX_REQUEST_MAX_RETRIES + 1;
        assert!(matches!(req.validate_header(), Err(AbiError::InputLimit(_))));
    }

    #[test]
    fn validity_uses_low_bit_first_and_checks_row_bounds() {
        let validity = [0b0000_0101];
        let column = Column {
            kind: COLUMN_BIGINT,
            flags: 0,
            count: 3,
            validity: validity.as_ptr(),
            data: [0u8; 24].as_ptr(),
            data_bytes: 24,
            offsets: ptr::null(),
            child: ptr::null(),
        };
        assert!(column.is_valid(0).unwrap());
        assert!(!column.is_valid(1).unwrap());
        assert!(column.is_valid(2).unwrap());
        assert_eq!(column.is_valid(3), Err(AbiError::RowOutOfRange));
    }
}
