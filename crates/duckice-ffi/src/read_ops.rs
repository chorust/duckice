//! Production read operations: `read_icechunk` (point, bbox, batch points) and
//! `read_icechunk_regions`, in single-variable long or multi-variable wide mode.
//!
//! All read ops share one `duckice_core::reader::MultiReader` pipeline so the
//! repository is opened once, coordinates are read once, every requested
//! variable is validated before chunk reads begin, and variable columns are
//! delivered zero-copy in 4096-row batches (byte-aligned validity bitmaps).

use std::sync::Arc;

use duckice_core::catalog::{Catalog, CatalogError, CatalogStatus};
use duckice_core::coordinates::{BBox, MatchMode};
use duckice_core::reader::{
    ColumnarResult, GridAxes, MultiReadQuery, MultiReader, MultiSelection, PointMeta, ReadStats,
};
use duckice_core::request::{preflight_points, OutputKind, VariableList};
use duckice_core::runtime::RuntimeError;

use crate::abi::{
    Batch, Column, CopiedRequest, COLUMN_BIGINT, COLUMN_DOUBLE, COLUMN_FLAG_CONSTANT, COLUMN_FLOAT,
    COLUMN_TIMESTAMPTZ, COLUMN_VARCHAR, ERROR_CATALOG, ERROR_INTERNAL, ERROR_REGION_INPUT,
    ERROR_RESOURCE, ERROR_SELECTION, ERROR_SNAPSHOT, ERROR_SOURCE, FLAG_COLLECTION_ID,
    FLAG_EXPLICIT_SNAPSHOT, FLAG_MATCH_NEAREST, FLAG_WIDE_VARIABLES, OP_BBOX, OP_POINT, OP_POINTS,
    OP_REGIONS,
};
use crate::catalog_ops::{encode_varchar_column, resolve_unique_collection};
use crate::execution::{start_with_producer, BatchInput, ScanError, ScanInner};

/// Batch row stride: must stay a multiple of 8 so validity bitmaps stay byte-aligned.
const BATCH_ROWS: usize = 4096;
const _: () = assert!(BATCH_ROWS % 8 == 0);

#[cfg(feature = "test-probes")]
fn report_read_stats(stats: &ReadStats) {
    eprintln!(
        "DUCKICE_TEST_STATS decoded_chunks={} decoded_elements={} peak_buffer_bytes={} dispatched_requests={} fetch_bytes={} fetch_us={} decode_us={} peak_in_flight_requests={} request_timeout_count={} request_retry_count={} max_request_duration_ms={} decode_wait_ms={} network_read_ms={}",
        stats.decoded_chunks,
        stats.decoded_elements,
        stats.peak_buffer_bytes,
        stats.dispatched_requests,
        stats.fetched_bytes,
        stats.fetch_us,
        stats.decode_us,
        stats.peak_in_flight_requests,
        stats.request_timeout_count,
        stats.request_retry_count,
        stats.max_request_duration_ms,
        stats.decode_wait_ms,
        stats.network_read_ms,
    );
}

#[cfg(not(feature = "test-probes"))]
fn report_read_stats(_stats: &ReadStats) {}

fn non_null_varchar_column(values: &[&str]) -> (Vec<u8>, Vec<u64>) {
    let opts: Vec<Option<&str>> = values.iter().copied().map(Some).collect();
    encode_varchar_column(&opts)
}

fn varchar_col(count: u64, flags: u32, data: &(Vec<u8>, Vec<u64>), validity: *const u8) -> Column {
    Column {
        kind: COLUMN_VARCHAR,
        flags,
        count,
        validity,
        data: if data.0.is_empty() {
            std::ptr::null()
        } else {
            data.0.as_ptr()
        },
        data_bytes: data.0.len() as u64,
        offsets: data.1.as_ptr(),
        child: std::ptr::null(),
    }
}

fn fixed_col<T>(kind: u32, count: u64, flags: u32, ptr: *const T, validity: *const u8) -> Column {
    let physical = if flags & COLUMN_FLAG_CONSTANT != 0 {
        1
    } else {
        count
    };
    Column {
        kind,
        flags,
        count,
        validity,
        data: ptr as *const u8,
        data_bytes: physical * std::mem::size_of::<T>() as u64,
        offsets: std::ptr::null(),
        child: std::ptr::null(),
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum OutputLayout {
    SinglePointOrBbox,
    SingleRegions,
    SinglePoints,
    WidePointOrBbox,
    WideRegions,
    WidePoints,
}

impl OutputLayout {
    fn from_request(op: u32, wide: bool) -> Self {
        match (op, wide) {
            (OP_REGIONS, false) => Self::SingleRegions,
            (OP_POINTS, false) => Self::SinglePoints,
            (_, false) => Self::SinglePointOrBbox,
            (OP_REGIONS, true) => Self::WideRegions,
            (OP_POINTS, true) => Self::WidePoints,
            (_, true) => Self::WidePointOrBbox,
        }
    }
}

/// Owns every buffer the output batch points into.
#[allow(dead_code)] // fields stay alive for the lifetime of the borrowed DuckIceBatch
struct Store {
    result: Arc<ColumnarResult>,
    budget_lease: Option<duckice_core::reader::BudgetLease>,
    repo: (Vec<u8>, Vec<u64>),
    snap: (Vec<u8>, Vec<u64>),
    var: (Vec<u8>, Vec<u64>),
    units: (Vec<u8>, Vec<u64>),
    stat: (Vec<u8>, Vec<u64>),
    entity_id: (Vec<u8>, Vec<u64>),
    init: Vec<i64>,
    req_lat: Vec<f64>,
    req_lon: Vec<f64>,
    validity_units: Vec<u8>,
    columns: Vec<Column>,
}

// SAFETY: every pointer in `columns` targets buffers owned by this `Store`
// (or the immutable `Arc<ColumnarResult>` held inside it).
unsafe impl Send for Store {}

fn columnar_batch(
    result: Arc<ColumnarResult>,
    budget_lease: Option<duckice_core::reader::BudgetLease>,
    start: usize,
    end: usize,
    layout: OutputLayout,
) -> BatchInput {
    debug_assert!(start % 8 == 0 && start < end && end <= result.row_count);
    let len = end - start;
    let n = len as u64;
    let byte_start = start / 8;

    let repo = non_null_varchar_column(&[result.repo_uri.as_str()]);
    let snap = non_null_varchar_column(&[result.snapshot_id.as_str()]);
    let init = vec![result.init_micros];

    // SAFETY: `start < end <= result.row_count` ensures all slices are in bounds.
    let lead_ptr = unsafe { result.lead_time_sec.as_ptr().add(start) };
    let valid_ptr = unsafe { result.valid_time_micros.as_ptr().add(start) };
    let lat_ptr = unsafe { result.latitude.as_ptr().add(start) };
    let lon_ptr = unsafe { result.longitude.as_ptr().add(start) };

    let mut var = (Vec::new(), Vec::new());
    let mut units = (Vec::new(), Vec::new());
    let mut stat = (Vec::new(), Vec::new());
    let mut validity_units = Vec::new();
    let mut entity_id = (Vec::new(), Vec::new());
    let mut req_lat = Vec::new();
    let mut req_lon = Vec::new();

    let mut columns = Vec::with_capacity(15 + result.variables.len());
    columns.push(varchar_col(n, COLUMN_FLAG_CONSTANT, &repo, std::ptr::null()));
    columns.push(varchar_col(n, COLUMN_FLAG_CONSTANT, &snap, std::ptr::null()));

    let single = matches!(
        layout,
        OutputLayout::SinglePointOrBbox | OutputLayout::SingleRegions | OutputLayout::SinglePoints
    );
    if single {
        var = non_null_varchar_column(&[result.variables[0].as_str()]);
        let unit_opt = result.units[0].as_deref();
        let units_validity_ptr = match unit_opt {
            Some(u) => {
                units = non_null_varchar_column(&[u]);
                std::ptr::null()
            }
            None => {
                units = (Vec::new(), vec![0u64, 0u64]);
                validity_units = vec![0u8];
                validity_units.as_ptr()
            }
        };
        columns.push(varchar_col(n, COLUMN_FLAG_CONSTANT, &var, std::ptr::null()));
        columns.push(varchar_col(
            n,
            COLUMN_FLAG_CONSTANT,
            &units,
            units_validity_ptr,
        ));
    }

    columns.push(fixed_col(
        COLUMN_TIMESTAMPTZ,
        n,
        COLUMN_FLAG_CONSTANT,
        init.as_ptr(),
        std::ptr::null(),
    ));
    columns.push(fixed_col(COLUMN_BIGINT, n, 0, lead_ptr, std::ptr::null()));
    columns.push(fixed_col(
        COLUMN_TIMESTAMPTZ,
        n,
        0,
        valid_ptr,
        std::ptr::null(),
    ));
    columns.push(fixed_col(COLUMN_DOUBLE, n, 0, lat_ptr, std::ptr::null()));
    columns.push(fixed_col(COLUMN_DOUBLE, n, 0, lon_ptr, std::ptr::null()));

    let build_points = |req_lat: &mut Vec<f64>, req_lon: &mut Vec<f64>| -> (Vec<u8>, Vec<u64>) {
        let mut ids = Vec::with_capacity(len);
        req_lat.reserve(len);
        req_lon.reserve(len);
        for &idx in &result.entity_indices[start..end] {
            let pt = &result.points[idx as usize];
            ids.push(pt.id.as_str());
            req_lat.push(pt.requested_lat);
            req_lon.push(pt.requested_lon);
        }
        non_null_varchar_column(&ids)
    };
    let build_regions = || -> (Vec<u8>, Vec<u64>) {
        let ids: Vec<&str> = result.entity_indices[start..end]
            .iter()
            .map(|&idx| result.region_ids[idx as usize].as_str())
            .collect();
        non_null_varchar_column(&ids)
    };
    let push_var_cols = |columns: &mut Vec<Column>| {
        static UNPROJECTED_VALUE: f32 = 0.0;
        static UNPROJECTED_VALIDITY: u8 = 0;
        for v in 0..result.variables.len() {
            if result.values[v].is_empty() {
                // Unprojected variable: zero-copy CONSTANT NULL placeholder keeps
                // batch.column_count and column indexes invariant for CopyBatchSegment.
                columns.push(fixed_col(
                    COLUMN_FLOAT,
                    n,
                    COLUMN_FLAG_CONSTANT,
                    &UNPROJECTED_VALUE,
                    &UNPROJECTED_VALIDITY,
                ));
                continue;
            }
            // SAFETY: `start` is a multiple of 8 and `end <= result.row_count`.
            let val_ptr = unsafe { result.values[v].as_ptr().add(start) };
            let validity_ptr = unsafe { result.validities[v].as_ptr().add(byte_start) };
            columns.push(fixed_col(COLUMN_FLOAT, n, 0, val_ptr, validity_ptr));
        }
    };

    match layout {
        OutputLayout::SinglePointOrBbox => push_var_cols(&mut columns),
        OutputLayout::SingleRegions => {
            push_var_cols(&mut columns);
            entity_id = build_regions();
            columns.push(varchar_col(n, 0, &entity_id, std::ptr::null()));
        }
        OutputLayout::SinglePoints => {
            push_var_cols(&mut columns);
            entity_id = build_points(&mut req_lat, &mut req_lon);
            columns.push(varchar_col(n, 0, &entity_id, std::ptr::null()));
            columns.push(fixed_col(
                COLUMN_DOUBLE,
                n,
                0,
                req_lat.as_ptr(),
                std::ptr::null(),
            ));
            columns.push(fixed_col(
                COLUMN_DOUBLE,
                n,
                0,
                req_lon.as_ptr(),
                std::ptr::null(),
            ));
        }
        OutputLayout::WidePointOrBbox => push_var_cols(&mut columns),
        OutputLayout::WideRegions => {
            entity_id = build_regions();
            columns.push(varchar_col(n, 0, &entity_id, std::ptr::null()));
            push_var_cols(&mut columns);
        }
        OutputLayout::WidePoints => {
            entity_id = build_points(&mut req_lat, &mut req_lon);
            columns.push(varchar_col(n, 0, &entity_id, std::ptr::null()));
            columns.push(fixed_col(
                COLUMN_DOUBLE,
                n,
                0,
                req_lat.as_ptr(),
                std::ptr::null(),
            ));
            columns.push(fixed_col(
                COLUMN_DOUBLE,
                n,
                0,
                req_lon.as_ptr(),
                std::ptr::null(),
            ));
            push_var_cols(&mut columns);
        }
    }

    if let Some(label) = result.statistic.as_deref() {
        stat = non_null_varchar_column(&[label]);
        columns.push(varchar_col(n, COLUMN_FLAG_CONSTANT, &stat, std::ptr::null()));
    }

    let column_count = columns.len() as u64;
    let store = Box::new(Store {
        result,
        budget_lease,
        repo,
        snap,
        var,
        units,
        stat,
        entity_id,
        init,
        req_lat,
        req_lon,
        validity_units,
        columns,
    });
    let batch = Box::new(Batch {
        rows: n,
        column_count,
        columns: store.columns.as_ptr(),
    });
    // SAFETY: `store` owns every buffer referenced by `columns` until `release_batch`.
    unsafe { BatchInput::new(batch, store) }
}

/// Spatial selection of a read request, decoded before any network access.
enum DecodedSelection {
    Point {
        lat: f64,
        lon: f64,
        mode: MatchMode,
    },
    Bbox(BBox),
    Regions(RegionSelection),
    Points {
        points: Vec<PointMeta>,
        mode: MatchMode,
    },
}

/// Decoded read request parameters validated before any network access.
struct ReadRequestSpec {
    source: String,
    version: duckice_core::session::Version,
    variables: Vec<String>,
    layout: OutputLayout,
    init_us: i64,
    min_sec: i64,
    max_sec: i64,
}

impl ReadRequestSpec {
    fn query<'a>(
        &'a self,
        selection: &'a MultiSelection,
        statistic: Option<&'a str>,
        statistics: &'a [String],
        projected_var_mask: Option<u64>,
        meta_cache: Option<Arc<duckice_core::cache::MetaCache>>,
        meta_cache_bytes: u64,
        tile_cache: Option<duckice_core::tile_cache::TileCache>,
    ) -> MultiReadQuery<'a> {
        MultiReadQuery {
            variables: &self.variables,
            statistic,
            statistics,
            projected_var_mask,
            init_micros: self.init_us,
            min_lead_sec: self.min_sec,
            max_lead_sec: self.max_sec,
            selection,
            meta_cache,
            meta_cache_bytes,
            tile_cache,
        }
    }
}

fn output_kind_for(op: u32) -> OutputKind {
    match op {
        OP_POINTS => OutputKind::Points,
        OP_REGIONS => OutputKind::Regions,
        _ => OutputKind::PointOrBbox,
    }
}

fn request_parts(
    request: &CopiedRequest,
) -> Result<(ReadRequestSpec, DecodedSelection), ScanError> {
    let text = |b: &[u8], name: &str| -> Result<String, ScanError> {
        String::from_utf8(b.to_vec())
            .map_err(|_| ScanError::new(ERROR_SOURCE, format!("{name} is not UTF-8")))
    };
    let source = text(&request.source, "source")?;
    let version = match (
        request.flags & FLAG_EXPLICIT_SNAPSHOT != 0,
        request.snapshot_id.is_empty(),
    ) {
        (true, false) => {
            duckice_core::session::Version::Snapshot(text(&request.snapshot_id, "snapshot_id")?)
        }
        (false, true) => duckice_core::session::Version::Main,
        _ => {
            return Err(ScanError::new(
                ERROR_SNAPSHOT,
                "explicit snapshot requires a nonempty ID and flag",
            ))
        }
    };
    let wide = request.flags & FLAG_WIDE_VARIABLES != 0;
    let variables = if wide {
        let mut owned = Vec::with_capacity(request.variables.len());
        for raw in &request.variables {
            owned.push(
                std::str::from_utf8(raw)
                    .map_err(|_| ScanError::new(ERROR_SELECTION, "variable name is not UTF-8"))?,
            );
        }
        VariableList::parse_wide(
            owned,
            output_kind_for(request.op),
            request.statistic.is_some() || !request.statistics.is_empty(),
        )
        .map_err(|e| ScanError::new(e.ffi_code(), e.to_string()))?
        .into_strings()
    } else {
        // Single-variable reads keep the array-open validation and error class.
        vec![text(&request.variable, "variable")?]
    };
    let mode = if request.flags & FLAG_MATCH_NEAREST != 0 {
        MatchMode::Nearest
    } else {
        MatchMode::Exact
    };
    let selection = match request.op {
        OP_POINT => DecodedSelection::Point {
            lat: request.xy[1],
            lon: request.xy[0],
            mode,
        },
        OP_BBOX => DecodedSelection::Bbox(
            // xy = [west, south, east, north] per the FFI contract.
            BBox::new(request.xy[0], request.xy[1], request.xy[2], request.xy[3])
                .map_err(|e| ScanError::new(ERROR_SELECTION, e.to_string()))?,
        ),
        OP_REGIONS => DecodedSelection::Regions(region_selection(request)?),
        OP_POINTS => DecodedSelection::Points {
            points: points_selection(request)?,
            mode,
        },
        _ => return Err(ScanError::new(ERROR_INTERNAL, "unsupported read operation")),
    };
    let layout = OutputLayout::from_request(request.op, wide);
    Ok((
        ReadRequestSpec {
            source,
            version,
            variables,
            layout,
            init_us: request.init_us,
            min_sec: request.min_sec,
            max_sec: request.max_sec,
        },
        selection,
    ))
}

fn points_selection(request: &CopiedRequest) -> Result<Vec<PointMeta>, ScanError> {
    let mut borrowed = Vec::with_capacity(request.points.len());
    for pt in &request.points {
        let id = std::str::from_utf8(&pt.id)
            .map_err(|_| ScanError::new(ERROR_SELECTION, "point id is not UTF-8"))?;
        borrowed.push((id, pt.latitude, pt.longitude));
    }
    preflight_points(&borrowed).map_err(|e| ScanError::new(e.ffi_code(), e.to_string()))?;
    Ok(borrowed
        .into_iter()
        .map(|(id, requested_lat, requested_lon)| PointMeta {
            id: id.to_owned(),
            requested_lat,
            requested_lon,
        })
        .collect())
}

/// Preflight region budgets on borrowed slices, copy into owned inputs, and
/// validate WKB bounds/pole/antimeridian/GEOS topology before any network I/O.
fn region_selection(request: &CopiedRequest) -> Result<RegionSelection, ScanError> {
    let mut borrowed: Vec<(&str, &[u8])> = Vec::with_capacity(request.regions.len());
    for region in &request.regions {
        let id = std::str::from_utf8(&region.id)
            .map_err(|_| ScanError::new(ERROR_REGION_INPUT, "region id is not UTF-8"))?;
        borrowed.push((id, region.wkb.as_slice()));
    }
    duckice_core::request::preflight_regions(&borrowed)
        .map_err(|error| ScanError::new(error.ffi_code(), error.to_string()))?;
    let mut regions: Vec<duckice_core::request::RegionInput> = Vec::with_capacity(borrowed.len());
    let mut ids: Vec<String> = Vec::with_capacity(borrowed.len());
    for (id, wkb) in borrowed {
        ids.push(id.to_owned());
        regions.push(duckice_core::request::RegionInput {
            id: id.to_owned(),
            wkb: wkb.to_vec(),
        });
    }
    // Validate every region's WKB rules (lon/lat bounds, pole contact,
    // antimeridian span/step) and GEOS topology once before any network request.
    let envelopes = duckice_core::geometry::validate_regions_preflight(&regions)
        .map_err(|e| ScanError::new(e.code(), e.to_string()))?
        .into_iter()
        .map(
            |(min_lon, min_lat, max_lon, max_lat)| duckice_core::membership::Envelope {
                min_lon,
                min_lat,
                max_lon,
                max_lat,
            },
        )
        .collect();
    Ok(RegionSelection {
        regions,
        ids,
        envelopes,
    })
}

struct RegionSelection {
    regions: Vec<duckice_core::request::RegionInput>,
    ids: Vec<String>,
    envelopes: Vec<duckice_core::membership::Envelope>,
}

async fn submit_window(
    producer: &crate::execution::ScanProducer,
    result: ColumnarResult,
    budget_lease: Option<duckice_core::reader::BudgetLease>,
    layout: OutputLayout,
) -> Result<(), ScanError> {
    let total = result.row_count;
    let result = Arc::new(result);
    let mut start = 0;
    while start < total {
        let end = (start + BATCH_ROWS).min(total);
        let shared = Arc::clone(&result);
        let lease = budget_lease.clone();
        producer
            .submit_batch_with(|| columnar_batch(shared, lease, start, end, layout))
            .await?;
        start = end;
    }
    Ok(())
}

impl From<duckice_core::reader::ReaderError> for ScanError {
    fn from(error: duckice_core::reader::ReaderError) -> Self {
        ScanError::new(error.code(), error.to_string())
    }
}

// Prepare region membership against the same axes used to plan the read.
async fn select_regions(
    axes: &GridAxes,
    region: RegionSelection,
    wrapped_lon: bool,
    execution: &duckice_core::transport::ExecutionContext,
    runtime_execution: &duckice_core::runtime::Execution,
) -> Result<MultiSelection, ScanError> {
    let lat_values: Vec<f64> = axes.latitude.iter().map(|(_, v)| *v).collect();
    let lon_values: Vec<f64> = axes.longitude.iter().map(|(_, v)| *v).collect();
    let exec = execution.clone();
    let rt_exec = runtime_execution.clone();
    let membership = tokio::task::spawn_blocking(move || {
        duckice_core::membership::build_membership_for_regions(
            &lat_values,
            &lon_values,
            wrapped_lon,
            &region.regions,
            &region.envelopes,
            || exec.is_cancelled() || rt_exec.check_active().is_err(),
        )
    })
    .await
    .map_err(|e| ScanError::new(ERROR_INTERNAL, format!("region membership task failed: {e}")))?
    .map_err(|e| ScanError::new(e.code(), e.to_string()))?;
    let Some(membership) = membership else {
        if execution.is_cancelled() {
            return Err(ScanError::new(
                crate::abi::ERROR_CANCELLED,
                "scan cancelled",
            ));
        }
        runtime_execution
            .check_active()
            .map_err(|e| ScanError::new(ERROR_RESOURCE, e.to_string()))?;
        return Err(ScanError::new(
            crate::abi::ERROR_CANCELLED,
            "scan cancelled",
        ));
    };
    Ok(MultiSelection::Regions {
        membership,
        region_ids: region.ids,
    })
}

/// Dispatch a read op. Returns `None` when `op` is not a read op.
pub(crate) fn start_read(
    request: &CopiedRequest,
    scan: &Arc<ScanInner>,
) -> Option<Result<(), RuntimeError>> {
    if !matches!(request.op, OP_POINT | OP_BBOX | OP_REGIONS | OP_POINTS) {
        return None;
    }
    let (spec, selection) = match request_parts(request) {
        Ok(parts) => parts,
        Err(error) => {
            return Some(start_with_producer(
                scan,
                move |_| async move { Err(error) },
            ))
        }
    };
    let catalog_url = if request.flags & FLAG_COLLECTION_ID != 0 {
        std::str::from_utf8(&request.catalog_url)
            .map(Some)
            .map_err(|_| ScanError::new(ERROR_SOURCE, "catalog_url is not UTF-8"))
    } else if request.catalog_url.is_empty() {
        Ok(None)
    } else {
        Err(ScanError::new(
            ERROR_SOURCE,
            "catalog_url requires the collection source flag",
        ))
    };
    let parsed_source = catalog_url.and_then(|catalog_url| {
        duckice_core::request::Source::from_sql_inputs(&spec.source, catalog_url)
            .map_err(|error| ScanError::new(error.ffi_code(), error.to_string()))
    });
    let (repo_url, collection) = match parsed_source {
        Ok(duckice_core::request::Source::DirectRepo { repo_url }) => (repo_url.to_string(), None),
        Ok(duckice_core::request::Source::Collection {
            collection_id,
            catalog_url,
        }) => (
            String::new(),
            Some((collection_id, catalog_url.to_string())),
        ),
        Err(error) => {
            return Some(start_with_producer(
                scan,
                move |_| async move { Err(error) },
            ))
        }
    };
    Some(start_with_producer(scan, move |producer| async move {
        let runtime_execution = producer.execution();
        let execution = producer.start_transport()?;
        let source = match collection {
            Some((collection_id, catalog_url)) => {
                let entries = Catalog::discover(&catalog_url, &execution).await.map_err(
                    |error: CatalogError| ScanError::new(error.code(), format!("catalog: {error}")),
                )?;
                let entry = resolve_unique_collection(&collection_id, &entries)?;
                match (&entry.repo_uri, entry.status) {
                    (Some(repo), CatalogStatus::Candidate) => repo.clone(),
                    (None, CatalogStatus::Unsupported) => {
                        return Err(ScanError::new(
                            ERROR_CATALOG,
                            format!(
                                "catalog error: collection {collection_id:?} has no usable Icechunk asset: {}",
                                entry.reason.clone().unwrap_or_default()
                            ),
                        ));
                    }
                    _ => {
                        return Err(ScanError::new(
                            ERROR_CATALOG,
                            format!(
                                "catalog error: collection {collection_id:?} is ambiguous: {}",
                                entry.reason.clone().unwrap_or_default()
                            ),
                        ));
                    }
                }
            }
            None => repo_url,
        };
        let statistic = producer.request().statistic.as_deref();
        let statistics = &producer.request().statistics;
        let projected_var_mask = producer.request().projected_var_mask;
        let meta_cache = Arc::clone(&producer.inner.meta_cache);
        let meta_cache_bytes = producer.request().meta_cache_bytes;
        let cache_dir_str = std::str::from_utf8(&producer.request().cache_dir)
            .map_err(|_| ScanError::new(ERROR_RESOURCE, "duckice_cache_dir must be valid UTF-8"))?;
        let tile_cache = duckice_core::tile_cache::TileCache::new(
            std::path::PathBuf::from(cache_dir_str),
            producer.request().cache_max_bytes,
            Arc::clone(&meta_cache.tile_counters),
        )
        .map_err(|msg| ScanError::new(ERROR_RESOURCE, msg))?;
        let stat_axis_hint = statistic.or_else(|| statistics.first().map(String::as_str));
        let repo = duckice_core::session::OpenRepository::open_with_cache(
            &source,
            &spec.version,
            &execution,
            Some(&meta_cache),
            meta_cache_bytes,
        )
        .await
        .map_err(|error| ScanError::new(error.code(), error.to_string()))?;
        let store = repo.store();
        let (selection, axes) = match selection {
            DecodedSelection::Regions(region) => {
                let axes = MultiReader::read_axes_cached(
                    repo.repo_uri(),
                    &repo.snapshot_id().to_string(),
                    &store,
                    stat_axis_hint,
                    Some(&meta_cache),
                    meta_cache_bytes,
                )
                .await?;
                let selection = select_regions(
                    &axes,
                    region,
                    stat_axis_hint.is_some(),
                    &execution,
                    &runtime_execution,
                )
                .await?;
                (selection, Some(axes))
            }
            DecodedSelection::Point { lat, lon, mode } => (MultiSelection::Point { lat, lon, mode }, None),
            DecodedSelection::Bbox(bbox) => (MultiSelection::Bbox(bbox), None),
            DecodedSelection::Points { points, mode } => (MultiSelection::Points { points, mode }, None),
        };
        let reader = {
            let query = spec.query(
                &selection,
                statistic,
                statistics,
                projected_var_mask,
                Some(meta_cache),
                meta_cache_bytes,
                tile_cache,
            );
            match &axes {
                Some(axes) => MultiReader::plan_with_axes_streaming(&repo, store, &query, axes).await?,
                None => MultiReader::plan_streaming(&repo, store, &query).await?,
            }
        };
        drop(selection);
        drop(axes);
        let cancel_token = execution.cancellation_token();
        let mut stats = reader
            .read_windows(&runtime_execution, Some(&cancel_token), |window, lease| {
                submit_window(&producer, window, lease, spec.layout)
            })
            .await?;
        stats.dispatched_requests = execution.last_dispatch_sequence();
        stats.apply_transport_stats(execution.stats_snapshot());
        report_read_stats(&stats);
        producer.finish();
        Ok(())
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn assert_layout<'a>(input: &'a BatchInput, rows: u64, kinds: &[u32]) -> &'a [Column] {
        let batch = input.record();
        assert_eq!(batch.rows, rows);
        assert_eq!(batch.column_count, kinds.len() as u64);
        // SAFETY: The batch and its column buffers are owned by input.
        let columns = unsafe {
            batch.validate().unwrap();
            std::slice::from_raw_parts(batch.columns, kinds.len())
        };
        assert_eq!(
            columns.iter().map(|column| column.kind).collect::<Vec<_>>(),
            kinds
        );
        columns
    }

    #[test]
    fn columnar_batch_builds_all_six_layouts_with_aligned_validity() {
        let mut val_a = vec![f32::NAN; 10];
        val_a[1] = 11.0;
        val_a[8] = 18.0;
        let mut val_b = vec![f32::NAN; 10];
        val_b[0] = 20.0;
        val_b[9] = 29.0;
        let validity_a = vec![0b0000_0010, 0b0000_0001];
        let validity_b = vec![0b0000_0001, 0b0000_0010];
        let result = Arc::new(ColumnarResult {
            repo_uri: "https://example.com/repo".into(),
            snapshot_id: "SNAP".into(),
            variables: vec!["t2m".into(), "u10".into()],
            units: vec![Some("C".into()), Some("m/s".into())],
            init_micros: 0,
            row_count: 10,
            lead_time_sec: (0..10).collect(),
            valid_time_micros: (0..10).collect(),
            latitude: vec![0.0; 10],
            longitude: vec![0.0; 10],
            region_ids: vec!["r0".into()],
            points: vec![PointMeta {
                id: "p0".into(),
                requested_lat: 0.1,
                requested_lon: 0.2,
            }],
            entity_indices: vec![0; 10],
            values: vec![val_a, val_b],
            validities: vec![validity_a, validity_b],
            statistic: None,
        });
        let single_result = Arc::new(ColumnarResult {
            repo_uri: "https://example.com/repo".into(),
            snapshot_id: "SNAP".into(),
            variables: vec!["t2m".into()],
            units: vec![Some("C".into())],
            init_micros: 0,
            row_count: 10,
            lead_time_sec: (0..10).collect(),
            valid_time_micros: (0..10).collect(),
            latitude: vec![0.0; 10],
            longitude: vec![0.0; 10],
            region_ids: vec!["r0".into()],
            points: vec![PointMeta {
                id: "p0".into(),
                requested_lat: 0.1,
                requested_lon: 0.2,
            }],
            entity_indices: vec![0; 10],
            values: vec![vec![10.0; 10]],
            validities: vec![vec![0xFFu8; 2]],
            statistic: None,
        });
        let single_base = [
            COLUMN_VARCHAR,
            COLUMN_VARCHAR,
            COLUMN_VARCHAR,
            COLUMN_VARCHAR,
            COLUMN_TIMESTAMPTZ,
            COLUMN_BIGINT,
            COLUMN_TIMESTAMPTZ,
            COLUMN_DOUBLE,
            COLUMN_DOUBLE,
            COLUMN_FLOAT,
        ];
        let wide_base = [
            COLUMN_VARCHAR,
            COLUMN_VARCHAR,
            COLUMN_TIMESTAMPTZ,
            COLUMN_BIGINT,
            COLUMN_TIMESTAMPTZ,
            COLUMN_DOUBLE,
            COLUMN_DOUBLE,
        ];
        let region = [COLUMN_VARCHAR];
        let point = [COLUMN_VARCHAR, COLUMN_DOUBLE, COLUMN_DOUBLE];
        for (op, entity_columns) in [
            (OP_POINT, &[][..]),
            (OP_REGIONS, &region[..]),
            (OP_POINTS, &point[..]),
        ] {
            let layout = OutputLayout::from_request(op, false);
            let single = columnar_batch(Arc::clone(&single_result), None, 0, 10, layout);
            let single_cols = assert_layout(&single, 10, &[&single_base[..], entity_columns].concat());
            for idx in [0usize, 1, 2, 3, 4] {
                assert_eq!(single_cols[idx].flags, COLUMN_FLAG_CONSTANT);
            }
            assert_eq!(single_cols[0].data_bytes, single_result.repo_uri.len() as u64);
            assert_eq!(single_cols[4].data_bytes, std::mem::size_of::<i64>() as u64);
            assert_eq!(single_cols[5].flags, 0);

            let layout = OutputLayout::from_request(op, true);
            let wide = columnar_batch(Arc::clone(&result), None, 8, 10, layout);
            let columns = assert_layout(
                &wide,
                2,
                &[
                    &wide_base[..],
                    entity_columns,
                    &[COLUMN_FLOAT, COLUMN_FLOAT],
                ]
                .concat(),
            );
            for idx in [0usize, 1, 2] {
                assert_eq!(columns[idx].flags, COLUMN_FLAG_CONSTANT);
            }
            assert_eq!(columns[3].flags, 0);
            let a = &columns[wide_base.len() + entity_columns.len()];
            let b = &columns[wide_base.len() + entity_columns.len() + 1];
            assert!(a.is_valid(0).unwrap());
            assert!(!a.is_valid(1).unwrap());
            assert!(!b.is_valid(0).unwrap());
            assert!(b.is_valid(1).unwrap());
            // SAFETY: Both validated FLOAT columns have two aligned f32 values.
            assert_eq!(unsafe { *a.data.cast::<f32>() }, 18.0);
            assert_eq!(unsafe { *b.data.cast::<f32>().add(1) }, 29.0);
        }
    }
}
