//! Production read operations (T025): `read_icechunk` point/bbox scans.
//!
//! Translates a copied ABI request into a `duckice_core::reader` read and
//! delivers the ten fixed output columns as one batch per planned chunk.

use std::sync::Arc;

use duckice_core::catalog::{Catalog, CatalogError, CatalogStatus};
use duckice_core::coordinates::BBox;
use duckice_core::reader::{read, ReadQuery, Selection};
use duckice_core::runtime::RuntimeError;

use crate::abi::{
    Batch, Column, CopiedRequest, COLUMN_BIGINT, COLUMN_DOUBLE, COLUMN_FLOAT, COLUMN_TIMESTAMPTZ,
    COLUMN_VARCHAR, ERROR_CATALOG, ERROR_INTERNAL, ERROR_REGION_INPUT, ERROR_RESOURCE,
    ERROR_SELECTION, ERROR_SNAPSHOT, ERROR_SOURCE, FLAG_COLLECTION_ID, FLAG_EXPLICIT_SNAPSHOT,
    OP_BBOX, OP_POINT, OP_REGIONS,
};
use crate::catalog_ops::{encode_varchar_column, resolve_unique_collection};
use crate::execution::{start_with_producer, BatchInput, ScanError, ScanInner};

#[cfg(feature = "test-probes")]
fn report_read_stats(stats: &duckice_core::reader::ReadStats) {
    eprintln!(
        "DUCKICE_TEST_STATS decoded_chunks={} decoded_elements={} peak_buffer_bytes={} dispatched_requests={}",
        stats.decoded_chunks, stats.decoded_elements, stats.peak_buffer_bytes, stats.dispatched_requests
    );
}

#[cfg(not(feature = "test-probes"))]
fn report_read_stats(_stats: &duckice_core::reader::ReadStats) {}

fn non_null_varchar_column(values: &[&str]) -> (Vec<u8>, Vec<u64>) {
    let opts: Vec<Option<&str>> = values.iter().copied().map(Some).collect();
    encode_varchar_column(&opts)
}

/// Owns every buffer the output batch points into.
#[allow(dead_code)] // every field is owned for the lifetime of its batch; the Column records only borrow
struct Store {
    region: (Vec<u8>, Vec<u64>),
    repo: (Vec<u8>, Vec<u64>),
    snap: (Vec<u8>, Vec<u64>),
    var: (Vec<u8>, Vec<u64>),
    units: (Vec<u8>, Vec<u64>),
    init: Vec<i64>,
    lead: Vec<i64>,
    valid: Vec<i64>,
    lat: Vec<f64>,
    lon: Vec<f64>,
    value: Vec<f32>,
    columns: Vec<Column>,
    validity_units: Vec<u8>,
    validity_value: Vec<u8>,
}

/// Build the output batch; `with_region_id` appends the `region_id` VARCHAR column.
fn output_batch_with_regions(
    rows: &[duckice_core::reader::OutputRow],
    repo: &str,
    snapshot: &str,
    variable: &str,
    units: Option<&str>,
    init_us: i64,
    with_region_id: bool,
) -> BatchInput {
    let n = rows.len() as u64;
    let (repo_d, repo_o) = non_null_varchar_column(&vec![repo; n as usize]);
    let (snap_d, snap_o) = non_null_varchar_column(&vec![snapshot; n as usize]);
    let (var_d, var_o) = non_null_varchar_column(&vec![variable; n as usize]);
    let (units_d, units_o) = match units {
        Some(u) => non_null_varchar_column(&vec![u; n as usize]),
        None => (Vec::new(), vec![0u64; n as usize + 1]),
    };
    let lead: Vec<i64> = rows.iter().map(|r| r.lead_time_sec).collect();
    let valid: Vec<i64> = rows.iter().map(|r| r.valid_time_micros).collect();
    let lat: Vec<f64> = rows.iter().map(|r| r.latitude).collect();
    let lon: Vec<f64> = rows.iter().map(|r| r.longitude).collect();
    let value: Vec<f32> = rows.iter().map(|r| r.value.unwrap_or(f32::NAN)).collect();
    let init: Vec<i64> = vec![init_us; n as usize];

    // validity bitmaps (1 = valid), ceil(n/8) bytes
    let words = (n as usize).div_ceil(8);
    let mut validity_units = vec![0xFFu8; words];
    let mut validity_value = vec![0xFFu8; words];
    if units.is_none() {
        validity_units.iter_mut().for_each(|b| *b = 0);
    }
    for (i, r) in rows.iter().enumerate() {
        if r.value.is_none() {
            validity_value[i / 8] &= !(1 << (i % 8));
        }
    }
    // region_id VARCHAR: appended only for read_icechunk_regions.
    let region_strs: Vec<&str> = rows
        .iter()
        .map(|r| r.region_id.as_deref().unwrap_or(""))
        .collect();
    let (region_d, region_o) = non_null_varchar_column(&region_strs);
    let columns = vec![
        Column {
            kind: COLUMN_VARCHAR,
            reserved: 0,
            count: n,
            validity: std::ptr::null(),
            data: repo_d.as_ptr(),
            data_bytes: repo_d.len() as u64,
            offsets: repo_o.as_ptr(),
            child: std::ptr::null(),
        },
        Column {
            kind: COLUMN_VARCHAR,
            reserved: 0,
            count: n,
            validity: std::ptr::null(),
            data: snap_d.as_ptr(),
            data_bytes: snap_d.len() as u64,
            offsets: snap_o.as_ptr(),
            child: std::ptr::null(),
        },
        Column {
            kind: COLUMN_VARCHAR,
            reserved: 0,
            count: n,
            validity: std::ptr::null(),
            data: var_d.as_ptr(),
            data_bytes: var_d.len() as u64,
            offsets: var_o.as_ptr(),
            child: std::ptr::null(),
        },
        Column {
            kind: COLUMN_VARCHAR,
            reserved: 0,
            count: n,
            validity: validity_units.as_ptr(),
            data: units_d.as_ptr(),
            data_bytes: units_d.len() as u64,
            offsets: units_o.as_ptr(),
            child: std::ptr::null(),
        },
        Column {
            kind: COLUMN_TIMESTAMPTZ,
            reserved: 0,
            count: n,
            validity: std::ptr::null(),
            data: init.as_ptr() as *const u8,
            data_bytes: n * 8,
            offsets: std::ptr::null(),
            child: std::ptr::null(),
        },
        Column {
            kind: COLUMN_BIGINT,
            reserved: 0,
            count: n,
            validity: std::ptr::null(),
            data: lead.as_ptr() as *const u8,
            data_bytes: n * 8,
            offsets: std::ptr::null(),
            child: std::ptr::null(),
        },
        Column {
            kind: COLUMN_TIMESTAMPTZ,
            reserved: 0,
            count: n,
            validity: std::ptr::null(),
            data: valid.as_ptr() as *const u8,
            data_bytes: n * 8,
            offsets: std::ptr::null(),
            child: std::ptr::null(),
        },
        Column {
            kind: COLUMN_DOUBLE,
            reserved: 0,
            count: n,
            validity: std::ptr::null(),
            data: lat.as_ptr() as *const u8,
            data_bytes: n * 8,
            offsets: std::ptr::null(),
            child: std::ptr::null(),
        },
        Column {
            kind: COLUMN_DOUBLE,
            reserved: 0,
            count: n,
            validity: std::ptr::null(),
            data: lon.as_ptr() as *const u8,
            data_bytes: n * 8,
            offsets: std::ptr::null(),
            child: std::ptr::null(),
        },
        Column {
            kind: COLUMN_FLOAT,
            reserved: 0,
            count: n,
            validity: validity_value.as_ptr(),
            data: value.as_ptr() as *const u8,
            data_bytes: n * 4,
            offsets: std::ptr::null(),
            child: std::ptr::null(),
        },
    ];
    let mut columns = columns;
    if with_region_id {
        columns.push(Column {
            kind: COLUMN_VARCHAR,
            reserved: 0,
            count: n,
            validity: std::ptr::null(),
            data: region_d.as_ptr(),
            data_bytes: region_d.len() as u64,
            offsets: region_o.as_ptr(),
            child: std::ptr::null(),
        });
    }
    let store = Box::new(Store {
        region: (region_d, region_o),
        repo: (repo_d, repo_o),
        snap: (snap_d, snap_o),
        var: (var_d, var_o),
        units: (units_d, units_o),
        init,
        lead,
        valid,
        lat,
        lon,
        value,
        columns,
        validity_units,
        validity_value,
    });
    let column_count = if with_region_id { 11 } else { 10 };
    let batch = Box::new(Batch {
        rows: n,
        column_count,
        columns: store.columns.as_ptr(),
    });
    // SAFETY: the store owns every buffer the columns point into; it lives in the scan until release.
    unsafe { BatchInput::new(batch, store) }
}

// SAFETY: all pointers inside the Column records target buffers owned by the same Store.
unsafe impl Send for Store {}

/// Spatial selection of a read request, decoded before any network access.
pub(crate) enum DecodedSelection {
    Point { lat: f64, lon: f64 },
    Bbox(BBox),
    Regions(RegionSelection),
}

/// Decoded read request parameters validated before any network access.
struct ReadRequestSpec {
    source: String,
    version: duckice_core::session::Version,
    variable: String,
    init_us: i64,
    min_sec: i64,
    max_sec: i64,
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
    let variable = text(&request.variable, "variable")?;
    let selection = match request.op {
        OP_POINT => DecodedSelection::Point {
            lat: request.xy[1],
            lon: request.xy[0],
        },
        OP_BBOX => DecodedSelection::Bbox(
            // xy = [west, south, east, north] per the FFI contract.
            BBox::new(request.xy[0], request.xy[1], request.xy[2], request.xy[3])
                .map_err(|e| ScanError::new(ERROR_SELECTION, e.to_string()))?,
        ),
        OP_REGIONS => DecodedSelection::Regions(region_selection(request)?),
        _ => return Err(ScanError::new(ERROR_INTERNAL, "unsupported read operation")),
    };
    Ok((
        ReadRequestSpec {
            source,
            version,
            variable,
            init_us: request.init_us,
            min_sec: request.min_sec,
            max_sec: request.max_sec,
        },
        selection,
    ))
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
    // antimeridian span/step) and GEOS topology before any network request.
    let _validated = duckice_core::geometry::prepare_regions(&regions)
        .map_err(|e| ScanError::new(e.code(), e.to_string()))?;
    Ok(RegionSelection { regions, ids })
}

/// Everything needed to build the membership table once the axes are known.
pub(crate) struct RegionSelection {
    regions: Vec<duckice_core::request::RegionInput>,
    ids: Vec<String>,
}

/// Read with regions: coordinates first, membership on this thread, then plan
/// and decode. Empty regions still run `plan_with_axes` so variable, layout,
/// and time-selection errors are never masked (zero variable chunks are read).
async fn read_regions(
    source: &str,
    version: &duckice_core::session::Version,
    execution: &duckice_core::transport::ExecutionContext,
    runtime_execution: &duckice_core::runtime::Execution,
    spec: &ReadRequestSpec,
    region: RegionSelection,
) -> Result<
    (
        Vec<duckice_core::reader::OutputRow>,
        String,
        String,
        Option<String>,
        duckice_core::reader::ReadStats,
    ),
    ScanError,
> {
    use duckice_core::session::OpenRepository;
    let repo = OpenRepository::open(source, version, execution)
        .await
        .map_err(|e| ScanError::new(e.code(), e.to_string()))?;
    let store = repo.store();
    let axes = duckice_core::reader::Reader::read_axes(&store)
        .await
        .map_err(|e| ScanError::new(e.code(), e.to_string()))?;
    let membership = {
        let prepared = duckice_core::geometry::prepare_regions(&region.regions)
            .map_err(|e| ScanError::new(e.code(), e.to_string()))?;
        let envelopes: Vec<duckice_core::membership::Envelope> =
            duckice_core::geometry::envelopes(&prepared)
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
        let points = axes
            .latitude
            .iter()
            .flat_map(|(lat_index, lat_value)| {
                axes.longitude.iter().map(move |(lon_index, lon_value)| {
                    (*lat_index, *lon_index, *lat_value, *lon_value)
                })
            })
            .take_while(|_| !execution.is_cancelled() && runtime_execution.check_active().is_ok());
        let membership = duckice_core::membership::build_membership(points, &prepared, &envelopes)
            .map_err(|e| ScanError::new(e.code(), e.to_string()))?;
        if execution.is_cancelled() {
            return Err(ScanError::new(
                crate::abi::ERROR_CANCELLED,
                "scan cancelled",
            ));
        }
        runtime_execution
            .check_active()
            .map_err(|e| ScanError::new(ERROR_RESOURCE, e.to_string()))?;
        membership
    };
    let selection = Selection::Regions {
        membership,
        region_ids: region.ids,
    };
    let query = ReadQuery {
        variable: &spec.variable,
        init_micros: spec.init_us,
        min_lead_sec: spec.min_sec,
        max_lead_sec: spec.max_sec,
        selection: &selection,
    };
    let reader = duckice_core::reader::Reader::plan_with_axes(&repo, store, &query, &axes)
        .await
        .map_err(|e| ScanError::new(e.code(), e.to_string()))?;
    let (rows, mut stats) = reader
        .read_all(runtime_execution)
        .await
        .map_err(|e| ScanError::new(e.code(), e.to_string()))?;
    stats.dispatched_requests = execution.last_dispatch_sequence();
    Ok((
        rows,
        reader.repo_uri().to_owned(),
        reader.snapshot_id().to_owned(),
        reader.units().map(str::to_owned),
        stats,
    ))
}

/// Dispatch a read op. Returns `None` when `op` is not a read op.
pub(crate) fn start_read(
    request: &CopiedRequest,
    scan: &Arc<ScanInner>,
) -> Option<Result<(), RuntimeError>> {
    if !matches!(request.op, OP_POINT | OP_BBOX | OP_REGIONS) {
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
    // T043: a collection id needs its explicit catalog; the catalog is only
    // consulted to pick the repository (zero repository requests before the
    // unique candidate is known). A direct repository URL skips the catalog.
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
        // Resolve a collection id through its catalog before any repository request.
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
        let (rows, repo, snap, units, with_regions) = match selection {
            DecodedSelection::Regions(region) => {
                let (rows, repo, snap, units, stats) = read_regions(
                    &source,
                    &spec.version,
                    &execution,
                    &runtime_execution,
                    &spec,
                    region,
                )
                .await?;
                report_read_stats(&stats);
                (rows, repo, snap, units, true)
            }
            selection => {
                let sel = match selection {
                    DecodedSelection::Point { lat, lon } => Selection::Point { lat, lon },
                    DecodedSelection::Bbox(bbox) => Selection::Bbox(bbox),
                    DecodedSelection::Regions(_) => unreachable!(),
                };
                let query = ReadQuery {
                    variable: &spec.variable,
                    init_micros: spec.init_us,
                    min_lead_sec: spec.min_sec,
                    max_lead_sec: spec.max_sec,
                    selection: &sel,
                };
                let (rows, stats, repo, snap, units) = read(
                    &source,
                    &spec.version,
                    &execution,
                    &runtime_execution,
                    &query,
                )
                .await
                .map_err(|e| ScanError::new(e.code(), e.to_string()))?;
                report_read_stats(&stats);
                (rows, repo, snap, units, false)
            }
        };
        for rows in rows.chunks(4096) {
            producer
                .submit_batch_with(|| {
                    output_batch_with_regions(
                        rows,
                        &repo,
                        &snap,
                        &spec.variable,
                        units.as_deref(),
                        spec.init_us,
                        with_regions,
                    )
                })
                .await?;
        }
        producer.finish();
        Ok(())
    }))
}
