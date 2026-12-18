//! Test-only probes for the M0 acceptance (T012).
//!
//! Compiled only with the `test-probes` feature. Release builds reject the
//! probe op codes in `abi::Request::validate_header`, so nothing here can be
//! reached from a packaged extension.

use std::fs::OpenOptions;
use std::io::Write;
use std::ptr;
use std::sync::{Arc, Mutex};

use duckice_core::transport::new_https_storage;

use crate::abi::{
    Batch, Column, CopiedRequest, ERROR_REGION_INPUT, ERROR_SOURCE, ERROR_TRANSPORT, OP_CATALOG,
    OP_TEST_GEOS, OP_TEST_HTTPS,
};
use crate::execution::{start_with_producer, BatchInput, ScanError, ScanInner};
use duckice_core::runtime::RuntimeError;
use icechunk::storage::Storage as _;

fn varchar_batch(rows: Vec<Vec<u8>>) -> BatchInput {
    let count = rows.len();
    let mut data = Vec::new();
    let mut offsets = Vec::with_capacity(count + 1);
    offsets.push(0u64);
    for row in &rows {
        data.extend_from_slice(row);
        offsets.push(data.len() as u64);
    }
    let data_bytes = data.len() as u64;
    let data_ptr = data.as_ptr();
    let offsets_ptr = offsets.as_ptr();
    let column = Box::new(Column {
        kind: crate::abi::COLUMN_VARCHAR,
        reserved: 0,
        count: count as u64,
        validity: ptr::null(),
        data: data_ptr,
        data_bytes,
        offsets: offsets_ptr,
        child: ptr::null(),
    });
    let columns = vec![*column].into_boxed_slice();
    let batch = Box::new(Batch {
        rows: count as u64,
        column_count: 1,
        columns: columns.as_ptr(),
    });
    // SAFETY: the storage owns the data and offset buffers, the Column record
    // and the column array that the batch points into. The raw pointers inside
    // the Column records only ever target this same allocation, which is moved
    // as one unit, so the records are safe to send to the runtime thread.
    let storage: Box<dyn std::any::Any + Send> = Box::new(ProbeBatchStorage {
        _data: data,
        _offsets: offsets,
        _column: column,
        _columns: columns,
    });
    unsafe { BatchInput::new(batch, storage) }
}

static ACTIVITY_LOG_LOCK: Mutex<()> = Mutex::new(());

/// Record catalog scan lifecycle gauges to the path selected by an offline test.
pub(crate) fn record_catalog_activity(event: &str, scan: &ScanInner) {
    if scan.request.op != OP_CATALOG {
        return;
    }
    record_activity_counts(
        event,
        scan.request.op,
        scan as *const ScanInner as usize,
        scan.database.activity_counts(),
        scan.transport.active_requests(),
        Some(scan.transport_admission()),
    );
}

pub(crate) fn record_activity_counts(
    event: &str,
    op: u32,
    scan_id: usize,
    counts: (usize, usize, usize),
    requests: usize,
    admission: Option<(bool, u64)>,
) {
    let Ok(path) = std::env::var("DUCKICE_ACTIVITY_LOG") else {
        return;
    };
    let Ok(_guard) = ACTIVITY_LOG_LOCK.lock() else {
        return;
    };
    let Ok(mut file) = OpenOptions::new().create(true).append(true).open(path) else {
        return;
    };
    static CLOCK_ORIGIN: std::sync::OnceLock<std::time::Instant> = std::sync::OnceLock::new();
    let elapsed_ms = CLOCK_ORIGIN
        .get_or_init(std::time::Instant::now)
        .elapsed()
        .as_millis();
    let (admission_closed, dispatch_sequence) = admission.unwrap_or_default();
    let _ = writeln!(
        file,
        "event={event} op={op} scan={scan_id:x} executions={} tasks={} decode_permits={} requests={requests} admission_closed={admission_closed} dispatch_sequence={dispatch_sequence} elapsed_ms={elapsed_ms}",
        counts.0, counts.1, counts.2
    );
}

struct ProbeBatchStorage {
    _data: Vec<u8>,
    _offsets: Vec<u64>,
    _column: Box<Column>,
    _columns: Box<[Column]>,
}

// SAFETY: see `varchar_batch`; all pointers target buffers owned by this struct.
unsafe impl Send for ProbeBatchStorage {}

/// `duckice_test_https(url)`: GET `url` through the real instrumented
/// `object_store::HttpStore` path and return the response's random marker.
pub(crate) async fn run_https_probe(
    request: CopiedRequest,
    database: Arc<ScanInner>,
) -> Result<(), ScanError> {
    let request = &request;
    let url = String::from_utf8(request.source.clone())
        .map_err(|_| ScanError::new(ERROR_SOURCE, "probe URL is not UTF-8"))?;
    let parsed =
        url::Url::parse(&url).map_err(|_| ScanError::new(ERROR_SOURCE, "invalid probe URL"))?;
    // HttpStore addresses objects relative to its base URL. Point it at the
    // origin so the path becomes the object key, exactly as the fixture serves it.
    let base = format!(
        "{}://{}{}",
        parsed.scheme(),
        parsed.host_str().unwrap_or_default(),
        parsed.port().map(|p| format!(":{p}")).unwrap_or_default()
    );
    let key = parsed.path().trim_start_matches('/').to_string();
    let producer = crate::execution::ScanProducer { inner: database };
    let execution = producer.start_transport()?;
    let storage = new_https_storage(&base, &execution).map_err(transport_error)?;
    let settings = storage.default_settings().await.map_err(transport_error)?;
    let context = duckice_core::transport::storage_context(&settings);
    let (read, _) = storage
        .get_object(&context, &key, None)
        .await
        .map_err(transport_error)?;
    let bytes = duckice_core::transport::read_all(read)
        .await
        .map_err(transport_error)?;
    // Prefer the random marker header the fixture returns; fall back to the body.
    let body_marker = bytes
        .split(|b| *b == b'\n')
        .next()
        .unwrap_or(&bytes)
        .to_vec();
    let marker = if body_marker.is_empty() {
        bytes.clone()
    } else {
        body_marker
    };
    if marker.is_empty() {
        return Err(ScanError::new(ERROR_TRANSPORT, "probe response was empty"));
    }
    producer.submit_batch(varchar_batch(vec![marker])).await?;
    producer.finish();
    Ok(())
}

fn transport_error(error: impl std::fmt::Display) -> ScanError {
    ScanError::new(ERROR_TRANSPORT, error.to_string())
}

/// `duckice_test_geos(wkb)`: real GEOS version + prepared covers for the
/// inside/boundary/outside points used by T007, through the T032 geometry module.
pub(crate) fn run_geos_probe(request: &CopiedRequest) -> Result<String, ScanError> {
    let wkb = &request
        .regions
        .first()
        .ok_or_else(|| ScanError::new(ERROR_REGION_INPUT, "region required"))?
        .wkb;
    let (version, hits) =
        duckice_core::geometry::probe_covers(wkb, &[(1.0, 1.0), (0.0, 1.0), (3.0, 1.0)])
            .map_err(|error| ScanError::new(error.code(), error.to_string()))?;
    let covers = std::collections::BTreeMap::from([
        ("inside", hits[0]),
        ("boundary", hits[1]),
        ("outside", hits[2]),
    ]);
    Ok(format!(
        "{{\"geos_version\":{},\"covers\":{}}}",
        serde_json::to_string(&version).unwrap(),
        serde_json::to_string(&covers).unwrap()
    ))
}

/// Dispatch a test-only op code to its probe. Returns `None` when `op` is not a
/// probe op code.
pub(crate) fn start_probe(
    request: &CopiedRequest,
    scan: &std::sync::Arc<ScanInner>,
) -> Option<Result<(), RuntimeError>> {
    match request.op {
        OP_TEST_HTTPS => {
            let owned_request = request.clone();
            let inner = std::sync::Arc::clone(scan);
            Some(start_with_producer(scan, move |_producer| {
                run_https_probe(owned_request, inner)
            }))
        }
        OP_TEST_GEOS => {
            let result = run_geos_probe(request);
            Some(start_with_producer(scan, move |producer| async move {
                match result {
                    Ok(json) => {
                        producer
                            .submit_batch(varchar_batch(vec![json.into_bytes()]))
                            .await?;
                        producer.finish();
                        Ok(())
                    }
                    Err(error) => Err(error),
                }
            }))
        }
        _ => None,
    }
}
