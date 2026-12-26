//! HTTPS transport used by Icechunk's real `object_store::HttpStore` path.
//!
//! The custom typetag backend leaves range construction, response parsing,
//! conditional reads, ETags, and version handling to the locked upstream
//! `HttpStore`. The connector wraps the service at its dispatch boundary.

use std::{
    collections::HashMap,
    fmt,
    future::Future,
    io,
    num::NonZeroU16,
    pin::Pin,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex, OnceLock, Weak,
    },
    task::{Context, Poll},
    time::Duration,
};

use async_trait::async_trait;
use bytes::Bytes;
use http_body_util::BodyExt as _;
use hyper::body::{Body, Frame, SizeHint};
use icechunk::format::manifest::Checksum;
use icechunk::storage::{
    ObjectStorage, ObjectStoreBackend, RetriesSettings, Role, Settings, StorageError,
    StorageErrorKind, StorageInfo,
};
use icechunk_arrow_object_store::attribution::UserAgentFragment;
use object_store::{
    client::{
        HttpClient, HttpConnector, HttpError, HttpErrorKind, HttpRequest, HttpResponse,
        HttpResponseBody, HttpService,
    },
    http::HttpBuilder,
    ClientOptions, RetryConfig,
};
use serde::{Deserialize, Serialize};
use tokio::{
    sync::Notify,
    time::{sleep_until, Instant, Sleep},
};
use tokio_util::sync::CancellationToken;
use url::Url;

pub const MIN_MAX_IN_FLIGHT_REQUESTS: usize = 1;
pub const DEFAULT_MAX_IN_FLIGHT_REQUESTS: usize = 8;
pub const MAX_MAX_IN_FLIGHT_REQUESTS: usize = 64;
pub const DEFAULT_REQUEST_TIMEOUT: Duration = Duration::from_secs(120);
pub const DEFAULT_EXECUTION_TIMEOUT: Duration = Duration::from_secs(5 * 60);
pub const DEFAULT_REQUEST_MAX_RETRIES: usize = 2;
pub const MAX_REQUEST_MAX_RETRIES: usize = 10;
const WN3_RETRY_INITIAL_BACKOFF: Duration = Duration::from_millis(250);
const WN3_RETRY_MAX_BACKOFF: Duration = Duration::from_secs(5);
static NEXT_ID: AtomicU64 = AtomicU64::new(1);

/// Snapshot of transport and decode-wait observability counters.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TransportStats {
    pub peak_in_flight_requests: u64,
    pub request_timeout_count: u64,
    pub request_retry_count: u64,
    pub max_request_duration_ms: u64,
    pub decode_wait_ms: u64,
    pub network_read_ms: u64,
}

#[derive(Debug, Default)]
struct RuntimeMetrics {
    peak_in_flight_requests: AtomicU64,
    request_timeout_count: AtomicU64,
    request_retry_count: AtomicU64,
    max_request_duration_us: AtomicU64,
    decode_wait_us: AtomicU64,
    network_read_us: AtomicU64,
}

impl RuntimeMetrics {
    fn record_peak_in_flight(&self, active: usize) {
        self.peak_in_flight_requests
            .fetch_max(active as u64, Ordering::AcqRel);
    }

    fn record_timeout(&self) {
        self.request_timeout_count.fetch_add(1, Ordering::Relaxed);
    }

    fn record_retry(&self) {
        self.request_retry_count.fetch_add(1, Ordering::Relaxed);
    }

    fn record_request_duration_us(&self, elapsed_us: u64) {
        self.max_request_duration_us
            .fetch_max(elapsed_us, Ordering::AcqRel);
    }

    fn record_decode_wait_us(&self, elapsed_us: u64) {
        self.decode_wait_us.fetch_add(elapsed_us, Ordering::Relaxed);
    }

    fn record_network_read_us(&self, elapsed_us: u64) {
        self.network_read_us
            .fetch_add(elapsed_us, Ordering::Relaxed);
    }

    fn snapshot(&self) -> TransportStats {
        TransportStats {
            peak_in_flight_requests: self.peak_in_flight_requests.load(Ordering::Acquire),
            request_timeout_count: self.request_timeout_count.load(Ordering::Relaxed),
            request_retry_count: self.request_retry_count.load(Ordering::Relaxed),
            max_request_duration_ms: self.max_request_duration_us.load(Ordering::Acquire) / 1000,
            decode_wait_ms: self.decode_wait_us.load(Ordering::Relaxed) / 1000,
            network_read_ms: self.network_read_us.load(Ordering::Relaxed) / 1000,
        }
    }
}

fn duration_us(duration: Duration) -> u64 {
    duration.as_micros().min(u64::MAX as u128) as u64
}

/// Runtime-wide network limits shared by every query in one database runtime.
/// Construct one instance per database/runtime and reuse it for its executions.
pub struct TransportRuntime {
    inner: Arc<RuntimeState>,
}

impl fmt::Debug for TransportRuntime {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TransportRuntime")
            .field("max_in_flight_requests", &lock(&self.inner.limiter).runtime_limit)
            .field("test_mode", &self.inner.test_mode)
            .field("request_timeout", &self.inner.request_timeout)
            .field("execution_timeout", &self.inner.execution_timeout)
            .field("request_max_retries", &self.inner.request_max_retries)
            .finish_non_exhaustive()
    }
}

/// Per-execution transport limits passed to [`TransportRuntime::start_execution_with_options`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ExecutionOptions {
    pub request_timeout: Duration,
    pub execution_timeout: Duration,
    pub max_in_flight_requests: usize,
    pub request_max_retries: usize,
}

impl Default for ExecutionOptions {
    fn default() -> Self {
        Self {
            request_timeout: DEFAULT_REQUEST_TIMEOUT,
            execution_timeout: DEFAULT_EXECUTION_TIMEOUT,
            max_in_flight_requests: DEFAULT_MAX_IN_FLIGHT_REQUESTS,
            request_max_retries: DEFAULT_REQUEST_MAX_RETRIES,
        }
    }
}

/// Configuration for a transport runtime. CA certificates are additive trust
/// roots; peer and hostname verification remain enabled.
#[derive(Clone)]
pub struct TransportConfig {
    pub test_mode: bool,
    pub max_in_flight_requests: usize,
    pub request_timeout: Duration,
    pub execution_timeout: Duration,
    pub request_max_retries: usize,
    pub trusted_ca_pem: Option<Vec<u8>>,
}

impl fmt::Debug for TransportConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TransportConfig")
            .field("test_mode", &self.test_mode)
            .field("max_in_flight_requests", &self.max_in_flight_requests)
            .field("request_timeout", &self.request_timeout)
            .field("execution_timeout", &self.execution_timeout)
            .field("request_max_retries", &self.request_max_retries)
            .field(
                "trusted_ca_pem",
                &self.trusted_ca_pem.as_ref().map(|_| "<redacted>"),
            )
            .finish()
    }
}

impl Default for TransportConfig {
    fn default() -> Self {
        Self {
            test_mode: false,
            max_in_flight_requests: DEFAULT_MAX_IN_FLIGHT_REQUESTS,
            request_timeout: DEFAULT_REQUEST_TIMEOUT,
            execution_timeout: DEFAULT_EXECUTION_TIMEOUT,
            request_max_retries: DEFAULT_REQUEST_MAX_RETRIES,
            trusted_ca_pem: None,
        }
    }
}

impl TransportConfig {
    /// Build a no-retry test configuration that trusts the supplied local CA
    /// while retaining peer and hostname verification. The URL must use HTTPS.
    pub fn for_tests(trusted_ca_pem: Vec<u8>) -> Self {
        Self {
            test_mode: true,
            request_max_retries: 0,
            trusted_ca_pem: Some(trusted_ca_pem),
            ..Self::default()
        }
    }
}

/// Per-query cancellation and deadline state. The runtime concurrency limiter
/// is shared; this state is attached to the query's serialized Icechunk backend.
#[derive(Clone)]
pub struct ExecutionContext {
    inner: Arc<ExecutionState>,
}

impl fmt::Debug for ExecutionContext {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ExecutionContext")
            .field("cancelled", &self.inner.cancellation.is_cancelled())
            .field("max_in_flight_requests", &self.inner.max_in_flight_requests)
            .field("request_timeout", &self.inner.request_timeout)
            .field("request_max_retries", &self.inner.request_max_retries)
            .field("deadline", &self.inner.deadline)
            .field("last_dispatch_sequence", &self.last_dispatch_sequence())
            .field("t1", &self.t1())
            .finish()
    }
}

impl TransportRuntime {
    /// Create the shared, dynamically configurable request limiter for one database runtime.
    pub fn new(config: TransportConfig) -> Result<Self, TransportError> {
        if config.request_timeout.is_zero() || config.execution_timeout.is_zero() {
            return Err(TransportError::InvalidTimeout);
        }
        if !(MIN_MAX_IN_FLIGHT_REQUESTS..=MAX_MAX_IN_FLIGHT_REQUESTS)
            .contains(&config.max_in_flight_requests)
        {
            return Err(TransportError::InvalidConcurrency);
        }
        if config.request_max_retries > MAX_REQUEST_MAX_RETRIES {
            return Err(TransportError::InvalidRetryCount);
        }
        if let Some(ca) = &config.trusted_ca_pem {
            if reqwest::Certificate::from_pem_bundle(ca).is_err() {
                return Err(TransportError::InvalidTrustedCa);
            }
        }
        let meta_client = build_reqwest_client(
            config.test_mode,
            config.trusted_ca_pem.as_deref(),
            false,
            MAX_MAX_IN_FLIGHT_REQUESTS.max(16),
        )?;
        let wn3_data_client = build_reqwest_client(
            config.test_mode,
            config.trusted_ca_pem.as_deref(),
            true,
            MAX_MAX_IN_FLIGHT_REQUESTS,
        )?;
        let id = allocate_id();
        let inner = Arc::new(RuntimeState {
            id,
            limiter: Mutex::new(LimiterState {
                active: 0,
                runtime_limit: config.max_in_flight_requests,
            }),
            limiter_notify: Notify::new(),
            test_mode: config.test_mode,
            default_max_in_flight: config.max_in_flight_requests,
            request_timeout: config.request_timeout,
            execution_timeout: config.execution_timeout,
            request_max_retries: if config.test_mode {
                0
            } else {
                config.request_max_retries
            },
            trusted_ca_pem: config.trusted_ca_pem.map(Arc::new),
            meta_client,
            wn3_data_client,
            metrics: Arc::new(RuntimeMetrics::default()),
            last_query: Mutex::new(None),
        });
        registry_lock().runtimes.insert(id, Arc::downgrade(&inner));
        Ok(Self { inner })
    }

    /// Start one execution under this runtime's configured defaults.
    pub fn start_execution(&self) -> Result<ExecutionContext, TransportError> {
        self.start_execution_inner(
            ExecutionOptions {
                request_timeout: self.inner.request_timeout,
                execution_timeout: self.inner.execution_timeout,
                max_in_flight_requests: self.inner.default_max_in_flight,
                request_max_retries: self.inner.request_max_retries,
            },
            false,
        )
    }

    /// Start one execution with an explicit per-request timeout while still
    /// sharing this runtime's concurrency limiter and TLS configuration.
    pub fn start_execution_with_request_timeout(
        &self,
        request_timeout: Duration,
    ) -> Result<ExecutionContext, TransportError> {
        self.start_execution_inner(
            ExecutionOptions {
                request_timeout,
                execution_timeout: self.inner.execution_timeout,
                max_in_flight_requests: self.inner.default_max_in_flight,
                request_max_retries: self.inner.request_max_retries,
            },
            false,
        )
    }

    /// Start one execution with explicit per-request and overall timeouts while
    /// sharing this runtime's concurrency limiter and TLS configuration.
    pub fn start_execution_with_timeouts(
        &self,
        request_timeout: Duration,
        execution_timeout: Duration,
    ) -> Result<ExecutionContext, TransportError> {
        self.start_execution_inner(
            ExecutionOptions {
                request_timeout,
                execution_timeout,
                max_in_flight_requests: self.inner.default_max_in_flight,
                request_max_retries: self.inner.request_max_retries,
            },
            false,
        )
    }

    /// Start one execution with explicit timeouts, concurrency cap, and retry
    /// budget. Updates the runtime's shared concurrency limit to match the live
    /// global configuration.
    pub fn start_execution_with_options(
        &self,
        options: ExecutionOptions,
    ) -> Result<ExecutionContext, TransportError> {
        self.start_execution_inner(options, true)
    }

    fn start_execution_inner(
        &self,
        options: ExecutionOptions,
        update_runtime_limit: bool,
    ) -> Result<ExecutionContext, TransportError> {
        if options.request_timeout.is_zero() || options.execution_timeout.is_zero() {
            return Err(TransportError::InvalidTimeout);
        }
        if !(MIN_MAX_IN_FLIGHT_REQUESTS..=MAX_MAX_IN_FLIGHT_REQUESTS)
            .contains(&options.max_in_flight_requests)
        {
            return Err(TransportError::InvalidConcurrency);
        }
        if options.request_max_retries > MAX_REQUEST_MAX_RETRIES {
            return Err(TransportError::InvalidRetryCount);
        }
        let effective_max_retries = if self.inner.test_mode {
            0
        } else {
            options.request_max_retries
        };
        let deadline = Instant::now()
            .checked_add(options.execution_timeout)
            .ok_or(TransportError::InvalidTimeout)?;
        if update_runtime_limit {
            let notify = {
                let mut limiter = lock(&self.inner.limiter);
                let raised = options.max_in_flight_requests > limiter.runtime_limit;
                limiter.runtime_limit = options.max_in_flight_requests;
                raised
            };
            if notify {
                self.inner.limiter_notify.notify_waiters();
            }
        }
        let id = allocate_id();
        let metrics = Arc::new(RuntimeMetrics::default());
        let inner = Arc::new(ExecutionState {
            id,
            runtime: Arc::clone(&self.inner),
            cancellation: CancellationToken::new(),
            max_in_flight_requests: options.max_in_flight_requests,
            request_timeout: options.request_timeout,
            execution_timeout: options.execution_timeout,
            request_max_retries: effective_max_retries,
            deadline,
            dispatch: Mutex::new(DispatchState::default()),
            last_sequence: AtomicU64::new(0),
            active_requests: AtomicU64::new(0),
            metrics: Arc::clone(&metrics),
            object_cache: Mutex::new(None),
        });
        *lock(&self.inner.last_query) = Some(metrics);
        let mut registry = registry_lock();
        registry.executions.insert(id, Arc::downgrade(&inner));
        registry.prune();
        Ok(ExecutionContext { inner })
    }

    /// Number of currently admitted HTTP requests across this runtime.
    pub fn active_requests(&self) -> usize {
        lock(&self.inner.limiter).active
    }

    /// Runtime-wide cumulative/peak stats and the most recent execution's stats.
    pub fn stats_snapshot(&self) -> (TransportStats, TransportStats) {
        let runtime_stats = self.inner.metrics.snapshot();
        let last_query_stats = lock(&self.inner.last_query)
            .as_ref()
            .map(|metrics| metrics.snapshot())
            .unwrap_or_default();
        (runtime_stats, last_query_stats)
    }
}

impl ExecutionContext {
    /// Close request admission and record t1 at the same lock used by dispatch.
    /// Repeated calls return the original t1.
    pub fn cancel(&self) -> Instant {
        let mut dispatch = lock(&self.inner.dispatch);
        if let Some(t1) = dispatch.t1 {
            return t1;
        }
        let t1 = Instant::now();
        dispatch.t1 = Some(t1);
        self.inner.cancellation.cancel();
        t1
    }

    pub fn is_cancelled(&self) -> bool {
        self.inner.cancellation.is_cancelled()
    }

    pub fn cancellation_token(&self) -> CancellationToken {
        self.inner.cancellation.clone()
    }

    pub fn max_in_flight_requests(&self) -> usize {
        self.inner.max_in_flight_requests
    }

    pub fn request_timeout(&self) -> Duration {
        self.inner.request_timeout
    }

    pub fn request_max_retries(&self) -> usize {
        self.inner.request_max_retries
    }

    pub fn deadline(&self) -> Instant {
        self.inner.deadline
    }

    pub fn last_dispatch_sequence(&self) -> u64 {
        self.inner.last_sequence.load(Ordering::Acquire)
    }

    pub fn stats_snapshot(&self) -> TransportStats {
        self.inner.metrics.snapshot()
    }

    pub fn record_retry(&self) {
        self.inner.metrics.record_retry();
        self.inner.runtime.metrics.record_retry();
    }

    pub fn record_decode_wait_us(&self, elapsed_us: u64) {
        self.inner.metrics.record_decode_wait_us(elapsed_us);
        self.inner.runtime.metrics.record_decode_wait_us(elapsed_us);
    }

    pub fn t1(&self) -> Option<Instant> {
        lock(&self.inner.dispatch).t1
    }

    pub fn set_object_cache(&self, policy: crate::cache::ObjectCachePolicy) {
        *lock(&self.inner.object_cache) = Some(policy);
    }

    pub fn clear_object_cache(&self) {
        *lock(&self.inner.object_cache) = None;
    }
}

/// Build `icechunk::ObjectStorage` using the registered custom HTTP backend.
/// The returned storage is the actual Icechunk store and preserves upstream
/// `HttpStore` GET, range, ETag, and conditional request behavior.
pub fn new_https_storage(
    url: &str,
    execution: &ExecutionContext,
) -> Result<ObjectStorage, TransportError> {
    let parsed = validate_https_url(url)?;
    let value = serde_json::json!({
        "backend": {
            "object_store_provider_type": "duckice_instrumented_https",
            "url": parsed.as_str(),
            "runtime_id": execution.inner.runtime.id,
            "execution_id": execution.inner.id,
        }
    });
    serde_json::from_value(value).map_err(|_| TransportError::BackendRegistration)
}

pub(crate) const WN3_CHUNK_PREFIX: &str = "https://wn.dynamical.org/chunks/";
pub(crate) const WN3_SPLIT_MIN_BYTES: u64 = 12 * 1024 * 1024;
pub(crate) const WN3_SINGLE_LAYER_MAX_PARTS: usize = 6;

/// Validated relative key under [`WN3_CHUNK_PREFIX`].
pub(crate) fn wn3_chunk_key(url: &str) -> Result<&str, TransportError> {
    // WN3 Zarr keys have plain ASCII components. Reject URL syntax, encoded
    // separators or traversal before issuing an HTTPS GET to the fixed origin.
    let key = url
        .strip_prefix(WN3_CHUNK_PREFIX)
        .ok_or(TransportError::InvalidUrl)?;
    if key.is_empty()
        || key.starts_with('/')
        || key.ends_with('/')
        || key.split('/').any(|seg| seg.is_empty() || seg == "." || seg == "..")
        || !key
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.' | b'/'))
    {
        return Err(TransportError::InvalidUrl);
    }
    Ok(key)
}

pub(crate) fn validate_wn3_range(range: &std::ops::Range<u64>) -> Result<(), TransportError> {
    // The largest published WN3 object is one 0.05° global float32 layer.
    let limit = zstd::zstd_safe::compress_bound(3601 * 7200 * size_of::<f32>());
    if range.is_empty() || range.end > limit as u64 {
        return Err(TransportError::InvalidUrl);
    }
    Ok(())
}

/// Compute bounded exponential backoff for retry attempt index (0-based).
pub(crate) fn wn3_retry_backoff(attempt: usize) -> Duration {
    let shift = attempt.min(16) as u32;
    let factor = 1u32.checked_shl(shift).unwrap_or(u32::MAX);
    WN3_RETRY_INITIAL_BACKOFF
        .saturating_mul(factor)
        .min(WN3_RETRY_MAX_BACKOFF)
}

/// Sleep for `delay` before retrying, aborting immediately on cancellation or
/// when the execution deadline would be reached first.
pub(crate) async fn wait_retry_backoff(
    delay: Duration,
    execution: &ExecutionContext,
    external_cancel: Option<&CancellationToken>,
) -> Result<(), TransportError> {
    let now = Instant::now();
    if execution.is_cancelled() || external_cancel.is_some_and(CancellationToken::is_cancelled) {
        return Err(TransportError::Cancelled);
    }
    if now >= execution.inner.deadline {
        return Err(TransportError::RequestTimedOut);
    }
    let wake = now.checked_add(delay).unwrap_or(execution.inner.deadline);
    if wake >= execution.inner.deadline {
        return Err(TransportError::RequestTimedOut);
    }
    tokio::select! {
        biased;
        _ = execution.inner.cancellation.cancelled() => Err(TransportError::Cancelled),
        _ = async {
            if let Some(tok) = external_cancel {
                tok.cancelled().await;
            } else {
                std::future::pending::<()>().await;
            }
        } => Err(TransportError::Cancelled),
        _ = sleep_until(execution.inner.deadline) => Err(TransportError::RequestTimedOut),
        _ = sleep_until(wake) => Ok(()),
    }
}

/// Run an async operation with bounded exponential backoff retries on
/// retryable errors, recording each executed retry attempt in transport stats.
pub(crate) async fn retry_with_backoff<T, E, F, Fut>(
    execution: &ExecutionContext,
    external_cancel: Option<&CancellationToken>,
    is_retryable: impl Fn(&E) -> bool,
    map_wait_err: impl Fn(TransportError) -> E,
    mut op: F,
) -> Result<T, E>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T, E>>,
{
    let max_retries = execution.request_max_retries();
    let mut attempt = 0usize;
    loop {
        match op().await {
            Ok(value) => return Ok(value),
            Err(err) if is_retryable(&err) && attempt < max_retries => {
                wait_retry_backoff(wn3_retry_backoff(attempt), execution, external_cancel)
                    .await
                    .map_err(&map_wait_err)?;
                execution.record_retry();
                attempt += 1;
            }
            Err(err) => return Err(err),
        }
    }
}

/// Streaming HTTP response body for a WN3 virtual chunk. Holds its transport
/// request permit until EOF, cancellation, idle timeout, or drop.
///
/// The read-idle timer starts when `next_chunk` begins waiting for non-empty
/// bytes, persists across empty/trailer frames, and resets once non-empty data
/// is returned so caller-side decode pauses do not eat into the idle budget or
/// `max_request_duration_ms`.
pub(crate) struct Wn3ByteStream {
    body: HttpResponseBody,
    permit: Option<RequestPermit>,
    runtime: Arc<RuntimeState>,
    execution: Arc<ExecutionState>,
    read_idle_timeout: Duration,
    execution_deadline: Instant,
    idle_deadline: Option<(Instant, bool)>,
    idle_between_reads: Option<Instant>,
    expected_len: u64,
    received: u64,
    finished: bool,
}

impl Wn3ByteStream {
    pub(crate) fn expected_len(&self) -> u64 {
        self.expected_len
    }

    fn flush_caller_pause(&mut self) {
        if let Some(since) = self.idle_between_reads.take() {
            if let Some(permit) = self.permit.as_mut() {
                permit.exclude_duration(since.elapsed());
            }
        }
    }

    pub(crate) async fn next_chunk(&mut self) -> Result<Option<Bytes>, TransportError> {
        if self.finished {
            return Ok(None);
        }
        self.flush_caller_pause();
        let (idle_deadline, is_request_timeout) = *self.idle_deadline.get_or_insert_with(|| {
            bounded_request_deadline(self.read_idle_timeout, self.execution_deadline)
        });
        let read_started = Instant::now();
        let next = tokio::select! {
            biased;
            _ = self.execution.cancellation.cancelled() => {
                self.record_read_wait(read_started);
                self.finish_release();
                return Err(TransportError::Cancelled);
            }
            _ = sleep_until(idle_deadline) => {
                self.record_read_wait(read_started);
                if is_request_timeout {
                    record_timeout(&self.runtime, &self.execution);
                }
                self.finish_release();
                return Err(TransportError::RequestTimedOut);
            }
            frame = std::future::poll_fn(|cx| Pin::new(&mut self.body).poll_frame(cx)) => frame,
        };
        self.record_read_wait(read_started);
        match next {
            None => {
                self.finish_release();
                if self.received != self.expected_len {
                    return Err(TransportError::RequestFailed);
                }
                Ok(None)
            }
            Some(Ok(frame)) => {
                let Ok(data) = frame.into_data() else {
                    return Ok(Some(Bytes::new()));
                };
                if data.is_empty() {
                    return Ok(Some(Bytes::new()));
                }
                if data.len() as u64 > self.expected_len.saturating_sub(self.received) {
                    self.finish_release();
                    return Err(TransportError::ResponseInvalid);
                }
                self.received += data.len() as u64;
                self.idle_deadline = None;
                self.idle_between_reads = Some(Instant::now());
                Ok(Some(data))
            }
            Some(Err(_)) => {
                self.finish_release();
                Err(TransportError::RequestFailed)
            }
        }
    }

    fn record_read_wait(&self, started: Instant) {
        let elapsed_us = duration_us(started.elapsed());
        self.execution.metrics.record_network_read_us(elapsed_us);
        self.runtime.metrics.record_network_read_us(elapsed_us);
    }

    fn finish_release(&mut self) {
        self.flush_caller_pause();
        self.finished = true;
        self.idle_deadline = None;
        self.permit.take();
    }
}

impl Drop for Wn3ByteStream {
    fn drop(&mut self) {
        self.flush_caller_pause();
        self.permit.take();
    }
}

/// Open a direct streaming HTTP/1.1 Range GET for a validated WN3 virtual chunk.
pub(crate) async fn open_wn3_chunk_stream(
    url: &str,
    range: &std::ops::Range<u64>,
    checksum: Option<&Checksum>,
    execution: &ExecutionContext,
) -> Result<(Wn3ByteStream, (Option<String>, Option<u32>)), TransportError> {
    let _key = wn3_chunk_key(url)?;
    validate_wn3_range(range)?;
    open_wn3_range_at(url, range, checksum, execution).await
}

#[cfg(test)]
pub(crate) async fn open_wn3_range_for_test(
    url: &str,
    range: &std::ops::Range<u64>,
    checksum: Option<&Checksum>,
    execution: &ExecutionContext,
) -> Result<(Wn3ByteStream, (Option<String>, Option<u32>)), TransportError> {
    open_wn3_range_at(url, range, checksum, execution).await
}

async fn open_wn3_range_at(
    url: &str,
    range: &std::ops::Range<u64>,
    checksum: Option<&Checksum>,
    execution: &ExecutionContext,
) -> Result<(Wn3ByteStream, (Option<String>, Option<u32>)), TransportError> {
    let parsed = validate_https_url(url)?;
    let expected_len = range.end - range.start;
    check_execution(&execution.inner, execution.inner.deadline)
        .map_err(|e| map_transport_http_error(e, execution))?;

    let permit = acquire_request_permit(&execution.inner.runtime, &execution.inner).await?;
    let (header_deadline, header_is_request_timeout) =
        bounded_request_deadline(execution.inner.request_timeout, execution.inner.deadline);
    admit(&execution.inner, header_deadline)
        .map_err(|e| map_transport_http_error(e, execution))?;

    let mut request = reqwest::Request::new(http::Method::GET, parsed);
    let range_header = format!("bytes={}-{}", range.start, range.end - 1);
    request.headers_mut().insert(
        http::header::RANGE,
        http::HeaderValue::from_str(&range_header).map_err(|_| TransportError::InvalidUrl)?,
    );
    request.headers_mut().insert(
        http::header::USER_AGENT,
        http::HeaderValue::from_static(icechunk_types::user_agent_product()),
    );

    let req_started = Instant::now();
    let response_result = tokio::select! {
        biased;
        _ = execution.inner.cancellation.cancelled() => Err(TransportError::Cancelled),
        _ = sleep_until(header_deadline) => {
            if header_is_request_timeout {
                record_timeout(&execution.inner.runtime, &execution.inner);
            }
            Err(TransportError::RequestTimedOut)
        }
        result = execution.inner.runtime.wn3_data_client.execute(request) => {
            result.map_err(|err| {
                if err.is_timeout() {
                    record_timeout(&execution.inner.runtime, &execution.inner);
                    TransportError::RequestTimedOut
                } else {
                    TransportError::RequestFailed
                }
            })
        }
    };
    let req_wait_us = duration_us(req_started.elapsed());
    execution.inner.metrics.record_network_read_us(req_wait_us);
    execution
        .inner
        .runtime
        .metrics
        .record_network_read_us(req_wait_us);
    let response = response_result?;

    let status = response.status();
    if status != http::StatusCode::PARTIAL_CONTENT && status != http::StatusCode::OK {
        return Err(TransportError::HttpStatus(status.as_u16()));
    }
    let headers = response.headers();
    if status == http::StatusCode::PARTIAL_CONTENT {
        let content_range = headers
            .get(http::header::CONTENT_RANGE)
            .and_then(|v| v.to_str().ok())
            .ok_or(TransportError::ResponseInvalid)?;
        let expected_prefix = format!("bytes {}-{}/", range.start, range.end - 1);
        let Some(total_str) = content_range.strip_prefix(&expected_prefix) else {
            return Err(TransportError::ResponseInvalid);
        };
        if total_str != "*" {
            let total: u64 = total_str
                .parse()
                .map_err(|_| TransportError::ResponseInvalid)?;
            if total < range.end {
                return Err(TransportError::ResponseInvalid);
            }
        }
    } else if range.start != 0 {
        return Err(TransportError::ResponseInvalid);
    }
    if let Some(cl) = headers.get(http::header::CONTENT_LENGTH) {
        let len: u64 = cl
            .to_str()
            .ok()
            .and_then(|s| s.parse().ok())
            .ok_or(TransportError::ResponseInvalid)?;
        if len != expected_len {
            return Err(TransportError::ResponseInvalid);
        }
    } else if status == http::StatusCode::OK {
        return Err(TransportError::ResponseInvalid);
    }

    let etag = headers
        .get(http::header::ETAG)
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned);
    let last_modified = headers
        .get(http::header::LAST_MODIFIED)
        .and_then(|v| v.to_str().ok())
        .and_then(parse_http_date_epoch_secs);
    validate_wn3_checksum(checksum, etag.as_deref(), last_modified)?;

    let response: http::Response<reqwest::Body> = response.into();
    let (_, body) = response.into_parts();
    let body = HttpResponseBody::new(
        body.map_err(|_| service_error(HttpErrorKind::Request, "HTTPS response body failed")),
    );
    Ok((
        Wn3ByteStream {
            body,
            permit: Some(permit),
            runtime: Arc::clone(&execution.inner.runtime),
            execution: Arc::clone(&execution.inner),
            read_idle_timeout: execution.inner.request_timeout,
            execution_deadline: execution.inner.deadline,
            idle_deadline: None,
            idle_between_reads: Some(Instant::now()),
            expected_len,
            received: 0,
            finished: false,
        },
        (etag, last_modified),
    ))
}

fn validate_wn3_checksum(
    checksum: Option<&Checksum>,
    etag: Option<&str>,
    last_modified: Option<u32>,
) -> Result<(), TransportError> {
    let valid = match checksum {
        Some(Checksum::ETag(expected)) => {
            etag.is_some_and(|v| icechunk::storage::strip_quotes(v) == icechunk::storage::strip_quotes(&expected.0))
        }
        Some(Checksum::LastModified(seconds)) => {
            last_modified.is_some_and(|v| v <= seconds.0)
        }
        None => true,
    };
    if valid {
        Ok(())
    } else {
        Err(TransportError::ResponseInvalid)
    }
}

/// Parse an RFC 7231 IMF-fixdate (`Sun, 06 Nov 1994 08:49:37 GMT`) into Unix
/// epoch seconds fitting in `u32` (returns `None` for invalid or epoch-0 dates).
fn parse_http_date_epoch_secs(raw: &str) -> Option<u32> {
    let mut parts = raw.split_ascii_whitespace();
    let _dow = parts.next()?;
    let day: i64 = parts.next()?.parse().ok()?;
    let month: i64 = match parts.next()? {
        "Jan" => 1,
        "Feb" => 2,
        "Mar" => 3,
        "Apr" => 4,
        "May" => 5,
        "Jun" => 6,
        "Jul" => 7,
        "Aug" => 8,
        "Sep" => 9,
        "Oct" => 10,
        "Nov" => 11,
        "Dec" => 12,
        _ => return None,
    };
    let year: i64 = parts.next()?.parse().ok()?;
    let mut hms = parts.next()?.split(':');
    let hour: i64 = hms.next()?.parse().ok()?;
    let minute: i64 = hms.next()?.parse().ok()?;
    let second: i64 = hms.next()?.parse().ok()?;
    if hms.next().is_some() || parts.next()? != "GMT" || parts.next().is_some() {
        return None;
    }
    let max_day = match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => {
            let leap = (year % 4 == 0 && year % 100 != 0) || year % 400 == 0;
            if leap { 29 } else { 28 }
        }
        _ => return None,
    };
    if !(1..=max_day).contains(&day) || !(0..=23).contains(&hour) || !(0..=59).contains(&minute) || !(0..=60).contains(&second) {
        return None;
    }
    // Howard Hinnant's civil-from-days inverse (days since 1970-01-01).
    let y = if month <= 2 { year - 1 } else { year };
    let era = y.div_euclid(400);
    let yoe = y.rem_euclid(400);
    let m_adj = if month > 2 { month - 3 } else { month + 9 };
    let doy = (153 * m_adj + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + doe - 719_468;
    let secs = days.checked_mul(86_400)? + hour * 3_600 + minute * 60 + second;
    u32::try_from(secs).ok().filter(|&s| s != 0)
}

/// Uninitialized backing buffer written in strictly disjoint byte ranges by
/// concurrent tasks. Kept alive behind `Arc` so cancelling a `JoinSet` can
/// never cause a use-after-free while an aborted worker unwinds.
struct DisjointUninitBuf {
    ptr: *mut std::mem::MaybeUninit<u8>,
    len: usize,
    _alloc: std::mem::ManuallyDrop<Vec<std::mem::MaybeUninit<u8>>>,
}

// SAFETY: Accesses are strictly disjoint byte ranges assigned once per task.
unsafe impl Send for DisjointUninitBuf {}
unsafe impl Sync for DisjointUninitBuf {}

impl DisjointUninitBuf {
    fn new(len: usize) -> Self {
        let mut alloc = Vec::<std::mem::MaybeUninit<u8>>::with_capacity(len);
        // SAFETY: MaybeUninit<u8> has no validity invariant; avoids zero-fill memset.
        unsafe { alloc.set_len(len) };
        let ptr = alloc.as_mut_ptr();
        Self {
            ptr,
            len,
            _alloc: std::mem::ManuallyDrop::new(alloc),
        }
    }

    /// SAFETY: Caller guarantees `[offset..offset+slice.len()]` is exclusively
    /// owned by this task and within `0..self.len`.
    unsafe fn write_disjoint(&self, offset: usize, slice: &[u8]) {
        debug_assert!(offset + slice.len() <= self.len);
        unsafe {
            std::ptr::copy_nonoverlapping(
                slice.as_ptr(),
                self.ptr.add(offset).cast::<u8>(),
                slice.len(),
            );
        }
    }

    /// SAFETY: Caller guarantees every byte in `0..self.len` was initialized and
    /// no other task holds a clone of the backing allocation.
    unsafe fn assume_init_vec(mut self) -> Vec<u8> {
        let alloc = unsafe { std::mem::ManuallyDrop::take(&mut self._alloc) };
        let mut alloc = std::mem::ManuallyDrop::new(alloc);
        let ptr = alloc.as_mut_ptr().cast::<u8>();
        let cap = alloc.capacity();
        let len = self.len;
        std::mem::forget(self);
        unsafe { Vec::from_raw_parts(ptr, len, cap) }
    }
}

impl Drop for DisjointUninitBuf {
    fn drop(&mut self) {
        // SAFETY: Runs only when `assume_init_vec` was not called.
        unsafe { std::mem::ManuallyDrop::drop(&mut self._alloc) };
    }
}

/// Adaptive parallel Range GET into one uninitialized allocation (no memset).
/// Used only when a single large WN3 layer (`remaining_layers == 1 && >12 MiB`)
/// can use otherwise-idle connections from the 8-socket HTTP/1.1 pool.
pub(crate) async fn fetch_wn3_chunk_split(
    url: &str,
    range: &std::ops::Range<u64>,
    checksum: Option<&Checksum>,
    max_parts: usize,
    execution: &ExecutionContext,
) -> Result<Bytes, TransportError> {
    let _key = wn3_chunk_key(url)?;
    validate_wn3_range(range)?;
    fetch_wn3_split_at(url, range, checksum, max_parts, execution).await
}

async fn fetch_wn3_split_at(
    url: &str,
    range: &std::ops::Range<u64>,
    checksum: Option<&Checksum>,
    max_parts: usize,
    execution: &ExecutionContext,
) -> Result<Bytes, TransportError> {
    let total_len = (range.end - range.start) as usize;
    let part_cap = max_parts.clamp(1, execution.max_in_flight_requests()) as u16;
    let parts: Vec<_> = icechunk::storage::split_in_multiple_equal_requests(
        range,
        (total_len as u64).div_ceil(part_cap as u64).max(1),
        part_cap,
    )
    .collect();
    if parts.len() == 1 {
        let part = &parts[0];
        return retry_with_backoff(
            execution,
            None,
            TransportError::is_retryable,
            |err| err,
            || async move {
                let mut buf = Vec::with_capacity(total_len);
                let (mut stream, _) = open_wn3_range_at(url, part, checksum, execution).await?;
                while let Some(chunk) = stream.next_chunk().await? {
                    buf.extend_from_slice(&chunk);
                }
                Ok(Bytes::from(buf))
            },
        )
        .await;
    }

    let shared = Arc::new(DisjointUninitBuf::new(total_len));
    let mut join_set = tokio::task::JoinSet::new();
    let checksum_owned = checksum.cloned();
    for part in parts {
        let offset = (part.start - range.start) as usize;
        let url = url.to_owned();
        let execution = execution.clone();
        let checksum_part = checksum_owned.clone();
        let shared = Arc::clone(&shared);
        join_set.spawn(async move {
            let expected = (part.end - part.start) as usize;
            retry_with_backoff(
                &execution,
                None,
                TransportError::is_retryable,
                |err| err,
                || {
                    let url = url.as_str();
                    let part = part.clone();
                    let execution = &execution;
                    let checksum_part = checksum_part.as_ref();
                    let shared = &shared;
                    async move {
                        let (mut stream, version) =
                            open_wn3_range_at(url, &part, checksum_part, execution).await?;
                        let mut cursor = 0usize;
                        while let Some(chunk) = stream.next_chunk().await? {
                            if chunk.len() > expected - cursor {
                                return Err(TransportError::ResponseInvalid);
                            }
                            // SAFETY: `offset..offset+expected` is exclusively assigned to this task.
                            unsafe { shared.write_disjoint(offset + cursor, &chunk) };
                            cursor += chunk.len();
                        }
                        if cursor != expected {
                            return Err(TransportError::RequestFailed);
                        }
                        Ok(version)
                    }
                },
            )
            .await
        });
    }

    let mut version: Option<(Option<String>, Option<u32>)> = None;
    while let Some(joined) = join_set.join_next().await {
        let current = match joined
            .map_err(|_| TransportError::RequestFailed)
            .and_then(|res| res)
        {
            Ok(current) => current,
            Err(err) => {
                join_set.shutdown().await;
                return Err(err);
            }
        };
        if let Some(previous) = &version {
            if current.0.is_none() || previous != &current {
                join_set.shutdown().await;
                return Err(TransportError::ResponseInvalid);
            }
        } else {
            version = Some(current);
        }
    }
    // Every spawned task has exited cleanly and initialized its disjoint slice.
    let raw = Arc::try_unwrap(shared).map_err(|_| TransportError::RequestFailed)?;
    // SAFETY: All disjoint slices covering `0..total_len` were fully written above.
    Ok(Bytes::from(unsafe { raw.assume_init_vec() }))
}

/// Fetch one HTTPS document through the execution's instrumented transport.
/// Redirects and non-success HTTP responses are returned to the caller without
/// following or retrying them.
pub async fn https_get(url: &str, execution: &ExecutionContext) -> Result<Vec<u8>, TransportError> {
    let url = validate_https_url(url)?;
    let connector = InstrumentedConnector {
        runtime: Arc::clone(&execution.inner.runtime),
        execution: Arc::clone(&execution.inner),
        wn3_pool: false,
    };
    let client = connector
        .connect(&ClientOptions::default())
        .map_err(|_| TransportError::RequestFailed)?;
    let request = http::Request::builder()
        .method(http::Method::GET)
        .uri(url.as_str())
        .body(object_store::client::HttpRequestBody::empty())
        .map_err(|_| TransportError::InvalidUrl)?;
    let response = client
        .execute(request)
        .await
        .map_err(|error| map_transport_http_error(error, execution))?;
    let status = response.status();
    if !status.is_success() {
        return Err(TransportError::HttpStatus(status.as_u16()));
    }
    response
        .into_body()
        .bytes()
        .await
        .map(|body| body.to_vec())
        .map_err(|error| map_transport_http_error(error, execution))
}

fn map_transport_http_error(error: HttpError, execution: &ExecutionContext) -> TransportError {
    match error.kind() {
        HttpErrorKind::Timeout => TransportError::RequestTimedOut,
        HttpErrorKind::Interrupted if execution.is_cancelled() => TransportError::Cancelled,
        _ => TransportError::RequestFailed,
    }
}

#[derive(Serialize, Deserialize)]
struct InstrumentedHttpsBackend {
    url: String,
    runtime_id: u64,
    execution_id: u64,
    #[serde(default)]
    wn3_pool: bool,
}

impl fmt::Debug for InstrumentedHttpsBackend {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("InstrumentedHttpsBackend")
            .field("url", &safe_origin(&self.url))
            .field("runtime_id", &self.runtime_id)
            .field("execution_id", &self.execution_id)
            .finish()
    }
}

impl fmt::Display for InstrumentedHttpsBackend {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "InstrumentedHttpsBackend(origin={})",
            safe_origin(&self.url)
        )
    }
}

#[typetag::serde(name = "duckice_instrumented_https")]
impl ObjectStoreBackend for InstrumentedHttpsBackend {
    fn mk_object_store(
        &self,
        settings: &Settings,
        _role: Role,
    ) -> Result<Arc<dyn object_store::ObjectStore>, StorageError> {
        let (runtime, execution) = resolve_context(self)
            .ok_or_else(|| storage_error("HTTPS transport execution is unavailable"))?;
        validate_https_url(&self.url)
            .map_err(|_| storage_error("Icechunk storage URL must use HTTPS"))?;
        let connector = InstrumentedConnector {
            runtime,
            execution,
            wn3_pool: self.wn3_pool,
        };
        let retry_timeout = connector.execution.execution_timeout;
        let store = HttpBuilder::new()
            .with_url(&self.url)
            .with_retry(object_store_retry_config(
                settings,
                connector.runtime.test_mode,
                retry_timeout,
            ))
            .with_http_connector(connector)
            .build()
            .map_err(|_| storage_error("unable to initialize HTTPS object storage"))?;
        Ok(Arc::new(store))
    }

    fn prefix(&self) -> String {
        String::new()
    }

    fn storage_info(&self) -> StorageInfo {
        StorageInfo {
            backend_type: "HTTPS",
            fields: vec![("origin", safe_origin(&self.url))],
        }
    }

    fn default_settings(&self) -> Settings {
        let Some((runtime, _)) = resolve_context(self) else {
            return Settings::default();
        };
        if runtime.test_mode {
            // The vendored Icechunk patch subtracts the first attempt from this
            // value before configuring backon, so one means zero retries.
            Settings {
                retries: Some(RetriesSettings {
                    max_tries: Some(NonZeroU16::MIN),
                    ..RetriesSettings::default()
                }),
                ..Settings::default()
            }
        } else {
            Settings::default()
        }
    }

    fn can_write(&self) -> bool {
        false
    }
}

#[derive(Debug)]
struct LimiterState {
    active: usize,
    runtime_limit: usize,
}

struct RequestPermit {
    runtime: Arc<RuntimeState>,
    execution: Arc<ExecutionState>,
    started: Instant,
    excluded_us: u64,
}

impl RequestPermit {
    fn exclude_duration(&mut self, elapsed: Duration) {
        self.excluded_us = self.excluded_us.saturating_add(duration_us(elapsed));
    }
}

impl Drop for RequestPermit {
    fn drop(&mut self) {
        let elapsed_us = duration_us(self.started.elapsed()).saturating_sub(self.excluded_us);
        self.execution
            .metrics
            .record_request_duration_us(elapsed_us);
        self.runtime.metrics.record_request_duration_us(elapsed_us);
        self.execution
            .active_requests
            .fetch_sub(1, Ordering::AcqRel);
        {
            let mut limiter = lock(&self.runtime.limiter);
            debug_assert!(limiter.active > 0);
            limiter.active = limiter.active.saturating_sub(1);
        }
        self.runtime.limiter_notify.notify_waiters();
    }
}

/// Compute `min(now + request_timeout, execution_deadline)` together with
/// whether the per-request timer (rather than the overall execution deadline)
/// is the limiting deadline.
fn bounded_request_deadline(
    request_timeout: Duration,
    execution_deadline: Instant,
) -> (Instant, bool) {
    let req_deadline = Instant::now()
        .checked_add(request_timeout)
        .unwrap_or(execution_deadline);
    if req_deadline <= execution_deadline {
        (req_deadline, true)
    } else {
        (execution_deadline, false)
    }
}

fn record_timeout(runtime: &RuntimeState, execution: &ExecutionState) {
    execution.metrics.record_timeout();
    runtime.metrics.record_timeout();
}

async fn acquire_request_permit(
    runtime: &Arc<RuntimeState>,
    execution: &Arc<ExecutionState>,
) -> Result<RequestPermit, TransportError> {
    loop {
        if execution.cancellation.is_cancelled() {
            return Err(TransportError::Cancelled);
        }
        if Instant::now() >= execution.deadline {
            return Err(TransportError::RequestTimedOut);
        }
        let notified = runtime.limiter_notify.notified();
        tokio::pin!(notified);
        {
            let mut limiter = lock(&runtime.limiter);
            if execution.cancellation.is_cancelled() {
                return Err(TransportError::Cancelled);
            }
            if Instant::now() >= execution.deadline {
                return Err(TransportError::RequestTimedOut);
            }
            let effective_limit = limiter.runtime_limit.min(execution.max_in_flight_requests);
            let exec_active = execution.active_requests.load(Ordering::Acquire) as usize;
            if limiter.active < effective_limit && exec_active < execution.max_in_flight_requests {
                limiter.active += 1;
                let runtime_active = limiter.active;
                let exec_now = execution.active_requests.fetch_add(1, Ordering::AcqRel) + 1;
                drop(limiter);
                runtime.metrics.record_peak_in_flight(runtime_active);
                execution.metrics.record_peak_in_flight(exec_now as usize);
                return Ok(RequestPermit {
                    runtime: Arc::clone(runtime),
                    execution: Arc::clone(execution),
                    started: Instant::now(),
                    excluded_us: 0,
                });
            }
            // Register the waiter while still holding the limiter mutex so no
            // concurrent release or limit increase can be missed.
            notified.as_mut().enable();
        }
        tokio::select! {
            biased;
            _ = execution.cancellation.cancelled() => return Err(TransportError::Cancelled),
            _ = sleep_until(execution.deadline) => {
                return Err(TransportError::RequestTimedOut);
            }
            _ = &mut notified => {}
        }
    }
}

#[derive(Debug)]
struct RuntimeState {
    id: u64,
    limiter: Mutex<LimiterState>,
    limiter_notify: Notify,
    test_mode: bool,
    default_max_in_flight: usize,
    request_timeout: Duration,
    execution_timeout: Duration,
    request_max_retries: usize,
    #[allow(dead_code)]
    trusted_ca_pem: Option<Arc<Vec<u8>>>,
    /// Shared pool for repository metadata, R2/S3, STAC, and GFS reads (default H2;
    /// never enables `http2_adaptive_window` to avoid Cloudflare TLS resets).
    meta_client: reqwest::Client,
    /// Shared pool for WN3 chunk transfers: HTTP/1.1 keep-alive connections
    /// avoid single-socket H2 cwnd throttling over high-RTT links.
    wn3_data_client: reqwest::Client,
    metrics: Arc<RuntimeMetrics>,
    last_query: Mutex<Option<Arc<RuntimeMetrics>>>,
}

#[derive(Debug)]
struct ExecutionState {
    id: u64,
    runtime: Arc<RuntimeState>,
    cancellation: CancellationToken,
    max_in_flight_requests: usize,
    request_timeout: Duration,
    execution_timeout: Duration,
    request_max_retries: usize,
    deadline: Instant,
    dispatch: Mutex<DispatchState>,
    last_sequence: AtomicU64,
    active_requests: AtomicU64,
    metrics: Arc<RuntimeMetrics>,
    object_cache: Mutex<Option<crate::cache::ObjectCachePolicy>>,
}

#[derive(Debug, Default)]
struct DispatchState {
    t1: Option<Instant>,
}

#[derive(Default)]
struct Registry {
    runtimes: HashMap<u64, Weak<RuntimeState>>,
    executions: HashMap<u64, Weak<ExecutionState>>,
}

impl Registry {
    fn prune(&mut self) {
        self.runtimes.retain(|_, state| state.strong_count() > 0);
        self.executions.retain(|_, state| state.strong_count() > 0);
    }
}

fn registry_lock() -> std::sync::MutexGuard<'static, Registry> {
    static REGISTRY: OnceLock<Mutex<Registry>> = OnceLock::new();
    lock(REGISTRY.get_or_init(|| Mutex::new(Registry::default())))
}

fn resolve_context(
    backend: &InstrumentedHttpsBackend,
) -> Option<(Arc<RuntimeState>, Arc<ExecutionState>)> {
    let mut registry = registry_lock();
    registry.prune();
    let runtime = registry.runtimes.get(&backend.runtime_id)?.upgrade()?;
    let execution = registry.executions.get(&backend.execution_id)?.upgrade()?;
    if execution.runtime.id != runtime.id {
        return None;
    }
    Some((runtime, execution))
}

fn allocate_id() -> u64 {
    NEXT_ID.fetch_add(1, Ordering::Relaxed)
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

fn validate_https_url(raw: &str) -> Result<Url, TransportError> {
    let url = Url::parse(raw).map_err(|_| TransportError::InvalidUrl)?;
    if url.scheme() != "https"
        || url.host_str().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url_has_userinfo(&url)
        || url.fragment().is_some()
    {
        return Err(TransportError::HttpsRequired);
    }
    Ok(url)
}

fn url_has_userinfo(url: &Url) -> bool {
    url.as_str()
        .split_once("://")
        .map(|(_, rest)| rest.split(['/', '?', '#']).next().unwrap_or_default())
        .is_some_and(|authority| authority.contains('@'))
}

fn safe_origin(raw: &str) -> String {
    Url::parse(raw)
        .map(|url| url.origin().ascii_serialization())
        .unwrap_or_else(|_| "<invalid-url>".to_owned())
}

fn storage_error(message: &'static str) -> StorageError {
    StorageError::capture(StorageErrorKind::Other(message.to_owned()))
}

fn object_store_retry_config(
    settings: &Settings,
    test_mode: bool,
    retry_timeout: Duration,
) -> RetryConfig {
    let retry = settings.retries();
    RetryConfig {
        backoff: object_store::BackoffConfig {
            init_backoff: Duration::from_millis(retry.initial_backoff_ms() as u64),
            max_backoff: Duration::from_millis(retry.max_backoff_ms() as u64),
            base: 2.0,
        },
        max_retries: if test_mode {
            0
        } else {
            retry.max_tries().get().saturating_sub(1) as usize
        },
        retry_timeout,
    }
}

fn build_reqwest_client(
    test_mode: bool,
    trusted_ca_pem: Option<&[u8]>,
    http1_only: bool,
    pool_max_idle_per_host: usize,
) -> Result<reqwest::Client, TransportError> {
    let mut builder = reqwest::Client::builder()
        // Reqwest's default retries protocol NACKs below HttpService.call,
        // where they cannot be separately admitted or sequenced.
        .retry(reqwest::retry::never())
        // Keep the service boundary authoritative for every HTTP request.
        .redirect(reqwest::redirect::Policy::none())
        .pool_max_idle_per_host(pool_max_idle_per_host);
    if http1_only {
        builder = builder.http1_only();
    }
    if test_mode || (cfg!(test) && trusted_ca_pem.is_some()) {
        builder = builder.no_proxy();
    }
    if let Some(pem) = trusted_ca_pem {
        let certs =
            reqwest::Certificate::from_pem_bundle(pem).map_err(|_| TransportError::InvalidTrustedCa)?;
        // macOS Security.framework (via rustls-platform-verifier) rejects the
        // self-signed loopback test CA when merged with tls_certs_merge; unit
        // tests always verify against the supplied root with WebPKI directly.
        builder = if test_mode || cfg!(test) {
            builder.tls_certs_only(certs)
        } else {
            builder.tls_certs_merge(certs)
        };
    }
    builder.build().map_err(|_| TransportError::RequestFailed)
}

#[derive(Debug)]
struct InstrumentedConnector {
    runtime: Arc<RuntimeState>,
    execution: Arc<ExecutionState>,
    wn3_pool: bool,
}

impl HttpConnector for InstrumentedConnector {
    fn connect(&self, _options: &ClientOptions) -> object_store::Result<HttpClient> {
        // Clone the shared Arc-backed reqwest::Client so TCP/TLS/H2 connections
        // are reused across queries and within STAC catalog discovery while
        // keeping per-execution cancellation, timeout, and semaphore gating.
        let client = if self.wn3_pool {
            self.runtime.wn3_data_client.clone()
        } else {
            self.runtime.meta_client.clone()
        };
        let inner = HttpClient::new(ReqwestHttpService { client });
        Ok(HttpClient::new(InstrumentedService {
            inner,
            runtime: Arc::clone(&self.runtime),
            execution: Arc::clone(&self.execution),
            pending_retries: Mutex::new(HashMap::new()),
        }))
    }
}

type RetryRequestKey = (http::Method, String, Option<String>);

fn is_retryable_http_status(status: http::StatusCode) -> bool {
    (status.is_server_error() && status != http::StatusCode::NOT_IMPLEMENTED)
        || status == http::StatusCode::TOO_MANY_REQUESTS
        || status == http::StatusCode::REQUEST_TIMEOUT
}

#[derive(Debug)]
struct InstrumentedService {
    inner: HttpClient,
    runtime: Arc<RuntimeState>,
    execution: Arc<ExecutionState>,
    pending_retries: Mutex<HashMap<RetryRequestKey, usize>>,
}

#[async_trait]
impl HttpService for InstrumentedService {
    async fn call(&self, request: HttpRequest) -> Result<HttpResponse, HttpError> {
        check_execution(&self.execution, self.execution.deadline)?;
        validate_request_uri(&request)?;

        let cache_policy = lock(&self.execution.object_cache).clone();
        let cache_key = if request.method() == http::Method::GET {
            cache_policy.as_ref().and_then(|policy| {
                tier2_cache_key(policy, &request)
            })
        } else {
            None
        };
        if let (Some(policy), Some(key)) = (&cache_policy, &cache_key) {
            if let Some(hit) = policy.cache.get_object(policy.max_bytes, key) {
                let mut builder = http::Response::builder().status(hit.status);
                builder = builder.header(http::header::CONTENT_LENGTH, hit.body.len());
                if let Some(v) = &hit.content_range {
                    builder = builder.header(http::header::CONTENT_RANGE, v);
                }
                if let Some(v) = &hit.content_type {
                    builder = builder.header(http::header::CONTENT_TYPE, v);
                }
                if let Some(v) = &hit.etag {
                    builder = builder.header(http::header::ETAG, v);
                }
                if let Some(v) = &hit.last_modified {
                    builder = builder.header(http::header::LAST_MODIFIED, v);
                }
                let body = http_body_util::Full::new(hit.body).map_err(|never| match never {});
                return builder
                    .body(HttpResponseBody::new(body))
                    .map_err(|_| service_error(HttpErrorKind::Unknown, "cached response build failed"));
            }
        }

        let retry_key = (!self.runtime.test_mode).then(|| {
            (
                request.method().clone(),
                request.uri().to_string(),
                request
                    .headers()
                    .get(http::header::RANGE)
                    .and_then(|v| v.to_str().ok())
                    .map(str::to_owned),
            )
        });
        if let Some(key) = &retry_key {
            let mut pending = lock(&self.pending_retries);
            if let Some(count) = pending.get_mut(key) {
                if *count > 0 {
                    *count -= 1;
                    if *count == 0 {
                        pending.remove(key);
                    }
                    drop(pending);
                    self.execution.metrics.record_retry();
                    self.runtime.metrics.record_retry();
                }
            }
        }

        // Waiting for a permit must not consume the request's own connect/header
        // timeout budget: the deadline is re-armed after admission so a queued
        // request still receives its full request_timeout (bounded by execution deadline).
        let permit = acquire_request_permit(&self.runtime, &self.execution)
            .await
            .map_err(|err| match err {
                TransportError::Cancelled => cancelled_error(),
                TransportError::RequestTimedOut => timeout_error(),
                _ => service_error(HttpErrorKind::Unknown, "HTTPS request admission failed"),
            })?;
        let (header_deadline, header_is_request_timeout) =
            bounded_request_deadline(self.execution.request_timeout, self.execution.deadline);

        // This lock is shared with cancel(): a request is sequenced either
        // before t1 or rejected after t1, at the HttpService dispatch boundary.
        let _dispatch_sequence = admit(&self.execution, header_deadline)?;
        let req_started = Instant::now();
        let response_result = tokio::select! {
            biased;
            _ = self.execution.cancellation.cancelled() => {
                Err(cancelled_error())
            }
            _ = sleep_until(header_deadline) => {
                if header_is_request_timeout {
                    record_timeout(&self.runtime, &self.execution);
                }
                Err(timeout_error())
            }
            result = self.inner.execute(request) => {
                result.map_err(|_| service_error(HttpErrorKind::Request, "HTTPS request failed"))
            }
        };
        let req_wait_us = duration_us(req_started.elapsed());
        self.execution.metrics.record_network_read_us(req_wait_us);
        self.runtime.metrics.record_network_read_us(req_wait_us);
        if let Some(key) = retry_key {
            let will_retry = match &response_result {
                Err(err) => {
                    err.kind() != HttpErrorKind::Interrupted
                        && Instant::now() < self.execution.deadline
                }
                Ok(resp) => is_retryable_http_status(resp.status()),
            };
            if will_retry {
                *lock(&self.pending_retries).entry(key).or_insert(0) += 1;
            }
        }
        let response = response_result?;

        let (parts, body) = response.into_parts();
        let timed = TimedResponseBody::new(
            body,
            permit,
            Arc::clone(&self.runtime),
            Arc::clone(&self.execution),
            self.execution.request_timeout,
            self.execution.deadline,
        );
        if let (Some(policy), Some(key)) = (cache_policy, cache_key) {
            let status = parts.status.as_u16();
            if (status == 200 || status == 206) && policy.max_bytes > 0 {
                let tier2_cap = policy
                    .max_bytes
                    .min(crate::cache::MAX_META_CACHE_BYTES)
                    .saturating_sub(
                        policy
                            .max_bytes
                            .min(crate::cache::MAX_META_CACHE_BYTES)
                            .saturating_mul(3)
                            / 8,
                    );
                let header_str = |name: http::header::HeaderName| {
                    parts
                        .headers
                        .get(name)
                        .and_then(|v| v.to_str().ok())
                        .map(str::to_owned)
                };
                let template = crate::cache::CachedHttpObject {
                    status,
                    content_range: header_str(http::header::CONTENT_RANGE),
                    content_type: header_str(http::header::CONTENT_TYPE),
                    etag: header_str(http::header::ETAG),
                    last_modified: header_str(http::header::LAST_MODIFIED),
                    body: Bytes::new(),
                };
                let caching = CachingResponseBody {
                    inner: timed,
                    policy,
                    key,
                    template,
                    acc: Vec::new(),
                    max_entry_bytes: tier2_cap.min(16 * 1024 * 1024) as usize,
                    aborted: false,
                };
                return Ok(HttpResponse::from_parts(parts, HttpResponseBody::new(caching)));
            }
        }
        Ok(HttpResponse::from_parts(parts, HttpResponseBody::new(timed)))
    }
}

fn tier2_cache_key(
    policy: &crate::cache::ObjectCachePolicy,
    request: &HttpRequest,
) -> Option<crate::cache::Tier2Key> {
    if policy.max_bytes == 0 {
        return None;
    }
    let path = request.uri().path();
    let object_key = if let Some(idx) = path.find("/snapshots/") {
        path[idx + 1..].to_owned()
    } else if let Some(idx) = path.find("/manifests/") {
        path[idx + 1..].to_owned()
    } else if path.ends_with("/repo") {
        let snap = policy.explicit_snapshot.as_ref()?;
        format!("repo@snap:{snap}")
    } else {
        return None;
    };
    let range_header = request
        .headers()
        .get(http::header::RANGE)
        .and_then(|v| v.to_str().ok())
        .map(Arc::<str>::from);
    Some(crate::cache::Tier2Key {
        repo_uri: Arc::clone(&policy.repo_uri),
        object_key: Arc::from(object_key),
        range_header,
    })
}

struct CachingResponseBody<B> {
    inner: B,
    policy: crate::cache::ObjectCachePolicy,
    key: crate::cache::Tier2Key,
    template: crate::cache::CachedHttpObject,
    acc: Vec<u8>,
    max_entry_bytes: usize,
    aborted: bool,
}

impl<B> Body for CachingResponseBody<B>
where
    B: Body<Data = Bytes, Error = HttpError> + Send + Sync + Unpin + 'static,
{
    type Data = Bytes;
    type Error = HttpError;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        let this = self.get_mut();
        match Pin::new(&mut this.inner).poll_frame(cx) {
            Poll::Ready(Some(Ok(frame))) => {
                if !this.aborted {
                    if let Some(data) = frame.data_ref() {
                        if this.acc.len().saturating_add(data.len()) <= this.max_entry_bytes {
                            this.acc.extend_from_slice(data);
                        } else {
                            this.aborted = true;
                            this.acc.clear();
                            this.acc.shrink_to_fit();
                        }
                    }
                }
                Poll::Ready(Some(Ok(frame)))
            }
            Poll::Ready(Some(Err(err))) => {
                this.aborted = true;
                this.acc.clear();
                Poll::Ready(Some(Err(err)))
            }
            Poll::Ready(None) => {
                if !this.aborted {
                    let mut obj = this.template.clone();
                    obj.body = Bytes::from(std::mem::take(&mut this.acc));
                    this.policy
                        .cache
                        .insert_object(this.policy.max_bytes, this.key.clone(), obj);
                }
                Poll::Ready(None)
            }
            Poll::Pending => Poll::Pending,
        }
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.inner.size_hint()
    }
}

#[derive(Debug)]
struct ReqwestHttpService {
    client: reqwest::Client,
}

#[async_trait]
impl HttpService for ReqwestHttpService {
    async fn call(&self, request: HttpRequest) -> Result<HttpResponse, HttpError> {
        let request = prepare_request(request)?;
        let response = self
            .client
            .execute(request)
            .await
            .map_err(|_| service_error(HttpErrorKind::Request, "HTTPS request failed"))?;
        let response: http::Response<reqwest::Body> = response.into();
        let (parts, body) = response.into_parts();
        let body =
            body.map_err(|_| service_error(HttpErrorKind::Request, "HTTPS response body failed"));
        Ok(HttpResponse::from_parts(parts, HttpResponseBody::new(body)))
    }
}

fn check_execution(execution: &ExecutionState, deadline: Instant) -> Result<(), HttpError> {
    if execution.cancellation.is_cancelled() || lock(&execution.dispatch).t1.is_some() {
        return Err(cancelled_error());
    }
    if Instant::now() >= deadline {
        return Err(timeout_error());
    }
    Ok(())
}

fn admit(execution: &ExecutionState, deadline: Instant) -> Result<u64, HttpError> {
    let dispatch = lock(&execution.dispatch);
    if dispatch.t1.is_some() || execution.cancellation.is_cancelled() {
        return Err(cancelled_error());
    }
    if Instant::now() >= deadline {
        return Err(timeout_error());
    }
    let sequence = execution.last_sequence.fetch_add(1, Ordering::AcqRel) + 1;
    drop(dispatch);
    Ok(sequence)
}

fn validate_request_uri(request: &HttpRequest) -> Result<(), HttpError> {
    let url = Url::parse(&request.uri().to_string())
        .map_err(|_| service_error(HttpErrorKind::InvalidRequest, "invalid HTTPS request URI"))?;
    if url.scheme() != "https" || url.host_str().is_none() {
        return Err(service_error(
            HttpErrorKind::InvalidRequest,
            "HTTP request URI must use HTTPS",
        ));
    }
    Ok(())
}

fn prepare_request(request: HttpRequest) -> Result<reqwest::Request, HttpError> {
    let (parts, body) = request.into_parts();
    let url = Url::parse(&parts.uri.to_string())
        .map_err(|_| service_error(HttpErrorKind::InvalidRequest, "invalid HTTPS request URI"))?;
    if url.scheme() != "https" || url.host_str().is_none() {
        return Err(service_error(
            HttpErrorKind::InvalidRequest,
            "HTTP request URI must use HTTPS",
        ));
    }
    let mut request = reqwest::Request::new(parts.method, url);
    *request.headers_mut() = parts.headers;
    if let Some(fragment) = parts.extensions.get::<UserAgentFragment>() {
        if let Ok(value) = http::HeaderValue::from_str(&fragment.0) {
            request
                .headers_mut()
                .insert(http::header::USER_AGENT, value);
        }
    } else {
        request.headers_mut().insert(
            http::header::USER_AGENT,
            http::HeaderValue::from_static(icechunk_types::user_agent_product()),
        );
    }
    *request.body_mut() = Some(reqwest::Body::wrap(body));
    Ok(request)
}

fn service_error(kind: HttpErrorKind, message: &'static str) -> HttpError {
    HttpError::new(kind, io::Error::other(message))
}

fn cancelled_error() -> HttpError {
    service_error(HttpErrorKind::Interrupted, "HTTPS request cancelled")
}

fn timeout_error() -> HttpError {
    service_error(HttpErrorKind::Timeout, "HTTPS request timed out")
}

struct TimedResponseBody<B> {
    inner: B,
    permit: Mutex<Option<RequestPermit>>,
    runtime: Arc<RuntimeState>,
    execution: Arc<ExecutionState>,
    cancellation_wait: Mutex<Pin<Box<dyn Future<Output = ()> + Send>>>,
    read_idle_timeout: Duration,
    execution_deadline: Instant,
    timeout: Mutex<Pin<Box<Sleep>>>,
    timeout_is_request: bool,
    waiting_since: Option<Instant>,
    ended: bool,
}

impl<B> fmt::Debug for TimedResponseBody<B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TimedResponseBody")
            .field("cancelled", &self.execution.cancellation.is_cancelled())
            .field("ended", &self.ended)
            .finish_non_exhaustive()
    }
}

impl<B> TimedResponseBody<B> {
    fn flush_wait(&mut self) {
        if let Some(started) = self.waiting_since.take() {
            let elapsed_us = duration_us(started.elapsed());
            self.execution.metrics.record_network_read_us(elapsed_us);
            self.runtime.metrics.record_network_read_us(elapsed_us);
        }
    }

    fn release(&self) {
        lock(&self.permit).take();
    }
}

impl<B> TimedResponseBody<B>
where
    B: Body<Data = Bytes, Error = HttpError> + Send + Sync + Unpin + 'static,
{
    fn new(
        inner: B,
        permit: RequestPermit,
        runtime: Arc<RuntimeState>,
        execution: Arc<ExecutionState>,
        read_idle_timeout: Duration,
        execution_deadline: Instant,
    ) -> Self {
        let ended = inner.is_end_stream();
        let (deadline, timeout_is_request) =
            bounded_request_deadline(read_idle_timeout, execution_deadline);
        let cancellation_wait = Box::pin(execution.cancellation.clone().cancelled_owned());
        Self {
            inner,
            permit: Mutex::new((!ended).then_some(permit)),
            runtime,
            execution,
            cancellation_wait: Mutex::new(cancellation_wait),
            read_idle_timeout,
            execution_deadline,
            timeout: Mutex::new(Box::pin(sleep_until(deadline))),
            timeout_is_request,
            waiting_since: None,
            ended,
        }
    }
}

impl<B> Drop for TimedResponseBody<B> {
    fn drop(&mut self) {
        self.flush_wait();
    }
}

impl<B> Body for TimedResponseBody<B>
where
    B: Body<Data = Bytes, Error = HttpError> + Send + Sync + Unpin + 'static,
{
    type Data = Bytes;
    type Error = HttpError;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        let this = self.get_mut();
        if this.ended {
            return Poll::Ready(None);
        }
        let cancelled = lock(&this.cancellation_wait).as_mut().poll(cx).is_ready();
        if cancelled || this.execution.cancellation.is_cancelled() {
            this.flush_wait();
            this.ended = true;
            this.release();
            return Poll::Ready(Some(Err(cancelled_error())));
        }
        if lock(&this.timeout).as_mut().poll(cx).is_ready() {
            this.flush_wait();
            if this.timeout_is_request {
                record_timeout(&this.runtime, &this.execution);
            }
            this.ended = true;
            this.release();
            return Poll::Ready(Some(Err(timeout_error())));
        }
        match Pin::new(&mut this.inner).poll_frame(cx) {
            Poll::Ready(None) => {
                this.flush_wait();
                this.ended = true;
                this.release();
                Poll::Ready(None)
            }
            Poll::Ready(Some(Err(error))) => {
                this.flush_wait();
                this.ended = true;
                this.release();
                Poll::Ready(Some(Err(service_error(
                    error.kind(),
                    "HTTPS response body failed",
                ))))
            }
            Poll::Ready(Some(Ok(frame))) => {
                this.flush_wait();
                if frame.data_ref().is_some_and(|data| !data.is_empty()) {
                    let (next_deadline, next_is_request) =
                        bounded_request_deadline(this.read_idle_timeout, this.execution_deadline);
                    this.timeout_is_request = next_is_request;
                    lock(&this.timeout).as_mut().reset(next_deadline);
                }
                Poll::Ready(Some(Ok(frame)))
            }
            Poll::Pending => {
                if this.waiting_since.is_none() {
                    this.waiting_since = Some(Instant::now());
                }
                Poll::Pending
            }
        }
    }

    fn is_end_stream(&self) -> bool {
        self.ended || self.inner.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.inner.size_hint()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TransportError {
    InvalidTimeout,
    InvalidConcurrency,
    InvalidRetryCount,
    InvalidTrustedCa,
    InvalidUrl,
    HttpsRequired,
    BackendRegistration,
    RequestFailed,
    ResponseInvalid,
    RequestTimedOut,
    Cancelled,
    HttpStatus(u16),
}

impl TransportError {
    /// Returns true only for transient network/timeout/HTTP errors safe to retry.
    pub fn is_retryable(&self) -> bool {
        matches!(
            self,
            Self::RequestFailed
                | Self::RequestTimedOut
                | Self::HttpStatus(408 | 429 | 500 | 502 | 503 | 504)
        )
    }
}

impl fmt::Display for TransportError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let message = match self {
            Self::InvalidTimeout => "transport timeouts must be non-zero and representable",
            Self::InvalidConcurrency => "max_in_flight_requests must be between 1 and 64",
            Self::InvalidRetryCount => "request_max_retries must be between 0 and 10",
            Self::InvalidTrustedCa => "invalid trusted CA certificate bundle",
            Self::InvalidUrl => "invalid storage URL",
            Self::HttpsRequired => {
                "storage URL must use HTTPS without URL credentials or a fragment"
            }
            Self::BackendRegistration => "unable to register HTTPS Icechunk backend",
            Self::RequestFailed => "HTTPS request failed",
            Self::ResponseInvalid => "HTTPS response validation failed",
            Self::RequestTimedOut => "HTTPS request timed out",
            Self::Cancelled => "HTTPS request cancelled",
            Self::HttpStatus(status) => {
                return write!(f, "HTTPS request returned HTTP status {status}")
            }
        };
        f.write_str(message)
    }
}

impl std::error::Error for TransportError {}

#[cfg(test)]
mod tests {
    use super::*;
    use icechunk::storage::Storage;
    use std::sync::atomic::AtomicUsize;
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpListener,
    };
    use tokio_rustls::{
        rustls::{
            pki_types::{pem::PemObject, CertificateDer, PrivateKeyDer},
            ServerConfig,
        },
        TlsAcceptor,
    };

    const LOCAL_CA: &str = "-----BEGIN CERTIFICATE-----\nMIIDQTCCAimgAwIBAgIUSLsvokvjhjK9WekLHxGaQKBqjXQwDQYJKoZIhvcNAQEL\nBQAwFDESMBAGA1UEAwwJMTI3LjAuMC4xMB4XDTI2MTIxNjA2MDY0OFoXDTM2MTIx\nMzA2MDY0OFowFDESMBAGA1UEAwwJMTI3LjAuMC4xMIIBIjANBgkqhkiG9w0BAQEF\nAAOCAQ8AMIIBCgKCAQEA3GBM9HHa+5zJ4QKf0dBdPbQ1yH3qSmlaTDQnLE0Wsk5K\n7C2lCounYwRrO0WwOKYpIs34kQEcLR876c+4q4BzpG/l4zPOSydKcmHCsqWWgzss\nB5F+Yxozx//TYF1SS0e4w/bJv1nE0gXsjI0Bhly2HAtMhQFRf5OnNpR2iDkMvfLX\n9Cm8vQvPwbKmkN/xY9NpS7obV3Tv5D1B537njjYCP8QG0rcz9ROPsEbu/eVlK8OW\nJg2760qvPuk9RjqCIs6Xz0R/mQJucs1xmIKDofjohpHO3y30C2ZkziPZNxxVBTF9\naZmNr/Zh3TaH+/n96IjJ+phwgRPdNvqTlUcE/5DdDQIDAQABo4GKMIGHMB0GA1Ud\nDgQWBBSOds6XVyEztTlLlCITvPiTyUKhVzAfBgNVHSMEGDAWgBSOds6XVyEztTlL\nlCITvPiTyUKhVzAPBgNVHREECDAGhwR/AAABMA8GA1UdEwEB/wQFMAMBAf8wDgYD\nVR0PAQH/BAQDAgKkMBMGA1UdJQQMMAoGCCsGAQUFBwMBMA0GCSqGSIb3DQEBCwUA\nA4IBAQCBCtct/clGAN+Gb/Q95slDPmFswPL1ZH7fQn0LTU/ibz0im3DrPINu4mL3\nQ2YwDlPTEy2+MIBVWdR8hcWgUdZJlvbzRWEBPSCh3zpgm3siMgk/1GCFvvHiK5+L\n1kC9mI7W35/mgOZf8jbVl8bV+VoRxn7g+okhttEJCoeScmLzP18BRDDs/a6MaF0z\nGxxgCbP+r8CSLsficJE+SXQCRjmsuOVwlZIU55781lvt2jZn2LWMQL9pAUp0il/e\ntvGY2U7bet4WKZqbjoDL3uvecFGGmViAA5aqz+zOyqIfnjMnejnz9eHt5W70p3mn\n4LMhk1PCNxJLDGxjoWAsN5FAPXmq\n-----END CERTIFICATE-----\n";
    const LOCAL_SERVER_CERT: &str = "-----BEGIN CERTIFICATE-----\nMIIDPjCCAiagAwIBAgIUSsI08VNR0cb5IJGgfzIuudKz3P4wDQYJKoZIhvcNAQEL\nBQAwFDESMBAGA1UEAwwJMTI3LjAuMC4xMB4XDTI2MTIxNjA2MTkwOVoXDTM2MTIx\nMzA2MTkwOVowFDESMBAGA1UEAwwJMTI3LjAuMC4xMIIBIjANBgkqhkiG9w0BAQEF\nAAOCAQ8AMIIBCgKCAQEArGtOmHmF1dRLG6U6IH5ez7mYOTinMo6xl3JYIjJrp5Ws\nOz2HY6UpRY+ZCRDAcXW6NFABRuC6wq3XDtBvSVSUp+5NvUAlTIK4Zd5U1hcLuCMV\nWbncj3VlsE9K/cj6/EmT6OFsJRrtrL56TceF1e1L2sQT/U0hEXJiJhb0pPBemSQ0\ntu7wG/wR753n4GF7p3z2iOyaHhB6mEx6lltX2kjR/lBr6lD2Vnek5OAQCyIg7E+M\nutaDwdnogme1lmXGek7fdPYy3xsHdqHRlKrul/a6911KP7a0oZYEBEh5DWgWRpXO\nm+TXVXi9WjcH5tXNmAPBXghSRPuGNGZeuR5jgcStkwIDAQABo4GHMIGEMA8GA1Ud\nEQQIMAaHBH8AAAEwDAYDVR0TAQH/BAIwADAOBgNVHQ8BAf8EBAMCBaAwEwYDVR0l\nBAwwCgYIKwYBBQUHAwEwHQYDVR0OBBYEFAf1nqo9Uom1ny4ugmO9ZwLvrjrPMB8G\nA1UdIwQYMBaAFI52zpdXITO1OUuUIhO8+JPJQqFXMA0GCSqGSIb3DQEBCwUAA4IB\nAQCmBdNX4cGqg+fMS9uN0766kP7cmsXCEEuxCFCT4lXU6w+JyIziyQO0H0fbH/1X\nlgLrScTqtGBwPS6eGUy3951Y8aY3x3wXC8ym1/mpbzkMvKMjCk1HPf4L1NEWuIx/\ndRIdOkDZMh3c0cQZ2g3bidOu3O3hQPtYMoWluycXK8znvPVX5asCy0BXiJ+WZtjh\nQaE7c3d00X7i8lGaYJcSwotCPXpDlSh9Z6+1wKgh4bHbWS2le0qqgmNjs9jel7l1\n44NoXUoOE/7fBsKAaqOMMZqPdiEZ69WI1AqwPsIcYog4JTqRbabUrQzH5G3y5t2b\nOVZgV+erCUTgU69sUFXDUpgD\n-----END CERTIFICATE-----\n";
    const LOCAL_KEY: &str = "-----BEGIN PRIVATE KEY-----\nMIIEvQIBADANBgkqhkiG9w0BAQEFAASCBKcwggSjAgEAAoIBAQCsa06YeYXV1Esb\npTogfl7PuZg5OKcyjrGXclgiMmunlaw7PYdjpSlFj5kJEMBxdbo0UAFG4LrCrdcO\n0G9JVJSn7k29QCVMgrhl3lTWFwu4IxVZudyPdWWwT0r9yPr8SZPo4WwlGu2svnpN\nx4XV7UvaxBP9TSERcmImFvSk8F6ZJDS27vAb/BHvnefgYXunfPaI7JoeEHqYTHqW\nW1faSNH+UGvqUPZWd6Tk4BALIiDsT4y61oPB2eiCZ7WWZcZ6Tt909jLfGwd2odGU\nqu6X9rr3XUo/trShlgQESHkNaBZGlc6b5NdVeL1aNwfm1c2YA8FeCFJE+4Y0Zl65\nHmOBxK2TAgMBAAECggEAGykC23/2djBCmJtBedGOS+NCOG6qiotHLG0wYaABrLIm\nIbrX3fmBc9oNUwvsKgilNA0PoRj7h86XRwJ3KrJZLHmcjghRwn4BCthSvYV/LMV8\nsoKrB3+IbOqWDJOhUyagAcT+InuIdHgY5LGzwnbmm70xd5WzyioeOJPQe+mlbTKw\nBkQuR9BBHOFt3Dw5lfrj7HeJdlM+j7IIkgffSB/JfVkeGTWEBd7RFQ3/SCyXhRGC\neTJDn9G5mXkwEitN76UMVAx6svRZUYkq1adEP4SxyIPW61UsGhzJ5/uFAFXTd7mA\nFZbJpj1isy//uy3+mnAQ4h/APdtdUi4wIJ9vpuZ42QKBgQDn5x+jFp3bYZLD+iD4\nZzYXHq+NSjSx5W2p/0PTTc/hJ/g3LsdoM5F9napX8OO4cQvDRyAI0bYTOJrNb0zF\nA8d9WldyefAjqUlIGaBjERVJOIzkiVnOgatTvz8grQMx29NtKWvOW9SIQH36ximT\n19VHgIE3kTIPDZgxtjbzJ9H6pQKBgQC+VdniUWROjBAU0poiiUKifteKI/YdBQSE\nS5j+ZRnJRhl/tBly39nScPM8vVCGrTbaorf49u8eu7VYFmqPzSFGyHq6KQhdeCFF\nX/n5e90fQXsZnPfUnFP2FpjSxZR7u8xHkJJdIwcErGpHvoXxnNZBZ72uvGSmv8J0\nn2UKAy/p1wKBgGXlC+Wg/mNykAZEVVBQKVgnR4ORY233HSRg4PBrdDe+VDYK+9sx\nLXBAYqSZV7WnFkALdGvrmVEAwiQaD2VRr8nIdDv8kCNbMrPXbr2Yt/2gN2gDYc52\n80ys75Pv8UNrD48bcB8QAmaLz87sW0B2yWPNdvlvdstecc0F/0b/7CdxAoGAROou\nvsv7hpkeBXwPhOuv7cgBYKoOpYk4jnIUzh9rC75O4zchc79rTc/JsjdVnb2/u7/o\n3sMB513NljxfjvuVzdwu25KZzcX+PfE3QEbB1FxQJwD3lsqXd+XMpZwWXAquN0c4\nR3K0StPmk11/f/DqfroCKu9Zfiq2TKWd3tcylPcCgYEAgOzMuVPxtvQRG1GcclBZ\nRvVsz5f5tZOEB94iL6KNZCc3bGCWSJJPSBSOa3aQ98wgWKDqxicrunnRXfm6SsDa\nxClhUpggufAnqcFLb0MiCSBAXqBI9JavKjAzGXPlkK2o6EvlwfcP5JbBW13oE1Qi\nnLJa03efVIE5uwfl05POYjE=\n-----END PRIVATE KEY-----\n";

    #[derive(Debug)]
    struct RecordingService {
        calls: Arc<AtomicUsize>,
        response: Mutex<Option<HttpResponse>>,
    }

    #[async_trait]
    impl HttpService for RecordingService {
        async fn call(&self, _request: HttpRequest) -> Result<HttpResponse, HttpError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            lock(&self.response)
                .take()
                .ok_or_else(|| service_error(HttpErrorKind::Unknown, "no test response"))
        }
    }

    fn instrumented_service(
        runtime: &TransportRuntime,
        execution: &ExecutionContext,
        response: HttpResponse,
    ) -> (InstrumentedService, Arc<AtomicUsize>) {
        let calls = Arc::new(AtomicUsize::new(0));
        (
            InstrumentedService {
                inner: HttpClient::new(RecordingService {
                    calls: Arc::clone(&calls),
                    response: Mutex::new(Some(response)),
                }),
                runtime: Arc::clone(&runtime.inner),
                execution: Arc::clone(&execution.inner),
                pending_retries: Mutex::new(HashMap::new()),
            },
            calls,
        )
    }

    fn test_request() -> HttpRequest {
        http::Request::builder()
            .uri("https://example.test/object")
            .body(object_store::client::HttpRequestBody::empty())
            .unwrap()
    }

    fn ok_response() -> HttpResponse {
        http::Response::builder()
            .status(http::StatusCode::OK)
            .body(HttpResponseBody::from(Bytes::from_static(b"payload")))
            .unwrap()
    }

    #[derive(Debug)]
    struct PendingBody;

    impl Body for PendingBody {
        type Data = Bytes;
        type Error = HttpError;

        fn poll_frame(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
        ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
            Poll::Pending
        }

        fn is_end_stream(&self) -> bool {
            false
        }

        fn size_hint(&self) -> SizeHint {
            SizeHint::default()
        }
    }

    #[test]
    fn wn3_virtual_keys_stay_under_the_fixed_https_prefix() {
        let key =
            "weathernext_3_0_0_statistics/zarr/2024/6hr_inits.zarr/wind_speed_10m_mean/c/0/1/0/0";
        assert_eq!(wn3_chunk_key(&format!("{WN3_CHUNK_PREFIX}{key}")).unwrap(), key);
        for url in [
            "http://wn.dynamical.org/chunks/x",
            "https://wn.dynamical.org.example/chunks/x",
            "https://user@wn.dynamical.org/chunks/x",
            "https://wn.dynamical.org:8080/chunks/x",
            "https://wn.dynamical.org/chunks-more/x",
            "https://wn.dynamical.org/chunks/",
            "https://wn.dynamical.org/chunks//other.test/x",
            "https://wn.dynamical.org/chunks/../escape",
            "https://wn.dynamical.org/chunks/a/%2e%2e/escape",
            "https://wn.dynamical.org/chunks/a%252f..%252fescape",
            "https://wn.dynamical.org/chunks/x?token=secret",
            "https://wn.dynamical.org/chunks/x#fragment",
        ] {
            let error = wn3_chunk_key(url).unwrap_err().to_string();
            assert!(!error.contains("secret"));
        }
        assert_eq!(
            parse_http_date_epoch_secs("Sun, 06 Nov 1994 08:49:37 GMT"),
            Some(784_111_777)
        );
        assert_eq!(parse_http_date_epoch_secs("Thu, 01 Jan 1970 00:00:00 GMT"), None);
    }

    #[tokio::test]
    async fn wn3_direct_stream_enforces_no_redirects_checksum_truncation_and_cancel() {
        use icechunk::storage::ETag;

        let cert = CertificateDer::from_pem_slice(LOCAL_SERVER_CERT.as_bytes()).unwrap();
        let key = PrivateKeyDer::from_pem_slice(LOCAL_KEY.as_bytes()).unwrap();
        let server_config = ServerConfig::builder()
            .with_no_client_auth()
            .with_single_cert(vec![cert], key)
            .unwrap();
        let acceptor = TlsAcceptor::from(Arc::new(server_config));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            for mode in ["redirect", "ok", "bad_etag", "truncated"] {
                let (stream, _) = listener.accept().await.unwrap();
                let mut stream = acceptor.accept(stream).await.unwrap();
                let mut request = Vec::new();
                while !request.ends_with(b"\r\n\r\n") {
                    request.push(stream.read_u8().await.unwrap());
                }
                let headers = String::from_utf8(request).unwrap().to_ascii_lowercase();
                assert!(headers.contains("range: bytes=2-4\r\n"));
                assert!(!headers.contains("authorization:"));
                let response = match mode {
                    "redirect" => format!("HTTP/1.1 302 Found\r\nLocation: https://{address}/escape\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"),
                    "ok" => "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes 2-4/9\r\nContent-Length: 3\r\nETag: \"v1\"\r\nConnection: close\r\n\r\ncde".to_owned(),
                    "bad_etag" => "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes 2-4/9\r\nContent-Length: 3\r\nETag: \"v2\"\r\nConnection: close\r\n\r\ncde".to_owned(),
                    _ => "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes 2-4/9\r\nContent-Length: 3\r\nETag: \"v1\"\r\nConnection: close\r\n\r\ncd".to_owned(),
                };
                stream.write_all(response.as_bytes()).await.unwrap();
                let _ = stream.shutdown().await;
            }
        });

        let runtime =
            TransportRuntime::new(TransportConfig::for_tests(LOCAL_CA.as_bytes().to_vec()))
                .unwrap();
        let execution = runtime.start_execution().unwrap();
        let local_url = format!("https://{address}/chunks/a.zarr/c/0");
        assert!(open_wn3_chunk_stream("https://other.test/chunks/a", &(2..5), None, &execution)
            .await
            .is_err());
        assert!(open_wn3_chunk_stream(
            &format!("{WN3_CHUNK_PREFIX}a"),
            &(0..128 * 1024 * 1024),
            None,
            &execution
        )
        .await
        .is_err());
        assert_eq!(execution.last_dispatch_sequence(), 0);
        // 302 redirect is never followed.
        assert!(matches!(
            open_wn3_range_at(&local_url, &(2..5), None, &execution).await,
            Err(TransportError::HttpStatus(302))
        ));
        let checksum = Checksum::ETag(ETag("v1".into()));
        let (mut stream, _) =
            open_wn3_range_at(&local_url, &(2..5), Some(&checksum), &execution)
                .await
                .unwrap();
        let mut out = Vec::new();
        while let Some(chunk) = stream.next_chunk().await.unwrap() {
            out.extend_from_slice(&chunk);
        }
        assert_eq!(out, b"cde");
        // Mismatched ETag fails before body read.
        assert!(open_wn3_range_at(&local_url, &(2..5), Some(&checksum), &execution)
            .await
            .is_err());
        // Truncated body fails at EOF and releases permit.
        let (mut trunc, _) =
            open_wn3_range_at(&local_url, &(2..5), Some(&checksum), &execution)
                .await
                .unwrap();
        let mut saw_err = false;
        loop {
            match trunc.next_chunk().await {
                Ok(Some(_)) => {}
                Ok(None) => break,
                Err(_) => {
                    saw_err = true;
                    break;
                }
            }
        }
        assert!(saw_err);
        server.await.unwrap();
        execution.cancel();
        assert!(matches!(
            open_wn3_range_at(&local_url, &(2..5), None, &execution).await,
            Err(TransportError::Cancelled)
        ));
        assert_eq!(runtime.active_requests(), 0);
    }

    #[tokio::test]
    async fn wn3_split_range_writes_disjoint_uninit_buffer_and_validates_etag() {
        use icechunk::storage::ETag;
        use tokio::sync::Barrier;

        let total_len = 256 * 1024usize;
        let payload: Vec<u8> = (0..total_len).map(|i| (i % 251) as u8).collect();
        let cert = CertificateDer::from_pem_slice(LOCAL_SERVER_CERT.as_bytes()).unwrap();
        let key = PrivateKeyDer::from_pem_slice(LOCAL_KEY.as_bytes()).unwrap();
        let server_config = ServerConfig::builder()
            .with_no_client_auth()
            .with_single_cert(vec![cert], key)
            .unwrap();
        let acceptor = TlsAcceptor::from(Arc::new(server_config));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let shared_payload = Arc::new(payload.clone());
        let server = tokio::spawn(async move {
            for mismatch_etag in [false, true] {
                let barrier = Arc::new(Barrier::new(2));
                let mut tasks = tokio::task::JoinSet::new();
                for idx in 0..2 {
                    let (stream, _) = listener.accept().await.unwrap();
                    let acceptor = acceptor.clone();
                    let barrier = Arc::clone(&barrier);
                    let payload = Arc::clone(&shared_payload);
                    tasks.spawn(async move {
                        let mut stream = acceptor.accept(stream).await.unwrap();
                        let mut request = Vec::new();
                        while !request.ends_with(b"\r\n\r\n") {
                            request.push(stream.read_u8().await.unwrap());
                        }
                        let headers = String::from_utf8(request).unwrap().to_ascii_lowercase();
                        let line = headers
                            .lines()
                            .find_map(|l| l.strip_prefix("range: bytes="))
                            .unwrap();
                        let (s, e) = line.trim().split_once('-').unwrap();
                        let start: usize = s.parse().unwrap();
                        let end: usize = e.parse().unwrap();
                        let _ = tokio::time::timeout(Duration::from_secs(3), barrier.wait())
                            .await
                            .expect("split range requests must run concurrently");
                        let etag = if mismatch_etag && idx == 1 {
                            "\"v2\""
                        } else {
                            "\"v1\""
                        };
                        let slice = &payload[start..=end];
                        let header = format!(
                            "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes {start}-{end}/{}\r\nContent-Length: {}\r\nETag: {etag}\r\nConnection: close\r\n\r\n",
                            payload.len(),
                            slice.len()
                        );
                        stream.write_all(header.as_bytes()).await.unwrap();
                        stream.write_all(slice).await.unwrap();
                        let _ = stream.shutdown().await;
                    });
                }
                while let Some(res) = tasks.join_next().await {
                    res.unwrap();
                }
            }
        });

        let runtime =
            TransportRuntime::new(TransportConfig::for_tests(LOCAL_CA.as_bytes().to_vec()))
                .unwrap();
        let execution = runtime.start_execution().unwrap();
        let url = format!("https://{address}/chunks/a.zarr/c/0");
        let checksum = Checksum::ETag(ETag("v1".into()));
        let bytes = fetch_wn3_split_at(&url, &(0..total_len as u64), Some(&checksum), 2, &execution)
            .await
            .unwrap();
        assert_eq!(&bytes[..], &payload[..]);
        assert!(
            fetch_wn3_split_at(&url, &(0..total_len as u64), Some(&checksum), 2, &execution)
                .await
                .is_err()
        );
        server.await.unwrap();
        assert_eq!(runtime.active_requests(), 0);
    }

    #[test]
    fn validates_https_and_redacts_urls_in_storage_diagnostics() {
        assert!(matches!(
            validate_https_url("http://example.test/repo"),
            Err(TransportError::HttpsRequired)
        ));
        assert!(matches!(
            validate_https_url("https://user:pass@example.test/repo"),
            Err(TransportError::HttpsRequired)
        ));
        assert!(validate_https_url("https://example.test/repo?token=secret").is_ok());
        assert_eq!(
            safe_origin("https://user:pass@example.test/repo?token=secret"),
            "https://example.test"
        );
    }

    #[test]
    fn test_mode_disables_object_store_retries_and_icechunk_chunk_retry_budget() {
        let runtime = TransportRuntime::new(TransportConfig {
            test_mode: true,
            ..TransportConfig::default()
        })
        .unwrap();
        let execution = runtime.start_execution().unwrap();
        let storage = new_https_storage("https://example.test/repository", &execution).unwrap();
        let settings = Settings::default();
        assert_eq!(
            object_store_retry_config(&settings, true, DEFAULT_EXECUTION_TIMEOUT).max_retries,
            0
        );
        assert_eq!(
            object_store_retry_config(&settings, false, DEFAULT_EXECUTION_TIMEOUT).max_retries,
            9
        );

        let value = serde_json::to_value(storage).unwrap();
        assert_eq!(
            value["backend"]["object_store_provider_type"],
            "duckice_instrumented_https"
        );
        let settings = InstrumentedHttpsBackend {
            url: "https://example.test/repository".to_owned(),
            runtime_id: runtime.inner.id,
            execution_id: execution.inner.id,
            wn3_pool: false,
        }
        .default_settings();
        assert_eq!(settings.retries().max_tries(), NonZeroU16::MIN);
        assert_eq!(runtime.active_requests(), 0);
    }

    #[tokio::test]
    async fn semaphore_permit_lives_until_response_body_eof() {
        let runtime = TransportRuntime::new(TransportConfig {
            test_mode: true,
            ..TransportConfig::default()
        })
        .unwrap();
        let execution = runtime.start_execution().unwrap();
        let (service, calls) = instrumented_service(&runtime, &execution, ok_response());
        let response = service.call(test_request()).await.unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(runtime.active_requests(), 1);
        assert_eq!(
            response.into_body().bytes().await.unwrap(),
            Bytes::from_static(b"payload")
        );
        assert_eq!(runtime.active_requests(), 0);
        assert_eq!(execution.last_dispatch_sequence(), 1);
    }

    #[tokio::test]
    async fn cancellation_while_waiting_for_admission_sends_no_request() {
        let runtime = TransportRuntime::new(TransportConfig {
            test_mode: true,
            ..TransportConfig::default()
        })
        .unwrap();
        let execution = runtime.start_execution().unwrap();
        let holder = runtime.start_execution().unwrap();
        let mut _all_permits = Vec::new();
        for _ in 0..DEFAULT_MAX_IN_FLIGHT_REQUESTS {
            _all_permits.push(acquire_request_permit(&runtime.inner, &holder.inner).await.unwrap());
        }
        let (service, calls) = instrumented_service(&runtime, &execution, ok_response());
        let task = tokio::spawn(async move { service.call(test_request()).await });
        tokio::task::yield_now().await;
        let t1 = execution.cancel();
        assert_eq!(execution.t1(), Some(t1));
        assert!(task.await.unwrap().is_err());
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        assert_eq!(execution.last_dispatch_sequence(), 0);
    }

    #[tokio::test]
    async fn cancellation_during_body_stream_releases_permit_and_is_redacted() {
        let runtime = TransportRuntime::new(TransportConfig {
            test_mode: true,
            ..TransportConfig::default()
        })
        .unwrap();
        let execution = runtime.start_execution().unwrap();
        let (service, _) = instrumented_service(&runtime, &execution, ok_response());
        let response = service.call(test_request()).await.unwrap();
        assert_eq!(runtime.active_requests(), 1);
        execution.cancel();
        let error = response.into_body().bytes().await.unwrap_err();
        assert!(!error.to_string().contains("example.test"));
        assert_eq!(runtime.active_requests(), 0);
    }

    #[tokio::test]
    async fn streaming_idle_timeout_resets_across_chunks_and_decode_pauses() {
        let cert = CertificateDer::from_pem_slice(LOCAL_SERVER_CERT.as_bytes()).unwrap();
        let key = PrivateKeyDer::from_pem_slice(LOCAL_KEY.as_bytes()).unwrap();
        let server_config = ServerConfig::builder()
            .with_no_client_auth()
            .with_single_cert(vec![cert], key)
            .unwrap();
        let acceptor = TlsAcceptor::from(Arc::new(server_config));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut stream = acceptor.accept(stream).await.unwrap();
            let mut req = Vec::new();
            while !req.ends_with(b"\r\n\r\n") {
                req.push(stream.read_u8().await.unwrap());
            }
            stream
                .write_all(
                    b"HTTP/1.1 206 Partial Content\r\nContent-Range: bytes 0-5/6\r\nContent-Length: 6\r\nConnection: close\r\n\r\n",
                )
                .await
                .unwrap();
            for chunk in [b"ab", b"cd", b"ef"] {
                tokio::time::sleep(Duration::from_millis(80)).await;
                stream.write_all(chunk).await.unwrap();
                stream.flush().await.unwrap();
            }
            let _ = stream.shutdown().await;
        });

        let runtime =
            TransportRuntime::new(TransportConfig::for_tests(LOCAL_CA.as_bytes().to_vec()))
                .unwrap();
        let execution = runtime
            .start_execution_with_options(ExecutionOptions {
                request_timeout: Duration::from_millis(160),
                execution_timeout: Duration::from_secs(5),
                max_in_flight_requests: 4,
                request_max_retries: 0,
            })
            .unwrap();
        let url = format!("https://{address}/chunks/a.zarr/c/0");
        let (mut stream, _) = open_wn3_range_at(&url, &(0..6), None, &execution)
            .await
            .unwrap();
        let mut out = Vec::new();
        let mut chunks_seen = 0usize;
        while let Some(chunk) = stream.next_chunk().await.unwrap() {
            if !chunk.is_empty() {
                out.extend_from_slice(&chunk);
                chunks_seen += 1;
                if chunks_seen == 1 {
                    // Simulate caller-side Zstd decode wait longer than request_timeout.
                    tokio::time::sleep(Duration::from_millis(220)).await;
                }
            }
        }
        server.await.unwrap();
        assert_eq!(out, b"abcdef");
        assert_eq!(execution.stats_snapshot().request_timeout_count, 0);
        assert_eq!(execution.stats_snapshot().peak_in_flight_requests, 1);
        assert!(
            execution.stats_snapshot().max_request_duration_ms < 200,
            "caller decode pause must not inflate max_request_duration_ms: {:?}",
            execution.stats_snapshot()
        );
        assert_eq!(runtime.active_requests(), 0);
    }

    #[tokio::test]
    async fn streaming_idle_timeout_fires_on_stalled_body_and_records_metrics() {
        let cert = CertificateDer::from_pem_slice(LOCAL_SERVER_CERT.as_bytes()).unwrap();
        let key = PrivateKeyDer::from_pem_slice(LOCAL_KEY.as_bytes()).unwrap();
        let server_config = ServerConfig::builder()
            .with_no_client_auth()
            .with_single_cert(vec![cert], key)
            .unwrap();
        let acceptor = TlsAcceptor::from(Arc::new(server_config));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let release = Arc::new(tokio::sync::Notify::new());
        let server_release = Arc::clone(&release);
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut stream = acceptor.accept(stream).await.unwrap();
            let mut req = Vec::new();
            while !req.ends_with(b"\r\n\r\n") {
                req.push(stream.read_u8().await.unwrap());
            }
            stream
                .write_all(
                    b"HTTP/1.1 206 Partial Content\r\nContent-Range: bytes 0-3/4\r\nContent-Length: 4\r\nConnection: close\r\n\r\na",
                )
                .await
                .unwrap();
            stream.flush().await.unwrap();
            server_release.notified().await;
            let _ = stream.shutdown().await;
        });

        let runtime =
            TransportRuntime::new(TransportConfig::for_tests(LOCAL_CA.as_bytes().to_vec()))
                .unwrap();
        let execution = runtime
            .start_execution_with_options(ExecutionOptions {
                request_timeout: Duration::from_millis(80),
                execution_timeout: Duration::from_secs(5),
                max_in_flight_requests: 4,
                request_max_retries: 0,
            })
            .unwrap();
        let url = format!("https://{address}/chunks/a.zarr/c/0");
        let (mut stream, _) = open_wn3_range_at(&url, &(0..4), None, &execution)
            .await
            .unwrap();
        let first = stream.next_chunk().await.unwrap().unwrap();
        assert_eq!(&first[..], b"a");
        let err = stream.next_chunk().await.unwrap_err();
        release.notify_waiters();
        server.await.unwrap();
        assert_eq!(err, TransportError::RequestTimedOut);
        assert_eq!(execution.stats_snapshot().request_timeout_count, 1);
        assert!(execution.stats_snapshot().network_read_ms >= 50);
        assert!(execution.stats_snapshot().max_request_duration_ms >= 50);
        assert_eq!(runtime.active_requests(), 0);
    }

    #[tokio::test]
    async fn timed_response_body_idle_timeout_ignores_empty_frames() {
        struct ScriptedBody {
            steps: Vec<(Duration, Option<Frame<Bytes>>)>,
            idx: usize,
            sleep: Option<Pin<Box<Sleep>>>,
        }

        impl Body for ScriptedBody {
            type Data = Bytes;
            type Error = HttpError;

            fn poll_frame(
                self: Pin<&mut Self>,
                cx: &mut Context<'_>,
            ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
                let this = self.get_mut();
                if this.idx >= this.steps.len() {
                    return Poll::Ready(None);
                }
                let delay = this.steps[this.idx].0;
                if this.sleep.is_none() {
                    this.sleep = Some(Box::pin(sleep_until(Instant::now() + delay)));
                }
                if this.sleep.as_mut().unwrap().as_mut().poll(cx).is_pending() {
                    return Poll::Pending;
                }
                this.sleep = None;
                let frame = this.steps[this.idx].1.take();
                this.idx += 1;
                Poll::Ready(frame.map(Ok))
            }

            fn is_end_stream(&self) -> bool {
                self.idx >= self.steps.len()
            }

            fn size_hint(&self) -> SizeHint {
                SizeHint::default()
            }
        }

        let runtime = TransportRuntime::new(TransportConfig {
            test_mode: true,
            request_timeout: Duration::from_millis(90),
            ..TransportConfig::default()
        })
        .unwrap();
        let execution = runtime.start_execution().unwrap();
        let ok_body = ScriptedBody {
            steps: vec![
                (Duration::from_millis(55), Some(Frame::data(Bytes::from_static(b"hi")))),
                (Duration::from_millis(55), Some(Frame::data(Bytes::from_static(b"!")))),
            ],
            idx: 0,
            sleep: None,
        };
        let (service, _) = instrumented_service(
            &runtime,
            &execution,
            http::Response::new(HttpResponseBody::new(ok_body)),
        );
        let resp = service.call(test_request()).await.unwrap();
        assert_eq!(resp.into_body().bytes().await.unwrap(), Bytes::from_static(b"hi!"));
        assert_eq!(execution.stats_snapshot().request_timeout_count, 0);

        let empty_body = ScriptedBody {
            steps: vec![
                (Duration::from_millis(40), Some(Frame::data(Bytes::new()))),
                (Duration::from_millis(40), Some(Frame::data(Bytes::new()))),
                (Duration::from_millis(40), Some(Frame::data(Bytes::from_static(b"late")))),
            ],
            idx: 0,
            sleep: None,
        };
        let exec2 = runtime.start_execution().unwrap();
        let (service2, _) = instrumented_service(
            &runtime,
            &exec2,
            http::Response::new(HttpResponseBody::new(empty_body)),
        );
        let resp2 = service2.call(test_request()).await.unwrap();
        let err = resp2.into_body().bytes().await.unwrap_err();
        assert!(err.to_string().contains("timed out"));
        assert_eq!(exec2.stats_snapshot().request_timeout_count, 1);
        assert_eq!(runtime.active_requests(), 0);
    }

    #[tokio::test]
    async fn dynamic_max_in_flight_limits_and_raises_runtime_concurrency() {
        let cert = CertificateDer::from_pem_slice(LOCAL_SERVER_CERT.as_bytes()).unwrap();
        let key = PrivateKeyDer::from_pem_slice(LOCAL_KEY.as_bytes()).unwrap();
        let server_config = ServerConfig::builder()
            .with_no_client_auth()
            .with_single_cert(vec![cert], key)
            .unwrap();
        let acceptor = TlsAcceptor::from(Arc::new(server_config));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let active = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));
        let server_active = Arc::clone(&active);
        let server_peak = Arc::clone(&peak);
        let server = tokio::spawn(async move {
            let mut tasks = tokio::task::JoinSet::new();
            for _ in 0..10 {
                let (stream, _) = listener.accept().await.unwrap();
                let acceptor = acceptor.clone();
                let active = Arc::clone(&server_active);
                let peak = Arc::clone(&server_peak);
                tasks.spawn(async move {
                    let mut stream = acceptor.accept(stream).await.unwrap();
                    let mut req = Vec::new();
                    while !req.ends_with(b"\r\n\r\n") {
                        req.push(stream.read_u8().await.unwrap());
                    }
                    let now = active.fetch_add(1, Ordering::AcqRel) + 1;
                    peak.fetch_max(now, Ordering::AcqRel);
                    tokio::time::sleep(Duration::from_millis(80)).await;
                    stream
                        .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok")
                        .await
                        .unwrap();
                    let _ = stream.shutdown().await;
                    active.fetch_sub(1, Ordering::AcqRel);
                });
            }
            while let Some(res) = tasks.join_next().await {
                res.unwrap();
            }
        });

        let runtime =
            TransportRuntime::new(TransportConfig::for_tests(LOCAL_CA.as_bytes().to_vec()))
                .unwrap();
        assert!(matches!(
            runtime.start_execution_with_options(ExecutionOptions {
                request_timeout: Duration::from_secs(1),
                execution_timeout: Duration::from_secs(5),
                max_in_flight_requests: 0,
                request_max_retries: 0,
            }),
            Err(TransportError::InvalidConcurrency)
        ));
        assert!(matches!(
            runtime.start_execution_with_options(ExecutionOptions {
                request_timeout: Duration::from_secs(1),
                execution_timeout: Duration::from_secs(5),
                max_in_flight_requests: 65,
                request_max_retries: 0,
            }),
            Err(TransportError::InvalidConcurrency)
        ));
        assert!(matches!(
            runtime.start_execution_with_options(ExecutionOptions {
                request_timeout: Duration::from_secs(1),
                execution_timeout: Duration::from_secs(5),
                max_in_flight_requests: 4,
                request_max_retries: 11,
            }),
            Err(TransportError::InvalidRetryCount)
        ));

        let url = format!("https://{address}/ok");
        let exec_low = runtime
            .start_execution_with_options(ExecutionOptions {
                request_timeout: Duration::from_secs(5),
                execution_timeout: Duration::from_secs(10),
                max_in_flight_requests: 2,
                request_max_retries: 0,
            })
            .unwrap();
        let mut set = tokio::task::JoinSet::new();
        for _ in 0..4 {
            let url = url.clone();
            let exec = exec_low.clone();
            set.spawn(async move { https_get(&url, &exec).await.unwrap() });
        }
        while let Some(res) = set.join_next().await {
            assert_eq!(res.unwrap(), b"ok");
        }
        assert!(peak.load(Ordering::Acquire) <= 2);
        assert_eq!(exec_low.stats_snapshot().peak_in_flight_requests, 2);

        peak.store(0, Ordering::Release);
        let exec_high = runtime
            .start_execution_with_options(ExecutionOptions {
                request_timeout: Duration::from_secs(5),
                execution_timeout: Duration::from_secs(10),
                max_in_flight_requests: 4,
                request_max_retries: 0,
            })
            .unwrap();
        for _ in 0..6 {
            let url = url.clone();
            let exec = exec_high.clone();
            set.spawn(async move { https_get(&url, &exec).await.unwrap() });
        }
        while let Some(res) = set.join_next().await {
            assert_eq!(res.unwrap(), b"ok");
        }
        server.await.unwrap();
        assert!(peak.load(Ordering::Acquire) >= 3 && peak.load(Ordering::Acquire) <= 4);
        assert!(exec_high.stats_snapshot().peak_in_flight_requests <= 4);
        let (rt_stats, last_stats) = runtime.stats_snapshot();
        assert_eq!(last_stats, exec_high.stats_snapshot());
        assert_eq!(rt_stats.peak_in_flight_requests, last_stats.peak_in_flight_requests);
        assert_eq!(runtime.active_requests(), 0);
    }

    #[tokio::test]
    async fn wn3_split_range_retries_transient_errors_only() {
        use icechunk::storage::ETag;

        let cert = CertificateDer::from_pem_slice(LOCAL_SERVER_CERT.as_bytes()).unwrap();
        let key = PrivateKeyDer::from_pem_slice(LOCAL_KEY.as_bytes()).unwrap();
        let server_config = ServerConfig::builder()
            .with_no_client_auth()
            .with_single_cert(vec![cert], key)
            .unwrap();
        let acceptor = TlsAcceptor::from(Arc::new(server_config));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            for mode in ["503", "truncated", "ok", "bad_etag"] {
                let (stream, _) = listener.accept().await.unwrap();
                let mut stream = acceptor.accept(stream).await.unwrap();
                let mut req = Vec::new();
                while !req.ends_with(b"\r\n\r\n") {
                    req.push(stream.read_u8().await.unwrap());
                }
                let response = match mode {
                    "503" => "HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                    "truncated" => "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes 0-3/4\r\nContent-Length: 4\r\nETag: \"v1\"\r\nConnection: close\r\n\r\nab",
                    "ok" => "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes 0-3/4\r\nContent-Length: 4\r\nETag: \"v1\"\r\nConnection: close\r\n\r\nabcd",
                    _ => "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes 0-3/4\r\nContent-Length: 4\r\nETag: \"v2\"\r\nConnection: close\r\n\r\nabcd",
                };
                stream.write_all(response.as_bytes()).await.unwrap();
                let _ = stream.shutdown().await;
            }
        });

        let runtime = TransportRuntime::new(TransportConfig {
            test_mode: false,
            trusted_ca_pem: Some(LOCAL_CA.as_bytes().to_vec()),
            ..TransportConfig::default()
        })
        .unwrap();
        let url = format!("https://{address}/chunks/a.zarr/c/0");
        let checksum = Checksum::ETag(ETag("v1".into()));

        let exec_retry = runtime
            .start_execution_with_options(ExecutionOptions {
                request_timeout: Duration::from_secs(5),
                execution_timeout: Duration::from_secs(10),
                max_in_flight_requests: 2,
                request_max_retries: 2,
            })
            .unwrap();
        let bytes = fetch_wn3_split_at(&url, &(0..4), Some(&checksum), 1, &exec_retry)
            .await
            .unwrap();
        assert_eq!(&bytes[..], b"abcd");
        assert_eq!(exec_retry.stats_snapshot().request_retry_count, 2);

        let exec_bad = runtime
            .start_execution_with_options(ExecutionOptions {
                request_timeout: Duration::from_secs(5),
                execution_timeout: Duration::from_secs(10),
                max_in_flight_requests: 2,
                request_max_retries: 2,
            })
            .unwrap();
        let err = fetch_wn3_split_at(&url, &(0..4), Some(&checksum), 1, &exec_bad)
            .await
            .unwrap_err();
        assert_eq!(err, TransportError::ResponseInvalid);
        assert_eq!(exec_bad.stats_snapshot().request_retry_count, 0);
        server.await.unwrap();
        assert_eq!(runtime.active_requests(), 0);
    }

    #[tokio::test]
    async fn test_mode_forces_zero_retries_and_execution_deadline_does_not_count_request_timeout() {
        let runtime =
            TransportRuntime::new(TransportConfig::for_tests(LOCAL_CA.as_bytes().to_vec()))
                .unwrap();
        let exec = runtime
            .start_execution_with_options(ExecutionOptions {
                request_timeout: Duration::from_secs(5),
                execution_timeout: Duration::from_millis(40),
                max_in_flight_requests: 1,
                request_max_retries: 5,
            })
            .unwrap();
        assert_eq!(
            exec.request_max_retries(),
            0,
            "measurement/test mode must clamp per-execution retries to zero"
        );
        // Hold the sole permit so a queued request expires on execution_deadline
        // before sending anything; request_timeout_count must remain 0.
        let holder = runtime.start_execution().unwrap();
        let _permit = acquire_request_permit(&runtime.inner, &holder.inner)
            .await
            .unwrap();
        let err = acquire_request_permit(&runtime.inner, &exec.inner)
            .await
            .err()
            .expect("queued permit must time out at execution deadline");
        assert_eq!(err, TransportError::RequestTimedOut);
        assert_eq!(exec.stats_snapshot().request_timeout_count, 0);
        drop(_permit);
        assert_eq!(runtime.active_requests(), 0);
    }

    #[tokio::test]
    #[allow(deprecated)]
    async fn object_store_retries_increment_request_retry_count() {
        let cert = CertificateDer::from_pem_slice(LOCAL_SERVER_CERT.as_bytes()).unwrap();
        let key = PrivateKeyDer::from_pem_slice(LOCAL_KEY.as_bytes()).unwrap();
        let server_config = ServerConfig::builder()
            .with_no_client_auth()
            .with_single_cert(vec![cert], key)
            .unwrap();
        let acceptor = TlsAcceptor::from(Arc::new(server_config));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            for attempt in 0..2 {
                let (stream, _) = listener.accept().await.unwrap();
                let mut stream = acceptor.accept(stream).await.unwrap();
                let mut req = Vec::new();
                while !req.ends_with(b"\r\n\r\n") {
                    req.push(stream.read_u8().await.unwrap());
                }
                let response = if attempt == 0 {
                    "HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                } else {
                    "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes 0-3/4\r\nContent-Length: 4\r\nConnection: close\r\n\r\nabcd"
                };
                stream.write_all(response.as_bytes()).await.unwrap();
                let _ = stream.shutdown().await;
            }
        });

        let runtime = TransportRuntime::new(TransportConfig {
            test_mode: false,
            trusted_ca_pem: Some(LOCAL_CA.as_bytes().to_vec()),
            ..TransportConfig::default()
        })
        .unwrap();
        let execution = runtime.start_execution().unwrap();
        let storage = new_https_storage(&format!("https://{address}/"), &execution).unwrap();
        let settings = Settings {
            retries: Some(RetriesSettings {
                max_tries: NonZeroU16::new(3),
                initial_backoff_ms: Some(10),
                max_backoff_ms: Some(50),
            }),
            ..Settings::default()
        };
        let context = icechunk::storage::StorageContext::unattributed(&settings);
        let (mut body, _) = storage
            .get_object(&context, "chunk", Some(&(0..4)))
            .await
            .unwrap();
        let mut actual = Vec::new();
        body.read_to_end(&mut actual).await.unwrap();
        server.await.unwrap();
        assert_eq!(actual, b"abcd");
        assert_eq!(execution.stats_snapshot().request_retry_count, 1);
        assert_eq!(runtime.active_requests(), 0);
    }

    #[tokio::test]
    async fn request_timeout_covers_body_stream_and_releases_permit() {
        let runtime = TransportRuntime::new(TransportConfig {
            test_mode: true,
            request_timeout: Duration::from_millis(20),
            ..TransportConfig::default()
        })
        .unwrap();
        let execution = runtime.start_execution().unwrap();
        let response = http::Response::new(HttpResponseBody::new(PendingBody));
        let (service, _) = instrumented_service(&runtime, &execution, response);
        let response = service.call(test_request()).await.unwrap();
        let error = response.into_body().bytes().await.unwrap_err();
        assert!(error.to_string().contains("timed out"));
        assert_eq!(runtime.active_requests(), 0);
    }

    #[tokio::test]
    async fn shared_client_pools_reuse_tcp_tls_across_executions() {
        let cert = CertificateDer::from_pem_slice(LOCAL_SERVER_CERT.as_bytes()).unwrap();
        let key = PrivateKeyDer::from_pem_slice(LOCAL_KEY.as_bytes()).unwrap();
        let server_config = ServerConfig::builder()
            .with_no_client_auth()
            .with_single_cert(vec![cert], key)
            .unwrap();
        let acceptor = TlsAcceptor::from(Arc::new(server_config));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let accepts = Arc::new(AtomicUsize::new(0));
        let requests = Arc::new(AtomicUsize::new(0));
        let server_accepts = Arc::clone(&accepts);
        let server_requests = Arc::clone(&requests);
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            server_accepts.fetch_add(1, Ordering::SeqCst);
            let mut stream = acceptor.accept(stream).await.unwrap();
            for _ in 0..2 {
                let mut buf = Vec::new();
                loop {
                    let mut byte = [0_u8; 1];
                    if stream.read(&mut byte).await.unwrap() == 0 {
                        return;
                    }
                    buf.push(byte[0]);
                    if buf.ends_with(b"\r\n\r\n") {
                        break;
                    }
                }
                server_requests.fetch_add(1, Ordering::SeqCst);
                stream
                    .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: keep-alive\r\n\r\nok")
                    .await
                    .unwrap();
            }
        });

        let runtime =
            TransportRuntime::new(TransportConfig::for_tests(LOCAL_CA.as_bytes().to_vec()))
                .unwrap();
        let exec1 = runtime.start_execution().unwrap();
        let exec2 = runtime.start_execution().unwrap();
        let url = format!("https://{address}/ok");
        assert_eq!(https_get(&url, &exec1).await.unwrap(), b"ok");
        assert_eq!(https_get(&url, &exec2).await.unwrap(), b"ok");
        server.await.unwrap();
        assert_eq!(accepts.load(Ordering::SeqCst), 1);
        assert_eq!(requests.load(Ordering::SeqCst), 2);
        assert_eq!(runtime.active_requests(), 0);
    }

    #[tokio::test]
    async fn wn3_pool_reuses_keep_alive_connections_across_executions() {
        let cert = CertificateDer::from_pem_slice(LOCAL_SERVER_CERT.as_bytes()).unwrap();
        let key = PrivateKeyDer::from_pem_slice(LOCAL_KEY.as_bytes()).unwrap();
        let server_config = ServerConfig::builder()
            .with_no_client_auth()
            .with_single_cert(vec![cert], key)
            .unwrap();
        let acceptor = TlsAcceptor::from(Arc::new(server_config));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let accepts = Arc::new(AtomicUsize::new(0));
        let requests = Arc::new(AtomicUsize::new(0));
        let server_accepts = Arc::clone(&accepts);
        let server_requests = Arc::clone(&requests);
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            server_accepts.fetch_add(1, Ordering::SeqCst);
            let mut stream = acceptor.accept(stream).await.unwrap();
            for _ in 0..2 {
                let mut buf = Vec::new();
                loop {
                    let mut byte = [0_u8; 1];
                    if stream.read(&mut byte).await.unwrap() == 0 {
                        return;
                    }
                    buf.push(byte[0]);
                    if buf.ends_with(b"\r\n\r\n") {
                        break;
                    }
                }
                server_requests.fetch_add(1, Ordering::SeqCst);
                stream
                    .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: keep-alive\r\n\r\nok")
                    .await
                    .unwrap();
            }
        });

        let runtime =
            TransportRuntime::new(TransportConfig::for_tests(LOCAL_CA.as_bytes().to_vec()))
                .unwrap();
        let exec1 = runtime.start_execution().unwrap();
        let exec2 = runtime.start_execution().unwrap();
        let url = format!("https://{address}/chunk");
        for exec in [&exec1, &exec2] {
            let connector = InstrumentedConnector {
                runtime: Arc::clone(&runtime.inner),
                execution: Arc::clone(&exec.inner),
                wn3_pool: true,
            };
            let client = connector.connect(&ClientOptions::default()).unwrap();
            let req = http::Request::builder()
                .method(http::Method::GET)
                .uri(url.as_str())
                .body(object_store::client::HttpRequestBody::empty())
                .unwrap();
            let resp = client.execute(req).await.unwrap();
            assert_eq!(resp.status(), http::StatusCode::OK);
            assert_eq!(resp.into_body().bytes().await.unwrap().as_ref(), b"ok");
        }
        server.await.unwrap();
        assert_eq!(accepts.load(Ordering::SeqCst), 1);
        assert_eq!(requests.load(Ordering::SeqCst), 2);
        assert_eq!(runtime.active_requests(), 0);
    }

    #[tokio::test]
    async fn v2_repository_open_issues_one_repo_get_and_zero_404_probes() {
        let inner = icechunk::new_in_memory_storage().await.unwrap();
        let created = icechunk::Repository::create(Arc::clone(&inner))
            .execute()
            .await
            .unwrap();
        let _snap = created
            .writable_session("main")
            .await
            .unwrap()
            .commit("init")
            .allow_empty(true)
            .execute()
            .await
            .unwrap();

        let metering = Arc::new(icechunk::storage::metering::MeteringStorage::new(
            inner as Arc<dyn icechunk::storage::Storage + Send + Sync>,
        ));
        let opened = icechunk::Repository::open(
            Arc::clone(&metering) as Arc<dyn icechunk::storage::Storage + Send + Sync>
        )
        .config(icechunk::RepositoryConfig {
            manifest: Some(icechunk::config::ManifestConfig {
                preload: Some(icechunk::config::ManifestPreloadConfig {
                    max_total_refs: Some(0),
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        })
        .execute()
        .await
        .unwrap();
        let total_requests = || -> u64 {
            metering.snapshot().per_op.values().map(|s| s.requests).sum()
        };
        assert_eq!(total_requests(), 1);
        let _ro = opened
            .readonly_session(&icechunk::repository::VersionInfo::BranchTipRef(
                "main".to_owned(),
            ))
            .await
            .unwrap();
        assert_eq!(total_requests(), 1);
        // Subsequent readonly_session calls re-fetch repo metadata so branch advances are seen.
        let _ro2 = opened
            .readonly_session(&icechunk::repository::VersionInfo::BranchTipRef(
                "main".to_owned(),
            ))
            .await
            .unwrap();
        assert_eq!(total_requests(), 2);
    }

    #[tokio::test]
    #[allow(deprecated)]
    async fn local_https_uses_trusted_ca_and_real_icechunk_object_store_path() {
        let cert = CertificateDer::from_pem_slice(LOCAL_SERVER_CERT.as_bytes()).unwrap();
        let key = PrivateKeyDer::from_pem_slice(LOCAL_KEY.as_bytes()).unwrap();
        let server_config = ServerConfig::builder()
            .with_no_client_auth()
            .with_single_cert(vec![cert], key)
            .unwrap();
        let acceptor = TlsAcceptor::from(Arc::new(server_config));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let request_count = Arc::new(AtomicUsize::new(0));
        let request_range = Arc::new(Mutex::new(None::<bool>));
        let server_count = Arc::clone(&request_count);
        let server_range = Arc::clone(&request_range);
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut stream = acceptor.accept(stream).await.unwrap();
            let mut request = Vec::new();
            loop {
                let mut byte = [0_u8; 1];
                if stream.read(&mut byte).await.unwrap() == 0 {
                    break;
                }
                request.push(byte[0]);
                if request.ends_with(b"\r\n\r\n") {
                    break;
                }
            }
            let headers = String::from_utf8_lossy(&request).to_ascii_lowercase();
            *lock(&server_range) = Some(headers.contains("range: bytes=0-0"));
            server_count.fetch_add(1, Ordering::SeqCst);
            stream
                .write_all(b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                .await
                .unwrap();
        });

        let runtime =
            TransportRuntime::new(TransportConfig::for_tests(LOCAL_CA.as_bytes().to_vec()))
                .unwrap();
        let execution = runtime.start_execution().unwrap();
        let url = format!("https://{address}/?token=local-secret");
        let storage = new_https_storage(&url, &execution).unwrap();
        let settings = storage.default_settings().await.unwrap();
        let context = icechunk::storage::StorageContext::unattributed(&settings);
        let range = 0..1;
        let error = storage
            .get_object_range(&context, "chunk", Some(&range))
            .await
            .err()
            .expect("the local endpoint should return its 503 response");
        server.await.unwrap();

        assert_eq!(request_count.load(Ordering::SeqCst), 1);
        assert_eq!(*lock(&request_range), Some(true));
        assert_eq!(execution.last_dispatch_sequence(), 1);
        assert!(runtime.active_requests() == 0);
        assert!(!error.to_string().contains("local-secret"));
    }

    #[tokio::test]
    #[allow(deprecated)]
    async fn large_storage_range_is_split_into_independent_single_range_responses() {
        use icechunk::storage::ConcurrencySettings;
        use std::num::NonZeroU64;

        let cert = CertificateDer::from_pem_slice(LOCAL_SERVER_CERT.as_bytes()).unwrap();
        let key = PrivateKeyDer::from_pem_slice(LOCAL_KEY.as_bytes()).unwrap();
        let server_config = ServerConfig::builder()
            .with_no_client_auth()
            .with_single_cert(vec![cert], key)
            .unwrap();
        let acceptor = TlsAcceptor::from(Arc::new(server_config));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let observed_ranges = Arc::new(Mutex::new(Vec::<String>::new()));
        let server_ranges = Arc::clone(&observed_ranges);
        let server = tokio::spawn(async move {
            for _ in 0..2 {
                let (stream, _) = listener.accept().await.unwrap();
                let mut stream = acceptor.accept(stream).await.unwrap();
                let mut request = Vec::new();
                loop {
                    let mut byte = [0_u8; 1];
                    if stream.read(&mut byte).await.unwrap() == 0 {
                        break;
                    }
                    request.push(byte[0]);
                    if request.ends_with(b"\r\n\r\n") {
                        break;
                    }
                }
                let headers = String::from_utf8_lossy(&request).to_ascii_lowercase();
                let range = headers
                    .lines()
                    .find_map(|line| line.strip_prefix("range: "))
                    .expect("each storage request must carry a Range header")
                    .to_owned();
                let (start, end) = range
                    .strip_prefix("bytes=")
                    .and_then(|value| value.split_once('-'))
                    .map(|(start, end)| {
                        (
                            start.parse::<usize>().unwrap(),
                            end.parse::<usize>().unwrap(),
                        )
                    })
                    .expect("each request must carry one bounded range");
                assert!(end < 4 && start <= end);
                lock(&server_ranges).push(range);
                let payload = &b"abcd"[start..=end];
                let response = format!(
                    "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes {start}-{end}/4\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    payload.len()
                );
                stream.write_all(response.as_bytes()).await.unwrap();
                stream.write_all(payload).await.unwrap();
            }
        });

        let runtime =
            TransportRuntime::new(TransportConfig::for_tests(LOCAL_CA.as_bytes().to_vec()))
                .unwrap();
        let execution = runtime.start_execution().unwrap();
        let storage = new_https_storage(&format!("https://{address}/"), &execution).unwrap();
        let settings = Settings {
            concurrency: Some(ConcurrencySettings {
                max_concurrent_requests_for_object: Some(NonZeroU16::new(2).unwrap()),
                ideal_concurrent_request_size: Some(NonZeroU64::new(2).unwrap()),
            }),
            ..Settings::default()
        };
        let context = icechunk::storage::StorageContext::unattributed(&settings);
        let (mut body, _) = storage
            .get_object(&context, "chunk", Some(&(0..4)))
            .await
            .unwrap();
        let mut actual = Vec::new();
        body.read_to_end(&mut actual).await.unwrap();
        server.await.unwrap();

        assert_eq!(actual, b"abcd");
        let mut ranges = lock(&observed_ranges).clone();
        ranges.sort();
        assert_eq!(ranges, ["bytes=0-1", "bytes=2-3"]);
        assert_eq!(execution.last_dispatch_sequence(), 2);
        assert_eq!(runtime.active_requests(), 0);
    }

    #[tokio::test]
    #[allow(deprecated)]
    async fn multipart_partial_response_is_rejected_as_unsupported() {
        let cert = CertificateDer::from_pem_slice(LOCAL_SERVER_CERT.as_bytes()).unwrap();
        let key = PrivateKeyDer::from_pem_slice(LOCAL_KEY.as_bytes()).unwrap();
        let server_config = ServerConfig::builder()
            .with_no_client_auth()
            .with_single_cert(vec![cert], key)
            .unwrap();
        let acceptor = TlsAcceptor::from(Arc::new(server_config));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut stream = acceptor.accept(stream).await.unwrap();
            let mut request = Vec::new();
            loop {
                let mut byte = [0_u8; 1];
                if stream.read(&mut byte).await.unwrap() == 0 {
                    break;
                }
                request.push(byte[0]);
                if request.ends_with(b"\r\n\r\n") {
                    break;
                }
            }
            let body = b"--range-boundary\r\nContent-Range: bytes 0-1/4\r\n\r\nab\r\n--range-boundary\r\nContent-Range: bytes 2-3/4\r\n\r\ncd\r\n--range-boundary--\r\n";
            let headers = format!(
                "HTTP/1.1 206 Partial Content\r\nContent-Type: multipart/byteranges; boundary=range-boundary\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            );
            stream.write_all(headers.as_bytes()).await.unwrap();
            stream.write_all(body).await.unwrap();
        });

        let runtime =
            TransportRuntime::new(TransportConfig::for_tests(LOCAL_CA.as_bytes().to_vec()))
                .unwrap();
        let execution = runtime.start_execution().unwrap();
        let storage = new_https_storage(&format!("https://{address}/"), &execution).unwrap();
        let settings = storage.default_settings().await.unwrap();
        let context = icechunk::storage::StorageContext::unattributed(&settings);
        let error = storage
            .get_object_range(&context, "chunk", Some(&(0..4)))
            .await
            .err()
            .expect("the single-range reader must reject an unframed multipart 206");
        server.await.unwrap();

        assert!(error
            .to_string()
            .contains("Content-Range header not present"));
        assert_eq!(execution.last_dispatch_sequence(), 1);
        assert_eq!(runtime.active_requests(), 0);
    }
}

/// Storage context for unattributed reads (probe and catalog paths). It borrows
/// the settings for the duration of the request.
pub fn storage_context(settings: &Settings) -> icechunk::storage::StorageContext<'_> {
    icechunk::storage::StorageContext::unattributed(settings)
}

/// Read an Icechunk object stream to the end, honouring the instrumented
/// body's cancellation and timeout behaviour.
pub async fn read_all(
    mut reader: std::pin::Pin<Box<dyn tokio::io::AsyncBufRead + Send>>,
) -> Result<Vec<u8>, TransportReadError> {
    use tokio::io::AsyncReadExt as _;
    let mut bytes = Vec::new();
    reader
        .read_to_end(&mut bytes)
        .await
        .map_err(|error| TransportReadError(error.to_string()))?;
    Ok(bytes)
}

/// A transport-level read failure with a redacted message.
#[derive(Debug)]
pub struct TransportReadError(pub String);

impl std::fmt::Display for TransportReadError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl std::error::Error for TransportReadError {}
