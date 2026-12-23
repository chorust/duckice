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
use bytes::{Bytes, BytesMut};
use http_body_util::BodyExt as _;
use hyper::body::{Body, Frame, SizeHint};
use icechunk::format::manifest::{Checksum, VirtualReferenceError, VirtualReferenceErrorKind};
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
    sync::{OwnedSemaphorePermit, Semaphore},
    time::{sleep_until, Instant, Sleep},
};
use tokio_util::sync::CancellationToken;
use url::Url;

const MAX_IN_FLIGHT_REQUESTS: usize = 8;
const DEFAULT_REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
const DEFAULT_EXECUTION_TIMEOUT: Duration = Duration::from_secs(5 * 60);
static NEXT_ID: AtomicU64 = AtomicU64::new(1);

/// Runtime-wide network limits shared by every query in one database runtime.
/// Construct one instance per database/runtime and reuse it for its executions.
pub struct TransportRuntime {
    inner: Arc<RuntimeState>,
}

impl fmt::Debug for TransportRuntime {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TransportRuntime")
            .field("max_in_flight_requests", &MAX_IN_FLIGHT_REQUESTS)
            .field("test_mode", &self.inner.test_mode)
            .field("request_timeout", &self.inner.request_timeout)
            .field("execution_timeout", &self.inner.execution_timeout)
            .finish_non_exhaustive()
    }
}

/// Configuration for a transport runtime. CA certificates are additive trust
/// roots; peer and hostname verification remain enabled.
#[derive(Clone)]
pub struct TransportConfig {
    pub test_mode: bool,
    pub request_timeout: Duration,
    pub execution_timeout: Duration,
    pub trusted_ca_pem: Option<Vec<u8>>,
}

impl fmt::Debug for TransportConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TransportConfig")
            .field("test_mode", &self.test_mode)
            .field("request_timeout", &self.request_timeout)
            .field("execution_timeout", &self.execution_timeout)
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
            request_timeout: DEFAULT_REQUEST_TIMEOUT,
            execution_timeout: DEFAULT_EXECUTION_TIMEOUT,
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
            trusted_ca_pem: Some(trusted_ca_pem),
            ..Self::default()
        }
    }
}

/// Per-query cancellation and deadline state. The runtime semaphore is shared;
/// this state is attached to the query's serialized Icechunk backend.
#[derive(Clone)]
pub struct ExecutionContext {
    inner: Arc<ExecutionState>,
}

impl fmt::Debug for ExecutionContext {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ExecutionContext")
            .field("cancelled", &self.inner.cancellation.is_cancelled())
            .field("deadline", &self.inner.deadline)
            .field("last_dispatch_sequence", &self.last_dispatch_sequence())
            .field("t1", &self.t1())
            .finish()
    }
}

impl TransportRuntime {
    /// Create the shared, max-eight request limiter for one database runtime.
    pub fn new(config: TransportConfig) -> Result<Self, TransportError> {
        if config.request_timeout.is_zero() || config.execution_timeout.is_zero() {
            return Err(TransportError::InvalidTimeout);
        }
        if let Some(ca) = &config.trusted_ca_pem {
            if reqwest::Certificate::from_pem_bundle(ca).is_err() {
                return Err(TransportError::InvalidTrustedCa);
            }
        }
        let meta_client =
            build_reqwest_client(config.test_mode, config.trusted_ca_pem.as_deref(), false, 16)?;
        let wn3_data_client = build_reqwest_client(
            config.test_mode,
            config.trusted_ca_pem.as_deref(),
            true,
            MAX_IN_FLIGHT_REQUESTS,
        )?;
        let id = allocate_id();
        let inner = Arc::new(RuntimeState {
            id,
            semaphore: Arc::new(Semaphore::new(MAX_IN_FLIGHT_REQUESTS)),
            test_mode: config.test_mode,
            request_timeout: config.request_timeout,
            execution_timeout: config.execution_timeout,
            trusted_ca_pem: config.trusted_ca_pem.map(Arc::new),
            meta_client,
            wn3_data_client,
        });
        registry_lock().runtimes.insert(id, Arc::downgrade(&inner));
        Ok(Self { inner })
    }

    /// Start one execution under this runtime's configured deadline.
    pub fn start_execution(&self) -> Result<ExecutionContext, TransportError> {
        self.start_execution_with_request_timeout(self.inner.request_timeout)
    }

    /// Start one execution with an explicit per-request timeout while still
    /// sharing this runtime's concurrency semaphore and TLS configuration.
    pub fn start_execution_with_request_timeout(
        &self,
        request_timeout: Duration,
    ) -> Result<ExecutionContext, TransportError> {
        self.start_execution_with_timeouts(request_timeout, self.inner.execution_timeout)
    }

    /// Start one execution with explicit per-request and overall timeouts while
    /// sharing this runtime's concurrency semaphore and TLS configuration.
    pub fn start_execution_with_timeouts(
        &self,
        request_timeout: Duration,
        execution_timeout: Duration,
    ) -> Result<ExecutionContext, TransportError> {
        if request_timeout.is_zero() || execution_timeout.is_zero() {
            return Err(TransportError::InvalidTimeout);
        }
        let deadline = Instant::now()
            .checked_add(execution_timeout)
            .ok_or(TransportError::InvalidTimeout)?;
        let id = allocate_id();
        let inner = Arc::new(ExecutionState {
            id,
            runtime: Arc::clone(&self.inner),
            cancellation: CancellationToken::new(),
            request_timeout,
            execution_timeout,
            deadline,
            dispatch: Mutex::new(DispatchState::default()),
            last_sequence: AtomicU64::new(0),
        });
        let mut registry = registry_lock();
        registry.executions.insert(id, Arc::downgrade(&inner));
        registry.prune();
        Ok(ExecutionContext { inner })
    }

    /// Number of currently admitted HTTP requests across this runtime.
    pub fn active_requests(&self) -> usize {
        MAX_IN_FLIGHT_REQUESTS - self.inner.semaphore.available_permits()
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

    pub fn last_dispatch_sequence(&self) -> u64 {
        self.inner.last_sequence.load(Ordering::Acquire)
    }

    pub fn t1(&self) -> Option<Instant> {
        lock(&self.inner.dispatch).t1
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

// Icechunk 2.4.2's newer container Storage adapter buffers every range and
// concatenates the ranges into a second full layer. The HTTP callback lets
// us validate the URL and stream into one allocation even for 0.05° layers.
#[expect(
    deprecated,
    reason = "Icechunk 2.4.2 container storage duplicates large layers"
)]
pub(crate) fn configure_wn3_chunks(
    repository: &mut icechunk::Repository,
    execution: &ExecutionContext,
) -> Result<(), TransportError> {
    let backend = InstrumentedHttpsBackend {
        // HttpStore appends the path separator itself.
        url: WN3_CHUNK_PREFIX.trim_end_matches('/').to_owned(),
        runtime_id: execution.inner.runtime.id,
        execution_id: execution.inner.id,
        wn3_pool: true,
    };
    let store = backend
        .mk_object_store(&Settings::default(), Role::Read)
        .map_err(|_| TransportError::BackendRegistration)?;
    repository.set_http_virtual_chunk_fetcher(Arc::new(WeatherNextChunks {
        store,
        execution: execution.clone(),
    }));
    Ok(())
}

#[derive(Debug)]
struct WeatherNextChunks {
    store: Arc<dyn object_store::ObjectStore>,
    execution: ExecutionContext,
}

fn virtual_error(message: &'static str) -> VirtualReferenceError {
    VirtualReferenceError::capture(VirtualReferenceErrorKind::FetchError(message.into()))
}

fn wn3_chunk_path(url: &str) -> Result<object_store::path::Path, VirtualReferenceError> {
    // WN3 Zarr keys have plain ASCII components. Reject URL syntax, encoded
    // separators or traversal before passing a relative key to the fixed store.
    let invalid = || virtual_error("invalid WeatherNext 3 chunk location");
    let key = url.strip_prefix(WN3_CHUNK_PREFIX).ok_or_else(invalid)?;
    if key.is_empty()
        || key.starts_with('/')
        || key.ends_with('/')
        || !key
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.' | b'/'))
    {
        return Err(invalid());
    }
    object_store::path::Path::parse(key).map_err(|_| invalid())
}

#[expect(
    deprecated,
    reason = "Icechunk 2.4.2 container storage duplicates large layers"
)]
#[async_trait]
impl icechunk::virtual_chunks::HttpVirtualChunkFetcher for WeatherNextChunks {
    async fn fetch(
        &self,
        url: &str,
        range: &std::ops::Range<u64>,
        _checksum: Option<&Checksum>,
        config: &icechunk::config::HttpConfig,
        user_agent: &str,
    ) -> Result<icechunk::virtual_chunks::HttpVirtualChunkResponse, VirtualReferenceError> {
        let path = wn3_chunk_path(url)?;
        if !config.opts.is_empty() || !config.headers.is_empty() {
            return Err(virtual_error("unexpected WeatherNext 3 HTTP settings"));
        }
        // The largest published WN3 object is one 0.05° global float32 layer.
        let limit = zstd::zstd_safe::compress_bound(3601 * 7200 * size_of::<f32>());
        if range.is_empty() || range.end > limit as u64 {
            return Err(virtual_error("invalid WeatherNext 3 chunk size"));
        }
        let read = async {
            let concurrency = icechunk::storage::ConcurrencySettings::default();
            let parts: Vec<_> = icechunk::storage::split_in_multiple_requests(
                range,
                concurrency.ideal_concurrent_request_size().get(),
                concurrency.max_concurrent_requests_for_object().get(),
            )
            .collect();
            let total_len = (range.end - range.start) as usize;
            if parts.len() == 1 {
                let part = parts[0].clone();
                let mut data = Vec::with_capacity(total_len);
                let (etag, last_modified) = fetch_wn3_part(&self.store, &path, part, user_agent, |_, bytes| {
                    data.extend_from_slice(bytes);
                })
                .await?;
                return Ok(icechunk::virtual_chunks::HttpVirtualChunkResponse {
                    data: Bytes::from(data),
                    etag,
                    last_modified,
                });
            }

            // Split one backing allocation into disjoint slices so concurrent
            // range GETs never allocate a second copy of the full layer.
            let mut full = BytesMut::zeroed(total_len);
            let mut join_set = tokio::task::JoinSet::new();
            for (index, part) in parts.iter().cloned().enumerate() {
                let part_len = (part.end - part.start) as usize;
                let mut segment = full.split_to(part_len);
                let store = Arc::clone(&self.store);
                let path = path.clone();
                let user_agent = user_agent.to_owned();
                join_set.spawn(async move {
                    let version = fetch_wn3_part(&store, &path, part, &user_agent, |offset, bytes| {
                        segment[offset..offset + bytes.len()].copy_from_slice(bytes);
                    })
                    .await?;
                    Ok::<_, VirtualReferenceError>((index, segment, version))
                });
            }
            let mut results: Vec<Option<(BytesMut, (Option<String>, Option<u32>))>> =
                (0..parts.len()).map(|_| None).collect();
            while let Some(joined) = join_set.join_next().await {
                let (index, segment, version) =
                    joined.map_err(|_| virtual_error("WeatherNext 3 range task failed"))??;
                results[index] = Some((segment, version));
            }
            let mut version = None;
            let mut merged: Option<BytesMut> = None;
            for entry in results {
                let (segment, current) =
                    entry.ok_or_else(|| virtual_error("incomplete WeatherNext 3 range"))?;
                if let Some(previous) = &version {
                    if current.0.is_none() || previous != &current {
                        return Err(virtual_error("WeatherNext 3 chunk changed during read"));
                    }
                } else {
                    version = Some(current);
                }
                match &mut merged {
                    Some(base) => base.unsplit(segment),
                    None => merged = Some(segment),
                }
            }
            // Icechunk validates any manifest checksum against this response.
            let (etag, last_modified) = version.unwrap_or_default();
            Ok(icechunk::virtual_chunks::HttpVirtualChunkResponse {
                data: merged.unwrap_or_default().freeze(),
                etag,
                last_modified,
            })
        };
        // Also interrupt object_store retry backoff between dispatches.
        tokio::select! {
            biased;
            _ = self.execution.inner.cancellation.cancelled() => Err(virtual_error("HTTPS request cancelled")),
            _ = sleep_until(self.execution.inner.deadline) => Err(virtual_error("HTTPS request timed out")),
            result = read => result,
        }
    }
}

async fn fetch_wn3_part(
    store: &Arc<dyn object_store::ObjectStore>,
    path: &object_store::path::Path,
    part: std::ops::Range<u64>,
    user_agent: &str,
    mut write: impl FnMut(usize, &[u8]),
) -> Result<(Option<String>, Option<u32>), VirtualReferenceError> {
    let expected = (part.end - part.start) as usize;
    let options = object_store::GetOptions {
        range: Some(part.clone().into()),
        extensions: icechunk_arrow_object_store::attribution::extensions_for(user_agent.to_owned()),
        ..Default::default()
    };
    let response = store
        .get_opts(path, options)
        .await
        .map_err(|_| virtual_error("WeatherNext 3 range request failed"))?;
    if response.range != part {
        return Err(virtual_error("incomplete WeatherNext 3 range"));
    }
    // HttpStore represents an absent Last-Modified as the Unix epoch.
    let modified = u32::try_from(response.meta.last_modified.timestamp())
        .ok()
        .filter(|seconds| *seconds != 0);
    let version = (response.meta.e_tag.clone(), modified);
    let mut cursor = 0;
    let mut stream = response.into_stream();
    while let Some(frame) = std::future::poll_fn(|cx| stream.as_mut().poll_next(cx)).await {
        let bytes = frame.map_err(|_| virtual_error("WeatherNext 3 body read failed"))?;
        if bytes.len() > expected - cursor {
            return Err(virtual_error("oversized WeatherNext 3 range"));
        }
        write(cursor, &bytes);
        cursor += bytes.len();
    }
    if cursor != expected {
        return Err(virtual_error("truncated WeatherNext 3 range"));
    }
    Ok(version)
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
struct RuntimeState {
    id: u64,
    semaphore: Arc<Semaphore>,
    test_mode: bool,
    request_timeout: Duration,
    execution_timeout: Duration,
    #[allow(dead_code)]
    trusted_ca_pem: Option<Arc<Vec<u8>>>,
    /// Shared pool for repository metadata, R2/S3, STAC, and GFS reads (default H2;
    /// never enables `http2_adaptive_window` to avoid Cloudflare TLS resets).
    meta_client: reqwest::Client,
    /// Shared pool for WN3 chunk transfers: HTTP/1.1 keep-alive with 8 idle
    /// connections avoids single-socket H2 cwnd throttling over high-RTT links.
    wn3_data_client: reqwest::Client,
}

#[derive(Debug)]
struct ExecutionState {
    id: u64,
    runtime: Arc<RuntimeState>,
    cancellation: CancellationToken,
    request_timeout: Duration,
    execution_timeout: Duration,
    deadline: Instant,
    dispatch: Mutex<DispatchState>,
    last_sequence: AtomicU64,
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
    if test_mode {
        builder = builder.no_proxy();
    }
    if let Some(pem) = trusted_ca_pem {
        let certs =
            reqwest::Certificate::from_pem_bundle(pem).map_err(|_| TransportError::InvalidTrustedCa)?;
        builder = if test_mode {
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
        }))
    }
}

#[derive(Debug)]
struct InstrumentedService {
    inner: HttpClient,
    runtime: Arc<RuntimeState>,
    execution: Arc<ExecutionState>,
}

#[async_trait]
impl HttpService for InstrumentedService {
    async fn call(&self, request: HttpRequest) -> Result<HttpResponse, HttpError> {
        let deadline =
            (Instant::now() + self.execution.request_timeout).min(self.execution.deadline);
        check_execution(&self.execution, deadline)?;
        validate_request_uri(&request)?;

        // Waiting for a permit must not consume the request's own timeout
        // budget: the deadline is re-armed after admission so a queued request
        // still receives its full 30 s (bounded by the execution deadline).
        let permit = tokio::select! {
            biased;
            _ = self.execution.cancellation.cancelled() => {
                return Err(cancelled_error());
            }
            result = Arc::clone(&self.runtime.semaphore).acquire_owned() => {
                result.map_err(|_| service_error(HttpErrorKind::Unknown, "HTTPS request admission failed"))?
            }
        };
        let deadline =
            (Instant::now() + self.execution.request_timeout).min(self.execution.deadline);

        // This lock is shared with cancel(): a request is sequenced either
        // before t1 or rejected after t1, at the HttpService dispatch boundary.
        let _dispatch_sequence = admit(&self.execution, deadline)?;
        let response = tokio::select! {
            biased;
            _ = self.execution.cancellation.cancelled() => {
                return Err(cancelled_error());
            }
            _ = sleep_until(deadline) => {
                return Err(timeout_error());
            }
            result = self.inner.execute(request) => {
                result.map_err(|_| service_error(HttpErrorKind::Request, "HTTPS request failed"))?
            }
        };

        let (parts, body) = response.into_parts();
        let body = HttpResponseBody::new(TimedResponseBody::new(
            body,
            permit,
            self.execution.cancellation.clone(),
            deadline,
        ));
        Ok(HttpResponse::from_parts(parts, body))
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
    permit: Mutex<Option<OwnedSemaphorePermit>>,
    cancellation: CancellationToken,
    cancellation_wait: Mutex<Pin<Box<dyn Future<Output = ()> + Send>>>,
    timeout: Mutex<Pin<Box<Sleep>>>,
    ended: bool,
}

impl<B> fmt::Debug for TimedResponseBody<B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TimedResponseBody")
            .field("cancelled", &self.cancellation.is_cancelled())
            .field("ended", &self.ended)
            .finish_non_exhaustive()
    }
}

impl<B> TimedResponseBody<B>
where
    B: Body<Data = Bytes, Error = HttpError> + Send + Sync + Unpin + 'static,
{
    fn new(
        inner: B,
        permit: OwnedSemaphorePermit,
        cancellation: CancellationToken,
        deadline: Instant,
    ) -> Self {
        let ended = inner.is_end_stream();
        Self {
            inner,
            permit: Mutex::new((!ended).then_some(permit)),
            cancellation_wait: Mutex::new(Box::pin(cancellation.clone().cancelled_owned())),
            cancellation,
            timeout: Mutex::new(Box::pin(sleep_until(deadline))),
            ended,
        }
    }

    fn release(&self) {
        lock(&self.permit).take();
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
        if cancelled || this.cancellation.is_cancelled() {
            this.ended = true;
            this.release();
            return Poll::Ready(Some(Err(cancelled_error())));
        }
        if lock(&this.timeout).as_mut().poll(cx).is_ready() {
            this.ended = true;
            this.release();
            return Poll::Ready(Some(Err(timeout_error())));
        }
        match Pin::new(&mut this.inner).poll_frame(cx) {
            Poll::Ready(None) => {
                this.ended = true;
                this.release();
                Poll::Ready(None)
            }
            Poll::Ready(Some(Err(error))) => {
                this.ended = true;
                this.release();
                Poll::Ready(Some(Err(service_error(
                    error.kind(),
                    "HTTPS response body failed",
                ))))
            }
            other => other,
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
    InvalidTrustedCa,
    InvalidUrl,
    HttpsRequired,
    BackendRegistration,
    RequestFailed,
    RequestTimedOut,
    Cancelled,
    HttpStatus(u16),
}

impl fmt::Display for TransportError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let message = match self {
            Self::InvalidTimeout => "transport timeouts must be non-zero and representable",
            Self::InvalidTrustedCa => "invalid trusted CA certificate bundle",
            Self::InvalidUrl => "invalid storage URL",
            Self::HttpsRequired => {
                "storage URL must use HTTPS without URL credentials or a fragment"
            }
            Self::BackendRegistration => "unable to register HTTPS Icechunk backend",
            Self::RequestFailed => "HTTPS request failed",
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
        let path = wn3_chunk_path(&format!("{WN3_CHUNK_PREFIX}{key}")).unwrap();
        assert_eq!(path.as_ref(), key);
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
            let error = wn3_chunk_path(url).unwrap_err().to_string();
            assert!(!error.contains("secret"));
        }
    }

    #[tokio::test]
    #[expect(deprecated, reason = "exercise Icechunk's single-buffer HTTP callback")]
    async fn wn3_virtual_ranges_use_execution_policy_and_never_follow_redirects() {
        use icechunk::config::{Credentials, ObjectStoreConfig};
        use icechunk::storage::{ETag, RequestAttribution, UNATTRIBUTED_LABELS};
        use icechunk::virtual_chunks::{VirtualChunkContainer, VirtualChunkResolver};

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
            for status in [302, 206] {
                let (stream, _) = listener.accept().await.unwrap();
                let mut stream = acceptor.accept(stream).await.unwrap();
                let mut request = Vec::new();
                while !request.ends_with(b"\r\n\r\n") {
                    request.push(stream.read_u8().await.unwrap());
                }
                let headers = String::from_utf8(request).unwrap().to_ascii_lowercase();
                assert!(headers.starts_with("get /chunks/a.zarr/c/0 http/"));
                assert!(headers.contains("range: bytes=2-4\r\n"));
                assert!(!headers.contains("authorization:"));
                let response = if status == 302 {
                    format!("HTTP/1.1 302 Found\r\nLocation: https://{address}/escape\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                } else {
                    "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes 2-4/9\r\nContent-Length: 3\r\nETag: \"v1\"\r\nConnection: close\r\n\r\ncde".to_owned()
                };
                stream.write_all(response.as_bytes()).await.unwrap();
            }
        });
        let runtime =
            TransportRuntime::new(TransportConfig::for_tests(LOCAL_CA.as_bytes().to_vec()))
                .unwrap();
        let execution = runtime.start_execution().unwrap();
        let backend = InstrumentedHttpsBackend {
            url: format!("https://{address}/chunks"),
            runtime_id: runtime.inner.id,
            execution_id: execution.inner.id,
            wn3_pool: true,
        };
        let container = VirtualChunkContainer::new(
            WN3_CHUNK_PREFIX.into(),
            ObjectStoreConfig::Http(Default::default()),
        )
        .unwrap();
        let resolver = VirtualChunkResolver::new(
            std::iter::once(container),
            HashMap::from([(WN3_CHUNK_PREFIX.into(), Some(Credentials::HttpAccess))]),
            Settings::default(),
        )
        .with_http_fetcher(Arc::new(WeatherNextChunks {
            store: backend
                .mk_object_store(&Settings::default(), Role::Read)
                .unwrap(),
            execution: execution.clone(),
        }));
        let url = "https://wn.dynamical.org/chunks/a.zarr/c/0";
        let attribution = RequestAttribution::without_node(&UNATTRIBUTED_LABELS);
        assert!(resolver
            .fetch_chunk(url, &(0..128 * 1024 * 1024), None, attribution)
            .await
            .is_err());
        assert!(resolver
            .fetch_chunk("https://other.test/chunks/a", &(2..5), None, attribution)
            .await
            .is_err());
        assert_eq!(execution.last_dispatch_sequence(), 0);
        assert!(resolver
            .fetch_chunk(url, &(2..5), None, attribution)
            .await
            .is_err());
        assert_eq!(execution.last_dispatch_sequence(), 1);
        let checksum = Checksum::ETag(ETag("v1".into()));
        let bytes = resolver
            .fetch_chunk(url, &(2..5), Some(&checksum), attribution)
            .await
            .unwrap();
        assert_eq!(&bytes[..], b"cde");
        server.await.unwrap();
        execution.cancel();
        assert!(resolver
            .fetch_chunk(url, &(2..5), None, attribution)
            .await
            .is_err());
        assert_eq!(execution.last_dispatch_sequence(), 2);
        assert_eq!(runtime.active_requests(), 0);
    }

    #[tokio::test]
    #[expect(deprecated, reason = "exercise concurrent multi-part WN3 range fetch")]
    async fn wn3_multipart_range_fetches_concurrently_and_validates_etag() {
        use icechunk::config::{Credentials, ObjectStoreConfig};
        use icechunk::storage::{ETag, RequestAttribution, UNATTRIBUTED_LABELS};
        use icechunk::virtual_chunks::{VirtualChunkContainer, VirtualChunkResolver};
        use tokio::sync::Barrier;

        let part_len = 12 * 1024 * 1024usize;
        let total_len = part_len + 1024;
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
            for (round, mismatch_etag) in [(0, false), (1, true)] {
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
                        // Both range parts must be in flight simultaneously to pass the barrier.
                        let _ = tokio::time::timeout(Duration::from_secs(3), barrier.wait())
                            .await
                            .expect("multipart range requests must run concurrently");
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
                let _ = round;
            }
        });

        let runtime =
            TransportRuntime::new(TransportConfig::for_tests(LOCAL_CA.as_bytes().to_vec()))
                .unwrap();
        let execution = runtime.start_execution().unwrap();
        let backend = InstrumentedHttpsBackend {
            url: format!("https://{address}/chunks"),
            runtime_id: runtime.inner.id,
            execution_id: execution.inner.id,
            wn3_pool: true,
        };
        let container = VirtualChunkContainer::new(
            WN3_CHUNK_PREFIX.into(),
            ObjectStoreConfig::Http(Default::default()),
        )
        .unwrap();
        let resolver = VirtualChunkResolver::new(
            std::iter::once(container),
            HashMap::from([(WN3_CHUNK_PREFIX.into(), Some(Credentials::HttpAccess))]),
            Settings::default(),
        )
        .with_http_fetcher(Arc::new(WeatherNextChunks {
            store: backend
                .mk_object_store(&Settings::default(), Role::Read)
                .unwrap(),
            execution: execution.clone(),
        }));
        let url = "https://wn.dynamical.org/chunks/a.zarr/c/0";
        let attribution = RequestAttribution::without_node(&UNATTRIBUTED_LABELS);
        let checksum = Checksum::ETag(ETag("v1".into()));
        let bytes = resolver
            .fetch_chunk(url, &(0..total_len as u64), Some(&checksum), attribution)
            .await
            .unwrap();
        assert_eq!(&bytes[..], &payload[..]);

        let err = format!(
            "{:?}",
            resolver
                .fetch_chunk(url, &(0..total_len as u64), Some(&checksum), attribution)
                .await
                .unwrap_err()
        );
        assert!(err.contains("changed during read"), "{err}");
        server.await.unwrap();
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
        let _all_permits = Arc::clone(&runtime.inner.semaphore)
            .acquire_many_owned(MAX_IN_FLIGHT_REQUESTS as u32)
            .await
            .unwrap();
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
