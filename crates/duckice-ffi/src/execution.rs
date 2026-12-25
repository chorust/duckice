//! Owned request and scan lifecycle for the DuckIce C ABI.
//!
//! The scan producer is intentionally a crate-internal seam. T011 supplies
//! bounded delivery and cancellation; the reader integration supplies the
//! operation-specific producer.

use std::any::Any;
use std::collections::VecDeque;
use std::future::Future;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::pin::Pin;
use std::ptr;
use std::slice;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant};

use tokio::sync::watch;

use duckice_core::runtime::{
    BatchPermit, DatabaseRuntime, Execution, RuntimeError, MAX_BUFFERED_BATCHES,
};
use duckice_core::transport::{ExecutionContext, TransportConfig, TransportRuntime};

use crate::abi::{
    AbiError, Batch, CopiedRequest, Error, Request, ERROR_CANCELLED, ERROR_INTERNAL,
    ERROR_RESOURCE, ERROR_SELECTION, STATUS_BATCH, STATUS_END, STATUS_ERROR, STATUS_PENDING,
};
#[cfg(feature = "test-probes")]
use crate::probes;

const WAIT_SLICE: Duration = Duration::from_millis(50);

/// Build the per-database shared transport runtime. Production builds use only
/// system trust roots; test-probe builds may add a loopback fixture CA via
/// `ICECHUNK_TLS_CA_FILE` and override request timeout.
fn build_transport_runtime() -> Result<Arc<TransportRuntime>, ScanError> {
    #[allow(unused_mut)]
    let mut config = TransportConfig::default();
    #[cfg(feature = "test-probes")]
    {
        config.test_mode = true;
        if let Ok(path) = std::env::var("ICECHUNK_TLS_CA_FILE") {
            if !path.is_empty() {
                config.trusted_ca_pem = Some(std::fs::read(&path).map_err(|error| {
                    ScanError::new(
                        ERROR_INTERNAL,
                        format!("cannot read trusted CA file: {error}"),
                    )
                })?);
            }
        }
    }
    TransportRuntime::new(config)
        .map(Arc::new)
        .map_err(|error| ScanError::new(ERROR_INTERNAL, error.to_string()))
}

/// Start a transport execution on the per-database shared transport runtime.
/// In test-probe builds, honors dynamic per-query `DUCKICE_TEST_REQUEST_TIMEOUT_MS`
/// overrides while still sharing the runtime's concurrency semaphore.
pub(crate) fn start_transport_execution(
    transport: &TransportRuntime,
    request: &CopiedRequest,
) -> Result<ExecutionContext, ScanError> {
    let execution_timeout = (request.execution_timeout_sec > 0)
        .then(|| Duration::from_secs(request.execution_timeout_sec))
        .unwrap_or(duckice_core::runtime::EXECUTION_DEADLINE);
    #[cfg_attr(not(feature = "test-probes"), allow(unused_mut))]
    let mut request_timeout = request
        .request_options
        .map(|opts| Duration::from_secs(opts.request_timeout_sec))
        .unwrap_or_else(|| duckice_core::transport::TransportConfig::default().request_timeout);
    #[cfg(feature = "test-probes")]
    if let Ok(milliseconds) = std::env::var("DUCKICE_TEST_REQUEST_TIMEOUT_MS") {
        if !milliseconds.is_empty() {
            let milliseconds = milliseconds.parse::<u64>().map_err(|_| {
                ScanError::new(ERROR_INTERNAL, "invalid test request timeout override")
            })?;
            request_timeout = Duration::from_millis(milliseconds);
        }
    }
    if let Some(opts) = request.request_options {
        return transport
            .start_execution_with_options(duckice_core::transport::ExecutionOptions {
                request_timeout,
                execution_timeout,
                max_in_flight_requests: opts.max_in_flight_requests as usize,
                request_max_retries: opts.request_max_retries as usize,
            })
            .map_err(|e| ScanError::new(ERROR_INTERNAL, e.to_string()));
    }
    transport
        .start_execution_with_timeouts(request_timeout, execution_timeout)
        .map_err(|e| ScanError::new(ERROR_INTERNAL, e.to_string()))
}

/// Runtime handle whose ownership is transferred to `duckice_runtime_destroy`.
pub struct DuckIceRuntime {
    pub(crate) database: Arc<DatabaseRuntime>,
    pub(crate) transport: Arc<TransportRuntime>,
    pub(crate) meta_cache: Arc<duckice_core::cache::MetaCache>,
}

/// One scan handle. `close` consumes this pointer exactly once as required by
/// the C ABI; internal close is also guarded so cleanup cannot run twice.
pub struct DuckIceScan {
    pub(crate) inner: Arc<ScanInner>,
    next_active: AtomicBool,
}

pub(crate) struct ScanInner {
    pub(crate) request: CopiedRequest,
    pub(crate) execution: Execution,
    /// Keeps the owning runtime alive for the scan's lifetime; read directly under `test-probes`.
    #[cfg_attr(not(feature = "test-probes"), allow(dead_code))]
    pub(crate) database: Arc<DatabaseRuntime>,
    pub(crate) transport: Arc<TransportRuntime>,
    pub(crate) meta_cache: Arc<duckice_core::cache::MetaCache>,
    state: Mutex<ScanState>,
    changed: Condvar,
    cancel_waiters: Mutex<Vec<Waker>>,
    cancelled: watch::Sender<bool>,
    close_started: AtomicBool,
}

struct ScanState {
    queue: VecDeque<OwnedBatch>,
    borrowed: Option<OwnedBatch>,
    transport_execution: Option<ExecutionContext>,
    terminal: Option<Terminal>,
    cancel_requested: bool,
    closed: bool,
}

#[derive(Clone)]
enum Terminal {
    End,
    Error(ScanError),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ScanError {
    code: u32,
    message: String,
}

impl ScanError {
    pub(crate) fn new(code: u32, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }

    fn cancelled() -> Self {
        Self::new(ERROR_CANCELLED, "scan cancelled")
    }

    fn internal(message: impl Into<String>) -> Self {
        Self::new(ERROR_INTERNAL, message)
    }

    fn from_runtime(error: RuntimeError) -> Self {
        let code = match error {
            RuntimeError::DeadlineExceeded => ERROR_RESOURCE,
            RuntimeError::Closing => ERROR_CANCELLED,
            RuntimeError::BlockingInRuntime | RuntimeError::OwnerThreadFailed => ERROR_INTERNAL,
        };
        Self::new(code, error.to_string())
    }
}

struct BatchParts {
    batch: Box<Batch>,
    _storage: Box<dyn Any + Send>,
}

/// Owned batch records ready to submit to a scan producer.
#[allow(dead_code)] // Constructed by the reader-backed producer in T012.
pub(crate) struct BatchInput(BatchParts);

impl BatchInput {
    /// # Safety
    /// Every pointer in `batch` must remain readable through `storage` for the
    /// full time the input is queued or borrowed.
    #[allow(dead_code)] // Constructed by the reader-backed producer in T012.
    pub(crate) unsafe fn new(batch: Box<Batch>, storage: Box<dyn Any + Send>) -> Self {
        Self(BatchParts {
            batch,
            _storage: storage,
        })
    }

    #[cfg(test)]
    pub(crate) fn record(&self) -> &Batch {
        &self.0.batch
    }
}

// SAFETY: Batch ABI pointers refer to stable allocations owned by `storage`.
// Moving these pointer records does not move those allocations; queued and
// borrowed access is serialized by ScanState's mutex.
unsafe impl Send for BatchParts {}

struct OwnedBatch {
    parts: BatchParts,
    _permit: BatchPermit,
}

// SAFETY: BatchParts has the ownership guarantee above, and BatchPermit is
// Send through the core runtime API.
unsafe impl Send for OwnedBatch {}

impl OwnedBatch {
    /// The batch pointers must point into `storage` or into data whose lifetime
    /// is otherwise owned by `storage`. The validated batch and its permit stay
    /// in the scan until explicit release (or scan close).
    unsafe fn new(parts: BatchParts, permit: BatchPermit) -> Result<Self, AbiError> {
        // SAFETY: BatchParts was created under the producer's storage contract.
        unsafe { validate_batch(&parts.batch)? };
        Ok(Self {
            parts,
            _permit: permit,
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum NextEvent {
    Pending,
    Batch(*const Batch),
    End,
    Error(ScanError),
}

/// Future that waits for one of the execution's batch slots while remaining
/// interruptible by scan cancellation and terminal publication.
struct AcquireBatchSlot<'a> {
    inner: &'a ScanInner,
    acquire: Pin<Box<dyn Future<Output = Result<BatchPermit, RuntimeError>> + Send + 'a>>,
    registered: Option<Waker>,
}

impl<'a> AcquireBatchSlot<'a> {
    fn new(inner: &'a ScanInner) -> Self {
        Self {
            inner,
            acquire: Box::pin(inner.execution.acquire_batch_slot()),
            registered: None,
        }
    }

    fn unregister(&mut self) {
        if let Some(waker) = self.registered.take() {
            lock(&self.inner.cancel_waiters).retain(|registered| !registered.will_wake(&waker));
        }
    }
}

impl Future for AcquireBatchSlot<'_> {
    type Output = Result<BatchPermit, ScanError>;

    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        // SAFETY: `self` is never moved out of; the inner future is only polled
        // in place and all other fields are plain owned data.
        let this = unsafe { self.get_unchecked_mut() };
        {
            let state = lock(&this.inner.state);
            if state.cancel_requested || state.closed {
                this.unregister();
                return Poll::Ready(Err(ScanError::cancelled()));
            }
            if let Some(terminal) = &state.terminal {
                let error = match terminal {
                    Terminal::End => ScanError::internal("scan is already complete"),
                    Terminal::Error(error) => error.clone(),
                };
                this.unregister();
                return Poll::Ready(Err(error));
            }
        }

        // SAFETY: The inner future was boxed and is only projected in place.
        match unsafe { Pin::new_unchecked(&mut this.acquire) }.poll(context) {
            Poll::Ready(Ok(permit)) => {
                let (cancelled, terminal) = {
                    let state = lock(&this.inner.state);
                    (
                        state.cancel_requested || state.closed,
                        state.terminal.is_some(),
                    )
                };
                this.unregister();
                if cancelled {
                    drop(permit);
                    Poll::Ready(Err(ScanError::cancelled()))
                } else if terminal {
                    drop(permit);
                    Poll::Ready(Err(ScanError::internal("scan became terminal")))
                } else {
                    Poll::Ready(Ok(permit))
                }
            }
            Poll::Ready(Err(error)) => {
                this.unregister();
                Poll::Ready(Err(ScanError::from_runtime(error)))
            }
            Poll::Pending => {
                let mut waiters = lock(&this.inner.cancel_waiters);
                if !waiters.iter().any(|waker| waker.will_wake(context.waker())) {
                    let waker = context.waker().clone();
                    waiters.push(waker.clone());
                    this.registered = Some(waker);
                }
                Poll::Pending
            }
        }
    }
}

impl Drop for AcquireBatchSlot<'_> {
    fn drop(&mut self) {
        self.unregister();
    }
}

impl ScanInner {
    fn new(
        request: CopiedRequest,
        execution: Execution,
        database: Arc<DatabaseRuntime>,
        transport: Arc<TransportRuntime>,
        meta_cache: Arc<duckice_core::cache::MetaCache>,
    ) -> Arc<Self> {
        let (cancelled, _) = watch::channel(false);
        Arc::new(Self {
            request,
            execution,
            database,
            transport,
            meta_cache,
            state: Mutex::new(ScanState {
                queue: VecDeque::with_capacity(MAX_BUFFERED_BATCHES),
                borrowed: None,
                transport_execution: None,
                terminal: None,
                cancel_requested: false,
                closed: false,
            }),
            changed: Condvar::new(),
            cancel_waiters: Mutex::new(Vec::new()),
            cancelled,
            close_started: AtomicBool::new(false),
        })
    }

    fn cancel(&self) {
        let waiters = {
            let mut state = lock(&self.state);
            if let Some(execution) = &state.transport_execution {
                execution.cancel();
            }
            state.cancel_requested = true;
            if state.terminal.is_none() {
                state.terminal = Some(Terminal::Error(ScanError::cancelled()));
            }
            state.queue.clear();
            self.changed.notify_all();
            std::mem::take(&mut *lock(&self.cancel_waiters))
        };
        self.cancelled.send_replace(true);
        for waiter in waiters {
            waiter.wake();
        }
    }

    #[cfg(feature = "test-probes")]
    pub(crate) fn transport_admission(&self) -> (bool, u64) {
        lock(&self.state)
            .transport_execution
            .as_ref()
            .map_or((false, 0), |execution| {
                (execution.t1().is_some(), execution.last_dispatch_sequence())
            })
    }

    fn close(&self) -> bool {
        if self.close_started.swap(true, Ordering::AcqRel) {
            return false;
        }
        self.cancel();
        let mut state = lock(&self.state);
        state.closed = true;
        state.queue.clear();
        state.borrowed.take();
        self.changed.notify_all();
        true
    }

    fn finish(&self) {
        self.set_terminal(Terminal::End);
    }

    fn fail(&self, error: ScanError) {
        self.set_terminal(Terminal::Error(error));
    }

    fn set_terminal(&self, terminal: Terminal) {
        let waiters = {
            let mut state = lock(&self.state);
            if state.terminal.is_none() {
                if matches!(terminal, Terminal::Error(_)) {
                    if let Some(execution) = &state.transport_execution {
                        execution.cancel();
                    }
                    state.queue.clear();
                }
                state.terminal = Some(terminal);
            }
            self.changed.notify_all();
            std::mem::take(&mut *lock(&self.cancel_waiters))
        };
        for waiter in waiters {
            waiter.wake();
        }
    }

    fn wait_next(&self, wait_ms: u32) -> NextEvent {
        let wait_until = Instant::now()
            .checked_add(Duration::from_millis(u64::from(wait_ms)))
            .unwrap_or_else(Instant::now);
        let mut state = lock(&self.state);
        loop {
            // A second next while a batch is borrowed is an ABI misuse. It must
            // not block for the whole wait, and it must not consume the queue.
            if state.borrowed.is_some() {
                if state.queue.is_empty() && state.terminal.is_none() && Instant::now() < wait_until
                {
                    let (next_state, _) = wait_timeout(&self.changed, state, WAIT_SLICE);
                    state = next_state;
                    continue;
                }
                return NextEvent::Error(ScanError::internal(
                    "the previous batch must be released before requesting another",
                ));
            }
            if let Some(batch) = state.queue.pop_front() {
                let pointer = &*batch.parts.batch as *const Batch;
                state.borrowed = Some(batch);
                return NextEvent::Batch(pointer);
            }
            if let Some(terminal) = &state.terminal {
                return match terminal {
                    Terminal::End => NextEvent::End,
                    Terminal::Error(error) => NextEvent::Error(error.clone()),
                };
            }
            let now = Instant::now();
            if now >= wait_until {
                return NextEvent::Pending;
            }
            let remaining = wait_until.saturating_duration_since(now);
            let slice = remaining.min(WAIT_SLICE);
            let (next_state, _) = wait_timeout(&self.changed, state, slice);
            state = next_state;
        }
    }

    fn release_batch(&self, batch: *const Batch) {
        if batch.is_null() {
            return;
        }
        let mut state = lock(&self.state);
        if state
            .borrowed
            .as_ref()
            .is_some_and(|owned| ptr::eq(&*owned.parts.batch, batch))
        {
            state.borrowed.take();
            self.changed.notify_all();
        }
    }

    async fn acquire_batch_permit(&self) -> Result<BatchPermit, ScanError> {
        AcquireBatchSlot::new(self).await
    }

    fn enqueue(&self, batch: OwnedBatch) -> Result<(), ScanError> {
        let mut state = lock(&self.state);
        if state.cancel_requested || state.closed {
            return Err(ScanError::cancelled());
        }
        if let Some(terminal) = &state.terminal {
            return Err(match terminal {
                Terminal::End => ScanError::internal("producer submitted a batch after end"),
                Terminal::Error(error) => error.clone(),
            });
        }
        if state.queue.len() >= MAX_BUFFERED_BATCHES {
            return Err(ScanError::internal("bounded batch queue is full"));
        }
        state.queue.push_back(batch);
        self.changed.notify_all();
        Ok(())
    }
}

/// Crate-internal handle handed to the operation-specific producer.
#[derive(Clone)]
pub(crate) struct ScanProducer {
    pub(crate) inner: Arc<ScanInner>,
}

#[allow(dead_code)] // Consumed by the reader-backed producer in T012.
impl ScanProducer {
    pub(crate) fn request(&self) -> &CopiedRequest {
        &self.inner.request
    }

    pub(crate) fn execution(&self) -> Execution {
        self.inner.execution.clone()
    }

    pub(crate) fn start_transport(&self) -> Result<ExecutionContext, ScanError> {
        let mut state = lock(&self.inner.state);
        if state.cancel_requested || state.closed {
            return Err(ScanError::cancelled());
        }
        let execution = start_transport_execution(&self.inner.transport, &self.inner.request)?;
        state.transport_execution = Some(execution.clone());
        Ok(execution)
    }

    pub(crate) fn is_cancelled(&self) -> bool {
        lock(&self.inner.state).cancel_requested
    }

    /// Validate and queue an owned batch. Its slot remains held until the
    /// consumer calls `duckice_release_batch`, or closes the scan.
    pub(crate) async fn submit_batch(&self, input: BatchInput) -> Result<(), ScanError> {
        self.submit_batch_with(|| input).await
    }

    pub(crate) async fn submit_batch_with(
        &self,
        build: impl FnOnce() -> BatchInput + Send,
    ) -> Result<(), ScanError> {
        let permit = self.inner.acquire_batch_permit().await?;
        let input = build();
        // SAFETY: BatchInput can only be created with its storage contract;
        // the owner and permit remain in OwnedBatch after validation.
        let owned = match unsafe { OwnedBatch::new(input.0, permit) } {
            Ok(owned) => owned,
            Err(error) => {
                let failure = ScanError::internal(format!("invalid batch: {error}"));
                self.inner.fail(failure.clone());
                return Err(failure);
            }
        };
        self.inner.enqueue(owned)
    }

    pub(crate) fn finish(&self) {
        self.inner.finish();
    }

    pub(crate) fn fail(&self, error: ScanError) {
        self.inner.fail(error);
    }
}

impl DuckIceScan {
    fn from_request(
        request: CopiedRequest,
        execution: Execution,
        database: Arc<DatabaseRuntime>,
        transport: Arc<TransportRuntime>,
        meta_cache: Arc<duckice_core::cache::MetaCache>,
    ) -> Self {
        Self {
            inner: ScanInner::new(request, execution, database, transport, meta_cache),
            next_active: AtomicBool::new(false),
        }
    }
}

/// Spawn a generic producer and translate its return value into the scan's
/// terminal state. The operation-specific code owns request interpretation.
#[allow(dead_code)] // Wired into `duckice_start` by the reader integration in T012.
pub(crate) fn start_with_producer<F, Fut>(
    scan: &Arc<ScanInner>,
    producer: F,
) -> Result<(), RuntimeError>
where
    F: FnOnce(ScanProducer) -> Fut + Send + 'static,
    Fut: Future<Output = Result<(), ScanError>> + Send + 'static,
{
    let inner = Arc::clone(scan);
    let execution = inner.execution.clone();
    let terminal_owner = Arc::clone(&inner);
    let handle = execution.spawn_tracked_with_completion(
        async move {
            let scan_producer = ScanProducer {
                inner: Arc::clone(&inner),
            };
            let mut cancelled = inner.cancelled.subscribe();
            // Dropping the operation future on host cancellation tears down its
            // pending HTTP requests and queued child work. Producers still publish
            // the terminal error below, while ScanInner::cancel has already made
            // cancellation visible to a waiting FFI consumer.
            let outcome = if *cancelled.borrow() {
                Ok(Err(ScanError::cancelled()))
            } else {
                tokio::select! {
                    biased;
                    _ = cancelled.changed() => Ok(Err(ScanError::cancelled())),
                    outcome = CatchPanic(producer(scan_producer)) => outcome,
                }
            };
            // Publish the terminal state first, then let go of the scan: the task
            // must not be what keeps the execution's tracker entry alive after the
            // producer is finished or interrupted.
            match outcome {
                Ok(result) => result,
                Err(_) => Err(ScanError::internal("scan producer panicked")),
            }
        },
        move |result| match result {
            Ok(Ok(())) => terminal_owner.finish(),
            Ok(Err(error)) => terminal_owner.fail(error.clone()),
            Err(error) => terminal_owner.fail(ScanError::from_runtime(*error)),
        },
    )?;
    drop(handle);
    Ok(())
}

/// Wraps a producer future so a panic becomes a terminal internal error.
struct CatchPanic<F>(F);

impl<F: Future> Future for CatchPanic<F> {
    type Output = Result<F::Output, ()>;

    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        // SAFETY: The inner future is only projected and polled in place; it is
        // never moved out of this wrapper.
        let inner = unsafe { self.map_unchecked_mut(|this| &mut this.0) };
        match catch_unwind(AssertUnwindSafe(|| inner.poll(context))) {
            Ok(Poll::Ready(output)) => Poll::Ready(Ok(output)),
            Ok(Poll::Pending) => Poll::Pending,
            Err(_) => Poll::Ready(Err(())),
        }
    }
}

unsafe fn validate_batch(batch: &Batch) -> Result<(), AbiError> {
    if !batch.columns.is_null()
        && !(batch.columns as usize).is_multiple_of(std::mem::align_of::<crate::abi::Column>())
    {
        return Err(AbiError::NullPointer("misaligned batch columns"));
    }
    let column_count = usize::try_from(batch.column_count).map_err(|_| AbiError::LengthOverflow)?;
    if column_count > 0 && !batch.columns.is_null() {
        // SAFETY: The caller promises `column_count` readable Column records.
        for column in unsafe { slice::from_raw_parts(batch.columns, column_count) } {
            match column.kind {
                crate::abi::COLUMN_BIGINT
                | crate::abi::COLUMN_TIMESTAMPTZ
                | crate::abi::COLUMN_DOUBLE => {
                    if !column.data.is_null()
                        && !(column.data as usize).is_multiple_of(std::mem::align_of::<u64>())
                    {
                        return Err(AbiError::NullPointer("misaligned numeric data"));
                    }
                }
                crate::abi::COLUMN_FLOAT => {
                    if !column.data.is_null()
                        && !(column.data as usize).is_multiple_of(std::mem::align_of::<f32>())
                    {
                        return Err(AbiError::NullPointer("misaligned float data"));
                    }
                }
                crate::abi::COLUMN_VARCHAR => {
                    if !column.offsets.is_null()
                        && !(column.offsets as usize).is_multiple_of(std::mem::align_of::<u64>())
                    {
                        return Err(AbiError::NullPointer("misaligned varchar offsets"));
                    }
                }
                crate::abi::COLUMN_VARCHAR_LIST => {
                    if !column.offsets.is_null()
                        && !(column.offsets as usize).is_multiple_of(std::mem::align_of::<u64>())
                    {
                        return Err(AbiError::NullPointer("misaligned list offsets"));
                    }
                    if !column.child.is_null()
                        && !(column.child as usize)
                            .is_multiple_of(std::mem::align_of::<crate::abi::Column>())
                    {
                        return Err(AbiError::NullPointer("misaligned child column"));
                    }
                    if !column.child.is_null() {
                        // SAFETY: The top-level ABI contract promises a readable child record.
                        let child = unsafe { &*column.child };
                        if !child.offsets.is_null()
                            && !(child.offsets as usize).is_multiple_of(std::mem::align_of::<u64>())
                        {
                            return Err(AbiError::NullPointer("misaligned child offsets"));
                        }
                    }
                }
                _ => {}
            }
        }
    }
    // SAFETY: All pointer readability requirements remain the producer's
    // responsibility. Alignment checks above cover typed offset/data arrays.
    unsafe { batch.validate() }
}

#[repr(C)]
struct ErrorAllocation {
    record: Error,
    message: Box<[u8]>,
}

impl ErrorAllocation {
    fn allocate(error: ScanError) -> *mut Error {
        let message = error.message.into_bytes().into_boxed_slice();
        let mut allocation = Box::new(Self {
            record: Error {
                code: error.code,
                reserved: 0,
                message: crate::abi::Bytes {
                    ptr: ptr::null(),
                    len: message.len() as u64,
                },
            },
            message,
        });
        allocation.record.message.ptr = allocation.message.as_ptr();
        Box::into_raw(allocation).cast::<Error>()
    }
}

unsafe fn initialize_outputs(out: *mut *mut DuckIceScan, err: *mut *mut Error) {
    if !out.is_null() {
        // SAFETY: The caller supplies writable output slots by ABI contract.
        unsafe { *out = ptr::null_mut() };
    }
    if !err.is_null() {
        // SAFETY: The caller supplies writable output slots by ABI contract.
        unsafe { *err = ptr::null_mut() };
    }
}

unsafe fn initialize_error_output(err: *mut *mut Error) {
    if !err.is_null() {
        // SAFETY: The caller supplies a writable output slot by ABI contract.
        unsafe { *err = ptr::null_mut() };
    }
}

unsafe fn report_error(err: *mut *mut Error, error: ScanError) {
    if !err.is_null() {
        // SAFETY: The caller supplies a writable output slot by ABI contract.
        unsafe { *err = ErrorAllocation::allocate(error) };
    }
}

fn error_status(err: *mut *mut Error, error: ScanError) -> u32 {
    // SAFETY: `err` was supplied by the ABI caller and initialized at entry.
    unsafe { report_error(err, error) };
    STATUS_ERROR
}

#[no_mangle]
pub unsafe extern "C" fn duckice_runtime_create(
    out: *mut *mut DuckIceRuntime,
    err: *mut *mut Error,
) -> u32 {
    if !out.is_null() {
        // SAFETY: The caller supplies a writable output slot.
        unsafe { *out = ptr::null_mut() };
    }
    // SAFETY: The caller supplies a writable error slot when non-null.
    unsafe { initialize_error_output(err) };
    if out.is_null() {
        return error_status(err, ScanError::internal("runtime output pointer is null"));
    }

    match catch_unwind(AssertUnwindSafe(|| {
        let database = DatabaseRuntime::new().map_err(|error| {
            ScanError::new(ERROR_RESOURCE, format!("failed to create runtime: {error}"))
        })?;
        let transport = build_transport_runtime()?;
        let meta_cache = Arc::new(duckice_core::cache::MetaCache::default());
        Ok::<_, ScanError>(DuckIceRuntime {
            database: Arc::new(database),
            transport,
            meta_cache,
        })
    })) {
        Ok(Ok(runtime)) => {
            let runtime = Box::new(runtime);
            // SAFETY: `out` was checked non-null and is writable by contract.
            unsafe { *out = Box::into_raw(runtime) };
            crate::abi::STATUS_OK
        }
        Ok(Err(error)) => error_status(err, error),
        Err(_) => error_status(err, ScanError::internal("panic creating runtime")),
    }
}

#[no_mangle]
pub unsafe extern "C" fn duckice_runtime_destroy(runtime: *mut DuckIceRuntime) {
    if runtime.is_null() {
        return;
    }
    let _ = catch_unwind(AssertUnwindSafe(|| {
        // SAFETY: The ABI transfers the unique runtime pointer to destroy.
        let runtime = unsafe { Box::from_raw(runtime) };
        let _ = runtime.database.shutdown();
    }));
}

#[no_mangle]
pub unsafe extern "C" fn duckice_start(
    runtime: *mut DuckIceRuntime,
    request: *const Request,
    out: *mut *mut DuckIceScan,
    err: *mut *mut Error,
) -> u32 {
    // SAFETY: The caller supplies writable output slots by ABI contract.
    unsafe { initialize_outputs(out, err) };
    if runtime.is_null() || request.is_null() || out.is_null() {
        return error_status(
            err,
            ScanError::internal("runtime, request, and scan output are required"),
        );
    }

    let result = catch_unwind(AssertUnwindSafe(|| {
        // SAFETY: Runtime and request pointers are valid for this call by ABI contract.
        let runtime = unsafe { &*runtime };
        let request = unsafe { &*request };
        // Copy every borrowed C++ byte field before returning from start.
        let copied = unsafe { request.copy_inputs() }.map_err(|error| match error {
            AbiError::UnexpectedMatchFlag => ScanError::new(
                ERROR_SELECTION,
                "nearest match is only supported with point or points",
            ),
            AbiError::InvalidStatistic => {
                ScanError::new(ERROR_SELECTION, "statistic must be a non-blank UTF-8 label")
            }
            AbiError::InputLimit(message) => ScanError::new(ERROR_RESOURCE, message),
            _ => ScanError::internal(format!("invalid request: {error}")),
        })?;
        let execution = begin_scan_execution(&runtime.database, copied.execution_timeout_sec)?;
        let scan = DuckIceScan::from_request(
            copied,
            execution,
            Arc::clone(&runtime.database),
            Arc::clone(&runtime.transport),
            Arc::clone(&runtime.meta_cache),
        );
        // The producer is attached before the handle is published so a consumer
        // never observes a scan that cannot make progress.
        #[cfg(feature = "test-probes")]
        if let Some(started) = probes::start_probe(&scan.inner.request, &scan.inner) {
            started.map_err(ScanError::from_runtime)?;
        }
        if let Some(started) = crate::read_ops::start_read(&scan.inner.request, &scan.inner) {
            started.map_err(ScanError::from_runtime)?;
        }
        if let Some(started) = crate::catalog_ops::start_catalog(&scan.inner.request, &scan.inner) {
            started.map_err(ScanError::from_runtime)?;
        }
        Ok::<_, ScanError>(scan)
    }));

    match result {
        Ok(Ok(scan)) => {
            // SAFETY: `out` was checked non-null and is writable by contract.
            unsafe { *out = Box::into_raw(Box::new(scan)) };
            crate::abi::STATUS_OK
        }
        Ok(Err(error)) => error_status(err, error),
        Err(_) => error_status(err, ScanError::internal("panic starting scan")),
    }
}

#[no_mangle]
pub unsafe extern "C" fn duckice_next(
    scan: *mut DuckIceScan,
    wait_ms: u32,
    out: *mut *const Batch,
    err: *mut *mut Error,
) -> u32 {
    if !out.is_null() {
        // SAFETY: The caller supplies a writable batch output slot.
        unsafe { *out = ptr::null() };
    }
    // SAFETY: The caller supplies a writable error slot when non-null.
    unsafe { initialize_error_output(err) };
    if scan.is_null() || out.is_null() {
        return error_status(
            err,
            ScanError::internal("scan and batch output are required"),
        );
    }

    let result = catch_unwind(AssertUnwindSafe(|| {
        // SAFETY: Scan is valid for this call by ABI contract. Cancel may access
        // the same handle concurrently; its fields are synchronized internally.
        let scan = unsafe { &*scan };
        if scan
            .next_active
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return NextEvent::Error(ScanError::internal("concurrent next calls are not allowed"));
        }
        let _active = NextActiveGuard(&scan.next_active);
        scan.inner.wait_next(wait_ms)
    }));

    match result {
        Ok(NextEvent::Pending) => STATUS_PENDING,
        Ok(NextEvent::Batch(batch)) => {
            // SAFETY: `out` was checked non-null and is writable by contract.
            unsafe { *out = batch };
            STATUS_BATCH
        }
        Ok(NextEvent::End) => STATUS_END,
        Ok(NextEvent::Error(error)) => error_status(err, error),
        Err(_) => error_status(err, ScanError::internal("panic waiting for scan batch")),
    }
}

struct NextActiveGuard<'a>(&'a AtomicBool);

impl Drop for NextActiveGuard<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

#[no_mangle]
pub unsafe extern "C" fn duckice_release_batch(scan: *mut DuckIceScan, batch: *const Batch) {
    if scan.is_null() || batch.is_null() {
        return;
    }
    let _ = catch_unwind(AssertUnwindSafe(|| {
        // SAFETY: The ABI requires a live scan during release; batch identity is
        // checked before ownership is returned to the queue.
        unsafe { &*scan }.inner.release_batch(batch);
    }));
}

#[no_mangle]
pub unsafe extern "C" fn duckice_cancel(scan: *mut DuckIceScan) {
    if scan.is_null() {
        return;
    }
    let _ = catch_unwind(AssertUnwindSafe(|| {
        // SAFETY: The ABI permits cancel to race only with next. Scan internals
        // synchronize cancellation and never access the handle's owner pointer.
        let scan = unsafe { &*scan };
        #[cfg(feature = "test-probes")]
        probes::record_catalog_activity("t0", scan.inner.as_ref());
        scan.inner.cancel();
        #[cfg(feature = "test-probes")]
        probes::record_catalog_activity("t1", scan.inner.as_ref());
    }));
}

#[no_mangle]
pub unsafe extern "C" fn duckice_close(scan: *mut DuckIceScan) {
    if scan.is_null() {
        return;
    }
    let _ = catch_unwind(AssertUnwindSafe(|| {
        // SAFETY: The C ABI transfers the unique scan pointer to close and
        // prohibits concurrent calls other than an already quiesced cancel.
        let scan = unsafe { Box::from_raw(scan) };
        #[cfg(feature = "test-probes")]
        let (op, scan_id, database, transport) = (
            scan.inner.request.op,
            Arc::as_ptr(&scan.inner) as usize,
            Arc::clone(&scan.inner.database),
            Arc::clone(&scan.inner.transport),
        );
        #[cfg(feature = "test-probes")]
        probes::record_catalog_activity("t2", scan.inner.as_ref());
        scan.inner.close();
        drop(scan);
        #[cfg(feature = "test-probes")]
        if op == crate::abi::OP_CATALOG {
            let deadline = std::time::Instant::now() + Duration::from_secs(2);
            while (database.activity_counts() != (0, 0, 0) || transport.active_requests() != 0)
                && std::time::Instant::now() < deadline
            {
                std::thread::yield_now();
            }
            probes::record_activity_counts(
                "t3",
                op,
                scan_id,
                database.activity_counts(),
                transport.active_requests(),
                None,
            );
        }
    }));
}

fn begin_scan_execution(
    database: &DatabaseRuntime,
    execution_timeout_sec: u64,
) -> Result<Execution, ScanError> {
    #[cfg(feature = "test-probes")]
    if let Ok(milliseconds) = std::env::var("DUCKICE_TEST_EXECUTION_TIMEOUT_MS") {
        let milliseconds = milliseconds
            .parse::<u64>()
            .map_err(|_| ScanError::internal("invalid test execution timeout override"))?;
        return database
            .begin_execution_with_timeout(Duration::from_millis(milliseconds))
            .map_err(ScanError::from_runtime);
    }
    if execution_timeout_sec > 0 {
        return database
            .begin_execution_with_timeout(Duration::from_secs(execution_timeout_sec))
            .map_err(ScanError::from_runtime);
    }
    database.begin_execution().map_err(ScanError::from_runtime)
}

#[no_mangle]
pub unsafe extern "C" fn duckice_free_error(err: *mut Error) {
    if err.is_null() {
        return;
    }
    let _ = catch_unwind(AssertUnwindSafe(|| {
        // SAFETY: ErrorAllocation stores its ABI record as its first repr(C)
        // field, and the pointer is transferred exactly once by the contract.
        drop(unsafe { Box::from_raw(err.cast::<ErrorAllocation>()) });
    }));
}

#[no_mangle]
pub unsafe extern "C" fn duckice_cache_stats(
    runtime: *mut DuckIceRuntime,
    cache_dir: crate::abi::Bytes,
    cache_max_bytes: u64,
    meta_cache_bytes: u64,
    out_meta: *mut crate::abi::CacheStats,
    out_tiles: *mut crate::abi::CacheStats,
    err: *mut *mut Error,
) -> u32 {
    unsafe { initialize_error_output(err) };
    if runtime.is_null() || out_meta.is_null() || out_tiles.is_null() {
        return error_status(
            err,
            ScanError::internal("runtime and cache stats output pointers are required"),
        );
    }
    let result = catch_unwind(AssertUnwindSafe(|| {
        let runtime = unsafe { &*runtime };
        let dir_bytes = unsafe { cache_dir.as_slice() }
            .map_err(|e| ScanError::new(ERROR_RESOURCE, format!("invalid cache_dir: {e}")))?;
        let dir_str = std::str::from_utf8(dir_bytes)
            .map_err(|_| ScanError::new(ERROR_RESOURCE, "duckice_cache_dir must be valid UTF-8"))?;
        let meta = runtime.meta_cache.stats(meta_cache_bytes);
        let tiles = duckice_core::tile_cache::stats_for_dir(
            std::path::Path::new(dir_str),
            cache_max_bytes,
            &runtime.meta_cache.tile_counters,
        )
        .map_err(|msg| ScanError::new(ERROR_RESOURCE, msg))?;
        unsafe {
            *out_meta = crate::abi::CacheStats {
                entries: meta.entries,
                bytes: meta.bytes,
                max_bytes: meta.max_bytes,
                hits: meta.hits,
                misses: meta.misses,
                evictions: meta.evictions,
            };
            *out_tiles = crate::abi::CacheStats {
                entries: tiles.entries,
                bytes: tiles.bytes,
                max_bytes: tiles.max_bytes,
                hits: tiles.hits,
                misses: tiles.misses,
                evictions: tiles.evictions,
            };
        }
        Ok::<_, ScanError>(())
    }));
    match result {
        Ok(Ok(())) => crate::abi::STATUS_OK,
        Ok(Err(error)) => error_status(err, error),
        Err(_) => error_status(err, ScanError::internal("panic reading cache stats")),
    }
}

#[no_mangle]
pub unsafe extern "C" fn duckice_runtime_stats(
    runtime: *mut DuckIceRuntime,
    out_runtime: *mut crate::abi::RuntimeStats,
    out_last_query: *mut crate::abi::RuntimeStats,
    err: *mut *mut Error,
) -> u32 {
    unsafe { initialize_error_output(err) };
    if runtime.is_null() || out_runtime.is_null() || out_last_query.is_null() {
        return error_status(
            err,
            ScanError::internal("runtime and runtime stats output pointers are required"),
        );
    }
    let result = catch_unwind(AssertUnwindSafe(|| {
        let runtime = unsafe { &*runtime };
        let (rt, last) = runtime.transport.stats_snapshot();
        unsafe {
            *out_runtime = rt.into();
            *out_last_query = last.into();
        }
        Ok::<_, ScanError>(())
    }));
    match result {
        Ok(Ok(())) => crate::abi::STATUS_OK,
        Ok(Err(error)) => error_status(err, error),
        Err(_) => error_status(err, ScanError::internal("panic reading runtime stats")),
    }
}

#[no_mangle]
pub unsafe extern "C" fn duckice_cache_clear(
    runtime: *mut DuckIceRuntime,
    cache_dir: crate::abi::Bytes,
    err: *mut *mut Error,
) -> u32 {
    unsafe { initialize_error_output(err) };
    if runtime.is_null() {
        return error_status(err, ScanError::internal("runtime pointer is required"));
    }
    let result = catch_unwind(AssertUnwindSafe(|| {
        let runtime = unsafe { &*runtime };
        let dir_bytes = unsafe { cache_dir.as_slice() }
            .map_err(|e| ScanError::new(ERROR_RESOURCE, format!("invalid cache_dir: {e}")))?;
        let dir_str = std::str::from_utf8(dir_bytes)
            .map_err(|_| ScanError::new(ERROR_RESOURCE, "duckice_cache_dir must be valid UTF-8"))?;
        runtime.meta_cache.clear();
        duckice_core::tile_cache::clear_cache_dir(
            std::path::Path::new(dir_str),
            &runtime.meta_cache.tile_counters,
        )
        .map_err(|msg| ScanError::new(ERROR_RESOURCE, msg))?;
        Ok::<_, ScanError>(())
    }));
    match result {
        Ok(Ok(())) => crate::abi::STATUS_OK,
        Ok(Err(error)) => error_status(err, error),
        Err(_) => error_status(err, ScanError::internal("panic clearing cache")),
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

fn wait_timeout<'a, T>(
    condition: &Condvar,
    guard: MutexGuard<'a, T>,
    timeout: Duration,
) -> (MutexGuard<'a, T>, std::sync::WaitTimeoutResult) {
    condition
        .wait_timeout(guard, timeout)
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::abi::{Bytes, Column, ABI_VERSION, STATUS_OK};
    use std::mem::size_of;
    use std::sync::mpsc;
    use std::thread;

    fn empty_bytes() -> Bytes {
        Bytes {
            ptr: ptr::null(),
            len: 0,
        }
    }

    fn request() -> Request {
        Request {
            abi: ABI_VERSION,
            size: size_of::<Request>() as u32,
            // Synthetic op: production ops (3/4/5/6) get a reader producer attached in start.
            op: 77,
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

    /// Build a scan bound to the caller's per-database runtime.
    fn new_scan(database: &Arc<DatabaseRuntime>) -> Arc<ScanInner> {
        let request = unsafe { request().copy_inputs() }.expect("copy empty request");
        let transport =
            Arc::new(TransportRuntime::new(TransportConfig::default()).expect("transport"));
        ScanInner::new(
            request,
            database.begin_execution().expect("execution"),
            Arc::clone(database),
            transport,
            Arc::new(duckice_core::cache::MetaCache::default()),
        )
    }

    struct IntBatchStorage {
        _values: Box<[i64]>,
        _columns: Box<[Column]>,
    }

    // SAFETY: The ABI columns only point into `_values`, both boxed allocations
    // stay fixed, and the storage is accessed only by its owning batch.
    unsafe impl Send for IntBatchStorage {}

    fn int_batch(value: i64) -> (Box<Batch>, Box<dyn Any + Send>) {
        let values = vec![value].into_boxed_slice();
        let columns = vec![Column {
            kind: crate::abi::COLUMN_BIGINT,
            flags: 0,
            count: 1,
            validity: ptr::null(),
            data: values.as_ptr().cast::<u8>(),
            data_bytes: size_of::<i64>() as u64,
            offsets: ptr::null(),
            child: ptr::null(),
        }]
        .into_boxed_slice();
        let batch = Box::new(Batch {
            rows: 1,
            column_count: 1,
            columns: columns.as_ptr(),
        });
        (
            batch,
            Box::new(IntBatchStorage {
                _values: values,
                _columns: columns,
            }),
        )
    }

    async fn submit(producer: &ScanProducer, value: i64) -> Result<(), ScanError> {
        let (batch, storage) = int_batch(value);
        // SAFETY: `int_batch` returns pointers into storage, retained by submit.
        let input = unsafe { BatchInput::new(batch, storage) };
        producer.submit_batch(input).await
    }

    fn wait_for_activity(database: &DatabaseRuntime, expected: (usize, usize, usize)) {
        let deadline = std::time::Instant::now() + Duration::from_secs(1);
        loop {
            let counts = database.activity_counts();
            if counts == expected {
                return;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "activity counts {counts:?}, expected {expected:?}"
            );
            thread::yield_now();
        }
    }

    #[test]
    fn cancellation_releases_execution_task_and_decode_permit_ten_times() {
        let database = Arc::new(DatabaseRuntime::new().expect("database runtime"));
        for _ in 0..10 {
            let scan = new_scan(&database);
            assert_eq!(database.activity_counts(), (1, 0, 0));
            let (started_tx, started_rx) = mpsc::channel();
            start_with_producer(&scan, move |producer| async move {
                let _permit = producer
                    .inner
                    .execution
                    .acquire_decode_permit()
                    .await
                    .map_err(|error| ScanError::new(ERROR_INTERNAL, error.to_string()))?;
                started_tx.send(()).expect("producer holds decode permit");
                std::future::pending::<()>().await;
                Ok(())
            })
            .expect("start producer");
            started_rx
                .recv_timeout(Duration::from_secs(1))
                .expect("producer acquired permit");
            assert_eq!(database.activity_counts(), (1, 1, 1));

            scan.cancel();
            wait_for_activity(&database, (1, 0, 0));
            scan.close();
            drop(scan);
            wait_for_activity(&database, (0, 0, 0));
        }
        database.shutdown().expect("shutdown");
    }

    #[test]
    fn cancellation_with_full_batch_queue_releases_slow_consumer_producer() {
        let database = Arc::new(DatabaseRuntime::new().expect("database runtime"));
        let scan = new_scan(&database);
        let (filled_tx, filled_rx) = mpsc::channel();
        let producer_started = start_with_producer(&scan, move |producer| async move {
            submit(&producer, 1).await?;
            submit(&producer, 2).await?;
            filled_tx.send(()).expect("queue filled");
            submit(&producer, 3).await?;
            Ok(())
        });
        producer_started.expect("start producer");
        filled_rx
            .recv_timeout(Duration::from_secs(1))
            .expect("two batches queued");
        assert_eq!(database.activity_counts(), (1, 1, 0));
        thread::sleep(Duration::from_millis(30));
        assert_eq!(
            database.activity_counts(),
            (1, 1, 0),
            "third batch remains blocked by the slow consumer"
        );

        scan.cancel();
        wait_for_activity(&database, (1, 0, 0));
        assert!(
            matches!(scan.wait_next(0), NextEvent::Error(error) if error.code == ERROR_CANCELLED)
        );
        scan.close();
        drop(scan);
        wait_for_activity(&database, (0, 0, 0));
        database.shutdown().expect("shutdown");
    }

    #[test]
    fn cancel_wakes_next_while_it_is_waiting() {
        let database = Arc::new(DatabaseRuntime::new().expect("database runtime"));
        let scan = new_scan(&database);
        let (started_tx, started_rx) = mpsc::channel();
        let waiter = Arc::clone(&scan);
        let next_thread = thread::spawn(move || {
            started_tx.send(()).expect("next started");
            matches!(waiter.wait_next(5_000), NextEvent::Error(error) if error.code == ERROR_CANCELLED)
        });
        started_rx.recv().expect("waiter entered");
        thread::sleep(Duration::from_millis(10));
        scan.cancel();
        assert!(next_thread.join().expect("next thread"));
        scan.close();
        drop(scan);
        database.shutdown().expect("shutdown");
    }

    #[test]
    fn releasing_a_batch_wakes_producer_blocked_by_the_two_slot_queue() {
        let database = Arc::new(DatabaseRuntime::new().expect("database runtime"));
        let scan = new_scan(&database);
        let (filled_tx, filled_rx) = mpsc::channel();
        let (published_tx, published_rx) = mpsc::channel();
        let producer_started = start_with_producer(&scan, move |producer| async move {
            submit(&producer, 1).await?;
            submit(&producer, 2).await?;
            filled_tx.send(()).expect("two batches queued");
            submit(&producer, 3).await?;
            published_tx.send(()).expect("third batch published");
            Ok(())
        });
        producer_started.expect("start producer");
        filled_rx
            .recv_timeout(Duration::from_secs(1))
            .expect("first two batches queued");

        let borrowed = match scan.wait_next(0) {
            NextEvent::Batch(batch) => batch,
            event => panic!("expected first batch, got {event:?}"),
        };
        assert_eq!(
            published_rx.recv_timeout(Duration::from_millis(40)),
            Err(mpsc::RecvTimeoutError::Timeout),
            "third producer must wait while both permits are held"
        );
        scan.release_batch(borrowed);
        published_rx
            .recv_timeout(Duration::from_secs(1))
            .expect("releasing a batch wakes the producer");
        scan.close();
        drop(scan);
        database.shutdown().expect("shutdown");
    }

    #[test]
    fn budget_lease_attached_to_batch_releases_only_on_release_batch() {
        for cancel in [false, true] {
            let database = Arc::new(DatabaseRuntime::new().expect("database runtime"));
            let scan = new_scan(&database);
            let tracker = duckice_core::reader::BudgetTracker::new(1024);
            let lease_a = tracker.try_reserve(400).expect("lease a");
            let lease_b = tracker.try_reserve(300).expect("lease b");
            let tracker_for_prod = Arc::clone(&tracker);
            let (filled_tx, filled_rx) = mpsc::channel();
            start_with_producer(&scan, move |producer| async move {
                let l1 = lease_a.clone();
                producer
                    .submit_batch_with(move || {
                        let _keep = l1;
                        let (b, mut s) = int_batch(1);
                        s = Box::new((s, lease_a));
                        unsafe { BatchInput::new(b, s) }
                    })
                    .await?;
                let l2 = lease_b.clone();
                producer
                    .submit_batch_with(move || {
                        let _keep = l2;
                        let (b, mut s) = int_batch(2);
                        s = Box::new((s, lease_b));
                        unsafe { BatchInput::new(b, s) }
                    })
                    .await?;
                filled_tx.send(tracker_for_prod.used()).expect("filled");
                Ok(())
            })
            .expect("start producer");
            assert_eq!(filled_rx.recv_timeout(Duration::from_secs(1)).unwrap(), 700);
            let NextEvent::Batch(first) = scan.wait_next(1000) else {
                panic!("expected first batch");
            };
            assert_eq!(tracker.used(), 700);
            scan.release_batch(first);
            assert_eq!(tracker.used(), 300);
            let NextEvent::Batch(second) = scan.wait_next(1000) else {
                panic!("expected second batch");
            };
            assert_eq!(tracker.used(), 300);
            if cancel {
                scan.cancel();
                wait_for_activity(&database, (1, 0, 0));
            }
            scan.release_batch(second);
            assert_eq!(tracker.used(), 0);
            scan.close();
            drop(scan);
            database.shutdown().expect("shutdown");
        }
    }

    #[test]
    fn first_terminal_error_wins_and_discards_queued_batches() {
        let database = Arc::new(DatabaseRuntime::new().expect("database runtime"));
        let scan = new_scan(&database);
        let first = ScanError::new(4, "first transport failure");
        let first_for_producer = first.clone();
        let (terminal_tx, terminal_rx) = mpsc::channel();
        start_with_producer(&scan, move |producer| async move {
            submit(&producer, 1).await?;
            producer.fail(first_for_producer.clone());
            producer.fail(ScanError::new(ERROR_INTERNAL, "later internal failure"));
            terminal_tx.send(()).expect("first error installed");
            Ok(())
        })
        .expect("start producer");
        terminal_rx
            .recv_timeout(Duration::from_secs(1))
            .expect("first error installed");
        assert_eq!(scan.wait_next(0), NextEvent::Error(first));
        scan.close();
        drop(scan);
        database.shutdown().expect("shutdown");
    }

    #[test]
    fn repeated_cancel_preserves_the_first_terminal_error() {
        let database = Arc::new(DatabaseRuntime::new().expect("database runtime"));
        let scan = new_scan(&database);
        let producer = ScanProducer {
            inner: Arc::clone(&scan),
        };
        let first = ScanError::new(5, "snapshot failure");
        producer.fail(first.clone());
        scan.cancel();
        scan.cancel();
        assert_eq!(scan.wait_next(0), NextEvent::Error(first));
        scan.close();
        drop(producer);
        drop(scan);
        database.shutdown().expect("shutdown");
    }

    #[test]
    fn close_cleanup_runs_once() {
        let database = Arc::new(DatabaseRuntime::new().expect("database runtime"));
        let scan = new_scan(&database);
        assert!(scan.close());
        assert!(!scan.close());
        assert!(lock(&scan.state).closed);
        drop(scan);
        database.shutdown().expect("shutdown");
    }

    #[test]
    fn start_copies_cpp_borrowed_inputs_before_returning() {
        let mut runtime = ptr::null_mut();
        let mut error = ptr::null_mut();
        // SAFETY: Output slots are writable and the returned runtime is closed below.
        let created = unsafe { duckice_runtime_create(&mut runtime, &mut error) };
        assert_eq!(created, STATUS_OK);
        assert!(error.is_null());

        let mut source = b"icechunk-id\0retained".to_vec();
        let mut region_id = b"region-1".to_vec();
        let mut statistic = *b"mean";
        let regions = [crate::abi::Region {
            id: Bytes {
                ptr: region_id.as_ptr(),
                len: region_id.len() as u64,
            },
            wkb: Bytes {
                ptr: b"\0\x01WKB".as_ptr(),
                len: 5,
            },
        }];
        let request = Request {
            source: Bytes {
                ptr: source.as_ptr(),
                len: source.len() as u64,
            },
            statistic: Bytes {
                ptr: statistic.as_ptr(),
                len: statistic.len() as u64,
            },
            op: crate::abi::OP_REGIONS,
            regions: regions.as_ptr(),
            region_count: regions.len() as u64,
            ..request()
        };
        let mut scan = ptr::null_mut();
        // SAFETY: Request data is valid through start; start must own all bytes on return.
        let status = unsafe { duckice_start(runtime, &request, &mut scan, &mut error) };
        assert_eq!(status, STATUS_OK);
        assert!(error.is_null());
        source.fill(0);
        region_id.fill(0);
        statistic.fill(0);

        // SAFETY: The scan handle remains live and its request is owned Rust storage.
        let copied = &unsafe { &*scan }.inner.request;
        assert_eq!(copied.source, b"icechunk-id\0retained");
        assert_eq!(copied.regions[0].id, b"region-1");
        assert_eq!(copied.statistic.as_deref(), Some("mean"));
        assert_eq!(copied.regions[0].wkb, b"\0\x01WKB");
        // SAFETY: Both handles are uniquely owned and no next call is active.
        unsafe { duckice_close(scan) };
        // SAFETY: Runtime has no remaining executions after scan close.
        unsafe { duckice_runtime_destroy(runtime) };
    }

    #[test]
    fn malformed_batch_becomes_internal_error_without_retaining_its_permit() {
        let database = Arc::new(DatabaseRuntime::new().expect("database runtime"));
        let scan = new_scan(&database);
        let (mut batch, storage) = int_batch(4);
        batch.rows = 0;
        // SAFETY: The input retains the backing buffers; the row count is
        // deliberately malformed so structural validation rejects the batch.
        let input = unsafe { BatchInput::new(batch, storage) };
        let (error_tx, error_rx) = mpsc::channel();
        start_with_producer(&scan, move |producer| async move {
            let result = producer.submit_batch(input).await;
            let error = result.expect_err("empty batch must fail validation");
            error_tx.send(error.clone()).expect("batch error sent");
            Err(error)
        })
        .expect("start producer");
        let error = error_rx
            .recv_timeout(Duration::from_secs(1))
            .expect("batch validation error");
        assert_eq!(error.code, ERROR_INTERNAL);
        assert_eq!(scan.wait_next(0), NextEvent::Error(error));
        scan.close();
        drop(scan);
        database.shutdown().expect("shutdown");
    }

    #[test]
    fn error_allocation_is_independent_of_scan_lifetime() {
        let error = ErrorAllocation::allocate(ScanError::new(4, "transport"));
        // SAFETY: ErrorAllocation owns both the record and message until freed.
        let record = unsafe { &*error };
        assert_eq!(record.code, 4);
        assert_eq!(
            unsafe {
                slice::from_raw_parts(
                    record.message.ptr,
                    usize::try_from(record.message.len).expect("message length"),
                )
            },
            b"transport"
        );
        // SAFETY: The test frees the allocation exactly once.
        unsafe { duckice_free_error(error) };
    }

    fn next_status(scan: &DuckIceScan, wait_ms: u32) -> (u32, *const Batch, *mut Error) {
        let mut batch = ptr::null();
        let mut error = ptr::null_mut();
        // SAFETY: The scan handle is live, single-consumer, and output slots are writable.
        let status = unsafe {
            duckice_next(
                scan as *const DuckIceScan as *mut DuckIceScan,
                wait_ms,
                &mut batch,
                &mut error,
            )
        };
        (status, batch, error)
    }

    fn queued_scan() -> (Box<DuckIceScan>, Vec<i64>, *mut DuckIceRuntime) {
        let mut runtime = ptr::null_mut();
        let mut error = ptr::null_mut();
        // SAFETY: Writable output slots; the runtime is destroyed at the end of the test.
        assert_eq!(
            unsafe { duckice_runtime_create(&mut runtime, &mut error) },
            STATUS_OK
        );
        let request = Box::new(request());
        let mut scan = ptr::null_mut();
        // SAFETY: Valid runtime, request, and output slots.
        let status = unsafe { duckice_start(runtime, &*request, &mut scan, &mut error) };
        assert_eq!((status, error), (STATUS_OK, ptr::null_mut()));
        // SAFETY: start returned a unique live handle to this test.
        let scan = unsafe { Box::from_raw(scan) };
        start_with_producer(&scan.inner, |producer| async move {
            submit(&producer, 7).await?;
            submit(&producer, 8).await?;
            Ok(())
        })
        .expect("start producer");
        (scan, vec![7, 8], runtime)
    }

    /// Close the scan and then destroy the runtime, in the ABI-required order.
    fn finish_scan(scan: Box<DuckIceScan>, runtime: *mut DuckIceRuntime) {
        // SAFETY: Unique owner closes exactly once; no next call is active.
        unsafe { duckice_close(Box::into_raw(scan)) };
        // SAFETY: All executions belonging to this runtime are closed.
        unsafe { duckice_runtime_destroy(runtime) };
    }

    fn batch_value(batch: *const Batch) -> i64 {
        // SAFETY: Borrowed batches stay valid until release_batch.
        let batch = unsafe { &*batch };
        // SAFETY: The column data was built as an aligned i64 array of `rows` entries.
        let values = unsafe {
            slice::from_raw_parts(batch.columns.read().data.cast::<i64>(), batch.rows as usize)
        };
        values[0]
    }

    #[test]
    fn end_to_end_handle_lifecycle_delivers_batches_then_end() {
        let (scan, expected, runtime) = queued_scan();
        let mut seen = Vec::new();
        loop {
            let (status, batch, error) = next_status(&scan, 1_000);
            assert!(error.is_null(), "no error is delivered on the success path");
            match status {
                STATUS_BATCH => {
                    seen.push(batch_value(batch));
                    // SAFETY: The batch is the one currently borrowed from this scan.
                    unsafe {
                        duckice_release_batch((&*scan as *const DuckIceScan).cast_mut(), batch)
                    };
                }
                STATUS_END => break,
                other => panic!("unexpected status {other} after {seen:?}"),
            }
        }
        assert_eq!(seen, expected);
        finish_scan(scan, runtime);
    }

    #[test]
    fn borrowed_batch_survives_segmented_copies_until_released() {
        let (scan, _, runtime) = queued_scan();
        let (_, batch, error) = next_status(&scan, 1_000);
        assert!(error.is_null());
        // Two borrowed batches at once are rejected by the contract.
        let (status, second, second_error) = next_status(&scan, 0);
        assert_eq!(status, STATUS_ERROR);
        assert!(second.is_null());
        // SAFETY: The error slot was populated by duckice_next.
        unsafe { duckice_free_error(second_error) };
        // Segment copies read the same borrowed batch several times before release.
        assert_eq!(batch_value(batch), 7);
        assert_eq!(batch_value(batch), 7);
        // SAFETY: Release once after the final segment copy.
        unsafe { duckice_release_batch((&*scan as *const DuckIceScan).cast_mut(), batch) };
        // The second queued batch is still delivered after the misuse was rejected.
        let (status, second_batch, error) = next_status(&scan, 1_000);
        assert_eq!((status, error), (STATUS_BATCH, ptr::null_mut()));
        assert_eq!(batch_value(second_batch), 8);
        // SAFETY: Release the second borrowed batch.
        unsafe { duckice_release_batch((&*scan as *const DuckIceScan).cast_mut(), second_batch) };
        let (status, _, error) = next_status(&scan, 1_000);
        assert_eq!(status, STATUS_END);
        assert!(error.is_null());
        finish_scan(scan, runtime);
    }

    #[test]
    fn start_reports_invalid_match_and_input_limits_synchronously() {
        use crate::abi::{Point, FLAG_MATCH_NEAREST, FLAG_WIDE_VARIABLES, OP_BBOX, OP_POINTS};
        use duckice_core::request::{MAX_POINTS, MAX_VARIABLES, PER_POINT_MAX_ID_BYTES};

        let mut runtime = ptr::null_mut();
        let mut error = ptr::null_mut();
        assert_eq!(
            unsafe { duckice_runtime_create(&mut runtime, &mut error) },
            STATUS_OK
        );
        let invalid_match = Request {
            op: OP_BBOX,
            flags: FLAG_MATCH_NEAREST,
            ..request()
        };
        let variables = [empty_bytes(); MAX_VARIABLES + 1];
        let too_many_variables = Request {
            op: OP_BBOX,
            flags: FLAG_WIDE_VARIABLES,
            variables: variables.as_ptr(),
            variable_count: variables.len() as u64,
            ..request()
        };
        let oversized_id = [b'a'; PER_POINT_MAX_ID_BYTES as usize + 1];
        let point = Point {
            id: Bytes {
                ptr: oversized_id.as_ptr(),
                len: 1,
            },
            latitude: 0.0,
            longitude: 0.0,
        };
        let points = [point; MAX_POINTS + 1];
        let too_many_points = Request {
            op: OP_POINTS,
            points: points.as_ptr(),
            point_count: points.len() as u64,
            ..request()
        };
        let oversized_point = Point {
            id: Bytes {
                len: oversized_id.len() as u64,
                ..point.id
            },
            ..point
        };
        let too_long_id = Request {
            op: OP_POINTS,
            points: &oversized_point,
            point_count: 1,
            ..request()
        };
        for (request, code) in [
            (invalid_match, ERROR_SELECTION),
            (too_many_variables, ERROR_RESOURCE),
            (too_many_points, ERROR_RESOURCE),
            (too_long_id, ERROR_RESOURCE),
        ] {
            let mut scan = ptr::null_mut();
            // SAFETY: The request and its borrowed fields live through this call.
            assert_eq!(
                unsafe { duckice_start(runtime, &request, &mut scan, &mut error) },
                STATUS_ERROR
            );
            assert!(scan.is_null());
            assert!(!error.is_null());
            assert_eq!(unsafe { (*error).code }, code);
            unsafe { duckice_free_error(error) };
        }
        unsafe { duckice_runtime_destroy(runtime) };
    }

    #[test]
    fn sync_and_async_failures_deliver_one_releasable_error_each() {
        let mut runtime = ptr::null_mut();
        let mut error = ptr::null_mut();
        // SAFETY: Writable output slots; the runtime is destroyed at the end.
        assert_eq!(
            unsafe { duckice_runtime_create(&mut runtime, &mut error) },
            STATUS_OK
        );

        // Synchronous failure: malformed ABI version is rejected before any handle exists.
        let mut bad = request();
        bad.abi = 99;
        let mut scan = ptr::null_mut();
        // SAFETY: Valid pointers; the request is intentionally malformed.
        let status = unsafe { duckice_start(runtime, &bad, &mut scan, &mut error) };
        assert_eq!(status, STATUS_ERROR);
        assert!(
            scan.is_null(),
            "synchronous failure must not create a handle"
        );
        // SAFETY: The error record is owned by this test until freed.
        assert_eq!(unsafe { (*error).code }, ERROR_INTERNAL);
        // SAFETY: C++ copies the text, then Rust frees the record exactly once.
        unsafe { duckice_free_error(error) };

        // Asynchronous failure: the producer fails after start returned a handle.
        let request = Box::new(request());
        let mut error = ptr::null_mut();
        // SAFETY: Valid runtime, request, and output slots.
        assert_eq!(
            unsafe { duckice_start(runtime, &*request, &mut scan, &mut error) },
            STATUS_OK
        );
        assert!(error.is_null());
        // SAFETY: start returned a unique live handle.
        let scan = unsafe { Box::from_raw(scan) };
        start_with_producer(&scan.inner, |_producer| async {
            Err(ScanError::new(4, "remote hung up"))
        })
        .expect("start failing producer");
        let (status, batch, error) = next_status(&scan, 1_000);
        assert_eq!((status, batch), (STATUS_ERROR, ptr::null()));
        // SAFETY: duckice_next delivered one error record.
        assert_eq!(unsafe { (*error).code }, 4);
        // SAFETY: Freed exactly once after the message is consumed.
        unsafe { duckice_free_error(error) };
        // The terminal error is sticky: later next calls deliver the same error again.
        let (status, _, error) = next_status(&scan, 0);
        assert_eq!(status, STATUS_ERROR);
        // SAFETY: Each error delivery owns one record.
        unsafe { duckice_free_error(error) };
        // SAFETY: Unique owner closes exactly once.
        unsafe { duckice_close(Box::into_raw(scan)) };
        // SAFETY: No executions remain for this runtime.
        unsafe { duckice_runtime_destroy(runtime) };
    }

    #[test]
    fn cancel_runs_concurrently_with_a_blocked_next() {
        let mut runtime = ptr::null_mut();
        let mut error = ptr::null_mut();
        // SAFETY: Writable output slots; the runtime is destroyed by finish_scan.
        assert_eq!(
            unsafe { duckice_runtime_create(&mut runtime, &mut error) },
            STATUS_OK
        );
        let request = Box::new(request());
        let mut scan = ptr::null_mut();
        // SAFETY: Valid runtime, request, and output slots.
        assert_eq!(
            unsafe { duckice_start(runtime, &*request, &mut scan, &mut error) },
            STATUS_OK
        );
        // SAFETY: start returned a unique live handle.
        let scan = unsafe { Box::from_raw(scan) };
        // A producer that never finishes leaves next genuinely waiting, so cancel
        // has to be what wakes it. The producer is moved into the tracked task;
        // its `ScanProducer` keeps the scan alive there until `close` cancels it.
        let pending_scan = Arc::clone(&scan.inner);
        start_with_producer(&pending_scan, |_producer| std::future::pending())
            .expect("start blocking producer");
        drop(pending_scan);

        let cancel_scan = Arc::clone(&scan.inner);
        let cancel_thread = thread::spawn(move || {
            thread::sleep(Duration::from_millis(20));
            cancel_scan.cancel();
            cancel_scan.cancel();
        });
        let (status, batch, error) = next_status(&scan, 5_000);
        cancel_thread.join().expect("cancel thread");
        assert_eq!((status, batch), (STATUS_ERROR, ptr::null()));
        // SAFETY: duckice_next delivered the cancellation error record.
        assert_eq!(unsafe { (*error).code }, ERROR_CANCELLED);
        // SAFETY: Freed exactly once.
        unsafe { duckice_free_error(error) };
        finish_scan(scan, runtime);
    }
}
