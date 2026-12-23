//! Per-database Tokio runtime and the execution resources shared with scans.
//!
//! `DatabaseRuntime` keeps the Tokio `Runtime` on a dedicated owner thread. Its
//! workers can finish their tasks without ever dropping the runtime they run
//! on, including when shutdown is requested by a worker itself.

use std::future::Future;
use std::io;
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use tokio::runtime::{Builder, Handle};
use tokio::sync::{watch, OwnedSemaphorePermit, Semaphore};
use tokio::task::JoinHandle as TokioJoinHandle;

/// Maximum number of decode operations running for one database instance.
pub const MAX_DECODE_TASKS: usize = 2;
/// Maximum number of buffered output batches retained by one execution.
pub const MAX_BUFFERED_BATCHES: usize = 2;
/// Maximum lifetime of one execution, measured from `begin_execution`.
pub const EXECUTION_DEADLINE: Duration = Duration::from_secs(5 * 60);

/// Maximum concurrent streaming decode operations (WN3 statistical Zstd),
/// decoupled from the GFS 4D `MAX_DECODE_TASKS = 2` limit.
pub fn max_streaming_decode_tasks() -> usize {
    std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(2)
        .clamp(2, 8)
}

fn runtime_worker_threads() -> usize {
    std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(2)
        .clamp(2, 4)
}

/// Reserve at least 4 blocking threads above the streaming decode cap so DNS,
/// manifest, and region-membership work never starve behind Zstd decode.
fn max_blocking_threads() -> usize {
    max_streaming_decode_tasks() + 4
}
/// Upper bound for dropping the Tokio runtime after the tracker reports idle.
/// The 35 s budget in the plan covers reclaiming tasks, which `wait_until_idle`
/// already enforces before this point.
const RUNTIME_JOIN_TIMEOUT: Duration = Duration::from_secs(5);

/// Failure to start work or shut down a database runtime.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RuntimeError {
    /// The database runtime is closing or has shut down.
    Closing,
    /// The execution's five-minute deadline has elapsed.
    DeadlineExceeded,
    /// A blocking shutdown was requested from a Tokio runtime context.
    BlockingInRuntime,
    /// The runtime owner thread terminated unexpectedly.
    OwnerThreadFailed,
}

impl std::fmt::Display for RuntimeError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Closing => formatter.write_str("database runtime is closing"),
            Self::DeadlineExceeded => formatter.write_str("execution deadline elapsed"),
            Self::BlockingInRuntime => {
                formatter.write_str("blocking shutdown cannot run in a Tokio runtime")
            }
            Self::OwnerThreadFailed => formatter.write_str("database runtime owner failed"),
        }
    }
}

impl std::error::Error for RuntimeError {}

/// One database instance's shared, bounded asynchronous runtime.
///
/// `close` rejects new executions and cancels permit waiters. `shutdown` also
/// waits for executions, tracked tasks and decode permits to be released. If
/// called from any Tokio runtime context, shutdown is still initiated, but the
/// caller receives `BlockingInRuntime` instead of blocking a runtime worker.
pub struct DatabaseRuntime {
    state: Arc<RuntimeState>,
    owner_thread: Mutex<Option<JoinHandle<()>>>,
}

impl DatabaseRuntime {
    /// Create a runtime with a fixed worker pool and two shared decode permits.
    pub fn new() -> io::Result<Self> {
        let tracker = Arc::new(ActivityTracker::default());
        let (shutdown_tx, shutdown_rx) = mpsc::channel();
        let (startup_tx, startup_rx) = mpsc::sync_channel(1);
        let owner_tracker = Arc::clone(&tracker);

        let owner_thread = thread::Builder::new()
            .name("duckice-runtime-owner".to_owned())
            .spawn(move || runtime_owner(startup_tx, shutdown_rx, owner_tracker))?;

        let runtime_handle = match startup_rx.recv() {
            Ok(Ok(handle)) => handle,
            Ok(Err(error)) => {
                let _ = owner_thread.join();
                return Err(error);
            }
            Err(_) => {
                let _ = owner_thread.join();
                return Err(io::Error::other(
                    "Tokio runtime owner failed during startup",
                ));
            }
        };

        let (close_tx, _) = watch::channel(false);
        let state = Arc::new(RuntimeState {
            tracker,
            runtime_handle,
            decode_semaphore: Arc::new(Semaphore::new(MAX_DECODE_TASKS)),
            streaming_decode_semaphore: Arc::new(Semaphore::new(max_streaming_decode_tasks())),
            close_tx,
            shutdown_tx: Mutex::new(Some(shutdown_tx)),
        });

        Ok(Self {
            state,
            owner_thread: Mutex::new(Some(owner_thread)),
        })
    }

    /// Reject new work and wake tasks waiting for a decode or batch permit.
    /// Existing tasks continue under tracker ownership until they finish.
    pub fn close(&self) {
        self.state.close();
    }

    /// Whether this database instance has stopped accepting new work.
    pub fn is_closing(&self) -> bool {
        self.state.tracker.is_closing()
    }

    /// Tracked (executions, tasks, decode permits); used by the FFI crate's tests.
    pub fn activity_counts(&self) -> (usize, usize, usize) {
        self.state.tracker.counts()
    }

    /// Begin an execution with its own deadline and two output-batch slots.
    pub fn begin_execution(&self) -> Result<Execution, RuntimeError> {
        self.begin_execution_with_timeout(EXECUTION_DEADLINE)
    }

    /// Begin an execution with a caller-supplied timeout (used by test probes).
    pub fn begin_execution_with_timeout(
        &self,
        timeout: Duration,
    ) -> Result<Execution, RuntimeError> {
        let deadline = Instant::now()
            .checked_add(timeout)
            .ok_or(RuntimeError::DeadlineExceeded)?;
        self.state.tracker.start_execution()?;
        let execution = Arc::new(ExecutionInner {
            state: Arc::clone(&self.state),
            deadline,
            batch_semaphore: Arc::new(Semaphore::new(MAX_BUFFERED_BATCHES)),
        });
        Ok(Execution { inner: execution })
    }

    /// Close the runtime and wait until all tracked activity and permits drain.
    ///
    /// The Tokio runtime itself is always shut down by its dedicated owner
    /// thread. A call from inside a Tokio runtime initiates shutdown and returns
    /// `BlockingInRuntime`; a later call from a non-runtime thread can wait for
    /// completion.
    pub fn shutdown(&self) -> Result<(), RuntimeError> {
        self.state.request_shutdown();

        if Handle::try_current().is_ok() {
            return Err(RuntimeError::BlockingInRuntime);
        }

        self.state.tracker.wait_until_shutdown();
        if let Some(owner_thread) = lock(&self.owner_thread).take() {
            if owner_thread.join().is_err() {
                return Err(RuntimeError::OwnerThreadFailed);
            }
        }
        Ok(())
    }
}

impl Drop for DatabaseRuntime {
    fn drop(&mut self) {
        // Never drop the Tokio Runtime here. The owner thread drains it and
        // performs shutdown, even if this destructor runs on one of its workers.
        self.state.request_shutdown();
    }
}

fn runtime_owner(
    startup_tx: mpsc::SyncSender<io::Result<Handle>>,
    shutdown_rx: Receiver<()>,
    tracker: Arc<ActivityTracker>,
) {
    let runtime = match Builder::new_multi_thread()
        .worker_threads(runtime_worker_threads())
        .max_blocking_threads(max_blocking_threads())
        .thread_name("duckice-worker")
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(error) => {
            let _ = startup_tx.send(Err(error));
            return;
        }
    };

    if startup_tx.send(Ok(runtime.handle().clone())).is_err() {
        runtime.shutdown_background();
        tracker.mark_shutdown();
        return;
    }

    let _completion = ShutdownCompletion(Arc::clone(&tracker));
    let received = shutdown_rx.recv();
    if received.is_ok() {
        tracker.wait_until_idle();
        // wait_until_idle already guarantees every tracked task finished, so
        // the remaining queued work is only bookkeeping: a short bound avoids
        // parking destroy() for the full 35 s budget on a stray parked task.
        runtime.shutdown_timeout(RUNTIME_JOIN_TIMEOUT);
    } else {
        // The sender is owned by RuntimeState and normally sends explicitly.
        // This fallback is still safe because this is not a Tokio worker.
        runtime.shutdown_background();
    }
}

struct ShutdownCompletion(Arc<ActivityTracker>);

impl Drop for ShutdownCompletion {
    fn drop(&mut self) {
        self.0.mark_shutdown();
    }
}

struct RuntimeState {
    tracker: Arc<ActivityTracker>,
    runtime_handle: Handle,
    decode_semaphore: Arc<Semaphore>,
    streaming_decode_semaphore: Arc<Semaphore>,
    close_tx: watch::Sender<bool>,
    shutdown_tx: Mutex<Option<Sender<()>>>,
}

impl RuntimeState {
    fn close(&self) {
        self.tracker.close();
        self.close_tx.send_replace(true);
    }

    fn request_shutdown(&self) {
        self.close();
        if let Some(shutdown_tx) = lock(&self.shutdown_tx).take() {
            if shutdown_tx.send(()).is_err() {
                // The owner has already exited, so no Tokio Runtime remains to
                // be destroyed. Wake any callers waiting for shutdown.
                self.tracker.mark_shutdown();
            }
        }
    }

    fn check_open(&self) -> Result<(), RuntimeError> {
        if self.tracker.is_closing() {
            Err(RuntimeError::Closing)
        } else {
            Ok(())
        }
    }
}

#[derive(Default)]
struct ActivityTracker {
    state: Mutex<ActivityState>,
    changed: Condvar,
}

#[derive(Default)]
struct ActivityState {
    closing: bool,
    active_executions: usize,
    active_tasks: usize,
    decode_permits: usize,
    shutdown_complete: bool,
}

impl ActivityTracker {
    fn start_execution(&self) -> Result<(), RuntimeError> {
        let mut state = lock(&self.state);
        if state.closing {
            return Err(RuntimeError::Closing);
        }
        state.active_executions += 1;
        Ok(())
    }

    fn start_task(self: &Arc<Self>) -> Result<TaskGuard, RuntimeError> {
        let mut state = lock(&self.state);
        if state.closing {
            return Err(RuntimeError::Closing);
        }
        state.active_tasks += 1;
        drop(state);
        Ok(TaskGuard {
            tracker: Arc::clone(self),
        })
    }

    fn start_decode_permit(&self) -> Result<(), RuntimeError> {
        let mut state = lock(&self.state);
        if state.closing {
            return Err(RuntimeError::Closing);
        }
        state.decode_permits += 1;
        Ok(())
    }

    fn release_execution(&self) {
        let mut state = lock(&self.state);
        debug_assert!(state.active_executions > 0);
        state.active_executions -= 1;
        self.changed.notify_all();
    }

    fn release_task(&self) {
        let mut state = lock(&self.state);
        debug_assert!(state.active_tasks > 0);
        state.active_tasks -= 1;
        self.changed.notify_all();
    }

    fn release_decode_permit(&self) {
        let mut state = lock(&self.state);
        debug_assert!(state.decode_permits > 0);
        state.decode_permits -= 1;
        self.changed.notify_all();
    }

    fn close(&self) {
        let mut state = lock(&self.state);
        state.closing = true;
        self.changed.notify_all();
    }

    fn is_closing(&self) -> bool {
        lock(&self.state).closing
    }

    fn counts(&self) -> (usize, usize, usize) {
        let state = lock(&self.state);
        (
            state.active_executions,
            state.active_tasks,
            state.decode_permits,
        )
    }

    fn is_idle(state: &ActivityState) -> bool {
        state.active_executions == 0 && state.active_tasks == 0 && state.decode_permits == 0
    }

    fn wait_until_idle(&self) {
        let mut state = lock(&self.state);
        while !Self::is_idle(&state) {
            state = wait(&self.changed, state);
        }
    }

    fn wait_until_shutdown(&self) {
        let mut state = lock(&self.state);
        while !state.shutdown_complete {
            state = wait(&self.changed, state);
        }
    }

    fn mark_shutdown(&self) {
        let mut state = lock(&self.state);
        state.shutdown_complete = true;
        self.changed.notify_all();
    }
}

struct TaskGuard {
    tracker: Arc<ActivityTracker>,
}

impl Drop for TaskGuard {
    fn drop(&mut self) {
        self.tracker.release_task();
    }
}

/// One scan's deadline and batch-buffer budget.
#[derive(Clone)]
pub struct Execution {
    inner: Arc<ExecutionInner>,
}

impl Execution {
    /// Absolute monotonic deadline shared by all tasks in this execution.
    pub fn deadline(&self) -> Instant {
        self.inner.deadline
    }

    /// Remaining time until the execution deadline.
    pub fn remaining(&self) -> Result<Duration, RuntimeError> {
        self.inner
            .deadline
            .checked_duration_since(Instant::now())
            .filter(|remaining| !remaining.is_zero())
            .ok_or(RuntimeError::DeadlineExceeded)
    }

    /// Check the deadline and database closing state before dispatching work.
    pub fn check_active(&self) -> Result<(), RuntimeError> {
        self.inner.state.check_open()?;
        self.remaining().map(|_| ())
    }

    /// Spawn a task that remains tracked after its execution handle is dropped.
    ///
    /// The task is cancelled when the execution deadline expires. Dropping the
    /// returned Tokio `JoinHandle` detaches the task; its activity and any
    /// permits it owns remain tracked until the task actually finishes.
    pub fn spawn_tracked<F, T>(
        &self,
        future: F,
    ) -> Result<TokioJoinHandle<Result<T, RuntimeError>>, RuntimeError>
    where
        F: Future<Output = T> + Send + 'static,
        T: Send + 'static,
    {
        self.spawn_tracked_with_completion(future, |_| {})
    }

    /// Notify the caller of completion, deadline or shutdown on the tracked
    /// task before its activity is released.
    pub fn spawn_tracked_with_completion<F, T, C>(
        &self,
        future: F,
        complete: C,
    ) -> Result<TokioJoinHandle<Result<T, RuntimeError>>, RuntimeError>
    where
        F: Future<Output = T> + Send + 'static,
        T: Send + 'static,
        C: FnOnce(&Result<T, RuntimeError>) + Send + 'static,
    {
        self.check_active()?;
        let task_guard = self.inner.state.tracker.start_task()?;
        let execution = Arc::clone(&self.inner);
        let deadline = tokio::time::Instant::from_std(self.inner.deadline);
        // Every tracked task observes the database close signal, so runtime
        // shutdown can reclaim tasks that would otherwise wait for the full
        // execution deadline (for example a producer blocked on a permit).
        let mut close_rx = self.inner.state.close_tx.subscribe();
        Ok(self.inner.state.runtime_handle.spawn(async move {
            let work = tokio::time::timeout_at(deadline, future);
            let result = if *close_rx.borrow() {
                Err(RuntimeError::Closing)
            } else {
                tokio::select! {
                    biased;
                    _ = close_rx.changed() => Err(RuntimeError::Closing),
                    result = work => result.map_err(|_| RuntimeError::DeadlineExceeded),
                }
            };
            complete(&result);
            drop(task_guard);
            drop(execution);
            result
        }))
    }

    /// Acquire one of the database-wide decode permits (GFS 4D path, cap 2).
    pub async fn acquire_decode_permit(&self) -> Result<DecodePermit, RuntimeError> {
        let execution = Arc::clone(&self.inner);
        let permit = acquire_owned_permit(
            Arc::clone(&execution.state),
            Arc::clone(&execution.state.decode_semaphore),
            execution.deadline,
        )
        .await?;
        execution.state.tracker.start_decode_permit()?;
        Ok(DecodePermit {
            permit: Some(permit),
            execution,
        })
    }

    /// Acquire one of the streaming decode permits (WN3 statistical Zstd path,
    /// capped to `available_parallelism().clamp(2, 8)` with >= 4 spare blocking threads).
    pub async fn acquire_streaming_decode_permit(&self) -> Result<DecodePermit, RuntimeError> {
        let execution = Arc::clone(&self.inner);
        let permit = acquire_owned_permit(
            Arc::clone(&execution.state),
            Arc::clone(&execution.state.streaming_decode_semaphore),
            execution.deadline,
        )
        .await?;
        execution.state.tracker.start_decode_permit()?;
        Ok(DecodePermit {
            permit: Some(permit),
            execution,
        })
    }

    /// Acquire one of this execution's two buffered-batch slots.
    pub async fn acquire_batch_slot(&self) -> Result<BatchPermit, RuntimeError> {
        let execution = Arc::clone(&self.inner);
        let permit = acquire_owned_permit(
            Arc::clone(&execution.state),
            Arc::clone(&execution.batch_semaphore),
            execution.deadline,
        )
        .await?;
        Ok(BatchPermit {
            _permit: permit,
            _execution: execution,
        })
    }
}

struct ExecutionInner {
    state: Arc<RuntimeState>,
    deadline: Instant,
    batch_semaphore: Arc<Semaphore>,
}

impl Drop for ExecutionInner {
    fn drop(&mut self) {
        self.state.tracker.release_execution();
    }
}

/// A database-wide decode slot. The slot and execution remain owned until drop.
#[must_use = "holding the permit reserves one decode slot"]
pub struct DecodePermit {
    permit: Option<OwnedSemaphorePermit>,
    execution: Arc<ExecutionInner>,
}

impl Drop for DecodePermit {
    fn drop(&mut self) {
        // Release the semaphore before decrementing tracker activity, so a
        // successful drain guarantees the actual permit has also been freed.
        drop(self.permit.take());
        self.execution.state.tracker.release_decode_permit();
    }
}

/// One of an execution's two buffered-batch slots.
#[must_use = "holding the permit reserves one buffered-batch slot"]
pub struct BatchPermit {
    _permit: OwnedSemaphorePermit,
    _execution: Arc<ExecutionInner>,
}

async fn acquire_owned_permit(
    state: Arc<RuntimeState>,
    semaphore: Arc<Semaphore>,
    deadline: Instant,
) -> Result<OwnedSemaphorePermit, RuntimeError> {
    state.check_open()?;
    if deadline <= Instant::now() {
        return Err(RuntimeError::DeadlineExceeded);
    }

    let mut close_rx = state.close_tx.subscribe();
    if *close_rx.borrow() {
        return Err(RuntimeError::Closing);
    }

    let acquire = semaphore.acquire_owned();
    let deadline = tokio::time::Instant::from_std(deadline);
    let permit = tokio::select! {
        biased;
        changed = close_rx.changed() => {
            let _ = changed;
            return Err(RuntimeError::Closing);
        }
        result = tokio::time::timeout_at(deadline, acquire) => {
            match result {
                Ok(Ok(permit)) => permit,
                Ok(Err(_)) => return Err(RuntimeError::Closing),
                Err(_) => return Err(RuntimeError::DeadlineExceeded),
            }
        }
    };

    // A close may race with semaphore acquisition. This locked recheck orders
    // admission against close; a permit acquired after close has been rejected.
    if state.tracker.is_closing() {
        drop(permit);
        return Err(RuntimeError::Closing);
    }
    Ok(permit)
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

fn wait<'a, T>(condition: &Condvar, guard: MutexGuard<'a, T>) -> MutexGuard<'a, T> {
    condition
        .wait(guard)
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_runtime() -> tokio::runtime::Runtime {
        Builder::new_current_thread()
            .enable_time()
            .build()
            .expect("test Tokio runtime")
    }

    async fn receive_signal<T>(
        receiver: tokio::sync::oneshot::Receiver<T>,
        message: &'static str,
    ) -> T {
        tokio::time::timeout(Duration::from_secs(2), receiver)
            .await
            .unwrap_or_else(|_| panic!("{message}: timed out"))
            .unwrap_or_else(|_| panic!("{message}: sender dropped"))
    }

    #[test]
    fn tracked_task_exits_at_the_execution_deadline_and_releases_activity() {
        let database = DatabaseRuntime::new().expect("database runtime");
        database
            .state
            .tracker
            .start_execution()
            .expect("start execution");
        let execution = Execution {
            inner: Arc::new(ExecutionInner {
                state: Arc::clone(&database.state),
                deadline: Instant::now() + Duration::from_millis(30),
                batch_semaphore: Arc::new(Semaphore::new(MAX_BUFFERED_BATCHES)),
            }),
        };
        let task = execution
            .spawn_tracked(std::future::pending::<()>())
            .expect("spawn pending task");
        let test_runtime = test_runtime();
        assert_eq!(
            test_runtime.block_on(task).expect("task join"),
            Err(RuntimeError::DeadlineExceeded)
        );
        drop(execution);
        assert_eq!(database.activity_counts(), (0, 0, 0));
        database.shutdown().expect("shutdown");
    }

    #[test]
    fn blocking_pool_does_not_starve_when_streaming_decodes_are_saturated() {
        let database = DatabaseRuntime::new().expect("database runtime");
        let exec = database.begin_execution().expect("execution");
        let cap = max_streaming_decode_tasks();
        assert!((2..=8).contains(&cap));
        assert!(max_blocking_threads() >= cap + 4);
        let test_runtime = test_runtime();
        let (started_tx, started_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = tokio::sync::watch::channel(false);

        let mut workers = Vec::with_capacity(cap);
        for _ in 0..cap {
            let e = exec.clone();
            let started = started_tx.clone();
            let rel = release_rx.clone();
            workers.push(
                exec.spawn_tracked(async move {
                    let permit = e.acquire_streaming_decode_permit().await.unwrap();
                    let _ = tokio::task::spawn_blocking(move || {
                        let _permit = permit;
                        started.send(()).unwrap();
                        while !*rel.borrow() {
                            std::thread::sleep(Duration::from_millis(2));
                            let _ = rel.has_changed();
                        }
                    })
                    .await;
                })
                .unwrap(),
            );
        }
        drop(started_tx);
        for _ in 0..cap {
            started_rx
                .recv_timeout(Duration::from_secs(2))
                .expect("streaming decode worker entered spawn_blocking");
        }

        // An unrelated DNS/manifest spawn_blocking call must finish promptly
        // even while every streaming decode permit/worker is saturated.
        let probe = test_runtime.block_on(async {
            let task = exec
                .spawn_tracked(async {
                    tokio::task::spawn_blocking(|| 42u32).await.unwrap()
                })
                .unwrap();
            tokio::time::timeout(Duration::from_millis(500), task)
                .await
                .expect("blocking pool starved behind streaming decode workers")
                .expect("join")
                .expect("deadline")
        });
        assert_eq!(probe, 42);

        release_tx.send(true).unwrap();
        test_runtime.block_on(async {
            for w in workers {
                w.await.unwrap().unwrap();
            }
        });
        drop(exec);
        assert_eq!(database.activity_counts(), (0, 0, 0));
        database.shutdown().expect("shutdown");
    }

    #[test]
    fn decode_permits_are_shared_and_batch_slots_are_per_execution() {
        assert_eq!(MAX_DECODE_TASKS, 2);
        assert_eq!(MAX_BUFFERED_BATCHES, 2);
        assert_eq!(EXECUTION_DEADLINE, Duration::from_secs(300));

        let database = DatabaseRuntime::new().expect("database runtime");
        let test_runtime = test_runtime();
        let first = database.begin_execution().expect("first execution");
        let second = database.begin_execution().expect("second execution");
        let third = database.begin_execution().expect("third execution");

        let first_task_execution = first.clone();
        let (first_acquired_tx, first_acquired_rx) = tokio::sync::oneshot::channel();
        let (first_release_tx, first_release_rx) = tokio::sync::oneshot::channel();
        let first_task = first
            .spawn_tracked(async move {
                let _permit = first_task_execution
                    .acquire_decode_permit()
                    .await
                    .expect("first decode permit");
                first_acquired_tx.send(()).expect("first acquire signal");
                let _ = first_release_rx.await;
            })
            .expect("first task");

        let second_task_execution = second.clone();
        let (second_acquired_tx, second_acquired_rx) = tokio::sync::oneshot::channel();
        let (second_release_tx, second_release_rx) = tokio::sync::oneshot::channel();
        let second_task = second
            .spawn_tracked(async move {
                let _permit = second_task_execution
                    .acquire_decode_permit()
                    .await
                    .expect("second decode permit");
                second_acquired_tx.send(()).expect("second acquire signal");
                let _ = second_release_rx.await;
            })
            .expect("second task");

        test_runtime.block_on(async {
            receive_signal(first_acquired_rx, "first permit acquired").await;
            receive_signal(second_acquired_rx, "second permit acquired").await;
        });

        let third_task_execution = third.clone();
        let (third_waiting_tx, third_waiting_rx) = tokio::sync::oneshot::channel();
        let (third_acquired_tx, mut third_acquired_rx) = tokio::sync::oneshot::channel();
        let (third_release_tx, third_release_rx) = tokio::sync::oneshot::channel();
        let third_task = third
            .spawn_tracked(async move {
                third_waiting_tx.send(()).expect("third waiting signal");
                let _permit = third_task_execution
                    .acquire_decode_permit()
                    .await
                    .expect("third decode permit");
                third_acquired_tx.send(()).expect("third acquire signal");
                let _ = third_release_rx.await;
            })
            .expect("third task");

        test_runtime.block_on(async {
            receive_signal(third_waiting_rx, "third task waiting").await;
            assert!(
                tokio::time::timeout(Duration::from_millis(50), &mut third_acquired_rx)
                    .await
                    .is_err()
            );
        });
        first_release_tx.send(()).expect("release first permit");
        test_runtime.block_on(async {
            tokio::time::timeout(Duration::from_secs(1), &mut third_acquired_rx)
                .await
                .expect("third permit should become available")
                .expect("third acquire signal");
        });
        second_release_tx.send(()).expect("release second permit");
        third_release_tx.send(()).expect("release third permit");
        test_runtime.block_on(async {
            first_task
                .await
                .expect("first task join")
                .expect("first task result");
            second_task
                .await
                .expect("second task join")
                .expect("second task result");
            third_task
                .await
                .expect("third task join")
                .expect("third task result");
        });

        let batches = database.begin_execution().expect("batch execution");
        let batch_first = batches.clone();
        let (batch_first_tx, batch_first_rx) = tokio::sync::oneshot::channel();
        let (batch_first_release_tx, batch_first_release_rx) = tokio::sync::oneshot::channel();
        let batch_first_task = batches
            .spawn_tracked(async move {
                let _slot = batch_first
                    .acquire_batch_slot()
                    .await
                    .expect("first batch slot");
                batch_first_tx.send(()).expect("first batch signal");
                let _ = batch_first_release_rx.await;
            })
            .expect("first batch task");
        let batch_second = batches.clone();
        let (batch_second_tx, batch_second_rx) = tokio::sync::oneshot::channel();
        let (batch_second_release_tx, batch_second_release_rx) = tokio::sync::oneshot::channel();
        let batch_second_task = batches
            .spawn_tracked(async move {
                let _slot = batch_second
                    .acquire_batch_slot()
                    .await
                    .expect("second batch slot");
                batch_second_tx.send(()).expect("second batch signal");
                let _ = batch_second_release_rx.await;
            })
            .expect("second batch task");
        test_runtime.block_on(async {
            receive_signal(batch_first_rx, "first batch slot acquired").await;
            receive_signal(batch_second_rx, "second batch slot acquired").await;
        });

        let batch_third = batches.clone();
        let (batch_third_waiting_tx, batch_third_waiting_rx) = tokio::sync::oneshot::channel();
        let (batch_third_tx, mut batch_third_rx) = tokio::sync::oneshot::channel();
        let (batch_third_release_tx, batch_third_release_rx) = tokio::sync::oneshot::channel();
        let batch_third_task = batches
            .spawn_tracked(async move {
                batch_third_waiting_tx
                    .send(())
                    .expect("third batch waiting signal");
                let _slot = batch_third
                    .acquire_batch_slot()
                    .await
                    .expect("third batch slot");
                batch_third_tx.send(()).expect("third batch signal");
                let _ = batch_third_release_rx.await;
            })
            .expect("third batch task");

        test_runtime.block_on(async {
            receive_signal(batch_third_waiting_rx, "third batch task waiting").await;
            assert!(
                tokio::time::timeout(Duration::from_millis(50), &mut batch_third_rx)
                    .await
                    .is_err()
            );
        });
        // Batch limits belong to each execution, so another execution may
        // reserve a slot while this one already has both slots occupied.
        let independent = database.begin_execution().expect("independent execution");
        let independent_slot = test_runtime.block_on(independent.acquire_batch_slot());
        assert!(independent_slot.is_ok());

        batch_first_release_tx
            .send(())
            .expect("release first batch slot");
        test_runtime.block_on(async {
            tokio::time::timeout(Duration::from_secs(1), &mut batch_third_rx)
                .await
                .expect("third batch slot should become available")
                .expect("third batch signal");
        });
        batch_second_release_tx
            .send(())
            .expect("release second batch slot");
        batch_third_release_tx
            .send(())
            .expect("release third batch slot");
        drop(independent_slot);
        test_runtime.block_on(async {
            batch_first_task
                .await
                .expect("first batch task join")
                .expect("first batch task result");
            batch_second_task
                .await
                .expect("second batch task join")
                .expect("second batch task result");
            batch_third_task
                .await
                .expect("third batch task join")
                .expect("third batch task result");
        });
        drop((first, second, third, batches, independent));
        database.shutdown().expect("database shutdown");
    }

    #[test]
    fn shutdown_waits_for_detached_tracked_tasks_and_released_permits() {
        let database = Arc::new(DatabaseRuntime::new().expect("database runtime"));
        let execution = database.begin_execution().expect("execution");
        let task_execution = execution.clone();
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (_release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();
        // The task ignores the close signal on purpose: it holds a decode permit
        // until released, which is exactly the "uninterruptible work" shutdown
        // has to wait for instead of abandoning it.
        let task = execution
            .spawn_tracked(async move {
                let _permit = task_execution
                    .acquire_decode_permit()
                    .await
                    .expect("decode permit");
                started_tx.send(()).expect("started signal");
                let _ = release_rx.await;
            })
            .expect("tracked task");
        drop(task);
        test_runtime().block_on(started_rx).expect("task started");
        drop(execution);

        let (shutdown_tx, shutdown_rx) = mpsc::channel();
        let shutdown_database = Arc::clone(&database);
        let shutdown_thread = thread::spawn(move || {
            let result = shutdown_database.shutdown();
            shutdown_tx.send(result).expect("shutdown result sent");
        });
        // The close signal is what interrupts the detached task; the permit is
        // dropped and the drain completes without any outside help.
        database.close();
        assert!(database.is_closing());
        assert_eq!(
            shutdown_rx
                .recv_timeout(Duration::from_secs(2))
                .expect("shutdown completed"),
            Ok(())
        );
        shutdown_thread.join().expect("shutdown caller thread");
    }

    #[test]
    fn repeated_shutdown_is_idempotent() {
        let database = DatabaseRuntime::new().expect("database runtime");
        database.shutdown().expect("first shutdown");
        database.shutdown().expect("repeated shutdown");
        assert!(matches!(
            database.begin_execution(),
            Err(RuntimeError::Closing)
        ));
    }

    #[test]
    fn closing_rejects_new_executions_tasks_and_permit_waiters() {
        let database = DatabaseRuntime::new().expect("database runtime");
        let execution = database.begin_execution().expect("execution");
        database.close();

        assert!(matches!(
            database.begin_execution(),
            Err(RuntimeError::Closing)
        ));
        assert!(matches!(
            execution.spawn_tracked(async {}),
            Err(RuntimeError::Closing)
        ));
        assert!(matches!(
            test_runtime().block_on(execution.acquire_decode_permit()),
            Err(RuntimeError::Closing)
        ));

        drop(execution);
        database.shutdown().expect("shutdown after close");
    }

    #[test]
    fn shutdown_from_a_tokio_context_does_not_block_or_drop_the_runtime() {
        let database = Arc::new(DatabaseRuntime::new().expect("database runtime"));
        let execution = database.begin_execution().expect("execution");
        let task_database = Arc::clone(&database);
        let task = execution
            .spawn_tracked(async move { task_database.shutdown() })
            .expect("tracked worker task");
        assert_eq!(
            test_runtime().block_on(task).expect("worker task join"),
            Ok(Err(RuntimeError::BlockingInRuntime))
        );
        drop(execution);
        // The worker initiated shutdown. This non-runtime call joins the owner
        // and confirms that draining completed.
        database
            .shutdown()
            .expect("finish worker-initiated shutdown");
    }
}
