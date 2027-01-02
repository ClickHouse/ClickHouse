use arrow_array::ffi::FFI_ArrowArray;
use arrow_array::{Array, StructArray};
use arrow_schema::ffi::FFI_ArrowSchema;
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use futures::FutureExt;
use futures::Stream;
use futures::StreamExt;
use lance::dataset::builder::DatasetBuilder;
use lance::dataset::ReadParams;
use lance::io::{ObjectStoreParams, RecordBatchStream};
use lance::table::format::{Manifest, MAGIC as LANCE_MAGIC};
use lance::Dataset;
use object_store::aws::{AmazonS3Builder, AmazonS3ConfigKey};
use object_store::client::{HttpClient, HttpConnector};
use object_store::prefix::PrefixStore;
use object_store::{ClientOptions, DynObjectStore, RetryConfig};
use sha2::{Digest, Sha256};
use std::any::Any;
use std::collections::HashMap;
use std::error::Error as StdError;
use std::ffi::{CStr, CString};
use std::future::Future;
use std::os::raw::c_char;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::pin::Pin;
use std::ptr;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};
use tokio::runtime::{Builder as RuntimeBuilder, Runtime};
use tokio::sync::{mpsc, Notify, OwnedSemaphorePermit, Semaphore};
use tokio::task::JoinHandle;
use url::Url;

#[cfg(not(panic = "unwind"))]
compile_error!(
    "The Lance C ABI requires panic=unwind so every panic is contained by its FFI guard"
);

/// Process-wide multi-thread Tokio runtime shared by all Lance FFI calls.
static LANCE_RUNTIME: OnceLock<Runtime> = OnceLock::new();
/// Serializes the first initialization of `LANCE_RUNTIME`, so the configuration of the call that
/// builds the runtime is the one it is built with.
static LANCE_RUNTIME_INIT_LOCK: Mutex<()> = Mutex::new(());
static LANCE_RUNTIME_INITIALIZED: AtomicU64 = AtomicU64::new(0);
static LANCE_OPEN_DATASET_CALLS: AtomicU64 = AtomicU64::new(0);
static LANCE_PLAN_SCAN_CALLS: AtomicU64 = AtomicU64::new(0);
static LANCE_NEXT_BATCH_CALLS: AtomicU64 = AtomicU64::new(0);

fn default_worker_threads() -> usize {
    // Bound the pool so concurrent ClickHouse queries cannot spawn N * cores threads.
    let cpus = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(4);
    std::cmp::max(2, std::cmp::min(cpus, 8))
}

fn resolve_worker_threads(configured: u32) -> usize {
    if configured == 0 {
        default_worker_threads()
    } else {
        configured as usize
    }
}

fn build_lance_runtime(worker_threads: usize) -> Result<Runtime, String> {
    RuntimeBuilder::new_multi_thread()
        .worker_threads(worker_threads)
        .enable_all()
        .thread_name("lance-tokio")
        .build()
        .map_err(|err| format!("Cannot create Lance runtime: {}", err))
}

fn ensure_lance_runtime() -> Result<&'static Runtime, FfiError> {
    ensure_lance_runtime_with(0)
}

/// Returns the runtime, building it with `configured` worker threads (0 means the automatic
/// bounded default) if it does not exist yet. The first successful call wins.
fn ensure_lance_runtime_with(configured: u32) -> Result<&'static Runtime, FfiError> {
    if let Some(runtime) = LANCE_RUNTIME.get() {
        return Ok(runtime);
    }

    let _guard = LANCE_RUNTIME_INIT_LOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if let Some(runtime) = LANCE_RUNTIME.get() {
        return Ok(runtime);
    }

    let runtime = build_lance_runtime(resolve_worker_threads(configured))
        .map_err(|message| FfiError::internal(ChLanceErrorOrigin::Unknown, message))?;
    if LANCE_RUNTIME.set(runtime).is_err() {
        unreachable!("Lance runtime is only initialized under LANCE_RUNTIME_INIT_LOCK");
    }
    LANCE_RUNTIME_INITIALIZED.fetch_add(1, Ordering::Relaxed);
    Ok(LANCE_RUNTIME
        .get()
        .expect("Lance runtime must be initialized after successful set"))
}

fn block_on_lance<F>(future: F) -> Result<F::Output, FfiError>
where
    F: Future,
{
    let runtime = ensure_lance_runtime()?;
    Ok(runtime.block_on(future))
}

#[repr(u32)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ChLanceErrorKind {
    None = 0,
    InvalidArgument = 1,
    NotFound = 2,
    PermissionDenied = 3,
    Unauthenticated = 4,
    CorruptData = 5,
    Unsupported = 6,
    VersionNotFound = 7,
    Storage = 8,
    Internal = 9,
    Cancelled = 10,
    SnapshotMismatch = 11,
    MemoryLimit = 12,
}

#[repr(u32)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ChLanceErrorOrigin {
    Unknown = 0,
    Local = 1,
    S3 = 2,
}

#[repr(C)]
pub struct ch_lance_error {
    kind: u32,
    origin: u32,
    message: *mut c_char,
}

#[repr(C)]
pub struct ch_lance_dataset_options {
    uri: *const c_char,
    use_s3: bool,
    s3_region: *const c_char,
    s3_endpoint: *const c_char,
    s3_access_key_id: *const c_char,
    s3_secret_access_key: *const c_char,
    s3_session_token: *const c_char,
    s3_role_arn: *const c_char,
    s3_role_session_name: *const c_char,
    s3_use_environment_credentials: bool,
    s3_no_sign_request: bool,
    s3_allow_http: bool,
    s3_virtual_hosted_style_request: bool,
    s3_request_timeout_ms: u64,
    s3_connect_timeout_ms: u64,
    /// The CA certificates (PEM) that verify an HTTPS endpoint instead of the built-in ones; null or empty: the built-in ones.
    s3_ca_certificates_pem: *const c_char,
    cancel: *mut ch_lance_cancel_handle,
}

const SNAPSHOT_DIGEST_SIZE: usize = 32;

#[repr(C)]
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct ch_lance_snapshot_info {
    version: u64,
    manifest_id: [u8; SNAPSHOT_DIGEST_SIZE],
    manifest_size: u64,
    manifest_sha256: [u8; SNAPSHOT_DIGEST_SIZE],
    has_etag: bool,
    etag_sha256: [u8; SNAPSHOT_DIGEST_SIZE],
}

#[repr(C)]
pub struct ch_lance_string_list {
    values: *const *const c_char,
    size: usize,
}

#[repr(C)]
pub struct ch_lance_scan_options {
    snapshot: ch_lance_snapshot_info,
    projection: ch_lance_string_list,
    predicate: *const c_char,
    need_only_count: bool,
    max_block_size: u64,
    /// Soft upper bound on rows; 0 means unlimited.
    limit: u64,
    cancel: *mut ch_lance_cancel_handle,
    /// false (zero-init): ordered scan. true: unordered (enables fragment_readahead).
    scan_unordered: bool,
    /// 0 = SDK default; >0 → Scanner::fragment_readahead.
    fragment_readahead: u32,
    /// 0 = SDK default; >0 → Scanner::batch_readahead.
    batch_readahead: u32,
    /// 0 = SDK default; >0 → Scanner::io_buffer_size.
    io_buffer_size: u64,
    /// null or size==0 → all fragments; else restrict with Scanner::with_fragments.
    fragment_ids: *const u64,
    fragment_ids_size: usize,
    /// 0 = bounded automatic default.
    queue_capacity: u64,
    /// 0 = bounded automatic default.
    queue_bytes: u64,
}

#[repr(C)]
pub struct ch_lance_fragment_info {
    id: u64,
    /// u64::MAX if unknown.
    num_rows: u64,
    /// 0 if unknown.
    size_bytes: u64,
}

#[repr(C)]
pub struct ch_lance_runtime_config {
    worker_threads: u32,
}

#[repr(C)]
pub struct ch_lance_runtime_stats {
    open_dataset_calls: u64,
    plan_scan_calls: u64,
    next_batch_calls: u64,
    runtime_initialized: u64,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, Default)]
pub struct ch_lance_scan_stats {
    producer_tasks: u64,
    schema_exports: u64,
    queue_push_batches: u64,
    queue_pop_batches: u64,
    queue_push_wait_microseconds: u64,
    consumer_pop_wait_microseconds: u64,
    queue_peak_batches: u64,
    queue_peak_bytes: u64,
    queued_batches: u64,
    queued_bytes: u64,
    in_flight_batches: u64,
    in_flight_bytes: u64,
    producer_eof: u64,
    producer_error: u64,
    producer_cancel: u64,
}

#[repr(C)]
pub struct ch_lance_dataset {
    dataset: Dataset,
    origin: ChLanceErrorOrigin,
}

/// Cooperative cancel signal. Thread-safe: cancel may be requested from any thread
/// while open/plan/count/next_batch run on a pipeline thread.
struct ScanCancel {
    cancelled: AtomicBool,
    notify: Notify,
}

impl ScanCancel {
    fn new() -> Self {
        Self {
            cancelled: AtomicBool::new(false),
            notify: Notify::new(),
        }
    }

    fn cancel(&self) {
        // Release store so a subsequent Acquire load observes the flag.
        self.cancelled.store(true, Ordering::Release);
        self.notify.notify_waiters();
    }

    fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Acquire)
    }
}

/// Opaque query-scoped cancel token shared across open/plan/count/scan.
#[allow(non_camel_case_types)]
pub struct ch_lance_cancel_handle {
    inner: Arc<ScanCancel>,
}

/// Resolve an optional FFI cancel handle into an Arc. Null creates a private token
/// (scan-only cancel via ch_lance_cancel_scan still works).
unsafe fn cancel_arc_from_ptr(ptr: *mut ch_lance_cancel_handle) -> Arc<ScanCancel> {
    if ptr.is_null() {
        Arc::new(ScanCancel::new())
    } else {
        (*ptr).inner.clone()
    }
}

unsafe fn optional_cancel_from_ptr(ptr: *mut ch_lance_cancel_handle) -> Option<Arc<ScanCancel>> {
    if ptr.is_null() {
        None
    } else {
        Some((*ptr).inner.clone())
    }
}

type LanceBatchStream = Pin<Box<dyn Stream<Item = lance::Result<arrow_array::RecordBatch>> + Send>>;

const DEFAULT_QUEUE_CAPACITY: usize = 2;
const DEFAULT_QUEUE_BYTES: u64 = 64 * 1024 * 1024;

#[repr(u32)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ScanState {
    Running = 0,
    Ended = 1,
    Failed = 2,
    Cancelled = 3,
    Closed = 4,
}

struct BatchEnvelope {
    batch: arrow_array::RecordBatch,
    bytes: u64,
    batch_permit: OwnedSemaphorePermit,
}

enum ScanMessage {
    Batch(BatchEnvelope),
    Error(FfiError),
    End,
}

#[derive(Default)]
struct ScanRuntimeStats {
    producer_tasks: AtomicU64,
    schema_exports: AtomicU64,
    queue_push_batches: AtomicU64,
    queue_pop_batches: AtomicU64,
    queue_push_wait_microseconds: AtomicU64,
    consumer_pop_wait_microseconds: AtomicU64,
    queue_peak_batches: AtomicU64,
    queue_peak_bytes: AtomicU64,
    queued_batches: AtomicU64,
    queued_bytes: AtomicU64,
    in_flight_batches: AtomicU64,
    in_flight_bytes: AtomicU64,
    producer_eof: AtomicU64,
    producer_error: AtomicU64,
    producer_cancel: AtomicU64,
}

impl ScanRuntimeStats {
    fn snapshot(&self) -> ch_lance_scan_stats {
        ch_lance_scan_stats {
            producer_tasks: self.producer_tasks.load(Ordering::Relaxed),
            schema_exports: self.schema_exports.load(Ordering::Relaxed),
            queue_push_batches: self.queue_push_batches.load(Ordering::Relaxed),
            queue_pop_batches: self.queue_pop_batches.load(Ordering::Relaxed),
            queue_push_wait_microseconds: self.queue_push_wait_microseconds.load(Ordering::Relaxed),
            consumer_pop_wait_microseconds: self
                .consumer_pop_wait_microseconds
                .load(Ordering::Relaxed),
            queue_peak_batches: self.queue_peak_batches.load(Ordering::Relaxed),
            queue_peak_bytes: self.queue_peak_bytes.load(Ordering::Relaxed),
            queued_batches: self.queued_batches.load(Ordering::Relaxed),
            queued_bytes: self.queued_bytes.load(Ordering::Relaxed),
            in_flight_batches: self.in_flight_batches.load(Ordering::Relaxed),
            in_flight_bytes: self.in_flight_bytes.load(Ordering::Relaxed),
            producer_eof: self.producer_eof.load(Ordering::Relaxed),
            producer_error: self.producer_error.load(Ordering::Relaxed),
            producer_cancel: self.producer_cancel.load(Ordering::Relaxed),
        }
    }
}

fn update_peak(peak: &AtomicU64, value: u64) {
    let mut current = peak.load(Ordering::Relaxed);
    while value > current {
        match peak.compare_exchange_weak(current, value, Ordering::Relaxed, Ordering::Relaxed) {
            Ok(_) => break,
            Err(observed) => current = observed,
        }
    }
}

struct QueueByteBudget {
    limit: u64,
    queued: Mutex<u64>,
    available: Notify,
}

impl QueueByteBudget {
    fn new(limit: u64) -> Self {
        Self {
            limit,
            queued: Mutex::new(0),
            available: Notify::new(),
        }
    }

    async fn reserve(&self, bytes: u64, cancel: &ScanCancel) -> FfiResult<()> {
        if bytes > self.limit {
            return Err(FfiError::new(
                ChLanceErrorKind::MemoryLimit,
                ChLanceErrorOrigin::Unknown,
                format!(
                    "Lance record batch estimated size {} exceeds queue byte limit {}",
                    bytes, self.limit
                ),
            ));
        }

        loop {
            if cancel.is_cancelled() {
                return Err(FfiError::cancelled());
            }

            let notified = self.available.notified();
            tokio::pin!(notified);
            {
                let mut queued = self
                    .queued
                    .lock()
                    .unwrap_or_else(|error| error.into_inner());
                if *queued <= self.limit - bytes {
                    *queued += bytes;
                    return Ok(());
                }
            }

            let cancelled = cancel.notify.notified();
            tokio::pin!(cancelled);
            if cancel.is_cancelled() {
                return Err(FfiError::cancelled());
            }
            tokio::select! {
                biased;
                _ = &mut cancelled => {}
                _ = &mut notified => {}
            }
        }
    }

    fn release(&self, bytes: u64) {
        let mut queued = self
            .queued
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        *queued = queued.saturating_sub(bytes);
        drop(queued);
        self.available.notify_waiters();
    }
}

fn duration_microseconds(duration: Duration) -> u64 {
    u64::try_from(duration.as_micros()).unwrap_or(u64::MAX)
}

async fn send_message(
    sender: &mpsc::Sender<ScanMessage>,
    message: ScanMessage,
    cancel: &ScanCancel,
) -> FfiResult<()> {
    if cancel.is_cancelled() {
        return Err(FfiError::cancelled());
    }
    let cancelled = cancel.notify.notified();
    tokio::pin!(cancelled);
    if cancel.is_cancelled() {
        return Err(FfiError::cancelled());
    }
    let send = sender.send(message);
    tokio::pin!(send);
    tokio::select! {
        biased;
        _ = &mut cancelled => Err(FfiError::cancelled()),
        result = &mut send => result.map_err(|_| {
            FfiError::cancelled()
        }),
    }
}

async fn receive_message(
    receiver: &mut mpsc::Receiver<ScanMessage>,
    cancel: &ScanCancel,
) -> FfiResult<Option<ScanMessage>> {
    if cancel.is_cancelled() {
        return Err(FfiError::cancelled());
    }
    let cancelled = cancel.notify.notified();
    tokio::pin!(cancelled);
    if cancel.is_cancelled() {
        return Err(FfiError::cancelled());
    }
    tokio::select! {
        biased;
        _ = &mut cancelled => Err(FfiError::cancelled()),
        message = receiver.recv() => Ok(message),
    }
}

async fn run_scan_producer(
    mut stream: LanceBatchStream,
    schema: Arc<Schema>,
    sender: mpsc::Sender<ScanMessage>,
    batch_budget: Arc<Semaphore>,
    byte_budget: Arc<QueueByteBudget>,
    cancel: Arc<ScanCancel>,
    stats: Arc<ScanRuntimeStats>,
    state: Arc<AtomicU32>,
    origin: ChLanceErrorOrigin,
) {
    stats.producer_tasks.fetch_add(1, Ordering::Relaxed);
    loop {
        // The SDK unwraps the results of its own tasks on the scan path, so polling the stream can panic.
        // The panic must fail the scan: otherwise the channel closes as if the stream ended.
        let polled = AssertUnwindSafe(next_batch_or_cancel(&mut stream, cancel.as_ref()))
            .catch_unwind()
            .await;
        let polled = match polled {
            Ok(polled) => polled,
            Err(payload) => {
                stats.producer_error.fetch_add(1, Ordering::Relaxed);
                state.store(ScanState::Failed as u32, Ordering::Release);
                let error = FfiError::internal(
                    origin,
                    format!(
                        "Lance scan stream panicked: {}",
                        panic_diagnostic(payload.as_ref())
                    ),
                );
                let _ = send_message(&sender, ScanMessage::Error(error), cancel.as_ref()).await;
                return;
            }
        };
        let next = match polled {
            Ok(next) => next,
            Err(error) => {
                if cancel.is_cancelled() {
                    stats.producer_cancel.fetch_add(1, Ordering::Relaxed);
                    state.store(ScanState::Cancelled as u32, Ordering::Release);
                } else {
                    stats.producer_error.fetch_add(1, Ordering::Relaxed);
                    state.store(ScanState::Failed as u32, Ordering::Release);
                    let _ = send_message(&sender, ScanMessage::Error(error), cancel.as_ref()).await;
                }
                return;
            }
        };

        let Some(next) = next else {
            stats.producer_eof.fetch_add(1, Ordering::Relaxed);
            state.store(ScanState::Ended as u32, Ordering::Release);
            let _ = send_message(&sender, ScanMessage::End, cancel.as_ref()).await;
            return;
        };

        let batch = match next {
            Ok(batch) => batch,
            Err(error) => {
                stats.producer_error.fetch_add(1, Ordering::Relaxed);
                state.store(ScanState::Failed as u32, Ordering::Release);
                let error = FfiError::from_lance(LanceOperation::NextBatch, origin, error);
                let _ = send_message(&sender, ScanMessage::Error(error), cancel.as_ref()).await;
                return;
            }
        };
        if batch.schema().as_ref() != schema.as_ref() {
            stats.producer_error.fetch_add(1, Ordering::Relaxed);
            state.store(ScanState::Failed as u32, Ordering::Release);
            let _ = send_message(
                &sender,
                ScanMessage::Error(FfiError::new(
                    ChLanceErrorKind::CorruptData,
                    origin,
                    "Lance record batch schema differs from the planned scan schema",
                )),
                cancel.as_ref(),
            )
            .await;
            return;
        }

        let bytes = u64::try_from(batch.get_array_memory_size()).unwrap_or(u64::MAX);
        let wait_started = Instant::now();
        if let Err(error) = byte_budget.reserve(bytes, cancel.as_ref()).await {
            if cancel.is_cancelled() {
                stats.producer_cancel.fetch_add(1, Ordering::Relaxed);
                state.store(ScanState::Cancelled as u32, Ordering::Release);
            } else {
                stats.producer_error.fetch_add(1, Ordering::Relaxed);
                state.store(ScanState::Failed as u32, Ordering::Release);
                let _ = send_message(
                    &sender,
                    ScanMessage::Error(error.with_origin(origin)),
                    cancel.as_ref(),
                )
                .await;
            }
            return;
        }
        stats.queue_push_wait_microseconds.fetch_add(
            duration_microseconds(wait_started.elapsed()),
            Ordering::Relaxed,
        );

        let send_started = Instant::now();
        let cancelled = cancel.notify.notified();
        tokio::pin!(cancelled);
        let acquire_batch = Arc::clone(&batch_budget).acquire_owned();
        tokio::pin!(acquire_batch);
        let batch_permit = if cancel.is_cancelled() {
            None
        } else {
            tokio::select! {
                biased;
                _ = &mut cancelled => None,
                result = &mut acquire_batch => result.ok(),
            }
        };
        let Some(batch_permit) = batch_permit else {
            byte_budget.release(bytes);
            stats.producer_cancel.fetch_add(1, Ordering::Relaxed);
            state.store(ScanState::Cancelled as u32, Ordering::Release);
            return;
        };

        let cancelled = cancel.notify.notified();
        tokio::pin!(cancelled);
        let reserve = sender.reserve();
        tokio::pin!(reserve);
        let permit = if cancel.is_cancelled() {
            None
        } else {
            tokio::select! {
                biased;
                _ = &mut cancelled => None,
                result = &mut reserve => result.ok(),
            }
        };
        stats.queue_push_wait_microseconds.fetch_add(
            duration_microseconds(send_started.elapsed()),
            Ordering::Relaxed,
        );
        let Some(permit) = permit else {
            byte_budget.release(bytes);
            drop(batch_permit);
            stats.producer_cancel.fetch_add(1, Ordering::Relaxed);
            state.store(ScanState::Cancelled as u32, Ordering::Release);
            return;
        };

        let envelope = BatchEnvelope {
            batch,
            bytes,
            batch_permit,
        };
        let queued_batches = stats.queued_batches.fetch_add(1, Ordering::Relaxed) + 1;
        let queued_bytes = stats.queued_bytes.fetch_add(bytes, Ordering::Relaxed) + bytes;
        stats.queue_push_batches.fetch_add(1, Ordering::Relaxed);
        update_peak(&stats.queue_peak_batches, queued_batches);
        update_peak(&stats.queue_peak_bytes, queued_bytes);
        permit.send(ScanMessage::Batch(envelope));
    }
}

/// Opaque to C; only ever manipulated via FFI entry points.
#[allow(non_camel_case_types)]
pub struct ch_lance_scan {
    receiver: Mutex<mpsc::Receiver<ScanMessage>>,
    producer: Mutex<Option<JoinHandle<()>>>,
    origin: ChLanceErrorOrigin,
    cancel: Arc<ScanCancel>,
    schema: Arc<Schema>,
    schema_exported: AtomicBool,
    /// The limits of the queue, in batches and in bytes. A batch keeps its share of both from the moment the
    /// producer queues it until the consumer releases it (`ch_lance_release_batch`), so the limits bound all
    /// the batches of the scan that are alive: the queued ones and the ones handed to a consumer.
    batch_budget: Arc<Semaphore>,
    byte_budget: Arc<QueueByteBudget>,
    stats: Arc<ScanRuntimeStats>,
    state: Arc<AtomicU32>,
}

impl ch_lance_scan {
    /// Returns the share of the queue limits of a batch that was handed to a consumer.
    fn release_in_flight_batch(&self, bytes: u64) {
        self.stats.in_flight_batches.fetch_sub(1, Ordering::Relaxed);
        self.stats
            .in_flight_bytes
            .fetch_sub(bytes, Ordering::Relaxed);
        self.byte_budget.release(bytes);
        self.batch_budget.add_permits(1);
    }
}

/// Race a one-shot future against cooperative cancellation.
async fn with_cancel<T, F>(cancel: Option<&ScanCancel>, fut: F) -> Result<T, FfiError>
where
    F: Future<Output = Result<T, FfiError>>,
{
    let Some(cancel) = cancel else {
        return fut.await;
    };

    if cancel.is_cancelled() {
        return Err(FfiError::cancelled());
    }

    tokio::pin!(fut);
    loop {
        let notified = cancel.notify.notified();
        tokio::pin!(notified);

        if cancel.is_cancelled() {
            return Err(FfiError::cancelled());
        }

        tokio::select! {
            biased;
            _ = &mut notified => {
                if cancel.is_cancelled() {
                    return Err(FfiError::cancelled());
                }
            }
            result = &mut fut => {
                return result;
            }
        }
    }
}

/// Wait for the next stream item or cooperative cancellation.
///
/// On cancel, returns `Err` with Cancelled without dropping the stream; the caller must
/// `take()` the stream while holding exclusive access to `ch_lance_scan`.
async fn next_batch_or_cancel(
    stream: &mut LanceBatchStream,
    cancel: &ScanCancel,
) -> Result<Option<lance::Result<arrow_array::RecordBatch>>, FfiError> {
    loop {
        if cancel.is_cancelled() {
            return Err(FfiError::cancelled());
        }

        // Subscribe before re-checking the flag so a cancel between the check and
        // select cannot be lost (standard Notify pattern).
        let notified = cancel.notify.notified();
        tokio::pin!(notified);

        if cancel.is_cancelled() {
            return Err(FfiError::cancelled());
        }

        tokio::select! {
            biased;
            _ = &mut notified => {
                if cancel.is_cancelled() {
                    return Err(FfiError::cancelled());
                }
                // Spurious wake: retry.
            }
            item = stream.next() => {
                return Ok(item);
            }
        }
    }
}

#[derive(Clone, Copy)]
enum LanceOperation {
    Open,
    CheckoutVersion,
    CountRows,
    PlanScan,
    NextBatch,
}

impl LanceOperation {
    fn description(self) -> &'static str {
        match self {
            Self::Open => "Cannot open Lance dataset",
            Self::CheckoutVersion => "Cannot check out Lance dataset version",
            Self::CountRows => "Cannot count Lance rows",
            Self::PlanScan => "Cannot plan Lance scan",
            Self::NextBatch => "Cannot read Lance record batch",
        }
    }
}

fn list_fragment_infos(dataset: &Dataset) -> Vec<ch_lance_fragment_info> {
    dataset
        .fragments()
        .iter()
        .map(|fragment| ch_lance_fragment_info {
            id: fragment.id,
            num_rows: fragment.num_rows().map(|n| n as u64).unwrap_or(u64::MAX),
            size_bytes: fragment
                .files
                .iter()
                .map(|file| file.file_size_bytes.get().map(|n| n.get()).unwrap_or(0))
                .sum(),
        })
        .collect()
}

#[derive(Debug)]
struct FfiError {
    kind: ChLanceErrorKind,
    origin: ChLanceErrorOrigin,
    message: String,
}

type FfiResult<T> = Result<T, FfiError>;

impl FfiError {
    fn new(kind: ChLanceErrorKind, origin: ChLanceErrorOrigin, message: impl Into<String>) -> Self {
        Self {
            kind,
            origin,
            message: redact_uri_user_info(message.into()),
        }
    }

    fn invalid_argument(message: impl Into<String>) -> Self {
        Self::new(
            ChLanceErrorKind::InvalidArgument,
            ChLanceErrorOrigin::Unknown,
            message,
        )
    }

    fn unsupported(message: impl Into<String>) -> Self {
        Self::new(
            ChLanceErrorKind::Unsupported,
            ChLanceErrorOrigin::Unknown,
            message,
        )
    }

    fn internal(origin: ChLanceErrorOrigin, message: impl Into<String>) -> Self {
        Self::new(ChLanceErrorKind::Internal, origin, message)
    }

    fn cancelled() -> Self {
        Self::new(
            ChLanceErrorKind::Cancelled,
            ChLanceErrorOrigin::Unknown,
            "Lance scan was cancelled",
        )
    }

    fn from_lance(
        operation: LanceOperation,
        origin: ChLanceErrorOrigin,
        error: lance::Error,
    ) -> Self {
        let kind = classify_lance_error(&error, operation);
        Self::new(
            kind,
            origin,
            format!("{}: {}", operation.description(), error),
        )
    }

    fn from_object_store(origin: ChLanceErrorOrigin, error: object_store::Error) -> Self {
        let kind = classify_object_store_error(&error, LanceOperation::Open);
        Self::new(kind, origin, error.to_string())
    }

    fn with_origin(mut self, origin: ChLanceErrorOrigin) -> Self {
        self.origin = origin;
        self
    }

    fn with_context(mut self, context: impl std::fmt::Display) -> Self {
        self.message = redact_uri_user_info(format!("{}: {}", context, self.message));
        self
    }
}

fn redact_uri_user_info(mut message: String) -> String {
    let mut search_from = 0;
    while let Some(relative_scheme_end) = message[search_from..].find("://") {
        let authority_start = search_from + relative_scheme_end + 3;
        let authority_end = message[authority_start..]
            .find(|character: char| {
                character == '/'
                    || character.is_whitespace()
                    || matches!(character, ')' | ']' | '>')
            })
            .map_or(message.len(), |offset| authority_start + offset);

        let Some(relative_at) = message[authority_start..authority_end].rfind('@') else {
            search_from = authority_end;
            continue;
        };
        let user_info_end = authority_start + relative_at;
        message.replace_range(authority_start..user_info_end, "<redacted>");
        search_from = authority_start + "<redacted>@".len();
    }
    message
}

fn classify_object_store_error(
    error: &object_store::Error,
    operation: LanceOperation,
) -> ChLanceErrorKind {
    match error {
        object_store::Error::NotFound { .. } => ChLanceErrorKind::NotFound,
        object_store::Error::InvalidPath { .. }
        | object_store::Error::UnknownConfigurationKey { .. } => ChLanceErrorKind::InvalidArgument,
        object_store::Error::PermissionDenied { .. } => ChLanceErrorKind::PermissionDenied,
        object_store::Error::Unauthenticated { .. } => ChLanceErrorKind::Unauthenticated,
        object_store::Error::NotSupported { .. } | object_store::Error::NotImplemented => {
            ChLanceErrorKind::Unsupported
        }
        object_store::Error::Generic { source, .. } => {
            classify_error_source(source.as_ref(), operation)
                .or_else(|| classify_http_status_error(source.as_ref()))
                .unwrap_or(ChLanceErrorKind::Storage)
        }
        _ => ChLanceErrorKind::Storage,
    }
}

/// `object_store` maps the HTTP status of a failed `GET` / `HEAD` request to a typed error, but
/// wraps a failed `LIST` request (the first request when a dataset has no version hint) into
/// `Error::Generic`. The status is only kept by its private `RetryError`, so recover it from the
/// `Server returned non-2xx status code: <status>` message of the error chain.
fn classify_http_status_error(source: &(dyn StdError + 'static)) -> Option<ChLanceErrorKind> {
    const STATUS_PREFIX: &str = "Server returned non-2xx status code: ";
    let mut current = Some(source);
    while let Some(error) = current {
        let message = error.to_string();
        if let Some(position) = message.find(STATUS_PREFIX) {
            let status = &message[position + STATUS_PREFIX.len()..];
            return match status.get(..3) {
                Some("401") => Some(ChLanceErrorKind::Unauthenticated),
                Some("403") => Some(ChLanceErrorKind::PermissionDenied),
                Some("404") => Some(ChLanceErrorKind::NotFound),
                _ => None,
            };
        }
        current = error.source();
    }
    None
}

fn classify_error_source(
    source: &(dyn StdError + 'static),
    operation: LanceOperation,
) -> Option<ChLanceErrorKind> {
    if let Some(error) = source.downcast_ref::<lance::Error>() {
        return Some(classify_lance_error(error, operation));
    }
    if let Some(error) = source.downcast_ref::<object_store::Error>() {
        return Some(classify_object_store_error(error, operation));
    }
    if source.downcast_ref::<url::ParseError>().is_some()
        || source.downcast_ref::<object_store::path::Error>().is_some()
    {
        return Some(ChLanceErrorKind::InvalidArgument);
    }
    if source.downcast_ref::<prost::DecodeError>().is_some()
        || source.downcast_ref::<prost::UnknownEnumValue>().is_some()
    {
        return Some(ChLanceErrorKind::CorruptData);
    }
    if source.downcast_ref::<tokio::task::JoinError>().is_some() {
        return Some(ChLanceErrorKind::Internal);
    }
    if let Some(inner) = source.source() {
        if let Some(kind) = classify_error_source(inner, operation) {
            return Some(kind);
        }
    }
    if let Some(error) = source.downcast_ref::<std::io::Error>() {
        return Some(match error.kind() {
            std::io::ErrorKind::NotFound => ChLanceErrorKind::NotFound,
            std::io::ErrorKind::PermissionDenied => ChLanceErrorKind::PermissionDenied,
            std::io::ErrorKind::InvalidInput => ChLanceErrorKind::InvalidArgument,
            std::io::ErrorKind::InvalidData => ChLanceErrorKind::CorruptData,
            std::io::ErrorKind::Unsupported => ChLanceErrorKind::Unsupported,
            _ => ChLanceErrorKind::Storage,
        });
    }
    None
}

fn classify_dataset_not_found(
    source: &(dyn StdError + 'static),
    operation: LanceOperation,
) -> ChLanceErrorKind {
    classify_error_source(source, operation).unwrap_or(ChLanceErrorKind::NotFound)
}

fn classify_lance_error(error: &lance::Error, operation: LanceOperation) -> ChLanceErrorKind {
    match error {
        lance::Error::InvalidInput { .. }
        | lance::Error::InvalidTableLocation { .. }
        | lance::Error::InvalidRef { .. }
        | lance::Error::DatasetAlreadyExists { .. } => ChLanceErrorKind::InvalidArgument,
        lance::Error::DatasetNotFound { source, .. } => {
            classify_dataset_not_found(source.as_ref(), operation)
        }
        lance::Error::NotFound { .. }
        | lance::Error::IndexNotFound { .. }
        | lance::Error::RefNotFound { .. } => ChLanceErrorKind::NotFound,
        lance::Error::CorruptFile { .. }
        | lance::Error::SchemaMismatch { .. }
        | lance::Error::Unprocessable { .. }
        | lance::Error::Arrow { .. }
        | lance::Error::Schema { .. } => ChLanceErrorKind::CorruptData,
        lance::Error::NotSupported { .. } => ChLanceErrorKind::Unsupported,
        lance::Error::VersionNotFound { .. } => ChLanceErrorKind::VersionNotFound,
        lance::Error::IO { source, .. } => {
            classify_error_source(source.as_ref(), operation).unwrap_or(ChLanceErrorKind::Storage)
        }
        lance::Error::Wrapped { error, .. } => {
            classify_error_source(error.as_ref(), operation).unwrap_or(ChLanceErrorKind::Internal)
        }
        lance::Error::Namespace { source, .. } | lance::Error::External { source } => {
            classify_error_source(source.as_ref(), operation).unwrap_or(ChLanceErrorKind::Internal)
        }
        _ => ChLanceErrorKind::Internal,
    }
}

fn set_error(error: *mut ch_lance_error, ffi_error: FfiError) {
    if error.is_null() {
        return;
    }

    clear_error(error);
    let message = CString::new(ffi_error.message)
        .unwrap_or_else(|_| CString::new("Lance error contains an interior null byte").unwrap());
    unsafe {
        (*error).kind = ffi_error.kind as u32;
        (*error).origin = ffi_error.origin as u32;
        (*error).message = message.into_raw();
    }
}

fn clear_error(error: *mut ch_lance_error) {
    if !error.is_null() {
        unsafe {
            if !(*error).message.is_null() {
                drop(CString::from_raw((*error).message));
            }
            (*error).kind = ChLanceErrorKind::None as u32;
            (*error).origin = ChLanceErrorOrigin::Unknown as u32;
            (*error).message = ptr::null_mut();
        }
    }
}

fn cstr_to_string(ptr: *const c_char) -> FfiResult<String> {
    if ptr.is_null() {
        return Ok(String::new());
    }

    unsafe { CStr::from_ptr(ptr) }
        .to_str()
        .map(|s| s.to_string())
        .map_err(|err| FfiError::invalid_argument(err.to_string()))
}

fn required_cstr_to_string(ptr: *const c_char, name: &str) -> FfiResult<String> {
    let value = cstr_to_string(ptr)?;
    if value.is_empty() {
        Err(FfiError::invalid_argument(format!(
            "Lance dataset option `{}` must not be empty",
            name
        )))
    } else {
        Ok(value)
    }
}

#[derive(Clone)]
struct DatasetOpenOptions {
    uri: String,
    storage_options: Option<HashMap<String, String>>,
    origin: ChLanceErrorOrigin,
}

struct OpenedDataset {
    dataset: Dataset,
    origin: ChLanceErrorOrigin,
}

unsafe fn apply_dataset_options(
    options: &ch_lance_dataset_options,
) -> FfiResult<DatasetOpenOptions> {
    let origin = if options.use_s3 {
        ChLanceErrorOrigin::S3
    } else {
        ChLanceErrorOrigin::Local
    };
    let uri = required_cstr_to_string(options.uri, "uri").map_err(|err| err.with_origin(origin))?;
    let storage_options = if options.use_s3 {
        let mut values = HashMap::new();

        let fields = [
            ("aws_region", options.s3_region),
            ("aws_endpoint", options.s3_endpoint),
            ("aws_access_key_id", options.s3_access_key_id),
            ("aws_secret_access_key", options.s3_secret_access_key),
            ("aws_session_token", options.s3_session_token),
            ("aws_role_arn", options.s3_role_arn),
            ("aws_role_session_name", options.s3_role_session_name),
        ];
        for (name, value_ptr) in fields {
            let value = cstr_to_string(value_ptr).map_err(|err| err.with_origin(origin))?;
            if !value.is_empty() {
                values.insert(name.to_string(), value);
            }
        }
        if options.s3_no_sign_request {
            values.insert("aws_skip_signature".to_string(), "true".to_string());
        }
        if options.s3_use_environment_credentials {
            values.insert(
                "aws_use_environment_credentials".to_string(),
                "true".to_string(),
            );
        }
        if options.s3_allow_http {
            values.insert("aws_allow_http".to_string(), "true".to_string());
        }
        values.insert(
            "aws_virtual_hosted_style_request".to_string(),
            if options.s3_virtual_hosted_style_request {
                "true"
            } else {
                "false"
            }
            .to_string(),
        );
        // HTTP deadlines (Phase C). Keys match object_store ClientConfigKey humantime strings.
        if options.s3_request_timeout_ms != 0 {
            values.insert(
                "timeout".to_string(),
                format!("{}ms", options.s3_request_timeout_ms),
            );
        }
        if options.s3_connect_timeout_ms != 0 {
            values.insert(
                "connect_timeout".to_string(),
                format!("{}ms", options.s3_connect_timeout_ms),
            );
        }
        let ca_certificates_pem = cstr_to_string(options.s3_ca_certificates_pem)
            .map_err(|err| err.with_origin(origin))?;
        if !ca_certificates_pem.is_empty() {
            values.insert(CA_CERTIFICATES_PEM_OPTION.to_string(), ca_certificates_pem);
        }
        Some(values)
    } else {
        None
    };
    Ok(DatasetOpenOptions {
        uri,
        storage_options,
        origin,
    })
}

async fn open_dataset(options: DatasetOpenOptions) -> FfiResult<OpenedDataset> {
    let DatasetOpenOptions {
        uri,
        storage_options,
        origin,
    } = options;
    if let Some(storage_options) = storage_options {
        let (bucket, key) = split_s3_uri(&uri).map_err(|error| error.with_origin(origin))?;
        let bucket_uri = format!("s3://{}/", bucket);
        let object_store = build_s3_store(&bucket_uri, &storage_options)?;
        let dataset = open_dataset_under_key(object_store, &bucket_uri, key, origin).await?;
        ensure_no_external_base_paths(&dataset, origin)?;
        Ok(OpenedDataset { dataset, origin })
    } else {
        ensure_local_dataset_path(&uri)?;
        ensure_local_dataset_contained(&uri)?;
        let dataset = Dataset::open(&uri)
            .await
            .map_err(|err| FfiError::from_lance(LanceOperation::Open, origin, err))?;
        ensure_no_external_base_paths(&dataset, origin)?;
        Ok(OpenedDataset { dataset, origin })
    }
}

/// Opens the dataset under `key` in `object_store`, whose root is `root_uri`.
///
/// `Lance` takes the dataset path of a custom object store from its URL without decoding it, so a key
/// would be cut at `#` or `?` and re-encoded, and could name a different dataset. Pass the key verbatim
/// as the prefix of the object store instead, with the dataset at its root.
async fn open_dataset_under_key(
    object_store: Arc<DynObjectStore>,
    root_uri: &str,
    key: &str,
    origin: ChLanceErrorOrigin,
) -> FfiResult<Dataset> {
    let prefix = object_store::path::Path::parse(key).map_err(|err| {
        FfiError::new(
            ChLanceErrorKind::InvalidArgument,
            origin,
            format!("Invalid Lance dataset key {:?}: {}", key, err),
        )
    })?;
    let object_store: Arc<DynObjectStore> = Arc::new(PrefixStore::new(object_store, prefix));
    let location = Url::parse(root_uri)
        .map_err(|err| FfiError::new(ChLanceErrorKind::InvalidArgument, origin, err.to_string()))?;
    #[allow(deprecated)]
    let store_options = ObjectStoreParams {
        object_store: Some((object_store, location)),
        ..Default::default()
    };
    DatasetBuilder::from_uri(root_uri)
        .with_read_params(ReadParams {
            store_options: Some(store_options),
            ..Default::default()
        })
        .load()
        .await
        .map_err(|err| FfiError::from_lance(LanceOperation::Open, origin, err))
}

/// Splits `s3://bucket/key` into the bucket and the key, taking the key verbatim.
fn split_s3_uri(uri: &str) -> FfiResult<(&str, &str)> {
    let invalid = || FfiError::invalid_argument(format!("Invalid Lance S3 dataset URI {:?}", uri));
    let rest = uri.strip_prefix("s3://").ok_or_else(invalid)?;
    let (bucket, key) = rest.split_once('/').unwrap_or((rest, ""));
    if bucket.is_empty() {
        return Err(invalid());
    }
    Ok((bucket, key))
}

// ClickHouse validates and passes an absolute, lexically normal filesystem path of a local dataset. `Lance` would
// interpret anything else on its own: a URI (`file://`, `s3://`, ...) selects an object store by its scheme, `~` is
// expanded to the home directory, and a relative path is resolved against the current directory of the process.
// Reject such a path, so that the dataset is opened exactly at the path that ClickHouse checked.
fn ensure_local_dataset_path(path: &str) -> FfiResult<()> {
    if !std::path::Path::new(path).is_absolute() {
        return Err(FfiError::new(
            ChLanceErrorKind::InvalidArgument,
            ChLanceErrorOrigin::Local,
            format!(
                "Local Lance dataset path {:?} must be an absolute filesystem path",
                path
            ),
        ));
    }
    Ok(())
}

// ClickHouse checks only that the dataset directory is inside `user_files_path`, while Lance reads the
// files of a local dataset directly and follows symbolic links. ClickHouse passes the dataset path with
// symbolic links resolved, so reject a dataset whose root resolves to another directory (for example, it
// was replaced by a symbolic link after the check), and a dataset with a symbolic link that resolves
// outside of the dataset directory, so that it cannot expose files outside of the checked directory.
fn ensure_local_dataset_contained(path: &str) -> FfiResult<()> {
    let origin = ChLanceErrorOrigin::Local;
    let root = match std::fs::canonicalize(path) {
        Ok(root) => root,
        // Let `Dataset::open` report a missing dataset.
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(err) => {
            return Err(FfiError::new(
                ChLanceErrorKind::Storage,
                origin,
                format!("Cannot resolve Lance dataset path {}: {}", path, err),
            ))
        }
    };
    if root.as_path() != std::path::Path::new(path) {
        return Err(FfiError::new(
            ChLanceErrorKind::PermissionDenied,
            origin,
            format!(
                "Lance dataset path {} resolves to {}, which is not the checked dataset directory",
                path,
                root.display()
            ),
        ));
    }

    let mut pending = vec![root.clone()];
    while let Some(directory) = pending.pop() {
        let entries = std::fs::read_dir(&directory).map_err(|err| {
            FfiError::new(
                ChLanceErrorKind::Storage,
                origin,
                format!(
                    "Cannot list Lance dataset directory {}: {}",
                    directory.display(),
                    err
                ),
            )
        })?;
        for entry in entries {
            let entry = entry.map_err(|err| {
                FfiError::new(
                    ChLanceErrorKind::Storage,
                    origin,
                    format!(
                        "Cannot list Lance dataset directory {}: {}",
                        directory.display(),
                        err
                    ),
                )
            })?;
            let entry_path = entry.path();
            let file_type = entry.file_type().map_err(|err| {
                FfiError::new(
                    ChLanceErrorKind::Storage,
                    origin,
                    format!("Cannot stat {}: {}", entry_path.display(), err),
                )
            })?;
            if file_type.is_symlink() {
                let target = std::fs::canonicalize(&entry_path).map_err(|err| {
                    FfiError::new(
                        ChLanceErrorKind::PermissionDenied,
                        origin,
                        format!(
                            "Cannot resolve symbolic link {} in a Lance dataset: {}",
                            entry_path.display(),
                            err
                        ),
                    )
                })?;
                if !target.starts_with(&root) {
                    return Err(FfiError::new(
                        ChLanceErrorKind::PermissionDenied,
                        origin,
                        format!(
                            "Symbolic link {} in a Lance dataset points outside of the dataset directory {}",
                            entry_path.display(),
                            root.display()
                        ),
                    ));
                }
                // The target is inside the dataset directory, so it is checked by itself.
            } else if file_type.is_dir() {
                pending.push(entry_path);
            }
        }
    }
    Ok(())
}

// A manifest may reference data in other base paths, which are not checked by ClickHouse.
// A local dataset must not read files outside of its directory. An S3 dataset is read through an object
// store bound to the bucket of the dataset, which Lance would also use for the external bases in other
// buckets, so it would read the wrong objects.
fn ensure_no_external_base_paths(dataset: &Dataset, origin: ChLanceErrorOrigin) -> FfiResult<()> {
    if !dataset.manifest.base_paths.is_empty() {
        return Err(FfiError::new(
            ChLanceErrorKind::Unsupported,
            origin,
            format!(
                "Lance dataset version {} references external base paths, which are not supported",
                dataset.version().version
            ),
        ));
    }
    Ok(())
}

fn digest_bytes(bytes: &[u8]) -> [u8; SNAPSHOT_DIGEST_SIZE] {
    Sha256::digest(bytes).into()
}

fn snapshot_etag_identity(etag: Option<&str>) -> (bool, [u8; SNAPSHOT_DIGEST_SIZE]) {
    match etag {
        Some(etag) => (true, digest_bytes(etag.as_bytes())),
        None => (false, [0; SNAPSHOT_DIGEST_SIZE]),
    }
}

/// Whether `actual` is the snapshot `expected` describes. The manifest path, size and SHA-256 of its bytes
/// identify the snapshot. The e_tag is supplementary: the object store does not always report it for the same
/// manifest (e.g. Lance resolves a historical version with the V1 naming scheme without a HEAD request, so
/// it has no e_tag, while the discovery of the latest version has one), so it is compared only when both
/// sides have it.
fn snapshot_matches(actual: &ch_lance_snapshot_info, expected: &ch_lance_snapshot_info) -> bool {
    actual.version == expected.version
        && actual.manifest_id == expected.manifest_id
        && actual.manifest_size == expected.manifest_size
        && actual.manifest_sha256 == expected.manifest_sha256
        && (!actual.has_etag || !expected.has_etag || actual.etag_sha256 == expected.etag_sha256)
}

fn validate_snapshot(snapshot: &ch_lance_snapshot_info) -> FfiResult<()> {
    if snapshot.version == 0 {
        return Err(FfiError::invalid_argument(
            "Lance dataset snapshot version must be non-zero",
        ));
    }
    if snapshot.manifest_size == 0 {
        return Err(FfiError::invalid_argument(
            "Lance dataset snapshot manifest size must be non-zero",
        ));
    }
    if snapshot.manifest_id.iter().all(|byte| *byte == 0) {
        return Err(FfiError::invalid_argument(
            "Lance dataset snapshot manifest ID must be non-zero",
        ));
    }
    if snapshot.manifest_sha256.iter().all(|byte| *byte == 0) {
        return Err(FfiError::invalid_argument(
            "Lance dataset snapshot manifest SHA-256 must be non-zero",
        ));
    }
    let etag_is_zero = snapshot.etag_sha256.iter().all(|byte| *byte == 0);
    if snapshot.has_etag == etag_is_zero {
        return Err(FfiError::invalid_argument(
            "Lance dataset snapshot has an invalid e_tag digest state",
        ));
    }
    Ok(())
}

unsafe fn snapshot_from_ffi(
    snapshot: *const ch_lance_snapshot_info,
    origin: ChLanceErrorOrigin,
) -> FfiResult<ch_lance_snapshot_info> {
    if snapshot.is_null() {
        return Err(
            FfiError::invalid_argument("Lance dataset snapshot pointer is null")
                .with_origin(origin),
        );
    }
    let snapshot = *snapshot;
    validate_snapshot(&snapshot).map_err(|error| error.with_origin(origin))?;
    Ok(snapshot)
}

fn decode_manifest_bytes(bytes: &[u8]) -> Option<Manifest> {
    // The layout written by Lance: the manifest message prefixed with its length, then the offset of the
    // message (8 bytes), the format version (4 bytes) and the magic number (4 bytes).
    let len = bytes.len();
    if len < 16 || !bytes.ends_with(LANCE_MAGIC) {
        return None;
    }
    let position = usize::try_from(i64::from_le_bytes(
        bytes[len - 16..len - 8].try_into().ok()?,
    ))
    .ok()?;
    if position > len - 16 || len - 16 - position < 4 {
        return None;
    }
    let message = &bytes[position..len - 16];
    let message_len = usize::try_from(u32::from_le_bytes(message[0..4].try_into().ok()?)).ok()?;
    if message.len() - 4 != message_len {
        return None;
    }
    let proto =
        <lance::table::format::pb::Manifest as prost::Message>::decode(&message[4..]).ok()?;
    Manifest::try_from(proto).ok()
}

/// Checks that two trees of fields have dictionaries at the same positions and removes them, so that the
/// remaining attributes of the fields can be compared. `Dictionary` values compare unequal when they are
/// not loaded, and a manifest decoded from bytes never has them loaded.
fn take_matching_dictionaries(
    decoded: &mut [lance::datatypes::Field],
    loaded: &mut [lance::datatypes::Field],
) -> bool {
    if decoded.len() != loaded.len() {
        return false;
    }
    for (decoded_field, loaded_field) in decoded.iter_mut().zip(loaded.iter_mut()) {
        match (
            decoded_field.dictionary.take(),
            loaded_field.dictionary.take(),
        ) {
            (None, None) => {}
            (Some(decoded_dictionary), Some(loaded_dictionary))
                if decoded_dictionary.offset == loaded_dictionary.offset
                    && decoded_dictionary.length == loaded_dictionary.length => {}
            _ => return false,
        }
        if !take_matching_dictionaries(&mut decoded_field.children, &mut loaded_field.children) {
            return false;
        }
    }
    true
}

fn ensure_manifest_bytes_match_dataset(
    dataset: &Dataset,
    manifest_bytes: &[u8],
    origin: ChLanceErrorOrigin,
    path: &impl std::fmt::Display,
) -> FfiResult<()> {
    let loaded = dataset.manifest.as_ref();
    let matches = match decode_manifest_bytes(manifest_bytes) {
        Some(mut decoded) => {
            // For the legacy format, `Dataset` fills the dictionary values of the schema from the data files,
            // which are not in the manifest itself. Compare everything else in the schema, including the
            // positions of the dictionaries, and only then take the loaded dictionary values.
            if loaded.should_use_legacy_format() {
                let mut loaded_schema = loaded.schema.clone();
                if take_matching_dictionaries(&mut decoded.schema.fields, &mut loaded_schema.fields)
                    && decoded.schema == loaded_schema
                {
                    decoded.schema = loaded.schema.clone();
                    decoded == *loaded
                } else {
                    false
                }
            } else {
                decoded == *loaded
            }
        }
        None => false,
    };
    if !matches {
        return Err(FfiError::new(
            ChLanceErrorKind::CorruptData,
            origin,
            format!(
                "Lance manifest {} changed after the dataset version {} was loaded",
                path,
                dataset.version().version
            ),
        ));
    }
    Ok(())
}

async fn snapshot_identity(
    dataset: &Dataset,
    origin: ChLanceErrorOrigin,
) -> FfiResult<ch_lance_snapshot_info> {
    let location = dataset.manifest_location();
    if location.version == 0 {
        return Err(FfiError::internal(
            origin,
            "Lance returned zero as the current dataset version",
        ));
    }

    let manifest_bytes = dataset
        .object_store()
        .read_one_all(&location.path)
        .await
        .map_err(|err| {
            FfiError::from_lance(LanceOperation::CheckoutVersion, origin, err)
                .with_context(format!("Cannot read Lance manifest {}", location.path))
        })?;
    let manifest_size = u64::try_from(manifest_bytes.len())
        .map_err(|_| FfiError::internal(origin, "Lance manifest size does not fit in uint64"))?;
    if manifest_size == 0 {
        return Err(FfiError::new(
            ChLanceErrorKind::CorruptData,
            origin,
            format!("Lance manifest {} is empty", location.path),
        ));
    }
    if let Some(expected_size) = location.size {
        if expected_size != manifest_size {
            return Err(FfiError::new(
                ChLanceErrorKind::CorruptData,
                origin,
                format!(
                    "Lance manifest {} size mismatch: metadata {}, bytes {}",
                    location.path, expected_size, manifest_size
                ),
            ));
        }
    }

    // `Dataset` has already loaded its manifest, while the bytes above were read again, so the file could
    // have been replaced in between (e.g. by recreating a local dataset with a manifest of the same size).
    // The identity must describe the manifest the handle uses, so the bytes must decode to the same manifest.
    ensure_manifest_bytes_match_dataset(dataset, &manifest_bytes, origin, &location.path)?;

    let scheme = match format!("{:?}", location.naming_scheme).as_str() {
        "V1" => 1_u8,
        "V2" => 2_u8,
        _ => {
            return Err(FfiError::internal(
                origin,
                "Lance returned an unknown manifest naming scheme",
            ))
        }
    };
    let mut manifest_id_hasher = Sha256::new();
    manifest_id_hasher.update(location.path.as_ref().as_bytes());
    manifest_id_hasher.update([0, scheme]);
    let manifest_id = manifest_id_hasher.finalize().into();
    let manifest_sha256 = digest_bytes(&manifest_bytes);
    let (has_etag, etag_sha256) = snapshot_etag_identity(location.e_tag.as_deref());

    let snapshot = ch_lance_snapshot_info {
        version: location.version,
        manifest_id,
        manifest_size,
        manifest_sha256,
        has_etag,
        etag_sha256,
    };
    validate_snapshot(&snapshot).map_err(|error| error.with_origin(origin))?;
    Ok(snapshot)
}

async fn checkout_exact_snapshot(
    dataset: &Dataset,
    expected: ch_lance_snapshot_info,
    origin: ChLanceErrorOrigin,
) -> FfiResult<Dataset> {
    validate_snapshot(&expected).map_err(|error| error.with_origin(origin))?;

    let checked_out = if expected.version == dataset.version().version {
        dataset.clone()
    } else {
        dataset
            .checkout_version(expected.version)
            .await
            .map_err(|err| {
                let mut ffi_error =
                    FfiError::from_lance(LanceOperation::CheckoutVersion, origin, err);
                if ffi_error.kind == ChLanceErrorKind::NotFound {
                    ffi_error.kind = ChLanceErrorKind::VersionNotFound;
                }
                ffi_error.with_context(format!(
                    "Requested Lance dataset version {}",
                    expected.version
                ))
            })?
    };

    ensure_no_external_base_paths(&checked_out, origin)?;

    let actual = snapshot_identity(&checked_out, origin)
        .await
        .map_err(|error| {
            if error.kind == ChLanceErrorKind::CorruptData {
                FfiError::new(
                    ChLanceErrorKind::SnapshotMismatch,
                    origin,
                    format!(
                        "Lance snapshot identity mismatch for manifest {} at version {}",
                        checked_out.manifest_location().path,
                        expected.version
                    ),
                )
            } else {
                error
            }
        })?;
    if !snapshot_matches(&actual, &expected) {
        return Err(FfiError::new(
            ChLanceErrorKind::SnapshotMismatch,
            origin,
            format!(
                "Lance snapshot identity mismatch for manifest {} at version {}",
                checked_out.manifest_location().path,
                expected.version
            ),
        ));
    }
    Ok(checked_out)
}

/// Creates the HTTP client of the `Lance` object store with redirects disabled.
///
/// The URL of a dataset is checked against the `remote_host_filter` of the server before it gets
/// here, but this client is separate from the S3 client of ClickHouse, which checks every redirect
/// destination as well. The default `object_store` client follows redirects without checking them,
/// so an allowed endpoint could make the server contact any host. A redirect response is returned
/// to `object_store` instead, which fails the request.
///
/// It is also separate from the TLS configuration of ClickHouse, so it is given the CA certificates that the HTTPS
/// clients of the server trust (`openSSL.client.caConfig`, `loadDefaultCAFile`) and uses only them: an endpoint with
/// a certificate of a private CA is then accepted exactly when the S3 client of ClickHouse accepts it.
#[derive(Debug)]
struct NoRedirectConnector {
    timeout: Option<Duration>,
    connect_timeout: Option<Duration>,
    allow_http: bool,
    /// Empty: the built-in root certificates.
    root_certificates: Vec<reqwest::Certificate>,
}

impl HttpConnector for NoRedirectConnector {
    fn connect(&self, _options: &ClientOptions) -> object_store::Result<HttpClient> {
        let mut builder = reqwest::Client::builder()
            .user_agent(concat!("ClickHouse-Lance/", env!("CARGO_PKG_VERSION")))
            .redirect(reqwest::redirect::Policy::none())
            // The same as `object_store`: compression interferes with the `Content-Length` of objects.
            .no_gzip()
            .no_brotli()
            .no_zstd()
            .no_deflate()
            .https_only(!self.allow_http);
        if let Some(timeout) = self.timeout {
            builder = builder.timeout(timeout);
        }
        if let Some(connect_timeout) = self.connect_timeout {
            builder = builder.connect_timeout(connect_timeout);
        }
        if !self.root_certificates.is_empty() {
            builder = builder.tls_built_in_root_certs(false);
            for certificate in &self.root_certificates {
                builder = builder.add_root_certificate(certificate.clone());
            }
        }
        let client = builder
            .build()
            .map_err(|err| object_store::Error::Generic {
                store: "S3",
                source: Box::new(err),
            })?;
        Ok(HttpClient::new(client))
    }
}

/// The storage option with the CA certificates (PEM) for `NoRedirectConnector`; not an option of `object_store`.
const CA_CERTIFICATES_PEM_OPTION: &str = "clickhouse_ca_certificates_pem";

fn parse_root_certificates(
    storage_options: &HashMap<String, String>,
) -> FfiResult<Vec<reqwest::Certificate>> {
    let Some(pem) = storage_options.get(CA_CERTIFICATES_PEM_OPTION) else {
        return Ok(Vec::new());
    };
    let certificates = reqwest::Certificate::from_pem_bundle(pem.as_bytes()).map_err(|err| {
        FfiError::invalid_argument(format!("Cannot parse the CA certificates: {err}"))
            .with_origin(ChLanceErrorOrigin::S3)
    })?;
    if certificates.is_empty() {
        return Err(
            FfiError::invalid_argument("The list of CA certificates is empty".to_string())
                .with_origin(ChLanceErrorOrigin::S3),
        );
    }
    Ok(certificates)
}

fn build_s3_store(
    uri: &str,
    storage_options: &HashMap<String, String>,
) -> FfiResult<Arc<DynObjectStore>> {
    let use_environment_credentials = storage_options
        .get("aws_use_environment_credentials")
        .is_some_and(|value| value == "true");
    let mut builder = if use_environment_credentials {
        AmazonS3Builder::from_env()
    } else {
        AmazonS3Builder::new()
    }
    .with_url(uri);

    // Without a key pair, `object_store` falls back to the instance metadata or IRSA credentials even
    // for `AmazonS3Builder::new`. Unless the caller asked for the environment credentials, send the
    // requests unsigned instead.
    let has_key_pair = storage_options.contains_key("aws_access_key_id")
        && storage_options.contains_key("aws_secret_access_key");
    if !use_environment_credentials && !has_key_pair {
        builder = builder.with_skip_signature(true);
    }

    // Explicit ClientOptions so timeouts are applied even when only one is set.
    let mut client_options = ClientOptions::new();
    let mut has_client_options = false;
    if let Some(timeout) = storage_options.get("timeout") {
        client_options =
            client_options.with_timeout(parse_timeout_duration(timeout).map_err(|err| {
                FfiError::invalid_argument(err).with_origin(ChLanceErrorOrigin::S3)
            })?);
        has_client_options = true;
    }
    if let Some(connect_timeout) = storage_options.get("connect_timeout") {
        client_options =
            client_options.with_connect_timeout(parse_timeout_duration(connect_timeout).map_err(
                |err| FfiError::invalid_argument(err).with_origin(ChLanceErrorOrigin::S3),
            )?);
        has_client_options = true;
    }
    if has_client_options {
        builder = builder.with_client_options(client_options);
    }

    let parse_optional_timeout = |key: &str| -> FfiResult<Option<Duration>> {
        storage_options
            .get(key)
            .map(|value| {
                parse_timeout_duration(value).map_err(|err| {
                    FfiError::invalid_argument(err).with_origin(ChLanceErrorOrigin::S3)
                })
            })
            .transpose()
    };
    builder = builder.with_http_connector(NoRedirectConnector {
        timeout: parse_optional_timeout("timeout")?,
        connect_timeout: parse_optional_timeout("connect_timeout")?,
        allow_http: storage_options
            .get("aws_allow_http")
            .is_some_and(|value| value == "true"),
        root_certificates: parse_root_certificates(storage_options)?,
    });

    // Cap overall retry budget so a flaky/hanging endpoint cannot retry for minutes.
    // object_store defaults: max_retries=10, retry_timeout=180s.
    if let Some(timeout) = storage_options.get("timeout") {
        let request_timeout = parse_timeout_duration(timeout)
            .map_err(|err| FfiError::invalid_argument(err).with_origin(ChLanceErrorOrigin::S3))?;
        let retry_timeout = request_timeout
            .checked_mul(3)
            .unwrap_or(request_timeout)
            .max(request_timeout);
        builder = builder.with_retry(RetryConfig {
            max_retries: 3,
            retry_timeout,
            ..Default::default()
        });
    }

    for (key, value) in storage_options {
        // Already applied above; skip to avoid double-setting or unknown-key noise.
        if key == "timeout"
            || key == "connect_timeout"
            || key == "aws_use_environment_credentials"
            || key == CA_CERTIFICATES_PEM_OPTION
        {
            continue;
        }
        if let Ok(config_key) = key.parse::<AmazonS3ConfigKey>() {
            builder = builder.with_config(config_key, value);
        }
    }
    builder
        .build()
        .map(|store| Arc::new(store) as Arc<DynObjectStore>)
        .map_err(|err| FfiError::from_object_store(ChLanceErrorOrigin::S3, err))
}

fn parse_timeout_duration(value: &str) -> Result<Duration, String> {
    // We emit `{n}ms` from FFI; also accept `{n}s` and bare milliseconds.
    let trimmed = value.trim();
    if let Some(ms_str) = trimmed.strip_suffix("ms") {
        let ms: u64 = ms_str.trim().parse().map_err(|_| {
            format!(
                "Invalid S3 timeout `{}`: expected duration like `30000ms`",
                value
            )
        })?;
        return Ok(Duration::from_millis(ms));
    }
    if let Some(s_str) = trimmed.strip_suffix('s') {
        // Avoid matching the trailing 's' of "ms" (handled above).
        let secs: u64 = s_str.trim().parse().map_err(|_| {
            format!(
                "Invalid S3 timeout `{}`: expected duration like `30s`",
                value
            )
        })?;
        return Ok(Duration::from_secs(secs));
    }
    if let Ok(ms) = trimmed.parse::<u64>() {
        return Ok(Duration::from_millis(ms));
    }
    Err(format!(
        "Invalid S3 timeout `{}`: expected `30s`, `30000ms`, or integer milliseconds",
        value
    ))
}

fn projection_from_ffi(list: &ch_lance_string_list) -> FfiResult<Vec<String>> {
    if list.size == 0 {
        return Ok(Vec::new());
    }
    if list.values.is_null() {
        return Err(FfiError::invalid_argument(
            "Lance projection list is null but size is non-zero",
        ));
    }

    let mut result = Vec::with_capacity(list.size);
    for index in 0..list.size {
        let value_ptr = unsafe { *list.values.add(index) };
        result.push(required_cstr_to_string(value_ptr, "projection")?);
    }
    Ok(result)
}

unsafe fn fragment_ids_from_ffi(
    fragment_ids: *const u64,
    fragment_ids_size: usize,
) -> FfiResult<Option<Vec<u64>>> {
    if fragment_ids_size == 0 {
        return Ok(None);
    }
    if fragment_ids.is_null() {
        return Err(FfiError::invalid_argument(
            "Lance fragment id list is null but size is non-zero",
        ));
    }
    Ok(Some(
        std::slice::from_raw_parts(fragment_ids, fragment_ids_size).to_vec(),
    ))
}

fn write_schema(
    schema: arrow_schema::Schema,
    out: *mut FFI_ArrowSchema,
    origin: ChLanceErrorOrigin,
) -> FfiResult<()> {
    if out.is_null() {
        return Err(
            FfiError::invalid_argument("ArrowSchema output pointer is null").with_origin(origin),
        );
    }

    let ffi_schema = FFI_ArrowSchema::try_from(&schema).map_err(|err| {
        FfiError::internal(
            origin,
            format!(
                "Cannot export Lance schema through Arrow C Data Interface: {}",
                err
            ),
        )
    })?;
    unsafe {
        std::ptr::write_unaligned(out, ffi_schema);
    }
    Ok(())
}

fn validate_schema(schema: &Schema, origin: ChLanceErrorOrigin) -> FfiResult<()> {
    for field in schema.fields() {
        validate_field(field, field.name(), origin)?;
    }
    Ok(())
}

fn unsupported_column(
    column_path: &str,
    message: impl std::fmt::Display,
    origin: ChLanceErrorOrigin,
) -> FfiError {
    FfiError::unsupported(format!(
        "Unsupported Lance column `{}`: {}",
        column_path, message
    ))
    .with_origin(origin)
}

fn validate_field(field: &Field, column_path: &str, origin: ChLanceErrorOrigin) -> FfiResult<()> {
    if field.metadata().contains_key("ARROW:extension:name") {
        return Err(unsupported_column(
            column_path,
            "Arrow extension types are not supported",
            origin,
        ));
    }
    validate_data_type(column_path, field.data_type(), origin)
}

fn validate_data_type(
    column_path: &str,
    data_type: &DataType,
    origin: ChLanceErrorOrigin,
) -> FfiResult<()> {
    match data_type {
        DataType::Boolean
        | DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64
        | DataType::Float16
        | DataType::Float32
        | DataType::Float64
        | DataType::Utf8
        | DataType::LargeUtf8
        | DataType::Binary
        | DataType::LargeBinary
        | DataType::Date32
        | DataType::Timestamp(TimeUnit::Second, _)
        | DataType::Timestamp(TimeUnit::Millisecond, _)
        | DataType::Timestamp(TimeUnit::Microsecond, _)
        | DataType::Timestamp(TimeUnit::Nanosecond, _)
        | DataType::Duration(TimeUnit::Second)
        | DataType::Duration(TimeUnit::Millisecond)
        | DataType::Duration(TimeUnit::Microsecond)
        | DataType::Duration(TimeUnit::Nanosecond) => Ok(()),
        DataType::Time32(TimeUnit::Second)
        | DataType::Time32(TimeUnit::Millisecond)
        | DataType::Time64(TimeUnit::Microsecond)
        | DataType::Time64(TimeUnit::Nanosecond) => Ok(()),
        DataType::FixedSizeBinary(width) if *width > 0 => Ok(()),
        DataType::Decimal128(precision, scale) | DataType::Decimal256(precision, scale) => {
            if *scale < 0 || *scale as u8 > *precision {
                return Err(unsupported_column(
                    column_path,
                    format!(
                        "decimal scale {} must be between 0 and precision {}",
                        scale, precision
                    ),
                    origin,
                ));
            }
            Ok(())
        }
        DataType::List(child) | DataType::LargeList(child) | DataType::FixedSizeList(child, _) => {
            validate_field(child, &format!("{}[]", column_path), origin)
        }
        DataType::Struct(fields) => {
            for field in fields {
                validate_field(field, &format!("{}.{}", column_path, field.name()), origin)?;
            }
            Ok(())
        }
        DataType::Map(entries, _) => {
            if entries.metadata().contains_key("ARROW:extension:name") {
                return Err(unsupported_column(
                    column_path,
                    "Arrow extension types are not supported",
                    origin,
                ));
            }

            let DataType::Struct(fields) = entries.data_type() else {
                return Err(unsupported_column(
                    column_path,
                    "map entries must use an Arrow struct",
                    origin,
                ));
            };
            if fields.len() != 2 {
                return Err(unsupported_column(
                    column_path,
                    format!(
                        "map entries struct must have two fields, got {}",
                        fields.len()
                    ),
                    origin,
                ));
            }

            let key = &fields[0];
            let value = &fields[1];
            if key.is_nullable() {
                return Err(unsupported_column(
                    &format!("{}.key", column_path),
                    "map keys must not be nullable",
                    origin,
                ));
            }
            validate_field(key, &format!("{}.key", column_path), origin)?;
            validate_field(value, &format!("{}.value", column_path), origin)
        }
        DataType::Date64 => Err(unsupported_column(
            column_path,
            "Arrow Date64 does not have a lossless ClickHouse mapping",
            origin,
        )),
        DataType::FixedSizeBinary(width) => Err(unsupported_column(
            column_path,
            format!("fixed-size binary width {} must be positive", width),
            origin,
        )),
        DataType::Time32(unit) => Err(unsupported_column(
            column_path,
            format!("Arrow Time32 unit {:?} is not supported", unit),
            origin,
        )),
        DataType::Time64(unit) => Err(unsupported_column(
            column_path,
            format!("Arrow Time64 unit {:?} is not supported", unit),
            origin,
        )),
        other => Err(unsupported_column(
            column_path,
            format!("Arrow type {} is not supported", other),
            origin,
        )),
    }
}

fn write_record_batch(
    batch: arrow_array::RecordBatch,
    array: *mut FFI_ArrowArray,
    origin: ChLanceErrorOrigin,
) -> FfiResult<()> {
    if array.is_null() {
        return Err(
            FfiError::invalid_argument("ArrowArray output pointer is null").with_origin(origin),
        );
    }

    validate_schema(batch.schema().as_ref(), origin)?;
    let struct_array = StructArray::from(batch);
    let ffi_array = FFI_ArrowArray::new(&struct_array.to_data());

    unsafe {
        std::ptr::write_unaligned(array, ffi_array);
    }
    Ok(())
}

unsafe fn ch_lance_runtime_ensure_impl(
    config: *const ch_lance_runtime_config,
    error: *mut ch_lance_error,
) -> bool {
    clear_error(error);
    let configured = if config.is_null() {
        0
    } else {
        (*config).worker_threads
    };
    match ensure_lance_runtime_with(configured) {
        Ok(_) => true,
        Err(ffi_error) => {
            set_error(error, ffi_error);
            false
        }
    }
}

unsafe fn ch_lance_get_runtime_stats_impl(out: *mut ch_lance_runtime_stats) {
    if out.is_null() {
        return;
    }
    (*out).open_dataset_calls = LANCE_OPEN_DATASET_CALLS.load(Ordering::Relaxed);
    (*out).plan_scan_calls = LANCE_PLAN_SCAN_CALLS.load(Ordering::Relaxed);
    (*out).next_batch_calls = LANCE_NEXT_BATCH_CALLS.load(Ordering::Relaxed);
    (*out).runtime_initialized = LANCE_RUNTIME_INITIALIZED.load(Ordering::Relaxed);
}

unsafe fn ch_lance_open_dataset_impl(
    options: *const ch_lance_dataset_options,
    error: *mut ch_lance_error,
) -> *mut ch_lance_dataset {
    clear_error(error);
    if options.is_null() {
        set_error(
            error,
            FfiError::invalid_argument("Lance dataset options pointer is null"),
        );
        return std::ptr::null_mut();
    }

    let open_options = match apply_dataset_options(&*options) {
        Ok(options) => options,
        Err(ffi_error) => {
            set_error(error, ffi_error);
            return std::ptr::null_mut();
        }
    };

    let cancel = unsafe { optional_cancel_from_ptr((*options).cancel) };

    LANCE_OPEN_DATASET_CALLS.fetch_add(1, Ordering::Relaxed);
    match block_on_lance(with_cancel(cancel.as_deref(), open_dataset(open_options))) {
        Ok(Ok(opened)) => Box::into_raw(Box::new(ch_lance_dataset {
            dataset: opened.dataset,
            origin: opened.origin,
        })),
        Ok(Err(ffi_error)) => {
            set_error(error, ffi_error);
            std::ptr::null_mut()
        }
        Err(ffi_error) => {
            set_error(error, ffi_error);
            std::ptr::null_mut()
        }
    }
}

unsafe fn ch_lance_cancel_handle_create_impl() -> *mut ch_lance_cancel_handle {
    Box::into_raw(Box::new(ch_lance_cancel_handle {
        inner: Arc::new(ScanCancel::new()),
    }))
}

unsafe fn ch_lance_cancel_handle_cancel_impl(handle: *mut ch_lance_cancel_handle) {
    if handle.is_null() {
        return;
    }
    (*handle).inner.cancel();
}

unsafe fn ch_lance_cancel_handle_free_impl(handle: *mut ch_lance_cancel_handle) {
    if !handle.is_null() {
        drop(Box::from_raw(handle));
    }
}

unsafe fn ch_lance_free_dataset_impl(dataset: *mut ch_lance_dataset) {
    if !dataset.is_null() {
        drop(Box::from_raw(dataset));
    }
}

unsafe fn ch_lance_current_snapshot_impl(
    dataset: *mut ch_lance_dataset,
    snapshot: *mut ch_lance_snapshot_info,
    cancel: *mut ch_lance_cancel_handle,
    error: *mut ch_lance_error,
) -> bool {
    clear_error(error);
    if dataset.is_null() || snapshot.is_null() {
        set_error(
            error,
            FfiError::invalid_argument("Lance dataset or snapshot pointer is null"),
        );
        return false;
    }

    let dataset = &*dataset;
    let cancel = optional_cancel_from_ptr(cancel);
    match block_on_lance(with_cancel(
        cancel.as_deref(),
        snapshot_identity(&dataset.dataset, dataset.origin),
    )) {
        Ok(Ok(identity)) => {
            *snapshot = identity;
            true
        }
        Ok(Err(ffi_error)) | Err(ffi_error) => {
            set_error(error, ffi_error);
            false
        }
    }
}

unsafe fn ch_lance_export_schema_impl(
    dataset: *mut ch_lance_dataset,
    snapshot: *const ch_lance_snapshot_info,
    schema: *mut FFI_ArrowSchema,
    cancel: *mut ch_lance_cancel_handle,
    error: *mut ch_lance_error,
) -> bool {
    clear_error(error);
    if dataset.is_null() {
        set_error(
            error,
            FfiError::invalid_argument("Lance dataset pointer is null"),
        );
        return false;
    }

    let dataset_handle = &*dataset;
    let origin = dataset_handle.origin;
    let snapshot = match snapshot_from_ffi(snapshot, origin) {
        Ok(snapshot) => snapshot,
        Err(ffi_error) => {
            set_error(error, ffi_error);
            return false;
        }
    };
    let source = dataset_handle.dataset.clone();
    let cancel = optional_cancel_from_ptr(cancel);
    let dataset = match block_on_lance(with_cancel(cancel.as_deref(), async move {
        checkout_exact_snapshot(&source, snapshot, origin).await
    })) {
        Ok(Ok(dataset)) => dataset,
        Ok(Err(ffi_error)) | Err(ffi_error) => {
            set_error(error, ffi_error);
            return false;
        }
    };
    let arrow_schema = dataset.schema().into();
    match validate_schema(&arrow_schema, origin)
        .and_then(|()| write_schema(arrow_schema, schema, origin))
    {
        Ok(()) => true,
        Err(ffi_error) => {
            set_error(error, ffi_error);
            false
        }
    }
}

unsafe fn ch_lance_total_rows_impl(
    dataset: *mut ch_lance_dataset,
    snapshot: *const ch_lance_snapshot_info,
    rows: *mut u64,
    has_value: *mut bool,
    cancel: *mut ch_lance_cancel_handle,
    error: *mut ch_lance_error,
) -> bool {
    clear_error(error);
    if dataset.is_null() || rows.is_null() || has_value.is_null() {
        set_error(
            error,
            FfiError::invalid_argument("Lance dataset, rows, or has_value pointer is null"),
        );
        return false;
    }
    *has_value = false;

    let dataset = &*dataset;
    let origin = dataset.origin;
    let snapshot = match snapshot_from_ffi(snapshot, origin) {
        Ok(snapshot) => snapshot,
        Err(ffi_error) => {
            set_error(error, ffi_error);
            return false;
        }
    };
    let source = dataset.dataset.clone();
    let cancel = optional_cancel_from_ptr(cancel);
    let count_result = block_on_lance(with_cancel(cancel.as_deref(), async move {
        let dataset = checkout_exact_snapshot(&source, snapshot, origin).await?;
        dataset
            .count_rows(None)
            .await
            .map_err(|err| FfiError::from_lance(LanceOperation::CountRows, origin, err))
    }));

    match count_result {
        Ok(Ok(count)) => {
            *rows = count as u64;
            *has_value = true;
            true
        }
        Ok(Err(ffi_error)) | Err(ffi_error) => {
            set_error(error, ffi_error);
            false
        }
    }
}

unsafe fn ch_lance_count_rows_impl(
    dataset: *mut ch_lance_dataset,
    snapshot: *const ch_lance_snapshot_info,
    predicate: *const c_char,
    fragment_ids: *const u64,
    fragment_ids_size: usize,
    rows: *mut u64,
    has_value: *mut bool,
    cancel: *mut ch_lance_cancel_handle,
    error: *mut ch_lance_error,
) -> bool {
    clear_error(error);
    if dataset.is_null() || rows.is_null() || has_value.is_null() {
        set_error(
            error,
            FfiError::invalid_argument("Lance dataset, rows, or has_value pointer is null"),
        );
        return false;
    }
    *has_value = false;

    let predicate = match cstr_to_string(predicate) {
        Ok(predicate) => predicate,
        Err(ffi_error) => {
            set_error(error, ffi_error);
            return false;
        }
    };
    let fragment_ids = match fragment_ids_from_ffi(fragment_ids, fragment_ids_size) {
        Ok(fragment_ids) => fragment_ids,
        Err(ffi_error) => {
            set_error(error, ffi_error);
            return false;
        }
    };

    let dataset = &*dataset;
    let origin = dataset.origin;
    let snapshot = match snapshot_from_ffi(snapshot, origin) {
        Ok(snapshot) => snapshot,
        Err(ffi_error) => {
            set_error(error, ffi_error);
            return false;
        }
    };
    let source = dataset.dataset.clone();
    let cancel = optional_cancel_from_ptr(cancel);
    let count_result = block_on_lance(with_cancel(cancel.as_deref(), async move {
        let dataset = checkout_exact_snapshot(&source, snapshot, origin).await?;
        let mut scanner = dataset.scan();
        if !predicate.is_empty() {
            scanner
                .filter(&predicate)
                .map_err(|err| FfiError::from_lance(LanceOperation::CountRows, origin, err))?;
        }
        if let Some(ids) = fragment_ids {
            let all = dataset
                .fragments()
                .iter()
                .map(|fragment| (fragment.id, fragment))
                .collect::<HashMap<_, _>>();
            let mut selected = Vec::with_capacity(ids.len());
            for id in &ids {
                match all.get(id) {
                    Some(fragment) => selected.push((**fragment).clone()),
                    None => {
                        return Err(FfiError::invalid_argument(format!(
                            "Lance fragment id {} is not present in dataset version {}",
                            id,
                            dataset.version().version
                        ))
                        .with_origin(origin));
                    }
                }
            }
            scanner.with_fragments(selected);
        }
        scanner
            .empty_project()
            .map_err(|err| FfiError::from_lance(LanceOperation::CountRows, origin, err))?
            .with_row_id();
        scanner
            .count_rows()
            .await
            .map_err(|err| FfiError::from_lance(LanceOperation::CountRows, origin, err))
    }));

    match count_result {
        Ok(Ok(count)) => {
            *rows = count as u64;
            *has_value = true;
            true
        }
        Ok(Err(ffi_error)) | Err(ffi_error) => {
            set_error(error, ffi_error);
            false
        }
    }
}

unsafe fn ch_lance_total_bytes_impl(
    dataset: *mut ch_lance_dataset,
    bytes: *mut u64,
    has_value: *mut bool,
    error: *mut ch_lance_error,
) -> bool {
    clear_error(error);
    if dataset.is_null() || bytes.is_null() || has_value.is_null() {
        set_error(
            error,
            FfiError::invalid_argument("Lance dataset, bytes, or has_value pointer is null"),
        );
        return false;
    }
    // Lance 2.0.1 does not expose a stable current-snapshot physical byte size
    // through this API. Do not guess from storage listings because that would
    // mix versions and hide object-store errors.
    *has_value = false;
    true
}

unsafe fn ch_lance_list_fragments_impl(
    dataset: *mut ch_lance_dataset,
    snapshot: *const ch_lance_snapshot_info,
    out_list: *mut *mut ch_lance_fragment_info,
    out_size: *mut usize,
    cancel: *mut ch_lance_cancel_handle,
    error: *mut ch_lance_error,
) -> bool {
    clear_error(error);
    if !out_list.is_null() {
        *out_list = ptr::null_mut();
    }
    if !out_size.is_null() {
        *out_size = 0;
    }
    if dataset.is_null() || out_list.is_null() || out_size.is_null() {
        set_error(
            error,
            FfiError::invalid_argument("Lance dataset or fragment list output pointer is null"),
        );
        return false;
    }

    let source = (*dataset).dataset.clone();
    let origin = (*dataset).origin;
    let snapshot = match snapshot_from_ffi(snapshot, origin) {
        Ok(snapshot) => snapshot,
        Err(ffi_error) => {
            set_error(error, ffi_error);
            return false;
        }
    };
    let cancel_token = cancel_arc_from_ptr(cancel);

    let list_result = block_on_lance(with_cancel(Some(cancel_token.as_ref()), async move {
        let dataset = checkout_exact_snapshot(&source, snapshot, origin).await?;
        Ok::<_, FfiError>(list_fragment_infos(&dataset))
    }));

    match list_result {
        Ok(Ok(infos)) => {
            if infos.is_empty() {
                *out_list = ptr::null_mut();
                *out_size = 0;
            } else {
                let mut boxed = infos.into_boxed_slice();
                *out_size = boxed.len();
                *out_list = boxed.as_mut_ptr();
                std::mem::forget(boxed);
            }
            true
        }
        Ok(Err(ffi_error)) | Err(ffi_error) => {
            set_error(error, ffi_error);
            false
        }
    }
}

unsafe fn ch_lance_free_fragment_list_impl(list: *mut ch_lance_fragment_info, size: usize) {
    if list.is_null() || size == 0 {
        return;
    }
    drop(Box::from_raw(std::ptr::slice_from_raw_parts_mut(
        list, size,
    )));
}

unsafe fn ch_lance_plan_scan_impl(
    dataset: *mut ch_lance_dataset,
    options: *const ch_lance_scan_options,
    error: *mut ch_lance_error,
) -> *mut ch_lance_scan {
    clear_error(error);
    if dataset.is_null() || options.is_null() {
        set_error(
            error,
            FfiError::invalid_argument("Lance dataset or scan options pointer is null"),
        );
        return std::ptr::null_mut();
    }

    let projection = match projection_from_ffi(&(*options).projection) {
        Ok(projection) => projection,
        Err(ffi_error) => {
            set_error(error, ffi_error);
            return std::ptr::null_mut();
        }
    };
    let predicate = match cstr_to_string((*options).predicate) {
        Ok(predicate) => predicate,
        Err(ffi_error) => {
            set_error(error, ffi_error);
            return std::ptr::null_mut();
        }
    };
    let snapshot = match snapshot_from_ffi(&(*options).snapshot, (*dataset).origin) {
        Ok(snapshot) => snapshot,
        Err(ffi_error) => {
            set_error(error, ffi_error);
            return std::ptr::null_mut();
        }
    };
    let max_block_size = (*options).max_block_size as usize;
    let row_limit = (*options).limit;
    let scan_unordered = (*options).scan_unordered;
    let fragment_readahead = (*options).fragment_readahead;
    let batch_readahead = (*options).batch_readahead;
    let io_buffer_size = (*options).io_buffer_size;
    let fragment_ids =
        match fragment_ids_from_ffi((*options).fragment_ids, (*options).fragment_ids_size) {
            Ok(fragment_ids) => fragment_ids,
            Err(ffi_error) => {
                set_error(error, ffi_error);
                return std::ptr::null_mut();
            }
        };
    let queue_capacity = if (*options).queue_capacity == 0 {
        DEFAULT_QUEUE_CAPACITY
    } else {
        match usize::try_from((*options).queue_capacity) {
            Ok(value) if value > 0 => value,
            _ => {
                set_error(
                    error,
                    FfiError::invalid_argument("Lance queue capacity is too large"),
                );
                return std::ptr::null_mut();
            }
        }
    };
    let queue_bytes = if (*options).queue_bytes == 0 {
        DEFAULT_QUEUE_BYTES
    } else {
        (*options).queue_bytes
    };
    let source_dataset = (*dataset).dataset.clone();
    let origin = (*dataset).origin;
    let cancel = cancel_arc_from_ptr((*options).cancel);

    LANCE_PLAN_SCAN_CALLS.fetch_add(1, Ordering::Relaxed);
    let cancel_for_plan = Arc::clone(&cancel);
    let stream_result = block_on_lance(with_cancel(Some(cancel_for_plan.as_ref()), async move {
        let dataset = checkout_exact_snapshot(&source_dataset, snapshot, origin).await?;

        let mut scanner = dataset.scan();
        if !projection.is_empty() {
            scanner
                .project(&projection)
                .map_err(|err| FfiError::from_lance(LanceOperation::PlanScan, origin, err))?;
        }
        if !predicate.is_empty() {
            scanner
                .filter(&predicate)
                .map_err(|err| FfiError::from_lance(LanceOperation::PlanScan, origin, err))?;
        }
        if max_block_size != 0 {
            scanner.batch_size(max_block_size);
        }
        if row_limit != 0 {
            // i64::MAX is far beyond practical row caps; saturate rather than fail open.
            let limit_i64 = i64::try_from(row_limit).unwrap_or(i64::MAX);
            scanner
                .limit(Some(limit_i64), None)
                .map_err(|err| FfiError::from_lance(LanceOperation::PlanScan, origin, err))?;
        }
        // false (zero-init) keeps ordered scan (SDK default / ClickHouse compatible).
        scanner.scan_in_order(!scan_unordered);
        if fragment_readahead > 0 {
            scanner.fragment_readahead(fragment_readahead as usize);
        }
        if batch_readahead > 0 {
            scanner.batch_readahead(batch_readahead as usize);
        }
        if io_buffer_size > 0 {
            scanner.io_buffer_size(io_buffer_size);
        }
        if let Some(ids) = fragment_ids {
            let all = dataset
                .fragments()
                .iter()
                .map(|fragment| (fragment.id, fragment))
                .collect::<HashMap<_, _>>();
            let mut selected = Vec::with_capacity(ids.len());
            for id in &ids {
                match all.get(id) {
                    Some(fragment) => selected.push((**fragment).clone()),
                    None => {
                        return Err(FfiError::invalid_argument(format!(
                            "Lance fragment id {} is not present in dataset version {}",
                            id,
                            dataset.version().version
                        ))
                        .with_origin(origin));
                    }
                }
            }
            scanner.with_fragments(selected);
        }
        scanner
            .try_into_stream()
            .await
            .map_err(|err| FfiError::from_lance(LanceOperation::PlanScan, origin, err))
    }));

    match stream_result {
        Ok(Ok(stream)) => {
            let schema = stream.schema();
            if let Err(ffi_error) = validate_schema(schema.as_ref(), origin) {
                set_error(error, ffi_error);
                return std::ptr::null_mut();
            }

            let (sender, receiver) = mpsc::channel(queue_capacity);
            let batch_budget = Arc::new(Semaphore::new(queue_capacity));
            let byte_budget = Arc::new(QueueByteBudget::new(queue_bytes));
            let stats = Arc::new(ScanRuntimeStats::default());
            let state = Arc::new(AtomicU32::new(ScanState::Running as u32));
            let runtime = match ensure_lance_runtime() {
                Ok(runtime) => runtime,
                Err(ffi_error) => {
                    set_error(error, ffi_error);
                    return std::ptr::null_mut();
                }
            };
            let producer = runtime.spawn(run_scan_producer(
                Box::pin(stream),
                Arc::clone(&schema),
                sender,
                Arc::clone(&batch_budget),
                Arc::clone(&byte_budget),
                Arc::clone(&cancel),
                Arc::clone(&stats),
                Arc::clone(&state),
                origin,
            ));
            Box::into_raw(Box::new(ch_lance_scan {
                receiver: Mutex::new(receiver),
                producer: Mutex::new(Some(producer)),
                origin,
                cancel,
                schema,
                schema_exported: AtomicBool::new(false),
                batch_budget,
                byte_budget,
                stats,
                state,
            }))
        }
        Ok(Err(ffi_error)) | Err(ffi_error) => {
            set_error(error, ffi_error);
            std::ptr::null_mut()
        }
    }
}

unsafe fn ch_lance_export_scan_schema_impl(
    scan: *mut ch_lance_scan,
    schema: *mut FFI_ArrowSchema,
    error: *mut ch_lance_error,
) -> bool {
    clear_error(error);
    if scan.is_null() {
        set_error(
            error,
            FfiError::invalid_argument("Lance scan pointer is null"),
        );
        return false;
    }
    let scan = &*scan;
    if scan
        .schema_exported
        .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
        .is_err()
    {
        set_error(
            error,
            FfiError::invalid_argument("Lance scan schema was already exported"),
        );
        return false;
    }
    match write_schema(scan.schema.as_ref().clone(), schema, scan.origin) {
        Ok(()) => {
            scan.stats.schema_exports.fetch_add(1, Ordering::Relaxed);
            true
        }
        Err(ffi_error) => {
            scan.schema_exported.store(false, Ordering::Release);
            set_error(error, ffi_error);
            false
        }
    }
}

unsafe fn ch_lance_next_batch_impl(
    scan: *mut ch_lance_scan,
    array: *mut FFI_ArrowArray,
    batch_rows: *mut u64,
    batch_bytes: *mut u64,
    has_batch: *mut bool,
    error: *mut ch_lance_error,
) -> bool {
    clear_error(error);
    if scan.is_null() || batch_rows.is_null() || batch_bytes.is_null() || has_batch.is_null() {
        set_error(
            error,
            FfiError::invalid_argument("Lance scan or batch output pointer is null"),
        );
        return false;
    }
    *has_batch = false;
    *batch_rows = 0;
    *batch_bytes = 0;

    let scan = &*scan;
    LANCE_NEXT_BATCH_CALLS.fetch_add(1, Ordering::Relaxed);

    if scan.cancel.is_cancelled() {
        set_error(error, FfiError::cancelled());
        return false;
    }

    let mut receiver = match scan.receiver.lock() {
        Ok(guard) => guard,
        Err(poisoned) => poisoned.into_inner(),
    };
    let cancel = Arc::clone(&scan.cancel);
    let wait_started = Instant::now();
    let next = match block_on_lance(receive_message(&mut receiver, cancel.as_ref())) {
        Ok(result) => result,
        Err(ffi_error) => {
            set_error(error, ffi_error);
            return false;
        }
    };
    scan.stats.consumer_pop_wait_microseconds.fetch_add(
        duration_microseconds(wait_started.elapsed()),
        Ordering::Relaxed,
    );
    // Account the pop while still holding the receiver lock. Otherwise another consumer can
    // receive `End` and snapshot the stats before this batch is counted as popped.
    if let Ok(Some(ScanMessage::Batch(envelope))) = &next {
        scan.stats.queued_batches.fetch_sub(1, Ordering::Relaxed);
        scan.stats
            .queued_bytes
            .fetch_sub(envelope.bytes, Ordering::Relaxed);
        scan.stats.queue_pop_batches.fetch_add(1, Ordering::Relaxed);
    }
    drop(receiver);

    let next = match next {
        Ok(item) => item,
        Err(ffi_error) => {
            set_error(error, ffi_error);
            return false;
        }
    };

    match next {
        Some(ScanMessage::End) => true,
        // The producer is gone after its last message, `End` or `Error`, was received by a previous call.
        // A producer that stopped without sending either must not look like the end of the data.
        None => match scan.state.load(Ordering::Acquire) {
            state if state == ScanState::Ended as u32 || state == ScanState::Failed as u32 => true,
            state if state == ScanState::Cancelled as u32 => {
                set_error(error, FfiError::cancelled());
                false
            }
            _ => {
                set_error(
                    error,
                    FfiError::internal(
                        scan.origin,
                        "Lance scan producer stopped without completing the stream",
                    ),
                );
                false
            }
        },
        Some(ScanMessage::Error(ffi_error)) => {
            set_error(error, ffi_error);
            false
        }
        Some(ScanMessage::Batch(envelope)) => {
            // The batch keeps its share of the queue limits while the consumer holds it: the permit is
            // returned by `release_in_flight_batch`, not when the envelope is dropped.
            envelope.batch_permit.forget();
            scan.stats.in_flight_batches.fetch_add(1, Ordering::Relaxed);
            scan.stats
                .in_flight_bytes
                .fetch_add(envelope.bytes, Ordering::Relaxed);
            let rows = u64::try_from(envelope.batch.num_rows()).unwrap_or(u64::MAX);
            match write_record_batch(envelope.batch, array, scan.origin) {
                Ok(()) => {
                    *batch_rows = rows;
                    *batch_bytes = envelope.bytes;
                    *has_batch = true;
                    true
                }
                Err(ffi_error) => {
                    // The consumer got no batch, so it is not going to release it.
                    scan.release_in_flight_batch(envelope.bytes);
                    set_error(error, ffi_error);
                    false
                }
            }
        }
    }
}

unsafe fn ch_lance_release_batch_impl(scan: *mut ch_lance_scan, batch_bytes: u64) {
    if scan.is_null() {
        return;
    }
    let scan = &*scan;
    scan.release_in_flight_batch(batch_bytes);
}

unsafe fn ch_lance_get_scan_stats_impl(scan: *const ch_lance_scan, out: *mut ch_lance_scan_stats) {
    if scan.is_null() || out.is_null() {
        return;
    }
    ptr::write(out, (*scan).stats.snapshot());
}

/// Request cooperative cancellation. Thread-safe w.r.t. ch_lance_next_batch.
/// Does not free the scan or drop the stream (that happens in next_batch / free_scan).
unsafe fn ch_lance_cancel_scan_impl(scan: *mut ch_lance_scan) {
    if scan.is_null() {
        return;
    }
    let scan = &*scan;
    scan.state
        .compare_exchange(
            ScanState::Running as u32,
            ScanState::Cancelled as u32,
            Ordering::AcqRel,
            Ordering::Acquire,
        )
        .ok();
    scan.cancel.cancel();
    scan.byte_budget.available.notify_waiters();
}

unsafe fn ch_lance_free_scan_impl(scan: *mut ch_lance_scan) {
    if !scan.is_null() {
        let boxed = Box::from_raw(scan);
        boxed.cancel.cancel();
        boxed.byte_budget.available.notify_waiters();
        let producer = boxed
            .producer
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .take();
        if let Some(producer) = producer {
            let _ = block_on_lance(async move {
                let _ = producer.await;
            });
        }
        boxed
            .state
            .store(ScanState::Closed as u32, Ordering::Release);
        drop(boxed);
    }
}

unsafe fn ch_lance_free_error_impl(error: *mut ch_lance_error) {
    clear_error(error);
}

const MAX_PANIC_DIAGNOSTIC_BYTES: usize = 512;

fn panic_diagnostic(payload: &(dyn Any + Send)) -> String {
    let detail = payload
        .downcast_ref::<String>()
        .map(String::as_str)
        .or_else(|| payload.downcast_ref::<&str>().copied())
        .unwrap_or("non-string panic payload");
    let mut end = detail.len().min(MAX_PANIC_DIAGNOSTIC_BYTES);
    while !detail.is_char_boundary(end) {
        end -= 1;
    }
    let detail = detail[..end].replace('\0', "?");
    format!("Rust panic caught at Lance FFI boundary: {}", detail)
}

fn set_panic_error(error: *mut ch_lance_error, payload: &(dyn Any + Send)) {
    let message = panic_diagnostic(payload);
    let _ = catch_unwind(AssertUnwindSafe(|| {
        set_error(
            error,
            FfiError::internal(ChLanceErrorOrigin::Unknown, message),
        );
    }));
}

fn ffi_bool_guard(
    error: *mut ch_lance_error,
    operation: impl FnOnce() -> bool,
    reset_outputs: impl FnOnce(),
) -> bool {
    match catch_unwind(AssertUnwindSafe(operation)) {
        Ok(result) => result,
        Err(payload) => {
            let _ = catch_unwind(AssertUnwindSafe(reset_outputs));
            set_panic_error(error, payload.as_ref());
            false
        }
    }
}

fn ffi_ptr_guard<T>(error: *mut ch_lance_error, operation: impl FnOnce() -> *mut T) -> *mut T {
    match catch_unwind(AssertUnwindSafe(operation)) {
        Ok(result) => result,
        Err(payload) => {
            set_panic_error(error, payload.as_ref());
            ptr::null_mut()
        }
    }
}

fn ffi_void_guard(operation: impl FnOnce()) {
    if let Err(payload) = catch_unwind(AssertUnwindSafe(operation)) {
        let _ = catch_unwind(AssertUnwindSafe(|| {
            eprintln!("{}", panic_diagnostic(payload.as_ref()));
        }));
    }
}

#[cfg(test)]
static PANIC_NEXT_FFI_CALL: AtomicBool = AtomicBool::new(false);

#[cfg(test)]
fn maybe_inject_test_panic() {
    if PANIC_NEXT_FFI_CALL.swap(false, Ordering::AcqRel) {
        panic!("injected Lance FFI panic");
    }
}

#[cfg(not(test))]
fn maybe_inject_test_panic() {}

#[no_mangle]
pub unsafe extern "C" fn ch_lance_runtime_ensure(
    config: *const ch_lance_runtime_config,
    error: *mut ch_lance_error,
) -> bool {
    ffi_bool_guard(
        error,
        || {
            maybe_inject_test_panic();
            ch_lance_runtime_ensure_impl(config, error)
        },
        || {},
    )
}

#[no_mangle]
pub unsafe extern "C" fn ch_lance_get_runtime_stats(out: *mut ch_lance_runtime_stats) {
    ffi_void_guard(|| {
        if !out.is_null() {
            ptr::write(
                out,
                ch_lance_runtime_stats {
                    open_dataset_calls: 0,
                    plan_scan_calls: 0,
                    next_batch_calls: 0,
                    runtime_initialized: 0,
                },
            );
        }
        ch_lance_get_runtime_stats_impl(out);
    });
}

#[no_mangle]
pub unsafe extern "C" fn ch_lance_open_dataset(
    options: *const ch_lance_dataset_options,
    error: *mut ch_lance_error,
) -> *mut ch_lance_dataset {
    ffi_ptr_guard(error, || ch_lance_open_dataset_impl(options, error))
}

#[no_mangle]
pub unsafe extern "C" fn ch_lance_cancel_handle_create() -> *mut ch_lance_cancel_handle {
    ffi_ptr_guard(ptr::null_mut(), || {
        maybe_inject_test_panic();
        ch_lance_cancel_handle_create_impl()
    })
}

#[no_mangle]
pub unsafe extern "C" fn ch_lance_cancel_handle_cancel(handle: *mut ch_lance_cancel_handle) {
    ffi_void_guard(|| ch_lance_cancel_handle_cancel_impl(handle));
}

#[no_mangle]
pub unsafe extern "C" fn ch_lance_cancel_handle_free(handle: *mut ch_lance_cancel_handle) {
    ffi_void_guard(|| ch_lance_cancel_handle_free_impl(handle));
}

#[no_mangle]
pub unsafe extern "C" fn ch_lance_free_dataset(dataset: *mut ch_lance_dataset) {
    ffi_void_guard(|| ch_lance_free_dataset_impl(dataset));
}

#[no_mangle]
pub unsafe extern "C" fn ch_lance_current_snapshot(
    dataset: *mut ch_lance_dataset,
    snapshot: *mut ch_lance_snapshot_info,
    cancel: *mut ch_lance_cancel_handle,
    error: *mut ch_lance_error,
) -> bool {
    let reset = || {
        if !snapshot.is_null() {
            ptr::write(snapshot, ch_lance_snapshot_info::default());
        }
    };
    reset();
    ffi_bool_guard(
        error,
        || ch_lance_current_snapshot_impl(dataset, snapshot, cancel, error),
        reset,
    )
}

#[no_mangle]
pub unsafe extern "C" fn ch_lance_export_schema(
    dataset: *mut ch_lance_dataset,
    snapshot: *const ch_lance_snapshot_info,
    schema: *mut FFI_ArrowSchema,
    cancel: *mut ch_lance_cancel_handle,
    error: *mut ch_lance_error,
) -> bool {
    let reset = || {
        if !schema.is_null() {
            ptr::write(schema, FFI_ArrowSchema::empty());
        }
    };
    reset();
    ffi_bool_guard(
        error,
        || ch_lance_export_schema_impl(dataset, snapshot, schema, cancel, error),
        reset,
    )
}

#[no_mangle]
pub unsafe extern "C" fn ch_lance_total_rows(
    dataset: *mut ch_lance_dataset,
    snapshot: *const ch_lance_snapshot_info,
    rows: *mut u64,
    has_value: *mut bool,
    cancel: *mut ch_lance_cancel_handle,
    error: *mut ch_lance_error,
) -> bool {
    let reset = || {
        if !rows.is_null() {
            *rows = 0;
        }
        if !has_value.is_null() {
            *has_value = false;
        }
    };
    reset();
    ffi_bool_guard(
        error,
        || ch_lance_total_rows_impl(dataset, snapshot, rows, has_value, cancel, error),
        reset,
    )
}

#[no_mangle]
pub unsafe extern "C" fn ch_lance_count_rows(
    dataset: *mut ch_lance_dataset,
    snapshot: *const ch_lance_snapshot_info,
    predicate: *const c_char,
    fragment_ids: *const u64,
    fragment_ids_size: usize,
    rows: *mut u64,
    has_value: *mut bool,
    cancel: *mut ch_lance_cancel_handle,
    error: *mut ch_lance_error,
) -> bool {
    let reset = || {
        if !rows.is_null() {
            *rows = 0;
        }
        if !has_value.is_null() {
            *has_value = false;
        }
    };
    reset();
    ffi_bool_guard(
        error,
        || {
            ch_lance_count_rows_impl(
                dataset,
                snapshot,
                predicate,
                fragment_ids,
                fragment_ids_size,
                rows,
                has_value,
                cancel,
                error,
            )
        },
        reset,
    )
}

#[no_mangle]
pub unsafe extern "C" fn ch_lance_total_bytes(
    dataset: *mut ch_lance_dataset,
    bytes: *mut u64,
    has_value: *mut bool,
    error: *mut ch_lance_error,
) -> bool {
    let reset = || {
        if !bytes.is_null() {
            *bytes = 0;
        }
        if !has_value.is_null() {
            *has_value = false;
        }
    };
    reset();
    ffi_bool_guard(
        error,
        || ch_lance_total_bytes_impl(dataset, bytes, has_value, error),
        reset,
    )
}

#[no_mangle]
pub unsafe extern "C" fn ch_lance_list_fragments(
    dataset: *mut ch_lance_dataset,
    snapshot: *const ch_lance_snapshot_info,
    out_list: *mut *mut ch_lance_fragment_info,
    out_size: *mut usize,
    cancel: *mut ch_lance_cancel_handle,
    error: *mut ch_lance_error,
) -> bool {
    let reset = || {
        if !out_list.is_null() {
            *out_list = ptr::null_mut();
        }
        if !out_size.is_null() {
            *out_size = 0;
        }
    };
    reset();
    ffi_bool_guard(
        error,
        || ch_lance_list_fragments_impl(dataset, snapshot, out_list, out_size, cancel, error),
        reset,
    )
}

#[no_mangle]
pub unsafe extern "C" fn ch_lance_free_fragment_list(
    list: *mut ch_lance_fragment_info,
    size: usize,
) {
    ffi_void_guard(|| ch_lance_free_fragment_list_impl(list, size));
}

#[no_mangle]
pub unsafe extern "C" fn ch_lance_plan_scan(
    dataset: *mut ch_lance_dataset,
    options: *const ch_lance_scan_options,
    error: *mut ch_lance_error,
) -> *mut ch_lance_scan {
    ffi_ptr_guard(error, || ch_lance_plan_scan_impl(dataset, options, error))
}

#[no_mangle]
pub unsafe extern "C" fn ch_lance_export_scan_schema(
    scan: *mut ch_lance_scan,
    schema: *mut FFI_ArrowSchema,
    error: *mut ch_lance_error,
) -> bool {
    let reset = || {
        if !schema.is_null() {
            ptr::write(schema, FFI_ArrowSchema::empty());
        }
    };
    reset();
    ffi_bool_guard(
        error,
        || ch_lance_export_scan_schema_impl(scan, schema, error),
        reset,
    )
}

#[no_mangle]
pub unsafe extern "C" fn ch_lance_next_batch(
    scan: *mut ch_lance_scan,
    array: *mut FFI_ArrowArray,
    batch_rows: *mut u64,
    batch_bytes: *mut u64,
    has_batch: *mut bool,
    error: *mut ch_lance_error,
) -> bool {
    let reset = || {
        if !array.is_null() {
            ptr::write(array, FFI_ArrowArray::empty());
        }
        if !batch_rows.is_null() {
            *batch_rows = 0;
        }
        if !batch_bytes.is_null() {
            *batch_bytes = 0;
        }
        if !has_batch.is_null() {
            *has_batch = false;
        }
    };
    reset();
    ffi_bool_guard(
        error,
        || ch_lance_next_batch_impl(scan, array, batch_rows, batch_bytes, has_batch, error),
        reset,
    )
}

#[no_mangle]
pub unsafe extern "C" fn ch_lance_release_batch(scan: *mut ch_lance_scan, batch_bytes: u64) {
    ffi_void_guard(|| ch_lance_release_batch_impl(scan, batch_bytes));
}

#[no_mangle]
pub unsafe extern "C" fn ch_lance_get_scan_stats(
    scan: *const ch_lance_scan,
    out: *mut ch_lance_scan_stats,
) {
    ffi_void_guard(|| ch_lance_get_scan_stats_impl(scan, out));
}

#[no_mangle]
pub unsafe extern "C" fn ch_lance_cancel_scan(scan: *mut ch_lance_scan) {
    ffi_void_guard(|| ch_lance_cancel_scan_impl(scan));
}

#[no_mangle]
pub unsafe extern "C" fn ch_lance_free_scan(scan: *mut ch_lance_scan) {
    ffi_void_guard(|| ch_lance_free_scan_impl(scan));
}

#[no_mangle]
pub unsafe extern "C" fn ch_lance_free_error(error: *mut ch_lance_error) {
    ffi_void_guard(|| {
        maybe_inject_test_panic();
        ch_lance_free_error_impl(error);
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::ffi::from_ffi;
    use arrow_array::ffi::FFI_ArrowArray;
    use arrow_array::types::Int32Type;
    use arrow_array::{
        make_array, Date32Array, Float64Array, Int32Array, ListArray, RecordBatch,
        RecordBatchIterator, StringArray, TimestampMillisecondArray,
    };
    use arrow_schema::{DataType, Field, Schema};
    use std::ptr::addr_of_mut;
    use std::sync::{Arc, Barrier};
    use std::task::{Context, Poll};

    fn dataset_options(uri: &CString) -> ch_lance_dataset_options {
        ch_lance_dataset_options {
            uri: uri.as_ptr(),
            use_s3: false,
            s3_region: ptr::null(),
            s3_endpoint: ptr::null(),
            s3_access_key_id: ptr::null(),
            s3_secret_access_key: ptr::null(),
            s3_session_token: ptr::null(),
            s3_role_arn: ptr::null(),
            s3_role_session_name: ptr::null(),
            s3_use_environment_credentials: false,
            s3_no_sign_request: false,
            s3_allow_http: false,
            s3_virtual_hosted_style_request: false,
            s3_request_timeout_ms: 0,
            s3_connect_timeout_ms: 0,
            s3_ca_certificates_pem: ptr::null(),
            cancel: ptr::null_mut(),
        }
    }

    fn empty_error() -> ch_lance_error {
        ch_lance_error {
            kind: ChLanceErrorKind::None as u32,
            origin: ChLanceErrorOrigin::Unknown as u32,
            message: ptr::null_mut(),
        }
    }

    fn error_message(error: &ch_lance_error) -> String {
        if error.message.is_null() {
            return format!("FFI error kind {} without a message", error.kind);
        }
        unsafe { CStr::from_ptr(error.message) }
            .to_string_lossy()
            .into_owned()
    }

    fn make_batch(values: Vec<i32>) -> RecordBatch {
        let batch = RecordBatch::try_from_iter(vec![(
            "id",
            Arc::new(Int32Array::from(values)) as arrow_array::ArrayRef,
        )])
        .unwrap();
        batch
    }

    fn test_scan_from_stream(
        stream: LanceBatchStream,
        schema: Arc<Schema>,
        queue_capacity: usize,
        queue_bytes: u64,
    ) -> *mut ch_lance_scan {
        let (sender, receiver) = mpsc::channel(queue_capacity);
        let batch_budget = Arc::new(Semaphore::new(queue_capacity));
        let byte_budget = Arc::new(QueueByteBudget::new(queue_bytes));
        let stats = Arc::new(ScanRuntimeStats::default());
        let state = Arc::new(AtomicU32::new(ScanState::Running as u32));
        let cancel = Arc::new(ScanCancel::new());
        let producer = ensure_lance_runtime().unwrap().spawn(run_scan_producer(
            stream,
            Arc::clone(&schema),
            sender,
            Arc::clone(&batch_budget),
            Arc::clone(&byte_budget),
            Arc::clone(&cancel),
            Arc::clone(&stats),
            Arc::clone(&state),
            ChLanceErrorOrigin::Local,
        ));
        Box::into_raw(Box::new(ch_lance_scan {
            receiver: Mutex::new(receiver),
            producer: Mutex::new(Some(producer)),
            origin: ChLanceErrorOrigin::Local,
            cancel,
            schema,
            schema_exported: AtomicBool::new(false),
            batch_budget,
            byte_budget,
            stats,
            state,
        }))
    }

    fn test_scan_from_batches(
        batches: Vec<lance::Result<RecordBatch>>,
        schema: Arc<Schema>,
        queue_capacity: usize,
        queue_bytes: u64,
    ) -> *mut ch_lance_scan {
        test_scan_from_stream(
            Box::pin(futures::stream::iter(batches)),
            schema,
            queue_capacity,
            queue_bytes,
        )
    }

    struct DropTrackedPendingStream {
        dropped: Arc<AtomicBool>,
    }

    impl Stream for DropTrackedPendingStream {
        type Item = lance::Result<RecordBatch>;

        fn poll_next(self: Pin<&mut Self>, _context: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            Poll::Pending
        }
    }

    impl Drop for DropTrackedPendingStream {
        fn drop(&mut self) {
            self.dropped.store(true, Ordering::Release);
        }
    }

    #[test]
    fn producer_reaches_eof_in_order_with_bounded_batch_queue() {
        let batches = (0..8)
            .map(|value| Ok(make_batch(vec![value])))
            .collect::<Vec<_>>();
        let schema = batches[0].as_ref().unwrap().schema();
        let scan = test_scan_from_batches(batches, schema, 1, DEFAULT_QUEUE_BYTES);
        let mut error = empty_error();
        let mut ffi_schema = FFI_ArrowSchema::empty();
        assert!(unsafe {
            ch_lance_export_scan_schema(scan, addr_of_mut!(ffi_schema), addr_of_mut!(error))
        });

        let mut values = Vec::new();
        loop {
            let mut array = FFI_ArrowArray::empty();
            let mut batch_rows = 0;
            let mut batch_bytes = 0;
            let mut has_batch = false;
            assert!(unsafe {
                ch_lance_next_batch(
                    scan,
                    addr_of_mut!(array),
                    addr_of_mut!(batch_rows),
                    addr_of_mut!(batch_bytes),
                    addr_of_mut!(has_batch),
                    addr_of_mut!(error),
                )
            });
            if !has_batch {
                break;
            }

            assert_eq!(batch_rows, 1);
            let data = unsafe { from_ffi(array, &ffi_schema) }.unwrap();
            let batch = StructArray::from(make_array(data).to_data());
            values.push(
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap()
                    .value(0),
            );
            drop(batch);
            unsafe {
                ch_lance_release_batch(scan, batch_bytes);
            }
        }

        assert_eq!(values, (0..8).collect::<Vec<_>>());
        let mut stats = ch_lance_scan_stats::default();
        unsafe {
            ch_lance_get_scan_stats(scan, addr_of_mut!(stats));
        }
        assert_eq!(stats.producer_tasks, 1);
        assert_eq!(stats.producer_eof, 1);
        assert_eq!(stats.producer_error, 0);
        assert_eq!(stats.queue_push_batches, 8);
        assert_eq!(stats.queue_pop_batches, 8);
        assert_eq!(stats.queue_peak_batches, 1);
        assert_eq!(stats.queued_batches, 0);
        assert_eq!(stats.in_flight_batches, 0);

        unsafe {
            ch_lance_free_scan(scan);
        }
    }

    #[test]
    fn producer_reports_only_the_first_immediate_stream_error() {
        let schema = make_batch(vec![1]).schema();
        let scan = test_scan_from_batches(
            vec![Err(lance::Error::Stop), Err(lance::Error::Stop)],
            schema,
            2,
            DEFAULT_QUEUE_BYTES,
        );
        let mut error = empty_error();
        let mut array = FFI_ArrowArray::empty();
        let mut batch_rows = 0;
        let mut batch_bytes = 0;
        let mut has_batch = false;
        assert!(!unsafe {
            ch_lance_next_batch(
                scan,
                addr_of_mut!(array),
                addr_of_mut!(batch_rows),
                addr_of_mut!(batch_bytes),
                addr_of_mut!(has_batch),
                addr_of_mut!(error),
            )
        });
        assert_ne!(error.kind, ChLanceErrorKind::None as u32);
        assert!(error_message(&error).contains("Cannot read Lance record batch"));
        unsafe {
            ch_lance_free_error(addr_of_mut!(error));
        }

        assert!(unsafe {
            ch_lance_next_batch(
                scan,
                addr_of_mut!(array),
                addr_of_mut!(batch_rows),
                addr_of_mut!(batch_bytes),
                addr_of_mut!(has_batch),
                addr_of_mut!(error),
            )
        });
        assert!(!has_batch);
        let mut stats = ch_lance_scan_stats::default();
        unsafe {
            ch_lance_get_scan_stats(scan, addr_of_mut!(stats));
        }
        assert_eq!(stats.producer_error, 1);
        assert_eq!(stats.producer_eof, 0);
        unsafe {
            ch_lance_free_scan(scan);
        }
    }

    #[test]
    fn producer_panic_after_batch_fails_scan() {
        let batch = make_batch(vec![1, 2]);
        let schema = batch.schema();
        let stream = futures::stream::iter(vec![Ok(batch)]).chain(futures::stream::poll_fn(
            |_context| -> Poll<Option<lance::Result<RecordBatch>>> {
                panic!("simulated Lance task failure")
            },
        ));
        let scan = test_scan_from_stream(Box::pin(stream), schema, 2, DEFAULT_QUEUE_BYTES);
        let mut error = empty_error();
        let mut array = FFI_ArrowArray::empty();
        let mut batch_rows = 0;
        let mut batch_bytes = 0;
        let mut has_batch = false;
        assert!(unsafe {
            ch_lance_next_batch(
                scan,
                addr_of_mut!(array),
                addr_of_mut!(batch_rows),
                addr_of_mut!(batch_bytes),
                addr_of_mut!(has_batch),
                addr_of_mut!(error),
            )
        });
        assert!(has_batch);
        assert_eq!(batch_rows, 2);
        drop(array);
        unsafe {
            ch_lance_release_batch(scan, batch_bytes);
        }

        let mut array = FFI_ArrowArray::empty();
        assert!(!unsafe {
            ch_lance_next_batch(
                scan,
                addr_of_mut!(array),
                addr_of_mut!(batch_rows),
                addr_of_mut!(batch_bytes),
                addr_of_mut!(has_batch),
                addr_of_mut!(error),
            )
        });
        assert!(!has_batch);
        assert_eq!(error.kind, ChLanceErrorKind::Internal as u32);
        assert!(error_message(&error).contains("simulated Lance task failure"));
        unsafe {
            ch_lance_free_error(addr_of_mut!(error));
        }

        let mut stats = ch_lance_scan_stats::default();
        unsafe {
            ch_lance_get_scan_stats(scan, addr_of_mut!(stats));
        }
        assert_eq!(stats.producer_error, 1);
        assert_eq!(stats.producer_eof, 0);
        unsafe {
            ch_lance_free_scan(scan);
        }
    }

    #[test]
    fn producer_rejects_batch_schema_mismatch_before_queueing() {
        let planned_schema = make_batch(vec![1]).schema();
        let mismatched_batch = RecordBatch::try_from_iter(vec![(
            "other",
            Arc::new(Int32Array::from(vec![2])) as arrow_array::ArrayRef,
        )])
        .unwrap();
        let scan = test_scan_from_batches(
            vec![Ok(mismatched_batch)],
            planned_schema,
            2,
            DEFAULT_QUEUE_BYTES,
        );
        let mut error = empty_error();
        let mut array = FFI_ArrowArray::empty();
        let mut batch_rows = 0;
        let mut batch_bytes = 0;
        let mut has_batch = false;
        assert!(!unsafe {
            ch_lance_next_batch(
                scan,
                addr_of_mut!(array),
                addr_of_mut!(batch_rows),
                addr_of_mut!(batch_bytes),
                addr_of_mut!(has_batch),
                addr_of_mut!(error),
            )
        });
        assert!(!has_batch);
        assert_eq!(error.kind, ChLanceErrorKind::CorruptData as u32);
        assert!(error_message(&error).contains("differs from the planned scan schema"));
        unsafe {
            ch_lance_free_error(addr_of_mut!(error));
        }

        let mut stats = ch_lance_scan_stats::default();
        unsafe {
            ch_lance_get_scan_stats(scan, addr_of_mut!(stats));
        }
        assert_eq!(stats.producer_error, 1);
        assert_eq!(stats.queue_push_batches, 0);
        unsafe {
            ch_lance_free_scan(scan);
        }
    }

    #[test]
    fn queue_byte_capacity_is_hard_and_tracks_nested_string_batches() {
        let nested = ListArray::from_iter_primitive::<Int32Type, _, _>([
            Some(vec![Some(1), Some(2), Some(3)]),
            None,
            Some(vec![Some(4)]),
        ]);
        let batch = RecordBatch::try_from_iter(vec![
            (
                "name",
                Arc::new(StringArray::from(vec![
                    Some("wide-string-value"),
                    None,
                    Some("tail"),
                ])) as arrow_array::ArrayRef,
            ),
            ("nested", Arc::new(nested) as arrow_array::ArrayRef),
        ])
        .unwrap();
        let expected_bytes = u64::try_from(batch.get_array_memory_size()).unwrap();
        assert!(expected_bytes > 0);
        let schema = batch.schema();
        let scan = test_scan_from_batches(
            vec![Ok(batch.clone()), Ok(batch)],
            schema,
            4,
            expected_bytes,
        );
        let mut error = empty_error();
        let mut ffi_schema = FFI_ArrowSchema::empty();
        assert!(unsafe {
            ch_lance_export_scan_schema(scan, addr_of_mut!(ffi_schema), addr_of_mut!(error))
        });

        for _ in 0..2 {
            let mut array = FFI_ArrowArray::empty();
            let mut batch_rows = 0;
            let mut batch_bytes = 0;
            let mut has_batch = false;
            assert!(unsafe {
                ch_lance_next_batch(
                    scan,
                    addr_of_mut!(array),
                    addr_of_mut!(batch_rows),
                    addr_of_mut!(batch_bytes),
                    addr_of_mut!(has_batch),
                    addr_of_mut!(error),
                )
            });
            assert!(has_batch);
            assert_eq!(batch_rows, 3);
            assert_eq!(batch_bytes, expected_bytes);
            drop(unsafe { from_ffi(array, &ffi_schema) }.unwrap());
            unsafe {
                ch_lance_release_batch(scan, batch_bytes);
            }
        }

        let mut array = FFI_ArrowArray::empty();
        let mut batch_rows = 0;
        let mut batch_bytes = 0;
        let mut has_batch = false;
        assert!(unsafe {
            ch_lance_next_batch(
                scan,
                addr_of_mut!(array),
                addr_of_mut!(batch_rows),
                addr_of_mut!(batch_bytes),
                addr_of_mut!(has_batch),
                addr_of_mut!(error),
            )
        });
        assert!(!has_batch);
        let mut stats = ch_lance_scan_stats::default();
        unsafe {
            ch_lance_get_scan_stats(scan, addr_of_mut!(stats));
        }
        assert_eq!(stats.queue_peak_bytes, expected_bytes);
        assert_eq!(stats.queued_bytes, 0);
        assert_eq!(stats.in_flight_bytes, 0);
        unsafe {
            ch_lance_free_scan(scan);
        }

        let oversized = make_batch(vec![1, 2, 3]);
        let oversized_bytes = u64::try_from(oversized.get_array_memory_size()).unwrap();
        let oversized_scan = test_scan_from_batches(
            vec![Ok(oversized.clone())],
            oversized.schema(),
            1,
            oversized_bytes - 1,
        );
        assert!(!unsafe {
            ch_lance_next_batch(
                oversized_scan,
                addr_of_mut!(array),
                addr_of_mut!(batch_rows),
                addr_of_mut!(batch_bytes),
                addr_of_mut!(has_batch),
                addr_of_mut!(error),
            )
        });
        assert!(error_message(&error).contains("exceeds queue byte limit"));
        unsafe {
            ch_lance_free_error(addr_of_mut!(error));
            ch_lance_free_scan(oversized_scan);
        }
    }

    #[test]
    fn cancelling_a_full_queue_wakes_the_producer() {
        let yielded = Arc::new(AtomicU64::new(0));
        let yielded_notify = Arc::new(Notify::new());
        let yielded_for_stream = Arc::clone(&yielded);
        let notify_for_stream = Arc::clone(&yielded_notify);
        let stream = futures::stream::iter(vec![
            Ok(make_batch(vec![1])),
            Ok(make_batch(vec![2])),
            Ok(make_batch(vec![3])),
        ])
        .inspect(move |_| {
            yielded_for_stream.fetch_add(1, Ordering::Release);
            notify_for_stream.notify_waiters();
        });
        let schema = make_batch(vec![0]).schema();
        let scan = test_scan_from_stream(Box::pin(stream), schema, 1, DEFAULT_QUEUE_BYTES);
        let stats = unsafe { Arc::clone(&(*scan).stats) };

        block_on_lance(async {
            loop {
                let notified = yielded_notify.notified();
                if yielded.load(Ordering::Acquire) >= 2 {
                    break;
                }
                notified.await;
            }
        })
        .unwrap();
        unsafe {
            ch_lance_cancel_scan(scan);
            ch_lance_free_scan(scan);
        }
        assert_eq!(stats.producer_cancel.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn cancelling_wakes_a_waiting_receiver_without_sleep() {
        let (sender, mut receiver) = mpsc::channel(1);
        let cancel = Arc::new(ScanCancel::new());
        let ready = Arc::new(Notify::new());
        block_on_lance(async {
            let cancel_for_task = Arc::clone(&cancel);
            let ready_for_task = Arc::clone(&ready);
            let task = tokio::spawn(async move {
                ready_for_task.notify_one();
                receive_message(&mut receiver, cancel_for_task.as_ref()).await
            });
            ready.notified().await;
            cancel.cancel();
            match task.await.unwrap() {
                Err(error) => assert_eq!(error.kind, ChLanceErrorKind::Cancelled),
                Ok(_) => panic!("waiting receiver unexpectedly completed without cancellation"),
            }
        })
        .unwrap();
        drop(sender);
    }

    #[test]
    fn freeing_scan_stops_and_drops_pending_producer() {
        let dropped = Arc::new(AtomicBool::new(false));
        let stream = DropTrackedPendingStream {
            dropped: Arc::clone(&dropped),
        };
        let scan = test_scan_from_stream(
            Box::pin(stream),
            make_batch(vec![0]).schema(),
            1,
            DEFAULT_QUEUE_BYTES,
        );
        unsafe {
            ch_lance_free_scan(scan);
        }
        assert!(dropped.load(Ordering::Acquire));
    }

    #[test]
    fn batch_ownership_and_schema_export_are_accounted_once() {
        let batch = make_batch(vec![1, 2, 3]);
        let scan = test_scan_from_batches(
            vec![Ok(batch.clone())],
            batch.schema(),
            1,
            DEFAULT_QUEUE_BYTES,
        );
        let mut error = empty_error();
        let mut ffi_schema = FFI_ArrowSchema::empty();
        assert!(unsafe {
            ch_lance_export_scan_schema(scan, addr_of_mut!(ffi_schema), addr_of_mut!(error))
        });
        let mut duplicate_schema = FFI_ArrowSchema::empty();
        assert!(!unsafe {
            ch_lance_export_scan_schema(scan, addr_of_mut!(duplicate_schema), addr_of_mut!(error))
        });
        assert_eq!(error.kind, ChLanceErrorKind::InvalidArgument as u32);
        unsafe {
            ch_lance_free_error(addr_of_mut!(error));
        }

        let mut array = FFI_ArrowArray::empty();
        let mut batch_rows = 0;
        let mut batch_bytes = 0;
        let mut has_batch = false;
        assert!(unsafe {
            ch_lance_next_batch(
                scan,
                addr_of_mut!(array),
                addr_of_mut!(batch_rows),
                addr_of_mut!(batch_bytes),
                addr_of_mut!(has_batch),
                addr_of_mut!(error),
            )
        });
        assert!(has_batch);
        let mut stats = ch_lance_scan_stats::default();
        unsafe {
            ch_lance_get_scan_stats(scan, addr_of_mut!(stats));
        }
        assert_eq!(stats.schema_exports, 1);
        assert_eq!(stats.in_flight_batches, 1);
        assert_eq!(stats.in_flight_bytes, batch_bytes);
        // The batch keeps its share of the queue limits while the consumer holds it: the only permit of the
        // queue is taken and the bytes of the batch are reserved, although the queue itself is empty.
        let queue_limits = |scan: *mut ch_lance_scan| {
            let scan = unsafe { &*scan };
            (
                scan.batch_budget.available_permits(),
                *scan.byte_budget.queued.lock().unwrap(),
            )
        };
        assert_eq!(stats.queued_batches, 0);
        assert_eq!(queue_limits(scan), (0, batch_bytes));

        drop(unsafe { from_ffi(array, &ffi_schema) }.unwrap());
        unsafe {
            ch_lance_release_batch(scan, batch_bytes);
            ch_lance_get_scan_stats(scan, addr_of_mut!(stats));
        }
        assert_eq!(stats.in_flight_batches, 0);
        assert_eq!(stats.in_flight_bytes, 0);
        assert_eq!(queue_limits(scan), (1, 0));
        unsafe {
            ch_lance_free_scan(scan);
        }
    }

    #[test]
    fn concurrent_consumers_never_duplicate_batches() {
        const BATCHES: i32 = 64;
        const CONSUMERS: usize = 4;
        let batches = (0..BATCHES)
            .map(|value| Ok(make_batch(vec![value])))
            .collect::<Vec<_>>();
        let schema = batches[0].as_ref().unwrap().schema();
        let scan = test_scan_from_batches(batches, schema, 4, DEFAULT_QUEUE_BYTES);
        let mut error = empty_error();
        let mut ffi_schema = FFI_ArrowSchema::empty();
        assert!(unsafe {
            ch_lance_export_scan_schema(scan, addr_of_mut!(ffi_schema), addr_of_mut!(error))
        });

        let barrier = Arc::new(Barrier::new(CONSUMERS));
        let scan_address = scan as usize;
        let schema_address = addr_of_mut!(ffi_schema) as usize;
        let threads = (0..CONSUMERS)
            .map(|_| {
                let barrier = Arc::clone(&barrier);
                std::thread::spawn(move || {
                    let scan = scan_address as *mut ch_lance_scan;
                    let schema = schema_address as *const FFI_ArrowSchema;
                    let mut error = empty_error();
                    let mut values = Vec::new();
                    barrier.wait();
                    loop {
                        let mut array = FFI_ArrowArray::empty();
                        let mut batch_rows = 0;
                        let mut batch_bytes = 0;
                        let mut has_batch = false;
                        let ok = unsafe {
                            ch_lance_next_batch(
                                scan,
                                addr_of_mut!(array),
                                addr_of_mut!(batch_rows),
                                addr_of_mut!(batch_bytes),
                                addr_of_mut!(has_batch),
                                addr_of_mut!(error),
                            )
                        };
                        assert!(ok, "{}", error_message(&error));
                        if !has_batch {
                            break;
                        }
                        assert_eq!(batch_rows, 1);
                        let data = unsafe { from_ffi(array, &*schema) }.unwrap();
                        let batch = StructArray::from(make_array(data).to_data());
                        values.push(
                            batch
                                .column(0)
                                .as_any()
                                .downcast_ref::<Int32Array>()
                                .unwrap()
                                .value(0),
                        );
                        drop(batch);
                        unsafe {
                            ch_lance_release_batch(scan, batch_bytes);
                        }
                    }
                    values
                })
            })
            .collect::<Vec<_>>();

        let mut values = threads
            .into_iter()
            .flat_map(|thread| thread.join().unwrap())
            .collect::<Vec<_>>();
        values.sort_unstable();
        assert_eq!(values, (0..BATCHES).collect::<Vec<_>>());
        let mut stats = ch_lance_scan_stats::default();
        unsafe {
            ch_lance_get_scan_stats(scan, addr_of_mut!(stats));
        }
        assert_eq!(stats.queue_pop_batches, BATCHES as u64);
        assert_eq!(stats.in_flight_batches, 0);
        unsafe {
            ch_lance_free_scan(scan);
        }
    }

    fn write_test_dataset() -> tempfile::TempDir {
        let dir = tempfile::tempdir().unwrap();
        let batch = make_batch(vec![1, 2, 3]);
        let schema = batch.schema();
        let reader = RecordBatchIterator::new(vec![Ok(batch)].into_iter(), schema);
        Runtime::new()
            .unwrap()
            .block_on(Dataset::write(reader, dir.path().to_str().unwrap(), None))
            .unwrap();
        dir
    }

    fn write_empty_dataset() -> tempfile::TempDir {
        let dir = tempfile::tempdir().unwrap();
        let batch = make_batch(Vec::new());
        let schema = batch.schema();
        let reader = RecordBatchIterator::new(vec![Ok(batch)].into_iter(), schema);
        Runtime::new()
            .unwrap()
            .block_on(Dataset::write(reader, dir.path().to_str().unwrap(), None))
            .unwrap();
        dir
    }

    fn make_pushdown_batch() -> RecordBatch {
        RecordBatch::try_from_iter(vec![
            (
                "id",
                Arc::new(Int32Array::from(vec![1, 2, 3, 4, 5])) as arrow_array::ArrayRef,
            ),
            (
                "name",
                Arc::new(StringArray::from(vec!["a", "quote'd", "x", "b", "x"]))
                    as arrow_array::ArrayRef,
            ),
            (
                "score",
                Arc::new(Float64Array::from(vec![
                    Some(1.0),
                    None,
                    Some(3.0),
                    Some(4.0),
                    None,
                ])) as arrow_array::ArrayRef,
            ),
            (
                "event_date",
                Arc::new(Date32Array::from(vec![19723, 19724, 19725, 19726, 19727]))
                    as arrow_array::ArrayRef,
            ),
            (
                "event_time",
                Arc::new(TimestampMillisecondArray::from(vec![
                    1_704_067_200_000,
                    1_704_164_645_123,
                    1_704_240_000_000,
                    1_704_326_400_000,
                    1_704_412_800_000,
                ])) as arrow_array::ArrayRef,
            ),
        ])
        .unwrap()
    }

    fn write_pushdown_dataset() -> tempfile::TempDir {
        let dir = tempfile::tempdir().unwrap();
        let batch = make_pushdown_batch();
        let schema = batch.schema();
        let reader = RecordBatchIterator::new(vec![Ok(batch)].into_iter(), schema);
        Runtime::new()
            .unwrap()
            .block_on(Dataset::write(reader, dir.path().to_str().unwrap(), None))
            .unwrap();
        dir
    }

    fn scan_row_count(
        dataset: *mut ch_lance_dataset,
        snapshot: ch_lance_snapshot_info,
        projection: &[CString],
        predicate: &CString,
        error: *mut ch_lance_error,
    ) -> usize {
        let projection_ptrs = projection
            .iter()
            .map(|value| value.as_ptr())
            .collect::<Vec<_>>();
        let scan_options = ch_lance_scan_options {
            snapshot,
            projection: ch_lance_string_list {
                values: projection_ptrs.as_ptr(),
                size: projection_ptrs.len(),
            },
            predicate: predicate.as_ptr(),
            need_only_count: false,
            max_block_size: 1024,
            limit: 0,
            cancel: ptr::null_mut(),
            scan_unordered: false,
            fragment_readahead: 0,
            batch_readahead: 0,
            io_buffer_size: 0,
            fragment_ids: ptr::null(),
            fragment_ids_size: 0,
            queue_capacity: 0,
            queue_bytes: 0,
        };
        let scan = unsafe { ch_lance_plan_scan(dataset, &scan_options, error) };
        assert!(!scan.is_null());

        let mut schema = FFI_ArrowSchema::empty();
        assert!(unsafe { ch_lance_export_scan_schema(scan, addr_of_mut!(schema), error) });
        let mut rows = 0;
        loop {
            let mut array = FFI_ArrowArray::empty();
            let mut batch_rows = 0;
            let mut batch_bytes = 0;
            let mut has_batch = false;
            assert!(unsafe {
                ch_lance_next_batch(
                    scan,
                    addr_of_mut!(array),
                    addr_of_mut!(batch_rows),
                    addr_of_mut!(batch_bytes),
                    addr_of_mut!(has_batch),
                    error,
                )
            });
            if !has_batch {
                break;
            }
            let struct_data = unsafe { from_ffi(array, &schema) }.unwrap();
            let batch = StructArray::from(make_array(struct_data).to_data());
            assert_eq!(batch_rows as usize, batch.len());
            rows += batch.len();
            drop(batch);
            unsafe {
                ch_lance_release_batch(scan, batch_bytes);
            }
        }
        unsafe {
            ch_lance_free_scan(scan);
        }
        rows
    }

    fn scan_rows_with_options(
        dataset: *mut ch_lance_dataset,
        snapshot: ch_lance_snapshot_info,
        scan_unordered: bool,
        fragment_readahead: u32,
        batch_readahead: u32,
        fragment_ids: Option<&[u64]>,
        error: *mut ch_lance_error,
    ) -> usize {
        let column = CString::new("id").unwrap();
        let projection_values = [column.as_ptr()];
        let scan_options = ch_lance_scan_options {
            snapshot,
            projection: ch_lance_string_list {
                values: projection_values.as_ptr(),
                size: projection_values.len(),
            },
            predicate: ptr::null(),
            need_only_count: false,
            max_block_size: 1024,
            limit: 0,
            cancel: ptr::null_mut(),
            scan_unordered,
            fragment_readahead,
            batch_readahead,
            io_buffer_size: 0,
            fragment_ids: fragment_ids.map(|ids| ids.as_ptr()).unwrap_or(ptr::null()),
            fragment_ids_size: fragment_ids.map(|ids| ids.len()).unwrap_or(0),
            queue_capacity: 0,
            queue_bytes: 0,
        };
        let scan = unsafe { ch_lance_plan_scan(dataset, &scan_options, error) };
        assert!(!scan.is_null(), "plan_scan failed");
        let mut schema = FFI_ArrowSchema::empty();
        assert!(unsafe { ch_lance_export_scan_schema(scan, addr_of_mut!(schema), error) });
        let mut rows = 0;
        loop {
            let mut array = FFI_ArrowArray::empty();
            let mut batch_rows = 0;
            let mut batch_bytes = 0;
            let mut has_batch = false;
            assert!(unsafe {
                ch_lance_next_batch(
                    scan,
                    addr_of_mut!(array),
                    addr_of_mut!(batch_rows),
                    addr_of_mut!(batch_bytes),
                    addr_of_mut!(has_batch),
                    error,
                )
            });
            if !has_batch {
                break;
            }
            let struct_data = unsafe { from_ffi(array, &schema) }.unwrap();
            let batch = StructArray::from(make_array(struct_data).to_data());
            assert_eq!(batch_rows as usize, batch.len());
            rows += batch.len();
            drop(batch);
            unsafe {
                ch_lance_release_batch(scan, batch_bytes);
            }
        }
        unsafe {
            ch_lance_free_scan(scan);
        }
        rows
    }

    #[test]
    fn ffi_unordered_scan_with_fragment_readahead_preserves_row_count() {
        let dir = write_test_dataset();
        let uri = CString::new(dir.path().to_str().unwrap()).unwrap();
        let options = dataset_options(&uri);
        let mut error = empty_error();

        let dataset = unsafe { ch_lance_open_dataset(&options, addr_of_mut!(error)) };
        assert!(!dataset.is_null());

        let mut snapshot = ch_lance_snapshot_info::default();
        assert!(unsafe {
            ch_lance_current_snapshot(
                dataset,
                addr_of_mut!(snapshot),
                ptr::null_mut(),
                addr_of_mut!(error),
            )
        });

        let ordered_rows =
            scan_rows_with_options(dataset, snapshot, false, 0, 0, None, addr_of_mut!(error));
        let unordered_rows =
            scan_rows_with_options(dataset, snapshot, true, 4, 2, None, addr_of_mut!(error));
        assert_eq!(ordered_rows, 3);
        assert_eq!(unordered_rows, ordered_rows);

        unsafe {
            ch_lance_free_dataset(dataset);
        }
    }

    fn write_multi_fragment_dataset() -> tempfile::TempDir {
        use lance::dataset::WriteParams;
        let dir = tempfile::tempdir().unwrap();
        // 6 rows with max_rows_per_file=2 → expect 3 fragments.
        let batch = make_batch(vec![1, 2, 3, 4, 5, 6]);
        let schema = batch.schema();
        let reader = RecordBatchIterator::new(vec![Ok(batch)].into_iter(), schema);
        let params = WriteParams {
            max_rows_per_file: 2,
            ..Default::default()
        };
        Runtime::new()
            .unwrap()
            .block_on(Dataset::write(
                reader,
                dir.path().to_str().unwrap(),
                Some(params),
            ))
            .unwrap();
        dir
    }

    #[test]
    fn ffi_list_fragments_and_subset_scan() {
        let dir = write_multi_fragment_dataset();
        let uri = CString::new(dir.path().to_str().unwrap()).unwrap();
        let options = dataset_options(&uri);
        let mut error = empty_error();

        let dataset = unsafe { ch_lance_open_dataset(&options, addr_of_mut!(error)) };
        assert!(!dataset.is_null());

        let mut snapshot = ch_lance_snapshot_info::default();
        assert!(unsafe {
            ch_lance_current_snapshot(
                dataset,
                addr_of_mut!(snapshot),
                ptr::null_mut(),
                addr_of_mut!(error),
            )
        });

        let mut list: *mut ch_lance_fragment_info = ptr::null_mut();
        let mut size: usize = 0;
        assert!(unsafe {
            ch_lance_list_fragments(
                dataset,
                &snapshot,
                addr_of_mut!(list),
                addr_of_mut!(size),
                ptr::null_mut(),
                addr_of_mut!(error),
            )
        });
        assert!(size >= 2, "expected multi-fragment dataset, got {}", size);
        assert!(!list.is_null());

        let infos = unsafe { std::slice::from_raw_parts(list, size) };
        let total_rows: u64 = infos
            .iter()
            .map(|info| {
                assert_ne!(info.num_rows, u64::MAX);
                info.num_rows
            })
            .sum();
        assert_eq!(total_rows, 6);

        let all_ids: Vec<u64> = infos.iter().map(|info| info.id).collect();
        let full_rows =
            scan_rows_with_options(dataset, snapshot, false, 0, 0, None, addr_of_mut!(error));
        assert_eq!(full_rows, 6);

        let first = [all_ids[0]];
        let first_rows = scan_rows_with_options(
            dataset,
            snapshot,
            false,
            0,
            0,
            Some(&first),
            addr_of_mut!(error),
        );
        assert!(first_rows > 0 && first_rows < full_rows);

        let rest = &all_ids[1..];
        let rest_rows = scan_rows_with_options(
            dataset,
            snapshot,
            false,
            0,
            0,
            Some(rest),
            addr_of_mut!(error),
        );
        assert_eq!(first_rows + rest_rows, full_rows);

        let mut first_count = 0;
        let mut has_first_count = false;
        let count_ok = unsafe {
            ch_lance_count_rows(
                dataset,
                &snapshot,
                ptr::null(),
                first.as_ptr(),
                first.len(),
                addr_of_mut!(first_count),
                addr_of_mut!(has_first_count),
                ptr::null_mut(),
                addr_of_mut!(error),
            )
        };
        assert!(count_ok, "{}", error_message(&error));
        assert!(has_first_count);
        assert_eq!(first_count as usize, first_rows);

        let predicate = CString::new("id <= 4").unwrap();
        let mut rest_count = 0;
        let mut has_rest_count = false;
        let count_ok = unsafe {
            ch_lance_count_rows(
                dataset,
                &snapshot,
                predicate.as_ptr(),
                rest.as_ptr(),
                rest.len(),
                addr_of_mut!(rest_count),
                addr_of_mut!(has_rest_count),
                ptr::null_mut(),
                addr_of_mut!(error),
            )
        };
        assert!(count_ok, "{}", error_message(&error));
        assert!(has_rest_count);
        assert_eq!(rest_count, 2);

        // Missing fragment id → InvalidArgument.
        let missing = [u64::MAX];
        let column = CString::new("id").unwrap();
        let projection_values = [column.as_ptr()];
        let bad_options = ch_lance_scan_options {
            snapshot,
            projection: ch_lance_string_list {
                values: projection_values.as_ptr(),
                size: projection_values.len(),
            },
            predicate: ptr::null(),
            need_only_count: false,
            max_block_size: 1024,
            limit: 0,
            cancel: ptr::null_mut(),
            scan_unordered: false,
            fragment_readahead: 0,
            batch_readahead: 0,
            io_buffer_size: 0,
            fragment_ids: missing.as_ptr(),
            fragment_ids_size: missing.len(),
            queue_capacity: 0,
            queue_bytes: 0,
        };
        let bad_scan = unsafe { ch_lance_plan_scan(dataset, &bad_options, addr_of_mut!(error)) };
        assert!(bad_scan.is_null());
        assert_eq!(error.kind, ChLanceErrorKind::InvalidArgument as u32);
        unsafe { ch_lance_free_error(addr_of_mut!(error)) };

        // Bad version → VersionNotFound.
        let mut missing_snapshot = snapshot;
        missing_snapshot.version += 1_000_000;
        let mut bad_list: *mut ch_lance_fragment_info = ptr::null_mut();
        let mut bad_size: usize = 0;
        assert!(!unsafe {
            ch_lance_list_fragments(
                dataset,
                &missing_snapshot,
                addr_of_mut!(bad_list),
                addr_of_mut!(bad_size),
                ptr::null_mut(),
                addr_of_mut!(error),
            )
        });
        assert_eq!(error.kind, ChLanceErrorKind::VersionNotFound as u32);
        unsafe { ch_lance_free_error(addr_of_mut!(error)) };

        // Cancel list.
        let cancel = unsafe { ch_lance_cancel_handle_create() };
        unsafe { ch_lance_cancel_handle_cancel(cancel) };
        assert!(!unsafe {
            ch_lance_list_fragments(
                dataset,
                &snapshot,
                addr_of_mut!(bad_list),
                addr_of_mut!(bad_size),
                cancel,
                addr_of_mut!(error),
            )
        });
        assert_eq!(error.kind, ChLanceErrorKind::Cancelled as u32);
        unsafe {
            ch_lance_free_error(addr_of_mut!(error));
            ch_lance_cancel_handle_free(cancel);
            ch_lance_free_fragment_list(list, size);
            ch_lance_free_dataset(dataset);
        }
    }

    #[test]
    fn ffi_open_schema_and_scan_local_dataset() {
        let dir = write_test_dataset();
        let uri = CString::new(dir.path().to_str().unwrap()).unwrap();
        let options = dataset_options(&uri);
        let mut error = empty_error();

        let dataset = unsafe { ch_lance_open_dataset(&options, addr_of_mut!(error)) };
        assert!(!dataset.is_null());

        let mut snapshot = ch_lance_snapshot_info::default();
        assert!(unsafe {
            ch_lance_current_snapshot(
                dataset,
                addr_of_mut!(snapshot),
                ptr::null_mut(),
                addr_of_mut!(error),
            )
        });
        assert!(snapshot.version > 0);

        let mut schema = FFI_ArrowSchema::empty();
        assert!(unsafe {
            ch_lance_export_schema(
                dataset,
                &snapshot,
                addr_of_mut!(schema),
                ptr::null_mut(),
                addr_of_mut!(error),
            )
        });

        let cancel = unsafe { ch_lance_cancel_handle_create() };
        unsafe { ch_lance_cancel_handle_cancel(cancel) };
        let mut cancelled_schema = FFI_ArrowSchema::empty();
        assert!(!unsafe {
            ch_lance_export_schema(
                dataset,
                &snapshot,
                addr_of_mut!(cancelled_schema),
                cancel,
                addr_of_mut!(error),
            )
        });
        assert_eq!(error.kind, ChLanceErrorKind::Cancelled as u32);
        unsafe {
            ch_lance_free_error(addr_of_mut!(error));
            ch_lance_cancel_handle_free(cancel);
        }

        let column = CString::new("id").unwrap();
        let projection_values = [column.as_ptr()];
        let predicate = CString::new("id = 2").unwrap();
        let scan_options = ch_lance_scan_options {
            snapshot,
            projection: ch_lance_string_list {
                values: projection_values.as_ptr(),
                size: projection_values.len(),
            },
            predicate: predicate.as_ptr(),
            need_only_count: false,
            max_block_size: 1024,
            limit: 0,
            cancel: ptr::null_mut(),
            scan_unordered: false,
            fragment_readahead: 0,
            batch_readahead: 0,
            io_buffer_size: 0,
            fragment_ids: ptr::null(),
            fragment_ids_size: 0,
            queue_capacity: 0,
            queue_bytes: 0,
        };
        let scan = unsafe { ch_lance_plan_scan(dataset, &scan_options, addr_of_mut!(error)) };
        assert!(!scan.is_null());

        let mut batch_schema = FFI_ArrowSchema::empty();
        assert!(unsafe {
            ch_lance_export_scan_schema(scan, addr_of_mut!(batch_schema), addr_of_mut!(error))
        });
        let mut array = FFI_ArrowArray::empty();
        let mut batch_rows = 0;
        let mut batch_bytes = 0;
        let mut has_batch = false;
        assert!(unsafe {
            ch_lance_next_batch(
                scan,
                addr_of_mut!(array),
                addr_of_mut!(batch_rows),
                addr_of_mut!(batch_bytes),
                addr_of_mut!(has_batch),
                addr_of_mut!(error),
            )
        });
        assert!(has_batch);

        let struct_data = unsafe { from_ffi(array, &batch_schema) }.unwrap();
        let struct_array = StructArray::from(make_array(struct_data).to_data());
        assert_eq!(struct_array.len(), 1);
        assert_eq!(batch_rows, 1);
        drop(struct_array);

        unsafe {
            ch_lance_release_batch(scan, batch_bytes);
            ch_lance_free_scan(scan);
            ch_lance_free_dataset(dataset);
        }
    }

    fn plan_full_scan(
        dataset: *mut ch_lance_dataset,
        snapshot: ch_lance_snapshot_info,
        error: *mut ch_lance_error,
    ) -> *mut ch_lance_scan {
        let column = CString::new("id").unwrap();
        let projection_values = [column.as_ptr()];
        let scan_options = ch_lance_scan_options {
            snapshot,
            projection: ch_lance_string_list {
                values: projection_values.as_ptr(),
                size: projection_values.len(),
            },
            predicate: ptr::null(),
            need_only_count: false,
            max_block_size: 1,
            limit: 0,
            cancel: ptr::null_mut(),
            scan_unordered: false,
            fragment_readahead: 0,
            batch_readahead: 0,
            io_buffer_size: 0,
            fragment_ids: ptr::null(),
            fragment_ids_size: 0,
            queue_capacity: 0,
            queue_bytes: 0,
        };
        let scan = unsafe { ch_lance_plan_scan(dataset, &scan_options, error) };
        assert!(!scan.is_null());
        scan
    }

    #[test]
    fn ffi_cancel_before_next_returns_cancelled() {
        let dir = write_test_dataset();
        let uri = CString::new(dir.path().to_str().unwrap()).unwrap();
        let options = dataset_options(&uri);
        let mut error = empty_error();

        let dataset = unsafe { ch_lance_open_dataset(&options, addr_of_mut!(error)) };
        assert!(!dataset.is_null());
        let mut snapshot = ch_lance_snapshot_info::default();
        assert!(unsafe {
            ch_lance_current_snapshot(
                dataset,
                addr_of_mut!(snapshot),
                ptr::null_mut(),
                addr_of_mut!(error),
            )
        });

        let scan = plan_full_scan(dataset, snapshot, addr_of_mut!(error));
        unsafe { ch_lance_cancel_scan(scan) };

        let mut array = FFI_ArrowArray::empty();
        let mut batch_rows = 0;
        let mut batch_bytes = 0;
        let mut has_batch = false;
        let ok = unsafe {
            ch_lance_next_batch(
                scan,
                addr_of_mut!(array),
                addr_of_mut!(batch_rows),
                addr_of_mut!(batch_bytes),
                addr_of_mut!(has_batch),
                addr_of_mut!(error),
            )
        };
        assert!(!ok);
        assert!(!has_batch);
        assert_eq!(error.kind, ChLanceErrorKind::Cancelled as u32);
        unsafe {
            ch_lance_free_error(addr_of_mut!(error));
            ch_lance_free_scan(scan);
            ch_lance_free_dataset(dataset);
        }
    }

    #[test]
    fn ffi_cancel_after_partial_scan_returns_cancelled() {
        let dir = write_test_dataset();
        let uri = CString::new(dir.path().to_str().unwrap()).unwrap();
        let options = dataset_options(&uri);
        let mut error = empty_error();

        let dataset = unsafe { ch_lance_open_dataset(&options, addr_of_mut!(error)) };
        assert!(!dataset.is_null());
        let mut snapshot = ch_lance_snapshot_info::default();
        assert!(unsafe {
            ch_lance_current_snapshot(
                dataset,
                addr_of_mut!(snapshot),
                ptr::null_mut(),
                addr_of_mut!(error),
            )
        });

        let scan = plan_full_scan(dataset, snapshot, addr_of_mut!(error));

        let mut batch_schema = FFI_ArrowSchema::empty();
        assert!(unsafe {
            ch_lance_export_scan_schema(scan, addr_of_mut!(batch_schema), addr_of_mut!(error))
        });
        let mut array = FFI_ArrowArray::empty();
        let mut batch_rows = 0;
        let mut batch_bytes = 0;
        let mut has_batch = false;
        assert!(unsafe {
            ch_lance_next_batch(
                scan,
                addr_of_mut!(array),
                addr_of_mut!(batch_rows),
                addr_of_mut!(batch_bytes),
                addr_of_mut!(has_batch),
                addr_of_mut!(error),
            )
        });
        assert!(has_batch);
        // Release the imported batch so free is clean if any.
        drop(unsafe { from_ffi(array, &batch_schema) }.unwrap());
        unsafe {
            ch_lance_release_batch(scan, batch_bytes);
        }

        unsafe { ch_lance_cancel_scan(scan) };

        let mut array2 = FFI_ArrowArray::empty();
        let mut batch_rows2 = 0;
        let mut batch_bytes2 = 0;
        let mut has_batch2 = false;
        let ok = unsafe {
            ch_lance_next_batch(
                scan,
                addr_of_mut!(array2),
                addr_of_mut!(batch_rows2),
                addr_of_mut!(batch_bytes2),
                addr_of_mut!(has_batch2),
                addr_of_mut!(error),
            )
        };
        assert!(!ok);
        assert!(!has_batch2);
        assert_eq!(error.kind, ChLanceErrorKind::Cancelled as u32);

        // Double cancel + free must be safe.
        unsafe {
            ch_lance_cancel_scan(scan);
            ch_lance_free_error(addr_of_mut!(error));
            ch_lance_free_scan(scan);
            ch_lance_free_dataset(dataset);
        }
    }

    #[test]
    fn ffi_cancel_wakes_pending_next_batch() {
        use std::thread;
        use std::time::{Duration, Instant};

        // Synthetic stream that stays pending until dropped / cancelled via select.
        let cancel = Arc::new(ScanCancel::new());
        let cancel_for_thread = Arc::clone(&cancel);
        let started = Arc::new(AtomicBool::new(false));
        let started_flag = Arc::clone(&started);

        let join = thread::spawn(move || {
            let runtime = ensure_lance_runtime().expect("runtime");
            runtime.block_on(async move {
                let mut stream: LanceBatchStream = Box::pin(futures::stream::pending());
                started_flag.store(true, Ordering::Release);
                next_batch_or_cancel(&mut stream, cancel_for_thread.as_ref()).await
            })
        });

        let deadline = Instant::now() + Duration::from_secs(5);
        while !started.load(Ordering::Acquire) {
            assert!(Instant::now() < deadline, "worker did not start");
            thread::sleep(Duration::from_millis(1));
        }
        // Give the worker time to enter select!.
        thread::sleep(Duration::from_millis(20));
        let t0 = Instant::now();
        cancel.cancel();
        let result = join.join().expect("worker thread");
        assert!(
            t0.elapsed() < Duration::from_secs(2),
            "cancel did not wake promptly"
        );
        let err = result.expect_err("expected cancel error");
        assert_eq!(err.kind, ChLanceErrorKind::Cancelled);
    }

    #[test]
    fn ffi_cancel_handle_cancels_plan_and_next() {
        let dir = write_test_dataset();
        let uri = CString::new(dir.path().to_str().unwrap()).unwrap();
        let mut options = dataset_options(&uri);
        let mut error = empty_error();

        let cancel = unsafe { ch_lance_cancel_handle_create() };
        assert!(!cancel.is_null());
        options.cancel = cancel;

        let dataset = unsafe { ch_lance_open_dataset(&options, addr_of_mut!(error)) };
        assert!(!dataset.is_null());

        let mut snapshot = ch_lance_snapshot_info::default();
        assert!(unsafe {
            ch_lance_current_snapshot(
                dataset,
                addr_of_mut!(snapshot),
                ptr::null_mut(),
                addr_of_mut!(error),
            )
        });

        // Cancel before plan: planScan must fail with CANCELLED.
        unsafe { ch_lance_cancel_handle_cancel(cancel) };
        let column = CString::new("id").unwrap();
        let projection_values = [column.as_ptr()];
        let scan_options = ch_lance_scan_options {
            snapshot,
            projection: ch_lance_string_list {
                values: projection_values.as_ptr(),
                size: projection_values.len(),
            },
            predicate: ptr::null(),
            need_only_count: false,
            max_block_size: 1,
            limit: 0,
            cancel,
            scan_unordered: false,
            fragment_readahead: 0,
            batch_readahead: 0,
            io_buffer_size: 0,
            fragment_ids: ptr::null(),
            fragment_ids_size: 0,
            queue_capacity: 0,
            queue_bytes: 0,
        };
        let scan = unsafe { ch_lance_plan_scan(dataset, &scan_options, addr_of_mut!(error)) };
        assert!(scan.is_null());
        assert_eq!(error.kind, ChLanceErrorKind::Cancelled as u32);
        unsafe { ch_lance_free_error(addr_of_mut!(error)) };

        // Fresh handle shared with plan + next.
        let cancel2 = unsafe { ch_lance_cancel_handle_create() };
        let scan_options2 = ch_lance_scan_options {
            snapshot,
            projection: ch_lance_string_list {
                values: projection_values.as_ptr(),
                size: projection_values.len(),
            },
            predicate: ptr::null(),
            need_only_count: false,
            max_block_size: 1,
            limit: 0,
            cancel: cancel2,
            scan_unordered: false,
            fragment_readahead: 0,
            batch_readahead: 0,
            io_buffer_size: 0,
            fragment_ids: ptr::null(),
            fragment_ids_size: 0,
            queue_capacity: 0,
            queue_bytes: 0,
        };
        let scan2 = unsafe { ch_lance_plan_scan(dataset, &scan_options2, addr_of_mut!(error)) };
        assert!(!scan2.is_null());

        unsafe { ch_lance_cancel_handle_cancel(cancel2) };
        let mut array = FFI_ArrowArray::empty();
        let mut batch_rows = 0;
        let mut batch_bytes = 0;
        let mut has_batch = false;
        let ok = unsafe {
            ch_lance_next_batch(
                scan2,
                addr_of_mut!(array),
                addr_of_mut!(batch_rows),
                addr_of_mut!(batch_bytes),
                addr_of_mut!(has_batch),
                addr_of_mut!(error),
            )
        };
        assert!(!ok);
        assert_eq!(error.kind, ChLanceErrorKind::Cancelled as u32);

        unsafe {
            ch_lance_free_error(addr_of_mut!(error));
            ch_lance_free_scan(scan2);
            ch_lance_cancel_handle_free(cancel2);
            ch_lance_cancel_handle_free(cancel);
            ch_lance_free_dataset(dataset);
        }
    }

    #[test]
    fn ffi_cancel_handle_cancels_total_rows() {
        let dir = write_test_dataset();
        let uri = CString::new(dir.path().to_str().unwrap()).unwrap();
        let options = dataset_options(&uri);
        let mut error = empty_error();
        let dataset = unsafe { ch_lance_open_dataset(&options, addr_of_mut!(error)) };
        assert!(!dataset.is_null());
        let mut snapshot = ch_lance_snapshot_info::default();
        assert!(unsafe {
            ch_lance_current_snapshot(
                dataset,
                addr_of_mut!(snapshot),
                ptr::null_mut(),
                addr_of_mut!(error),
            )
        });

        let cancel = unsafe { ch_lance_cancel_handle_create() };
        unsafe { ch_lance_cancel_handle_cancel(cancel) };

        let mut rows = 0;
        let mut has_value = true;
        let ok = unsafe {
            ch_lance_total_rows(
                dataset,
                &snapshot,
                addr_of_mut!(rows),
                addr_of_mut!(has_value),
                cancel,
                addr_of_mut!(error),
            )
        };
        assert!(!ok);
        assert!(!has_value);
        assert_eq!(error.kind, ChLanceErrorKind::Cancelled as u32);

        unsafe {
            ch_lance_free_error(addr_of_mut!(error));
            ch_lance_cancel_handle_free(cancel);
            ch_lance_free_dataset(dataset);
        }
    }

    #[test]
    fn parse_timeout_duration_accepts_ms_and_secs() {
        assert_eq!(
            parse_timeout_duration("1500ms").unwrap(),
            Duration::from_millis(1500)
        );
        assert_eq!(
            parse_timeout_duration("30s").unwrap(),
            Duration::from_secs(30)
        );
        assert_eq!(
            parse_timeout_duration("2500").unwrap(),
            Duration::from_millis(2500)
        );
        assert!(parse_timeout_duration("not-a-duration").is_err());
    }

    #[test]
    fn split_s3_uri_keeps_key_verbatim() {
        assert_eq!(
            split_s3_uri("s3://bucket/a/hash#data.lance").unwrap(),
            ("bucket", "a/hash#data.lance")
        );
        assert_eq!(
            split_s3_uri("s3://bucket/x%23y?z").unwrap(),
            ("bucket", "x%23y?z")
        );
        assert_eq!(split_s3_uri("s3://bucket").unwrap(), ("bucket", ""));
        assert!(split_s3_uri("s3:///key").is_err());
        assert!(split_s3_uri("http://bucket/key").is_err());
    }

    #[test]
    fn open_dataset_under_key_with_url_special_characters() {
        let root = tempfile::tempdir().unwrap();
        let write = |name: &str, values: Vec<i32>| {
            let batch = make_batch(values);
            let schema = batch.schema();
            let reader = RecordBatchIterator::new(vec![Ok(batch)].into_iter(), schema);
            Runtime::new()
                .unwrap()
                .block_on(Dataset::write(
                    reader,
                    root.path().join(name).to_str().unwrap(),
                    None,
                ))
                .unwrap();
        };
        // As URL paths, these keys would name the datasets `hash` and `pct#data.lance`.
        write("hash", vec![1]);
        write("hash#data.lance", vec![1, 2]);
        write("pct#data.lance", vec![1, 2, 3]);
        write("pct%23data.lance", vec![1, 2, 3, 4]);

        let store: Arc<DynObjectStore> =
            Arc::new(object_store::local::LocalFileSystem::new_with_prefix(root.path()).unwrap());
        for (key, rows) in [("hash#data.lance", 2), ("pct%23data.lance/", 4)] {
            let dataset = Runtime::new()
                .unwrap()
                .block_on(open_dataset_under_key(
                    Arc::clone(&store),
                    "s3://bucket/",
                    key,
                    ChLanceErrorOrigin::S3,
                ))
                .unwrap();
            let count = Runtime::new()
                .unwrap()
                .block_on(dataset.count_rows(None))
                .unwrap();
            assert_eq!(count, rows, "{}", key);
        }
    }

    #[test]
    fn apply_dataset_options_records_timeouts() {
        let uri = CString::new("s3://bucket/path").unwrap();
        let region = CString::new("us-east-1").unwrap();
        let options = ch_lance_dataset_options {
            uri: uri.as_ptr(),
            use_s3: true,
            s3_region: region.as_ptr(),
            s3_endpoint: ptr::null(),
            s3_access_key_id: ptr::null(),
            s3_secret_access_key: ptr::null(),
            s3_session_token: ptr::null(),
            s3_role_arn: ptr::null(),
            s3_role_session_name: ptr::null(),
            s3_use_environment_credentials: false,
            s3_no_sign_request: true,
            s3_allow_http: true,
            s3_virtual_hosted_style_request: false,
            s3_request_timeout_ms: 12_000,
            s3_connect_timeout_ms: 2_000,
            s3_ca_certificates_pem: ptr::null(),
            cancel: ptr::null_mut(),
        };
        let open = unsafe { apply_dataset_options(&options) }.unwrap();
        let storage = open.storage_options.expect("s3 options");
        assert_eq!(storage.get("timeout").map(String::as_str), Some("12000ms"));
        assert_eq!(
            storage.get("connect_timeout").map(String::as_str),
            Some("2000ms")
        );
    }

    /// A self-signed CA certificate, only parsed by the tests.
    const TEST_CA_CERTIFICATE_PEM: &str = "-----BEGIN CERTIFICATE-----\nMIIBnDCCAUOgAwIBAgIUIaIjLFTdN+HJooMJU6aYu72hd+wwCgYIKoZIzj0EAwIw\nIzEhMB8GA1UEAwwYQ2xpY2tIb3VzZSBMYW5jZSB0ZXN0IENBMCAXDTI3MDEwMjA2\nNTY0MloYDzIxMjYxMjA5MDY1NjQyWjAjMSEwHwYDVQQDDBhDbGlja0hvdXNlIExh\nbmNlIHRlc3QgQ0EwWTATBgcqhkjOPQIBBggqhkjOPQMBBwNCAAQ/NzM+g3tdMF9r\npRGU7HgOuvSTa5Wzl6n1uv8UVRnuJt7QVVF17USHJobY2z3LcHMF3UWO1cHtkJa/\n9q36S4CDo1MwUTAdBgNVHQ4EFgQUFrK6+cmxLW8T8eBp9T6k8Oz6tnIwHwYDVR0j\nBBgwFoAUFrK6+cmxLW8T8eBp9T6k8Oz6tnIwDwYDVR0TAQH/BAUwAwEB/zAKBggq\nhkjOPQQDAgNHADBEAiBN0IvXClys77uaZL9T4CCoWFAT/t54oukw8b0gbQzKlAIg\nFFJAUOdDutybU6rdMojV+CyCup5xIGmy/8UhWVrG/+Y=\n-----END CERTIFICATE-----\n";

    #[test]
    fn apply_dataset_options_records_ca_certificates() {
        let uri = CString::new("s3://bucket/path").unwrap();
        let bundle = format!("{TEST_CA_CERTIFICATE_PEM}{TEST_CA_CERTIFICATE_PEM}");
        let ca_certificates = CString::new(bundle.clone()).unwrap();
        let empty = CString::new("").unwrap();
        let options_with = |pem: *const c_char| ch_lance_dataset_options {
            uri: uri.as_ptr(),
            use_s3: true,
            s3_region: ptr::null(),
            s3_endpoint: ptr::null(),
            s3_access_key_id: ptr::null(),
            s3_secret_access_key: ptr::null(),
            s3_session_token: ptr::null(),
            s3_role_arn: ptr::null(),
            s3_role_session_name: ptr::null(),
            s3_use_environment_credentials: false,
            s3_no_sign_request: true,
            s3_allow_http: false,
            s3_virtual_hosted_style_request: false,
            s3_request_timeout_ms: 0,
            s3_connect_timeout_ms: 0,
            s3_ca_certificates_pem: pem,
            cancel: ptr::null_mut(),
        };

        let storage = unsafe { apply_dataset_options(&options_with(ca_certificates.as_ptr())) }
            .unwrap()
            .storage_options
            .expect("s3 options");
        assert_eq!(
            storage.get(CA_CERTIFICATES_PEM_OPTION).map(String::as_str),
            Some(bundle.as_str())
        );
        assert_eq!(parse_root_certificates(&storage).unwrap().len(), 2);

        // Without certificates, the built-in ones are used.
        for pem in [ptr::null(), empty.as_ptr()] {
            let storage = unsafe { apply_dataset_options(&options_with(pem)) }
                .unwrap()
                .storage_options
                .expect("s3 options");
            assert!(!storage.contains_key(CA_CERTIFICATES_PEM_OPTION));
            assert!(parse_root_certificates(&storage).unwrap().is_empty());
        }
    }

    #[test]
    fn rejects_ca_certificates_without_certificates() {
        // The certificates are passed only when the server trusts some, so none means a broken bundle,
        // which must not silently fall back to the built-in certificates.
        let storage = HashMap::from([(
            CA_CERTIFICATES_PEM_OPTION.to_string(),
            "not a certificate".to_string(),
        )]);
        let error = parse_root_certificates(&storage).unwrap_err();
        assert_eq!(error.kind, ChLanceErrorKind::InvalidArgument);
        assert_eq!(error.origin, ChLanceErrorOrigin::S3);
    }

    #[test]
    fn with_cancel_wakes_pending_future() {
        use std::thread;
        use std::time::{Duration, Instant};

        let cancel = Arc::new(ScanCancel::new());
        let cancel_for_thread = Arc::clone(&cancel);
        let started = Arc::new(AtomicBool::new(false));
        let started_flag = Arc::clone(&started);

        let join = thread::spawn(move || {
            let runtime = ensure_lance_runtime().expect("runtime");
            runtime.block_on(async move {
                started_flag.store(true, Ordering::Release);
                with_cancel(Some(cancel_for_thread.as_ref()), async {
                    // Pending forever until cancelled.
                    futures::future::pending::<Result<(), FfiError>>().await
                })
                .await
            })
        });

        let deadline = Instant::now() + Duration::from_secs(5);
        while !started.load(Ordering::Acquire) {
            assert!(Instant::now() < deadline, "worker did not start");
            thread::sleep(Duration::from_millis(1));
        }
        thread::sleep(Duration::from_millis(20));
        let t0 = Instant::now();
        cancel.cancel();
        let result = join.join().expect("worker thread");
        assert!(t0.elapsed() < Duration::from_secs(2));
        let err = result.expect_err("expected cancel");
        assert_eq!(err.kind, ChLanceErrorKind::Cancelled);
    }

    #[test]
    fn ffi_empty_dataset_is_successful() {
        let dir = write_empty_dataset();
        let uri = CString::new(dir.path().to_str().unwrap()).unwrap();
        let options = dataset_options(&uri);
        let mut error = empty_error();

        let dataset = unsafe { ch_lance_open_dataset(&options, addr_of_mut!(error)) };
        assert!(!dataset.is_null());
        assert_eq!(error.kind, ChLanceErrorKind::None as u32);

        let mut snapshot = ch_lance_snapshot_info::default();
        assert!(unsafe {
            ch_lance_current_snapshot(
                dataset,
                addr_of_mut!(snapshot),
                ptr::null_mut(),
                addr_of_mut!(error),
            )
        });

        let mut rows = 1;
        let mut has_value = false;
        assert!(unsafe {
            ch_lance_total_rows(
                dataset,
                &snapshot,
                addr_of_mut!(rows),
                addr_of_mut!(has_value),
                ptr::null_mut(),
                addr_of_mut!(error),
            )
        });
        assert!(has_value);
        assert_eq!(rows, 0);
        assert_eq!(error.kind, ChLanceErrorKind::None as u32);

        let projection = [CString::new("id").unwrap()];
        let predicate = CString::new("").unwrap();
        assert_eq!(
            scan_row_count(
                dataset,
                snapshot,
                &projection,
                &predicate,
                addr_of_mut!(error),
            ),
            0
        );
        assert_eq!(error.kind, ChLanceErrorKind::None as u32);

        unsafe {
            ch_lance_free_dataset(dataset);
        }
    }

    #[test]
    fn ffi_distinguishes_missing_dataset_from_invalid_uri() {
        let parent = tempfile::tempdir().unwrap();
        let missing_path = parent.path().join("missing.lance");
        let missing_uri = CString::new(missing_path.to_str().unwrap()).unwrap();
        let missing_options = dataset_options(&missing_uri);
        let mut error = empty_error();

        let dataset = unsafe { ch_lance_open_dataset(&missing_options, addr_of_mut!(error)) };
        assert!(dataset.is_null());
        assert_eq!(error.kind, ChLanceErrorKind::NotFound as u32);
        assert_eq!(error.origin, ChLanceErrorOrigin::Local as u32);
        unsafe {
            ch_lance_free_error(addr_of_mut!(error));
        }

        let empty_uri = CString::new("").unwrap();
        let invalid_options = dataset_options(&empty_uri);
        let dataset = unsafe { ch_lance_open_dataset(&invalid_options, addr_of_mut!(error)) };
        assert!(dataset.is_null());
        assert_eq!(error.kind, ChLanceErrorKind::InvalidArgument as u32);
        assert_eq!(error.origin, ChLanceErrorOrigin::Local as u32);
        unsafe {
            ch_lance_free_error(addr_of_mut!(error));
        }
    }

    #[test]
    fn ffi_rejects_local_dataset_path_that_is_not_absolute() {
        let dir = write_test_dataset();
        let absolute = dir.path().to_str().unwrap().to_string();
        for path in [
            format!("file://{}", absolute),
            "s3://bucket/dataset.lance".to_string(),
            "~/dataset.lance".to_string(),
            "dataset.lance".to_string(),
        ] {
            let uri = CString::new(path.clone()).unwrap();
            let options = dataset_options(&uri);
            let mut error = empty_error();
            let dataset = unsafe { ch_lance_open_dataset(&options, addr_of_mut!(error)) };
            assert!(dataset.is_null(), "{}", path);
            assert_eq!(error.kind, ChLanceErrorKind::InvalidArgument as u32, "{}", path);
            assert_eq!(error.origin, ChLanceErrorOrigin::Local as u32, "{}", path);
            unsafe {
                ch_lance_free_error(addr_of_mut!(error));
            }
        }
    }

    #[test]
    fn ffi_total_rows_uses_requested_snapshot() {
        check_total_rows_uses_requested_snapshot(write_test_dataset());
    }

    /// With the V1 naming scheme, Lance resolves a historical version without a HEAD request, so the checked out
    /// manifest has no e_tag, while the snapshot pinned from the latest version has one.
    #[test]
    fn ffi_total_rows_uses_requested_snapshot_with_v1_manifest_paths() {
        use lance::dataset::WriteParams;

        let dir = tempfile::tempdir().unwrap();
        let batch = make_batch(vec![1, 2, 3]);
        let schema = batch.schema();
        let reader = RecordBatchIterator::new(vec![Ok(batch)].into_iter(), schema);
        let params = WriteParams {
            enable_v2_manifest_paths: false,
            ..Default::default()
        };
        Runtime::new()
            .unwrap()
            .block_on(Dataset::write(
                reader,
                dir.path().to_str().unwrap(),
                Some(params),
            ))
            .unwrap();
        assert!(dir.path().join("_versions").join("1.manifest").exists());
        check_total_rows_uses_requested_snapshot(dir);
    }

    #[test]
    fn snapshot_matches_ignores_missing_etag_only() {
        let expected = ch_lance_snapshot_info {
            version: 1,
            manifest_id: [1; SNAPSHOT_DIGEST_SIZE],
            manifest_size: 10,
            manifest_sha256: [2; SNAPSHOT_DIGEST_SIZE],
            has_etag: true,
            etag_sha256: [3; SNAPSHOT_DIGEST_SIZE],
        };
        assert!(snapshot_matches(&expected, &expected));

        let without_etag = ch_lance_snapshot_info {
            has_etag: false,
            etag_sha256: [0; SNAPSHOT_DIGEST_SIZE],
            ..expected
        };
        assert!(snapshot_matches(&without_etag, &expected));
        assert!(snapshot_matches(&expected, &without_etag));

        let other_etag = ch_lance_snapshot_info {
            etag_sha256: [4; SNAPSHOT_DIGEST_SIZE],
            ..expected
        };
        assert!(!snapshot_matches(&other_etag, &expected));

        let other_bytes = ch_lance_snapshot_info {
            manifest_sha256: [5; SNAPSHOT_DIGEST_SIZE],
            ..without_etag
        };
        assert!(!snapshot_matches(&other_bytes, &expected));
    }

    fn check_total_rows_uses_requested_snapshot(dir: tempfile::TempDir) {
        let uri = CString::new(dir.path().to_str().unwrap()).unwrap();
        let options = dataset_options(&uri);
        let mut error = empty_error();

        let dataset = unsafe { ch_lance_open_dataset(&options, addr_of_mut!(error)) };
        assert!(!dataset.is_null());

        let mut snapshot = ch_lance_snapshot_info::default();
        assert!(unsafe {
            ch_lance_current_snapshot(
                dataset,
                addr_of_mut!(snapshot),
                ptr::null_mut(),
                addr_of_mut!(error),
            )
        });

        let mut rows = 0;
        let mut has_value = false;
        assert!(unsafe {
            ch_lance_total_rows(
                dataset,
                &snapshot,
                addr_of_mut!(rows),
                addr_of_mut!(has_value),
                ptr::null_mut(),
                addr_of_mut!(error),
            )
        });
        assert!(has_value);
        assert_eq!(rows, 3);

        let append_batch = make_batch(vec![4]);
        let schema = append_batch.schema();
        let reader = RecordBatchIterator::new(vec![Ok(append_batch)].into_iter(), schema);
        Runtime::new().unwrap().block_on(async {
            let mut dataset = Dataset::open(dir.path().to_str().unwrap()).await.unwrap();
            dataset.append(reader, None).await.unwrap();
        });

        rows = 0;
        has_value = false;
        assert!(unsafe {
            ch_lance_total_rows(
                dataset,
                &snapshot,
                addr_of_mut!(rows),
                addr_of_mut!(has_value),
                ptr::null_mut(),
                addr_of_mut!(error),
            )
        });
        assert!(has_value);
        assert_eq!(rows, 3);

        let latest_dataset = unsafe { ch_lance_open_dataset(&options, addr_of_mut!(error)) };
        assert!(!latest_dataset.is_null());
        let mut latest_snapshot = ch_lance_snapshot_info::default();
        assert!(unsafe {
            ch_lance_current_snapshot(
                latest_dataset,
                addr_of_mut!(latest_snapshot),
                ptr::null_mut(),
                addr_of_mut!(error),
            )
        });
        assert!(latest_snapshot.version > snapshot.version);

        rows = 0;
        has_value = false;
        assert!(unsafe {
            ch_lance_total_rows(
                latest_dataset,
                &snapshot,
                addr_of_mut!(rows),
                addr_of_mut!(has_value),
                ptr::null_mut(),
                addr_of_mut!(error),
            )
        });
        assert!(has_value);
        assert_eq!(rows, 3);

        rows = 0;
        has_value = false;
        assert!(unsafe {
            ch_lance_total_rows(
                latest_dataset,
                &latest_snapshot,
                addr_of_mut!(rows),
                addr_of_mut!(has_value),
                ptr::null_mut(),
                addr_of_mut!(error),
            )
        });
        assert!(has_value);
        assert_eq!(rows, 4);

        let projection = [CString::new("id").unwrap()];
        let predicate = CString::new("").unwrap();
        assert_eq!(
            scan_row_count(
                latest_dataset,
                snapshot,
                &projection,
                &predicate,
                addr_of_mut!(error),
            ),
            3
        );

        unsafe {
            ch_lance_free_dataset(latest_dataset);
            ch_lance_free_dataset(dataset);
        }
    }

    #[test]
    fn ffi_rejects_dataset_recreated_between_open_and_first_pin() {
        let dir = write_test_dataset();
        let uri = CString::new(dir.path().to_str().unwrap()).unwrap();
        let options = dataset_options(&uri);
        let mut error = empty_error();

        let original = unsafe { ch_lance_open_dataset(&options, addr_of_mut!(error)) };
        assert!(!original.is_null());

        // The replacement has the same version and the same shape, so its manifest has the same size,
        // as long as nothing but the identifiers and the timestamps differs.
        std::fs::remove_dir_all(dir.path()).unwrap();
        let replacement_batch = make_batch(vec![101, 102, 103]);
        let replacement_schema = replacement_batch.schema();
        let replacement_reader =
            RecordBatchIterator::new(vec![Ok(replacement_batch)].into_iter(), replacement_schema);
        Runtime::new()
            .unwrap()
            .block_on(Dataset::write(
                replacement_reader,
                dir.path().to_str().unwrap(),
                None,
            ))
            .unwrap();

        // The handle still holds the original manifest, so it must not be pinned under the identity
        // of the replacement.
        let mut pinned = ch_lance_snapshot_info::default();
        assert!(!unsafe {
            ch_lance_current_snapshot(
                original,
                addr_of_mut!(pinned),
                ptr::null_mut(),
                addr_of_mut!(error),
            )
        });
        assert_eq!(error.kind, ChLanceErrorKind::CorruptData as u32);
        unsafe {
            ch_lance_free_error(addr_of_mut!(error));
            ch_lance_free_dataset(original);
        }
    }

    /// Writes a dataset in the legacy file format with a plain column, whose name can be patched in the
    /// manifest bytes without changing their size, and a dictionary column, whose values `Dataset` loads
    /// from the data files rather than from the manifest.
    fn write_legacy_dataset_with_dictionary() -> tempfile::TempDir {
        use arrow_array::DictionaryArray;
        use lance::dataset::WriteParams;
        let dir = tempfile::tempdir().unwrap();
        let dictionary: DictionaryArray<Int32Type> = vec!["x", "y", "x"].into_iter().collect();
        let batch = RecordBatch::try_from_iter(vec![
            (
                "legacy_field_aaaa",
                Arc::new(Int32Array::from(vec![1, 2, 3])) as arrow_array::ArrayRef,
            ),
            ("category", Arc::new(dictionary) as arrow_array::ArrayRef),
        ])
        .unwrap();
        let schema = batch.schema();
        let reader = RecordBatchIterator::new(vec![Ok(batch)].into_iter(), schema);
        let params = WriteParams {
            data_storage_version: Some("legacy".parse().unwrap()),
            ..Default::default()
        };
        Runtime::new()
            .unwrap()
            .block_on(Dataset::write(
                reader,
                dir.path().to_str().unwrap(),
                Some(params),
            ))
            .unwrap();
        dir
    }

    fn only_manifest_path(dataset_dir: &std::path::Path) -> std::path::PathBuf {
        let manifests: Vec<_> = std::fs::read_dir(dataset_dir.join("_versions"))
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .filter(|path| {
                path.extension()
                    .is_some_and(|extension| extension == "manifest")
            })
            .collect();
        assert_eq!(manifests.len(), 1);
        manifests.into_iter().next().unwrap()
    }

    #[test]
    fn ffi_pins_legacy_format_dataset_with_dictionary() {
        let dir = write_legacy_dataset_with_dictionary();
        let uri = CString::new(dir.path().to_str().unwrap()).unwrap();
        let options = dataset_options(&uri);
        let mut error = empty_error();

        let dataset = unsafe { ch_lance_open_dataset(&options, addr_of_mut!(error)) };
        assert!(!dataset.is_null());
        let mut pinned = ch_lance_snapshot_info::default();
        assert!(unsafe {
            ch_lance_current_snapshot(
                dataset,
                addr_of_mut!(pinned),
                ptr::null_mut(),
                addr_of_mut!(error),
            )
        });
        unsafe { ch_lance_free_dataset(dataset) };
    }

    #[test]
    fn ffi_rejects_legacy_dataset_with_renamed_field_between_open_and_first_pin() {
        let dir = write_legacy_dataset_with_dictionary();
        let uri = CString::new(dir.path().to_str().unwrap()).unwrap();
        let options = dataset_options(&uri);
        let mut error = empty_error();

        let original = unsafe { ch_lance_open_dataset(&options, addr_of_mut!(error)) };
        assert!(!original.is_null());

        // Replace the manifest with one of the same version and size that differs only in a field name.
        let manifest_path = only_manifest_path(dir.path());
        let mut bytes = std::fs::read(&manifest_path).unwrap();
        let old_name = b"legacy_field_aaaa";
        let positions: Vec<usize> = bytes
            .windows(old_name.len())
            .enumerate()
            .filter_map(|(position, window)| (window == old_name).then_some(position))
            .collect();
        assert!(!positions.is_empty());
        for position in positions {
            bytes[position..position + old_name.len()].copy_from_slice(b"legacy_field_bbbb");
        }
        std::fs::write(&manifest_path, &bytes).unwrap();

        let mut pinned = ch_lance_snapshot_info::default();
        assert!(!unsafe {
            ch_lance_current_snapshot(
                original,
                addr_of_mut!(pinned),
                ptr::null_mut(),
                addr_of_mut!(error),
            )
        });
        assert_eq!(error.kind, ChLanceErrorKind::CorruptData as u32);
        unsafe {
            ch_lance_free_error(addr_of_mut!(error));
            ch_lance_free_dataset(original);
        }
    }

    #[test]
    fn ffi_rejects_same_path_same_version_recreated_dataset() {
        let dir = write_test_dataset();
        let uri = CString::new(dir.path().to_str().unwrap()).unwrap();
        let options = dataset_options(&uri);
        let mut error = empty_error();

        let original = unsafe { ch_lance_open_dataset(&options, addr_of_mut!(error)) };
        assert!(!original.is_null());
        let mut pinned = ch_lance_snapshot_info::default();
        assert!(unsafe {
            ch_lance_current_snapshot(
                original,
                addr_of_mut!(pinned),
                ptr::null_mut(),
                addr_of_mut!(error),
            )
        });
        unsafe { ch_lance_free_dataset(original) };

        std::fs::remove_dir_all(dir.path()).unwrap();
        let replacement_batch = make_batch(vec![101, 102]);
        let replacement_schema = replacement_batch.schema();
        let replacement_reader =
            RecordBatchIterator::new(vec![Ok(replacement_batch)].into_iter(), replacement_schema);
        Runtime::new()
            .unwrap()
            .block_on(Dataset::write(
                replacement_reader,
                dir.path().to_str().unwrap(),
                None,
            ))
            .unwrap();

        let replacement = unsafe { ch_lance_open_dataset(&options, addr_of_mut!(error)) };
        assert!(!replacement.is_null());
        let mut replacement_snapshot = ch_lance_snapshot_info::default();
        assert!(unsafe {
            ch_lance_current_snapshot(
                replacement,
                addr_of_mut!(replacement_snapshot),
                ptr::null_mut(),
                addr_of_mut!(error),
            )
        });
        assert_eq!(replacement_snapshot.version, pinned.version);
        assert_ne!(replacement_snapshot.manifest_sha256, pinned.manifest_sha256);

        let mut schema = FFI_ArrowSchema::empty();
        assert!(!unsafe {
            ch_lance_export_schema(
                replacement,
                &pinned,
                addr_of_mut!(schema),
                ptr::null_mut(),
                addr_of_mut!(error),
            )
        });
        assert_eq!(error.kind, ChLanceErrorKind::SnapshotMismatch as u32);
        unsafe { ch_lance_free_error(addr_of_mut!(error)) };

        let mut rows = 0;
        let mut has_value = false;
        assert!(!unsafe {
            ch_lance_total_rows(
                replacement,
                &pinned,
                addr_of_mut!(rows),
                addr_of_mut!(has_value),
                ptr::null_mut(),
                addr_of_mut!(error),
            )
        });
        assert_eq!(error.kind, ChLanceErrorKind::SnapshotMismatch as u32);
        unsafe { ch_lance_free_error(addr_of_mut!(error)) };

        let mut fragments = ptr::null_mut();
        let mut fragments_size = 0;
        assert!(!unsafe {
            ch_lance_list_fragments(
                replacement,
                &pinned,
                addr_of_mut!(fragments),
                addr_of_mut!(fragments_size),
                ptr::null_mut(),
                addr_of_mut!(error),
            )
        });
        assert_eq!(error.kind, ChLanceErrorKind::SnapshotMismatch as u32);
        unsafe { ch_lance_free_error(addr_of_mut!(error)) };

        let scan_options = ch_lance_scan_options {
            snapshot: pinned,
            projection: ch_lance_string_list {
                values: ptr::null(),
                size: 0,
            },
            predicate: ptr::null(),
            need_only_count: false,
            max_block_size: 1024,
            limit: 0,
            cancel: ptr::null_mut(),
            scan_unordered: false,
            fragment_readahead: 0,
            batch_readahead: 0,
            io_buffer_size: 0,
            fragment_ids: ptr::null(),
            fragment_ids_size: 0,
            queue_capacity: 0,
            queue_bytes: 0,
        };
        assert!(
            unsafe { ch_lance_plan_scan(replacement, &scan_options, addr_of_mut!(error)) }
                .is_null()
        );
        assert_eq!(error.kind, ChLanceErrorKind::SnapshotMismatch as u32);

        unsafe {
            ch_lance_free_error(addr_of_mut!(error));
            ch_lance_free_dataset(replacement);
        }
    }

    #[test]
    fn snapshot_identity_is_stable_for_local_manifest() {
        let dir = write_test_dataset();
        let uri = CString::new(dir.path().to_str().unwrap()).unwrap();
        let options = dataset_options(&uri);
        let mut error = empty_error();
        let dataset = unsafe { ch_lance_open_dataset(&options, addr_of_mut!(error)) };
        assert!(!dataset.is_null());

        let mut first = ch_lance_snapshot_info::default();
        let mut second = ch_lance_snapshot_info::default();
        assert!(unsafe {
            ch_lance_current_snapshot(
                dataset,
                addr_of_mut!(first),
                ptr::null_mut(),
                addr_of_mut!(error),
            )
        });
        assert!(unsafe {
            ch_lance_current_snapshot(
                dataset,
                addr_of_mut!(second),
                ptr::null_mut(),
                addr_of_mut!(error),
            )
        });
        assert_eq!(first, second);
        assert!(first.manifest_size > 0);

        unsafe { ch_lance_free_dataset(dataset) };
    }

    #[test]
    fn missing_etag_has_zero_digest() {
        let (has_etag, etag_sha256) = snapshot_etag_identity(None);
        assert!(!has_etag);
        assert_eq!(etag_sha256, [0; SNAPSHOT_DIGEST_SIZE]);
    }

    #[test]
    fn manifest_digest_changes_when_raw_bytes_change() {
        assert_ne!(digest_bytes(b"manifest-a"), digest_bytes(b"manifest-b"));
    }

    #[test]
    fn panic_guards_keep_all_ffi_return_classes_inside_rust() {
        assert!(cfg!(panic = "unwind"));

        let mut error = empty_error();
        let mut output = 7_u64;
        let ok = ffi_bool_guard(addr_of_mut!(error), || panic!("bool panic"), || output = 0);
        assert!(!ok);
        assert_eq!(output, 0);
        assert_eq!(error.kind, ChLanceErrorKind::Internal as u32);
        unsafe { ch_lance_free_error(addr_of_mut!(error)) };

        let pointer =
            ffi_ptr_guard::<ch_lance_dataset>(addr_of_mut!(error), || panic!("pointer panic"));
        assert!(pointer.is_null());
        assert_eq!(error.kind, ChLanceErrorKind::Internal as u32);
        unsafe { ch_lance_free_error(addr_of_mut!(error)) };

        ffi_void_guard(|| panic!("void/free panic"));
        let process_continues = 1 + 1;
        assert_eq!(process_continues, 2);

        PANIC_NEXT_FFI_CALL.store(true, Ordering::Release);
        assert!(!unsafe { ch_lance_runtime_ensure(ptr::null(), addr_of_mut!(error)) });
        assert_eq!(error.kind, ChLanceErrorKind::Internal as u32);
        unsafe { ch_lance_free_error(addr_of_mut!(error)) };

        PANIC_NEXT_FFI_CALL.store(true, Ordering::Release);
        assert!(unsafe { ch_lance_cancel_handle_create() }.is_null());

        set_error(
            addr_of_mut!(error),
            FfiError::internal(ChLanceErrorOrigin::Unknown, "owned error"),
        );
        let owned_message = error.message;
        PANIC_NEXT_FFI_CALL.store(true, Ordering::Release);
        unsafe { ch_lance_free_error(addr_of_mut!(error)) };
        assert_eq!(error.message, owned_message);
        unsafe { ch_lance_free_error(addr_of_mut!(error)) };
        assert!(error.message.is_null());
    }

    #[test]
    fn ffi_rejects_zero_dataset_version() {
        let dir = write_test_dataset();
        let uri = CString::new(dir.path().to_str().unwrap()).unwrap();
        let options = dataset_options(&uri);
        let mut error = empty_error();
        let dataset = unsafe { ch_lance_open_dataset(&options, addr_of_mut!(error)) };
        assert!(!dataset.is_null());

        let mut rows = 0;
        let mut has_value = false;
        let invalid_snapshot = ch_lance_snapshot_info::default();
        assert!(!unsafe {
            ch_lance_total_rows(
                dataset,
                &invalid_snapshot,
                addr_of_mut!(rows),
                addr_of_mut!(has_value),
                ptr::null_mut(),
                addr_of_mut!(error),
            )
        });
        assert_eq!(error.kind, ChLanceErrorKind::InvalidArgument as u32);
        let message = unsafe { CStr::from_ptr(error.message) }
            .to_str()
            .unwrap()
            .to_string();
        assert!(message.contains("must be non-zero"));

        unsafe {
            ch_lance_free_error(addr_of_mut!(error));
        }

        let mut schema = FFI_ArrowSchema::empty();
        assert!(!unsafe {
            ch_lance_export_schema(
                dataset,
                &invalid_snapshot,
                addr_of_mut!(schema),
                ptr::null_mut(),
                addr_of_mut!(error),
            )
        });
        assert_eq!(error.kind, ChLanceErrorKind::InvalidArgument as u32);
        let message = unsafe { CStr::from_ptr(error.message) }
            .to_str()
            .unwrap()
            .to_string();
        assert!(message.contains("must be non-zero"));

        unsafe {
            ch_lance_free_error(addr_of_mut!(error));
        }

        let scan_options = ch_lance_scan_options {
            snapshot: invalid_snapshot,
            projection: ch_lance_string_list {
                values: ptr::null(),
                size: 0,
            },
            predicate: ptr::null(),
            need_only_count: false,
            max_block_size: 1024,
            limit: 0,
            cancel: ptr::null_mut(),
            scan_unordered: false,
            fragment_readahead: 0,
            batch_readahead: 0,
            io_buffer_size: 0,
            fragment_ids: ptr::null(),
            fragment_ids_size: 0,
            queue_capacity: 0,
            queue_bytes: 0,
        };
        let scan = unsafe { ch_lance_plan_scan(dataset, &scan_options, addr_of_mut!(error)) };
        assert!(scan.is_null());
        assert_eq!(error.kind, ChLanceErrorKind::InvalidArgument as u32);
        let message = unsafe { CStr::from_ptr(error.message) }
            .to_str()
            .unwrap()
            .to_string();
        assert!(message.contains("must be non-zero"));

        unsafe {
            ch_lance_free_error(addr_of_mut!(error));
            ch_lance_free_dataset(dataset);
        }
    }

    #[test]
    fn ffi_does_not_fall_back_when_dataset_version_is_missing() {
        let dir = write_test_dataset();
        let uri = CString::new(dir.path().to_str().unwrap()).unwrap();
        let options = dataset_options(&uri);
        let mut error = empty_error();
        let dataset = unsafe { ch_lance_open_dataset(&options, addr_of_mut!(error)) };
        assert!(!dataset.is_null());

        let mut rows = 0;
        let mut has_value = false;
        let mut missing_snapshot = ch_lance_snapshot_info::default();
        missing_snapshot.version = u64::MAX;
        missing_snapshot.manifest_id = [1; SNAPSHOT_DIGEST_SIZE];
        missing_snapshot.manifest_size = 1;
        missing_snapshot.manifest_sha256 = [2; SNAPSHOT_DIGEST_SIZE];
        assert!(!unsafe {
            ch_lance_total_rows(
                dataset,
                &missing_snapshot,
                addr_of_mut!(rows),
                addr_of_mut!(has_value),
                ptr::null_mut(),
                addr_of_mut!(error),
            )
        });
        assert_eq!(error.kind, ChLanceErrorKind::VersionNotFound as u32);
        assert_eq!(error.origin, ChLanceErrorOrigin::Local as u32);
        let message = unsafe { CStr::from_ptr(error.message) }
            .to_str()
            .unwrap()
            .to_string();
        assert!(message.contains(&u64::MAX.to_string()));
        assert!(!has_value);

        unsafe {
            ch_lance_free_error(addr_of_mut!(error));
            ch_lance_free_dataset(dataset);
        }
    }

    #[test]
    fn ffi_scan_accepts_pushdown_predicates() {
        let dir = write_pushdown_dataset();
        let uri = CString::new(dir.path().to_str().unwrap()).unwrap();
        let options = dataset_options(&uri);
        let mut error = empty_error();
        let dataset = unsafe { ch_lance_open_dataset(&options, addr_of_mut!(error)) };
        assert!(!dataset.is_null());

        let mut snapshot = ch_lance_snapshot_info::default();
        assert!(unsafe {
            ch_lance_current_snapshot(
                dataset,
                addr_of_mut!(snapshot),
                ptr::null_mut(),
                addr_of_mut!(error),
            )
        });

        let projection = [CString::new("id").unwrap()];
        for (predicate, expected_rows) in [
            ("id = 1 OR id = 3", 2),
            ("id IN (1, 3, 5)", 3),
            ("score IS NULL", 2),
            ("event_date = DATE '2024-01-02'", 1),
            ("event_time >= TIMESTAMP '2024-01-02 03:04:05.123'", 4),
        ] {
            let predicate = CString::new(predicate).unwrap();
            assert_eq!(
                scan_row_count(
                    dataset,
                    snapshot,
                    &projection,
                    &predicate,
                    addr_of_mut!(error),
                ),
                expected_rows
            );
        }

        unsafe {
            ch_lance_free_dataset(dataset);
        }
    }

    #[test]
    fn ffi_count_rows_uses_predicate_and_snapshot() {
        let dir = write_pushdown_dataset();
        let uri = CString::new(dir.path().to_str().unwrap()).unwrap();
        let options = dataset_options(&uri);
        let mut error = empty_error();
        let dataset = unsafe { ch_lance_open_dataset(&options, addr_of_mut!(error)) };
        assert!(!dataset.is_null());

        let mut snapshot = ch_lance_snapshot_info::default();
        assert!(unsafe {
            ch_lance_current_snapshot(
                dataset,
                addr_of_mut!(snapshot),
                ptr::null_mut(),
                addr_of_mut!(error),
            )
        });

        let predicate = CString::new("id = 1 OR id = 3").unwrap();
        let mut rows = 0;
        let mut has_value = false;
        assert!(unsafe {
            ch_lance_count_rows(
                dataset,
                &snapshot,
                predicate.as_ptr(),
                ptr::null(),
                0,
                addr_of_mut!(rows),
                addr_of_mut!(has_value),
                ptr::null_mut(),
                addr_of_mut!(error),
            )
        });
        assert!(has_value);
        assert_eq!(rows, 2);

        let append_batch = RecordBatch::try_from_iter(vec![
            (
                "id",
                Arc::new(Int32Array::from(vec![1])) as arrow_array::ArrayRef,
            ),
            (
                "name",
                Arc::new(StringArray::from(vec!["new"])) as arrow_array::ArrayRef,
            ),
            (
                "score",
                Arc::new(Float64Array::from(vec![Some(9.0)])) as arrow_array::ArrayRef,
            ),
            (
                "event_date",
                Arc::new(Date32Array::from(vec![19728])) as arrow_array::ArrayRef,
            ),
            (
                "event_time",
                Arc::new(TimestampMillisecondArray::from(vec![1_704_499_200_000]))
                    as arrow_array::ArrayRef,
            ),
        ])
        .unwrap();
        let schema = append_batch.schema();
        let reader = RecordBatchIterator::new(vec![Ok(append_batch)].into_iter(), schema);
        Runtime::new().unwrap().block_on(async {
            let mut dataset = Dataset::open(dir.path().to_str().unwrap()).await.unwrap();
            dataset.append(reader, None).await.unwrap();
        });

        rows = 0;
        has_value = false;
        assert!(unsafe {
            ch_lance_count_rows(
                dataset,
                &snapshot,
                predicate.as_ptr(),
                ptr::null(),
                0,
                addr_of_mut!(rows),
                addr_of_mut!(has_value),
                ptr::null_mut(),
                addr_of_mut!(error),
            )
        });
        assert!(has_value);
        assert_eq!(rows, 2);

        unsafe {
            ch_lance_free_dataset(dataset);
        }
    }

    #[test]
    fn ffi_total_bytes_reports_unavailable() {
        let dir = write_test_dataset();
        let uri = CString::new(dir.path().to_str().unwrap()).unwrap();
        let options = dataset_options(&uri);
        let mut error = empty_error();
        let dataset = unsafe { ch_lance_open_dataset(&options, addr_of_mut!(error)) };
        assert!(!dataset.is_null());

        let mut bytes = 123;
        let mut has_value = true;
        assert!(unsafe {
            ch_lance_total_bytes(
                dataset,
                addr_of_mut!(bytes),
                addr_of_mut!(has_value),
                addr_of_mut!(error),
            )
        });
        assert!(!has_value);

        unsafe {
            ch_lance_free_dataset(dataset);
        }
    }

    #[test]
    fn supported_nested_and_temporal_types_pass_validation() {
        let schema = Schema::new(vec![
            Field::new(
                "m",
                DataType::Map(
                    Arc::new(Field::new(
                        "entries",
                        DataType::Struct(
                            vec![
                                Field::new("keys", DataType::Utf8, false),
                                Field::new("values", DataType::Int32, true),
                            ]
                            .into(),
                        ),
                        false,
                    )),
                    true,
                ),
                true,
            ),
            Field::new(
                "nested",
                DataType::Struct(
                    vec![
                        Field::new(
                            "values",
                            DataType::List(Arc::new(Field::new(
                                "item",
                                DataType::Decimal128(18, 4),
                                true,
                            ))),
                            true,
                        ),
                        Field::new(
                            "event_time",
                            DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
                            true,
                        ),
                        Field::new("duration", DataType::Duration(TimeUnit::Microsecond), false),
                    ]
                    .into(),
                ),
                true,
            ),
            Field::new(
                "fixed",
                DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Float32, false)), 3),
                false,
            ),
        ]);

        assert!(validate_schema(&schema, ChLanceErrorOrigin::Local).is_ok());
    }

    #[test]
    fn nested_extension_type_reports_full_path() {
        let mut metadata = HashMap::new();
        metadata.insert(
            "ARROW:extension:name".to_string(),
            "example.extension".to_string(),
        );
        let extension_field = Field::new("value", DataType::Int32, true).with_metadata(metadata);
        let schema = Schema::new(vec![Field::new(
            "items",
            DataType::List(Arc::new(Field::new(
                "item",
                DataType::Struct(vec![extension_field].into()),
                true,
            ))),
            true,
        )]);

        let error = validate_schema(&schema, ChLanceErrorOrigin::Local).unwrap_err();
        assert_eq!(error.kind, ChLanceErrorKind::Unsupported);
        assert!(error
            .message
            .contains("Unsupported Lance column `items[].value`"));
        assert!(error.message.contains("extension types"));
    }

    #[test]
    fn date64_reports_lossless_mapping_error() {
        let schema = Schema::new(vec![Field::new("event_date", DataType::Date64, true)]);

        let error = validate_schema(&schema, ChLanceErrorOrigin::Local).unwrap_err();
        assert_eq!(error.kind, ChLanceErrorKind::Unsupported);
        assert!(error
            .message
            .contains("Unsupported Lance column `event_date`"));
        assert!(error.message.contains("lossless ClickHouse mapping"));
    }

    #[test]
    fn nullable_map_key_reports_full_path() {
        let schema = Schema::new(vec![Field::new(
            "attributes",
            DataType::Map(
                Arc::new(Field::new(
                    "entries",
                    DataType::Struct(
                        vec![
                            Field::new("keys", DataType::Utf8, true),
                            Field::new("values", DataType::Int32, true),
                        ]
                        .into(),
                    ),
                    false,
                )),
                false,
            ),
            true,
        )]);

        let error = validate_schema(&schema, ChLanceErrorOrigin::Local).unwrap_err();
        assert_eq!(error.kind, ChLanceErrorKind::Unsupported);
        assert!(error
            .message
            .contains("Unsupported Lance column `attributes.key`"));
        assert!(error.message.contains("map keys must not be nullable"));
    }

    fn object_store_error(kind: ChLanceErrorKind) -> object_store::Error {
        let source = || {
            Box::new(std::io::Error::other("test object store error"))
                as Box<dyn StdError + Send + Sync>
        };
        match kind {
            ChLanceErrorKind::NotFound => object_store::Error::NotFound {
                path: "dataset/_latest.manifest".to_string(),
                source: source(),
            },
            ChLanceErrorKind::PermissionDenied => object_store::Error::PermissionDenied {
                path: "dataset/_latest.manifest".to_string(),
                source: source(),
            },
            ChLanceErrorKind::Unauthenticated => object_store::Error::Unauthenticated {
                path: "dataset/_latest.manifest".to_string(),
                source: source(),
            },
            _ => object_store::Error::Generic {
                store: "test",
                source: source(),
            },
        }
    }

    #[test]
    fn ffi_error_discriminants_are_stable() {
        assert_eq!(ChLanceErrorKind::None as u32, 0);
        assert_eq!(ChLanceErrorKind::InvalidArgument as u32, 1);
        assert_eq!(ChLanceErrorKind::NotFound as u32, 2);
        assert_eq!(ChLanceErrorKind::PermissionDenied as u32, 3);
        assert_eq!(ChLanceErrorKind::Unauthenticated as u32, 4);
        assert_eq!(ChLanceErrorKind::CorruptData as u32, 5);
        assert_eq!(ChLanceErrorKind::Unsupported as u32, 6);
        assert_eq!(ChLanceErrorKind::VersionNotFound as u32, 7);
        assert_eq!(ChLanceErrorKind::Storage as u32, 8);
        assert_eq!(ChLanceErrorKind::Internal as u32, 9);
        assert_eq!(ChLanceErrorKind::Cancelled as u32, 10);
        assert_eq!(ChLanceErrorKind::SnapshotMismatch as u32, 11);
        assert_eq!(ChLanceErrorKind::MemoryLimit as u32, 12);
        assert_eq!(ChLanceErrorOrigin::Unknown as u32, 0);
        assert_eq!(ChLanceErrorOrigin::Local as u32, 1);
        assert_eq!(ChLanceErrorOrigin::S3 as u32, 2);
    }

    #[test]
    fn classifies_nested_object_store_errors() {
        for expected in [
            ChLanceErrorKind::NotFound,
            ChLanceErrorKind::PermissionDenied,
            ChLanceErrorKind::Unauthenticated,
        ] {
            let lance_error: lance::Error = object_store_error(expected).into();
            assert_eq!(
                classify_lance_error(&lance_error, LanceOperation::Open),
                expected
            );
        }

        let lance_error: lance::Error = object_store_error(ChLanceErrorKind::Storage).into();
        assert_eq!(
            classify_lance_error(&lance_error, LanceOperation::Open),
            ChLanceErrorKind::Storage
        );
    }

    #[test]
    fn classifies_dataset_not_found_from_nested_error() {
        for expected in [
            ChLanceErrorKind::NotFound,
            ChLanceErrorKind::PermissionDenied,
            ChLanceErrorKind::Unauthenticated,
            ChLanceErrorKind::Storage,
        ] {
            let source = object_store_error(expected);
            assert_eq!(
                classify_dataset_not_found(&source, LanceOperation::Open),
                expected
            );
        }
    }

    #[test]
    fn classifies_arrow_decode_errors_as_corrupt_data() {
        let lance_error: lance::Error =
            arrow_schema::ArrowError::ParseError("invalid dataset metadata".to_string()).into();
        assert_eq!(
            classify_lance_error(&lance_error, LanceOperation::Open),
            ChLanceErrorKind::CorruptData
        );

        let mut invalid_varint = &[0x80_u8][..];
        let decode_error = prost::encoding::decode_varint(&mut invalid_varint).unwrap_err();
        let lance_error: lance::Error = decode_error.into();
        assert_eq!(
            classify_lance_error(&lance_error, LanceOperation::Open),
            ChLanceErrorKind::CorruptData
        );
    }

    #[test]
    fn preserves_kind_when_error_message_contains_null() {
        let mut error = empty_error();
        set_error(
            addr_of_mut!(error),
            FfiError::new(
                ChLanceErrorKind::Unsupported,
                ChLanceErrorOrigin::Local,
                "unsupported\0column",
            ),
        );

        assert_eq!(error.kind, ChLanceErrorKind::Unsupported as u32);
        assert_eq!(error.origin, ChLanceErrorOrigin::Local as u32);
        assert_eq!(
            unsafe { CStr::from_ptr(error.message) }.to_str().unwrap(),
            "Lance error contains an interior null byte"
        );

        unsafe {
            ch_lance_free_error(addr_of_mut!(error));
        }
        assert_eq!(error.kind, ChLanceErrorKind::None as u32);
        assert_eq!(error.origin, ChLanceErrorOrigin::Unknown as u32);
        assert!(error.message.is_null());
    }

    #[test]
    fn redacts_uri_user_info() {
        assert_eq!(
            redact_uri_user_info(
                "Cannot open https://alice:secret@example.com/dataset".to_string()
            ),
            "Cannot open https://<redacted>@example.com/dataset"
        );
    }

    #[test]
    fn open_s3_dataset_from_env_when_configured() {
        let Ok(uri) = std::env::var("CH_LANCE_TEST_S3_URI") else {
            return;
        };

        let mut storage_options = HashMap::new();
        for (env_name, option_name) in [
            ("CH_LANCE_TEST_S3_ENDPOINT", "aws_endpoint"),
            ("CH_LANCE_TEST_S3_REGION", "aws_region"),
            ("CH_LANCE_TEST_S3_ACCESS_KEY_ID", "aws_access_key_id"),
            (
                "CH_LANCE_TEST_S3_SECRET_ACCESS_KEY",
                "aws_secret_access_key",
            ),
        ] {
            if let Ok(value) = std::env::var(env_name) {
                storage_options.insert(option_name.to_string(), value);
            }
        }
        storage_options.insert("aws_allow_http".to_string(), "true".to_string());
        storage_options.insert(
            "aws_virtual_hosted_style_request".to_string(),
            "false".to_string(),
        );

        let runtime = Runtime::new().unwrap();
        let opened = runtime
            .block_on(open_dataset(DatasetOpenOptions {
                uri,
                storage_options: Some(storage_options),
                origin: ChLanceErrorOrigin::S3,
            }))
            .unwrap();
        let rows = runtime.block_on(opened.dataset.count_rows(None)).unwrap();
        assert_eq!(rows, 3);

        let scan_rows = runtime.block_on(async {
            let mut stream = opened.dataset.scan().try_into_stream().await.unwrap();
            let mut rows = 0;
            while let Some(batch) = stream.next().await {
                rows += batch.unwrap().num_rows();
            }
            rows
        });
        assert_eq!(scan_rows, 3);

        let uri = CString::new(std::env::var("CH_LANCE_TEST_S3_URI").unwrap()).unwrap();
        let endpoint = CString::new(std::env::var("CH_LANCE_TEST_S3_ENDPOINT").unwrap()).unwrap();
        let region = CString::new(
            std::env::var("CH_LANCE_TEST_S3_REGION").unwrap_or_else(|_| "us-east-1".to_string()),
        )
        .unwrap();
        let access_key =
            CString::new(std::env::var("CH_LANCE_TEST_S3_ACCESS_KEY_ID").unwrap()).unwrap();
        let secret_key =
            CString::new(std::env::var("CH_LANCE_TEST_S3_SECRET_ACCESS_KEY").unwrap()).unwrap();
        let options = ch_lance_dataset_options {
            uri: uri.as_ptr(),
            use_s3: true,
            s3_region: region.as_ptr(),
            s3_endpoint: endpoint.as_ptr(),
            s3_access_key_id: access_key.as_ptr(),
            s3_secret_access_key: secret_key.as_ptr(),
            s3_session_token: ptr::null(),
            s3_role_arn: ptr::null(),
            s3_role_session_name: ptr::null(),
            s3_use_environment_credentials: false,
            s3_no_sign_request: false,
            s3_allow_http: true,
            s3_virtual_hosted_style_request: false,
            s3_request_timeout_ms: 0,
            s3_connect_timeout_ms: 0,
            s3_ca_certificates_pem: ptr::null(),
            cancel: ptr::null_mut(),
        };
        let mut error = empty_error();
        let dataset = unsafe { ch_lance_open_dataset(&options, addr_of_mut!(error)) };
        assert!(!dataset.is_null());

        let mut snapshot = ch_lance_snapshot_info::default();
        assert!(unsafe {
            ch_lance_current_snapshot(
                dataset,
                addr_of_mut!(snapshot),
                ptr::null_mut(),
                addr_of_mut!(error),
            )
        });
        let projection = [
            CString::new("id").unwrap(),
            CString::new("name").unwrap(),
            CString::new("score").unwrap(),
        ];
        let projection_ptrs = projection
            .iter()
            .map(|value| value.as_ptr())
            .collect::<Vec<_>>();
        let scan_options = ch_lance_scan_options {
            snapshot,
            projection: ch_lance_string_list {
                values: projection_ptrs.as_ptr(),
                size: projection_ptrs.len(),
            },
            predicate: ptr::null(),
            need_only_count: false,
            max_block_size: 8192,
            limit: 0,
            cancel: ptr::null_mut(),
            scan_unordered: false,
            fragment_readahead: 0,
            batch_readahead: 0,
            io_buffer_size: 0,
            fragment_ids: ptr::null(),
            fragment_ids_size: 0,
            queue_capacity: 0,
            queue_bytes: 0,
        };
        let scan = unsafe { ch_lance_plan_scan(dataset, &scan_options, addr_of_mut!(error)) };
        assert!(!scan.is_null());
        let mut schema = FFI_ArrowSchema::empty();
        assert!(unsafe {
            ch_lance_export_scan_schema(scan, addr_of_mut!(schema), addr_of_mut!(error))
        });
        let mut ffi_rows = 0;
        loop {
            let mut array = FFI_ArrowArray::empty();
            let mut batch_rows = 0;
            let mut batch_bytes = 0;
            let mut has_batch = false;
            assert!(unsafe {
                ch_lance_next_batch(
                    scan,
                    addr_of_mut!(array),
                    addr_of_mut!(batch_rows),
                    addr_of_mut!(batch_bytes),
                    addr_of_mut!(has_batch),
                    addr_of_mut!(error),
                )
            });
            if !has_batch {
                break;
            }
            let struct_data = unsafe { from_ffi(array, &schema) }.unwrap();
            let batch = StructArray::from(make_array(struct_data).to_data());
            assert_eq!(batch_rows as usize, batch.len());
            ffi_rows += batch.len();
            drop(batch);
            unsafe {
                ch_lance_release_batch(scan, batch_bytes);
            }
        }
        assert_eq!(ffi_rows, 3);
        unsafe {
            ch_lance_free_scan(scan);
            ch_lance_free_dataset(dataset);
        }
    }

    /// Generate `tests/queries/0_stateless/data_lance/multi_frag.lance` when
    /// `LANCE_MULTI_FRAG_OUT` is set to an absolute or relative output path.
    ///
    /// ```text
    /// LANCE_MULTI_FRAG_OUT=../../tests/queries/0_stateless/data_lance/multi_frag.lance \
    ///   cargo test -p _ch_rust_lance write_stateless_multi_frag_fixture -- --exact --nocapture
    /// ```
    #[test]
    fn write_stateless_multi_frag_fixture() {
        use lance::dataset::WriteParams;
        use std::fs;
        use std::path::PathBuf;

        let Ok(out) = std::env::var("LANCE_MULTI_FRAG_OUT") else {
            return;
        };
        let out_path = PathBuf::from(&out);
        if out_path.exists() {
            fs::remove_dir_all(&out_path).expect("remove existing multi_frag.lance");
        }
        if let Some(parent) = out_path.parent() {
            fs::create_dir_all(parent).expect("create parent for multi_frag.lance");
        }

        // 64 rows, max_rows_per_file=8 → 8 fragments.
        let ids: Vec<i64> = (1..=64).collect();
        let names: Vec<String> = ids.iter().map(|id| format!("n{}", id)).collect();
        let name_refs: Vec<&str> = names.iter().map(String::as_str).collect();
        let batch = RecordBatch::try_from_iter(vec![
            (
                "id",
                Arc::new(arrow_array::Int64Array::from(ids)) as arrow_array::ArrayRef,
            ),
            (
                "name",
                Arc::new(StringArray::from(name_refs)) as arrow_array::ArrayRef,
            ),
        ])
        .unwrap();
        let schema = batch.schema();
        let reader = RecordBatchIterator::new(vec![Ok(batch)].into_iter(), schema);
        let params = WriteParams {
            max_rows_per_file: 8,
            ..Default::default()
        };
        Runtime::new()
            .unwrap()
            .block_on(Dataset::write(
                reader,
                out_path.to_str().unwrap(),
                Some(params),
            ))
            .expect("write multi_frag.lance");

        let ds = Runtime::new()
            .unwrap()
            .block_on(Dataset::open(out_path.to_str().unwrap()))
            .expect("reopen multi_frag.lance");
        let n_frags = ds.get_fragments().len();
        assert!(
            n_frags >= 8,
            "expected at least 8 fragments, got {}",
            n_frags
        );
        eprintln!(
            "Wrote multi_frag.lance to {} with {} fragments",
            out_path.display(),
            n_frags
        );
    }
}
