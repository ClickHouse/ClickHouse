//! C bindings over the `vortex` crate for ClickHouse's `Vortex` input and output formats.
//! Scans export ClickHouse columns. Reads and writes are delegated back
//! through callbacks, so a file is always accessed through ClickHouse's own buffers - local disk,
//! S3, HTTP - with their throttling and accounting.
//!
//! Nothing here owns a thread. An `FFI_VortexRuntime` is two queues of pending work plus a way to
//! report that something became runnable; who runs it, when, and on how many threads is the
//! caller's decision, and the two queues can go to different thread pools. Without a notification
//! callback the runtime only advances on the thread already inside a call, which is enough for
//! opening a file and for writing one; a writer given a runtime with a callback compresses on the
//! caller's threads as well.
//!
//! Anything that can fail takes a `char ** error`. On failure it points at a message the caller has
//! to release with `vortex_ffi_free_string`.

// The handle and value types spell out that they live on the C boundary, the way `FFI_ArrowSchema`
// and `FFI_ArrowArray` do in the signatures right next to them.
#![allow(non_camel_case_types)]
// The expression builders are called through function pointers, which Clang CFI checks against the C type.
#![feature(cfi_encoding)]

mod exporter;
pub use exporter::FFI_VortexColumn;

use std::any::Any;
use std::cell::RefCell;
use std::ffi::{c_char, c_void, CStr, CString};
use std::future::Future;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::pin::pin;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::task::{Context, Poll, Waker};

use arrow_array::ffi::{from_ffi, FFI_ArrowArray, FFI_ArrowSchema};
use arrow_array::{RecordBatch, StructArray};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use async_task::Runnable;
use concurrent_queue::ConcurrentQueue;
use futures::future::BoxFuture;
use futures::{FutureExt, StreamExt};
use vortex::array::buffer::BufferHandle;
use vortex::array::VortexSessionExecute;
use vortex::arrow::ArrowSessionExt;
use vortex::buffer::{Alignment, Buffer, ByteBufferMut};
use vortex::compressor::BtrBlocksCompressorBuilder;
use vortex::dtype::extension::{ExtDType, ExtVTable};
use vortex::dtype::{DType, FieldName, Nullability};
use vortex::error::{vortex_err, VortexResult};
use vortex::expr::{
    and, compare, get_item, is_null, lit, merge, not, or, pack, root, select, Expression,
};
use vortex::extension::datetime::{Date, TimeUnit, Timestamp, TimestampOptions};
use vortex::file::{
    OpenOptionsSessionExt, VortexFile, WriteOptionsSessionExt, WriteStrategyBuilder,
};
use vortex::io::runtime::{AbortHandle, AbortHandleRef, Executor, Handle, Task};
use vortex::io::session::RuntimeSessionExt;
use vortex::io::{CoalesceConfig, IoBuf, VortexReadAt, VortexWrite};
use vortex::layout::layouts::row_idx::row_idx;
use vortex::scalar::Scalar;
use vortex::scalar_fn::builtin::operators::CompareOperator;
use vortex::scan::selection::Selection;
use vortex::scan::strict_sorted_buffer::StrictSortedBuffer;
use vortex::session::VortexSession;
use vortex::VortexSessionDefault;

/// Reads `length` bytes at `offset` into `out`. Returns zero on success. Called from the threads
/// that run the IO queue, concurrently when `io_concurrency` is greater than 1.
pub type FFI_VortexReadCallback =
    unsafe extern "C" fn(context: *mut c_void, offset: u64, length: u64, out: *mut u8) -> i32;

/// Consumes `length` bytes of the file being written. Returns zero on success.
pub type FFI_VortexWriteCallback =
    unsafe extern "C" fn(context: *mut c_void, data: *const u8, length: u64) -> i32;

/// The queue a task waits in.
// `repr(C)`, not `repr(i32)`: CFI encodes a `repr(C)` type in a callback signature by its name,
// as C++ does, so the type id of `FFI_VortexTaskReadyCallback` matches the C++ callback.
#[repr(C)]
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum FFI_VortexTaskQueue {
    /// Decoding, filtering and exporting columns: work that needs a core.
    CPU = 0,
    /// Work that calls the read callback and blocks until it returns.
    IO = 1,
}

const NUM_QUEUES: usize = 2;

/// Reports that a task of this queue became runnable. It must not call back into the library:
/// schedule `vortex_ffi_runtime_run` somewhere and return. Can be called on any thread, and
/// synchronously from inside any call that woke a task.
/// Optional: a null callback gives a runtime that only advances inside FFI calls. The `Option` is
/// part of the alias so that the generated header sees a plain, nullable function pointer.
pub type FFI_VortexTaskReadyCallback =
    Option<unsafe extern "C" fn(context: *mut c_void, queue: FFI_VortexTaskQueue)>;

/// The whole of the threading in this crate. Futures that Vortex spawns become `Runnable`s in one
/// of the two queues, and a `Runnable` only ever runs inside `vortex_ffi_runtime_run` or
/// `block_on`.
struct HostRuntime {
    queues: [ConcurrentQueue<Runnable>; NUM_QUEUES],
    notify: FFI_VortexTaskReadyCallback,
    /// The caller's pointer, as an integer to keep this struct `Send`.
    context: usize,
    /// Used when scheduling: work whose runtime is already gone is dropped rather than queued.
    weak_self: Weak<HostRuntime>,
    /// Threads inside `block_on` on this runtime, which have to be woken when work is queued.
    parked: Mutex<Vec<(u64, parking::Unparker)>>,
    num_parked: AtomicUsize,
    next_parked_id: AtomicU64,
}

impl HostRuntime {
    fn new(context: usize, notify: FFI_VortexTaskReadyCallback) -> Arc<Self> {
        Arc::new_cyclic(|weak_self| Self {
            queues: [ConcurrentQueue::unbounded(), ConcurrentQueue::unbounded()],
            notify,
            context,
            weak_self: weak_self.clone(),
            parked: Mutex::new(Vec::new()),
            num_parked: AtomicUsize::new(0),
            next_parked_id: AtomicU64::new(0),
        })
    }

    /// The handle Vortex spawns through. Deliberately a weak reference: the runtime is kept alive
    /// by the reader or writer that owns it.
    fn handle(self: &Arc<Self>) -> Handle {
        let executor: Arc<dyn Executor> = self.clone();
        Handle::new(Arc::downgrade(&executor))
    }

    fn spawn_on(
        &self,
        queue: FFI_VortexTaskQueue,
        future: BoxFuture<'static, ()>,
    ) -> AbortHandleRef {
        let weak = self.weak_self.clone();
        // Scheduling happens synchronously inside whatever woke the task, and that can hold a
        // lock: `kanal` wakes the other side of a channel with the channel locked. So nothing is
        // dropped here, neither the task nor the runtime if this turns out to be its last
        // reference: their futures may take the very same lock when dropped, which would
        // deadlock the thread on itself.
        let schedule = move |runnable: Runnable| match weak.upgrade() {
            // Work scheduled after its runtime is gone is dropped, which drops its future.
            None => defer_drop(Box::new(runnable)),
            Some(runtime) => {
                runtime.enqueue(queue, runnable);
                if let Some(runtime) = Arc::into_inner(runtime) {
                    defer_drop(Box::new(runtime));
                }
            }
        };
        // A panic of the future is not caught here. Everything Vortex spawns through its `Handle`
        // already catches it and re-raises it at the join site, and anything else unwinds out of
        // `Runnable::run` into the `ffi_wrap` of `vortex_ffi_runtime_run`, which reports it as an
        // error, or through `block_on` into the `ffi_wrap` of the call that is blocking.
        let (runnable, task) = async_task::spawn(future, schedule);
        runnable.schedule();
        Box::new(HostAbortHandle { task: Some(task) })
    }

    fn enqueue(&self, queue: FFI_VortexTaskQueue, runnable: Runnable) {
        // Unbounded and never closed, so this cannot fail.
        let _ = self.queues[queue as usize].push(runnable);
        if let Some(notify) = self.notify {
            unsafe { notify(self.context as *mut c_void, queue) };
        }
        if self.num_parked.load(Ordering::Acquire) > 0 {
            let parked = self.parked.lock().unwrap_or_else(|e| e.into_inner());
            for (_, unparker) in parked.iter() {
                unparker.unpark();
            }
        }
    }

    fn run(&self, queue: FFI_VortexTaskQueue, max_tasks: usize) -> usize {
        let mut count = 0;
        while count < max_tasks {
            match self.queues[queue as usize].pop() {
                Err(_) => break,
                Ok(runnable) => {
                    runnable.run();
                    count += 1;
                }
            }
        }
        count
    }

    fn pending(&self, queue: FFI_VortexTaskQueue) -> usize {
        self.queues[queue as usize].len()
    }

    /// Runs this runtime on the calling thread until `future` completes. This is what lets the
    /// calls that are synchronous from outside work whether or not the caller drives the queues.
    fn block_on<F: Future>(self: &Arc<Self>, future: F) -> F::Output {
        let parker = parking::Parker::new();
        let unparker = parker.unparker();
        let id = self.next_parked_id.fetch_add(1, Ordering::Relaxed);
        {
            let mut parked = self.parked.lock().unwrap_or_else(|e| e.into_inner());
            parked.push((id, unparker.clone()));
        }
        // Published only after the unparker is in the list, so that whoever observes the count
        // also observes the unparker.
        self.num_parked.fetch_add(1, Ordering::Release);
        // Unregisters on the way out, including when a task run below panics and the panic unwinds
        // through here to the `ffi_wrap` of the blocking call.
        let _registration = ParkedRegistration { runtime: self, id };

        let waker = Waker::from(unparker);
        let mut context = Context::from_waker(&waker);
        let mut future = pin!(future);
        let output = loop {
            if let Poll::Ready(output) = future.as_mut().poll(&mut context) {
                break output;
            }
            // The caller's threads may be draining the same queues; whichever gets the task runs
            // it, and the waker wakes this thread when the future can make progress.
            if self.run(FFI_VortexTaskQueue::CPU, 1) > 0 || self.run(FFI_VortexTaskQueue::IO, 1) > 0
            {
                continue;
            }
            parker.park();
        };
        output
    }
}

thread_local! {
    /// What `defer_drop` was given on this thread and `drop_deferred` did not drop yet. Per thread,
    /// so that a value is dropped on the way out of the very call that deferred it: ClickHouse
    /// accounts the memory a thread frees to the query that thread runs, and a process-wide list
    /// would let one query free, and be credited for, what another one allocated.
    static DEFERRED_DROPS: RefCell<Vec<Box<dyn Send>>> = const { RefCell::new(Vec::new()) };
}

/// Keeps `value` for `drop_deferred`, for a caller that cannot tell which locks are held around it.
fn defer_drop(value: Box<dyn Send>) {
    let mut value = Some(value);
    let _ = DEFERRED_DROPS.try_with(|deferred| deferred.borrow_mut().extend(value.take()));
    // The thread is exiting and its list is already gone. Dropping here could take a lock that is
    // held around this call, so the value is leaked instead.
    if let Some(value) = value {
        std::mem::forget(value);
    }
}

/// Drops everything given to `defer_drop` on this thread, including what is deferred while
/// dropping. Called on the way out of every FFI call, where no lock of the library is held.
fn drop_deferred() {
    loop {
        let Ok(values) =
            DEFERRED_DROPS.try_with(|deferred| std::mem::take(&mut *deferred.borrow_mut()))
        else {
            return;
        };
        if values.is_empty() {
            return;
        }
        drop(values);
    }
}

/// Runs `drop_deferred` when dropped, so also when a panic unwinds.
struct DropDeferredOnExit;

impl Drop for DropDeferredOnExit {
    fn drop(&mut self) {
        drop_deferred();
    }
}

/// A thread inside `HostRuntime::block_on`, removed from the parked list when dropped.
struct ParkedRegistration<'a> {
    runtime: &'a HostRuntime,
    id: u64,
}

impl Drop for ParkedRegistration<'_> {
    fn drop(&mut self) {
        self.runtime.num_parked.fetch_sub(1, Ordering::Release);
        let mut parked = self
            .runtime
            .parked
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        parked.retain(|(parked_id, _)| *parked_id != self.id);
    }
}

impl Executor for HostRuntime {
    fn spawn(&self, future: BoxFuture<'static, ()>) -> AbortHandleRef {
        self.spawn_on(FFI_VortexTaskQueue::CPU, future)
    }

    fn spawn_io(&self, future: BoxFuture<'static, ()>) -> AbortHandleRef {
        self.spawn_on(FFI_VortexTaskQueue::IO, future)
    }

    fn spawn_cpu(&self, task: Box<dyn FnOnce() + Send + 'static>) -> AbortHandleRef {
        self.spawn_on(FFI_VortexTaskQueue::CPU, async move { task() }.boxed())
    }

    fn spawn_blocking_io(&self, task: Box<dyn FnOnce() + Send + 'static>) -> AbortHandleRef {
        self.spawn_on(FFI_VortexTaskQueue::IO, async move { task() }.boxed())
    }
}

/// Aborting drops the `async_task::Task`, which drops the future as soon as the task is idle.
/// Dropping the handle without aborting detaches the task instead, and it runs to completion.
struct HostAbortHandle {
    task: Option<async_task::Task<()>>,
}

impl AbortHandle for HostAbortHandle {
    fn abort(mut self: Box<Self>) {
        drop(self.task.take());
    }
}

impl Drop for HostAbortHandle {
    fn drop(&mut self) {
        if let Some(task) = self.task.take() {
            task.detach();
        }
    }
}

pub struct FFI_VortexRuntime {
    inner: Arc<HostRuntime>,
}

/// Creates a runtime. A null `notify`, together with `context`, gives one that only advances
/// inside FFI calls. It has to outlive every reader, scan and writer created on it.
#[no_mangle]
pub unsafe extern "C" fn vortex_ffi_runtime_new(
    context: *mut c_void,
    notify: FFI_VortexTaskReadyCallback,
) -> *mut FFI_VortexRuntime {
    Box::into_raw(Box::new(FFI_VortexRuntime {
        inner: HostRuntime::new(context as usize, notify),
    }))
}

/// Runs up to `max_tasks` runnable tasks of the queue, 0 meaning no limit, and returns how many
/// were run. Returns -1 if a panic was caught; no panic ever crosses the boundary.
///
/// Any number of threads may run the same queue at once. A task may queue further tasks, on either
/// queue, which is reported through the notification callback.
#[no_mangle]
pub unsafe extern "C" fn vortex_ffi_runtime_run(
    runtime: *const FFI_VortexRuntime,
    queue: FFI_VortexTaskQueue,
    max_tasks: u32,
    error: *mut *mut c_char,
) -> i64 {
    unsafe {
        ffi_wrap(error, -1, || {
            let runtime = &*runtime;
            let max_tasks = if max_tasks == 0 {
                usize::MAX
            } else {
                max_tasks as usize
            };
            Ok(runtime.inner.run(queue, max_tasks) as i64)
        })
    }
}

/// Returns the number of tasks waiting in the given queue. Safe to call from any thread.
#[no_mangle]
pub unsafe extern "C" fn vortex_ffi_runtime_pending(
    runtime: *const FFI_VortexRuntime,
    queue: FFI_VortexTaskQueue,
) -> u64 {
    unsafe { (*runtime).inner.pending(queue) as u64 }
}

/// Frees the runtime. Everything created on it has to be freed first, and no thread may be inside
/// `vortex_ffi_runtime_run` on it.
#[no_mangle]
pub unsafe extern "C" fn vortex_ffi_runtime_free(runtime: *mut FFI_VortexRuntime) {
    if !runtime.is_null() {
        let _drop_deferred = DropDeferredOnExit;
        unsafe { drop(Box::from_raw(runtime)) };
    }
}

pub struct FFI_VortexReader {
    session: VortexSession,
    runtime: Arc<HostRuntime>,
    file: VortexFile,
    schema: SchemaRef,
    /// Taken while a scan of this reader is alive. Sibling scans would share the read callback's
    /// context and would each get the reader's whole `io_concurrency`, so a reader that was
    /// downgraded to one read at a time would see several, which is exactly what it cannot take.
    scan_slot: Arc<AtomicBool>,
}

/// Holds the reader's scan slot until the scan that took it owns it.
struct ScanSlotGuard {
    slot: Arc<AtomicBool>,
    held: bool,
}

impl ScanSlotGuard {
    /// Takes the slot, or reports that a scan already has it.
    fn take(slot: &Arc<AtomicBool>) -> Result<Self, String> {
        if slot.swap(true, Ordering::AcqRel) {
            return Err("a scan of this Vortex reader is already alive".to_string());
        }
        Ok(Self {
            slot: slot.clone(),
            held: true,
        })
    }

    /// Passes the slot on to the scan, which gives it back when it is freed.
    fn into_slot(mut self) -> Arc<AtomicBool> {
        self.held = false;
        self.slot.clone()
    }
}

impl Drop for ScanSlotGuard {
    fn drop(&mut self) {
        if self.held {
            self.slot.store(false, Ordering::Release);
        }
    }
}

pub struct FFI_VortexScan {
    /// What every chunk of this scan is exported with: the file schema cut to the columns asked for.
    schema: SchemaRef,
    /// How much the scan is allowed to have in the air. One is claimed before a split is started
    /// and comes back when the caller is done with the chunk. Closing the channel calls the scan
    /// off entirely.
    permits: kanal::AsyncReceiver<()>,
    /// Starts the split tasks and announces the end. Dropping it takes them down with it.
    driver: Mutex<Option<Task<()>>>,
    /// The reader's scan slot, given back when this scan is freed.
    scan_slot: Arc<AtomicBool>,
}

impl Drop for FFI_VortexScan {
    fn drop(&mut self) {
        self.scan_slot.store(false, Ordering::Release);
    }
}

#[cfi_encoding = "20FFI_VortexExpression"]
pub struct FFI_VortexExpression(Expression);

pub struct FFI_VortexWriter {
    session: VortexSession,
    runtime: Arc<HostRuntime>,
    schema: SchemaRef,
    writer: Option<vortex::file::Writer<'static>>,
}

unsafe fn set_error(error: *mut *mut c_char, message: String) {
    if error.is_null() {
        return;
    }
    let message = CString::new(message.replace('\0', " "))
        .unwrap_or_else(|_| CString::new("invalid error message").expect("valid literal"));
    unsafe {
        *error = message.into_raw();
    }
}

fn panic_message(panic: &(dyn Any + Send)) -> String {
    let message = panic
        .downcast_ref::<&str>()
        .map(|s| s.to_string())
        .or_else(|| panic.downcast_ref::<String>().cloned())
        .unwrap_or_else(|| "unknown panic".to_string());
    format!("panic: {message}")
}

/// Runs `f` and turns anything that goes wrong, an error or a panic, into a message in `error` and
/// a return of `on_error`.
unsafe fn ffi_wrap<T, F>(error: *mut *mut c_char, on_error: T, f: F) -> T
where
    F: FnOnce() -> Result<T, String>,
{
    let _drop_deferred = DropDeferredOnExit;
    match catch_unwind(AssertUnwindSafe(f)) {
        Ok(Ok(value)) => value,
        Ok(Err(message)) => {
            unsafe { set_error(error, message) };
            on_error
        }
        Err(panic) => {
            unsafe { set_error(error, panic_message(panic.as_ref())) };
            on_error
        }
    }
}

/// `VortexReadAt` on top of the caller's read callback. A read is queued as IO work, so it holds
/// whichever thread picked it up for as long as the callback takes, while decoding carries on.
#[derive(Clone)]
struct CallbackReader {
    context: usize,
    read: FFI_VortexReadCallback,
    size: u64,
    concurrency: usize,
    /// When to merge neighbouring segment reads into one call. `None` asks for one call apiece.
    coalesce: Option<CoalesceConfig>,
    handle: Handle,
}

impl VortexReadAt for CallbackReader {
    fn coalesce_config(&self) -> Option<CoalesceConfig> {
        self.coalesce
    }

    fn concurrency(&self) -> usize {
        self.concurrency
    }

    fn size(&self) -> BoxFuture<'static, VortexResult<u64>> {
        let size = self.size;
        async move { Ok(size) }.boxed()
    }

    fn read_at(
        &self,
        offset: u64,
        length: usize,
        alignment: Alignment,
    ) -> BoxFuture<'static, VortexResult<BufferHandle>> {
        let this = self.clone();
        self.handle
            .spawn_blocking(move || {
                if offset
                    .checked_add(length as u64)
                    .is_none_or(|end| end > this.size)
                {
                    return Err(std::io::Error::from(std::io::ErrorKind::UnexpectedEof).into());
                }
                // The callback either writes all `length` bytes or fails, so there is nothing to
                // gain from zeroing this first.
                let mut buffer = ByteBufferMut::with_capacity_aligned(length, alignment);
                let result = unsafe {
                    (this.read)(
                        this.context as *mut c_void,
                        offset,
                        length as u64,
                        buffer.spare_capacity_mut().as_mut_ptr().cast(),
                    )
                };
                if result != 0 {
                    return Err(vortex_err!("ClickHouse read callback failed"));
                }
                unsafe { buffer.set_len(length) };
                Ok(BufferHandle::new_host(buffer.freeze()))
            })
            .boxed()
    }
}

fn make_session(runtime: &Arc<HostRuntime>) -> VortexSession {
    VortexSession::default().with_handle(runtime.handle())
}

/// Zero-initialize for one read at a time and no merging.
#[repr(C)]
pub struct FFI_VortexReaderOptions {
    /// How many reads may be outstanding, 0 and 1 both meaning one. Above that the read callback
    /// has to tolerate being on several threads at once.
    pub io_concurrency: u32,
    /// Two segment reads are merged into one call when no more than `coalesce_max_gap_bytes`
    /// separate them and the result stays under `coalesce_max_read_bytes`. Both zero disables
    /// merging.
    pub coalesce_max_gap_bytes: u64,
    pub coalesce_max_read_bytes: u64,
}

/// Opens a file for reading. It is accessed through `read` with the given `context`; `file_size`
/// has to be the exact size of the file, and `options` may be null. Reading the footer happens on
/// the calling thread, so the runtime does not have to be driven yet. Returns null on failure.
#[no_mangle]
pub unsafe extern "C" fn vortex_ffi_reader_open(
    runtime: *const FFI_VortexRuntime,
    context: *mut c_void,
    read: FFI_VortexReadCallback,
    file_size: u64,
    options: *const FFI_VortexReaderOptions,
    error: *mut *mut c_char,
) -> *mut FFI_VortexReader {
    unsafe {
        ffi_wrap(error, std::ptr::null_mut(), || {
            let runtime = (*runtime).inner.clone();
            let mut concurrency = 1usize;
            let mut coalesce = None;
            if !options.is_null() {
                let options = &*options;
                concurrency = std::cmp::max(options.io_concurrency, 1) as usize;
                if options.coalesce_max_gap_bytes != 0 || options.coalesce_max_read_bytes != 0 {
                    coalesce = Some(CoalesceConfig::new(
                        options.coalesce_max_gap_bytes,
                        options.coalesce_max_read_bytes,
                    ));
                }
            }
            let session = make_session(&runtime);
            let source = CallbackReader {
                context: context as usize,
                read,
                size: file_size,
                concurrency,
                coalesce,
                handle: runtime.handle(),
            };
            let file = runtime
                .block_on(
                    session
                        .open_options()
                        .with_file_size(file_size)
                        .open_read(source),
                )
                .map_err(|e| e.to_string())?;
            let schema = Arc::new(
                session
                    .arrow()
                    .to_arrow_schema(file.dtype())
                    .map_err(|e| e.to_string())?,
            );
            Ok(Box::into_raw(Box::new(FFI_VortexReader {
                session,
                runtime,
                file,
                schema,
                scan_slot: Arc::new(AtomicBool::new(false)),
            })))
        })
    }
}

/// Returns the total number of rows in the file.
#[no_mangle]
pub unsafe extern "C" fn vortex_ffi_reader_row_count(reader: *const FFI_VortexReader) -> u64 {
    unsafe { (*reader).file.row_count() }
}

/// Exports the file schema into `out_schema`, which the caller then owns and has to release.
/// Returns zero on success.
#[no_mangle]
pub unsafe extern "C" fn vortex_ffi_reader_schema(
    reader: *const FFI_VortexReader,
    out_schema: *mut FFI_ArrowSchema,
    error: *mut *mut c_char,
) -> i32 {
    unsafe {
        ffi_wrap(error, -1, || {
            let reader = &*reader;
            let ffi_schema =
                FFI_ArrowSchema::try_from(reader.schema.as_ref()).map_err(|e| e.to_string())?;
            std::ptr::write(out_schema, ffi_schema);
            Ok(0)
        })
    }
}

/// Frees the reader. Every scan created on it has to be freed first.
#[no_mangle]
pub unsafe extern "C" fn vortex_ffi_reader_free(reader: *mut FFI_VortexReader) {
    if !reader.is_null() {
        let _drop_deferred = DropDeferredOnExit;
        unsafe { drop(Box::from_raw(reader)) };
    }
}

/// A `VortexWrite` on top of the caller's write callback. The bytes are written by the future that
/// `vortex_ffi_writer_write` and `vortex_ffi_writer_finish` poll on the calling thread, never by a
/// task in the runtime's queues, so the callback only ever runs on the thread inside one of these
/// calls, even when the caller's threads compress.
struct CallbackWriter {
    context: usize,
    write: FFI_VortexWriteCallback,
}

impl VortexWrite for CallbackWriter {
    fn write_all<B: IoBuf>(
        &mut self,
        buffer: B,
    ) -> impl std::future::Future<Output = std::io::Result<B>> {
        let slice = buffer.as_slice();
        let result = unsafe {
            (self.write)(
                self.context as *mut c_void,
                slice.as_ptr(),
                slice.len() as u64,
            )
        };
        std::future::ready(if result == 0 {
            Ok(buffer)
        } else {
            Err(std::io::Error::other("ClickHouse write callback failed"))
        })
    }

    fn flush(&mut self) -> impl std::future::Future<Output = std::io::Result<()>> {
        std::future::ready(Ok(()))
    }

    fn shutdown(&mut self) -> impl std::future::Future<Output = std::io::Result<()>> {
        std::future::ready(Ok(()))
    }
}

/// The name of the row index column: `_row_index`, prefixed with more underscores until no column
/// of `schema` has it. The reader in ClickHouse picks the same name by the same rule.
fn row_index_column_name(schema: &Schema) -> String {
    let mut name = String::from("_row_index");
    while schema.field_with_name(&name).is_ok() {
        name.insert(0, '_');
    }
    name
}

/// Nothing here is required: zero-initialize to read every row of every column.
#[repr(C)]
pub struct FFI_VortexScanOptions {
    /// The top-level columns to read, in this order. Null means all of them.
    pub columns: *const *const c_char,
    pub num_columns: u64,
    /// Only the rows matching it are returned. A split that the filter rules out produces no rows
    /// at all, while inside a split the filter drives row selection and lazy materialization, so a
    /// row that does not match it can still be decoded. Null means no filter.
    pub filter: *const FFI_VortexExpression,
    /// The row range `[row_range_begin, row_range_end)`. Both zero means the whole file.
    pub row_range_begin: u64,
    pub row_range_end: u64,

    pub row_selection_begin: *const u64,
    /// Zero means the whole file.
    pub row_selection_len: u64,

    /// Prepends a non-nullable `UInt64` column with the index of each row in the file. It is named
    /// `_row_index`, with as many more leading underscores as it takes not to collide with a
    /// projected column, so a file that has a column of that name can still be read with it.
    pub row_index_column: bool,

    /// The number of splits that may be in flight at once: being read, being decoded, or already
    /// handed over and not yet released. 0 selects the default. This is what keeps the scan from
    /// running ahead of the caller; the reads underneath are bounded separately by
    /// `io_concurrency` and `coalesce_max_read_bytes`.
    pub max_splits_in_flight: u32,

    /// Whether a split the filter emptied is still handed to `on_chunk` as a null pointer. It only
    /// tells the caller that the file order moved on, so a caller that does not restore the file
    /// order has nothing to do with it - and on a selective scan almost every split is empty, so
    /// reporting them costs far more than the rows do.
    pub report_empty_splits: bool,
}

/// The callbacks a scan reports to. Both run on the caller's own threads, possibly several at a
/// time. The chunk callback can read its column exporters. Neither callback may call scan or
/// runtime functions. Chunks can arrive before `vortex_ffi_scan_create` returns the scan handle,
/// so the chunk callback stops the scan by returning nonzero. The finish callback runs
/// inside the scan's own driver task, which `vortex_ffi_scan_cancel` would drop from under itself.
/// `vortex_ffi_scan_cancel` and `vortex_ffi_scan_release` are for the other threads of the caller.
#[repr(C)]
#[derive(Clone, Copy)]
pub struct FFI_VortexScanCallbacks {
    pub context: *mut c_void,
    /// Delivers a decoded split, borrowed until the callback returns. The callback reads it in
    /// blocks with `vortex_ffi_split_next`.
    /// With `report_empty_splits`, a null pointer reports an empty split so the caller can restore
    /// file order. A nonzero return stops the scan and reports an error through `on_finish`.
    pub on_chunk: unsafe extern "C" fn(
        context: *mut c_void,
        split: *mut FFI_VortexSplit,
        split_index: u64,
    ) -> i32,
    /// Reports the end of the scan, exactly once: null if every split was delivered, otherwise
    /// a message that is only valid for the duration of the call. Every other outcome - a failed
    /// split, a non-zero return from `on_chunk`, a panic in the driver - is reported here; the one
    /// scan that reports nothing is one the caller cancelled, and a `vortex_ffi_scan_cancel` from
    /// another thread can land at any point, so a cancelling caller must not wait for this. After a
    /// failure a split task already in flight can still reach `on_chunk`, so the context has to
    /// outlive the caller's last pass over the queues.
    pub on_finish: unsafe extern "C" fn(context: *mut c_void, error: *const c_char),
}

/// The decoded columns of a split and the next row to export.
// The C representation gives the chunk callback the same CFI type name in Rust and C++.
#[repr(C)]
pub struct FFI_VortexSplit {
    root: FFI_VortexColumn,
    offset: usize,
}

/// A borrowed row range and the dimensions needed to allocate its ClickHouse buffers.
#[repr(C)]
#[derive(Clone, Copy)]
pub struct FFI_VortexColumnView {
    pub column: *const FFI_VortexColumn,
    pub offset: usize,
    pub rows: usize,
    pub value_bytes: usize,
    pub num_children: usize,
    /// The ClickHouse type of the values that `vortex_ffi_column_write` writes, or null if the
    /// column writes no values. A timestamp type has no time zone.
    pub clickhouse_type: *const c_char,
}

/// Takes the next block of up to `max_rows` rows and sets `last` when no rows are left. The view
/// and its children are valid until `on_chunk` returns.
///
/// # Safety
/// `split` must be the split of the current `on_chunk` call, `max_rows` must be positive, and
/// `last` must be writable.
#[no_mangle]
pub unsafe extern "C" fn vortex_ffi_split_next(
    split: *mut FFI_VortexSplit,
    max_rows: usize,
    last: *mut bool,
) -> FFI_VortexColumnView {
    let split = unsafe { &mut *split };

    let end = split
        .offset
        .saturating_add(max_rows)
        .min(split.root.validity.len());
    let view = split.root.view(split.offset..end);
    split.offset = end;

    unsafe { *last = end == split.root.validity.len() };
    view
}

/// Returns a child view covering the parent rows or their list elements.
///
/// # Safety
/// `view` must be an unmodified view of a live split and `index` must be below `num_children`.
#[no_mangle]
pub unsafe extern "C" fn vortex_ffi_column_child(
    view: FFI_VortexColumnView,
    index: usize,
) -> FFI_VortexColumnView {
    unsafe { &*view.column }.child_view(view.offset..view.offset + view.rows, index)
}

/// Fills the host column's value storage, end offsets and byte null map.
///
/// # Safety
/// `view` must be an unmodified view of a live split. Each output buffer
/// must be disjoint, aligned and writable for its given length. Empty buffers may be null.
/// A non-null `error` must point to a writable error pointer.
#[no_mangle]
pub unsafe extern "C" fn vortex_ffi_column_write(
    view: FFI_VortexColumnView,
    values: *mut u8,
    value_bytes: usize,
    offsets: *mut u64,
    num_offsets: usize,
    nulls: *mut u8,
    num_nulls: usize,
    error: *mut *mut c_char,
) -> i32 {
    unsafe fn buffer<'a, T>(ptr: *mut T, len: usize) -> &'a mut [std::mem::MaybeUninit<T>] {
        if len == 0 {
            &mut []
        } else {
            unsafe { std::slice::from_raw_parts_mut(ptr.cast(), len) }
        }
    }
    unsafe {
        ffi_wrap(error, -1, || {
            (*view.column)
                .write(
                    view,
                    buffer(values, value_bytes),
                    buffer(offsets, num_offsets),
                    buffer(nulls, num_nulls),
                )
                .map_err(|e| e.to_string())?;
            Ok(0)
        })
    }
}

/// The callbacks as the tasks carry them: the pointer is kept as an integer so that the struct
/// stays `Send`. The caller guarantees the context outlives the scan.
#[derive(Clone, Copy)]
struct ScanCallbacks {
    context: usize,
    on_chunk: unsafe extern "C" fn(*mut c_void, *mut FFI_VortexSplit, u64) -> i32,
    on_finish: unsafe extern "C" fn(*mut c_void, *const c_char),
    report_empty_splits: bool,
}

impl ScanCallbacks {
    fn deliver(&self, array: Option<FFI_VortexColumn>, split_index: u64) -> VortexResult<()> {
        let empty = array.is_none();
        if empty && !self.report_empty_splits {
            return Ok(());
        }
        let mut split = array.map(|root| FFI_VortexSplit { root, offset: 0 });
        let result = unsafe {
            (self.on_chunk)(
                self.context as *mut c_void,
                split
                    .as_mut()
                    .map_or(std::ptr::null_mut(), std::ptr::from_mut),
                split_index,
            )
        };
        if result != 0 {
            return Err(if empty {
                vortex_err!("ClickHouse rejected the empty split {split_index}")
            } else {
                vortex_err!("ClickHouse failed to convert split {split_index}")
            });
        }
        Ok(())
    }

    fn finish(&self, error: Option<String>) {
        match error {
            None => unsafe { (self.on_finish)(self.context as *mut c_void, std::ptr::null()) },
            Some(message) => {
                let message = CString::new(message.replace('\0', " ")).unwrap_or_else(|_| {
                    CString::new("invalid error message").expect("valid literal")
                });
                unsafe { (self.on_finish)(self.context as *mut c_void, message.as_ptr()) };
            }
        }
    }
}

/// Reports the end of a scan exactly once, including when the driver panics: the caller waits for
/// `on_finish` and would otherwise wait forever. A driver that was cancelled reports nothing, which
/// is what cancellation guarantees.
struct FinishGuard {
    callbacks: ScanCallbacks,
    finished: bool,
}

impl FinishGuard {
    fn finish(mut self, error: Option<String>) {
        self.finished = true;
        self.callbacks.finish(error);
    }
}

impl Drop for FinishGuard {
    fn drop(&mut self) {
        // A panicking driver drops its locals while unwinding out of `poll`, before the panic is
        // caught, so this is how a panic is distinguished from a cancellation.
        if !self.finished && std::thread::panicking() {
            self.callbacks
                .finish(Some("panic in the scan driver".to_string()));
        }
    }
}

const DEFAULT_MAX_SPLITS_IN_FLIGHT: usize = 4;

/// The error of a joined split task, if it failed or panicked.
fn scan_task_error(outcome: Result<VortexResult<()>, Box<dyn Any + Send>>) -> Option<String> {
    match outcome {
        Ok(Ok(())) => None,
        Ok(Err(e)) => Some(e.to_string()),
        Err(panic) => Some(panic_message(panic.as_ref())),
    }
}

/// Creates a scan and starts it. Optimizing the expression and computing the splits happens here,
/// on the calling thread; from then on the scan is a driver task that spawns one task per split, as
/// far ahead as the `max_splits_in_flight` permits allow. A split task reads and decodes its data,
/// then lends it to `on_chunk` on the same thread. The permit it took is only returned when the
/// caller releases it with `vortex_ffi_scan_release` - so the caller sets the pace.
///
/// A split that matched no rows returns its own permit, as there is nothing for the caller to
/// release. The driver joins finished tasks even while it is waiting for a permit: with every
/// permit held by the caller, a split that failed would otherwise never be noticed, having
/// delivered nothing.
///
/// The reader and the callbacks' context both have to outlive the scan. `filter` is borrowed, not
/// consumed. Only one scan of a reader may be alive at a time - everything that bounds the reads,
/// `io_concurrency` above all, is set up per scan - so this fails while another scan of the same
/// reader has not been freed. Returns null on failure.
#[no_mangle]
pub unsafe extern "C" fn vortex_ffi_scan_create(
    reader: *const FFI_VortexReader,
    options: *const FFI_VortexScanOptions,
    callbacks: *const FFI_VortexScanCallbacks,
    error: *mut *mut c_char,
) -> *mut FFI_VortexScan {
    unsafe {
        ffi_wrap(error, std::ptr::null_mut(), || {
            let reader = &*reader;
            // One scan per reader: everything that bounds the reads - the concurrency the read
            // callback was promised above all - is set up per scan, so a second one would double it.
            let scan_slot = ScanSlotGuard::take(&reader.scan_slot)?;
            let mut builder = reader.file.scan().map_err(|e| e.to_string())?;

            let mut schema = reader.schema.clone();
            let mut max_splits_in_flight = DEFAULT_MAX_SPLITS_IN_FLIGHT;
            let mut report_empty_splits = false;

            if !options.is_null() {
                let options = &*options;

                let mut projection: Option<Expression> = None;

                if !options.columns.is_null() {
                    let columns =
                        std::slice::from_raw_parts(options.columns, options.num_columns as usize);
                    let mut names = Vec::with_capacity(columns.len());
                    for &column in columns {
                        let name = CStr::from_ptr(column).to_str().map_err(|e| e.to_string())?;
                        names.push(name.to_string());
                    }
                    let mut fields = Vec::with_capacity(names.len());
                    for name in &names {
                        fields.push(
                            reader
                                .schema
                                .field_with_name(name)
                                .map_err(|e| e.to_string())?
                                .clone(),
                        );
                    }
                    let field_names: Vec<FieldName> = names
                        .iter()
                        .map(|name| FieldName::from(name.as_str()))
                        .collect();
                    projection = Some(select(field_names, root()));
                    schema = Arc::new(Schema::new(fields));
                }

                if options.row_index_column {
                    let name = row_index_column_name(&schema);
                    let row_idx_struct =
                        pack([(name.as_str(), row_idx())], Nullability::NonNullable);
                    projection = Some(merge([row_idx_struct, projection.unwrap_or_else(root)]));
                    let mut fields = Vec::with_capacity(schema.fields.len() + 1);
                    fields.push(Arc::new(Field::new(name, DataType::UInt64, false)));
                    fields.extend_from_slice(&schema.fields);
                    schema = Arc::new(Schema::new(fields));
                }

                if let Some(projection) = projection {
                    // `with_projection` and `with_filter` take an expression already bound to
                    // the file's type, which is where a column that is not in the file or a
                    // comparison of two types that cannot be compared is now caught.
                    builder = builder.with_projection(
                        projection
                            .bind(reader.file.dtype())
                            .map_err(|e| e.to_string())?,
                    );
                }

                if !options.filter.is_null() {
                    builder = builder.with_filter(
                        (*options.filter)
                            .0
                            .bind(reader.file.dtype())
                            .map_err(|e| e.to_string())?,
                    );
                }

                if options.row_range_begin != 0 || options.row_range_end != 0 {
                    if options.row_range_begin > options.row_range_end {
                        return Err(format!(
                            "invalid row range [{}, {})",
                            options.row_range_begin, options.row_range_end
                        ));
                    }
                    builder =
                        builder.with_row_range(options.row_range_begin..options.row_range_end);
                }

                if options.row_selection_len != 0 {
                    let slice = std::slice::from_raw_parts(
                        options.row_selection_begin,
                        options.row_selection_len as usize,
                    );
                    let buffer = Buffer::copy_from(slice);
                    let buffer = StrictSortedBuffer::try_new(buffer).map_err(|e| e.to_string())?;
                    let selection = Selection::IncludeByIndex(buffer);
                    builder = builder.with_selection(selection);
                }

                if options.max_splits_in_flight != 0 {
                    max_splits_in_flight = options.max_splits_in_flight as usize;
                }

                report_empty_splits = options.report_empty_splits;
            }

            let callbacks = {
                let callbacks = &*callbacks;
                ScanCallbacks {
                    context: callbacks.context as usize,
                    on_chunk: callbacks.on_chunk,
                    on_finish: callbacks.on_finish,
                    report_empty_splits,
                }
            };

            let session = reader.session.clone();
            let dtype = builder.dtype().map_err(|e| e.to_string())?;
            let builder = builder.map(move |chunk| {
                FFI_VortexColumn::batch(chunk, &dtype, &mut session.create_execution_ctx())
            });

            // Why the splits are driven as futures over a channel rather than one thread per split:
            // Vortex does not separate the IO of a split from the CPU work of decoding it. The two
            // go to different queues (`spawn_io` and `spawn_cpu`), but a thread that is waiting for
            // a long read - an object storage one, say - is not free to do anything else meanwhile,
            // neither to start the IO of the next split nor to decode a chunk that is already here.
            // A thread per split would therefore have no IO prefetch at all, while prefetching is
            // exactly what saturates the network: many more splits can be in flight for reading
            // than can be decoded at once. Driving the splits as futures instead means every thread
            // that polls the executor polls all the split tasks in flight, which amounts to a poor
            // man's prefetch queue. This is expected to change once Vortex separates IO from CPU
            // work explicitly.
            //
            // `into_stream` and `into_iter` are on offer and are not what we want: they give back
            // a `Stream` that somebody would have to keep polling, pick their own concurrency, and
            // quietly swallow the splits that kept no rows. We need the chunks pushed instead,
            // held to `max_splits_in_flight`, and each labelled with the split it came from. `prepare` and
            // `execute` are just computation with no IO in them, so they belong right here.
            let tasks = builder
                .prepare()
                .and_then(|scan| scan.execute(None))
                .map_err(|e| e.to_string())?;

            let max_splits_in_flight = std::cmp::max(max_splits_in_flight, 1);
            // Closing this channel is what cancels the scan.
            let (permit_sender, permits) = kanal::bounded_async::<()>(max_splits_in_flight);

            let handle = reader.runtime.handle();
            let spawner = handle.clone();
            let permits_for_tasks = permits.clone();

            let driver = handle.spawn(async move {
                let mut spawned = futures::stream::FuturesUnordered::new();
                let mut error: Option<String> = None;
                let guard = FinishGuard {
                    callbacks,
                    finished: false,
                };

                for (split_index, task) in tasks.into_iter().enumerate() {
                    // Joining while waiting for a permit is what lets a failed split stop the
                    // scan when the caller is holding all of them.
                    let mut send = pin!(permit_sender.send(()).fuse());
                    loop {
                        futures::select_biased! {
                            outcome = spawned.select_next_some() => {
                                error = scan_task_error(outcome);
                                if error.is_some() {
                                    break;
                                }
                            }
                            result = send => {
                                // Only fails once the scan is cancelled, and then there is
                                // nobody left to report to.
                                if result.is_err() {
                                    return;
                                }
                                break;
                            }
                        }
                    }
                    if error.is_some() {
                        break;
                    }

                    let split_index = split_index as u64;
                    let permits = permits_for_tasks.clone();
                    let task = spawner.spawn(async move {
                        match task.await {
                            Ok(Some(array)) => callbacks.deliver(Some(array), split_index),
                            Ok(None) => {
                                // Nothing was delivered, so the permit is returned here.
                                let result = callbacks.deliver(None, split_index);
                                let _ = permits.try_recv();
                                result
                            }
                            Err(e) => Err(e),
                        }
                    });
                    // Joining a panicking task re-raises the panic; catching it here turns it
                    // into an error the caller can be told about.
                    spawned.push(AssertUnwindSafe(task).catch_unwind());
                }

                while error.is_none() {
                    match spawned.next().await {
                        None => break,
                        Some(outcome) => error = scan_task_error(outcome),
                    }
                }

                // Cancel whatever is still running after a failure, before reporting the end.
                drop(spawned);
                guard.finish(error);
            });

            Ok(Box::into_raw(Box::new(FFI_VortexScan {
                schema,
                permits,
                driver: Mutex::new(Some(driver)),
                scan_slot: scan_slot.into_slot(),
            })))
        })
    }
}

/// Exports the schema of the scan's chunks into `out_schema`, which the caller then owns and has
/// to release. Returns zero on success.
#[no_mangle]
pub unsafe extern "C" fn vortex_ffi_scan_schema(
    scan: *const FFI_VortexScan,
    out_schema: *mut FFI_ArrowSchema,
    error: *mut *mut c_char,
) -> i32 {
    unsafe {
        ffi_wrap(error, -1, || {
            let scan = &*scan;
            let ffi_schema =
                FFI_ArrowSchema::try_from(scan.schema.as_ref()).map_err(|e| e.to_string())?;
            std::ptr::write(out_schema, ffi_schema);
            Ok(0)
        })
    }
}

/// Returns the capacity taken by `count` chunks the caller has finished with, letting the scan
/// read that many splits further ahead. Safe from any thread and a no-op once the scan has ended.
/// Must not be called from inside `on_chunk`.
#[no_mangle]
pub unsafe extern "C" fn vortex_ffi_scan_release(scan: *const FFI_VortexScan, count: u64) {
    if scan.is_null() {
        return;
    }
    // Taking a permit can wake a task of a runtime that is already gone.
    let _drop_deferred = DropDeferredOnExit;
    let scan = unsafe { &*scan };
    for _ in 0..count {
        if scan.permits.try_recv().is_err() {
            break;
        }
    }
}

/// Cancels the scan; safe from any thread. Pending tasks are dropped and no callback happens after
/// this returns, except from a task that was already running - so stop driving the queues before
/// releasing the callbacks' context.
#[no_mangle]
pub unsafe extern "C" fn vortex_ffi_scan_cancel(scan: *const FFI_VortexScan) {
    if scan.is_null() {
        return;
    }
    let _drop_deferred = DropDeferredOnExit;
    let scan = unsafe { &*scan };
    // Stops the driver from spawning any more split tasks.
    let _ = scan.permits.close();
    // Dropping the driver task cancels it, together with the split tasks it owns.
    let driver = scan.driver.lock().unwrap_or_else(|e| e.into_inner()).take();
    drop(driver);
}

/// Frees the scan. The queues must no longer be driven: no task of it may still be running.
#[no_mangle]
pub unsafe extern "C" fn vortex_ffi_scan_free(scan: *mut FFI_VortexScan) {
    if !scan.is_null() {
        let _drop_deferred = DropDeferredOnExit;
        unsafe { drop(Box::from_raw(scan)) };
    }
}

/// The type of a literal. It has to be exactly the type of the file column it is compared with:
/// Vortex requires both sides of a comparison to have the same type.
#[repr(i32)]
#[derive(Clone, Copy)]
#[cfi_encoding = "23FFI_VortexPrimitiveType"]
pub enum FFI_VortexPrimitiveType {
    I8 = 0,
    I16 = 1,
    I32 = 2,
    I64 = 3,
    U8 = 4,
    U16 = 5,
    U32 = 6,
    U64 = 7,
    F32 = 8,
    F64 = 9,
}

/// The operator of `vortex_ffi_expr_compare`.
#[repr(i32)]
#[derive(Clone, Copy)]
#[cfi_encoding = "28FFI_VortexComparisonOperator"]
pub enum FFI_VortexComparisonOperator {
    Eq = 0,
    NotEq = 1,
    Lt = 2,
    Lte = 3,
    Gt = 4,
    Gte = 5,
}

/// The unit of a temporal literal; the values mirror the discriminants of the Vortex `TimeUnit`.
#[repr(i32)]
#[derive(Clone, Copy, PartialEq, Eq)]
#[cfi_encoding = "18FFI_VortexTimeUnit"]
pub enum FFI_VortexTimeUnit {
    Nanoseconds = 0,
    Microseconds = 1,
    Milliseconds = 2,
    Seconds = 3,
    Days = 4,
}

impl From<FFI_VortexTimeUnit> for TimeUnit {
    fn from(unit: FFI_VortexTimeUnit) -> TimeUnit {
        match unit {
            FFI_VortexTimeUnit::Nanoseconds => TimeUnit::Nanoseconds,
            FFI_VortexTimeUnit::Microseconds => TimeUnit::Microseconds,
            FFI_VortexTimeUnit::Milliseconds => TimeUnit::Milliseconds,
            FFI_VortexTimeUnit::Seconds => TimeUnit::Seconds,
            FFI_VortexTimeUnit::Days => TimeUnit::Days,
        }
    }
}

// Every builder below borrows rather than consumes its arguments and returns a handle that has to
// be freed with `vortex_ffi_expr_free`. Null without an error is input the builder cannot use, and
// the caller does not push that condition down. Null with an error is a failure in Vortex, a panic
// included, and the caller reports it.

/// Creates an extension scalar. `Scalar::extension` would panic where this fails.
fn extension_scalar<V: ExtVTable + Default>(
    metadata: V::Metadata,
    storage: Scalar,
) -> Result<Scalar, String> {
    let dtype = ExtDType::<V>::try_new(metadata, storage.dtype().nullability())
        .map_err(|e| e.to_string())?;
    Scalar::try_new(DType::Extension(dtype.erased()), storage.into_value())
        .map_err(|e| e.to_string())
}

/// Creates an expression referencing the top-level column `name`.
#[no_mangle]
pub unsafe extern "C" fn vortex_ffi_expr_column(
    name: *const c_char,
    error: *mut *mut c_char,
) -> *mut FFI_VortexExpression {
    unsafe {
        ffi_wrap(error, std::ptr::null_mut(), || {
            if name.is_null() {
                return Ok(std::ptr::null_mut());
            }
            let Ok(name) = CStr::from_ptr(name).to_str() else {
                return Ok(std::ptr::null_mut());
            };
            let expr = get_item(FieldName::from(name), root());
            Ok(Box::into_raw(Box::new(FFI_VortexExpression(expr))))
        })
    }
}

/// Creates a signed integer literal of the given type. Returns null if the value does not fit.
#[no_mangle]
pub unsafe extern "C" fn vortex_ffi_expr_literal_int(
    ptype: FFI_VortexPrimitiveType,
    value: i64,
    error: *mut *mut c_char,
) -> *mut FFI_VortexExpression {
    unsafe {
        ffi_wrap(error, std::ptr::null_mut(), || {
            let nullability = Nullability::NonNullable;
            let scalar = match ptype {
                FFI_VortexPrimitiveType::I8 => match i8::try_from(value) {
                    Ok(v) => Scalar::primitive(v, nullability),
                    Err(_) => return Ok(std::ptr::null_mut()),
                },
                FFI_VortexPrimitiveType::I16 => match i16::try_from(value) {
                    Ok(v) => Scalar::primitive(v, nullability),
                    Err(_) => return Ok(std::ptr::null_mut()),
                },
                FFI_VortexPrimitiveType::I32 => match i32::try_from(value) {
                    Ok(v) => Scalar::primitive(v, nullability),
                    Err(_) => return Ok(std::ptr::null_mut()),
                },
                FFI_VortexPrimitiveType::I64 => Scalar::primitive(value, nullability),
                _ => return Ok(std::ptr::null_mut()),
            };
            Ok(Box::into_raw(Box::new(FFI_VortexExpression(lit(scalar)))))
        })
    }
}

/// Creates an unsigned integer literal of the given type. Returns null if the value does not fit.
#[no_mangle]
pub unsafe extern "C" fn vortex_ffi_expr_literal_uint(
    ptype: FFI_VortexPrimitiveType,
    value: u64,
    error: *mut *mut c_char,
) -> *mut FFI_VortexExpression {
    unsafe {
        ffi_wrap(error, std::ptr::null_mut(), || {
            let nullability = Nullability::NonNullable;
            let scalar = match ptype {
                FFI_VortexPrimitiveType::U8 => match u8::try_from(value) {
                    Ok(v) => Scalar::primitive(v, nullability),
                    Err(_) => return Ok(std::ptr::null_mut()),
                },
                FFI_VortexPrimitiveType::U16 => match u16::try_from(value) {
                    Ok(v) => Scalar::primitive(v, nullability),
                    Err(_) => return Ok(std::ptr::null_mut()),
                },
                FFI_VortexPrimitiveType::U32 => match u32::try_from(value) {
                    Ok(v) => Scalar::primitive(v, nullability),
                    Err(_) => return Ok(std::ptr::null_mut()),
                },
                FFI_VortexPrimitiveType::U64 => Scalar::primitive(value, nullability),
                _ => return Ok(std::ptr::null_mut()),
            };
            Ok(Box::into_raw(Box::new(FFI_VortexExpression(lit(scalar)))))
        })
    }
}

/// Creates a floating-point literal of the given type. An `F32` value has to be exactly
/// representable as `f32`; a rounded bound would change which rows the comparison matches.
#[no_mangle]
pub unsafe extern "C" fn vortex_ffi_expr_literal_float(
    ptype: FFI_VortexPrimitiveType,
    value: f64,
    error: *mut *mut c_char,
) -> *mut FFI_VortexExpression {
    unsafe {
        ffi_wrap(error, std::ptr::null_mut(), || {
            let nullability = Nullability::NonNullable;
            let scalar = match ptype {
                FFI_VortexPrimitiveType::F32 => {
                    let narrowed = value as f32;
                    if f64::from(narrowed) != value {
                        return Ok(std::ptr::null_mut());
                    }
                    Scalar::primitive(narrowed, nullability)
                }
                FFI_VortexPrimitiveType::F64 => Scalar::primitive(value, nullability),
                _ => return Ok(std::ptr::null_mut()),
            };
            Ok(Box::into_raw(Box::new(FFI_VortexExpression(lit(scalar)))))
        })
    }
}

/// Creates a boolean literal.
#[no_mangle]
pub unsafe extern "C" fn vortex_ffi_expr_literal_bool(
    value: bool,
    error: *mut *mut c_char,
) -> *mut FFI_VortexExpression {
    unsafe {
        ffi_wrap(error, std::ptr::null_mut(), || {
            let scalar = Scalar::bool(value, Nullability::NonNullable);
            Ok(Box::into_raw(Box::new(FFI_VortexExpression(lit(scalar)))))
        })
    }
}

/// Creates a string literal. `is_utf8` selects a `Utf8` literal, whose bytes have to be valid
/// UTF-8, or a `Binary` one. A null `data` is only accepted for length 0.
#[no_mangle]
pub unsafe extern "C" fn vortex_ffi_expr_literal_string(
    data: *const u8,
    length: u64,
    is_utf8: bool,
    error: *mut *mut c_char,
) -> *mut FFI_VortexExpression {
    unsafe {
        ffi_wrap(error, std::ptr::null_mut(), || {
            // `from_raw_parts` requires a non-null, aligned pointer even for an empty slice.
            let bytes: &[u8] = if data.is_null() {
                if length != 0 {
                    return Ok(std::ptr::null_mut());
                }
                &[]
            } else {
                std::slice::from_raw_parts(data, length as usize)
            };
            let scalar = if is_utf8 {
                let Ok(string) = std::str::from_utf8(bytes) else {
                    return Ok(std::ptr::null_mut());
                };
                Scalar::utf8(string.to_string(), Nullability::NonNullable)
            } else {
                Scalar::binary(bytes.to_vec(), Nullability::NonNullable)
            };
            Ok(Box::into_raw(Box::new(FFI_VortexExpression(lit(scalar)))))
        })
    }
}

/// Creates a `vortex.date` literal: days or milliseconds since the Unix epoch. The only units a
/// date supports are `Days`, whose value has to fit `i32`, and `Milliseconds`. Returns null
/// otherwise.
#[no_mangle]
pub unsafe extern "C" fn vortex_ffi_expr_literal_date(
    unit: FFI_VortexTimeUnit,
    value: i64,
    error: *mut *mut c_char,
) -> *mut FFI_VortexExpression {
    unsafe {
        ffi_wrap(error, std::ptr::null_mut(), || {
            let storage = match unit {
                FFI_VortexTimeUnit::Days => match i32::try_from(value) {
                    Ok(days) => Scalar::primitive(days, Nullability::NonNullable),
                    Err(_) => return Ok(std::ptr::null_mut()),
                },
                FFI_VortexTimeUnit::Milliseconds => {
                    Scalar::primitive(value, Nullability::NonNullable)
                }
                _ => return Ok(std::ptr::null_mut()),
            };
            let scalar = extension_scalar::<Date>(TimeUnit::from(unit), storage)?;
            Ok(Box::into_raw(Box::new(FFI_VortexExpression(lit(scalar)))))
        })
    }
}

/// Creates a `vortex.timestamp` literal: ticks of `unit` since the Unix epoch, with `timezone`
/// naming the zone or null for a zone-less timestamp. `Days` is not a timestamp unit. The unit and
/// the zone have to be exactly the file column's: Vortex only compares timestamps whose metadata
/// is identical.
#[no_mangle]
pub unsafe extern "C" fn vortex_ffi_expr_literal_timestamp(
    unit: FFI_VortexTimeUnit,
    timezone: *const c_char,
    value: i64,
    error: *mut *mut c_char,
) -> *mut FFI_VortexExpression {
    unsafe {
        ffi_wrap(error, std::ptr::null_mut(), || {
            if unit == FFI_VortexTimeUnit::Days {
                return Ok(std::ptr::null_mut());
            }
            let tz = if timezone.is_null() {
                None
            } else {
                match CStr::from_ptr(timezone).to_str() {
                    Ok(name) => Some(std::sync::Arc::<str>::from(name)),
                    Err(_) => return Ok(std::ptr::null_mut()),
                }
            };
            let options = TimestampOptions {
                unit: TimeUnit::from(unit),
                tz,
            };
            let storage = Scalar::primitive(value, Nullability::NonNullable);
            let scalar = extension_scalar::<Timestamp>(options, storage)?;
            Ok(Box::into_raw(Box::new(FFI_VortexExpression(lit(scalar)))))
        })
    }
}

/// Creates a comparison `lhs op rhs`. A comparison with a null value yields null, which the scan
/// treats as a row that does not match.
#[no_mangle]
pub unsafe extern "C" fn vortex_ffi_expr_compare(
    comparison: FFI_VortexComparisonOperator,
    lhs: *const FFI_VortexExpression,
    rhs: *const FFI_VortexExpression,
    error: *mut *mut c_char,
) -> *mut FFI_VortexExpression {
    unsafe {
        ffi_wrap(error, std::ptr::null_mut(), || {
            if lhs.is_null() || rhs.is_null() {
                return Ok(std::ptr::null_mut());
            }
            let operator = match comparison {
                FFI_VortexComparisonOperator::Eq => CompareOperator::Eq,
                FFI_VortexComparisonOperator::NotEq => CompareOperator::NotEq,
                FFI_VortexComparisonOperator::Lt => CompareOperator::Lt,
                FFI_VortexComparisonOperator::Lte => CompareOperator::Lte,
                FFI_VortexComparisonOperator::Gt => CompareOperator::Gt,
                FFI_VortexComparisonOperator::Gte => CompareOperator::Gte,
            };
            let expr = compare(operator, (*lhs).0.clone(), (*rhs).0.clone());
            Ok(Box::into_raw(Box::new(FFI_VortexExpression(expr))))
        })
    }
}

/// Creates a Kleene, three-valued AND of two boolean expressions.
#[no_mangle]
pub unsafe extern "C" fn vortex_ffi_expr_and(
    lhs: *const FFI_VortexExpression,
    rhs: *const FFI_VortexExpression,
    error: *mut *mut c_char,
) -> *mut FFI_VortexExpression {
    unsafe {
        ffi_wrap(error, std::ptr::null_mut(), || {
            if lhs.is_null() || rhs.is_null() {
                return Ok(std::ptr::null_mut());
            }
            let expr = and((*lhs).0.clone(), (*rhs).0.clone());
            Ok(Box::into_raw(Box::new(FFI_VortexExpression(expr))))
        })
    }
}

/// Creates a Kleene, three-valued OR of two boolean expressions.
#[no_mangle]
pub unsafe extern "C" fn vortex_ffi_expr_or(
    lhs: *const FFI_VortexExpression,
    rhs: *const FFI_VortexExpression,
    error: *mut *mut c_char,
) -> *mut FFI_VortexExpression {
    unsafe {
        ffi_wrap(error, std::ptr::null_mut(), || {
            if lhs.is_null() || rhs.is_null() {
                return Ok(std::ptr::null_mut());
            }
            let expr = or((*lhs).0.clone(), (*rhs).0.clone());
            Ok(Box::into_raw(Box::new(FFI_VortexExpression(expr))))
        })
    }
}

/// Creates a logical NOT of a boolean expression. NOT of a null is null.
#[no_mangle]
pub unsafe extern "C" fn vortex_ffi_expr_not(
    child: *const FFI_VortexExpression,
    error: *mut *mut c_char,
) -> *mut FFI_VortexExpression {
    unsafe {
        ffi_wrap(error, std::ptr::null_mut(), || {
            if child.is_null() {
                return Ok(std::ptr::null_mut());
            }
            let expr = not((*child).0.clone());
            Ok(Box::into_raw(Box::new(FFI_VortexExpression(expr))))
        })
    }
}

/// Creates an expression that is true for the rows where the child expression is null.
#[no_mangle]
pub unsafe extern "C" fn vortex_ffi_expr_is_null(
    child: *const FFI_VortexExpression,
    error: *mut *mut c_char,
) -> *mut FFI_VortexExpression {
    unsafe {
        ffi_wrap(error, std::ptr::null_mut(), || {
            if child.is_null() {
                return Ok(std::ptr::null_mut());
            }
            let expr = is_null((*child).0.clone());
            Ok(Box::into_raw(Box::new(FFI_VortexExpression(expr))))
        })
    }
}

/// Renders the expression the way the library prints it, for logs and error messages. The string
/// has to be freed with `vortex_ffi_free_string`.
#[no_mangle]
pub unsafe extern "C" fn vortex_ffi_expr_display(expr: *const FFI_VortexExpression) -> *mut c_char {
    if expr.is_null() {
        return std::ptr::null_mut();
    }
    catch_unwind(AssertUnwindSafe(|| {
        let rendered = format!("{}", unsafe { &(*expr).0 });
        let rendered = CString::new(rendered.replace('\0', " "))
            .unwrap_or_else(|_| CString::new("invalid expression string").expect("valid literal"));
        rendered.into_raw()
    }))
    .unwrap_or(std::ptr::null_mut())
}

/// Frees an expression handle.
#[no_mangle]
pub unsafe extern "C" fn vortex_ffi_expr_free(expr: *mut FFI_VortexExpression) {
    if !expr.is_null() {
        unsafe { drop(Box::from_raw(expr)) };
    }
}

/// Zero-initialize for the default compression.
#[repr(C)]
pub struct FFI_VortexWriterOptions {
    /// Compress with the compact preset of the BtrBlocks compressor, which adds Zstd for strings and
    /// binary and Pco for numbers to the default schemes. The files are smaller, and slower to write
    /// and to decode.
    pub compact: bool,
}

/// Creates a writer for a file with the given schema, which it consumes. The bytes are sent to
/// `write` with the given `context`, always on the thread inside `vortex_ffi_writer_write` or
/// `vortex_ffi_writer_finish`; `options` may be null. Returns null on failure.
///
/// The chunks are compressed by tasks in the CPU queue of `runtime`, several at a time, and the
/// threads that run the queue share the work with the thread inside the call. The file is the same
/// byte for byte, whichever threads run the tasks: the segments are written in the order of the
/// chunks. A null `runtime` gives the writer one of its own, without a notification callback, so
/// all of the work is done inside the calls and writing needs no threads from the caller.
#[no_mangle]
pub unsafe extern "C" fn vortex_ffi_writer_create(
    runtime: *const FFI_VortexRuntime,
    context: *mut c_void,
    write: FFI_VortexWriteCallback,
    schema: *mut FFI_ArrowSchema,
    options: *const FFI_VortexWriterOptions,
    error: *mut *mut c_char,
) -> *mut FFI_VortexWriter {
    unsafe {
        ffi_wrap(error, std::ptr::null_mut(), || {
            let ffi_schema = std::ptr::read(schema);
            let arrow_schema = Schema::try_from(&ffi_schema).map_err(|e| e.to_string())?;
            let runtime = if runtime.is_null() {
                HostRuntime::new(0, None)
            } else {
                (*runtime).inner.clone()
            };
            let session = make_session(&runtime);
            let dtype = session
                .arrow()
                .from_arrow_schema(&arrow_schema)
                .map_err(|e| e.to_string())?;
            let sink = CallbackWriter {
                context: context as usize,
                write,
            };
            let mut write_options = session.write_options();
            if !options.is_null() && (*options).compact {
                // The strategy the writer builds by default, with the compact preset.
                let compressor = BtrBlocksCompressorBuilder::from_session(&session).with_compact();
                let strategy = WriteStrategyBuilder::from_session(&session)
                    .with_btrblocks_builder(compressor)
                    .build();
                write_options = write_options.with_strategy(strategy);
            }
            let writer = write_options.writer(sink, dtype);
            Ok(Box::into_raw(Box::new(FFI_VortexWriter {
                session,
                runtime,
                schema: Arc::new(arrow_schema),
                writer: Some(writer),
            })))
        })
    }
}

/// Appends one record batch, which it consumes, in the schema the writer was created with.
/// Returns zero on success.
#[no_mangle]
pub unsafe extern "C" fn vortex_ffi_writer_write(
    writer: *mut FFI_VortexWriter,
    array: *mut FFI_ArrowArray,
    schema: *mut FFI_ArrowSchema,
    error: *mut *mut c_char,
) -> i32 {
    unsafe {
        ffi_wrap(error, -1, || {
            let writer = &mut *writer;
            let ffi_array = std::ptr::read(array);
            let ffi_schema = std::ptr::read(schema);
            let data = from_ffi(ffi_array, &ffi_schema).map_err(|e| e.to_string())?;
            let batch = RecordBatch::from(StructArray::from(data));
            let chunk = writer
                .session
                .arrow()
                .from_arrow_record_batch(batch, &writer.schema)
                .map_err(|e| e.to_string())?;
            let vortex_writer = writer
                .writer
                .as_mut()
                .ok_or_else(|| "writer is already finished".to_string())?;
            writer
                .runtime
                .block_on(vortex_writer.push(chunk))
                .map_err(|e| e.to_string())?;
            Ok(0)
        })
    }
}

/// Flushes the remaining data and writes the file footer. Must be called exactly once, before
/// freeing the writer. Returns zero on success.
#[no_mangle]
pub unsafe extern "C" fn vortex_ffi_writer_finish(
    writer: *mut FFI_VortexWriter,
    error: *mut *mut c_char,
) -> i32 {
    unsafe {
        ffi_wrap(error, -1, || {
            let writer = &mut *writer;
            let vortex_writer = writer
                .writer
                .take()
                .ok_or_else(|| "writer is already finished".to_string())?;
            writer
                .runtime
                .block_on(vortex_writer.finish())
                .map_err(|e| e.to_string())?;
            Ok(0)
        })
    }
}

/// Frees the writer. Without a preceding `vortex_ffi_writer_finish` the file is left incomplete.
#[no_mangle]
pub unsafe extern "C" fn vortex_ffi_writer_free(writer: *mut FFI_VortexWriter) {
    if !writer.is_null() {
        let _drop_deferred = DropDeferredOnExit;
        unsafe { drop(Box::from_raw(writer)) };
    }
}

/// Frees a string returned by this library, such as an error message.
#[no_mangle]
pub unsafe extern "C" fn vortex_ffi_free_string(string: *mut c_char) {
    if !string.is_null() {
        unsafe { drop(CString::from_raw(string)) };
    }
}

#[no_mangle]
pub extern "C" fn vortex_ffi_version() -> *const c_char {
    concat!(env!("VORTEX_CRATE_VERSION"), "\0").as_ptr().cast()
}

#[cfg(test)]
mod tests {
    use super::*;

    use arrow_array::ffi::to_ffi;
    use arrow_array::Array;
    use arrow_array::{Int64Array, StringArray};
    use arrow_schema::{DataType, Field};
    use std::ptr;
    use std::sync::atomic::AtomicBool;
    use std::sync::Condvar;

    unsafe extern "C" fn write_to_vec(context: *mut c_void, data: *const u8, length: u64) -> i32 {
        let out = unsafe { &mut *(context as *mut Vec<u8>) };
        out.extend_from_slice(unsafe { std::slice::from_raw_parts(data, length as usize) });
        0
    }

    /// A file in memory that keeps count of how often the read callback was entered.
    struct TestFile {
        data: Vec<u8>,
        reads: AtomicUsize,
        /// Turns every read into a failure.
        fail_reads: AtomicBool,
    }

    impl TestFile {
        fn new(data: Vec<u8>) -> Self {
            Self {
                data,
                reads: AtomicUsize::new(0),
                fail_reads: AtomicBool::new(false),
            }
        }

        fn context(&mut self) -> *mut c_void {
            self as *mut TestFile as *mut c_void
        }

        fn reads(&self) -> usize {
            self.reads.load(Ordering::Relaxed)
        }
    }

    unsafe extern "C" fn read_from_vec(
        context: *mut c_void,
        offset: u64,
        length: u64,
        out: *mut u8,
    ) -> i32 {
        let file = unsafe { &*(context as *const TestFile) };
        file.reads.fetch_add(1, Ordering::Relaxed);
        if file.fail_reads.load(Ordering::Relaxed) {
            return 1;
        }
        let Some(end) = offset.checked_add(length) else {
            return 1;
        };
        if end > file.data.len() as u64 {
            return 1;
        }
        unsafe {
            std::ptr::copy_nonoverlapping(
                file.data.as_ptr().add(offset as usize),
                out,
                length as usize,
            )
        };
        0
    }

    /// Stands in for ClickHouse: worker threads that drain the queues whenever notified.
    struct TestHost {
        runtime: *mut FFI_VortexRuntime,
        state: Arc<TestHostState>,
        workers: Vec<std::thread::JoinHandle<()>>,
    }

    struct TestHostState {
        runtime: AtomicUsize,
        mutex: Mutex<bool>,
        condvar: Condvar,
        stop: AtomicBool,
        panicked: AtomicBool,
        /// The tasks the workers ran.
        tasks_run: AtomicUsize,
    }

    unsafe extern "C" fn test_notify(context: *mut c_void, _queue: FFI_VortexTaskQueue) {
        let state = unsafe { &*(context as *const TestHostState) };
        {
            let mut ready = state.mutex.lock().unwrap_or_else(|e| e.into_inner());
            *ready = true;
        }
        state.condvar.notify_all();
    }

    impl TestHost {
        fn new(num_workers: usize) -> Self {
            let state = Arc::new(TestHostState {
                runtime: AtomicUsize::new(0),
                mutex: Mutex::new(false),
                condvar: Condvar::new(),
                stop: AtomicBool::new(false),
                panicked: AtomicBool::new(false),
                tasks_run: AtomicUsize::new(0),
            });
            let context = Arc::as_ptr(&state) as *mut c_void;
            let runtime = unsafe { vortex_ffi_runtime_new(context, Some(test_notify)) };
            state.runtime.store(runtime as usize, Ordering::Release);

            let workers = (0..num_workers)
                .map(|_| {
                    let state = Arc::clone(&state);
                    std::thread::spawn(move || {
                        let runtime =
                            state.runtime.load(Ordering::Acquire) as *const FFI_VortexRuntime;
                        while !state.stop.load(Ordering::Relaxed) {
                            let mut error: *mut c_char = std::ptr::null_mut();
                            let cpu = unsafe {
                                vortex_ffi_runtime_run(
                                    runtime,
                                    FFI_VortexTaskQueue::CPU,
                                    8,
                                    &mut error,
                                )
                            };
                            let io = unsafe {
                                vortex_ffi_runtime_run(
                                    runtime,
                                    FFI_VortexTaskQueue::IO,
                                    8,
                                    &mut error,
                                )
                            };
                            if cpu < 0 || io < 0 {
                                state.panicked.store(true, Ordering::Relaxed);
                                if !error.is_null() {
                                    unsafe { vortex_ffi_free_string(error) };
                                }
                                continue;
                            }
                            if cpu > 0 || io > 0 {
                                state
                                    .tasks_run
                                    .fetch_add((cpu + io) as usize, Ordering::Relaxed);
                                continue;
                            }
                            let ready = state.mutex.lock().unwrap_or_else(|e| e.into_inner());
                            let _unused = state
                                .condvar
                                .wait_timeout(ready, std::time::Duration::from_millis(5))
                                .unwrap_or_else(|e| e.into_inner());
                        }
                    })
                })
                .collect();

            Self {
                runtime,
                state,
                workers,
            }
        }

        fn runtime(&self) -> *const FFI_VortexRuntime {
            self.runtime
        }

        fn tasks_run(&self) -> usize {
            self.state.tasks_run.load(Ordering::Relaxed)
        }

        /// Brings the workers down, so that scans and readers can be freed with nothing running.
        fn stop(&mut self) {
            self.state.stop.store(true, Ordering::Relaxed);
            self.state.condvar.notify_all();
            for worker in self.workers.drain(..) {
                worker.join().expect("worker panicked");
            }
        }
    }

    impl Drop for TestHost {
        fn drop(&mut self) {
            self.stop();
            unsafe { vortex_ffi_runtime_free(self.runtime) };
        }
    }

    #[derive(Debug, PartialEq)]
    struct TestColumn {
        data: Vec<u8>,
        offsets: Vec<u64>,
        nulls: Vec<u8>,
        children: Vec<TestColumn>,
    }

    impl TestColumn {
        unsafe fn read(info: FFI_VortexColumnView, field: &Field) -> Self {
            let child_fields: &[Arc<Field>] = match field.data_type() {
                DataType::Struct(fields) => fields,
                DataType::List(field)
                | DataType::FixedSizeList(field, _)
                | DataType::Map(field, _) => std::slice::from_ref(field),
                _ => &[],
            };
            assert_eq!(info.num_children, child_fields.len());
            let children = child_fields
                .iter()
                .enumerate()
                .map(|(i, field)| unsafe { Self::read(vortex_ffi_column_child(info, i), field) })
                .collect();
            let list = matches!(
                field.data_type(),
                DataType::List(_) | DataType::FixedSizeList(..) | DataType::Map(..)
            );
            let with_offsets =
                list || matches!(field.data_type(), DataType::Utf8View | DataType::BinaryView);
            let mut data = vec![0; info.value_bytes];
            let mut offsets = vec![0; if with_offsets { info.rows } else { 0 }];
            let mut nulls = vec![
                0;
                if field.is_nullable() && !list {
                    info.rows
                } else {
                    0
                }
            ];
            if *field.data_type() == DataType::Null {
                nulls.fill(1);
            } else {
                let mut error = ptr::null_mut();
                assert_eq!(
                    unsafe {
                        vortex_ffi_column_write(
                            info,
                            data.as_mut_ptr(),
                            data.len(),
                            offsets.as_mut_ptr(),
                            offsets.len(),
                            nulls.as_mut_ptr(),
                            nulls.len(),
                            &mut error,
                        )
                    },
                    0,
                    "{}",
                    unsafe { CStr::from_ptr(error) }.to_string_lossy()
                );
            }
            Self {
                data,
                offsets,
                nulls,
                children,
            }
        }

        /// Reads the rest of the split as one block. Before that, it reads the split in blocks
        /// of several sizes and checks that they add up to the same block.
        unsafe fn read_split(split: &mut FFI_VortexSplit, field: &Field) -> Self {
            let rows = split.root.validity.len() - split.offset;
            let start = split.offset;
            let mut last = false;

            // Bounds the number of blocks, so that the big scan tests stay fast.
            let block_sizes = [1, 2, 3, rows / 2 + 1, rows.saturating_sub(1)]
                .into_iter()
                .filter(|&size| size > 0 && size < rows && rows / size <= 10_000);
            let blocks = block_sizes
                .map(|max_rows| {
                    split.offset = start;
                    let mut blocks: Option<Self> = None;
                    while !last {
                        let view = unsafe { vortex_ffi_split_next(split, max_rows, &mut last) };
                        assert!(view.rows > 0 && view.rows <= max_rows);
                        let block = unsafe { Self::read(view, field) };
                        match &mut blocks {
                            Some(blocks) => blocks.append(block),
                            None => blocks = Some(block),
                        }
                    }
                    last = false;
                    (max_rows, blocks)
                })
                .collect::<Vec<_>>();

            split.offset = start;
            let whole =
                unsafe { Self::read(vortex_ffi_split_next(split, usize::MAX, &mut last), field) };
            assert!(last);

            for (max_rows, blocks) in blocks {
                assert_eq!(blocks.as_ref(), Some(&whole), "blocks of {max_rows} rows");
            }
            whole
        }

        /// Appends the next block. Its end offsets start again from zero, so they are rebased
        /// on the last end offset, which counts bytes for strings and elements for lists.
        fn append(&mut self, block: Self) {
            let base = self.offsets.last().copied().unwrap_or(0);
            self.data.extend(block.data);
            self.offsets
                .extend(block.offsets.iter().map(|end| end + base));
            self.nulls.extend(block.nulls);
            for (child, block) in self.children.iter_mut().zip(block.children) {
                child.append(block);
            }
        }

        fn integers(&self) -> impl Iterator<Item = i64> + '_ {
            self.data
                .as_chunks::<8>()
                .0
                .iter()
                .copied()
                .map(i64::from_ne_bytes)
        }
    }

    struct TestBatch {
        schema: SchemaRef,
        rows: usize,
        columns: Vec<TestColumn>,
    }

    struct TestConsumer {
        schema: Mutex<Option<SchemaRef>>,
        chunks: Mutex<Vec<(u64, TestBatch)>>,
        finished: Mutex<Option<Option<String>>>,
        condvar: Condvar,
        /// Rejects this one split.
        fail_on_split: Option<u64>,
        /// Rejects every chunk, leaving no permit for anyone to give back.
        fail_all: bool,
        /// Delivered and not yet released, and the high-water mark of that.
        outstanding: AtomicUsize,
        max_outstanding: AtomicUsize,
    }

    impl TestConsumer {
        fn new(fail_on_split: Option<u64>) -> Arc<Self> {
            Self::with_failures(fail_on_split, false)
        }

        fn new_failing_all() -> Arc<Self> {
            Self::with_failures(None, true)
        }

        fn with_failures(fail_on_split: Option<u64>, fail_all: bool) -> Arc<Self> {
            Arc::new(Self {
                schema: Mutex::new(None),
                chunks: Mutex::new(Vec::new()),
                finished: Mutex::new(None),
                condvar: Condvar::new(),
                fail_on_split,
                fail_all,
                outstanding: AtomicUsize::new(0),
                max_outstanding: AtomicUsize::new(0),
            })
        }

        fn scan_callbacks(self: &Arc<Self>) -> FFI_VortexScanCallbacks {
            FFI_VortexScanCallbacks {
                context: Arc::as_ptr(self) as *mut c_void,
                on_chunk: test_on_chunk,
                on_finish: test_on_finish,
            }
        }

        fn wait(&self) -> Option<String> {
            self.wait_for(std::time::Duration::from_secs(60))
                .expect("the scan did not finish")
        }

        /// `None` if the end never arrived within `timeout`.
        fn wait_for(&self, timeout: std::time::Duration) -> Option<Option<String>> {
            let deadline = std::time::Instant::now() + timeout;
            let mut finished = self.finished.lock().unwrap_or_else(|e| e.into_inner());
            loop {
                if let Some(error) = finished.as_ref() {
                    return Some(error.clone());
                }
                let now = std::time::Instant::now();
                if now >= deadline {
                    return None;
                }
                let (guard, _) = self
                    .condvar
                    .wait_timeout(finished, deadline - now)
                    .unwrap_or_else(|e| e.into_inner());
                finished = guard;
            }
        }

        fn rows(&self) -> usize {
            self.chunks
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .iter()
                .map(|(_, batch)| batch.rows)
                .sum()
        }

        fn split_indices(&self) -> Vec<u64> {
            let mut indices: Vec<u64> = self
                .chunks
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .iter()
                .map(|(index, _)| *index)
                .collect();
            indices.sort_unstable();
            indices
        }
    }

    unsafe extern "C" fn test_on_chunk(
        context: *mut c_void,
        split: *mut FFI_VortexSplit,
        split_index: u64,
    ) -> i32 {
        let split = unsafe { split.as_mut() };
        let consumer = unsafe { &*(context as *const TestConsumer) };
        if consumer.fail_all || consumer.fail_on_split == Some(split_index) {
            return 1;
        }
        let Some(split) = split else { return 0 };
        let outstanding = consumer.outstanding.fetch_add(1, Ordering::Relaxed) + 1;
        consumer
            .max_outstanding
            .fetch_max(outstanding, Ordering::Relaxed);

        let schema = consumer
            .schema
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
            .expect("schema is set before the scan starts");
        let rows = split.root.validity.len();
        let root = Field::new("", DataType::Struct(schema.fields().clone()), false);
        let columns = unsafe { TestColumn::read_split(split, &root) }.children;
        let batch = TestBatch {
            schema,
            rows,
            columns,
        };
        consumer
            .chunks
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push((split_index, batch));
        0
    }

    unsafe extern "C" fn test_on_finish(context: *mut c_void, error: *const c_char) {
        let consumer = unsafe { &*(context as *const TestConsumer) };
        let message = if error.is_null() {
            None
        } else {
            Some(
                unsafe { CStr::from_ptr(error) }
                    .to_string_lossy()
                    .into_owned(),
            )
        };
        {
            let mut finished = consumer.finished.lock().unwrap_or_else(|e| e.into_inner());
            assert!(finished.is_none(), "on_finish called twice");
            *finished = Some(message);
        }
        consumer.condvar.notify_all();
    }

    fn test_batch(ids: Vec<i64>, names: Vec<Option<&str>>) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, true),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(ids)),
                Arc::new(StringArray::from(names)),
            ],
        )
        .expect("valid batch")
    }

    fn temporal_batch() -> RecordBatch {
        use arrow_array::{Date32Array, TimestampMicrosecondArray};
        let schema = Arc::new(Schema::new(vec![
            Field::new("d", DataType::Date32, false),
            Field::new(
                "ts",
                DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, Some("UTC".into())),
                false,
            ),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Date32Array::from(vec![10, 20, 30])),
                Arc::new(
                    TimestampMicrosecondArray::from(vec![1_000_000i64, 2_000_000, 3_000_000])
                        .with_timezone("UTC"),
                ),
            ],
        )
        .expect("valid batch")
    }

    fn scan_options() -> FFI_VortexScanOptions {
        FFI_VortexScanOptions {
            columns: std::ptr::null(),
            num_columns: 0,
            filter: std::ptr::null(),
            row_range_begin: 0,
            row_range_end: 0,
            row_selection_begin: ptr::null(),
            row_selection_len: 0,
            row_index_column: false,
            max_splits_in_flight: 0,
            // The tests below assert on the split sequence, so they ask for the empty ones too.
            report_empty_splits: true,
        }
    }

    fn reader_options(
        io_concurrency: u32,
        coalesce: Option<(u64, u64)>,
    ) -> FFI_VortexReaderOptions {
        let (coalesce_max_gap_bytes, coalesce_max_read_bytes) = coalesce.unwrap_or((0, 0));
        FFI_VortexReaderOptions {
            io_concurrency,
            coalesce_max_gap_bytes,
            coalesce_max_read_bytes,
        }
    }

    unsafe fn open_reader(
        runtime: *const FFI_VortexRuntime,
        file: &mut TestFile,
        options: &FFI_VortexReaderOptions,
    ) -> *mut FFI_VortexReader {
        let mut error: *mut c_char = std::ptr::null_mut();
        let file_size = file.data.len() as u64;
        let reader = unsafe {
            vortex_ffi_reader_open(
                runtime,
                file.context(),
                read_from_vec,
                file_size,
                options,
                &mut error,
            )
        };
        assert!(!reader.is_null(), "{:?}", unsafe { CStr::from_ptr(error) });
        reader
    }

    unsafe fn write_file(batches: Vec<RecordBatch>) -> Vec<u8> {
        unsafe { write_file_with_options(ptr::null(), batches, ptr::null()) }
    }

    /// Writes on `runtime`, or on a runtime of the writer's own if it is null.
    unsafe fn write_file_with_options(
        runtime: *const FFI_VortexRuntime,
        batches: Vec<RecordBatch>,
        options: *const FFI_VortexWriterOptions,
    ) -> Vec<u8> {
        let mut file = Vec::<u8>::new();
        let mut error: *mut c_char = std::ptr::null_mut();
        unsafe {
            let mut ffi_schema =
                FFI_ArrowSchema::try_from(batches[0].schema().as_ref()).expect("schema");
            let writer = vortex_ffi_writer_create(
                runtime,
                &mut file as *mut Vec<u8> as *mut c_void,
                write_to_vec,
                &mut ffi_schema,
                options,
                &mut error,
            );
            std::mem::forget(ffi_schema);
            assert!(!writer.is_null(), "{:?}", CStr::from_ptr(error));

            for batch in batches {
                let (mut ffi_array, mut ffi_schema) =
                    to_ffi(&StructArray::from(batch).into_data()).expect("to_ffi");
                let result =
                    vortex_ffi_writer_write(writer, &mut ffi_array, &mut ffi_schema, &mut error);
                std::mem::forget(ffi_array);
                std::mem::forget(ffi_schema);
                assert_eq!(result, 0, "{:?}", CStr::from_ptr(error));
            }
            assert_eq!(
                vortex_ffi_writer_finish(writer, &mut error),
                0,
                "{:?}",
                CStr::from_ptr(error)
            );
            vortex_ffi_writer_free(writer);
        }
        file
    }

    /// The consumer has to be told the scan's schema before the scan exists, because it starts
    /// producing immediately.
    unsafe fn expected_scan_schema(
        reader: *mut FFI_VortexReader,
        options: &FFI_VortexScanOptions,
    ) -> SchemaRef {
        let mut error: *mut c_char = std::ptr::null_mut();
        let mut ffi_schema = FFI_ArrowSchema::empty();
        assert_eq!(
            unsafe { vortex_ffi_reader_schema(reader, &mut ffi_schema, &mut error) },
            0
        );
        let file_schema = Schema::try_from(&ffi_schema).expect("schema");
        let mut fields: Vec<Field> = if options.columns.is_null() {
            file_schema
                .fields()
                .iter()
                .map(|field| field.as_ref().clone())
                .collect()
        } else {
            (0..options.num_columns as usize)
                .map(|i| {
                    let name = unsafe { CStr::from_ptr(*options.columns.add(i)) }
                        .to_str()
                        .expect("utf-8 name");
                    file_schema
                        .field_with_name(name)
                        .expect("a column of the file")
                        .clone()
                })
                .collect()
        };
        if options.row_index_column {
            let name = row_index_column_name(&Schema::new(fields.clone()));
            fields.insert(0, Field::new(name, DataType::UInt64, false));
        }
        Arc::new(Schema::new(fields))
    }

    unsafe fn start_scan(
        reader: *mut FFI_VortexReader,
        options: &FFI_VortexScanOptions,
        consumer: &Arc<TestConsumer>,
    ) -> *mut FFI_VortexScan {
        let schema = unsafe { expected_scan_schema(reader, options) };
        *consumer.schema.lock().expect("lock") = Some(schema.clone());

        let scan_callbacks = consumer.scan_callbacks();
        let mut error: *mut c_char = std::ptr::null_mut();
        let scan = unsafe { vortex_ffi_scan_create(reader, options, &scan_callbacks, &mut error) };
        assert!(!scan.is_null(), "{:?}", unsafe { CStr::from_ptr(error) });

        let mut ffi_schema = FFI_ArrowSchema::empty();
        assert_eq!(
            unsafe { vortex_ffi_scan_schema(scan, &mut ffi_schema, &mut error) },
            0
        );
        assert_eq!(Schema::try_from(&ffi_schema).expect("schema"), *schema);
        scan
    }

    unsafe fn run_scan(
        reader: *mut FFI_VortexReader,
        options: &FFI_VortexScanOptions,
        fail_on_split: Option<u64>,
        release: bool,
    ) -> Arc<TestConsumer> {
        let consumer = TestConsumer::new(fail_on_split);
        let scan = unsafe { start_scan(reader, options, &consumer) };

        if release {
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
            loop {
                let released = consumer.outstanding.swap(0, Ordering::Relaxed);
                if released > 0 {
                    unsafe { vortex_ffi_scan_release(scan, released as u64) };
                }
                if consumer.finished.lock().expect("lock").is_some() {
                    break;
                }
                assert!(
                    std::time::Instant::now() < deadline,
                    "the scan did not finish"
                );
                std::thread::sleep(std::time::Duration::from_millis(1));
            }
        }
        consumer.wait();
        unsafe { vortex_ffi_scan_free(scan) };
        consumer
    }

    /// Names of this process's threads. Linux only; empty anywhere else.
    fn thread_names() -> Vec<String> {
        let Ok(tasks) = std::fs::read_dir("/proc/self/task") else {
            return Vec::new();
        };
        tasks
            .flatten()
            .filter_map(|task| std::fs::read_to_string(task.path().join("comm")).ok())
            .map(|name| name.trim().to_string())
            .collect()
    }

    #[test]
    fn ffi_roundtrip() {
        let mut error: *mut c_char = std::ptr::null_mut();

        let file = unsafe {
            write_file(vec![
                test_batch(vec![1, 2, 3], vec![Some("a"), None, Some("c")]),
                test_batch(vec![4, 5], vec![Some("d"), Some("e")]),
            ])
        };
        assert_eq!(&file[0..4], b"VTXF");

        let host = TestHost::new(2);
        let mut test_file = TestFile::new(file.clone());
        unsafe {
            let reader = open_reader(host.runtime(), &mut test_file, &reader_options(1, None));
            assert_eq!(vortex_ffi_reader_row_count(reader), 5);

            let mut ffi_schema = FFI_ArrowSchema::empty();
            assert_eq!(
                vortex_ffi_reader_schema(reader, &mut ffi_schema, &mut error),
                0
            );
            let schema = Schema::try_from(&ffi_schema).expect("schema");
            assert_eq!(schema.field(0).name(), "id");
            assert_eq!(schema.field(1).name(), "name");

            let consumer = run_scan(reader, &scan_options(), None, true);
            assert_eq!(consumer.rows(), 5);
            let indices = consumer.split_indices();
            assert!(indices
                .iter()
                .enumerate()
                .all(|(i, index)| *index == i as u64));

            let column = CString::new("name").expect("valid name");
            let columns = [column.as_ptr()];
            let mut options = scan_options();
            options.columns = columns.as_ptr();
            options.num_columns = 1;
            let consumer = run_scan(reader, &options, None, true);
            assert_eq!(consumer.rows(), 5);
            let chunks = consumer.chunks.lock().expect("lock");
            assert_eq!(chunks[0].1.columns.len(), 1);
            assert_eq!(chunks[0].1.schema.field(0).name(), "name");
            drop(chunks);

            let id = CString::new("id").expect("valid name");
            let id_column = vortex_ffi_expr_column(id.as_ptr(), std::ptr::null_mut());
            let threshold =
                vortex_ffi_expr_literal_int(FFI_VortexPrimitiveType::I64, 2, std::ptr::null_mut());
            let filter = vortex_ffi_expr_compare(
                FFI_VortexComparisonOperator::Gt,
                id_column,
                threshold,
                std::ptr::null_mut(),
            );
            assert!(!filter.is_null());
            let mut options = scan_options();
            options.filter = filter;
            let consumer = run_scan(reader, &options, None, true);
            vortex_ffi_expr_free(filter);
            vortex_ffi_expr_free(threshold);
            vortex_ffi_expr_free(id_column);
            assert_eq!(consumer.rows(), 3);

            let mut options = scan_options();
            options.row_range_begin = 1;
            options.row_range_end = 4;
            let consumer = run_scan(reader, &options, None, true);
            assert_eq!(consumer.rows(), 3);

            let consumer = run_scan(reader, &scan_options(), Some(0), true);
            let error_message = consumer.wait().expect("the scan must fail");
            assert!(error_message.contains("convert"), "{error_message}");

            vortex_ffi_reader_free(reader);
        }

        unsafe {
            let mut truncated = TestFile::new(file[0..file.len() / 2].to_vec());
            let options = reader_options(1, None);
            let reader = vortex_ffi_reader_open(
                host.runtime(),
                truncated.context(),
                read_from_vec,
                truncated.data.len() as u64,
                &options,
                &mut error,
            );
            assert!(reader.is_null());
            assert!(!error.is_null());
            vortex_ffi_free_string(error);
        }
    }

    #[test]
    fn ffi_writer_compact() {
        use arrow_array::Float64Array;
        let values: Vec<f64> = (0..20000).map(|i| (i as f64 * 0.37).sin() * 1e6).collect();
        let batch = RecordBatch::try_from_iter(vec![(
            "f",
            Arc::new(Float64Array::from(values.clone())) as arrow_array::ArrayRef,
        )])
        .unwrap();
        let write = |compact| unsafe {
            write_file_with_options(
                ptr::null(),
                vec![batch.clone()],
                &FFI_VortexWriterOptions { compact },
            )
        };
        let (default, compact) = (write(false), write(true));
        assert!(
            compact.len() < default.len(),
            "compact: {} bytes, default: {} bytes",
            compact.len(),
            default.len()
        );

        let mut file = TestFile::new(compact);
        let host = TestHost::new(2);
        unsafe {
            let reader = open_reader(host.runtime(), &mut file, &reader_options(1, None));
            let consumer = run_scan(reader, &scan_options(), None, true);
            vortex_ffi_reader_free(reader);
            let mut chunks = consumer.chunks.lock().unwrap();
            chunks.sort_by_key(|(offset, _)| *offset);
            let data: Vec<u8> = chunks
                .iter()
                .flat_map(|(_, batch)| batch.columns[0].data.iter().copied())
                .collect();
            assert_eq!(
                data,
                values
                    .iter()
                    .flat_map(|v| v.to_ne_bytes())
                    .collect::<Vec<_>>()
            );
        }
    }

    /// A writer on a runtime that other threads run as well writes the same bytes as a writer that
    /// does all of the work on the calling thread, and the other threads do take part.
    #[test]
    fn ffi_writer_threads_write_identical_files() {
        use arrow_array::Float64Array;
        // Several chunks of numbers and strings, so that there are compression tasks to share.
        let batches: Vec<RecordBatch> = (0..8)
            .map(|batch| {
                let rows = 0..20_000i64;
                let ids: Vec<i64> = rows
                    .clone()
                    .map(|i| batch * 20_000 + i * 7 % 1000)
                    .collect();
                let names: Vec<String> =
                    rows.clone().map(|i| format!("name {}", i % 377)).collect();
                let values: Vec<f64> = rows.map(|i| (i as f64 * 0.37).sin() * 1e6).collect();
                RecordBatch::try_from_iter(vec![
                    (
                        "id",
                        Arc::new(Int64Array::from(ids)) as arrow_array::ArrayRef,
                    ),
                    (
                        "name",
                        Arc::new(StringArray::from(names)) as arrow_array::ArrayRef,
                    ),
                    (
                        "value",
                        Arc::new(Float64Array::from(values)) as arrow_array::ArrayRef,
                    ),
                ])
                .unwrap()
            })
            .collect();
        for compact in [false, true] {
            let options = FFI_VortexWriterOptions { compact };
            let alone = unsafe { write_file_with_options(ptr::null(), batches.clone(), &options) };
            let host = TestHost::new(4);
            let shared =
                unsafe { write_file_with_options(host.runtime(), batches.clone(), &options) };
            assert!(
                host.tasks_run() > 0,
                "compact: {compact}, the workers ran no tasks"
            );
            assert!(!host.state.panicked.load(Ordering::Relaxed));
            assert!(
                alone == shared,
                "compact: {compact}, {} bytes alone and {} bytes with workers",
                alone.len(),
                shared.len()
            );
        }
    }

    #[test]
    fn ffi_export_clickhouse_buffers() {
        use arrow_array::types::Int64Type;
        use arrow_array::{
            BooleanArray, Date64Array, Decimal128Array, ListArray, Time32SecondArray,
        };
        let list = ListArray::from_iter_primitive::<Int64Type, _, _>([
            Some(vec![Some(1), None]),
            Some(vec![Some(99)]),
            None,
            Some(vec![Some(4)]),
        ]);
        let fields = vec![
            Field::new("a", list.data_type().clone(), true),
            Field::new("s", DataType::Utf8, true),
            Field::new("b", DataType::Boolean, false),
        ]
        .into();
        let tuple = StructArray::new(
            fields,
            vec![
                Arc::new(list),
                Arc::new(StringArray::from(vec![
                    Some("a long string with a zero\0byte"),
                    Some("hidden"),
                    None,
                    Some(""),
                ])),
                Arc::new(BooleanArray::from(vec![true, true, false, true])),
            ],
            Some(vec![true, false, true, true].into()),
        );
        let decimals = Decimal128Array::from(vec![Some(-17), None, Some(0), Some(99999)])
            .with_precision_and_scale(6, 2)
            .unwrap();
        let batch = RecordBatch::try_from_iter(vec![
            ("t", Arc::new(tuple) as arrow_array::ArrayRef),
            ("d", Arc::new(decimals)),
            (
                "day",
                Arc::new(Date64Array::from(vec![0, 86400000, 172800000, 259200000])),
            ),
            (
                "time",
                Arc::new(Time32SecondArray::from(vec![0, 1, 3600, 86399])),
            ),
        ])
        .unwrap();
        let mut file = TestFile::new(unsafe { write_file(vec![batch]) });
        let host = TestHost::new(2);
        unsafe {
            let reader = open_reader(host.runtime(), &mut file, &reader_options(1, None));
            let consumer = run_scan(reader, &scan_options(), None, true);
            vortex_ffi_reader_free(reader);
            let chunks = consumer.chunks.lock().unwrap();
            let cols = &chunks[0].1.columns;
            assert_eq!(cols[0].nulls, [0, 1, 0, 0]);
            let fields = &cols[0].children;
            assert_eq!(fields[0].offsets, [2, 2, 2, 3]);
            let elements = &fields[0].children[0];
            assert_eq!(elements.integers().collect::<Vec<_>>(), [1, 0, 4]);
            assert_eq!(elements.nulls, [0, 1, 0]);
            assert_eq!(fields[1].data, b"a long string with a zero\0byte");
            let n = fields[1].data.len() as u64;
            assert_eq!(fields[1].offsets, [n, n, n, n]);
            assert_eq!(fields[2].data, [1, 0, 0, 1]);
            assert_eq!(
                cols[1].data,
                [-17i32, 0, 0, 99999].map(i32::to_ne_bytes).concat()
            );
            assert_eq!(cols[1].nulls, [0, 1, 0, 0]);
            assert_eq!(
                cols[2].data,
                [0u32, 86400, 172800, 259200].map(u32::to_ne_bytes).concat()
            );
            assert_eq!(cols[3].integers().collect::<Vec<_>>(), [0, 1, 3600, 86399]);
        }
    }

    #[test]
    fn ffi_export_block_ranges() {
        use vortex::array::arrays::{ListArray, PrimitiveArray, StructArray, VarBinViewArray};
        use vortex::array::validity::Validity;
        use vortex::array::IntoArray;

        let session = VortexSession::default();
        let mut ctx = session.create_execution_ctx();
        let strings = VarBinViewArray::from_iter_nullable_str([
            Some("first"),
            None,
            Some("a non-inlined string"),
            Some(""),
            Some("last"),
        ]);
        let lists = ListArray::new(
            strings.into_array(),
            PrimitiveArray::from_iter([0u64, 1, 1, 3, 4, 5]).into_array(),
            Validity::NonNullable,
            &mut ctx,
        );
        let batch = StructArray::from_fields(&[("strings", lists.into_array())])
            .unwrap()
            .into_array();
        let field = session.arrow().to_arrow_field("", batch.dtype()).unwrap();
        let root = FFI_VortexColumn::batch(batch.clone(), batch.dtype(), &mut ctx).unwrap();
        let mut split = FFI_VortexSplit { root, offset: 0 };
        let mut last = false;
        for (i, (list_ends, string_ends, nulls, bytes)) in [
            (&[1, 1][..], &[5][..], &[0][..], b"first".as_slice()),
            (&[2, 3], &[0, 20, 20], &[1, 0, 0], b"a non-inlined string"),
            (&[1], &[4], &[0], b"last"),
        ]
        .into_iter()
        .enumerate()
        {
            let view = unsafe { vortex_ffi_split_next(&mut split, 2, &mut last) };
            assert_eq!(view.rows, list_ends.len());
            assert_eq!(last, i == 2);
            let block = unsafe { TestColumn::read(view, &field) };
            let lists = &block.children[0];
            assert_eq!(lists.offsets, list_ends);
            let strings = &lists.children[0];
            assert_eq!(strings.offsets, string_ends);
            assert_eq!(strings.nulls, nulls);
            assert_eq!(strings.data, bytes);
        }
    }

    #[test]
    fn ffi_export_list_views() {
        use vortex::array::arrays::{ListViewArray, PrimitiveArray, StructArray};
        use vortex::array::validity::Validity;
        use vortex::array::IntoArray;

        let elements = PrimitiveArray::from_iter(0i64..260).into_array();
        let session = VortexSession::default();
        let mut ctx = session.create_execution_ctx();
        let mut lists = |offsets: [u8; 2], sizes: [u8; 2]| {
            ListViewArray::new(
                elements.clone(),
                PrimitiveArray::from_iter(offsets).into_array(),
                PrimitiveArray::from_iter(sizes).into_array(),
                Validity::NonNullable,
                &mut ctx,
            )
        };
        let batch = StructArray::from_fields(&[
            ("overlap", lists([3, 2], [2, 3]).into_array()),
            ("narrow", lists([250, 255], [5, 5]).into_array()),
        ])
        .unwrap()
        .into_array();
        let field = session.arrow().to_arrow_field("", batch.dtype()).unwrap();
        let root = FFI_VortexColumn::batch(batch.clone(), batch.dtype(), &mut ctx).unwrap();
        let column =
            unsafe { TestColumn::read_split(&mut FFI_VortexSplit { root, offset: 0 }, &field) };
        let lists = &column.children;
        assert_eq!(lists[0].offsets, [2, 5]);
        assert_eq!(
            lists[0].children[0].integers().collect::<Vec<_>>(),
            [3, 4, 2, 3, 4]
        );
        assert_eq!(lists[1].offsets, [5, 10]);
        assert_eq!(
            lists[1].children[0].integers().collect::<Vec<_>>(),
            (250..260).collect::<Vec<_>>()
        );
    }

    #[test]
    fn ffi_export_uuid_and_map() {
        use arrow_array::{
            builder::{Int64Builder, MapBuilder, StringBuilder},
            FixedSizeBinaryArray,
        };
        use arrow_schema::extension::Uuid;
        let mut map = MapBuilder::new(None, StringBuilder::new(), Int64Builder::new());
        map.keys().append_value("one");
        map.values().append_value(1);
        map.keys().append_value("missing");
        map.values().append_null();
        map.append(true).unwrap();
        map.append(false).unwrap();
        let map = map.finish();
        let uuid = FixedSizeBinaryArray::try_from_sparse_iter_with_size(
            [Some(std::array::from_fn::<_, 16, _>(|i| i as u8)), None].into_iter(),
            16,
        )
        .unwrap();
        let schema = Schema::new(vec![
            Field::new("u", uuid.data_type().clone(), true).with_extension_type(Uuid),
            Field::new("m", map.data_type().clone(), true),
        ]);
        let batch =
            RecordBatch::try_new(Arc::new(schema), vec![Arc::new(uuid), Arc::new(map)]).unwrap();
        let mut file = TestFile::new(unsafe { write_file(vec![batch]) });
        let host = TestHost::new(2);
        unsafe {
            let reader = open_reader(host.runtime(), &mut file, &reader_options(1, None));
            let consumer = run_scan(reader, &scan_options(), None, true);
            vortex_ffi_reader_free(reader);
            let chunks = consumer.chunks.lock().unwrap();
            let cols = &chunks[0].1.columns;
            assert_eq!(cols[0].nulls, [0, 1]);
            assert_eq!(
                cols[0].data[..16],
                [7, 6, 5, 4, 3, 2, 1, 0, 15, 14, 13, 12, 11, 10, 9, 8]
            );
            assert_eq!(cols[0].data[16..], [0; 16]);
            assert_eq!(cols[1].offsets, [2, 2]);
            let entries = &cols[1].children[0].children;
            assert_eq!(entries[0].data, b"onemissing");
            assert_eq!(entries[0].offsets, [3, 10]);
            assert_eq!(entries[1].integers().collect::<Vec<_>>(), [1, 0]);
            assert_eq!(entries[1].nulls, [0, 1]);
        }
    }

    /// The row index column gets a name no projected column has, so a file with a column called
    /// `_row_index` is still readable with row numbers.
    #[test]
    fn ffi_row_index_column_name_collision() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("_row_index", DataType::Int64, false),
            Field::new("__row_index", DataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![10, 20, 30])),
                Arc::new(StringArray::from(vec![Some("a"), None, Some("c")])),
            ],
        )
        .expect("valid batch");
        let mut file = TestFile::new(unsafe { write_file(vec![batch]) });

        let host = TestHost::new(2);
        unsafe {
            let reader = open_reader(host.runtime(), &mut file, &reader_options(1, None));
            let first = CString::new("_row_index").expect("valid name");
            let second = CString::new("__row_index").expect("valid name");
            let columns = [first.as_ptr(), second.as_ptr()];
            let mut options = scan_options();
            options.columns = columns.as_ptr();
            options.num_columns = 2;
            options.row_index_column = true;
            let consumer = run_scan(reader, &options, None, true);
            assert_eq!(consumer.rows(), 3);

            let chunks = consumer.chunks.lock().expect("lock");
            let batch = &chunks[0].1;
            let names: Vec<&str> = batch
                .schema
                .fields()
                .iter()
                .map(|field| field.name().as_str())
                .collect();
            assert_eq!(names, ["___row_index", "_row_index", "__row_index"]);
            assert_eq!(batch.columns[0].integers().collect::<Vec<_>>(), [0, 1, 2]);
            assert_eq!(
                batch.columns[1].integers().collect::<Vec<_>>(),
                [10, 20, 30]
            );
            let strings = &batch.columns[2];
            assert_eq!(strings.data, b"ac");
            assert_eq!(strings.offsets, [1, 1, 2]);
            assert_eq!(strings.nulls, [0, 1, 0]);
            drop(chunks);

            vortex_ffi_reader_free(reader);
        }
    }

    /// The temporal literals: a `vortex.date` / `vortex.timestamp` literal filters the matching
    /// rows, only the legal units build, and an expression renders for logging.
    #[test]
    fn ffi_temporal_literals() {
        let file = unsafe { write_file(vec![temporal_batch()]) };
        let host = TestHost::new(2);
        let mut test_file = TestFile::new(file);
        unsafe {
            let reader = open_reader(host.runtime(), &mut test_file, &reader_options(1, None));

            let date_column_name = CString::new("d").expect("valid name");
            let date_column =
                vortex_ffi_expr_column(date_column_name.as_ptr(), std::ptr::null_mut());
            let date_literal =
                vortex_ffi_expr_literal_date(FFI_VortexTimeUnit::Days, 15, std::ptr::null_mut());
            assert!(!date_literal.is_null());
            let date_filter = vortex_ffi_expr_compare(
                FFI_VortexComparisonOperator::Gt,
                date_column,
                date_literal,
                std::ptr::null_mut(),
            );
            let mut options = scan_options();
            options.filter = date_filter;
            let consumer = run_scan(reader, &options, None, true);
            assert_eq!(consumer.wait(), None);
            assert_eq!(consumer.rows(), 2);

            let rendered = vortex_ffi_expr_display(date_filter);
            assert!(!rendered.is_null());
            assert!(!CStr::from_ptr(rendered).to_bytes().is_empty());
            vortex_ffi_free_string(rendered);

            vortex_ffi_expr_free(date_filter);
            vortex_ffi_expr_free(date_literal);
            vortex_ffi_expr_free(date_column);

            let ts_column_name = CString::new("ts").expect("valid name");
            let ts_column = vortex_ffi_expr_column(ts_column_name.as_ptr(), std::ptr::null_mut());
            let timezone = CString::new("UTC").expect("valid name");
            let ts_literal = vortex_ffi_expr_literal_timestamp(
                FFI_VortexTimeUnit::Microseconds,
                timezone.as_ptr(),
                2_000_000,
                std::ptr::null_mut(),
            );
            assert!(!ts_literal.is_null());
            let ts_filter = vortex_ffi_expr_compare(
                FFI_VortexComparisonOperator::Lte,
                ts_column,
                ts_literal,
                std::ptr::null_mut(),
            );
            let mut options = scan_options();
            options.filter = ts_filter;
            let consumer = run_scan(reader, &options, None, true);
            assert_eq!(consumer.rows(), 2);
            vortex_ffi_expr_free(ts_filter);
            vortex_ffi_expr_free(ts_literal);
            vortex_ffi_expr_free(ts_column);

            // Values and units that no literal exists for.
            assert!(vortex_ffi_expr_literal_date(
                FFI_VortexTimeUnit::Days,
                i64::from(i32::MAX) + 1,
                std::ptr::null_mut()
            )
            .is_null());
            assert!(vortex_ffi_expr_literal_date(
                FFI_VortexTimeUnit::Seconds,
                1,
                std::ptr::null_mut()
            )
            .is_null());
            assert!(vortex_ffi_expr_literal_timestamp(
                FFI_VortexTimeUnit::Days,
                std::ptr::null(),
                1,
                std::ptr::null_mut()
            )
            .is_null());

            vortex_ffi_reader_free(reader);
        }
    }

    /// Many splits over several worker threads: every row shows up once, and the scan never gets
    /// further ahead than it was allowed to.
    #[test]
    fn ffi_scan_on_host_threads() {
        let batches: Vec<RecordBatch> = (0..64)
            .map(|batch| {
                let ids: Vec<i64> = (0..10_000).map(|i| batch * 10_000 + i).collect();
                let names: Vec<Option<&str>> = ids.iter().map(|_| Some("x")).collect();
                test_batch(ids, names)
            })
            .collect();
        let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        let mut file = TestFile::new(unsafe { write_file(batches) });

        let host = TestHost::new(4);
        unsafe {
            let reader = open_reader(
                host.runtime(),
                &mut file,
                &reader_options(4, Some((1 << 20, 4 << 20))),
            );
            let mut options = scan_options();
            options.max_splits_in_flight = 3;
            let consumer = run_scan(reader, &options, None, true);
            assert_eq!(consumer.rows(), total_rows);

            let mut ids: Vec<i64> = consumer
                .chunks
                .lock()
                .expect("lock")
                .iter()
                .flat_map(|(_, batch)| batch.columns[0].integers())
                .collect();
            ids.sort_unstable();
            assert_eq!(ids.len(), total_rows);
            assert!(ids.iter().enumerate().all(|(i, id)| *id == i as i64));

            let indices = consumer.split_indices();
            assert!(indices.len() > 1, "the file must have several splits");
            assert!(indices
                .iter()
                .enumerate()
                .all(|(i, index)| *index == i as u64));

            assert!(
                consumer.max_outstanding.load(Ordering::Relaxed)
                    <= options.max_splits_in_flight as usize,
                "{} chunks were outstanding, max_splits_in_flight is {}",
                consumer.max_outstanding.load(Ordering::Relaxed),
                options.max_splits_in_flight
            );

            vortex_ffi_reader_free(reader);
        }
    }

    /// A cancelled scan stops without announcing an end.
    #[test]
    fn ffi_scan_cancel() {
        let batches: Vec<RecordBatch> = (0..32)
            .map(|batch| {
                let ids: Vec<i64> = (0..10_000).map(|i| batch * 10_000 + i).collect();
                let names: Vec<Option<&str>> = ids.iter().map(|_| Some("x")).collect();
                test_batch(ids, names)
            })
            .collect();
        let mut file = TestFile::new(unsafe { write_file(batches) });

        let mut host = TestHost::new(2);
        unsafe {
            let reader = open_reader(
                host.runtime(),
                &mut file,
                &reader_options(2, Some((1 << 20, 4 << 20))),
            );
            let consumer = TestConsumer::new(None);
            let mut options = scan_options();
            options.max_splits_in_flight = 2;
            let scan = start_scan(reader, &options, &consumer);

            std::thread::sleep(std::time::Duration::from_millis(50));
            vortex_ffi_scan_cancel(scan);
            host.stop();
            assert!(
                consumer.finished.lock().expect("lock").is_none(),
                "a cancelled scan must not report its end"
            );
            vortex_ffi_scan_free(scan);
            vortex_ffi_reader_free(reader);
            drop(host);
        }
    }

    /// One I/O failure takes down every split in the air at once, so nothing is delivered and there
    /// is no chunk for the host to release. The driver is stuck waiting on a permit and still has
    /// to report.
    #[test]
    fn ffi_scan_reports_io_error_while_blocked_on_permits() {
        let mut state: u64 = 0x9E3779B97F4A7C15;
        let mut next = move || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };
        let batches: Vec<RecordBatch> = (0..32)
            .map(|_| {
                let ids: Vec<i64> = (0..10_000).map(|_| next() as i64).collect();
                let names: Vec<String> = (0..10_000).map(|_| format!("{:016x}", next())).collect();
                test_batch(ids, names.iter().map(|name| Some(name.as_str())).collect())
            })
            .collect();
        let data = unsafe { write_file(batches) };
        assert!(
            data.len() > 1 << 20,
            "test file is only {} bytes",
            data.len()
        );
        let mut file = TestFile::new(data);

        let mut host = TestHost::new(2);
        unsafe {
            let reader = open_reader(
                host.runtime(),
                &mut file,
                &reader_options(2, Some((1 << 20, 4 << 20))),
            );
            file.fail_reads.store(true, Ordering::Relaxed);
            let consumer = TestConsumer::new(None);
            let mut options = scan_options();
            options.max_splits_in_flight = 4;
            let scan = start_scan(reader, &options, &consumer);

            let outcome = consumer.wait_for(std::time::Duration::from_secs(10));
            vortex_ffi_scan_cancel(scan);
            host.stop();
            let error_message = outcome
                .expect("on_finish was never called after an I/O error")
                .expect("the scan must fail");
            assert!(
                error_message.contains("read callback failed"),
                "{error_message}"
            );
            vortex_ffi_scan_free(scan);
            vortex_ffi_reader_free(reader);
        }
    }

    /// The same standoff from the other side: the consumer rejects everything without cancelling,
    /// so no permit ever returns, and the first rejection still has to come out.
    #[test]
    fn ffi_scan_reports_error_when_every_chunk_is_rejected() {
        let batches: Vec<RecordBatch> = (0..64)
            .map(|batch| {
                let ids: Vec<i64> = (0..10_000).map(|i| batch * 10_000 + i).collect();
                let names: Vec<Option<&str>> = ids.iter().map(|_| Some("x")).collect();
                test_batch(ids, names)
            })
            .collect();
        let mut file = TestFile::new(unsafe { write_file(batches) });

        let mut host = TestHost::new(2);
        unsafe {
            let reader = open_reader(
                host.runtime(),
                &mut file,
                &reader_options(2, Some((1 << 20, 4 << 20))),
            );
            let consumer = TestConsumer::new_failing_all();
            let mut options = scan_options();
            options.max_splits_in_flight = 2;
            let scan = start_scan(reader, &options, &consumer);

            let outcome = consumer.wait_for(std::time::Duration::from_secs(10));
            vortex_ffi_scan_cancel(scan);
            host.stop();
            let error_message = outcome
                .expect("on_finish was never called while every chunk was rejected")
                .expect("the scan must fail");
            assert!(error_message.contains("convert"), "{error_message}");
            vortex_ffi_scan_free(scan);
            vortex_ffi_reader_free(reader);
        }
    }

    /// Merging turns neighbouring segments into a single call.
    #[test]
    fn ffi_read_coalescing() {
        let mut state: u64 = 0x9E3779B97F4A7C15;
        let mut next = move || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };
        let batches: Vec<RecordBatch> = (0..32)
            .map(|_| {
                let ids: Vec<i64> = (0..10_000).map(|_| next() as i64).collect();
                let names: Vec<String> = (0..10_000).map(|_| format!("{:016x}", next())).collect();
                test_batch(ids, names.iter().map(|name| Some(name.as_str())).collect())
            })
            .collect();
        let data = unsafe { write_file(batches) };
        assert!(
            data.len() > 1 << 20,
            "test file is only {} bytes",
            data.len()
        );

        let reads = |coalesce: Option<(u64, u64)>| -> usize {
            let host = TestHost::new(2);
            let mut file = TestFile::new(data.clone());
            unsafe {
                let reader = open_reader(host.runtime(), &mut file, &reader_options(1, coalesce));
                let consumer = run_scan(reader, &scan_options(), None, true);
                assert_eq!(consumer.rows(), 320_000);
                vortex_ffi_reader_free(reader);
            }
            file.reads()
        };

        let plain = reads(None);
        let coalesced = reads(Some((1 << 20, 4 << 20)));
        assert!(
            coalesced < plain,
            "coalesced {coalesced} reads, plain {plain} reads"
        );
    }

    /// Nothing in here owns a thread: no reactor and no blocking pool may be left standing.
    #[test]
    fn ffi_spawns_no_threads() {
        let batches: Vec<RecordBatch> = (0..8)
            .map(|batch| {
                let ids: Vec<i64> = (0..10_000).map(|i| batch * 10_000 + i).collect();
                let names: Vec<Option<&str>> = ids.iter().map(|_| Some("z")).collect();
                test_batch(ids, names)
            })
            .collect();
        {
            let host = TestHost::new(2);
            let mut file = TestFile::new(unsafe {
                write_file_with_options(host.runtime(), batches, ptr::null())
            });
            unsafe {
                let reader = open_reader(
                    host.runtime(),
                    &mut file,
                    &reader_options(2, Some((1 << 20, 4 << 20))),
                );
                let consumer = run_scan(reader, &scan_options(), None, true);
                assert_eq!(consumer.rows(), 80_000);
                vortex_ffi_reader_free(reader);
            }
        }
        let names = thread_names();
        assert!(
            !names
                .iter()
                .any(|name| name.starts_with("async-io") || name.starts_with("blocking")),
            "unexpected library threads: {names:?}"
        );
    }

    /// A task woken after its runtime is gone is not dropped inside the wake: whoever wakes it can
    /// hold a lock that the task's future takes when dropped, as `kanal` does with its channels.
    #[test]
    fn task_woken_after_runtime_is_gone_is_not_dropped_inside_wake() {
        /// Takes the lock when dropped, and records whether it got it.
        struct LockOnDrop {
            lock: Arc<Mutex<Option<Waker>>>,
            took_lock: Arc<AtomicBool>,
        }

        impl Drop for LockOnDrop {
            fn drop(&mut self) {
                let took_lock = self.lock.try_lock().is_ok();
                self.took_lock.store(took_lock, Ordering::SeqCst);
            }
        }

        let lock: Arc<Mutex<Option<Waker>>> = Arc::new(Mutex::new(None));
        let took_lock = Arc::new(AtomicBool::new(false));
        let runtime = HostRuntime::new(0, None);
        let on_drop = LockOnDrop {
            lock: lock.clone(),
            took_lock: took_lock.clone(),
        };
        let handle = runtime.spawn_on(
            FFI_VortexTaskQueue::CPU,
            futures::future::poll_fn(move |context| {
                *on_drop.lock.lock().expect("not poisoned") = Some(context.waker().clone());
                Poll::<()>::Pending
            })
            .boxed(),
        );
        drop(handle);
        assert_eq!(runtime.run(FFI_VortexTaskQueue::CPU, usize::MAX), 1);
        // The task is idle now, and only its waker keeps it alive.
        drop(runtime);

        {
            let mut waker = lock.lock().expect("not poisoned");
            waker.take().expect("the task was polled").wake();
            // A drop inside `wake` would have found the lock taken.
            assert!(!took_lock.load(Ordering::SeqCst));
        }
        drop_deferred();
        assert!(took_lock.load(Ordering::SeqCst));
    }

    /// A panic of a task that nothing joins is reported by `vortex_ffi_runtime_run`, not swallowed.
    #[test]
    fn ffi_runtime_run_reports_panic() {
        unsafe {
            let runtime = vortex_ffi_runtime_new(std::ptr::null_mut(), None);
            let handle = (*runtime).inner.spawn_on(
                FFI_VortexTaskQueue::CPU,
                async { panic!("task failure") }.boxed(),
            );
            drop(handle);

            let mut error: *mut c_char = std::ptr::null_mut();
            let result = vortex_ffi_runtime_run(runtime, FFI_VortexTaskQueue::CPU, 0, &mut error);
            assert_eq!(result, -1);
            let message = CStr::from_ptr(error).to_str().expect("utf-8").to_string();
            assert!(message.contains("task failure"), "{message}");
            vortex_ffi_free_string(error);

            vortex_ffi_runtime_free(runtime);
        }
    }

    /// Without a notification callback the runtime advances on the thread inside the call, so one
    /// thread on its own can carry a whole scan.
    #[test]
    fn ffi_scan_without_host_threads() {
        let batches: Vec<RecordBatch> = (0..8)
            .map(|batch| {
                let ids: Vec<i64> = (0..10_000).map(|i| batch * 10_000 + i).collect();
                let names: Vec<Option<&str>> = ids.iter().map(|_| Some("q")).collect();
                test_batch(ids, names)
            })
            .collect();
        let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        let mut file = TestFile::new(unsafe { write_file(batches) });

        unsafe {
            let runtime = vortex_ffi_runtime_new(std::ptr::null_mut(), None);
            let reader = open_reader(
                runtime,
                &mut file,
                &reader_options(1, Some((1 << 20, 4 << 20))),
            );
            let consumer = TestConsumer::new(None);
            let mut options = scan_options();
            options.max_splits_in_flight = 2;
            let scan = start_scan(reader, &options, &consumer);

            let mut error: *mut c_char = std::ptr::null_mut();
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
            while consumer.finished.lock().expect("lock").is_none() {
                let cpu = vortex_ffi_runtime_run(runtime, FFI_VortexTaskQueue::CPU, 4, &mut error);
                let io = vortex_ffi_runtime_run(runtime, FFI_VortexTaskQueue::IO, 4, &mut error);
                assert!(cpu >= 0 && io >= 0, "a task panicked");
                let released = consumer.outstanding.swap(0, Ordering::Relaxed);
                if released > 0 {
                    vortex_ffi_scan_release(scan, released as u64);
                }
                assert!(
                    std::time::Instant::now() < deadline,
                    "the scan did not finish"
                );
            }
            assert_eq!(consumer.wait(), None);
            assert_eq!(consumer.rows(), total_rows);

            vortex_ffi_scan_free(scan);
            vortex_ffi_reader_free(reader);
            vortex_ffi_runtime_free(runtime);
        }
    }

    /// Sibling scans of one reader would share the read callback and each take the reader's whole
    /// `io_concurrency`, so the second one is refused, and freeing the first one gives the slot back.
    #[test]
    fn ffi_one_scan_per_reader() {
        let batches = vec![test_batch(vec![1, 2, 3], vec![Some("a"), None, Some("c")])];
        let mut file = TestFile::new(unsafe { write_file(batches) });
        let host = TestHost::new(1);
        unsafe {
            let reader = open_reader(host.runtime(), &mut file, &reader_options(1, None));
            let consumer = TestConsumer::new(None);
            let options = scan_options();
            let scan = start_scan(reader, &options, &consumer);

            let mut error: *mut c_char = std::ptr::null_mut();
            let scan_callbacks = consumer.scan_callbacks();
            let second = vortex_ffi_scan_create(reader, &options, &scan_callbacks, &mut error);
            assert!(second.is_null());
            let message = CStr::from_ptr(error).to_str().expect("utf-8").to_string();
            assert!(message.contains("already alive"), "{message}");
            vortex_ffi_free_string(error);

            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
            loop {
                let released = consumer.outstanding.swap(0, Ordering::Relaxed);
                if released > 0 {
                    vortex_ffi_scan_release(scan, released as u64);
                }
                if consumer.finished.lock().expect("lock").is_some() {
                    break;
                }
                assert!(
                    std::time::Instant::now() < deadline,
                    "the scan did not finish"
                );
                std::thread::sleep(std::time::Duration::from_millis(1));
            }
            consumer.wait();
            vortex_ffi_scan_free(scan);

            // The slot came back, so the reader takes another scan.
            let consumer = run_scan(reader, &options, None, true);
            assert_eq!(consumer.rows(), 3);
            vortex_ffi_reader_free(reader);
        }
    }
}
