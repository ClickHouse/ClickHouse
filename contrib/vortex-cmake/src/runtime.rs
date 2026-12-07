//! The runtime that the host drives: futures that Vortex spawns wait in two queues, and the caller runs
//! them on its own threads.
//!
//! One Vortex session serves every reader and writer of the process. Building a session registers
//! every encoding, kernel and function, and each registration copies a registry and publishes it
//! through `arc-swap`, which walks the slots of all threads. That is far too slow to do for every
//! file, and it gets slower with the number of threads in the server.
//!
//! Vortex spawns its tasks through the runtime handle of the session, while every reader and
//! writer here has a runtime of its own. So the handle of the shared session queues each task on
//! the runtime of the call that is running on this thread.

use std::cell::{Cell, RefCell};
use std::ffi::{c_char, c_void};
use std::future::Future;
use std::pin::pin;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock, Mutex, Weak};
use std::task::{Context, Poll, Waker};

use async_task::Runnable;
use concurrent_queue::ConcurrentQueue;
use futures::future::BoxFuture;
use futures::FutureExt;
use vortex::io::runtime::{AbortHandle, AbortHandleRef, Executor, Handle};
use vortex::io::session::RuntimeSessionExt;
use vortex::session::VortexSession;
use vortex::VortexSessionDefault;

use crate::ffi_wrap;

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
pub(crate) struct HostRuntime {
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
    pub(crate) fn new(context: usize, notify: FFI_VortexTaskReadyCallback) -> Arc<Self> {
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

    /// The handle that the tasks of this crate are spawned through, while Vortex spawns through the
    /// shared session. Deliberately a weak reference: the runtime is kept alive by the reader or
    /// writer that owns it.
    pub(crate) fn handle(self: &Arc<Self>) -> Handle {
        let executor: Arc<dyn Executor> = self.clone();
        Handle::new(Arc::downgrade(&executor))
    }

    pub(crate) fn spawn_on(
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

    pub(crate) fn run(&self, queue: FFI_VortexTaskQueue, max_tasks: usize) -> usize {
        let _current = CurrentRuntimeGuard::enter(self);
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
    pub(crate) fn block_on<F: Future>(self: &Arc<Self>, future: F) -> F::Output {
        let _current = CurrentRuntimeGuard::enter(self);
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
pub(crate) fn drop_deferred() {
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
pub(crate) struct DropDeferredOnExit;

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

impl FFI_VortexRuntime {
    /// The runtime that readers created on this one share.
    pub(crate) fn host(&self) -> Arc<HostRuntime> {
        self.inner.clone()
    }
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

thread_local! {
    static CURRENT_RUNTIME: Cell<*const HostRuntime> = const { Cell::new(std::ptr::null()) };
}

/// Makes the shared session spawn on `runtime` on this thread until dropped. The runtime has to
/// outlive the guard.
pub(crate) struct CurrentRuntimeGuard {
    previous: *const HostRuntime,
}

impl CurrentRuntimeGuard {
    pub(crate) fn enter(runtime: &HostRuntime) -> Self {
        Self {
            previous: CURRENT_RUNTIME.with(|current| current.replace(runtime)),
        }
    }
}

impl Drop for CurrentRuntimeGuard {
    fn drop(&mut self) {
        CURRENT_RUNTIME.with(|current| current.set(self.previous));
    }
}

fn with_current_runtime<R>(f: impl FnOnce(&HostRuntime) -> R) -> R {
    let runtime = CURRENT_RUNTIME.with(Cell::get);
    // Every place that runs Vortex code enters a guard, so a task spawned anywhere else is a bug,
    // and it has no runtime that could run it.
    assert!(
        !runtime.is_null(),
        "Vortex spawned a task outside a call that has a runtime"
    );
    // The guard that set the pointer is alive on this thread, and so is its runtime.
    f(unsafe { &*runtime })
}

struct CurrentRuntime;

impl Executor for CurrentRuntime {
    fn spawn(&self, future: BoxFuture<'static, ()>) -> AbortHandleRef {
        with_current_runtime(|runtime| runtime.spawn(future))
    }

    fn spawn_io(&self, future: BoxFuture<'static, ()>) -> AbortHandleRef {
        with_current_runtime(|runtime| runtime.spawn_io(future))
    }

    fn spawn_cpu(&self, task: Box<dyn FnOnce() + Send + 'static>) -> AbortHandleRef {
        with_current_runtime(|runtime| runtime.spawn_cpu(task))
    }

    fn spawn_blocking_io(&self, task: Box<dyn FnOnce() + Send + 'static>) -> AbortHandleRef {
        with_current_runtime(|runtime| runtime.spawn_blocking_io(task))
    }
}

/// The handle holds a weak reference, so the executor lives as long as the process.
static EXECUTOR: LazyLock<Arc<dyn Executor>> = LazyLock::new(|| Arc::new(CurrentRuntime));

static SESSION: LazyLock<VortexSession> =
    LazyLock::new(|| VortexSession::default().with_handle(Handle::new(Arc::downgrade(&EXECUTOR))));

/// The session to open files and create writers with. Its clones share everything.
pub(crate) fn shared_session() -> VortexSession {
    SESSION.clone()
}
