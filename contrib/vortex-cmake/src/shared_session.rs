//! One Vortex session for every reader and writer of the process.
//!
//! Building a session registers every encoding, kernel and function, and each registration copies
//! a registry and publishes it through `arc-swap`, which walks the slots of all threads. That is
//! far too slow to do for every file, and it gets slower with the number of threads in the server.
//!
//! Vortex spawns its tasks through the runtime handle of the session, while every reader and
//! writer here has a runtime of its own. So the handle of the shared session queues each task on
//! the runtime of the call that is running on this thread.

use std::cell::Cell;
use std::sync::{Arc, LazyLock};

use futures::future::BoxFuture;
use vortex::io::runtime::{AbortHandleRef, Executor, Handle};
use vortex::io::session::RuntimeSessionExt;
use vortex::session::VortexSession;
use vortex::VortexSessionDefault;

use super::HostRuntime;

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
