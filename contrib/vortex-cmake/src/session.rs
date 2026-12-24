//! The Vortex session that every reader and writer of the process shares.
//!
//! Building a session registers every encoding, kernel and function, and each registration copies
//! a registry and publishes it through `arc-swap`, which walks the slots of all threads. That is
//! far too slow to do for every file, and it gets slower with the number of threads in the server.
//!
//! Vortex spawns its tasks through the runtime handle of the session, while every reader and
//! writer has a runtime of its own. So the handle of the session spawns on the runtime entered on
//! the calling thread, which is the runtime of the reader or writer that the call is for.

use std::sync::LazyLock;

use vortex::io::session::RuntimeSessionExt;
use vortex::session::VortexSession;
use vortex::VortexSessionDefault;

use crate::runtime::current_handle;

static SESSION: LazyLock<VortexSession> =
    LazyLock::new(|| VortexSession::default().with_handle(current_handle()));

/// The session to open files and create writers with. Its clones share everything.
pub(crate) fn shared_session() -> VortexSession {
    SESSION.clone()
}
