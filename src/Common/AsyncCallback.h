#pragma once

#include <functional>
#include <string>

#include <Poco/Timespan.h>

/// The vocabulary for "this operation would block; wake me when the descriptor is ready" - the
/// callback type, the events it can be waited on for, and which timeout applies.
///
/// Deliberately separate from `AsyncTaskExecutor`, which is the fiber-based executor that
/// consumes these. The socket buffers only ever *name* this vocabulary and never touch a fiber,
/// so they should not have to depend on the executor - and on Windows they cannot, because
/// fibers are not built there while the socket buffers very much are.
#if defined(OS_LINUX) || defined(OS_DARWIN) || defined(OS_SUNOS)
#include <Common/Epoll.h>
#endif
#if defined(OS_LINUX) || defined(OS_SUNOS)
#include <sys/epoll.h>
#endif

namespace DB
{

enum class AsyncEventTimeoutType : uint8_t
{
    CONNECT,
    RECEIVE,
    SEND,
    NONE,
};

#if defined(OS_LINUX) || defined(OS_DARWIN) || defined(OS_SUNOS)
/// The kqueue-backed compatibility shim in <Common/Epoll.h> defines these on macOS, so the
/// values match the `Epoll` flags on both platforms.
enum AsyncEvent
{
    READ = EPOLLIN,
    WRITE = EPOLLOUT,
    ERROR = EPOLLERR,
};
#else
enum AsyncEvent
{
    READ = 1,
    WRITE = 2,
    ERROR = 4,
};
#endif

/// Called with the descriptor to wait on, its timeout, which timeout that is, a description for
/// diagnostics, and a mask of `AsyncEvent`.
using AsyncCallback = std::function<void(int, Poco::Timespan, AsyncEventTimeoutType, const std::string &, uint32_t)>;

/// Whether a coroutine of `AsyncTaskExecutor` may be resumed on a different thread than the one where it was suspended.
/// The pipeline executor does this with remote reads, hedged connections and asynchronous query sending.
///
/// On AArch64 with MemorySanitizer it is not safe: the compiler reads the thread pointer (`TPIDR_EL0`) once,
/// keeps it in a callee-saved register across calls, and uses it to reach the shadow TLS of MemorySanitizer
/// (`__msan_param_tls` and others). After a coroutine switch inside such a call, the frame continues on another thread
/// with the thread pointer of the previous one, and if that thread has exited, the access faults
/// in `boost::context::fiber::resume`. On x86-64 the TLS is addressed relative to the `fs` segment on every access,
/// so nothing can go stale.
/// In this configuration we use the synchronous code paths instead.
/// See https://github.com/ClickHouse/ClickHouse/issues/110124
#if defined(__aarch64__) && defined(MEMORY_SANITIZER)
inline constexpr bool can_resume_async_tasks_on_another_thread = false;
#else
inline constexpr bool can_resume_async_tasks_on_another_thread = true;
#endif

}
