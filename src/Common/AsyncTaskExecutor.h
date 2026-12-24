#pragma once

#include <atomic>
#include <mutex>
#include <optional>
#include <base/types.h>
#include <Common/AsyncCallback.h>

/// The executor is fiber-based, and fibers are not built on Windows - `FiberStack` rests on
/// `getrlimit` and mmap guard pages, and the async event loop that drives all of this is left out
/// there as well (see docs/en/development/build-cross-windows.md). The callback vocabulary above
/// stays available to everyone.
#if !defined(OS_WINDOWS)
#include <Common/Epoll.h>
#include <Common/StackfulCoroutine.h>
#include <Common/CoroutineStack.h>
#include <Common/OpenTelemetryTraceContext.h>
#include <Poco/Timespan.h>

#if defined(OS_LINUX)
#include <sys/epoll.h>
#endif


namespace DB
{

using SuspendCallback = std::function<void()>;

struct CoroutineInfo
{
    const StackfulCoroutine * coroutine = nullptr;
    const CoroutineInfo * parent_coroutine_info = nullptr;
};

/// Base class for a task that will be executed in a coroutine.
/// It has only one method - run, that takes 2 callbacks:
/// 1) async_callback - callback that should be called when this task tries to perform
///    some operation on a file descriptor (e.g. reading from socket) that can block this task execution.
/// 2) suspend_callback - callback that can be called to suspend current coroutine execution explicitly.
struct AsyncTask
{
public:
    virtual void run(AsyncCallback async_callback, SuspendCallback suspend_callback) = 0;
    virtual ~AsyncTask() = default;
};

/// Base class for executing tasks inside a coroutine.
class AsyncTaskExecutor
{
public:
    /// operation_name_ is used as the name of the OpenTelemetry span covering one execution of the task.
    /// With external_trace_context_ the task runs inside a span owned and finished by the caller instead:
    /// that context is installed for the duration of every execution and no span is opened here.
    AsyncTaskExecutor(
        std::unique_ptr<AsyncTask> task_,
        String operation_name_,
        std::optional<OpenTelemetry::TracingContextOnThread> external_trace_context_ = std::nullopt);

    /// Resume task execution. This method returns when task is completed or suspended.
    void resume();

    /// Cancel task execution. Coroutine will be destroyed even if task wasn't finished.
    void cancel();

    /// Restart task execution. Current coroutine will be destroyed
    /// and the new one will be created with the same task.
    /// The next resume() call will start the new task from the beginning
    void restart();

    bool isCancelled() const { return is_cancelled; }

    virtual ~AsyncTaskExecutor() = default;


    /// Kept as a member alias so that `AsyncEvent::READ` keeps resolving; the
    /// values live in <Common/AsyncCallback.h>, which does not depend on fibers.
    using Event = AsyncEvent;

protected:
    /// Method that is called in resume() before actual coroutine resuming.
    /// If it returns false, resume() will return immediately without actual coroutine resuming.
    virtual bool checkBeforeTaskResume() = 0;

    /// Method that is called in resume() after coroutine resuming (when it was finished or suspended).
    virtual void afterTaskResume() = 0;

    /// Method that is called on async event (when async callback is called) before coroutine is suspended.
    virtual void processAsyncEvent(int fd, Poco::Timespan timeout, AsyncEventTimeoutType timeout_type, const std::string & fd_description, uint32_t async_events) = 0;

    /// Method that is called when task is resumed after it was suspended on async event.
    virtual void clearAsyncEvent() = 0;

    /// Process exception caught while task execution. It's called after coroutine resume if exception happened.
    virtual void processException(std::exception_ptr e) { std::rethrow_exception(std::move(e)); }

    /// Method that is called in cancel() before coroutine destruction.
    virtual void cancelBefore() { }
    /// Method that is called in cancel() after coroutine destruction.
    virtual void cancelAfter() { }

    /// Resume coroutine explicitly without mutex locking.
    /// Can be called in cancelBefore().
    void resumeUnlocked();

private:
    struct Routine;

    void createCoroutine();
    void destroyCoroutine();

    CoroutineStack coroutine_stack;
    StackfulCoroutine coroutine;
    std::mutex coroutine_lock;
    std::exception_ptr exception;

    std::atomic_bool routine_is_finished = false;
    std::atomic_bool is_cancelled = false;

    std::unique_ptr<AsyncTask> task;

    const String operation_name;

    /// Spans created inside the task belong to the query trace.
    const OpenTelemetry::TracingContextOnThread parent_trace_context;

    /// The context of the caller-owned span the task runs in, if any (see the constructor).
    const std::optional<OpenTelemetry::TracingContextOnThread> external_trace_context;
};

String getSocketTimeoutExceededMessageByTimeoutType(AsyncEventTimeoutType type, Poco::Timespan timeout, const String & socket_description);

}

#endif
