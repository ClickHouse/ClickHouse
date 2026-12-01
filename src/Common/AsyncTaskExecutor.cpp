#include <cstdlib>
#include <cstring>
#include <unistd.h>
#include <Common/AsyncTaskExecutor.h>
#include <base/scope_guard.h>
#include <fmt/format.h>


namespace DB
{

AsyncTaskExecutor::AsyncTaskExecutor(
    std::unique_ptr<AsyncTask> task_,
    String operation_name_,
    std::optional<OpenTelemetry::TracingContextOnThread> external_trace_context_)
    : task(std::move(task_))
    , operation_name(std::move(operation_name_))
    , parent_trace_context(OpenTelemetry::CurrentContext())
    , external_trace_context(std::move(external_trace_context_))
{
}

void AsyncTaskExecutor::resume()
{
    if (routine_is_finished)
        return;

    /// Create coroutine lazily on first resume() call.
    if (!coroutine)
        createCoroutine();

    if (!checkBeforeTaskResume())
        return;

    {
        std::lock_guard guard(coroutine_lock);
        if (is_cancelled)
            return;

        resumeUnlocked();

        /// Destroy coroutine when it's finished.
        if (routine_is_finished)
            destroyCoroutine();

        if (exception)
            processException(exception);
    }

    afterTaskResume();
}

void AsyncTaskExecutor::resumeUnlocked()
{
    coroutine.resume();
}

void AsyncTaskExecutor::cancel()
{
    std::lock_guard guard(coroutine_lock);
    is_cancelled = true;
    {
        SCOPE_EXIT({ destroyCoroutine(); });
        cancelBefore();
    }
    cancelAfter();
}

void AsyncTaskExecutor::restart()
{
    std::lock_guard guard(coroutine_lock);
    if (!routine_is_finished)
        destroyCoroutine();
    routine_is_finished = false;
}

namespace
{

/// EXPERIMENT: uses the given amount of the coroutine stack, to test what happens when a coroutine
/// needs more stack than it has. Controlled by CLICKHOUSE_EXPERIMENT_COROUTINE_BURN_STACK_KB.
NO_INLINE size_t experimentBurnStackImpl(size_t kilobytes)
{
    char buffer[1024];
    memset(buffer, static_cast<int>(kilobytes), sizeof(buffer));
    /// The optimizer must not shrink the buffer to the bytes that are read below.
    __asm__ __volatile__("" : : "r"(buffer) : "memory");
    if (kilobytes <= 1)
        return static_cast<size_t>(buffer[1023]);
    return experimentBurnStackImpl(kilobytes - 1) + static_cast<size_t>(buffer[0]);
}

void experimentBurnStack()
{
    static const size_t kilobytes = []
    {
        const char * value = getenv("CLICKHOUSE_EXPERIMENT_COROUTINE_BURN_STACK_KB"); // NOLINT(concurrency-mt-unsafe)
        return value ? static_cast<size_t>(std::strtoull(value, nullptr, 10)) : 0;
    }();
    /// With a trigger file, the stack is burnt only while the file exists, so that the server can be warmed up first.
    static const char * trigger_file = getenv("CLICKHOUSE_EXPERIMENT_COROUTINE_BURN_TRIGGER_FILE"); // NOLINT(concurrency-mt-unsafe)
    if (kilobytes && (!trigger_file || 0 == access(trigger_file, F_OK)))
        experimentBurnStackImpl(kilobytes);
}

}

struct AsyncTaskExecutor::Routine
{
    AsyncTaskExecutor & executor;

    struct AsyncCallback
    {
        AsyncTaskExecutor & executor;
        SuspendCallback suspend_callback;

        void operator()(int fd, Poco::Timespan timeout, AsyncEventTimeoutType type, const std::string & desc, uint32_t events)
        {
            executor.processAsyncEvent(fd, timeout, type, desc, events);
            suspend_callback();
            executor.clearAsyncEvent();
        }
    };

    void operator()(SuspendCallback suspend_callback)
    {
        /// Either run inside the caller-owned span, or seed the fiber-local tracing context from the
        /// thread that created the executor and open one span per task execution.
        std::optional<OpenTelemetry::TracingContextGuard> trace_context_guard;
        std::optional<OpenTelemetry::TracingContextHolder> trace_context_holder;
        if (executor.external_trace_context)
            trace_context_guard.emplace(*executor.external_trace_context);
        else
            trace_context_holder.emplace(executor.operation_name, executor.parent_trace_context);

        experimentBurnStack();

        auto async_callback = AsyncCallback{executor, suspend_callback};
        try
        {
            executor.task->run(async_callback, suspend_callback);
        }
        catch (const boost::context::detail::forced_unwind &)
        {
            /// This exception is thrown by coroutine implementation in case if coroutine is being deleted but hasn't exited
            /// It should not be caught or it will segfault.
            /// Other exceptions must be caught
            throw;
        }
        catch (...)
        {
            executor.exception = std::current_exception();
        }

        executor.routine_is_finished = true;
    }
};

void AsyncTaskExecutor::createCoroutine()
{
    coroutine = StackfulCoroutine(coroutine_stack, Routine{*this});
}

void AsyncTaskExecutor::destroyCoroutine()
{
    StackfulCoroutine to_destroy = std::move(coroutine);
}

String getSocketTimeoutExceededMessageByTimeoutType(AsyncEventTimeoutType type, Poco::Timespan timeout, const String & socket_description)
{
    switch (type)
    {
        case AsyncEventTimeoutType::CONNECT:
            return fmt::format("Timeout exceeded while connecting to socket ({}, connection timeout {} ms)", socket_description, timeout.totalMilliseconds());
        case AsyncEventTimeoutType::RECEIVE:
            return fmt::format("Timeout exceeded while reading from socket ({}, receive timeout {} ms)", socket_description, timeout.totalMilliseconds());
        case AsyncEventTimeoutType::SEND:
            return fmt::format("Timeout exceeded while writing to socket ({}, send timeout {} ms)", socket_description, timeout.totalMilliseconds());
        default:
            return fmt::format("Timeout exceeded while working with socket ({}, {} ms)", socket_description, timeout.totalMilliseconds());
    }
}

}

