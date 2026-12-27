#include <Common/ThreadStatus.h>

#include <Core/Settings.h>
#include <Interpreters/Context.h>
#include <base/getPageSize.h>
#include <base/scope_guard.h>
#include <Common/CurrentThread.h>
#include <Common/ErrnoException.h>
#include <Common/Exception.h>
#include <Common/FiberLocal.h>
#include <Common/MemoryTrackerBlockerInThread.h>
#include <Common/QueryProfiler.h>
#include <Common/SignalUnsafeMutationGuard.h>
#include <Common/ThreadProfileEvents.h>
#include <Common/logger_useful.h>
#include <Common/memory.h>
#include <Common/setThreadName.h>
#include <Common/PerCPUMemory.h>

#include <Poco/Logger.h>

#include <csignal>
#if !defined(OS_WINDOWS)
#include <sys/mman.h>
#endif
#include <unordered_map>


namespace DB
{
namespace ErrorCodes
{
    extern const int CANNOT_ALLOCATE_MEMORY;
}

#if !defined(SANITIZER) && defined(OS_HAS_SIGNAL_HANDLERS)
namespace
{

constexpr bool guardPagesEnabled()
{
#ifdef DEBUG_OR_SANITIZER_BUILD
    return true;
#else
    return false;
#endif
}

/// For aarch64 16K is not enough (likely due to tons of registers)
constexpr size_t UNWIND_MINSIGSTKSZ = 32 << 10;

/// Alternative stack for signal handling.
///
/// This stack should not be located in the TLS (thread local storage), since:
/// - TLS locates data on the per-thread stack
/// - And in case of stack in the signal handler will grow too much,
///   it will start overwriting TLS storage
///   (and note, that it is not too small, due to StackTrace obtaining)
/// - Plus there is no way to determine TLS block size, yes there is
///   __pthread_get_minstack() in glibc, but it is private and hence not portable.
///
/// Also we should not use getStackSize() (pthread_attr_getstack()) since it
/// will return 8MB, and this is too huge for signal stack.
struct ThreadStack
{
    ThreadStack()
    {
        auto page_size = getPageSize();
        data = aligned_alloc(page_size, getSize());
        if (!data)
            throw ErrnoException(ErrorCodes::CANNOT_ALLOCATE_MEMORY, "Cannot allocate ThreadStack");

        if constexpr (guardPagesEnabled())
        {
            try
            {
                /// Since the stack grows downward, we need to protect the first page
                memoryGuardInstall(data, page_size);
            }
            catch (...)
            {
                free(data);
                throw;
            }
        }
    }
    ~ThreadStack()
    {
        /// The deadly signal handlers request SA_ONSTACK, so a signal delivered after this point would
        /// run on freed memory. The thread keeps executing thread_local destructors after this one.
        stack_t disable{};
        disable.ss_flags = SS_DISABLE;
        /// Darwin rejects a zero size even when disabling.
        disable.ss_size = getSize();
        if (sigaltstack(&disable, nullptr) != 0)
        {
            const auto saved_errno = errno;
            /// Leak rather than free a stack signals may still be delivered onto.
            try
            {
                LOG_FATAL(getLogger("ThreadStatus"), "Cannot disable the alternative signal stack, leaking it, {}", errnoToString(saved_errno));
            }
            catch (...) // NOLINT(bugprone-empty-catch) Ok: a destructor must not throw, and logging is best-effort
            {
            }
            return;
        }

        if constexpr (guardPagesEnabled())
            memoryGuardRemove(data, getPageSize());

        free(data);
    }

    static size_t getSize()
    {
        auto size = std::max<size_t>({UNWIND_MINSIGSTKSZ, static_cast<size_t>(MINSIGSTKSZ), static_cast<size_t>(getPageSize())});

        /// aligned_alloc() requires size to be a multiple of alignment, but MINSIGSTKSZ on
        /// glibc >= 2.34 is a runtime sysconf(_SC_SIGSTKSZ) value that may not be page-aligned.
        /// Not the case for official builds: they use the static MINSIGSTKSZ from the bundled sysroot.
        size = ::Memory::alignUp(size, getPageSize());

        if constexpr (guardPagesEnabled())
            size += getPageSize();

        return size;
    }
    [[nodiscard]] void * getData() const { return data; }

private:
    void * data = nullptr;
};

}

static thread_local ThreadStack alt_stack;
static thread_local bool has_alt_stack = false;
#endif


ThreadStatus::ThreadStatus()
    : ThreadStatus(getThreadId())
{
}

ThreadStatus::ThreadStatus(NoOSThreadTag)
    : ThreadStatus(NO_OS_THREAD)
{
}

#if defined(OS_DARWIN)
namespace
{
    std::mutex thread_statuses_mutex;
    std::unordered_map<UInt64, ThreadStatus *> thread_statuses TSA_GUARDED_BY(thread_statuses_mutex);
}

/// The analysis does not see the lock through the returned unique_lock.
std::pair<std::unique_lock<std::mutex>, ThreadStatus *> ThreadStatus::findByThreadId(UInt64 thread_id) TSA_NO_THREAD_SAFETY_ANALYSIS
{
    std::unique_lock lock(thread_statuses_mutex);
    auto it = thread_statuses.find(thread_id);
    return {std::move(lock), it == thread_statuses.end() ? nullptr : it->second};
}
#endif

ThreadStatus::ThreadStatus(UInt64 thread_id_)
    : thread_id(thread_id_)
{
    chassert(!current_thread);

    last_rusage = std::make_unique<RUsageCounters>();

    memory_tracker.setDescription("Thread");
    /// memory_tracker is already parented to total_memory_tracker, so a thread that never attaches
    /// to a group still honors total_memory_tracker_sample_probability.
    resolveMemorySampleConfig();
    /// A `ThreadStatus` is created for every job of a thread pool, and `getLogger` locks the global mutex of the
    /// registry of loggers, so all threads of the pools would contend on it.
    static const LoggerPtr thread_status_log = getLogger("ThreadStatus");
    log = thread_status_log;

#if defined(OS_DARWIN)
    /// A failed constructor runs no destructor, so the entry is taken back out on any later throw
    /// (the alternative stack below is allocated on a thread's first ThreadStatus and can throw).
    if (boundToOSThread())
    {
        std::lock_guard lock(thread_statuses_mutex);
        thread_statuses[thread_id] = this;
    }
    scope_guard unregister_on_failure = [this]
    {
        if (boundToOSThread())
        {
            std::lock_guard lock(thread_statuses_mutex);
            thread_statuses.erase(thread_id);
        }
    };
#endif

    ThreadStatus * const previous_thread = current_thread;
    current_thread = this;
    /// A failed constructor runs no destructor, so `current_thread` would keep pointing at the destroyed members
    /// (the alternative stack below can throw) and the code that handles the exception would use them.
    /// The allocations made since then are deferred in `untracked_memory`, so they are flushed first, as the destructor does.
    scope_guard restore_current_thread_on_failure = [this, previous_thread]
    {
        flushUntrackedMemory();
        current_thread = previous_thread;
    };

    /// NOTE: It is important not to do any non-trivial actions (like updating ProfileEvents or logging) before ThreadStatus is created
    /// Otherwise it could lead to SIGSEGV due to current_thread dereferencing

    /// Will set alternative signal stack to provide diagnostics for stack overflow errors.
    /// If not already installed for current thread.
    /// Sanitizer makes larger stack usage and also it's incompatible with alternative stack by default (it sets up and relies on its own).
    /// A target without signal delivery (`OS_HAS_SIGNAL_HANDLERS` undefined) has nothing for the alternative stack to serve.
#if !defined(SANITIZER) && defined(OS_HAS_SIGNAL_HANDLERS)
    if (!has_alt_stack)
    {
        /// Don't repeat tries even if not installed successfully.
        has_alt_stack = true;

        stack_t altstack_description{};
        altstack_description.ss_sp = alt_stack.getData();
        altstack_description.ss_flags = 0;
        altstack_description.ss_size = ThreadStack::getSize();

        /// `SA_ONSTACK` is requested once for all deadly signals in `setupCommonDeadlySignalHandlers`;
        /// the kernel selects this stack at delivery time, so it may be installed afterwards.
        if (0 != sigaltstack(&altstack_description, nullptr))
            LOG_WARNING(log, "Cannot set alternative signal stack for thread, {}", errnoToString());
    }
#endif

    restore_current_thread_on_failure.release();
#if defined(OS_DARWIN)
    unregister_on_failure.release();
#endif
}

ThreadGroupPtr ThreadStatus::getThreadGroup() const
{
    chassert(current_thread == this);
    return thread_group;
}

bool ThreadStatus::hasThreadGroup() const
{
    chassert(current_thread == this);
    return thread_group != nullptr;
}

void ThreadStatus::setQueryId(std::string && new_query_id) noexcept
{
    chassert(query_id.empty());
    SignalUnsafeMutationGuard guard(is_query_id_usable);
    query_id = std::move(new_query_id);
}

void ThreadStatus::clearQueryId() noexcept
{
    SignalUnsafeMutationGuard guard(is_query_id_usable);
    query_id.clear();
}

std::string_view ThreadStatus::getQueryId() const
{
    if (!is_query_id_usable.load(std::memory_order_acquire))
        return "";

    std::atomic_signal_fence(std::memory_order_seq_cst);
    return query_id;
}

ContextPtr ThreadStatus::tryGetQueryContext() const
{
    return query_context.lock();
}

bool ThreadStatus::isQueryContext(const ContextWeakPtr & context) const
{
    return !query_context.owner_before(context) && !context.owner_before(query_context);
}

ContextPtr ThreadStatus::getGlobalContext() const
{
    return global_context.lock();
}

void ThreadGroup::attachInternalTextLogsQueue(const InternalTextLogsQueuePtr & logs_queue, LogsLevel logs_level)
{
    std::lock_guard lock(mutex);
    shared_data.logs_queue_ptr = logs_queue;
    shared_data.client_logs_level = logs_level;
}

void ThreadStatus::attachInternalTextLogsQueue(const InternalTextLogsQueuePtr & logs_queue,
                                               LogsLevel logs_level)
{
    local_data.logs_queue_ptr = logs_queue;
    local_data.client_logs_level = logs_level;

    if (thread_group)
        thread_group->attachInternalTextLogsQueue(logs_queue, logs_level);
}

InternalTextLogsQueuePtr ThreadStatus::getInternalTextLogsQueue() const
{
    return local_data.logs_queue_ptr.lock();
}

InternalProfileEventsQueuePtr ThreadStatus::getInternalProfileEventsQueue() const
{
    return local_data.profile_queue_ptr.lock();
}

const String & ThreadStatus::getQueryForLog() const
{
    return local_data.query_for_logs;
}

LogsLevel ThreadStatus::getClientLogsLevel() const
{
    return local_data.client_logs_level;
}

void ThreadStatus::flushUntrackedMemory()
{
    /// The deferred bytes our contribution accounted for are about to be tracked, so remove it.
    per_cpu_memory.release(per_cpu_untracked_memory);

    Int64 current_untracked_memory = untracked_memory.load();
    if (current_untracked_memory == 0)
        return;

    MemoryTrackerBlockerInThread blocker(untracked_memory_blocker_level, MemoryTrackerBlockerInThread::ExactLevel{});
    untracked_memory.store(0);
    untracked_memory_flushed_unchecked = std::max<Int64>(0, untracked_memory_flushed_unchecked + current_untracked_memory);
    memory_tracker.adjustWithUntrackedMemory(current_untracked_memory);
}

void ThreadStatus::publishUntrackedMemory()
{
    if (!per_cpu_memory.publish(untracked_memory.load(), per_cpu_untracked_memory))
        flushUntrackedMemory();
}

namespace
{
/// Per fiber: a fiber that suspends inside a blocker must neither block the cancellation of the other fibers on its
/// thread nor lose its own blocker when it resumes on another thread.
constinit FiberLocal<bool, FiberLocalSlot::QUERY_CANCELLATION_BLOCKED> query_cancellation_blocked;
}

ThreadStatus::QueryCancellationBlocker::QueryCancellationBlocker()
    : previous(query_cancellation_blocked)
{
    query_cancellation_blocked = true;
}

ThreadStatus::QueryCancellationBlocker::~QueryCancellationBlocker()
{
    query_cancellation_blocked = previous;
}

bool ThreadStatus::QueryCancellationBlocker::isActive()
{
    return query_cancellation_blocked;
}

bool ThreadStatus::isQueryCanceled() const
{
    if (!thread_group || query_cancellation_blocked)
        return false;

    if (local_data.query_is_canceled_predicate)
        return local_data.query_is_canceled_predicate();
    return false;
}

void ThreadStatus::throwIfQueryCanceled() const
{
    if (!thread_group || query_cancellation_blocked)
        return;

    if (local_data.throw_if_query_canceled_predicate)
        local_data.throw_if_query_canceled_predicate();
}

size_t ThreadStatus::getNextPlanStepIndex() const
{
    return local_data.plan_step_index->fetch_add(1);
}

size_t ThreadStatus::getNextPipelineProcessorIndex() const
{
    return local_data.pipeline_processor_index->fetch_add(1);
}

ThreadStatus::~ThreadStatus()
{
#if defined(OS_DARWIN)
    if (boundToOSThread())
    {
        std::lock_guard lock(thread_statuses_mutex);
        thread_statuses.erase(thread_id);
    }
#endif
    /// It may cause segfault if query_context was destroyed, but was not detached
    auto query_context_ptr = query_context.lock();
    chassert((!query_context_ptr && getQueryId().empty()) || (query_context_ptr && getQueryId() == query_context_ptr->getCurrentQueryId()));

    /// detachGroup if it was attached
    if (deleter)
        deleter();

    chassert(current_thread == this);

    /// Flush untracked_memory **right before** switching the current_thread to avoid losing untracked_memory in deleter (detachFromGroup)
    flushUntrackedMemory();

    /// Only change current_thread if it's currently being used by this ThreadStatus
    /// For example, PushingToViews chain creates and deletes ThreadStatus instances while running in the main query thread
    if (current_thread == this)
        current_thread = nullptr;
    else
        LOG_FATAL(log, "current_thread contains invalid address");
}

void ThreadStatus::updatePerformanceCounters()
{
    try
    {
        auto & counters = current_performance_counters ? *current_performance_counters : performance_counters;
        RUsageCounters::updateProfileEvents(*last_rusage, counters);
        if (taskstats)
            taskstats->updateCounters(counters);
    }
    catch (...)
    {
        tryLogCurrentException(log);
    }
}

void ThreadStatus::updatePerformanceCountersIfNeeded()
{
    if (last_rusage->thread_id == 0)
        return; // Performance counters are not initialized, so there is no need to update them

    constexpr UInt64 performance_counters_update_period_microseconds = 10 * 1000; // 10 milliseconds
    UInt64 total_elapsed_microseconds = stopwatch.elapsedMicroseconds();
    if (last_performance_counters_update_time + performance_counters_update_period_microseconds < total_elapsed_microseconds)
    {
        updatePerformanceCounters();
        last_performance_counters_update_time = total_elapsed_microseconds;
    }
}

void ThreadStatus::onFatalError()
{
    if (fatal_error_callback)
        fatal_error_callback();
}

ThreadStatus * MainThreadStatus::main_thread = nullptr;
std::atomic_flag MainThreadStatus::is_initialized;

MainThreadStatus & MainThreadStatus::getInstance()
{
    static MainThreadStatus thread_status;
    return thread_status;
}

MainThreadStatus::MainThreadStatus()
{
    main_thread = current_thread;
    is_initialized.test_and_set(std::memory_order_relaxed);
}

MainThreadStatus::~MainThreadStatus()
{
    reset();
    /// Stop gathering task stats. We do this to avoid issues due to static object destruction order
    /// `MainThreadStatus thread_status` inside MainThreadStatus::getInstance might call detachFromGroup which calls taskstats->updateCounters
    /// `thread_local auto metrics_provider` inside TasksStatsCounters::TasksStatsCounters holds the file descriptors open
    /// If the `metrics_provider` static object is destroyed first then by the time when the destructor of `thread_status` is called
    /// the file descriptors are closed, which will throw errors.
    /// As we don't really care about stats of the main thread (they won't be used) it's simpler to just disable them before the
    /// implicit ~ThreadStatus is called here
    getInstance().taskstats = nullptr;
    main_thread = nullptr;
}

}
