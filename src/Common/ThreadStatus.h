#pragma once

#include <Core/LogsLevel.h>
#include <Core/Types.h>
#include <IO/Progress.h>
#include <Interpreters/Context_fwd.h>
#include <Common/IThrottler.h>
#include <Common/Logger_fwd.h>
#include <Common/MemoryPressureMonitor.h>
#include <Common/MemoryTracker.h>
#include <Common/PerCPUMemoryThreadState.h>
#include <Common/ProfileEvents.h>
#include <Common/Stopwatch.h>
#include <Common/Scheduler/ResourceLink.h>
#include <Common/UntrackedMemoryRegistry.h>

#include <boost/noncopyable.hpp>

#include <atomic>
#include <functional>
#include <mutex>
#include <unordered_set>
#include <vector>


template <class T>
class ConcurrentBoundedQueue;

namespace DB
{

class QueryStatus;
class ThreadStatus;
class QueryProfilerReal;
class QueryProfilerCPU;
class QueryThreadLog;
class TasksStatsCounters;
struct RUsageCounters;
struct PerfEventsCounters;
class InternalTextLogsQueue;
class InternalProfileTracesQueue;
struct ViewRuntimeData;
class QueryViewsLog;
struct Settings;
class QuerySecrets;
enum class ThreadName : uint8_t;

/// Apply memory-profiler / fault-injection / soft-limit related query settings to a `MemoryTracker`.
/// Query-level sample settings (`memory_profiler_*`) are pushed only when they were actually changed
/// from their default — otherwise the tracker is left at `sample_probability == -1` so that
/// `getResolvedSampleConfig` transparently falls through to `total_memory_tracker_sample_probability`.
void configureMemoryTrackerFromSettings(bool has_trace_collector, MemoryTracker & memory_tracker, const Settings & settings);

using InternalTextLogsQueuePtr = std::shared_ptr<InternalTextLogsQueue>;
using InternalTextLogsQueueWeakPtr = std::weak_ptr<InternalTextLogsQueue>;

using InternalProfileEventsQueue = ConcurrentBoundedQueue<Block>;
using InternalProfileEventsQueuePtr = std::shared_ptr<InternalProfileEventsQueue>;
using InternalProfileEventsQueueWeakPtr = std::weak_ptr<InternalProfileEventsQueue>;
using InternalProfileTracesQueuePtr = std::shared_ptr<InternalProfileTracesQueue>;

using QueryIsCanceledPredicate = std::function<bool()>;
/// Throws the real cancellation cause if the query has been cancelled and its process-list element is available.
using ThrowIfQueryCanceledPredicate = std::function<void()>;

/** Thread group is a collection of threads dedicated to single task
  * (query or other process like background merge).
  *
  * ProfileEvents (counters) from a thread are propagated to thread group.
  *
  * Create via CurrentThread::initializeQuery (for queries) or directly (for various background tasks).
  * Use via CurrentThread::getGroup.
  */
class ThreadGroup;
using ThreadGroupPtr = std::shared_ptr<ThreadGroup>;


class ThreadGroup
{
    /// Stores parent ThreadGroup for e.g. async INSERTs/MVs/EXPLAIN ANALYZE (those creates nested ThreadGroup's):
    /// - createForMaterializedView()
    /// - createForFlushAsyncInsertQueue()
    /// - createForExplainAnalyze()
    /// - createForMergeMutate() of a merge that a query runs
    /// Required for raw pointers to memory_tracker/performance_counters
    ThreadGroupPtr parent;

public:
    using FatalErrorCallback = std::function<void()>;
    ThreadGroup(ContextPtr query_context_, Int32 os_threads_nice_value_, FatalErrorCallback fatal_error_callback_ = {});
    ~ThreadGroup();

    /// The group this one is nested in, if any (see `parent`).
    ThreadGroupPtr getParent() const { return parent; }

    /// The first thread created this thread group
    const UInt64 master_thread_id;

    /// Set up at creation, no race when reading
    const ContextWeakPtr query_context;
    const ContextWeakPtr global_context;

    /// False for a group from `createWithoutQueryContext` and the groups nested in it: attaching them does not set up
    /// query profilers, so detaching keeps the profilers of the thread (e.g. the global profiler of a pool thread).
    const bool with_query_context = true;

    const FatalErrorCallback fatal_error_callback;

    const Int32 os_threads_nice_value;

    ProfileEvents::Counters performance_counters{VariableContext::Process};
    MemoryTracker memory_tracker{VariableContext::Process};

    /// This query's memory-pressure monitor; its parent is repointed to the user monitor at query start.
    MemoryPressureMonitor memory_pressure_monitor{memory_tracker, getGlobalMemoryPressureMonitor()};

    struct SharedData
    {
        InternalProfileEventsQueueWeakPtr profile_queue_ptr;
        std::weak_ptr<InternalProfileTracesQueue> profile_traces_queue;
        UInt64 profile_traces_id = 0;

        InternalTextLogsQueueWeakPtr logs_queue_ptr;
        LogsLevel client_logs_level = LogsLevel::none;

        String query_for_logs;
        UInt64 normalized_query_hash = 0;

        /// The values the query text hides (`IAST::hasSecretParts`), hidden in the messages of the query too.
        std::shared_ptr<const QuerySecrets> query_secrets;

        // Since processors might be added on the fly within expand() function we use atomic_size_t.
        // These two fields are used for EXPLAIN PLAN / PIPELINE.
        std::shared_ptr<std::atomic_size_t> plan_step_index = std::make_shared<std::atomic_size_t>(0);
        std::shared_ptr<std::atomic_size_t> pipeline_processor_index = std::make_shared<std::atomic_size_t>(0);

        QueryIsCanceledPredicate query_is_canceled_predicate = {};
        ThrowIfQueryCanceledPredicate throw_if_query_canceled_predicate = {};
    };

    SharedData getSharedData()
    {
        /// Critical section for making the copy of shared_data
        std::lock_guard lock(mutex);
        return shared_data;
    }

    /// Must be called before any thread attaches to the group: threads copy the predicates on attach.
    void setQueryCancellationPredicates(QueryIsCanceledPredicate is_canceled, ThrowIfQueryCanceledPredicate throw_if_canceled);

    /// Mutation shared data
    void attachInternalTextLogsQueue(const InternalTextLogsQueuePtr & logs_queue, LogsLevel logs_level);
    void attachQueryForLog(const String & query_, UInt64 normalized_hash = 0);
    void attachQuerySecrets(std::shared_ptr<const QuerySecrets> secrets);
    void attachInternalProfileEventsQueue(const InternalProfileEventsQueuePtr & profile_queue);
    void attachInternalProfileTracesQueue(const InternalProfileTracesQueuePtr & queue);

    /// When new query starts, new thread group is created for it, current thread becomes master thread of the query
    static ThreadGroupPtr createForQuery(ContextPtr query_context_, FatalErrorCallback fatal_error_callback_ = {});

    /// NOTE: make sure that you are the only user of this shared_ptr (usually it is managed via ThreadGroupSwitcher)
    /// If the merge or mutation runs for a query, pass the thread group of the query: the query then gets the counters
    /// of the group as they happen. The memory stays in the background memory tracker.
    static ThreadGroupPtr createForMergeMutate(ContextPtr storage_context, ThreadGroupPtr query_thread_group = nullptr);

    static ThreadGroupPtr createForMaterializedView(ContextPtr context);
    static ThreadGroupPtr createForFlushAsyncInsertQueue(ContextPtr context, ThreadGroupPtr parent_thread_group);
    static ThreadGroupPtr createForExplainAnalyze(ThreadGroupPtr parent_thread_group);

    /// For work that a query does with another query context, whose settings the threads of the group read (for example, the
    /// context of a background operation whose result the query calculates again). The memory and the counters are accounted to
    /// the query of `parent_thread_group`.
    static ThreadGroupPtr createWithQueryContext(ContextPtr query_context_, ThreadGroupPtr parent_thread_group);

    /// For work a query only triggers but that outlives it (e.g. loading a dictionary): memory is accounted in the
    /// server total, in every thread of the group, unlike `MemoryTrackerBlockerInThread`.
    static ThreadGroupPtr createWithoutQueryMemoryTracker(ThreadGroupPtr parent);

    /// For background work outside of any query (e.g. a system log flush): the threads of the group share its memory
    /// tracker, but get no query context and so none of the query settings (e.g. the profilers).
    static ThreadGroupPtr createWithoutQueryContext(ContextPtr global_context_);

    /// Nested groups charge memory through the group above them; only a top-level one is attached to a user.
    bool isNested() const { return parent != nullptr; }

    std::vector<UInt64> getInvolvedThreadIds() const;
    size_t getPeakThreadsUsage() const;
    UInt64 getGroupElapsedMs() const;

    void linkThread(UInt64 thread_id);
    void unlinkThread();

private:
    mutable std::mutex mutex;

    /// Set up at creation, no race when reading
    SharedData shared_data TSA_GUARDED_BY(mutex);

    /// Set of all thread ids which has been attached to the group
    std::unordered_set<UInt64> thread_ids TSA_GUARDED_BY(mutex);

    /// Count of simultaneously working threads
    size_t active_thread_count TSA_GUARDED_BY(mutex) = 0;

    /// Peak threads count in the group
    size_t peak_threads_usage TSA_GUARDED_BY(mutex) = 0;

    Stopwatch effective_group_stopwatch TSA_GUARDED_BY(mutex) = Stopwatch(STOPWATCH_DEFAULT_CLOCK, 0, /* is running */ false);
    UInt64 elapsed_group_ms TSA_GUARDED_BY(mutex) = 0;

    static ThreadGroupPtr create(ContextPtr context, Int32 os_threads_nice_value);

    explicit ThreadGroup(ThreadGroupPtr parent_thread_group, bool charge_memory_to_parent = true);
    ThreadGroup(ContextPtr query_context_, ThreadGroupPtr parent_thread_group);
    explicit ThreadGroup(const ContextWeakPtr & global_context_);
};

/** Encapsulates all per-thread info (ProfileEvents, MemoryTracker, query_id, query context, etc.).
  * The object must be created in thread function and destroyed in the same thread before the exit.
  * It is accessed through thread-local pointer.
  *
  * This object should be used only via "CurrentThread", see CurrentThread.h
  */
class ThreadStatus : public boost::noncopyable
{
public:
    static constexpr UInt64 NO_OS_THREAD = 0;

    const UInt64 thread_id = NO_OS_THREAD;

    /// TODO: merge them into common entity
    ProfileEvents::Counters performance_counters{VariableContext::Thread};
    /// Points to performance_counters by default.
    /// Could be changed to point to another object to calculate performance counters for some narrow scope.
    ProfileEvents::Counters * current_performance_counters{&performance_counters};

    MemoryTracker memory_tracker{VariableContext::Thread};
    /// Small amount of untracked memory (per thread atomic-less counter)
    UntrackedMemoryCounter untracked_memory;
    /// MemoryTrackerBlockerInThread state corresponding to untracked_memory.
    VariableContext untracked_memory_blocker_level = VariableContext::Max;
    /// Each thread could new/delete memory in range of (-untracked_memory_limit, untracked_memory_limit) without access to common counters.
    Int64 untracked_memory_limit = 4 * 1024 * 1024;
    /// Bytes flushed by `flushUntrackedMemory` without a limit check (e.g. by `~MemoryTrackerSwitcher`, which cannot throw).
    /// Once it exceeds `untracked_memory_limit`, the next allocation checks the limits. Not reset by `MemoryTrackerSwitcher`,
    /// so allocations split over many short scopes are still checked.
    Int64 untracked_memory_flushed_unchecked = 0;
    /// Per-CPU untracked memory
    PerCPUMemoryThreadState per_cpu_untracked_memory;

    /// Statistics of read and write rows/bytes
    Progress progress_in;
    Progress progress_out;

    /// IO scheduling and throttling
    ResourceLink read_resource_link;
    ResourceLink write_resource_link;
    ThrottlerPtr read_throttler;
    ThrottlerPtr write_throttler;

protected:
    /// Group of threads, to which this thread attached
    ThreadGroupPtr thread_group;

    /// Is set once
    ContextWeakPtr global_context;
    /// Use it only from current thread
    ContextWeakPtr query_context;

    /// Is used to send logs from logs_queue to client in case of fatal errors.
    using FatalErrorCallback = std::function<void()>;
    FatalErrorCallback fatal_error_callback;

    ThreadGroup::SharedData local_data;

    /// Read by profiler signal handlers without touching mutable shared pointers.
    std::atomic<UInt64> profile_traces_id{0};
    static_assert(std::atomic<UInt64>::is_always_lock_free);

    bool performance_counters_finalized = false;

    String query_id;
    /// The query_id can be read by signal handlers. If the signal interrupts the thread while it is updating the query_id, it can lead to a race.
    std::atomic<bool> is_query_id_usable{true};
    /// is_query_id_usable is used in signal handlers, so ensure it is lock-free to avoid undefined behavior in signal handlers.
    static_assert(std::atomic<bool>::is_always_lock_free);

    [[maybe_unused]] bool jemalloc_profiler_enabled = false;

    struct TimePoint
    {
        void setUp();
        [[nodiscard]] UInt64 nanoseconds() const;
        [[nodiscard]] UInt64 microseconds() const;
        [[nodiscard]] UInt64 seconds() const;

        [[nodiscard]] UInt64 elapsedMilliseconds() const;
        [[nodiscard]] UInt64 elapsedMilliseconds(const TimePoint & current) const;

        std::chrono::time_point<std::chrono::system_clock> point;
    };

    TimePoint thread_attach_time{};

    // CPU and Real time query profilers
#if !defined(OS_WINDOWS)
    /// The sampling profilers are POSIX-timer and signal based; see Common/QueryProfiler.h,
    /// which is not built on Windows. A `unique_ptr` to an incomplete type cannot be destroyed,
    /// so the members go with it rather than lingering as unusable nulls.
    std::unique_ptr<QueryProfilerReal> query_profiler_real;
    std::unique_ptr<QueryProfilerCPU> query_profiler_cpu;
#endif

    /// Use ptr not to add extra dependencies in the header
    std::unique_ptr<RUsageCounters> last_rusage;
    std::unique_ptr<TasksStatsCounters> taskstats;
    Stopwatch stopwatch{CLOCK_MONOTONIC_COARSE};
    UInt64 last_performance_counters_update_time = 0;

    /// This is helpful for cut linking dependencies for clickhouse_common_io
    using Deleter = std::function<void()>;
    Deleter deleter;

    LoggerPtr log = nullptr;

private:
    explicit ThreadStatus(UInt64 thread_id_);

public:
    /// Whether this ThreadStatus owns a dedicated OS thread (as opposed to a fiber).
    bool boundToOSThread() const { return thread_id != NO_OS_THREAD; }

    struct NoOSThreadTag {};

    ThreadStatus();
    explicit ThreadStatus(NoOSThreadTag);
    ~ThreadStatus();

#if defined(OS_DARWIN)
    /// The ThreadStatus of another OS thread, or nullptr. The lock keeps it alive; its fields are
    /// only safe to read while that thread is stopped (StackTrace::SuspendedThread), since this is
    /// how `system.stack_trace` reads them without signalling the thread.
    static std::pair<std::unique_lock<std::mutex>, ThreadStatus *> findByThreadId(UInt64 thread_id);
#endif

    ThreadGroupPtr getThreadGroup() const;
    bool hasThreadGroup() const;

    void setQueryId(std::string && new_query_id) noexcept;
    void clearQueryId() noexcept;
    std::string_view getQueryId() const;

    ContextPtr tryGetQueryContext() const;
    /// Whether the query context of the thread and `context` have the same owner. Locks neither.
    [[nodiscard]] bool isQueryContext(const ContextWeakPtr & context) const;
    ContextPtr getGlobalContext() const;

    /// Attaches slave thread to existing thread group
    void attachToGroup(const ThreadGroupPtr & thread_group_, bool check_detached = true);

    /// Detaches thread from the thread group and the query, dumps performance counters if they have not been dumped
    void detachFromGroup();

    /// Returns pointer to the current profile counters to restore them back.
    /// Note: consequent call with new scope will detach previous scope.
    ProfileEvents::Counters * attachProfileCountersScope(ProfileEvents::Counters * performance_counters_scope);

    void attachInternalTextLogsQueue(const InternalTextLogsQueuePtr & logs_queue,
                                     LogsLevel client_logs_level);
    InternalTextLogsQueuePtr getInternalTextLogsQueue() const;
    LogsLevel getClientLogsLevel() const;

    void attachInternalProfileEventsQueue(const InternalProfileEventsQueuePtr & profile_queue);
    InternalProfileEventsQueuePtr getInternalProfileEventsQueue() const;

    void attachInternalProfileTracesQueue(const InternalProfileTracesQueuePtr & queue);
    InternalProfileTracesQueuePtr getInternalProfileTracesQueue() const;
    UInt64 getProfileTracesId() const { return profile_traces_id.load(std::memory_order_relaxed); }

    void attachQueryForLog(const String & query_);
    const String & getQueryForLog() const;

    /// Adds to the values that the messages of the query hide; see `SharedData::query_secrets`.
    void attachQuerySecrets(const Strings & secrets);
    const std::shared_ptr<const QuerySecrets> & getQuerySecrets() const { return local_data.query_secrets; }

    bool isQueryCanceled() const;

    /// Throws the real cancellation cause if the query has been cancelled. No-op if not attached to a query.
    void throwIfQueryCanceled() const;

    /// While alive, `isQueryCanceled` returns false and `throwIfQueryCanceled` does nothing in the current thread or fiber.
    /// For code that must not be interrupted, like the finalization of a committed transaction.
    class QueryCancellationBlocker : private boost::noncopyable
    {
    public:
        QueryCancellationBlocker();
        ~QueryCancellationBlocker();

        /// Whether a blocker is alive in the current thread or fiber. `ThreadPool` carries it into the jobs scheduled under it.
        static bool isActive();

    private:
        bool previous;
    };

    /// Proper cal for fatal_error_callback
    void onFatalError();

    /// Update several ProfileEvents counters
    void updatePerformanceCounters();
    void updatePerformanceCountersIfNeeded();

    /// Update ProfileEvents and dumps info to system.query_thread_log
    void finalizePerformanceCounters();

    /// Set the counters last usage to now
    void resetPerformanceCountersLastUsage();

    void logToQueryViewsLog(const ViewRuntimeData & vinfo);

    void flushUntrackedMemory();
    void publishUntrackedMemory();

    void initGlobalProfiler(UInt64 global_profiler_real_time_period, UInt64 global_profiler_cpu_time_period);

    size_t getNextPlanStepIndex() const;
    size_t getNextPipelineProcessorIndex() const;

    double getEffectiveSampleProbability(UInt64 size) const
    {
        if (sample_probability <= 0)
            return 0;
        if (sample_min_allocation_size && size < sample_min_allocation_size)
            return 0;
        if (sample_max_allocation_size && size > sample_max_allocation_size)
            return 0;
        return sample_probability;
    }

    /// getEffectiveSampleProbability reads only this cache on the per-allocation path, so it must be
    /// re-resolved from the tracker chain whenever the effective parent changes (attach, switcher),
    /// otherwise threads parented to total_memory_tracker miss total_memory_tracker_sample_probability.
    MemoryTracker::SampleConfig getMemorySampleConfig() const { return {sample_probability, sample_min_allocation_size, sample_max_allocation_size}; }
    void setMemorySampleConfig(const MemoryTracker::SampleConfig & c)
    {
        sample_probability = c.probability;
        sample_min_allocation_size = c.min_allocation_size;
        sample_max_allocation_size = c.max_allocation_size;
    }
    void resolveMemorySampleConfig() { setMemorySampleConfig(memory_tracker.getResolvedSampleConfig()); }

private:
    void applyGlobalSettings();
    void applyQuerySettings();

    void initPerformanceCounters();

#if !defined(OS_WINDOWS)
    void initQueryProfiler();

    void finalizeQueryProfiler();
#endif

    void logToQueryThreadLog(QueryThreadLog & thread_log, const String & current_database);

    void attachToGroupImpl(const ThreadGroupPtr & thread_group_);

    /// Cached sample probability resolved from MemoryTracker hierarchy to avoid parent traversal on every allocation
    double sample_probability = 0;
    UInt64 sample_min_allocation_size = 0;
    UInt64 sample_max_allocation_size = 0;
};

/**
 * Creates ThreadStatus for the main thread.
 */
class MainThreadStatus : public ThreadStatus
{
public:
    static MainThreadStatus & getInstance();
    static ThreadStatus * get() { return main_thread; }
    static bool initialized() { return is_initialized.test(std::memory_order_relaxed); }

    static void reset() { is_initialized.clear(std::memory_order_relaxed); }

    ~MainThreadStatus();

private:
    MainThreadStatus();

    static ThreadStatus * main_thread;
    static std::atomic_flag is_initialized;
};

}
