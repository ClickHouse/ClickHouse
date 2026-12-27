#include <Common/ThreadPool.h>

#include <Common/StackTrace.h>
#include <Common/CurrentThread.h>
#include <Common/ProfileEvents.h>
#include <Common/ThreadOutsideGlobalPool.h>
#include <Common/ThreadStatus.h>
#include <Common/setThreadName.h>
#include <Common/Exception.h>
#include <Common/getNumberOfCPUCoresToUse.h>
#include <Common/OpenTelemetryTraceContext.h>
#include <Common/noexcept_scope.h>
#include <Common/logger_useful.h>
#include <Common/saturatedDuration.h>
#include <Common/ServerOwnedMemory.h>
#include <base/scope_guard.h>

#include <map>
#include <type_traits>
#include <unordered_map>
#include <vector>

#include <Poco/Util/Application.h>
#include <Poco/Util/LayeredConfiguration.h>
#include <base/demangle.h>

namespace DB
{
    namespace ErrorCodes
    {
        extern const int CANNOT_SCHEDULE_TASK;
        extern const int LOGICAL_ERROR;
    }
}

namespace CurrentMetrics
{
    extern const Metric GlobalThread;
    extern const Metric GlobalThreadActive;
    extern const Metric GlobalThreadScheduled;
}

namespace ProfileEvents
{
    extern const Event GlobalThreadPoolExpansions;
    extern const Event GlobalThreadPoolShrinks;
    extern const Event GlobalThreadPoolThreadCreationMicroseconds;
    extern const Event GlobalThreadPoolLockWaitMicroseconds;
    extern const Event GlobalThreadPoolJobs;
    extern const Event GlobalThreadPoolJobWaitTimeMicroseconds;

    extern const Event LocalThreadPoolExpansions;
    extern const Event LocalThreadPoolShrinks;
    extern const Event LocalThreadPoolThreadCreationMicroseconds;
    extern const Event LocalThreadPoolLockWaitMicroseconds;
    extern const Event LocalThreadPoolJobs;
    extern const Event LocalThreadPoolBusyMicroseconds;
    extern const Event LocalThreadPoolJobWaitTimeMicroseconds;

}

namespace
{
    /// Set while a worker of the global pool runs a job that holds no slot (see `remaining_thread_job_capacity`).
    /// Such a worker is not long-lived, so `scheduleReturningThreadOrQueueOrThrow` counts on it to free up for
    /// the queued jobs. That does not hold for a job it schedules itself, because the job that runs on this
    /// worker may be waiting for it: for example, a table loader waits for the workers that load its parts.
    /// Cleared temporarily by `CurrentThreadDoesNotWaitForScheduledThreads`.
    thread_local bool current_global_worker_holds_no_slot = false;

    /// The idle workers of local pools that hold a slot of the global pool, see `IdleGlobalSlotHolder`.
    /// The mutex is a leaf: nothing else is locked while it is held, except the internal mutex of the
    /// `std::condition_variable_any` of a worker when it is notified. A worker locks it while it holds the
    /// mutex of its own pool, and the global pool locks it while it holds its own mutex.
    struct IdleGlobalSlotHolders
    {
        std::mutex mutex;
        IdleGlobalSlotHolder * head = nullptr; /// The oldest one.
        IdleGlobalSlotHolder * tail = nullptr;
    };

    /// The counter of the slots of `GlobalThreadPool::instance`, which the idle workers of local pools take their
    /// slots from (see `ThreadFromThreadPool::global_slots_for_idle`). Set when the singleton is created.
    std::atomic<std::atomic<int64_t> *> singleton_thread_job_capacity = nullptr;

    /// Whether `slots` is the counter of the slots of `GlobalThreadPool::instance`. Another pool of the same type,
    /// such as an independent `FreeThreadPool`, has its own counter, and its workers are not workers of the singleton.
    bool isSingletonThreadJobCapacity(const std::atomic<int64_t> & slots)
    {
        return &slots == singleton_thread_job_capacity.load(std::memory_order_relaxed);
    }

    IdleGlobalSlotHolders & getIdleGlobalSlotHolders()
    {
        /// Never destroyed, for the same reason as `getLocalThreadPoolRegistry`. Constructed in static storage
        /// rather than with `new`: it is first used by a worker inside `DENY_ALLOCATIONS_IN_SCOPE`.
        alignas(IdleGlobalSlotHolders) static char storage[sizeof(IdleGlobalSlotHolders)];
        static IdleGlobalSlotHolders & holders = *new (storage) IdleGlobalSlotHolders();
        return holders;
    }

    /// The mutex of `IdleGlobalSlotHolders` is held by an idle worker from the moment it takes a slot until it
    /// starts waiting, across branches, which the thread safety analysis cannot follow.
    void lockIdleGlobalSlotHolders(IdleGlobalSlotHolders & holders) TSA_NO_THREAD_SAFETY_ANALYSIS
    {
        holders.mutex.lock();
    }

    void unlockIdleGlobalSlotHolders(IdleGlobalSlotHolders & holders) TSA_NO_THREAD_SAFETY_ANALYSIS
    {
        holders.mutex.unlock();
    }

    void linkIdleGlobalSlotHolderNoLock(IdleGlobalSlotHolders & holders, IdleGlobalSlotHolder & holder)
    {
        holder.prev = holders.tail;
        holder.next = nullptr;
        if (holders.tail)
            holders.tail->next = &holder;
        else
            holders.head = &holder;
        holders.tail = &holder;
        holder.linked = true;
    }

    void unlinkIdleGlobalSlotHolderNoLock(IdleGlobalSlotHolders & holders, IdleGlobalSlotHolder & holder)
    {
        if (!holder.linked)
            return;
        if (holder.prev)
            holder.prev->next = holder.next;
        else
            holders.head = holder.next;
        if (holder.next)
            holder.next->prev = holder.prev;
        else
            holders.tail = holder.prev;
        holder.prev = nullptr;
        holder.next = nullptr;
        holder.linked = false;
    }

    /// Takes back the slot of the global pool held by an idle worker of a local pool, if there is one. The
    /// worker leaves its pool, which frees its thread of the global pool. The worker never gives the slot
    /// back itself: it is given back to `slots` right here, under the mutex of the list, so that the next
    /// scheduling call sees it at once, even before the evicted worker wakes up.
    bool evictIdleGlobalSlotHolderNoLock(IdleGlobalSlotHolders & holders, std::atomic<int64_t> & slots)
    {
        /// All the holders take their slots from the counter of the singleton (`globalRemainingThreadJobCapacity`).
        /// Another pool of the same type, such as an independent `FreeThreadPool`, has its own counter: evicting a
        /// holder for it would credit the slot to the wrong counter, and the singleton would lose it for good.
        if (&slots != singleton_thread_job_capacity.load(std::memory_order_relaxed))
            return false;
        IdleGlobalSlotHolder * holder = holders.head;
        if (!holder)
            return false;
        unlinkIdleGlobalSlotHolderNoLock(holders, *holder);
        holder->evicted = true;
        slots.fetch_add(1, std::memory_order_relaxed);
        /// Notified under the mutex of the list: the worker checks `evicted` and starts waiting while it holds
        /// that mutex, so the notification cannot be lost, and the worker cannot be destroyed before it is woken.
        holder->cv->notify_one();
        return true;
    }

    bool evictIdleGlobalSlotHolder(std::atomic<int64_t> & slots)
    {
        auto & holders = getIdleGlobalSlotHolders();
        std::lock_guard lock(holders.mutex);
        return evictIdleGlobalSlotHolderNoLock(holders, slots);
    }

    /// Evicts idle workers of local pools (see `evictIdleGlobalSlotHolderNoLock`) until `slots` is at least
    /// `needed` or no idle worker holds a slot anymore, and returns the value of `slots`. The value is read
    /// under the mutex of the list: an idle worker takes its slot, and gives it back when it is woken for a
    /// job of its pool, under that mutex too, so a worker that is no longer in the list has already given
    /// its slot back. Otherwise a value read before that worker was unlinked, but after it gave its slot back,
    /// would make a scheduling call reject a thread for which a slot exists.
    int64_t reclaimIdleGlobalSlots(std::atomic<int64_t> & slots, int64_t needed)
    {
        auto & holders = getIdleGlobalSlotHolders();
        std::lock_guard lock(holders.mutex);
        while (true)
        {
            int64_t value = slots.load(std::memory_order_relaxed);
            if (value >= needed || !evictIdleGlobalSlotHolderNoLock(holders, slots))
                return value;
        }
    }

    /// Locks the mutex of a local pool and then the mutex of `IdleGlobalSlotHolders`, so that an idle worker
    /// can wait for both its pool and the eviction of its slot with one `std::condition_variable_any`.
    struct PoolAndIdleGlobalSlotHoldersLock
    {
        std::unique_lock<std::mutex> & pool_lock;
        std::mutex & holders_mutex;

        void lock() TSA_NO_THREAD_SAFETY_ANALYSIS
        {
            pool_lock.lock();
            holders_mutex.lock();
        }

        void unlock() TSA_NO_THREAD_SAFETY_ANALYSIS
        {
            holders_mutex.unlock();
            pool_lock.unlock();
        }
    };

    /// Diagnostic registry of `ThreadPoolImpl<ThreadFromGlobalPool*>` instances that
    /// currently own at least one worker thread. Used by `GlobalThreadPool::shutdown` to
    /// identify the subsystem responsible for a "Hung check failed, possible deadlock
    /// found" caused by a leaked local pool: a leaker's workers stay parked on the local
    /// pool's `new_job_or_shutdown` condition variable, so they block
    /// `GlobalThreadPool::finalize` when it tries to join the underlying `std::thread`.
    ///
    /// A pool is registered when its worker count transitions from 0 to 1 and
    /// unregistered when it transitions back from 1 to 0. Long-lived shared pools
    /// (`getIOThreadPool`, `getBackupsIOThreadPool`, ...) that are idle at shutdown
    /// therefore do not appear in the snapshot, so the line in `GlobalThreadPool::shutdown`
    /// is not noisy on healthy shutdowns. Only pools whose workers are still alive when
    /// `GlobalThreadPool::shutdown` runs - i.e. the actual leakers - show up.
    struct LocalThreadPoolRegistry
    {
        struct Entry
        {
            /// `std::string_view` pointing into `CurrentMetrics::names`, which is a
            /// program-lifetime static `std::array<std::string_view, END>` of string
            /// literals (see `src/Common/CurrentMetrics.cpp`). Storing the view rather
            /// than copying into a `std::string` removes the only allocation from the
            /// `add`/`remove` paths (apart from `unordered_map` bucket growth, which is
            /// handled by the `try/catch` in `addLocalThreadPoolWorker`).
            std::string_view metric_name;
            size_t live_workers = 0;
        };
        std::mutex mutex;
        std::unordered_map<const void *, Entry> pools;
    };

    LocalThreadPoolRegistry & getLocalThreadPoolRegistry()
    {
        /// Intentionally leak the registry: function-local statics inside this translation
        /// unit (e.g. `getIOThreadPool` in `SharedThreadPools.cpp`) wrap `ThreadPool` instances
        /// whose workers call `removeLocalThreadPoolWorker` from `~ThreadFromThreadPool`.
        /// Those statics are initialized before this registry, so they are destroyed after
        /// it would otherwise be gone. A leaked singleton avoids the use-after-destruction
        /// with no observable cost (one mutex plus an empty map at program exit).
        static LocalThreadPoolRegistry & registry = *new LocalThreadPoolRegistry();
        return registry;
    }

    /// MUST NOT throw: this runs from `ThreadFromThreadPool::ThreadFromThreadPool` AFTER
    /// `thread = Thread(...)` has started a joinable `ThreadFromGlobalPoolImpl`. An exception
    /// escaping here would unwind through `~ThreadFromGlobalPoolImpl`, which calls `abort()`
    /// when the thread is still initialized (`src/Common/ThreadPool.h`), terminating the
    /// process. The only operations that could throw are `std::mutex::lock` (effectively
    /// never under normal conditions) and `unordered_map::operator[]` on bucket growth -
    /// both are caught and swallowed. The cost of a missed registration is a single pool
    /// not appearing in the diagnostic snapshot at `GlobalThreadPool::shutdown`; the pool
    /// itself continues to function normally.
    void addLocalThreadPoolWorker(const void * pool, std::string_view metric_name) noexcept
    {
        try
        {
            auto & r = getLocalThreadPoolRegistry();
            std::lock_guard lock(r.mutex);
            auto & entry = r.pools[pool];
            entry.metric_name = metric_name;
            ++entry.live_workers;
        }
        catch (...) // NOLINT(bugprone-empty-catch) Ok: diagnostic-only; swallow allocation failures, see comment above
        {
        }
    }

    /// MUST NOT throw, for the same reason as `addLocalThreadPoolWorker`: this runs from
    /// `~ThreadFromThreadPool`, which is itself reached via stack unwinding when a
    /// `ThreadPoolImpl` is destroyed. The only operation that could throw is
    /// `std::mutex::lock`; lookup and erase on `unordered_map` are noexcept for pointer
    /// keys.
    void removeLocalThreadPoolWorker(const void * pool) noexcept
    {
        try
        {
            auto & r = getLocalThreadPoolRegistry();
            std::lock_guard lock(r.mutex);
            auto it = r.pools.find(pool);
            if (it == r.pools.end())
                return;
            chassert(it->second.live_workers > 0);
            --it->second.live_workers;
            if (it->second.live_workers == 0)
                r.pools.erase(it);
        }
        catch (...) // NOLINT(bugprone-empty-catch) Ok: diagnostic-only; swallow lock failures, see comment above
        {
        }
    }

    /// Returns "<metric_name>x<live_worker_count>, ..." aggregated across pool
    /// instances with the same metric name, sorted by metric name. The count is the
    /// total number of worker threads currently alive across all pool instances with
    /// that metric. "(none)" if no pool currently owns any workers. Safe to call
    /// concurrently with `addLocalThreadPoolWorker` and `removeLocalThreadPoolWorker`.
    ///
    /// MUST NOT throw: this is called from `GlobalThreadPool::shutdown` BEFORE
    /// `the_instance->finalize()`. An exception escaping the snapshot path (e.g.
    /// `MEMORY_LIMIT_EXCEEDED` during `std::map`/`std::string` allocation or
    /// `fmt::format_to`) would skip `finalize`, leaving background threads un-joined.
    /// Returns "(unavailable)" if any operation throws; callers see a benign fallback
    /// string and `finalize` always runs.
    std::string snapshotLocalThreadPools() noexcept
    {
        try
        {
            auto & r = getLocalThreadPoolRegistry();
            std::lock_guard lock(r.mutex);
            if (r.pools.empty())
                return "(none)";
            /// Keys are `string_view`s into program-lifetime static storage, so no allocation
            /// for the keys themselves.
            std::map<std::string_view, size_t> workers_per_metric;
            for (const auto & [_, entry] : r.pools)
                workers_per_metric[entry.metric_name] += entry.live_workers;
            std::string result;
            for (const auto & [name, cnt] : workers_per_metric)
            {
                if (!result.empty())
                    result += ", ";
                fmt::format_to(std::back_inserter(result), "{}x{}", name, cnt);
            }
            return result;
        }
        catch (...) // NOLINT(bugprone-empty-catch) Ok: diagnostic-only; fall back so `finalize` always runs
        {
            return "(unavailable)";
        }
    }

    struct ScopedDecrement
    {
        std::optional<std::reference_wrapper<std::atomic<int64_t>>> atomic_var;

        // Deleted copy constructor and copy assignment operator
        ScopedDecrement(const ScopedDecrement&) = delete;
        ScopedDecrement& operator=(const ScopedDecrement&) = delete;

        // Move constructor
        ScopedDecrement(ScopedDecrement&& other) noexcept
            : atomic_var(std::move(other.atomic_var))
            , value_after_decrement(other.value_after_decrement)
        {
            other.atomic_var.reset();
        }

        // Move assignment operator
        ScopedDecrement& operator=(ScopedDecrement&& other) noexcept
        {
            if (this != &other)
            {
                atomic_var.swap(other.atomic_var);
                std::swap(value_after_decrement, other.value_after_decrement);
            }
            return *this;
        }

        explicit ScopedDecrement(std::atomic<int64_t>& var)
            : atomic_var(var)
        {
            value_after_decrement = atomic_var->get().fetch_sub(1, std::memory_order_relaxed) - 1;
        }

        /// The value of the counter right after this object took its unit from it. When the counter
        /// tracks a limited resource, a negative value means that this object took a unit that did not
        /// exist, so its owner has to give it back (which the destructor does) and report an error.
        /// Exactly one owner observes each value, so concurrent takers cannot all see the same one.
        [[nodiscard]] int64_t valueAfterDecrement() const { return value_after_decrement; }

        ~ScopedDecrement()
        {
            if (atomic_var)
                atomic_var->get().fetch_add(1, std::memory_order_relaxed);
        }

    private:
        int64_t value_after_decrement = 0;
    };

    /// The slot held by the job that runs on the current worker of the global pool (see
    /// `JobWithPriority::thread_job_slot`), or nullptr. Lets the job of a `ThreadFromGlobalPool` give its slot
    /// back before `join` can return, see `releaseCurrentGlobalThreadJobSlot`.
    thread_local std::optional<ScopedDecrement> * current_global_thread_job_slot = nullptr;

    /// Set while `current_global_thread_job_slot` holds a slot that the current worker took for itself in
    /// `takeSlotForCurrentGlobalWorker`, as opposed to the slot that its job was scheduled with.
    thread_local bool current_global_worker_took_slot_for_itself = false;

    /// Gives back the slot of the job that runs on the current worker of the global pool right away, instead
    /// of when the worker destroys the job after it returns. `startThreadFromGlobalPool` calls it right before
    /// it signals that the thread is finished: a caller that has joined a long-lived thread may schedule a
    /// thread that needs its slot right away, and must not see the slot still taken. That would make, for
    /// example, the mandatory spawn of a worker in `AsyncLoader` fail as if all the threads were held by
    /// long-lived ones. The worker itself is about to return and take the next job from the queue.
    void releaseCurrentGlobalThreadJobSlot()
    {
        if (current_global_thread_job_slot)
            current_global_thread_job_slot->reset();
        current_global_worker_took_slot_for_itself = false;
    }

    /// Gives back the slot that the current worker took for itself in `takeSlotForCurrentGlobalWorker`, if any.
    /// Called when the worker no longer waits for the threads that it has scheduled, see
    /// `CurrentThreadDoesNotWaitForScheduledThreads`.
    void releaseSlotTakenForCurrentGlobalWorker()
    {
        if (!current_global_worker_took_slot_for_itself)
            return;
        if (current_global_thread_job_slot)
            current_global_thread_job_slot->reset();
        current_global_worker_took_slot_for_itself = false;
    }

    /// Whether the current thread is a worker of the global pool whose job holds no slot, and so is counted on
    /// to free up for the queued jobs, but may wait for a thread that it schedules itself. A worker that took a
    /// slot for itself in `scheduleImpl` (see `takeSlotForCurrentGlobalWorker`) is no longer counted on.
    bool currentGlobalWorkerMayWaitForScheduledThread()
    {
        return current_global_worker_holds_no_slot
            && !(current_global_thread_job_slot && current_global_thread_job_slot->has_value());
    }

    /// Makes the current worker of the global pool, whose job holds no slot, take a slot for itself until its
    /// job ends (or, for a worker of a local pool, until the job of the local pool ends, see
    /// `ThreadPoolImpl::ThreadFromThreadPool::worker`). It is called when the worker schedules a thread that may
    /// wait in the queue: the worker may wait for that thread, so it is no longer a worker that frees up for the
    /// queued jobs, and other workers must see that. Otherwise two such workers that schedule their threads at
    /// the same time each count on the other one to run its thread, and both wait forever. Returns false, and
    /// takes nothing, if no slot is left for another worker that is going to run the queued thread.
    bool takeSlotForCurrentGlobalWorker(std::atomic<int64_t> & slots)
    {
        chassert(current_global_thread_job_slot && !current_global_thread_job_slot->has_value());
        current_global_thread_job_slot->emplace(slots);
        if ((*current_global_thread_job_slot)->valueAfterDecrement() < 1)
        {
            current_global_thread_job_slot->reset();
            return false;
        }
        current_global_worker_took_slot_for_itself = true;
        return true;
    }

    /// Like `takeSlotForCurrentGlobalWorker`, but when no slot is left for another worker, takes back the slots
    /// held by idle workers of local pools (see `evictIdleGlobalSlotHolderNoLock`) and tries again. It runs under
    /// the mutex of the list, and an idle worker takes its slot under that mutex too: so a slot taken by an idle
    /// worker after the counter was read in `reclaimIdleGlobalSlots` is either seen here or reclaimed, and it
    /// cannot make the current worker be rejected while a reclaimable slot exists.
    bool reclaimIdleGlobalSlotsAndTakeSlotForCurrentGlobalWorker(std::atomic<int64_t> & slots)
    {
        auto & holders = getIdleGlobalSlotHolders();
        std::lock_guard lock(holders.mutex);
        while (true)
        {
            if (takeSlotForCurrentGlobalWorker(slots))
                return true;
            if (!evictIdleGlobalSlotHolderNoLock(holders, slots))
                return false;
        }
    }
}

class JobWithPriority
{
public:
    using Job = std::function<void()>;

    Job job;
    Priority priority;
    /// The operation name of the job's span, if given.
    DB::ThreadName name;
    CurrentMetrics::Increment metric_increment;
    ScopedDecrement available_threads_decrement;

    /// Set only for jobs scheduled through `scheduleThreadOrThrow` or `scheduleThreadOrQueueOrThrow`.
    /// Holds the worker slot that such a job occupies until it finishes; destroying the job (after it
    /// ran, or when the queue is drained on shutdown) gives the slot back.
    std::optional<ScopedDecrement> thread_job_slot;

    DB::OpenTelemetry::TracingContextOnThread thread_trace_context;

    /// Propagated like the tracing context: a job scheduled under `QueryCancellationBlocker` runs under one.
    bool query_cancellation_blocked = false;

    /// Call stacks of all jobs' schedulings leading to this one
    std::vector<FramePointers> frame_pointers;
    bool enable_job_stack_trace = false;
    Stopwatch job_create_time;

    // Deleted copy constructor and copy assignment operator
    JobWithPriority(const JobWithPriority&) = delete;
    JobWithPriority& operator=(const JobWithPriority&) = delete;

    // Move constructor and move assignment operator
    JobWithPriority(JobWithPriority&&) noexcept = default;
    JobWithPriority& operator=(JobWithPriority&&) noexcept = default;

    JobWithPriority(
        Job job_, Priority priority_, DB::ThreadName name_, CurrentMetrics::Metric metric,
        const DB::OpenTelemetry::TracingContextOnThread & thread_trace_context_, bool query_cancellation_blocked_,
        bool capture_frame_pointers, ScopedDecrement available_threads_decrement_,
        std::optional<ScopedDecrement> thread_job_slot_)
        : job(std::move(job_)), priority(priority_), name(name_), metric_increment(metric),
        available_threads_decrement(std::move(available_threads_decrement_)),
        thread_job_slot(std::move(thread_job_slot_)),
        thread_trace_context(thread_trace_context_), query_cancellation_blocked(query_cancellation_blocked_),
        enable_job_stack_trace(capture_frame_pointers)
    {
        if (!capture_frame_pointers)
            return;
        /// Save all previous jobs call stacks and append with current
        frame_pointers = DB::Exception::getThreadFramePointers();
        frame_pointers.push_back(StackTrace().getFramePointers());
    }

    bool operator<(const JobWithPriority & rhs) const
    {
        return priority > rhs.priority; // Reversed for `priority_queue` max-heap to yield minimum value (i.e. highest priority) first
    }

    UInt64 elapsedMicroseconds() const
    {
        return job_create_time.elapsedMicroseconds();
    }
};


namespace
{

/// What the callable captured may be the query's, the rest was allocated as the server's.
void releaseJob(std::optional<JobWithPriority> & job_data)
{
    job_data->job = {};
    ServerOwnedMemoryScope server_owned;
    job_data.reset();
}

/// The same for a job handed to its worker directly, whose storage is allocated as the server's too.
void releaseInitialJob(std::unique_ptr<JobWithPriority> & job_data)
{
    if (!job_data)
        return;
    job_data->job = {};
    ServerOwnedMemoryScope server_owned;
    job_data.reset();
}

}

template <typename Thread>
ThreadPoolImpl<Thread>::ThreadPoolImpl(Metric metric_threads_, Metric metric_active_threads_, Metric metric_scheduled_jobs_)
    : ThreadPoolImpl(metric_threads_, metric_active_threads_, metric_scheduled_jobs_, getNumberOfCPUCoresToUse())
{
}


template <typename Thread>
ThreadPoolImpl<Thread>::ThreadPoolImpl(
    Metric metric_threads_,
    Metric metric_active_threads_,
    Metric metric_scheduled_jobs_,
    size_t max_threads_)
    : ThreadPoolImpl(metric_threads_, metric_active_threads_, metric_scheduled_jobs_, max_threads_, max_threads_, max_threads_)
{
}

template <typename Thread>
ThreadPoolImpl<Thread>::ThreadPoolImpl(
    Metric metric_threads_,
    Metric metric_active_threads_,
    Metric metric_scheduled_jobs_,
    size_t max_threads_,
    size_t max_free_threads_,
    size_t queue_size_,
    bool shutdown_on_exception_)
    : metric_threads(metric_threads_)
    , metric_active_threads(metric_active_threads_)
    , metric_scheduled_jobs(metric_scheduled_jobs_)
    , max_threads(max_threads_)
    , max_free_threads(std::min(max_free_threads_, max_threads))
    , queue_size(queue_size_ ? std::max(queue_size_, max_threads) : 0 /* zero means the queue is unlimited */)
    , shutdown_on_exception(shutdown_on_exception_)
{
    max_threads = std::min(max_threads, static_cast<size_t>(MAX_THEORETICAL_THREAD_COUNT));
    max_free_threads = std::min(max_free_threads, static_cast<size_t>(MAX_THEORETICAL_THREAD_COUNT));
    remaining_pool_capacity.store(max_threads, std::memory_order_relaxed);
    remaining_thread_job_capacity.store(max_threads, std::memory_order_relaxed);
    available_threads.store(0, std::memory_order_relaxed);
    workers_return.store(max_free_threads == 0, std::memory_order_relaxed);
}

template <typename Thread>
void ThreadPoolImpl<Thread>::setMaxThreads(size_t value)
{
    value = std::min(value, static_cast<size_t>(MAX_THEORETICAL_THREAD_COUNT));
    std::lock_guard lock(mutex);
    Int64 max_threads_delta = static_cast<Int64>(value) - static_cast<Int64>(max_threads);
    remaining_pool_capacity.fetch_add(max_threads_delta, std::memory_order_relaxed);
    remaining_thread_job_capacity.fetch_add(max_threads_delta, std::memory_order_relaxed);

    bool need_start_threads = (value > max_threads);
    bool need_finish_free_threads = (value < max_free_threads);

    max_threads = value;
    max_free_threads = std::min(max_free_threads, max_threads);
    workers_return.store(max_free_threads == 0, std::memory_order_relaxed);

    /// We have to also adjust queue size, because it limits the number of scheduled and already running jobs in total.
    queue_size = queue_size ? std::max(queue_size, max_threads) : 0;
    jobs.reserve(std::min(queue_size, MAX_JOBS_TO_RESERVE));
    slot_freed.notify_all();

    if (need_start_threads)
    {
        /// Start new threads while there are more scheduled jobs in the queue and the limit `max_threads` is not reached.
        startNewThreadsNoLock();
    }
    else if (need_finish_free_threads)
    {
        /// Wake exactly the excess idle threads so they can observe the new limit
        /// and exit. We do not call `wakeUpAllIdleThreadsNoLock` here because that
        /// would wipe the LIFO stack on every limit adjustment, defeating the
        /// purpose of LIFO scheduling.
        wakeUpExcessIdleThreadsNoLock();
    }
}

template <typename Thread>
size_t ThreadPoolImpl<Thread>::getMaxThreads() const
{
    std::lock_guard lock(mutex);
    return max_threads;
}

template <typename Thread>
size_t ThreadPoolImpl<Thread>::getMaxFreeThreads() const
{
    std::lock_guard lock(mutex);
    return max_free_threads;
}

template <typename Thread>
size_t ThreadPoolImpl<Thread>::getQueueSize() const
{
    std::lock_guard lock(mutex);
    return queue_size;
}

template <typename Thread>
void ThreadPoolImpl<Thread>::setMaxFreeThreads(size_t value)
{
    value = std::min(value, static_cast<size_t>(MAX_THEORETICAL_THREAD_COUNT));
    std::lock_guard lock(mutex);
    bool need_finish_free_threads = (value < max_free_threads);

    max_free_threads = std::min(value, max_threads);
    workers_return.store(max_free_threads == 0, std::memory_order_relaxed);

    if (need_finish_free_threads)
    {
        /// Wake exactly the excess idle threads so they can observe the new limit
        /// and exit. We do not call `wakeUpAllIdleThreadsNoLock` here because that
        /// would wipe the LIFO stack on every limit adjustment, defeating the
        /// purpose of LIFO scheduling.
        wakeUpExcessIdleThreadsNoLock();
    }
}

template <typename Thread>
std::atomic<int64_t> & ThreadPoolImpl<Thread>::globalRemainingThreadJobCapacity()
{
    return static_cast<FreeThreadPool &>(GlobalThreadPool::instance()).remaining_thread_job_capacity;
}

template <typename Thread>
std::atomic<size_t> & ThreadPoolImpl<Thread>::globalQueuedJobs()
{
    return static_cast<FreeThreadPool &>(GlobalThreadPool::instance()).queued_jobs_count;
}

template <typename Thread>
void ThreadPoolImpl<Thread>::setJobsAreLongLived()
{
    jobs_are_long_lived.store(true, std::memory_order_relaxed);
}

template <typename Thread>
void ThreadPoolImpl<Thread>::setQueueSize(size_t value)
{
    std::lock_guard lock(mutex);
    queue_size = value ? std::max(value, max_threads) : 0;
    /// Reserve memory to get rid of allocations
    jobs.reserve(std::min(queue_size, MAX_JOBS_TO_RESERVE));
    /// A larger queue can admit the schedulers waiting for a slot.
    slot_freed.notify_all();
}

template <typename Thread>
template <typename ReturnType>
ReturnType ThreadPoolImpl<Thread>::scheduleImpl(
    DB::ThreadName name,
    Job job,
    Priority priority,
    std::optional<Int64> wait_microseconds,
    bool propagate_opentelemetry_tracing_context,
    bool job_occupies_thread,
    bool thread_job_may_queue,
    bool thread_job_takes_slot)
{
    /// Builds the failure reason only for the throwing variant: reporting a `trySchedule` (`noexcept`) failure must not allocate.
    auto on_error = [&]([[maybe_unused]] auto && make_reason)
    {
        if constexpr (std::is_same_v<ReturnType, void>)
        {
            if (first_exception)
            {
                std::exception_ptr exception;
                std::swap(exception, first_exception);
                std::rethrow_exception(exception);
            }
            throw DB::Exception(DB::ErrorCodes::CANNOT_SCHEDULE_TASK,
                "Cannot schedule a task: {} (threads={}, jobs={})", make_reason(),
                threads.size(), scheduled_jobs);
        }
        else
            return false;
    };

    // Decrement available_threads, scoped to the job lifecycle.
    // This ensures that available_threads decreases when a new job starts
    // and automatically increments when the job completes or goes out of scope.
    ScopedDecrement available_threads_decrement(available_threads);

    /// A job that occupies its worker for the worker's whole lifetime must be given one of the
    /// `max_threads` slots right away. Queueing it is not an option: the workers are held by other
    /// such jobs, which never return, so a queued job would never start even though its creator
    /// already treats its thread as running. The slot is taken under `mutex`, right before the job is
    /// handed to its worker or queued, see `thread_job_slot` below.
    ///
    /// A job scheduled through `scheduleReturningThreadOrQueueOrThrow` or `scheduleReturningThreadOrThrow`
    /// does not take a slot, see below.
    auto on_no_slot_left = [&]
    {
        if constexpr (std::is_same_v<Thread, GlobalThreadType>)
            return on_error([&] { return fmt::format(
                "all {} threads of the global thread pool are already occupied by long-lived threads, "
                "consider increasing the `max_thread_pool_size` setting", max_threads); });
        else
            return on_error([&] { return fmt::format("all {} threads of the pool are already occupied by long-lived threads", max_threads); });
    };

    std::unique_ptr<ThreadFromThreadPool> new_thread;
    std::shared_ptr<typename ThreadFromThreadPool::IdleConditionVariable> idle_thread_cv;
    // Load the current capacity
    int64_t capacity = remaining_pool_capacity.load(std::memory_order_relaxed);
    int64_t currently_available_threads = available_threads.load(std::memory_order_relaxed);

    while (currently_available_threads <= 0 && capacity > 0)
    {
        if (remaining_pool_capacity.compare_exchange_weak(capacity, capacity - 1, std::memory_order_relaxed))
        {
            try
            {
                new_thread = std::make_unique<ThreadFromThreadPool>(*this);
                break; // Exit the loop once a thread is successfully created.
            }
            catch (...)
            {
                // Failed to create the thread, restore capacity
                remaining_pool_capacity.fetch_add(1, std::memory_order_relaxed);
                std::lock_guard lock(mutex); // needed to change first_exception.
                return on_error([] { return fmt::format("failed to start the thread: {}", DB::getCurrentExceptionMessage(true)); });
            }
        }
        // capacity gets reloaded by (unsuccessful) compare_exchange_weak
        currently_available_threads = available_threads.load(std::memory_order_relaxed);
    }

    {
        Stopwatch watch;
        std::unique_lock lock(mutex);
        ProfileEvents::increment(
            std::is_same_v<Thread, GlobalThreadType> ? ProfileEvents::GlobalThreadPoolLockWaitMicroseconds : ProfileEvents::LocalThreadPoolLockWaitMicroseconds,
            watch.elapsedMicroseconds());

        if (CannotAllocateThreadFaultInjector::injectFault())
            return on_error([] { return "fault injected"; });

        auto pred = [this] { return !queue_size || scheduled_jobs < queue_size || finished; };

        ++waiting_schedulers;
        /// A freed slot wakes only one scheduler, so pass the wakeup on while slots remain free.
        /// A scheduler that fails without taking the slot also releases a thread that stayed for it.
        SCOPE_EXIT(
            --waiting_schedulers;
            if (queue_size && scheduled_jobs < queue_size)
                slot_freed.notify_one();
            wakeUpExcessIdleThreadsNoLock();
        );

        /// Wait for available threads or timeout
        if (wait_microseconds)  /// Check for optional. Condition is true if the optional is set. Even if the value is zero.
        {
            /// The timeout is user-controlled: it comes from settings such as `lock_acquire_timeout`, whose
            /// Int64 microsecond value can be negative or huge. `wait_for` turns the duration into
            /// nanoseconds (x 1'000) on top of `steady_clock::now()`, which overflows Int64 for such a
            /// count. Clamping keeps the wait well-defined: a negative timeout has already expired, so it
            /// gives up at once, and a count above the cap keeps meaning "wait until a thread frees up".
            if (!slot_freed.wait_for(lock, DB::saturatedMicroseconds(*wait_microseconds), pred))
                return on_error([&] { return fmt::format("no free thread (timeout={})", *wait_microseconds); });
        }
        else
            slot_freed.wait(lock, pred);

        if (finished)
            return on_error([] { return "finished"; });

        /// A job scheduled through `scheduleReturningThreadOrQueueOrThrow` returns and may wait in the
        /// queue, so it only needs a worker to free up eventually. That is impossible only when all the
        /// slots are held by long-lived jobs, so this is the only case when it is rejected. If it took a
        /// slot, a few such jobs that are merely queued behind ordinary finite jobs would exhaust the
        /// slots and make the next one fail while the pool is only transiently busy.
        ///
        /// The check is made under `mutex`, which is held until the job is put into the queue, so a
        /// long-lived job cannot overtake it once it is accepted. Every job that holds a slot and waits
        /// in the queue, i.e. was scheduled through `scheduleThreadOrQueueOrThrow`, either took its slot
        /// before this check (then it is counted here), or takes it after and is queued behind this job
        /// (the queue is stable, and all these jobs have the same priority). Neither a job scheduled through
        /// `scheduleThreadOrThrow` can take a worker before it: that one is handed only an idle or a new
        /// worker, and a worker that finishes a job takes the next one from the queue instead of going
        /// idle. So when this check passes, the workers that are left after all the long-lived jobs
        /// ahead in the queue have started run only finite jobs, and one of them is going to take this job.
        ///
        /// When the scheduling thread is itself a worker of this pool that holds no slot, that worker does
        /// not count: its job may wait for the job scheduled now, and if it is the only worker left for the
        /// queued jobs, nobody would ever run it. That is how the startup could still hang with a slightly
        /// too small `max_thread_pool_size`: the loader of a table took the last worker not held by a
        /// long-lived thread and waited for the workers that load the parts of the table, queued behind it.
        ///
        /// The same holds for a job that takes a slot and may wait in the queue (`scheduleThreadOrQueueOrThrow`),
        /// such as a worker of a local pool with long-lived jobs, when it is scheduled by a worker that holds no
        /// slot: if it took the last slot, it would be queued behind the job of the scheduling worker, which may
        /// wait for it. For example, the constructor of `CacheDictionaryUpdateQueue` runs in the thread that loads
        /// the dictionary, and it joins the workers that it has already scheduled when it fails to schedule the
        /// next one. Its slot is taken below, under the same lock.
        ///
        /// Only the singleton counts the current worker: the thread-local state describes a worker of the singleton,
        /// and a job scheduled into an independent `FreeThreadPool` is run by a worker of that pool, not of the singleton.
        bool current_worker_may_wait_for_job = false;
        if constexpr (std::is_same_v<Thread, GlobalThreadType>)
            current_worker_may_wait_for_job = thread_job_may_queue && isSingletonThreadJobCapacity(remaining_thread_job_capacity)
                && currentGlobalWorkerMayWaitForScheduledThread();

        if (job_occupies_thread && (!thread_job_takes_slot || current_worker_may_wait_for_job))
        {
            int64_t remaining_capacity = 0;

            /// The slots may be held by idle workers of local pools (see `IdleGlobalSlotHolder`), which keep their
            /// threads of the global pool. Take their slots back, so that they leave their pools and free their
            /// threads for this job. The slots are given back to the counter right away, so a concurrent call
            /// sees them even before the evicted workers wake up. The workers are woken under `mutex`, and a
            /// worker of the global pool takes the next job under `mutex` too, so this job is already queued
            /// when a freed thread looks for one. The decision is made on the value of the counter read under
            /// the mutex of the list (see `reclaimIdleGlobalSlots`), so it is consistent with the slots given back
            /// by idle workers that are woken for a job of their pool.
            ///
            /// An idle worker may take a slot after the counter is read here. Then it sees this job in the queue
            /// (or is evicted when the job is queued), see `queued_jobs_count`.
            if constexpr (std::is_same_v<Thread, GlobalThreadType>)
            {
                const int64_t needed_capacity = current_worker_may_wait_for_job ? 2 : 1;
                remaining_capacity = reclaimIdleGlobalSlots(remaining_thread_job_capacity, needed_capacity);
            }
            else
                remaining_capacity = remaining_thread_job_capacity.load(std::memory_order_relaxed);

            if (remaining_capacity <= 0)
                return on_no_slot_left();

            if constexpr (std::is_same_v<Thread, GlobalThreadType>)
            {
                if (current_worker_may_wait_for_job)
                {
                    auto on_only_current_worker_left = [&]
                    {
                        return on_error([&] { return fmt::format(
                            "all {} threads of the global thread pool except the current one are already occupied by long-lived threads, "
                            "consider increasing the `max_thread_pool_size` setting", max_threads); });
                    };

                    if (remaining_capacity == 1)
                        return on_only_current_worker_left();

                    /// The current worker may wait for the job scheduled now, so from now on it is not counted on
                    /// to free up, neither by this call nor by the others: it takes a slot for itself. Otherwise,
                    /// when the workers that are not held by long-lived threads are all such workers, each of
                    /// them would count on the others and queue its job, and nobody would ever run these jobs.
                    /// That is how the startup could still hang: a number of loaders of `Distributed` tables waited
                    /// for the jobs that initialize their directory queues, each of them queued behind the others.
                    /// The counter is checked again when the slot is taken, because concurrent calls may have
                    /// taken the slots since it was read. An idle worker of a local pool may have taken a slot
                    /// since then too: its slot is reclaimed, as it does not belong to a long-lived thread.
                    if (!reclaimIdleGlobalSlotsAndTakeSlotForCurrentGlobalWorker(remaining_thread_job_capacity))
                        return on_only_current_worker_left();
                }
            }
        }

        /// We must not allocate memory or perform operations that could throw exceptions after adding a job to the queue,
        /// because if an exception occurs, it may leave the job in the queue without notifying any threads.
        typename ThreadFromThreadPool::ThreadList::iterator thread_slot;

        /// The decision to start a new thread is made outside the locked section.
        /// However, thread load and demand can change dynamically, and decisions based on
        /// atomic variables outside the critical section might become outdated by the time we acquire the lock.
        /// This can lead to two possible scenarios:
        ///
        ///  1) Relatively common: A new thread was started outside the lock, but by the time we acquire the lock,
        ///     demand for threads has decreased (e.g., other threads have finished their jobs and are now idle).
        ///     In this case, even though there are now enough threads, we still attempt to add the new thread
        ///     to the pool, provided it does not exceed the `max_threads` or `max_free_threads` limits. Keeping
        ///     an extra thread in the pool may help accommodate a sudden increase in demand without the need
        ///     to wait for thread creation.
        ///
        ///  2) Very unlikely (but possible): Outside the lock, it appeared there were enough threads
        ///     to handle the workload. However, after acquiring the lock, it turns out the new thread
        ///     is needed (possibly because one of the existing threads was removed or became unavailable).
        ///     In this case, we create the thread inside the critical section, even though this may introduce
        ///     a small delay.

        /// Check if we can add the thread created outside the critical section to the pool.
        bool adding_new_thread = new_thread && threads.size() < std::min(max_threads, 1 /* current job */ + scheduled_jobs + max_free_threads);

        // If we didn't create a new thread initially but realize we actually need one (unlikely scenario).
        if (unlikely(!adding_new_thread && threads.size() < std::min(max_threads, scheduled_jobs + 1)))
        {
            try
            {
                remaining_pool_capacity.fetch_sub(1, std::memory_order_relaxed);
                new_thread = std::make_unique<ThreadFromThreadPool>(*this);
            }
            catch (...)
            {
                // If thread creation fails, restore the pool capacity and return an error.
                remaining_pool_capacity.fetch_add(1, std::memory_order_relaxed);
                return on_error([] { return fmt::format("failed to start the thread: {}", DB::getCurrentExceptionMessage(true)); });
            }
            adding_new_thread = true;
        }

        /// The `remaining_thread_job_capacity` check above only rejects the case when all the worker
        /// slots are held by other long-lived jobs. The workers can also be all busy with ordinary
        /// jobs, and one of them may be waiting for the thread we are about to create. Queueing the
        /// job would break the contract of `scheduleThreadOrThrow` in the same way: the caller gets a
        /// thread whose function has not started. So if we neither started a fresh worker nor have an
        /// idle one to hand the job to right away, refuse to schedule it.
        ///
        /// The idle worker is taken from the idle stack here, under `mutex`, and the job is installed
        /// into that particular worker (see `initial_job`) instead of the shared queue: a job in the
        /// queue competes with the jobs scheduled concurrently by other threads, and a higher-priority
        /// ordinary job could take the woken worker while the long-lived job stays queued.
        ///
        /// A job scheduled through `scheduleThreadOrQueueOrThrow` or `scheduleReturningThreadOrQueueOrThrow`
        /// skips all of this and is queued as an ordinary one.
        const bool thread_job_needs_worker = job_occupies_thread && !thread_job_may_queue;
        ThreadFromThreadPool * idle_thread_for_job = nullptr;
        if (thread_job_needs_worker && !adding_new_thread)
        {
            while (true)
            {
                idle_thread_for_job = popNewestIdleThreadNoLock();
                if (idle_thread_for_job)
                    break;

                /// The counters may say that there are free workers while none of them is in the idle stack:
                /// a worker that was just woken by another `schedule` (and may find no job for itself), or a
                /// worker that has just finished its job, is not linked into the stack until it reacquires
                /// `mutex`. Nothing guarantees that such a worker will ever take our job, so start a fresh
                /// worker for it instead, as long as the pool is below `max_threads`. A worker that was started
                /// outside the critical section but not accepted above (because of `max_free_threads`) is used
                /// for that if there is one.
                if (!new_thread && threads.size() < max_threads)
                {
                    int64_t current_capacity = remaining_pool_capacity.load(std::memory_order_relaxed);
                    while (current_capacity > 0
                        && !remaining_pool_capacity.compare_exchange_weak(current_capacity, current_capacity - 1, std::memory_order_relaxed))
                    {
                    }

                    if (current_capacity > 0)
                    {
                        try
                        {
                            new_thread = std::make_unique<ThreadFromThreadPool>(*this);
                        }
                        catch (...)
                        {
                            remaining_pool_capacity.fetch_add(1, std::memory_order_relaxed);
                            return on_error([&] { return fmt::format("failed to start the thread: {}", DB::getCurrentExceptionMessage(true)); });
                        }
                    }
                }

                if (new_thread && threads.size() < max_threads)
                {
                    adding_new_thread = true;
                    break;
                }

                /// The pool is at `max_threads` and the idle stack is empty. Some of the workers may be
                /// neither running a job nor waiting in the idle stack: a worker that was woken from the
                /// stack (by another `schedule`, or by `setMaxFreeThreads` to exit as an excess one) has
                /// not reacquired `mutex` yet. Each of them is about to link itself back into the idle
                /// stack, take a queued job, or leave the pool, so wait for that instead of reporting the
                /// pool as full: none of them is busy. Only the workers that run a job (or have one handed
                /// to them) are busy, and those are the jobs that are scheduled but no longer queued.
                const size_t workers_with_job = scheduled_jobs - jobs.size();
                if (finished || threads.size() <= workers_with_job)
                    break;

                /// Do not keep a thread that cannot be added spinning in `Preparing` while we wait.
                new_thread.reset();
                ++schedulers_waiting_for_worker;
                worker_settled.wait(lock);
                --schedulers_waiting_for_worker;
            }

            if (finished)
                return on_error([] { return "finished"; });

            if (!idle_thread_for_job && !adding_new_thread)
            {
                new_thread.reset();
                if constexpr (std::is_same_v<Thread, GlobalThreadType>)
                    return on_error([&] { return fmt::format(
                        "all {} threads of the global thread pool are busy and no new thread can be started, "
                        "consider increasing the `max_thread_pool_size` setting", max_threads); });
                else
                    return on_error([&] { return fmt::format("all {} threads of the pool are busy and no new thread can be started", max_threads); });
            }
        }

        /// Take the slot of a long-lived job. It is taken here, under `mutex`, after the worker is found and
        /// with no unlock until the job is handed to its worker or queued, so the slot is never held by a job
        /// that may still be rejected. If it was taken before (it used to be taken optimistically before
        /// `mutex` was locked), a concurrent call that takes no slot could see the counter at zero, reject its
        /// worker as if all the threads were held by long-lived ones, and then this job could be rejected too
        /// because all the workers are busy with finite jobs. A rejection there is fatal for the mandatory spawn
        /// of a worker in `AsyncLoader`, which only has to wait for a finite job.
        std::optional<ScopedDecrement> thread_job_slot;
        if (job_occupies_thread && thread_job_takes_slot)
        {
            thread_job_slot.emplace(remaining_thread_job_capacity);
            int64_t value_after_decrement = thread_job_slot->valueAfterDecrement();
            if (value_after_decrement < 0)
            {
                /// The slots left may be held by idle workers of local pools (see `IdleGlobalSlotHolder`). Take one
                /// back: its worker leaves its pool and frees its thread, and its slot backs the unit we took from
                /// the counter above, which is released by `thread_job_slot`. The counter is checked again under the
                /// mutex of the list: a slot may have been given back in the meantime, then nobody has to be evicted.
                if constexpr (std::is_same_v<Thread, GlobalThreadType>)
                    value_after_decrement = reclaimIdleGlobalSlots(remaining_thread_job_capacity, /* needed= */ 0);

                if (value_after_decrement < 0)
                {
                    new_thread.reset();
                    /// The idle worker taken for the long-lived job has not been woken yet; give it back.
                    if (idle_thread_for_job)
                        pushIdleThreadNoLock(idle_thread_for_job);
                    return on_no_slot_left();
                }
            }
        }

        if (adding_new_thread)
        {
            try
            {
                threads.emplace_front(std::move(new_thread));
                thread_slot = threads.begin();
            }
            catch (const std::exception &)
            {
                return on_error([] { return "cannot emplace the thread in the pool"; });
            }
        }
        else // we have a thread but there is no space for that in the pool.
        {
            new_thread.reset();
        }

        try
        {
            /// A worker frees what the job holds besides the callable after detaching, so it is the server's. The callable
            /// is moved in after, so that it stays the caller's when this throws; if the queue does, it is released like
            /// on the worker.
            std::optional<JobWithPriority> job_with_priority;
            SCOPE_EXIT({ if (job_with_priority) releaseJob(job_with_priority); });
            {
                ServerOwnedMemoryScope server_owned;
                job_with_priority.emplace(Job{},
                    priority,
                    name,
                    metric_scheduled_jobs,
                    /// Tracing context on this thread is used as parent context for the sub-thread that runs the job
                    propagate_opentelemetry_tracing_context ? DB::OpenTelemetry::CurrentContext() : DB::OpenTelemetry::TracingContextOnThread(),
                    /// Not for pool worker threads (created without propagation), which outlive the scheduling scope
                    propagate_opentelemetry_tracing_context && DB::ThreadStatus::QueryCancellationBlocker::isActive(),
                    /// capture_frame_pointers
                    DB::Exception::enable_job_stack_trace,
                    std::move(available_threads_decrement),
                    std::move(thread_job_slot));
            }
            job_with_priority->job = std::move(job);

            if (thread_job_needs_worker)
            {
                /// Freed by the worker under `ServerOwnedMemoryScope` too, see `releaseInitialJob`.
                std::unique_ptr<JobWithPriority> initial_job;
                {
                    ServerOwnedMemoryScope server_owned;
                    initial_job = std::make_unique<JobWithPriority>(std::move(*job_with_priority));
                }
                releaseJob(job_with_priority);

                ++scheduled_jobs;
                if (adding_new_thread)
                {
                    (*thread_slot)->start(thread_slot, std::move(initial_job));
                }
                else
                {
                    /// The worker was popped from the idle stack above and nobody else can hand it a
                    /// job now; it picks `initial_job` up as soon as it wakes.
                    idle_thread_for_job->initial_job = std::move(initial_job);
                    wakeIdleThreadNoLock(idle_thread_for_job);
                }
            }
            else
            {
                jobs.emplace(std::move(*job_with_priority));
                ++scheduled_jobs;
                queued_jobs_count.fetch_add(1, std::memory_order_seq_cst);

                if (adding_new_thread)
                {
                    (*thread_slot)->start(thread_slot);
                }
                else if constexpr (std::is_same_v<Thread, GlobalThreadType>)
                {
                    /// The job waits for a busy thread to free up. An idle worker of a local pool keeps its thread
                    /// of the global pool for an unlimited time, and the job may be needed by the thread that
                    /// scheduled it (a nested wait), so take a thread back from such a worker if there is one.
                    /// A worker that is about to start waiting in the idle stack sees `queued_jobs_count` instead:
                    /// both happen under the mutex of `IdleGlobalSlotHolders`, so one of them sees the other.
                    evictIdleGlobalSlotHolder(remaining_thread_job_capacity);
                }
            }

        }
        catch (const std::exception &)
        {
            if (adding_new_thread)
                threads.pop_front();

            /// The idle worker taken for the long-lived job has not been woken yet; give it back.
            if (idle_thread_for_job)
                pushIdleThreadNoLock(idle_thread_for_job);

            return on_error([] { return "cannot start the job or thread"; });
        }

        /// The long-lived job has already been handed to its worker directly.
        if (thread_job_needs_worker)
        {
            ProfileEvents::increment(std::is_same_v<Thread, GlobalThreadType> ? ProfileEvents::GlobalThreadPoolJobs : ProfileEvents::LocalThreadPoolJobs);
            return static_cast<ReturnType>(true);
        }

        /// Select the most recently idle thread (LIFO order) and wake only that one
        /// via its per-thread CV. Concentrating work on fewer threads improves cache
        /// locality and lets excess threads exit naturally, freeing their allocator
        /// caches. Notifying a single thread (instead of `notify_all` on a shared CV)
        /// avoids a thundering herd where every idle thread wakes, contends for the
        /// mutex, and goes back to sleep on every job schedule.
        ///
        /// Notify after releasing `mutex`, otherwise the woken thread blocks on it right away.
        /// Once `idle_wakeup_flag` is set, a spurious wakeup is enough for the thread to run
        /// and remove itself from the pool, so only its CV, not the thread, is used after unlock.
        if (ThreadFromThreadPool * thread_to_wake = popNewestIdleThreadNoLock())
        {
            thread_to_wake->idle_wakeup_flag = true;
            idle_thread_cv = thread_to_wake->cv;
        }
    }

    if (idle_thread_cv)
        idle_thread_cv->notify_one();

    ProfileEvents::increment(std::is_same_v<Thread, GlobalThreadType> ? ProfileEvents::GlobalThreadPoolJobs : ProfileEvents::LocalThreadPoolJobs);

    return static_cast<ReturnType>(true);
}

template <typename Thread>
void ThreadPoolImpl<Thread>::startNewThreadsNoLock()
{
    if (finished)
        return;

    /// Start new threads while there are more scheduled jobs in the queue and the limit `max_threads` is not reached.
    while (threads.size() < std::min(scheduled_jobs, max_threads))
    {
        std::unique_ptr<ThreadFromThreadPool> new_thread;

        int64_t capacity = remaining_pool_capacity.load(std::memory_order_relaxed);

        while (capacity > 0)
        {
            if (remaining_pool_capacity.compare_exchange_weak(capacity, capacity - 1, std::memory_order_relaxed))
            {
                try
                {
                    // Successfully decremented, attempt to create a new thread
                    new_thread = std::make_unique<ThreadFromThreadPool>(*this);
                }
                catch (const std::exception &)
                {
                    remaining_pool_capacity.fetch_add(1, std::memory_order_relaxed);
                }
                break;  // Exit loop whether thread creation succeeded or not
            }
        }

        if (!new_thread)
            break; /// failed to start more threads

        typename ThreadFromThreadPool::ThreadList::iterator thread_slot;

        try
        {
            threads.emplace_front(std::move(new_thread));
            thread_slot = threads.begin();
        }
        catch (const std::exception &)
        {
            break;
        }

        try
        {
            (*thread_slot)->start(thread_slot);
        }
        catch (const std::exception &)
        {
            threads.pop_front();
            break;
        }
    }
}

template <typename Thread>
void ThreadPoolImpl<Thread>::scheduleOrThrowOnError(Job job, Priority priority)
{
    scheduleImpl<void>(DB::ThreadName::UNKNOWN, std::move(job), priority, std::nullopt);
}

template <typename Thread>
void ThreadPoolImpl<Thread>::scheduleOrThrowOnError(DB::NamedJob job, Priority priority)
{
    scheduleImpl<void>(job.name, std::move(job.function), priority, std::nullopt);
}

template <typename Thread>
bool ThreadPoolImpl<Thread>::trySchedule(Job job, Priority priority, Int64 wait_microseconds) noexcept
{
    return scheduleImpl<bool>(DB::ThreadName::UNKNOWN, std::move(job), priority, wait_microseconds);
}

template <typename Thread>
bool ThreadPoolImpl<Thread>::trySchedule(DB::NamedJob job, Priority priority, Int64 wait_microseconds) noexcept
{
    return scheduleImpl<bool>(job.name, std::move(job.function), priority, wait_microseconds);
}

template <typename Thread>
void ThreadPoolImpl<Thread>::scheduleOrThrow(Job job, Priority priority, Int64 wait_microseconds, bool propagate_opentelemetry_tracing_context)
{
    scheduleImpl<void>(DB::ThreadName::UNKNOWN, std::move(job), priority, wait_microseconds, propagate_opentelemetry_tracing_context);
}

template <typename Thread>
void ThreadPoolImpl<Thread>::scheduleOrThrow(DB::NamedJob job, Priority priority, Int64 wait_microseconds, bool propagate_opentelemetry_tracing_context)
{
    scheduleImpl<void>(job.name, std::move(job.function), priority, wait_microseconds, propagate_opentelemetry_tracing_context);
}

template <typename Thread>
void ThreadPoolImpl<Thread>::scheduleThreadOrThrow(Job job, Priority priority, bool propagate_opentelemetry_tracing_context)
{
    scheduleThreadOrThrow(DB::NamedJob{DB::ThreadName::UNKNOWN, std::move(job)}, priority, propagate_opentelemetry_tracing_context);
}

template <typename Thread>
void ThreadPoolImpl<Thread>::scheduleThreadOrThrow(DB::NamedJob job, Priority priority, bool propagate_opentelemetry_tracing_context)
{
    /// `wait_microseconds` is zero: the caller needs the thread now, and waiting for a worker slot to
    /// be freed by another long-lived thread is not something it can usefully do.
    scheduleImpl<void>(
        job.name,
        std::move(job.function),
        priority,
        /* wait_microseconds= */ 0,
        propagate_opentelemetry_tracing_context,
        /* job_occupies_thread= */ true);
}

template <typename Thread>
void ThreadPoolImpl<Thread>::scheduleThreadOrQueueOrThrow(Job job, Priority priority, bool propagate_opentelemetry_tracing_context)
{
    scheduleThreadOrQueueOrThrow(DB::NamedJob{DB::ThreadName::UNKNOWN, std::move(job)}, priority, propagate_opentelemetry_tracing_context);
}

template <typename Thread>
void ThreadPoolImpl<Thread>::scheduleThreadOrQueueOrThrow(DB::NamedJob job, Priority priority, bool propagate_opentelemetry_tracing_context)
{
    scheduleImpl<void>(
        job.name,
        std::move(job.function),
        priority,
        /* wait_microseconds= */ 0,
        propagate_opentelemetry_tracing_context,
        /* job_occupies_thread= */ true,
        /* thread_job_may_queue= */ true);
}

template <typename Thread>
void ThreadPoolImpl<Thread>::scheduleReturningThreadOrQueueOrThrow(Job job, Priority priority, bool propagate_opentelemetry_tracing_context)
{
    scheduleReturningThreadOrQueueOrThrow(DB::NamedJob{DB::ThreadName::UNKNOWN, std::move(job)}, priority, propagate_opentelemetry_tracing_context);
}

template <typename Thread>
void ThreadPoolImpl<Thread>::scheduleReturningThreadOrQueueOrThrow(DB::NamedJob job, Priority priority, bool propagate_opentelemetry_tracing_context)
{
    scheduleImpl<void>(
        job.name,
        std::move(job.function),
        priority,
        /* wait_microseconds= */ 0,
        propagate_opentelemetry_tracing_context,
        /* job_occupies_thread= */ true,
        /* thread_job_may_queue= */ true,
        /* thread_job_takes_slot= */ false);
}

template <typename Thread>
void ThreadPoolImpl<Thread>::scheduleReturningThreadOrThrow(Job job, Priority priority, bool propagate_opentelemetry_tracing_context)
{
    scheduleReturningThreadOrThrow(DB::NamedJob{DB::ThreadName::UNKNOWN, std::move(job)}, priority, propagate_opentelemetry_tracing_context);
}

template <typename Thread>
void ThreadPoolImpl<Thread>::scheduleReturningThreadOrThrow(DB::NamedJob job, Priority priority, bool propagate_opentelemetry_tracing_context)
{
    scheduleImpl<void>(
        job.name,
        std::move(job.function),
        priority,
        /* wait_microseconds= */ 0,
        propagate_opentelemetry_tracing_context,
        /* job_occupies_thread= */ true,
        /* thread_job_may_queue= */ false,
        /* thread_job_takes_slot= */ false);
}

template <typename Thread>
void ThreadPoolImpl<Thread>::wait()
{
    Stopwatch watch;
    std::unique_lock lock(mutex);
    ProfileEvents::increment(
        std::is_same_v<Thread, GlobalThreadType> ? ProfileEvents::GlobalThreadPoolLockWaitMicroseconds : ProfileEvents::LocalThreadPoolLockWaitMicroseconds,
        watch.elapsedMicroseconds());
    /// Do NOT wake idle threads here. The LIFO scheduling guarantees that every
    /// queued job has an associated wake-up (either a notified thread popped from
    /// the idle stack, or a newly-created thread that will see the job in its
    /// first worker-loop iteration, or a busy thread that will see the queued
    /// job when it finishes its current one). Waking all idle threads would
    /// destroy LIFO ordering — the whole point of this pool design.
    all_jobs_finished.wait(lock, [this] { return scheduled_jobs == 0; });

    if (first_exception)
    {
        std::exception_ptr exception;
        std::swap(exception, first_exception);
        std::rethrow_exception(exception);
    }
}

template <typename Thread>
bool ThreadPoolImpl<Thread>::waitUntil(std::chrono::steady_clock::time_point deadline)
{
    Stopwatch watch;
    std::unique_lock lock(mutex);
    ProfileEvents::increment(
        std::is_same_v<Thread, GlobalThreadType> ? ProfileEvents::GlobalThreadPoolLockWaitMicroseconds : ProfileEvents::LocalThreadPoolLockWaitMicroseconds,
        watch.elapsedMicroseconds());
    return all_jobs_finished.wait_until(lock, deadline, [this] { return scheduled_jobs == 0; });
}

template <typename Thread>
ThreadPoolImpl<Thread>::~ThreadPoolImpl()
{
    /// Note: should not use logger from here,
    /// because it can be an instance of GlobalThreadPool that is a global variable
    /// and the destruction order of global variables is unspecified.

    finalize();
    onDestroy();
}

template <typename Thread>
void ThreadPoolImpl<Thread>::finishNoLock(const std::lock_guard<std::mutex> &)
{
    finished = true;

    /// scheduleImpl doesn't check for `finished` outside the critical section,
    /// so we set remaining_pool_capacity to a large negative value
    /// (e.g., -MAX_THEORETICAL_THREAD_COUNT) to signal that no new threads are needed.
    /// This effectively prevents any new threads from being started during shutdown.
    remaining_pool_capacity.store(-MAX_THEORETICAL_THREAD_COUNT, std::memory_order_relaxed);

    /// Wake up all idle threads so they can see it and exit gracefully.
    wakeUpAllIdleThreadsNoLock();
    slot_freed.notify_all();
    worker_settled.notify_all();
}

template <typename Thread>
void ThreadPoolImpl<Thread>::finish()
{
    std::lock_guard lock(mutex);
    finishNoLock(lock);
}

template <typename Thread>
void ThreadPoolImpl<Thread>::finalize()
{
    {
        std::lock_guard lock(mutex);
        finishNoLock(lock);

        /// Disable thread self-removal from `threads`. Otherwise, if threads remove themselves,
        /// the thread.join() operation will fail later in this function.
        threads_remove_themselves = false;
    }

    /// Join all threads before clearing the list
    for (auto& thread_ptr : threads)
    {
        if (thread_ptr)
            thread_ptr->join();
    }

    // now it's safe to clear the threads
    threads.clear();
}

template <typename Thread>
void ThreadPoolImpl<Thread>::addOnDestroyCallback(OnDestroyCallback && callback)
{
    std::lock_guard lock(mutex);
    on_destroy_callbacks.push(std::move(callback));
}

template <typename Thread>
void ThreadPoolImpl<Thread>::onDestroy()
{
    while (!on_destroy_callbacks.empty())
    {
        auto callback = std::move(on_destroy_callbacks.top());
        on_destroy_callbacks.pop();
        NOEXCEPT_SCOPE({ callback(); });
    }
}

template <typename Thread>
void ThreadPoolImpl<Thread>::pushIdleThreadNoLock(ThreadFromThreadPool * thread)
{
    chassert(!thread->in_idle_stack);
    chassert(!thread->idle_prev);
    chassert(!thread->idle_next);

    thread->idle_prev = idle_thread_tail;
    thread->idle_next = nullptr;
    thread->in_idle_stack = true;

    if (idle_thread_tail)
        idle_thread_tail->idle_next = thread;
    else
        idle_thread_head = thread;

    idle_thread_tail = thread;
    ++idle_thread_count;
}

template <typename Thread>
void ThreadPoolImpl<Thread>::removeIdleThreadNoLock(ThreadFromThreadPool * thread)
{
    if (!thread->in_idle_stack)
        return;

    if (thread->idle_prev)
        thread->idle_prev->idle_next = thread->idle_next;
    else
        idle_thread_head = thread->idle_next;

    if (thread->idle_next)
        thread->idle_next->idle_prev = thread->idle_prev;
    else
        idle_thread_tail = thread->idle_prev;

    thread->idle_prev = nullptr;
    thread->idle_next = nullptr;
    thread->in_idle_stack = false;

    chassert(idle_thread_count > 0);
    --idle_thread_count;
}

template <typename Thread>
typename ThreadPoolImpl<Thread>::ThreadFromThreadPool * ThreadPoolImpl<Thread>::popNewestIdleThreadNoLock()
{
    ThreadFromThreadPool * thread = idle_thread_tail;
    if (thread)
        removeIdleThreadNoLock(thread);
    return thread;
}

template <typename Thread>
typename ThreadPoolImpl<Thread>::ThreadFromThreadPool * ThreadPoolImpl<Thread>::popOldestIdleThreadNoLock()
{
    ThreadFromThreadPool * thread = idle_thread_head;
    if (thread)
        removeIdleThreadNoLock(thread);
    return thread;
}

template <typename Thread>
void ThreadPoolImpl<Thread>::notifyWorkerSettledNoLock()
{
    if (schedulers_waiting_for_worker)
        worker_settled.notify_all();
}

template <typename Thread>
void ThreadPoolImpl<Thread>::wakeIdleThreadNoLock(ThreadFromThreadPool * thread)
{
    thread->idle_wakeup_flag = true;
    thread->cv->notify_one();
}

template <typename Thread>
void ThreadPoolImpl<Thread>::wakeUpAllIdleThreadsNoLock()
{
    while (ThreadFromThreadPool * thread = popOldestIdleThreadNoLock())
        wakeIdleThreadNoLock(thread);
}

template <typename Thread>
size_t ThreadPoolImpl<Thread>::threadsToKeepNoLock() const
{
    return std::min(max_threads, scheduled_jobs + waiting_schedulers + max_free_threads);
}

template <typename Thread>
void ThreadPoolImpl<Thread>::wakeUpExcessIdleThreadsNoLock()
{
    const size_t target = threadsToKeepNoLock();
    if (threads.size() <= target)
        return;
    const size_t excess = threads.size() - target;
    const size_t to_wake = std::min(excess, idle_thread_count);

    /// Wake the oldest-idle threads first (front of the stack), keeping the
    /// recently-idle threads (back of the stack) intact for LIFO scheduling
    /// of the next incoming jobs.
    for (size_t i = 0; i < to_wake; ++i)
    {
        ThreadFromThreadPool * thread = popOldestIdleThreadNoLock();
        chassert(thread);
        wakeIdleThreadNoLock(thread);
    }
}

template <typename Thread>
size_t ThreadPoolImpl<Thread>::active() const
{
    std::lock_guard lock(mutex);
    return scheduled_jobs;
}

template <typename Thread>
bool ThreadPoolImpl<Thread>::isFinished() const
{
    std::lock_guard lock(mutex);
    return finished;
}


template <typename Thread>
ThreadPoolImpl<Thread>::ThreadFromThreadPool::ThreadFromThreadPool(ThreadPoolImpl& parent_pool_)
    : parent_pool(parent_pool_)
    , thread_state(ThreadState::Preparing)  // Initial state is Preparing
{
    Stopwatch watch2;

    /// The threads of the global pool and of a pool outside of it (`ThreadOutsideGlobalPool`) are OS threads.
    if constexpr (std::is_base_of_v<GlobalThreadType, Thread>)
    {
        thread = Thread(&ThreadFromThreadPool::worker, this);
    }
    else
    {
        /// The worker of a local pool may wait in the queue behind ordinary jobs: the local pool keeps its
        /// own jobs queued until the worker starts, and nobody relies on the worker running before that.
        /// Failing here instead would turn a transient saturation of the global pool into an error for
        /// callers that cannot handle one, such as the mandatory spawn of a worker in `AsyncLoader`.
        ///
        /// If the jobs of the local pool never return (see `setJobsAreLongLived`), its worker takes a slot
        /// of the global pool for its whole lifetime, and it is rejected when all of the slots are held by
        /// other long-lived threads: it would never start otherwise.
        ///
        /// The workers of other local pools take no slot: their jobs return, so the worker eventually
        /// leaves, or at least stops being busy when the pool is destroyed or shrunk. If they took slots,
        /// a few such pools merely running finite jobs (for example the pools of query pipelines, which
        /// keep free threads) would exhaust the slots while the global pool is only transiently busy, and
        /// the next worker that takes no slot would be rejected for nothing. They are only rejected when
        /// the long-lived threads hold all the slots, because then no thread would ever be free for them.
        ///
        /// But an idle worker of a pool that keeps free threads may never become busy again, and it keeps its
        /// thread of the global pool all that time. If such workers held no slot, the global pool could be
        /// held completely by them and by long-lived threads while slots are still left, and a queued thread
        /// that takes no slot would never start. So such a worker takes a slot while it is idle, see `worker`.
        /// The pointer is taken here because the global pool outlives all of its threads.
        returns_when_idle = parent_pool.workers_return.load(std::memory_order_relaxed);
        const bool pool_jobs_are_long_lived = parent_pool.jobs_are_long_lived.load(std::memory_order_relaxed);
        if (!pool_jobs_are_long_lived)
        {
            global_slots_for_idle = &globalRemainingThreadJobCapacity();
            global_queued_jobs = &globalQueuedJobs();
        }
        thread = Thread(
            pool_jobs_are_long_lived ? ThreadFromGlobalPoolScheduleMode::ReserveSlot : ThreadFromGlobalPoolScheduleMode::QueueUnlessSlotsExhausted,
            &ThreadFromThreadPool::worker,
            this);
    }

    ProfileEvents::increment(
        std::is_same_v<Thread, GlobalThreadType> ? ProfileEvents::GlobalThreadPoolThreadCreationMicroseconds : ProfileEvents::LocalThreadPoolThreadCreationMicroseconds,
        watch2.elapsedMicroseconds());
    ProfileEvents::increment(
        std::is_same_v<Thread, GlobalThreadType> ? ProfileEvents::GlobalThreadPoolExpansions : ProfileEvents::LocalThreadPoolExpansions);

    parent_pool.available_threads.fetch_add(1, std::memory_order_relaxed);

    /// Diagnostic only: count this worker against its pool so the pool appears in
    /// `snapshotLocalThreadPools()` while it owns live workers. Skip if `metric_threads`
    /// is the placeholder `CurrentMetrics::end()` (used by some unit-test pools), because
    /// `CurrentMetrics::getName(end())` would index out of bounds.
    if constexpr (!std::is_same_v<Thread, GlobalThreadType>)
    {
        if (parent_pool.metric_threads < CurrentMetrics::end())
            addLocalThreadPoolWorker(&parent_pool, CurrentMetrics::getName(parent_pool.metric_threads));
    }
}


template <typename Thread>
void ThreadPoolImpl<Thread>::ThreadFromThreadPool::start(typename ThreadList::iterator & it)
{
    start(it, {});
}

template <typename Thread>
void ThreadPoolImpl<Thread>::ThreadFromThreadPool::start(typename ThreadList::iterator & it, std::unique_ptr<JobWithPriority> initial_job_)
{
    /// the thread which created ThreadFromThreadPool should start it after adding it to the pool, or destroy it.
    /// no parallelism is expected here. So the only valid transition for the start method is Preparing to Running.
    chassert(thread_state.load(std::memory_order_relaxed) == ThreadState::Preparing);
    thread_it = it;
    initial_job = std::move(initial_job_);
    thread_state.store(ThreadState::Running, std::memory_order_relaxed); /// now worker can start executing the main loop
}

template <typename Thread>
void ThreadPoolImpl<Thread>::ThreadFromThreadPool::join()
{
    // Ensure the thread is joined before destruction if still joinable
    if (thread.joinable())
        thread.join();
}

template <typename Thread>
void ThreadPoolImpl<Thread>::ThreadFromThreadPool::removeSelfFromPoolNoPoolLock()
{
    if (thread.joinable())
        thread.detach();

    parent_pool.threads.erase(thread_it);
}

template <typename Thread>
ThreadPoolImpl<Thread>::ThreadFromThreadPool::~ThreadFromThreadPool()
{
    parent_pool.available_threads.fetch_sub(1, std::memory_order_relaxed);

    // The thread is being destructed, so the remaining pool capacity increases
    parent_pool.remaining_pool_capacity.fetch_add(1, std::memory_order_relaxed);

    // If the worker was still waiting in the loop for thread initialization,
    // signal it to terminate and be destroyed now.
    thread_state.store(ThreadState::Destructing, std::memory_order_relaxed);

    join();

    /// A worker that never ran does not take its job.
    releaseInitialJob(initial_job);

    /// Diagnostic only: matched with `addLocalThreadPoolWorker` in the constructor.
    /// Placed after `join()` so that a hung join (the actual leaker symptom we care
    /// about) keeps the worker counted in `snapshotLocalThreadPools()`. For a leaked
    /// pool, `~ThreadFromThreadPool` is never called at all because `threads.clear()`
    /// in `finalize()` is never reached, and the entry stays in the registry by
    /// construction.
    if constexpr (!std::is_same_v<Thread, GlobalThreadType>)
    {
        if (parent_pool.metric_threads < CurrentMetrics::end())
            removeLocalThreadPoolWorker(&parent_pool);
    }

    ProfileEvents::increment(
        std::is_same_v<Thread, GlobalThreadType> ? ProfileEvents::GlobalThreadPoolShrinks : ProfileEvents::LocalThreadPoolShrinks);
}


template <typename Thread>
void ThreadPoolImpl<Thread>::ThreadFromThreadPool::worker()
{
    // Function __cxa_thread_atexit_impl in libcxxabi/src/cxa_thread_atexit.cpp
    // calls malloc to initialize thread-local storage destructors.
    // So we need to defer denying the allocations.
    DB::Exception::initializeThreadFramePointers();

    DENY_ALLOCATIONS_IN_SCOPE;

    // wait until the thread will be started
    while (thread_state.load(std::memory_order_relaxed) == ThreadState::Preparing)
    {
        std::this_thread::yield();  // let's try to yield to avoid consuming too much CPU in the busy-loop
    }

    // If the thread transitions to Destructing, exit
    if (thread_state.load(std::memory_order_relaxed) == ThreadState::Destructing)
        return;

    CurrentMetrics::Increment metric_pool_threads(parent_pool.metric_threads);

    bool job_is_done = false;
    std::exception_ptr exception_from_job;

    /// We'll run jobs in this worker while there are scheduled jobs and until some special event occurs (e.g. shutdown, or decreasing the number of max_threads).
    /// And if `max_free_threads > 0` we keep this number of threads even when there are no jobs for them currently.
    while (true)
    {
        /// This is inside the loop to also reset previous thread names set inside the jobs.
        setThreadName(DB::ThreadName::DEFAULT_THREAD_POOL);

        /// Get a job from the queue.
        std::optional<JobWithPriority> job_data;

        {
            Stopwatch watch;
            std::unique_lock lock(parent_pool.mutex);
            ProfileEvents::increment(
                std::is_same_v<Thread, GlobalThreadType> ? ProfileEvents::GlobalThreadPoolLockWaitMicroseconds : ProfileEvents::LocalThreadPoolLockWaitMicroseconds,
                watch.elapsedMicroseconds());

            // Finish with previous job if any
            if (job_is_done)
            {
                job_is_done = false;
                if (exception_from_job)
                {
                    if (!parent_pool.first_exception)
                        parent_pool.first_exception = exception_from_job;
                    if (parent_pool.shutdown_on_exception)
                    {
                        parent_pool.finished = true;

                        // Prevent new thread creation, as explained in finishNoLock.
                        parent_pool.remaining_pool_capacity.store(-MAX_THEORETICAL_THREAD_COUNT, std::memory_order_relaxed);
                    }
                    /// If this is not the first exception, this destroys it, and `~Exception` can log it, which allocates.
                    ALLOW_ALLOCATIONS_IN_SCOPE;
                    exception_from_job = {};
                }

                --parent_pool.scheduled_jobs;

                if (parent_pool.scheduled_jobs == 0)
                    parent_pool.all_jobs_finished.notify_all();
                if (parent_pool.finished)
                {
                    parent_pool.slot_freed.notify_all();
                    parent_pool.wakeUpAllIdleThreadsNoLock(); /// `finished` was set, wake up other threads so they can finish themselves.
                }
                else
                    parent_pool.slot_freed.notify_one();
            }

            /// A job handed to this worker directly (see `scheduleThreadOrThrow`): either given at
            /// `start`, or installed by the scheduler while this worker was sitting in the idle stack.
            /// Such a job is taken before anything from the shared queue.
            if (!initial_job)
            {
            /// LIFO idle thread scheduling: link this thread into the intrusive
            /// idle stack and wait on its own per-thread CV until selected. The
            /// scheduler pops the most recently idle thread from the stack, sets
            /// its `idle_wakeup_flag`, and notifies only that thread's CV.
            ///
            /// The wait predicate also re-checks the real pool state. This is a
            /// required safety net: a previous attempt to drop it
            /// (commit `9322e66151ea`) deadlocked the
            /// `SchedulerWorkloadResourceManager.DropNotEmptyQueueLong` unit test
            /// under TSan. Even though every notifier
            /// (`popNewestIdleThreadNoLock`, `wakeUpAllIdleThreadsNoLock`,
            /// `wakeUpExcessIdleThreadsNoLock`) sets `idle_wakeup_flag` before
            /// notifying the per-thread CV, there are interleavings where a
            /// queued job becomes visible to this worker without a paired
            /// notification. Re-checking the pool state in the predicate lets a
            /// notified or spuriously-woken worker pick up such jobs (or observe
            /// shutdown / a reduced thread limit) instead of sleeping forever.
            ///
            /// If the worker wakes through this fallback predicate it is still
            /// linked in the idle stack, so we explicitly remove it after the
            /// wait. When the worker wakes via the LIFO path the notifier has
            /// already popped it and `removeIdleThreadNoLock` is a no-op.
            while (parent_pool.jobs.empty()
                && !initial_job
                && (!returns_when_idle || parent_pool.waiting_schedulers > 0)
                && !parent_pool.finished
                && parent_pool.threads.size() <= parent_pool.threadsToKeepNoLock())
            {
                /// An idle worker of a local pool keeps its thread of the global pool, so it takes a slot of
                /// the global pool while it is idle (see the constructor). It never takes the last slot: a
                /// thread that takes no slot is accepted into the queue of the global pool as long as a slot
                /// is left, and relies on a thread that does not hold a slot to free up for it. If there is
                /// no slot to take, the worker leaves the pool instead of waiting, which frees its thread.
                ///
                /// It does not wait either while a job waits in the queue of the global pool: that job may be
                /// needed by the thread that scheduled it, which counted on a thread that holds no slot to free
                /// up. The slot is taken and the worker is linked into `IdleGlobalSlotHolders` under its mutex,
                /// and the global pool queues a job and then evicts an idle worker under that mutex too. So
                /// either the worker sees the queued job here, or the global pool sees the worker to evict.
                ///
                /// A worker that returns when idle waits only for the schedulers that are waiting for a slot of this
                /// pool: each of them is about to add a job. It takes no slot of the global pool for that, as a busy
                /// worker, because the wait is short.
                bool linked_as_slot_holder = false;
                if constexpr (!std::is_same_v<Thread, GlobalThreadType>)
                {
                    if (global_slots_for_idle && !returns_when_idle)
                    {
                        auto & holders = getIdleGlobalSlotHolders();
                        lockIdleGlobalSlotHolders(holders);
                        bool took_slot = false;
                        if (global_queued_jobs->load(std::memory_order_seq_cst) == 0)
                        {
                            int64_t free_slots = global_slots_for_idle->load(std::memory_order_relaxed);
                            while (free_slots > 1
                                && !global_slots_for_idle->compare_exchange_weak(free_slots, free_slots - 1, std::memory_order_relaxed))
                            {
                            }
                            took_slot = free_slots > 1;
                        }
                        if (!took_slot)
                        {
                            unlockIdleGlobalSlotHolders(holders);
                            break;
                        }
                        idle_slot_holder.cv = cv.get();
                        idle_slot_holder.evicted = false;
                        linkIdleGlobalSlotHolderNoLock(holders, idle_slot_holder);
                        linked_as_slot_holder = true;
                        /// `holders.mutex` stays locked until the worker starts waiting, so the worker cannot be
                        /// evicted before it waits: the notification would be lost.
                    }
                }

                idle_wakeup_flag = false;
                parent_pool.pushIdleThreadNoLock(this);
                parent_pool.notifyWorkerSettledNoLock();

                auto has_reason_to_wake = [this]
                {
                    return idle_wakeup_flag
                        || initial_job
                        || !parent_pool.jobs.empty()
                        || parent_pool.finished
                        || (returns_when_idle && parent_pool.waiting_schedulers == 0)
                        || parent_pool.threads.size() > parent_pool.threadsToKeepNoLock();
                };

                /// While it holds a slot of the global pool, the worker is linked into the list of such workers,
                /// so that the global pool can take the slot back when a thread needs it (see `IdleGlobalSlotHolder`).
                bool slot_evicted = false;
                if constexpr (!std::is_same_v<Thread, GlobalThreadType>)
                {
                    if (linked_as_slot_holder)
                    {
                        auto & holders = getIdleGlobalSlotHolders();
                        PoolAndIdleGlobalSlotHoldersLock both_locks{lock, holders.mutex};
                        cv->wait(both_locks, [&] { return idle_slot_holder.evicted || has_reason_to_wake(); });
                        unlinkIdleGlobalSlotHolderNoLock(holders, idle_slot_holder);
                        slot_evicted = idle_slot_holder.evicted;
                        /// An evicted worker does not give its slot back: whoever evicted it did that. Otherwise the
                        /// slot is given back before the mutex of the list is unlocked, so that whoever finds the
                        /// list without this worker also sees its slot (see `reclaimIdleGlobalSlots`).
                        if (!slot_evicted)
                            global_slots_for_idle->fetch_add(1, std::memory_order_relaxed);
                        unlockIdleGlobalSlotHolders(holders);
                    }
                    else
                        cv->wait(lock, has_reason_to_wake);
                }
                else
                    cv->wait(lock, has_reason_to_wake);

                parent_pool.removeIdleThreadNoLock(this);

                /// The slot was taken back: leave the pool to free the thread of the global pool, unless there is
                /// a job to run right now (then the thread is freed when the job is done).
                if (slot_evicted)
                    break;
            }
            }

            if (initial_job)
            {
                job_data.emplace(std::move(*initial_job));
                releaseInitialJob(initial_job);
                ProfileEvents::increment(
                    std::is_same_v<Thread, GlobalThreadType> ? ProfileEvents::GlobalThreadPoolJobWaitTimeMicroseconds : ProfileEvents::LocalThreadPoolJobWaitTimeMicroseconds,
                    job_data->elapsedMicroseconds());
            }
            else
            {
            if (parent_pool.jobs.empty() || parent_pool.threads.size() > parent_pool.threadsToKeepNoLock())
            {
                // We enter here if:
                //  - either this thread is not needed anymore due to max_free_threads excess;
                //  - or shutdown happened AND all jobs are already handled.

                /// The waiting scheduler wakes up only after `mutex` is released, when this worker has
                /// already left the pool. `this` is destroyed by `removeSelfFromPoolNoPoolLock`.
                parent_pool.notifyWorkerSettledNoLock();

                if (parent_pool.threads_remove_themselves)
                    removeSelfFromPoolNoPoolLock(); // Detach and remove itself from the pool

                return;
            }

            /// boost::priority_queue does not provide interface for getting non-const reference to an element
            /// to prevent us from modifying its priority. We have to use const_cast to force move semantics on JobWithPriority.
            job_data = std::move(const_cast<JobWithPriority &>(parent_pool.jobs.top()));
            parent_pool.jobs.pop();
            parent_pool.queued_jobs_count.fetch_sub(1, std::memory_order_relaxed);
            parent_pool.notifyWorkerSettledNoLock();

            ProfileEvents::increment(
                std::is_same_v<Thread, GlobalThreadType> ? ProfileEvents::GlobalThreadPoolJobWaitTimeMicroseconds : ProfileEvents::LocalThreadPoolJobWaitTimeMicroseconds,
                job_data->elapsedMicroseconds());

            }

            /// We don't run jobs after `finished` is set, but we have to properly dequeue all jobs and finish them.
            if (parent_pool.finished)
            {
                {
                    ALLOW_ALLOCATIONS_IN_SCOPE;
                    /// job can contain packaged_task which can set exception during destruction
                    releaseJob(job_data);
                }
                job_is_done = true;
                continue;
            }
        }

        ALLOW_ALLOCATIONS_IN_SCOPE;

        auto operation_name = [&]() -> std::string
        {
            if (job_data->name != DB::ThreadName::UNKNOWN)
                return std::string(DB::toString(job_data->name));
            if (job_data->thread_trace_context.isTraceEnabled())
                return demangle(job_data->job.target_type().name());
            return "ThreadPool::worker()";
        };

        /// Set up tracing context for this thread by its parent context.
        DB::OpenTelemetry::TracingContextHolder thread_trace_context(operation_name(), job_data->thread_trace_context);

        /// The job may attach to the thread group of the scheduling thread and inherit its cancellation predicates.
        std::optional<DB::ThreadStatus::QueryCancellationBlocker> cancellation_blocker;
        if (job_data->query_cancellation_blocked)
            cancellation_blocker.emplace();

        DB::Exception::enable_job_stack_trace = job_data->enable_job_stack_trace;
        if (DB::Exception::enable_job_stack_trace)
            DB::Exception::setThreadFramePointers(std::move(job_data->frame_pointers));

        /// Run the job.
        try
        {
            CurrentMetrics::Increment metric_active_pool_threads(parent_pool.metric_active_threads);

#ifdef DEBUG_OR_SANITIZER_BUILD
            DB::ThreadStatus * initial_thread = DB::current_thread;
            DB::ThreadGroupPtr initial_thread_group = DB::CurrentThread::getGroup();
#endif

            if constexpr (!std::is_same_v<Thread, GlobalThreadType>)
            {
                /// A worker of a local pool whose global job holds no slot may take one for itself while it runs
                /// a job of the local pool, see `takeSlotForCurrentGlobalWorker`. It gives the slot back when that
                /// job ends: then it no longer waits for the threads that the job scheduled.
                const bool global_worker_had_slot = !current_global_thread_job_slot || current_global_thread_job_slot->has_value();
                SCOPE_EXIT(
                    if (!global_worker_had_slot && current_global_thread_job_slot)
                    {
                        current_global_thread_job_slot->reset();
                        current_global_worker_took_slot_for_itself = false;
                    }
                );

                Stopwatch watch;
                job_data->job();
                // This metric is less relevant for the global thread pool, as it would show large values (time while
                // a thread was used by local pools) and increment only when local pools are destroyed.
                //
                // In cases where global pool threads are used directly (without a local thread pool), distinguishing
                // them is difficult.
                ProfileEvents::increment(ProfileEvents::LocalThreadPoolBusyMicroseconds, watch.elapsedMicroseconds());
            }
            else
            {
                /// The thread-local state describes a worker of the singleton `GlobalThreadPool`. A worker of an
                /// independent `FreeThreadPool` is a thread of its own, which occupies no worker of the singleton:
                /// a `ThreadFromGlobalPool` that its job starts must be able to use any free worker of the singleton.
                if (isSingletonThreadJobCapacity(parent_pool.remaining_thread_job_capacity))
                {
                    /// A job that holds a slot is not counted as a worker that frees up anyway.
                    current_global_worker_holds_no_slot = !job_data->thread_job_slot.has_value();
                    current_global_thread_job_slot = &job_data->thread_job_slot;
                    SCOPE_EXIT(
                        current_global_worker_holds_no_slot = false;
                        current_global_thread_job_slot = nullptr;
                        current_global_worker_took_slot_for_itself = false;
                    );
                    job_data->job();
                }
                else
                {
                    job_data->job();
                }
            }

#ifdef DEBUG_OR_SANITIZER_BUILD
            DB::ThreadStatus * final_thread = DB::current_thread;
            DB::ThreadGroupPtr final_thread_group = DB::CurrentThread::getGroup();
            if (final_thread != initial_thread || final_thread_group != initial_thread_group)
                throw DB::Exception(DB::ErrorCodes::LOGICAL_ERROR, "Thread pool job changed current ThreadStatus pointer ({} -> {}) or ThreadGroup ({} -> {}).", initial_thread ? "non-nullptr" : "nullptr", final_thread ? "non-nullptr" : "nullptr", initial_thread_group ? "master_thread_id " + std::to_string(initial_thread_group->master_thread_id) : "nullptr", final_thread_group ? "master_thread_id " + std::to_string(final_thread_group->master_thread_id) : "nullptr");
#endif

            /// job should be reset before decrementing scheduled_jobs to
            /// ensure that the Job destroyed before wait() returns.
            releaseJob(job_data);
        }
        catch (...)
        {
            exception_from_job = std::current_exception();
            thread_trace_context.root_span.addAttribute(exception_from_job);

            /// Log LOGICAL_ERRORs from jobs here to make sure they are captured at least once.
            /// While this might lead to multiple log messages for the same error,
            /// it's preferable to potentially missing the error entirely.
            if (DB::getExceptionErrorCode(exception_from_job) == DB::ErrorCodes::LOGICAL_ERROR)
            {
                DB::tryLogException(exception_from_job, __PRETTY_FUNCTION__);
            }

            /// job should be reset before decrementing scheduled_jobs to
            /// ensure that the Job destroyed before wait() returns.
            releaseJob(job_data);
        }

        DB::Exception::clearThreadFramePointers();

        job_is_done = true;
    }
}

template class ThreadPoolImpl<GlobalThreadType>;
template class ThreadPoolImpl<ThreadFromGlobalPoolImpl<false, true>>;
template class ThreadPoolImpl<ThreadFromGlobalPoolImpl<false, false>>;
template class ThreadPoolImpl<ThreadOutsideGlobalPool>;
template class ThreadFromGlobalPoolImpl<true, true>;
template class ThreadFromGlobalPoolImpl<true, false>;
template class ThreadFromGlobalPoolImpl<false, false>;

std::unique_ptr<GlobalThreadPool> GlobalThreadPool::the_instance;


GlobalThreadPool::GlobalThreadPool(
    size_t max_threads_,
    size_t max_free_threads_,
    size_t queue_size_,
    const bool shutdown_on_exception_,
    UInt64 global_profiler_real_time_period_ns_,
    UInt64 global_profiler_cpu_time_period_ns_)
    : FreeThreadPool(
        CurrentMetrics::GlobalThread,
        CurrentMetrics::GlobalThreadActive,
        CurrentMetrics::GlobalThreadScheduled,
        max_threads_,
        max_free_threads_,
        queue_size_,
        shutdown_on_exception_)
    , global_profiler_real_time_period_ns(global_profiler_real_time_period_ns_)
    , global_profiler_cpu_time_period_ns(global_profiler_cpu_time_period_ns_)
{
    singleton_thread_job_capacity.store(&remaining_thread_job_capacity, std::memory_order_relaxed);
}

void GlobalThreadPool::initialize(size_t max_threads, size_t max_free_threads, size_t queue_size, UInt64 global_profiler_real_time_period_ns, UInt64 global_profiler_cpu_time_period_ns)
{
    if (the_instance)
    {
        throw DB::Exception(DB::ErrorCodes::LOGICAL_ERROR,
            "The global thread pool is initialized twice");
    }

    the_instance.reset(new GlobalThreadPool(max_threads, max_free_threads, queue_size, false /*shutdown_on_exception*/, global_profiler_real_time_period_ns, global_profiler_cpu_time_period_ns));
}

GlobalThreadPool & GlobalThreadPool::instance()
{
    if (!the_instance)
    {
        // Allow implicit initialization. This is needed for old code that is
        // impractical to redo now, especially Arcadia users and unit tests.
        initialize();
    }

    return *the_instance;
}
void GlobalThreadPool::shutdown()
{
    if (the_instance)
    {
        /// Diagnostic for the chronic "Hung check failed, possible deadlock found" family:
        /// if any local `ThreadPoolImpl<ThreadFromGlobalPool*>` instance was leaked by its
        /// owner, its workers are still parked on the local pool's `new_job_or_shutdown`
        /// condition variable and the `finalize` call below will block forever joining the
        /// underlying `std::thread`. Log the live local pool workers first so the leaker
        /// subsystem is identifiable in CI artifacts even when the join hangs. Pools whose
        /// workers have all exited (e.g. idle long-lived shared pools) do not appear here.
        ///
        /// Only emit the line when something is actually still alive. On a healthy shutdown
        /// the snapshot is "(none)" and we stay silent: this code also runs in short-lived
        /// client tools (clickhouse-benchmark/-local/-client), and an unconditional line on
        /// their stderr breaks tests that capture and diff tool output (03636_benchmark_error_messages).
        ///
        /// Wrapped in `try/catch` so that an exception from `LOG_INFO` (Poco channel I/O,
        /// formatter allocation under `MEMORY_LIMIT_EXCEEDED`, etc.) cannot skip the
        /// `finalize` call. `snapshotLocalThreadPools` is itself `noexcept` and falls back
        /// to `"(unavailable)"` (also logged, since it signals a leaker we could not enumerate).
        const std::string live_local_pools = snapshotLocalThreadPools();
        if (live_local_pools != "(none)")
        {
            try
            {
                LOG_INFO(
                    &Poco::Logger::get("GlobalThreadPool"),
                    "shutdown(): live local ThreadPoolImpl worker threads at shutdown: [{}]",
                    live_local_pools);
            }
            catch (...) // NOLINT(bugprone-empty-catch) Ok: diagnostic must not skip `finalize`
            {
            }
        }
        the_instance->finalize();
    }
}

void startThreadFromGlobalPool(
    DB::ThreadName name,
    std::shared_ptr<ThreadFromGlobalPoolState> state,
    std::function<void()> func,
    UInt64 global_profiler_real_time_period_ns,
    UInt64 global_profiler_cpu_time_period_ns,
    bool global_trace_collector_allowed,
    bool propagate_opentelemetry_context,
    ThreadFromGlobalPoolScheduleMode schedule_mode)
{
    /// NOTE:
    /// - If scheduling throws, the ThreadFromGlobalPoolImpl destructor won't be called.
    /// - `this` cannot be passed in the lambda since after detach() it is no longer valid.
    auto job = DB::NamedJob{name,
        [my_state = std::move(state),
         my_func = std::move(func),
         global_profiler_real_time_period_ns,
         global_profiler_cpu_time_period_ns,
         global_trace_collector_allowed]() mutable
        {
            SCOPE_EXIT(
                /// Before `join` can return, so that the caller that joined the thread finds its slot free.
                releaseCurrentGlobalThreadJobSlot();
                my_state->thread_id = std::thread::id();
                my_state->event.set();
            );

            my_state->thread_id = std::this_thread::get_id();

            /// Move out so captured callable is destroyed before join() is signalled.
            auto function = std::move(my_func);

            /// ThreadStatus holds a raw pointer to the query context, so it must be
            /// destroyed before the signal that allows join() to return.
            DB::ThreadStatus thread_status;
            if (global_trace_collector_allowed
                && unlikely(global_profiler_real_time_period_ns != 0 || global_profiler_cpu_time_period_ns != 0))
                thread_status.initGlobalProfiler(global_profiler_real_time_period_ns, global_profiler_cpu_time_period_ns);

            function();
        }};

    if (schedule_mode == ThreadFromGlobalPoolScheduleMode::FailIfNoWorker)
    {
        GlobalThreadPool::instance().scheduleThreadOrThrow(std::move(job), {}, propagate_opentelemetry_context);
    }
    else if (schedule_mode == ThreadFromGlobalPoolScheduleMode::ReturningFailIfNoWorker)
    {
        GlobalThreadPool::instance().scheduleReturningThreadOrThrow(std::move(job), {}, propagate_opentelemetry_context);
    }
    else if (schedule_mode == ThreadFromGlobalPoolScheduleMode::ReserveSlot)
    {
        GlobalThreadPool::instance().scheduleThreadOrQueueOrThrow(std::move(job), {}, propagate_opentelemetry_context);
    }
    else
    {
        chassert(schedule_mode == ThreadFromGlobalPoolScheduleMode::QueueUnlessSlotsExhausted);
        GlobalThreadPool::instance().scheduleReturningThreadOrQueueOrThrow(std::move(job), {}, propagate_opentelemetry_context);
    }
}

CurrentThreadDoesNotWaitForScheduledThreads::CurrentThreadDoesNotWaitForScheduledThreads()
    : previous_value(current_global_worker_holds_no_slot)
{
    current_global_worker_holds_no_slot = false;
    /// The worker no longer waits for the threads it scheduled before, so it gives back the slot that it took
    /// for itself when it scheduled them. Otherwise, a worker of a local pool that runs a number of jobs, such
    /// as a worker of `AsyncLoader`, keeps that slot until it returns, and the threads that it schedules for
    /// its successors are rejected as if all the slots were taken by long-lived threads.
    releaseSlotTakenForCurrentGlobalWorker();
}

CurrentThreadDoesNotWaitForScheduledThreads::~CurrentThreadDoesNotWaitForScheduledThreads()
{
    current_global_worker_holds_no_slot = previous_value;
}

CannotAllocateThreadFaultInjector & CannotAllocateThreadFaultInjector::instance()
{
    static CannotAllocateThreadFaultInjector ins;
    return ins;
}

void CannotAllocateThreadFaultInjector::setFaultProbability(double probability)
{
    auto & ins = instance();
    std::lock_guard lock(ins.mutex);
    ins.enabled = 0 < probability && probability <= 1;
    if (ins.enabled)
        ins.random.emplace(probability);
    else
        ins.random.reset();
}

bool CannotAllocateThreadFaultInjector::injectFault()
{
    auto & ins = instance();
    if (!ins.enabled.load(std::memory_order_relaxed))
        return false;

    if (ins.block_fault_injections)
        return false;

    std::lock_guard lock(ins.mutex);
    return ins.random && (*ins.random)(ins.rndgen);
}

thread_local bool CannotAllocateThreadFaultInjector::block_fault_injections = false;

scope_guard CannotAllocateThreadFaultInjector::blockFaultInjections()
{
    auto & ins = instance();
    ins.block_fault_injections = true;
    return [&ins](){ ins.block_fault_injections = false; };
}
