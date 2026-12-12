#pragma once

#include <chrono>
#include <cstdint>
#include <thread>
#include <type_traits>
#include <mutex>
#include <condition_variable>
#include <functional>
#include <list>
#include <memory>
#include <optional>
#include <atomic>
#include <stack>
#include <random>

#include <boost/core/noncopyable.hpp>
#include <boost/heap/priority_queue.hpp>
#include <pcg_random.hpp>

#include <Poco/Event.h>
#include <Common/CurrentMetrics.h>
#include <Common/ThreadGroupSwitcher.h>
#include <Common/ThreadPool_fwd.h>
#include <Common/ThreadWithStackSize.h>
#include <Common/Priority.h>
#include <base/scope_guard.h>

class JobWithPriority;

/** Very simple thread pool similar to boost::threadpool.
  * Advantages:
  * - catches exceptions and rethrows on wait.
  *
  * This thread pool can be used as a task queue.
  * For example, you can create a thread pool with 10 threads (and queue of size 10) and schedule 1000 tasks
  * - in this case you will be blocked to keep 10 tasks in flight.
  *
  * Thread: std::thread or something with identical interface.
  */
/// The OS-thread type backing the global pool. On macOS we use a wrapper that requests a larger
/// stack than the small 512 KiB default (see ThreadStackSize.h); elsewhere plain std::thread, whose
/// default stack already follows RLIMIT_STACK. `std::is_same_v<Thread, GlobalThreadType>` is used
/// across ThreadPoolImpl to tell the global pool apart from local (ThreadFromGlobalPool) pools.
#if defined(OS_DARWIN)
using GlobalThreadType = DB::ThreadWithStackSize;
#else
using GlobalThreadType = std::thread;
#endif

/// An idle worker of a local pool that holds a slot of the global pool while it is idle (see
/// `ThreadFromThreadPool::global_slots_for_idle`). While it waits, it is linked into a process-wide list,
/// so that the global pool can take the slot back when a thread needs it: the worker is woken and leaves
/// its pool, which frees its thread of the global pool. The slot is given back to the counter by the code
/// that evicts the worker, right when it does so, so that the next scheduling call sees it even before the
/// worker wakes up. A worker that is woken for a job of its pool gives its slot back itself, before it
/// unlocks the mutex of the list.
/// All the fields are protected by the mutex of that list.
struct IdleGlobalSlotHolder
{
    IdleGlobalSlotHolder * prev = nullptr;
    IdleGlobalSlotHolder * next = nullptr;
    std::condition_variable_any * cv = nullptr;
    bool linked = false;
    /// Set when the slot is taken back. The worker leaves its pool when it sees it.
    bool evicted = false;
};

template <typename Thread>
class ThreadPoolImpl
{
public:
    // used as 'unlimited' thread pool size
    // on linux you can not have more threads even if the RAM is unlimited
    // see https://docs.kernel.org/admin-guide/sysctl/kernel.html#threads-max
    static constexpr int MAX_THEORETICAL_THREAD_COUNT = 0x3fffffff; // ~1 billion

    // Upper bound on the number of jobs we pre-reserve memory for. The queue can still grow
    // up to queue_size on demand; this only bounds the initial reservation.
    static constexpr size_t MAX_JOBS_TO_RESERVE = 1'000'000;

    using Job = std::function<void()>;
    using Metric = CurrentMetrics::Metric;

    // Subclass that encapsulates the thread and has the ability to remove itself from the pool.
    class ThreadFromThreadPool
    {
    public:
        using ThreadList = std::list<std::unique_ptr<ThreadFromThreadPool>>;

        /// Constructor to initialize and start the thread (but not associate it with the pool)
        explicit ThreadFromThreadPool(ThreadPoolImpl& parent_pool);

        // Shift the thread state from Preparing to Running to allow the worker to start.
        void start(typename ThreadList::iterator & it);
        void start(typename ThreadList::iterator & it, std::unique_ptr<JobWithPriority> initial_job_);

        void join();

        // Destructor to join the thread if needed (shift the state to Destructing if it was not running)
        ~ThreadFromThreadPool();

    private:
        /// Allow enclosing ThreadPoolImpl to access per-thread idle notification members.
        friend ThreadPoolImpl;

        ThreadPoolImpl& parent_pool;
        Thread thread;

        enum class ThreadState
        {
            Preparing,
            Running,
            Destructing
        };

        // Atomic state to track the thread's state
        std::atomic<ThreadState> thread_state;

        // Stores the position of the thread in the parent thread pool list
        typename std::list<std::unique_ptr<ThreadFromThreadPool>>::iterator thread_it;

        /// A job reserved through `scheduleThreadOrThrow` is handed to its worker directly: either to
        /// a newly created worker at `start`, or to an idle worker popped from the idle stack (set by
        /// the scheduler under the pool mutex before waking that worker). It must not compete with
        /// already queued work, otherwise the caller can still observe a seemingly running thread
        /// whose function has not started.
        std::unique_ptr<JobWithPriority> initial_job;

        /// Set for a worker of a local pool that keeps no free threads when the worker is created. Such a
        /// worker leaves as soon as it finds no job instead of waiting in the idle stack, even if
        /// `max_free_threads` was increased since, so it does not keep a thread of the global pool, which
        /// it holds without a slot (see `ThreadFromGlobalPoolScheduleMode::QueueUnlessSlotsExhausted`).
        bool returns_when_idle = false;

        /// For a worker of a local pool that takes no slot of the global pool while it runs a job (see
        /// `setJobsAreLongLived`): the counter of the free slots of the global pool. Such a worker takes a
        /// slot from it while it waits in the idle stack, because an idle worker keeps its thread of the
        /// global pool for an unlimited time. If no slot can be taken, the worker leaves instead of waiting.
        std::atomic<int64_t> * global_slots_for_idle = nullptr;

        /// Set together with `global_slots_for_idle`: the number of jobs waiting in the queue of the global
        /// pool. While a job waits there, the worker does not wait in the idle stack, it leaves its pool to
        /// free its thread of the global pool for that job.
        std::atomic<size_t> * global_queued_jobs = nullptr;

        /// Per-thread condition variable for LIFO idle scheduling.
        /// Each idle thread waits on its own CV, so the scheduler can wake the
        /// LIFO-selected thread directly without disturbing other idle threads.
        /// This avoids the thundering herd that a shared CV with `notify_all` creates.
        /// A worker of a local pool also waits for `IdleGlobalSlotHolder::evicted` (see `idle_slot_holder`), which
        /// is protected by another mutex, so it needs `std::condition_variable_any`.
        using IdleConditionVariable = std::conditional_t<std::is_same_v<Thread, GlobalThreadType>, std::condition_variable, std::condition_variable_any>;

        /// Shared, so that `scheduleImpl` can notify it after releasing the pool mutex,
        /// when the thread may already have left the pool.
        std::shared_ptr<IdleConditionVariable> cv = std::make_shared<IdleConditionVariable>();

        /// Linked into the process-wide list while this worker waits in the idle stack holding a slot of the
        /// global pool (only for a worker with `global_slots_for_idle`).
        IdleGlobalSlotHolder idle_slot_holder;

        /// LIFO idle thread scheduling flag.
        /// When a new job is scheduled, the most recently idle thread is popped
        /// from the LIFO stack, this flag is set to true, and only that thread's
        /// CV is notified. The worker wait predicate also re-checks the real
        /// pool state (queued jobs, shutdown, excess threads) as a safety net
        /// against missed wake-ups, so a worker that wakes either directly or
        /// through a spurious CV signal will still pick up pending work.
        bool idle_wakeup_flag = false;

        /// Intrusive links in the parent pool idle stack. They avoid allocations
        /// in the worker idle path, which runs under `DENY_ALLOCATIONS_IN_SCOPE`.
        ThreadFromThreadPool * idle_prev = nullptr;
        ThreadFromThreadPool * idle_next = nullptr;
        bool in_idle_stack = false;

        // Remove itself from the parent pool
        void removeSelfFromPoolNoPoolLock();

        // Worker does a busy loop (with yield) while the state is Preparing.
        // After that, immediately returns if the state changed to Destructing,
        // or starts the main working loop if the state is Running.
        void worker();
    };

    /// Maximum number of threads is based on the number of physical cores.
    ThreadPoolImpl(Metric metric_threads_, Metric metric_active_threads_, Metric metric_scheduled_jobs_);

    /// Size is constant. Up to num_threads are created on demand and then run until shutdown.
    explicit ThreadPoolImpl(
        Metric metric_threads_,
        Metric metric_active_threads_,
        Metric metric_scheduled_jobs_,
        size_t max_threads_);

    /// queue_size - maximum number of running plus scheduled jobs. It can be greater than max_threads. Zero means unlimited.
    ThreadPoolImpl(
        Metric metric_threads_,
        Metric metric_active_threads_,
        Metric metric_scheduled_jobs_,
        size_t max_threads_,
        size_t max_free_threads_,
        size_t queue_size_,
        bool shutdown_on_exception_ = true);

    /// Add new job. Locks until the number of scheduled jobs is less than the maximum or an exception in one of the threads was thrown.
    /// If any thread has thrown an exception, the first exception will be rethrown from this method,
    /// and the exception will be cleared.
    /// Also throws an exception if cannot create thread.
    /// Priority: lower is higher.
    /// NOTE: Probably you should call wait() if an exception was thrown. If some previously scheduled jobs are using some objects,
    /// located on the stack of the current thread, the stack must not be unwound until all jobs are finished. However,
    /// if ThreadPool is a local object, it will wait for all scheduled jobs in its own destructor.
    void scheduleOrThrowOnError(Job job, Priority priority = {});
    /// The span of a `NamedJob` is named after it; the span of a plain job after the type of the job.
    void scheduleOrThrowOnError(DB::NamedJob job, Priority priority = {});

    /// Similar to scheduleOrThrowOnError(...). Wait for specified amount of time and schedule a job or return false.
    /// The timeout is signed, because it is fed by settings such as `lock_acquire_timeout`, whose value is an
    /// Int64 count of microseconds and can be negative. A negative timeout means "already expired", i.e. give up
    /// immediately if there is no free thread, the same as `wait_microseconds = 0`.
    [[nodiscard]] bool trySchedule(Job job, Priority priority = {}, Int64 wait_microseconds = 0) noexcept;
    [[nodiscard]] bool trySchedule(DB::NamedJob job, Priority priority = {}, Int64 wait_microseconds = 0) noexcept;

    /// Similar to scheduleOrThrowOnError(...). Wait for specified amount of time and schedule a job or throw an exception.
    /// See trySchedule() above about the sign of `wait_microseconds`.
    void scheduleOrThrow(Job job, Priority priority = {}, Int64 wait_microseconds = 0, bool propagate_opentelemetry_tracing_context = true);
    void scheduleOrThrow(DB::NamedJob job, Priority priority = {}, Int64 wait_microseconds = 0, bool propagate_opentelemetry_tracing_context = true);

    /// Schedules a job that occupies its worker for the whole lifetime of that worker, i.e. the job
    /// *is* a thread (see `ThreadFromGlobalPoolImpl`). Such a job must be handed a worker slot at
    /// scheduling time and must never be left in the queue: the workers running other never-returning
    /// jobs will not free up, so a queued job would stay in the queue forever while its creator
    /// already believes that its thread is running - any code that then waits for that thread to make
    /// progress deadlocks. Throws `CANNOT_SCHEDULE_TASK` instead of enqueueing when all `max_threads`
    /// slots are already taken by such jobs, and also when the pool is at `max_threads` and all its
    /// workers are busy with ordinary jobs, because one of those jobs may be the one waiting for this
    /// thread.
    void scheduleThreadOrThrow(Job job, Priority priority = {}, bool propagate_opentelemetry_tracing_context = true);
    void scheduleThreadOrThrow(DB::NamedJob job, Priority priority = {}, bool propagate_opentelemetry_tracing_context = true);

    /// Like `scheduleThreadOrThrow`, the job takes one of the `max_threads` slots and is rejected when
    /// all of them are already taken by long-lived jobs, but it may wait in the queue when the workers
    /// are only busy with ordinary jobs. This is for a thread whose creator does not rely on it having
    /// started, such as a worker of a local `ThreadPool` whose jobs are long-lived (see `setJobsAreLongLived`):
    /// the local pool keeps its jobs queued until the worker comes, so a worker delayed by a transient
    /// saturation of the global pool is not an error.
    void scheduleThreadOrQueueOrThrow(Job job, Priority priority = {}, bool propagate_opentelemetry_tracing_context = true);
    void scheduleThreadOrQueueOrThrow(DB::NamedJob job, Priority priority = {}, bool propagate_opentelemetry_tracing_context = true);

    /// Like `scheduleThreadOrQueueOrThrow`, but for a thread that is known to return after a finite
    /// time, such as a worker of a local pool whose jobs return. It does not take a slot, because it
    /// does not hold a worker forever, and it is rejected only when all
    /// the slots are already taken by long-lived jobs: then no worker would ever be free for it.
    /// Otherwise it waits in the queue for any number of such threads scheduled at the same time.
    void scheduleReturningThreadOrQueueOrThrow(Job job, Priority priority = {}, bool propagate_opentelemetry_tracing_context = true);
    void scheduleReturningThreadOrQueueOrThrow(DB::NamedJob job, Priority priority = {}, bool propagate_opentelemetry_tracing_context = true);

    /// Like `scheduleThreadOrThrow`, the job is handed a worker right away or rejected, but it is for a
    /// thread that is known to return after a finite time, such as the thread of a gRPC call or of a
    /// dictionary load. It takes no slot, so a number of such threads running at the same time do not
    /// make the slots look exhausted to `scheduleReturningThreadOrQueueOrThrow`.
    void scheduleReturningThreadOrThrow(Job job, Priority priority = {}, bool propagate_opentelemetry_tracing_context = true);
    void scheduleReturningThreadOrThrow(DB::NamedJob job, Priority priority = {}, bool propagate_opentelemetry_tracing_context = true);

    /// Wait for all currently active jobs to be done.
    /// You may call schedule and wait many times in arbitrary order.
    /// If any thread has thrown an exception, the first exception will be rethrown from this method,
    /// and the exception will be cleared.
    void wait();

    /// Same as 'wait', but gives up and returns false when the deadline is reached.
    /// Doesn't rethrow exceptions (use 'wait' method to rethrow exceptions).
    [[nodiscard]] bool waitUntil(std::chrono::steady_clock::time_point deadline);

    /// Stop accepting new jobs: further scheduling produces CANNOT_SCHEDULE_TASK, and the jobs that are
    /// already queued but have not started yet are discarded instead of being run.
    /// Jobs that are already running are neither interrupted nor waited for, call 'wait' to join them.
    void finish();

    /// Waits for all threads. Doesn't rethrow exceptions (use 'wait' method to rethrow exceptions).
    /// You should not destroy the object while calling schedule or wait methods from other threads.
    ~ThreadPoolImpl();

    /// Returns number of running and scheduled jobs.
    size_t active() const;

    /// Returns true if the pool already terminated
    /// (and any further scheduling will produce CANNOT_SCHEDULE_TASK exception)
    [[nodiscard]] bool isFinished() const;

    void setMaxThreads(size_t value);
    void setMaxFreeThreads(size_t value);
    void setQueueSize(size_t value);

    /// Declares that the jobs of this local pool occupy their workers for a long time and do not return
    /// on their own, for example the worker loops of `MergeTreeBackgroundExecutor`. Then each worker
    /// takes a slot of the global pool for its whole lifetime, so it is rejected when all of the slots
    /// are taken by other long-lived threads instead of waiting forever in the queue behind them. The
    /// workers of other local pools take no slot. Must be called before the first job is scheduled.
    void setJobsAreLongLived();

    size_t getMaxThreads() const;
    size_t getMaxFreeThreads() const;
    size_t getQueueSize() const;

    /// Adds a callback which is called in destructor after
    /// joining of all threads. The order of calling callbacks
    /// is reversed to the order of their addition.
    /// It may be useful for static thread pools to call
    /// function after joining of threads because order
    /// of destructors of global static objects and callbacks
    /// added by atexit is undefined for different translation units.
    using OnDestroyCallback = std::function<void()>;
    void addOnDestroyCallback(OnDestroyCallback && callback);

private:
    friend class GlobalThreadPool;
    /// A local pool accesses the slot counter of the global pool, see `globalRemainingThreadJobCapacity`.
    template <typename> friend class ThreadPoolImpl;

    /// The counter of the free slots of the global pool (`remaining_thread_job_capacity`).
    static std::atomic<int64_t> & globalRemainingThreadJobCapacity();

    /// The number of jobs waiting in the queue of the global pool (`queued_jobs_count`).
    static std::atomic<size_t> & globalQueuedJobs();

    mutable std::mutex mutex;
    /// A finished job frees one slot, so it wakes only one scheduler waiting for a slot.
    std::condition_variable slot_freed;
    std::condition_variable all_jobs_finished;

    /// Notified when a worker that was neither running a job nor waiting in the idle stack settles:
    /// links itself into the idle stack, takes a queued job, or leaves the pool. Only
    /// `scheduleThreadOrThrow` waits for it (see `scheduleImpl`), and only when it found no idle worker
    /// while the pool is at `max_threads`; `schedulers_waiting_for_worker` counts such waits so that the
    /// workers do not notify it for nothing.
    std::condition_variable worker_settled;
    size_t schedulers_waiting_for_worker = 0;

    Metric metric_threads;
    Metric metric_active_threads;
    Metric metric_scheduled_jobs;

    size_t max_threads;
    size_t max_free_threads;
    size_t queue_size;

    size_t scheduled_jobs = 0;
    /// Schedulers waiting for a slot. Each of them is about to add a job, so a thread that finishes a job stays for it.
    size_t waiting_schedulers = 0;

    // Originally equals to max_threads, but changes dynamically.
    // Decrements with every new thread started, increments when it finishes.
    // If positive, then more threads can be started.
    // When it comes to zero, it means that max_threads threads have already been started.
    // it can be below zero when the threadpool is shutting down
    std::atomic<int64_t> remaining_pool_capacity;

    // Increments every time a new thread joins the thread pool or a job finishes.
    // Decrements every time a task is scheduled.
    // If positive, it means that there are more threads than jobs (and some are idle).
    // If zero, it means that every thread has a job.
    // If negative, it means that we have more jobs than threads.
    std::atomic<int64_t> available_threads;

    // Number of worker slots not yet taken by jobs scheduled through `scheduleThreadOrThrow` or
    // `scheduleThreadOrQueueOrThrow`. `scheduleReturningThreadOrQueueOrThrow` only checks that it is positive.
    // Originally equals to max_threads and is adjusted by setMaxThreads together with
    // `remaining_pool_capacity`. Such a job holds its slot from the moment it is scheduled until it
    // finishes, because it occupies a worker for the whole lifetime of that worker. Once this reaches
    // zero, no further such job can ever start, so it has to be rejected instead of being queued.
    // In the global pool, an idle worker of a local pool that keeps free threads also holds a slot while
    // it is idle (see `ThreadFromThreadPool::global_slots_for_idle`), but it never takes the last one.
    std::atomic<int64_t> remaining_thread_job_capacity;

    /// The size of `jobs`, readable without `mutex`. Changed under `mutex`. In the global pool, an idle worker
    /// of a local pool does not take a slot to wait in the idle stack while it is positive, see
    /// `ThreadFromThreadPool::global_queued_jobs`.
    std::atomic<size_t> queued_jobs_count = 0;

    bool finished = false;
    bool threads_remove_themselves = true;
    /// Whether `max_free_threads` is zero. Then the idle workers of a local pool leave right away (see
    /// `ThreadFromThreadPool::returns_when_idle`). A copy of `max_free_threads == 0` that can be read
    /// without `mutex`, when a worker is created.
    std::atomic<bool> workers_return = false;
    /// Set by `setJobsAreLongLived`. The workers of such a local pool are scheduled through
    /// `scheduleThreadOrQueueOrThrow` and take a slot of the global pool; the workers of other local pools
    /// run jobs that return, and are scheduled through `scheduleReturningThreadOrQueueOrThrow`.
    std::atomic<bool> jobs_are_long_lived = false;
    const bool shutdown_on_exception = true;

    boost::heap::priority_queue<JobWithPriority,boost::heap::stable<true>> jobs;
    typename ThreadFromThreadPool::ThreadList threads;
    std::exception_ptr first_exception;
    std::stack<OnDestroyCallback> on_destroy_callbacks;

    /// Intrusive LIFO stack of idle threads for wake-up scheduling.
    /// When a new job is scheduled, the most recently idle thread is woken first.
    /// This concentrates work on fewer OS threads, improving CPU cache locality
    /// and reducing memory fragmentation from allocator per-thread caches (e.g. jemalloc tcache).
    /// See https://github.com/ClickHouse/ClickHouse/issues/10818
    ThreadFromThreadPool * idle_thread_head = nullptr; /// Oldest idle thread.
    ThreadFromThreadPool * idle_thread_tail = nullptr; /// Most recently idle thread.
    size_t idle_thread_count = 0;

    template <typename ReturnType>
    ReturnType scheduleImpl(
        DB::ThreadName name,
        Job job,
        Priority priority,
        std::optional<Int64> wait_microseconds,
        bool propagate_opentelemetry_tracing_context = true,
        bool job_occupies_thread = false,
        bool thread_job_may_queue = false,
        bool thread_job_takes_slot = true);

    /// Tries to start new threads if there are scheduled jobs and the limit `max_threads` is not reached. Must be called with the mutex locked.
    void startNewThreadsNoLock();

    /// Idle stack operations. Must be called with mutex held.
    void pushIdleThreadNoLock(ThreadFromThreadPool * thread);
    void removeIdleThreadNoLock(ThreadFromThreadPool * thread);
    ThreadFromThreadPool * popNewestIdleThreadNoLock();
    ThreadFromThreadPool * popOldestIdleThreadNoLock();
    void wakeIdleThreadNoLock(ThreadFromThreadPool * thread);

    /// Wakes the schedulers waiting on `worker_settled`, if any. Must be called with mutex held.
    void notifyWorkerSettledNoLock();

    /// Wake all threads in the idle stack and set their wakeup flags (for shutdown).
    /// Must be called with mutex held.
    void wakeUpAllIdleThreadsNoLock();

    /// Wake just enough idle threads to bring `threads.size()` down to the current
    /// limit. Preserves LIFO order for the rest of the stack. Must be called with
    /// mutex held. Used when `max_threads`/`max_free_threads` shrink: we wake the
    /// excess threads from the bottom of the stack (oldest-idle first) so the
    /// recently-active workers stay in the LIFO position they earned.
    void wakeUpExcessIdleThreadsNoLock();

    /// The number of threads to keep, up to `max_threads`: one per scheduled job or waiting scheduler, plus `max_free_threads`. Must be called with mutex held.
    size_t threadsToKeepNoLock() const;

    void finishNoLock(const std::lock_guard<std::mutex> & lock);
    void finalize();
    void onDestroy();
};

/// ThreadPool with OS threads.
using FreeThreadPool = ThreadPoolImpl<GlobalThreadType>;


/** Global ThreadPool that can be used as a singleton.
  * Why it is needed?
  *
  * Linux can create and destroy about 100 000 threads per second (quite good).
  * With simple ThreadPool (based on mutex and condvar) you can assign about 200 000 tasks per second
  * - not much difference comparing to not using a thread pool at all.
  *
  * But if you reuse OS threads instead of creating and destroying them, several benefits exist:
  * - allocator performance will usually be better due to reuse of thread local caches, especially for jemalloc:
  *   https://github.com/jemalloc/jemalloc/issues/1347
  * - address sanitizer and thread sanitizer will not fail due to global limit on number of created threads.
  * - program will work faster in gdb;
  */
class GlobalThreadPool : public FreeThreadPool, private boost::noncopyable
{
    static std::unique_ptr<GlobalThreadPool> the_instance;

    GlobalThreadPool(
        size_t max_threads_,
        size_t max_free_threads_,
        size_t queue_size_,
        bool shutdown_on_exception_,
        UInt64 global_profiler_real_time_period_ns_,
        UInt64 global_profiler_cpu_time_period_ns_);

public:
    UInt64 global_profiler_real_time_period_ns;
    UInt64 global_profiler_cpu_time_period_ns;

    static void initialize(
        size_t max_threads = 10000,
        size_t max_free_threads = 1000,
        size_t queue_size = 10000,
        UInt64 global_profiler_real_time_period_ns_ = 0,
        UInt64 global_profiler_cpu_time_period_ns_ = 0);

    static GlobalThreadPool & instance();
    static void shutdown();
};


/// State of a ThreadFromGlobalPoolImpl, shared with the running thread.
/// Non-templated so the worker entry point can live in the .cpp.
struct ThreadFromGlobalPoolState
{
    /// Should be atomic() because of possible concurrent access between
    /// assignment and joinable() check.
    std::atomic<std::thread::id> thread_id;
    Poco::Event event;
};

enum class ThreadFromGlobalPoolScheduleMode : uint8_t
{
    /// Takes a slot for a long-lived job, but may wait in the queue (`scheduleThreadOrQueueOrThrow`).
    ReserveSlot,
    /// Takes no slot, is rejected only when all of them are taken by long-lived jobs, and may wait in
    /// the queue (`scheduleReturningThreadOrQueueOrThrow`). This is the default for a `ThreadFromGlobalPool`:
    /// it lets a finite thread wait behind ordinary jobs, but does not queue it when the permanent threads
    /// hold all the workers of the global pool, because then it would never start, and its creator would
    /// wait for it (or hang in `join`) forever.
    QueueUnlessSlotsExhausted,
    /// Takes a slot for a long-lived job and a worker right away (`scheduleThreadOrThrow`).
    FailIfNoWorker,
    /// Takes no slot, but a worker right away, for a thread that returns (`scheduleReturningThreadOrThrow`).
    ReturningFailIfNoWorker,
};

/// Worker entry point implementing ThreadFromGlobalPoolImpl's constructor body.
/// Lives in the .cpp so that ThreadStatus, scope_guard and friends do not leak via this header.
void startThreadFromGlobalPool(
    DB::ThreadName name,
    std::shared_ptr<ThreadFromGlobalPoolState> state,
    std::function<void()> func,
    UInt64 global_profiler_real_time_period_ns,
    UInt64 global_profiler_cpu_time_period_ns,
    bool global_trace_collector_allowed,
    bool propagate_opentelemetry_context,
    ThreadFromGlobalPoolScheduleMode schedule_mode);


/** Looks like std::thread but allocates threads in GlobalThreadPool.
  * Also holds ThreadStatus for ClickHouse.
  *
  * NOTE: User code should use 'ThreadFromGlobalPool' declared below instead of directly using this class.
  *
  */
template <bool propagate_opentelemetry_context = true, bool global_trace_collector_allowed = true>
class ThreadFromGlobalPoolImpl : boost::noncopyable
{
public:
    ThreadFromGlobalPoolImpl() = default;

    template <typename Function, typename... Args>
    explicit ThreadFromGlobalPoolImpl(Function && func, Args &&... args)
        : ThreadFromGlobalPoolImpl(ThreadFromGlobalPoolScheduleMode::QueueUnlessSlotsExhausted, std::forward<Function>(func), std::forward<Args>(args)...)
    {
    }

    template <typename Function, typename... Args>
    explicit ThreadFromGlobalPoolImpl(ThreadFromGlobalPoolScheduleMode schedule_mode, Function && func, Args &&... args)
        : ThreadFromGlobalPoolImpl(schedule_mode, DB::NamedJob{DB::ThreadName::UNKNOWN,
            [my_func = std::forward<Function>(func),
             my_args = std::make_tuple(std::forward<Args>(args)...)]() mutable
            {
                std::apply(my_func, my_args);
            }})
    {
    }

    /// The span of the thread in the trace is named after the job, see ThreadPool::scheduleOrThrow.
    explicit ThreadFromGlobalPoolImpl(DB::NamedJob job)
        : ThreadFromGlobalPoolImpl(ThreadFromGlobalPoolScheduleMode::QueueUnlessSlotsExhausted, std::move(job))
    {
    }

    ThreadFromGlobalPoolImpl(ThreadFromGlobalPoolScheduleMode schedule_mode, DB::NamedJob job)
        : state(std::make_shared<ThreadFromGlobalPoolState>())
    {
        startThreadFromGlobalPool(
            job.name,
            state,
            std::move(job.function),
            GlobalThreadPool::instance().global_profiler_real_time_period_ns,
            GlobalThreadPool::instance().global_profiler_cpu_time_period_ns,
            global_trace_collector_allowed,
            propagate_opentelemetry_context,
            schedule_mode);
    }

    ThreadFromGlobalPoolImpl(ThreadFromGlobalPoolImpl && rhs) noexcept
    {
        *this = std::move(rhs);
    }

    ThreadFromGlobalPoolImpl & operator=(ThreadFromGlobalPoolImpl && rhs) noexcept
    {
        if (initialized())
            abort();
        state = std::move(rhs.state);
        return *this;
    }

    ~ThreadFromGlobalPoolImpl()
    {
        if (initialized())
            abort();
    }

    void join()
    {
        if (!initialized())
            abort();

        /// Thread cannot join itself.
        if (state->thread_id == std::this_thread::get_id())
            abort();

        state->event.wait();
        state.reset();
    }

    void detach()
    {
        if (!initialized())
            abort();
        state.reset();
    }

    [[nodiscard]] bool joinable() const
    {
        return initialized();
    }

    [[nodiscard]] std::thread::id get_id() const
    {
        return state ? state->thread_id.load() : std::thread::id{};
    }

protected:
    std::shared_ptr<ThreadFromGlobalPoolState> state;

    /// Internally initialized() should be used over joinable(),
    /// since it is enough to know that the thread is initialized,
    /// and ignore that fact that thread cannot join itself.
    [[nodiscard]] bool initialized() const
    {
        return static_cast<bool>(state);
    }
};

/// Schedule jobs/tasks on global thread pool without implicit passing tracing context on current thread to underlying worker as parent tracing context.
///
/// If you implement your own job/task scheduling upon global thread pool or schedules a long time running job in a infinite loop way,
/// you need to use class, or you need to use ThreadFromGlobalPool below.
///
/// See the comments of ThreadPool below to know how it works.
using ThreadFromGlobalPoolNoTracingContextPropagation = ThreadFromGlobalPoolImpl<false, true>;

/// An alias of thread that execute jobs/tasks on global thread pool by implicit passing tracing context on current thread to underlying worker as parent tracing context.
/// If jobs/tasks are directly scheduled by using APIs of this class, you need to use this class or you need to use class above.
using ThreadFromGlobalPool = ThreadFromGlobalPoolImpl<true, true>;
using ThreadFromGlobalPoolWithoutTraceCollector = ThreadFromGlobalPoolImpl<true, false>;

/// Recommended thread pool for the case when multiple thread pools are created and destroyed.
///
/// The template parameter of ThreadFromGlobalPool is set to false to disable tracing context propagation to underlying worker.
/// Because ThreadFromGlobalPool schedules a job upon GlobalThreadPool, this means there will be two workers to schedule a job in 'ThreadPool',
/// one is at GlobalThreadPool level, the other is at ThreadPool level, so tracing context will be initialized on the same thread twice.
///
/// Once the worker on ThreadPool gains the control of execution, it won't return until it's shutdown,
/// which means the tracing context initialized at underlying worker level won't be deleted for a very long time.
/// This would cause wrong context for further jobs scheduled in ThreadPool.
///
/// To make sure the tracing context is correctly propagated, we explicitly disable context propagation(including initialization and de-initialization) at underlying worker level.
///
using ThreadPool = ThreadPoolImpl<ThreadFromGlobalPoolNoTracingContextPropagation>;

/// Declares that the current thread does not wait for the threads of the global pool that it schedules
/// while this object exists. A worker of the global pool that holds no slot is normally not counted on to
/// free up for a queued thread that it schedules itself, because it may be waiting for that thread, so such
/// a thread is rejected when the scheduling worker is the last one not held by long-lived threads. This
/// object lifts that restriction for a worker that is about to return or to move on to other work, such as
/// a worker of `AsyncLoader` that hands its pool over to a worker of another pool after its job finished.
class CurrentThreadDoesNotWaitForScheduledThreads : private boost::noncopyable
{
public:
    CurrentThreadDoesNotWaitForScheduledThreads();
    ~CurrentThreadDoesNotWaitForScheduledThreads();

private:
    bool previous_value;
};

/// Enables fault injections globally for all thread pools
class CannotAllocateThreadFaultInjector
{
    std::atomic_bool enabled = false;
    std::mutex mutex;
    pcg64_fast rndgen;
    std::optional<std::bernoulli_distribution> random;

    static thread_local bool block_fault_injections;

    static CannotAllocateThreadFaultInjector & instance();
public:
    static void setFaultProbability(double probability);
    static bool injectFault();

    static scope_guard blockFaultInjections();
};
