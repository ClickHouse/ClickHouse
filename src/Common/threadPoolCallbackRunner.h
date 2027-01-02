#pragma once

#include <Common/VectorWithMemoryTracking.h>
#include <algorithm>
#include <Common/Exception.h>
#include <Common/ServerOwnedMemory.h>
#include <Common/ThreadPool.h>
#include <Common/scope_guard_safe.h>
#include <Common/ThreadGroupSwitcher.h>
#include <exception>
#include <future>
#include <type_traits>

namespace DB
{

namespace ErrorCodes
{
extern const int LOGICAL_ERROR;
extern const int CANNOT_SCHEDULE_TASK;
}

enum class ThreadName : uint8_t;

/// High-order function to run callbacks (functions with 'void()' signature) somewhere asynchronously.
template <typename Result, typename Callback = std::function<Result()>>
using ThreadPoolCallbackRunnerUnsafe = std::function<std::future<Result>(Callback &&, Priority)>;

/// NOTE When using ThreadPoolCallbackRunnerUnsafe you MUST ensure that all async tasks are finished
/// before any objects they may use are destroyed.
/// A common mistake is capturing some local objects in lambda and passing it to the runner.
/// In case of exception, these local objects will be destroyed before scheduled tasks are finished.

namespace detail
{

/// Runnable wrapper around a callback and its std::promise, used by threadPoolCallbackRunnerUnsafe.
///
/// Unlike a bare std::packaged_task, this satisfies the promise from its own destructor when the
/// task was never run (dropped on shutdown, or on a synchronous scheduleOrThrowOnError throw).
/// A bare packaged_task left unrun stores a broken-promise std::future_error, a std::logic_error
/// reported as a LOGICAL_ERROR that aborts the server; storing a DB::Exception instead lets the
/// waiter observe an ordinary catchable error from future.get().
template <typename Result, typename Callback>
struct CallbackRunnerTask
{
    std::promise<Result> promise;
    ThreadGroupPtr thread_group;
    Callback callback;
    ThreadName thread_name;
    bool was_run = false;

    /// The query thread allocates the promise state and the pool thread may free it after detaching, so it is the server's.
    CallbackRunnerTask(ThreadGroupPtr thread_group_, ThreadName thread_name_, Callback && callback_)
        : promise(std::allocator_arg, ServerOwnedAllocator<char>{})
        , thread_group(std::move(thread_group_))
        , callback(std::move(callback_))
        , thread_name(thread_name_)
    {
    }

    void run()
    {
        was_run = true;
        try
        {
            if constexpr (std::is_void_v<Result>)
            {
                {
                    ThreadGroupSwitcher switcher(std::move(thread_group), thread_name);
                    SCOPE_EXIT_SAFE({ [[maybe_unused]] auto tmp = std::move(callback); });
                    callback();
                }
                /// The ThreadGroupSwitcher (which took the task's group reference) is destroyed and the callback
                /// released before satisfying the promise: otherwise the waiter could race with the detaching
                /// thread, or end the query and free what the group's trackers point to.
                promise.set_value();
            }
            else
            {
                std::optional<Result> res;
                {
                    ThreadGroupSwitcher switcher(std::move(thread_group), thread_name);
                    SCOPE_EXIT_SAFE({ [[maybe_unused]] auto tmp = std::move(callback); });
                    res.emplace(callback());
                }
                promise.set_value(std::move(*res));
            }
        }
        catch (...)
        {
            promise.set_exception(std::current_exception());
        }
    }

    ~CallbackRunnerTask()
    {
        if (was_run)
            return;

        /// Release the callback (under the task's thread group) and the group reference BEFORE satisfying the
        /// promise, so a woken waiter cannot tear down state they reference (same ordering as run()).
        /// When scheduleOrThrowOnError() throws synchronously, this destructor runs during stack
        /// unwinding on the SCHEDULING thread, which is usually a query thread already attached to its
        /// own group; only then allow borrowing it (the switcher saves and restores that group, instead
        /// of the LOGICAL_ERROR that would abort debug/sanitizer builds). A drop that is not an unwind
        /// (e.g. shutdown drain) runs on a group-less pool worker and must keep asserting.
        {
            ThreadGroupSwitcher switcher(std::move(thread_group), thread_name, /*allow_existing_group=*/ std::uncaught_exceptions() > 0);
            SCOPE_EXIT_SAFE({ [[maybe_unused]] auto released = std::move(callback); });
        }

        /// Satisfy the promise with a DB::Exception instead of a broken-promise std::future_error.
        /// Build the exception_ptr first: constructing the DB::Exception may itself throw (bad_alloc
        /// under shutdown pressure); if it does, fall back to the in-flight exception so the promise is
        /// never left unset (which would recreate the very future_error this class prevents).
        std::exception_ptr eptr;
        try
        {
            eptr = std::make_exception_ptr(
                Exception(ErrorCodes::CANNOT_SCHEDULE_TASK, "Task was dropped before execution (thread pool is shutting down)"));
        }
        catch (...)
        {
            eptr = std::current_exception();
        }

        try
        {
            promise.set_exception(eptr);
        }
        catch (...) // NOLINT(bugprone-empty-catch)
        {
            /// Ok: set_exception throws only if the promise is already satisfied, impossible here
            /// because run() (the only other writer) sets was_run first.
        }
    }
};

}

/// Creates CallbackRunner that runs every callback with 'pool->scheduleOrThrowOnError()'.
template <typename Result, typename Callback = std::function<Result()>>
ThreadPoolCallbackRunnerUnsafe<Result, Callback> threadPoolCallbackRunnerUnsafe(ThreadPool & pool, ThreadName thread_name)
{
    return [my_pool = &pool, thread_name](Callback && callback, Priority priority) mutable -> std::future<Result>
    {
        /// Since it is a wrapper for a task that will be reused for each task
        /// we need to obtain ThreadGroup here not during creating the task wrapper,
        /// otherwise the accounting will be incorrect
        auto thread_group = getCurrentThreadGroup();

        /// The pool thread frees the task after detaching from the query, so it is the server's.
        using Task = detail::CallbackRunnerTask<Result, Callback>;
        auto task = std::allocate_shared<Task>(ServerOwnedAllocator<Task>{}, std::move(thread_group), thread_name, std::move(callback));

        auto future = task->promise.get_future();

        /// Note: calling method scheduleOrThrowOnError in intentional, because we don't want to throw exceptions
        /// in critical places where this callback runner is used (e.g. loading or deletion of parts)
        my_pool->scheduleOrThrowOnError(NamedJob{thread_name, makeServerOwnedJob([my_task = std::move(task)]{ my_task->run(); })}, priority);

        return future;
    };
}

template <typename Result, typename T>
std::future<Result> scheduleFromThreadPoolUnsafe(T && task, ThreadPool & pool, ThreadName thread_name, Priority priority = {})
{
    /// The runner owns its callback, so it takes the decayed type: an lvalue task is copied, an rvalue task is moved.
    using Callback = std::decay_t<T>;
    auto schedule = threadPoolCallbackRunnerUnsafe<Result, Callback>(pool, thread_name);
    return schedule(Callback(std::forward<T>(task)), priority);
}

/// ============================================================================
/// CRITICAL SAFETY WARNING: DO NOT CAPTURE LOCAL VARIABLES BY REFERENCE!
/// ============================================================================
///
/// Even though the destructor calls waitForAllToFinish(), exceptions during
/// the enqueue loop can cause stack unwinding BEFORE the wait, resulting in
/// stack-use-after-scope bugs when tasks access destroyed variables.
///
/// WRONG:  runner.enqueueAndKeepTrack([&my_lambda, ...] { my_lambda(); });
/// RIGHT:  runner.enqueueAndKeepTrack([my_lambda, ...] { my_lambda(); });
///
/// WRONG:  runner.enqueueAndKeepTrack([&] { ... });  // captures everything by ref!
/// RIGHT:  runner.enqueueAndKeepTrack([this, var1, var2] { ... });
///
/// For mutexes, use shared ownership:
/// WRONG:  std::mutex m; runner.enqueueAndKeepTrack([&m] { ... });
/// RIGHT:  auto m = std::make_shared<std::mutex>(); runner.enqueueAndKeepTrack([m] { ... });
///
///
template <typename Result, typename PoolT = ThreadPool, typename Callback = std::function<Result()>>
class ThreadPoolCallbackRunnerLocal final
{
    enum TaskState
    {
        SCHEDULED = 0,
        RUNNING = 1,
        FINISHED = 2,
        CANCELLED = 3,
    };

public:
    struct Task
    {
        std::future<Result> future;
        std::atomic<TaskState> state = SCHEDULED;
    };

private:
    static_assert(
        !std::is_same_v<PoolT, GlobalThreadPool>,
        "Scheduling tasks directly on GlobalThreadPool is not allowed because it doesn't set up CurrentThread. Create a new ThreadPool "
        "(local or in SharedThreadPools.h) or use ThreadFromGlobalPool.");

    /// What a job needs, in one server-owned block.
    struct JobState
    {
        std::shared_ptr<Task> task;
        ThreadGroupPtr thread_group;
        Callback callback;
        ThreadName thread_name{};
        std::promise<Result> promise{std::allocator_arg, ServerOwnedAllocator<char>{}};
        bool was_run = false;

        ~JobState()
        {
            if (was_run)
                return;

            /// Not run (cancelled, dropped by the pool, or not scheduled): what the callback captured is the query's, so
            /// release it there, unless the thread has no `ThreadStatus` to attach. Then satisfy the promise with an
            /// ordinary error instead of leaving it broken, like `CallbackRunnerTask` does.
            if (thread_group && hasThreadStatus())
            {
                ThreadGroupSwitcher switcher(std::move(thread_group), thread_name, /*allow_existing_group=*/ true);
                callback = {};
            }
            callback = {};

            /// If making the exception throws, store that one, so that the promise is never left broken.
            std::exception_ptr eptr;
            try
            {
                eptr = std::make_exception_ptr(
                    Exception(ErrorCodes::CANNOT_SCHEDULE_TASK, "Task was dropped before execution (thread pool is shutting down)"));
            }
            catch (...)
            {
                eptr = std::current_exception();
            }

            try
            {
                promise.set_exception(eptr);
            }
            catch (...) // NOLINT(bugprone-empty-catch)
            {
                /// Ok: the promise was already satisfied, when scheduling failed.
            }
        }
    };

    PoolT & pool;
    ThreadName thread_name{};

    /// NOTE It will leak for a global object with long lifetime
    std::vector<std::shared_ptr<Task>> tasks;

    void cancelScheduledTasks()
    {
        for (auto & task : tasks)
        {
            TaskState expected = SCHEDULED;
            task->state.compare_exchange_strong(expected, CANCELLED);
        }
    }

    /// Set promise result for non-void callbacks
    template <typename Function, typename FunctionResult>
    static void executeCallback(std::promise<FunctionResult> & promise, Function && callback, ThreadGroupPtr thread_group, ThreadName thread_name)
    {
        /// Release callback before setting value to the promise to avoid
        /// destruction of captured resources after waitForAllToFinish returns.
        try
        {
            FunctionResult res;
            {
                ThreadGroupSwitcher switcher(std::move(thread_group), thread_name);
                /// Also when it throws: what it captured is the query's.
                SCOPE_EXIT_SAFE({ callback = {}; });
                res = callback();
            }
            promise.set_value(std::move(res));
        }
        catch (...)
        {
            promise.set_exception(std::current_exception());
        }
    }

    /// Set promise result for void callbacks
    template <typename Function>
    static void executeCallback(std::promise<void> & promise, Function && callback, ThreadGroupPtr thread_group, ThreadName thread_name)
    {
        /// Release callback before setting value to the promise to avoid
        /// destruction of captured resources after waitForAllToFinish returns.
        try
        {
            {
                ThreadGroupSwitcher switcher(std::move(thread_group), thread_name);
                /// Also when it throws: what it captured is the query's.
                SCOPE_EXIT_SAFE({ callback = {}; });
                callback();
            }
            promise.set_value();
        }
        catch (...)
        {
            promise.set_exception(std::current_exception());
        }
    }

public:
    ThreadPoolCallbackRunnerLocal(PoolT & pool_, ThreadName thread_name_)
        : pool(pool_)
        , thread_name(thread_name_)
    {
    }

    ~ThreadPoolCallbackRunnerLocal()
    {
        cancelScheduledTasks();
        waitForAllToFinish();
    }

    /// Deleted overload: Catch std::ref() and std::reference_wrapper usage at compile-time
    template <typename Fn>
    [[nodiscard]] std::shared_ptr<Task> enqueueAndGiveOwnership(
        std::reference_wrapper<Fn> callback,
        Priority priority = {},
        std::optional<Int64> wait_microseconds = {}) = delete;
    // If you hit this error, you're passing std::ref(lambda) or capturing by reference.
    // Change [&my_lambda] to [my_lambda] (capture by value).
    //
    // Note: This only catches std::reference_wrapper. It does NOT catch all reference
    // captures (e.g., [&local_var]). Use clang-tidy or code review for complete coverage.

    /// Adds a new task to the pool and returns it
    /// You are responsible for handling it from now on, checking its status and so on. You must implement your own waitForAllToFinish* equivalent
    /// You must ensure that all returned tasks are waited upon (i.e., their futures are completed) before the ThreadPool is destroyed.
    /// Otherwise, the task's lambda may reference a destroyed pool state, leading to undefined behavior.
    [[nodiscard]] std::shared_ptr<Task> enqueueAndGiveOwnership(Callback && callback, Priority priority = {}, std::optional<Int64> wait_microseconds = {})
    {
        /// The pool thread may free these after detaching from the query, so they are the server's.
        auto task = std::allocate_shared<Task>(ServerOwnedAllocator<Task>{});
        auto state = std::allocate_shared<JobState>(ServerOwnedAllocator<JobState>{}, task, getCurrentThreadGroup(), std::move(callback), thread_name);
        task->future = state->promise.get_future();

        auto task_func = makeServerOwnedJob([state]
        {
            auto & task_state = state->task->state;
            TaskState expected = SCHEDULED;
            if (!task_state.compare_exchange_strong(expected, RUNNING))
            {
                if (expected == CANCELLED)
                    return;
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected state {} when running a task in {}", expected, state->thread_name);
            }
            state->was_run = true;

            SCOPE_EXIT_SAFE(
            {
                expected = RUNNING;
                if (!task_state.compare_exchange_strong(expected, FINISHED))
                    throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected state {} when finishing a task in {}", expected, state->thread_name);
            });

            executeCallback(state->promise, std::move(state->callback), std::move(state->thread_group), state->thread_name);
        });

        try
        {
            /// Note: calling method scheduleOrThrowOnError in intentional, because we don't want to throw exceptions
            /// in critical places where this callback runner is used (e.g. loading or deletion of parts)
            if (wait_microseconds)
                pool.scheduleOrThrow(NamedJob{thread_name, std::move(task_func)}, priority, *wait_microseconds);
            else
                pool.scheduleOrThrowOnError(NamedJob{thread_name, std::move(task_func)}, priority);
        }
        catch (...)
        {
            state->promise.set_exception(std::current_exception());
            throw;
        }

        return task;
    }

    /// Reserve tracking capacity up front. With enough capacity reserved for every
    /// enqueueAndKeepTrack call, the internal emplace_back cannot reallocate (and moving a
    /// shared_ptr is noexcept), so enqueueAndKeepTrack can only throw from scheduling itself,
    /// before the task is accepted by the pool. That lets callers safely run a task inline on
    /// failure without risking a scheduled-but-untracked duplicate.
    void reserve(size_t n) { tasks.reserve(n); }

    void enqueueAndKeepTrack(Callback && callback, Priority priority = {}, std::optional<Int64> wait_microseconds = {})
    {
        /// Grow before scheduling: a task the pool accepted has to be tracked, so that it is waited for.
        if (tasks.size() == tasks.capacity())
            tasks.reserve(std::max<size_t>(1, tasks.size() * 2));
        tasks.emplace_back(enqueueAndGiveOwnership(std::move(callback), priority, wait_microseconds));
    }

    static void waitForAllToFinish(std::vector<std::shared_ptr<Task>> & tasks)
    {
        for (const auto & task : tasks)
        {
            TaskState state = task->state;
            /// It can be cancelled only when waiting in dtor
            if (state == CANCELLED)
                continue;
            if (task->future.valid())
                task->future.wait();
        }
    }

    void waitForAllToFinish() { waitForAllToFinish(tasks); }

    static void waitForAllToFinishAndRethrowFirstError(std::vector<std::shared_ptr<Task>> & tasks)
    {
        waitForAllToFinish(tasks);

        for (auto & task : tasks)
        {
            /// task->future may be invalid if waitForAllToFinishAndRethrowFirstError() is called multiple times
            /// and previous call has already rethrown the exception and has not cleared tasks.
            if (task->future.valid())
                task->future.get();
        }

        tasks.clear();
    }

    void waitForAllToFinishAndRethrowFirstError() { waitForAllToFinishAndRethrowFirstError(tasks); }

    /// Cancel the tasks that have not started yet, wait for the started ones and rethrow the first error.
    /// Useful when the caller also does the work itself (e.g. takes work items from a shared counter until
    /// there are none left): when the pool is busy, it should not wait for the tasks to be picked up
    /// only to find nothing to do.
    void cancelScheduledAndWaitForStartedAndRethrowFirstError()
    {
        cancelScheduledTasks();
        waitForAllToFinish(tasks);

        for (auto & task : tasks)
        {
            /// The future of a cancelled task is never set.
            if (task->state != CANCELLED && task->future.valid())
                task->future.get();
        }

        tasks.clear();
    }
};

class ShutdownHelper;

/// Has a task queue and a set of threads from ThreadPool.
/// Per-task overhead is lower than in ThreadPool because ThreadGroup is not switched, stack trace is
/// not propagated, etc.
/// ThreadPool is ok for maybe thousands of tasks per second.
/// ThreadPoolCallbackRunnerFast is ok for maybe tens of thousands.
/// (For hundreds of thousands you'd want a faster queue and some tricks to avoid doing FUTEX_WAKE a lot.
///  But more importantly you'd want to reconsider the design to avoid having such small tasks.)
class ThreadPoolCallbackRunnerFast
{
public:
    enum class Mode
    {
        /// Normal mode, tasks are queued and ran by a thread pool.
        ThreadPool,
        /// Tasks can be enqueued, but there's no thread pool to pick them up.
        /// You have to call runTaskInline() to run them.
        Manual,
        /// operator() will throw.
        Disabled,
    };

    ThreadPoolCallbackRunnerFast();

    void initManual()
    {
        mode = Mode::Manual;
    }

    void initThreadPool(ThreadPool & pool_, size_t max_threads_, ThreadName thread_name_, ThreadGroupPtr thread_group_);

    /// Manual or Disabled.
    explicit ThreadPoolCallbackRunnerFast(Mode mode_);

    ~ThreadPoolCallbackRunnerFast();

    void shutdown();

    void operator()(std::function<void()> f);

    /// Like `operator()`, but a full pool is not an error.
    /// Returns false, and does not keep `f`, if no thread can run it.
    bool trySchedule(std::function<void()> f);

    void bulkSchedule(VectorWithMemoryTracking<std::function<void()>> fs);

    /// Returns true if a task was run, false if queue is empty.
    bool runTaskInline();

    Mode getMode() const { return mode; }
    size_t getMaxThreads() const { return mode == Mode::ThreadPool ? max_threads : 0; }
    bool isDisabled() const { return mode == Mode::Disabled; }
    bool isManual() const { return mode == Mode::Manual; }

    bool isIdle() const { return active_tasks.load(std::memory_order_relaxed) == 0; }

private:
    /// Stop thread if it had nothing to do for this long.
    static constexpr UInt64 THREAD_IDLE_TIMEOUT_NS = 3'000'000; // 3 ms

    Mode mode = Mode::Disabled;
    ThreadPool * pool = nullptr;
    size_t max_threads = 0;
    ThreadName thread_name{};
    ThreadGroupPtr thread_group;

    std::mutex mutex;
    size_t threads = 0;
    bool shutdown_requested = false;
    /// Held by the workers that run. `threads` also counts the ones still in the pool's queue.
    std::shared_ptr<ShutdownHelper> alive;

    std::deque<std::function<void()>> queue;

    /// Queue size + busy threads. If zero, the thread pool is idle.
    /// In particular, consider a self-sustaining graph of tasks: some initial tasks are scheduled
    /// from the outside, then all new tasks are scheduled only from other tasks (running in this
    /// same ThreadPoolCallbackRunnerFast). If active_tasks becomes zero, it's guaranteed that the
    /// whole graph is complete, and no new tasks will appear unless scheduled from the outside.
    std::atomic<size_t> active_tasks;

#ifdef OS_LINUX
    /// Use futex when available. It's faster than condition_variable, especially on the enqueue side.
    std::atomic<UInt32> queue_size {0};
#else
    std::condition_variable queue_cv;
#endif

    /// We dynamically start more threads when queue grows and stop idle threads after a timeout.
    ///
    /// Interestingly, this is required for correctness, not just performance.
    /// If we kept max_threads threads at all times, we may deadlock because the "threads" that we
    /// schedule on ThreadPool are not necessarily running, they may be sitting in ThreadPool's
    /// queue, blocking other "threads" from running. E.g. this may happen:
    ///  1. Iceberg reader creates many parquet readers, and their ThreadPoolCallbackRunnerFast(s)
    ///     occupy all slots in the shared ThreadPool (getFormatParsingThreadPool()).
    ///  2. Iceberg reader creates some more parquet readers for positional deletes, using separate
    ///     ThreadPoolCallbackRunnerFast-s (because the ones from above are mildly inconvenient to
    ///     propagate to that code site). Those ThreadPoolCallbackRunnerFast-s make
    ///     pool->scheduleOrThrowOnError calls, but ThreadPool just adds them to queue, no actual
    ///     ThreadPoolCallbackRunnerFast::threadFunction()-s are started.
    ///  3. The readers from step 2 are stuck because their ThreadPoolCallbackRunnerFast-s have no
    ///     threads. The readers from step 1 are idle but not destroyed (keep occupying threads)
    ///     because the iceberg reader is waiting for positional deletes to be read (by readers
    ///     from step 2). We're stuck.
    void startMoreThreadsIfNeeded(size_t active_tasks_, std::unique_lock<std::mutex> &);

    NamedJob makeWorkerJob();
    void threadFunction();
};

/// Usage:
///
/// struct Foo
/// {
///     std::shared_ptr<ShutdownHelper> shutdown = std::make_shared<ShutdownHelper>();
///
///     ~Foo()
///     {
///         shutdown->shutdown();
///
///         // No running background tasks remain.
///         // Some tasks may be left in thread pool queues; these tasks will detect
///         // shutdown and return early without accessing `this`.
///     }
///
///     void someBackgroundTask(std::shared_ptr<ShutdownHelper> shutdown_)
///     {
///         // Using a copy of the shared_ptr, can't use this->shutdown here as `this` might already
///         // be destroyed.
///         std::shared_lock shutdown_lock(*shutdown_, std::try_to_lock);
///         if (!shutdown_lock.owns_lock())
///             return; // shutdown was requested, `this` may be destroyed
///
///         // `this` is safe to access as long as `shutdown_lock` is held.
///     }
/// }
///
/// Fun fact: ShutdownHelper can almost be replaced with SharedMutex.
/// Background tasks would do try_lock_shared(). Shutdown would do lock() and never unlock.
/// Alas, SharedMutex::try_lock_shared() is allowed to spuriously fail, so this doesn't work.
class ShutdownHelper
{
public:
    bool try_lock_shared();
    void unlock_shared();

    /// For re-checking in the middle of long-running operation while already holding a lock.
    bool shutdown_requested();

    /// Returns false if shutdown was already requested before.
    bool begin_shutdown();
    void wait_shutdown();

    /// Equivalent to `begin_shutdown(); end_shutdown();`. Ok to call multiple times.
    void shutdown();

private:
    /// `1ll`, not `1l`: the constants are `Int64` and the shifts go well past 31, but `long` is
    /// only 64 bits wide on LP64 platforms - on an LLP64 one it is 32, and shifting a 32-bit type
    /// that far is undefined behaviour rather than merely a truncated constant.
    static constexpr Int64 SHUTDOWN_START = 1ll << 42; // shutdown requested
    static constexpr Int64 SHUTDOWN_END = 1ll << 52; // no shared locks remain

    /// If >= SHUTDOWN_START, no new try_lock_shared() calls will succeed.
    /// Whoever changes the value to exactly SHUTDOWN_START (i.e. shutdown requested, no shared locks)
    /// must then add SHUTDOWN_END to it.
    /// Note that SHUTDOWN_END might be added multiple times because of benign race conditions.
    std::atomic<Int64> val {0};
    std::mutex mutex;
    std::condition_variable cv;
};

extern template ThreadPoolCallbackRunnerUnsafe<void> threadPoolCallbackRunnerUnsafe<void>(ThreadPool & thread_pool, ThreadName thread_name);
extern template class ThreadPoolCallbackRunnerLocal<void>;

}
