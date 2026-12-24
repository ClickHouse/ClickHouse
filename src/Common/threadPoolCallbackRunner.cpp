#include <Common/setThreadName.h>
#include <Common/CurrentThread.h>
#include <Common/Stopwatch.h>
#include <Common/threadPoolCallbackRunner.h>

#include <Common/futex.h>

#include <shared_mutex>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

ThreadPoolCallbackRunnerFast::ThreadPoolCallbackRunnerFast() = default;

void ThreadPoolCallbackRunnerFast::initThreadPool(ThreadPool & pool_, size_t max_threads_, ThreadName thread_name_, ThreadGroupPtr thread_group_)
{
    chassert(!pool);
    mode = Mode::ThreadPool;
    pool = &pool_;
    max_threads = max_threads_;
    thread_name = thread_name_;
    thread_group = thread_group_;
    alive = makeServerOwned<ShutdownHelper>();
}

ThreadPoolCallbackRunnerFast::ThreadPoolCallbackRunnerFast(Mode mode_) : mode(mode_)
{
    chassert(mode != Mode::ThreadPool);
}

ThreadPoolCallbackRunnerFast::~ThreadPoolCallbackRunnerFast()
{
    shutdown();
}

void ThreadPoolCallbackRunnerFast::shutdown()
{
    /// May be called multiple times.
    std::unique_lock lock(mutex);
    shutdown_requested = true;
#ifdef OS_LINUX
    const UInt32 a_lot = UINT32_MAX / 4;
    queue_size += a_lot;
    futexWake(&queue_size, a_lot);
#else
    queue_cv.notify_all();
#endif
    lock.unlock();

    /// The workers still in the pool's queue find the shutdown when they start and do not touch `this`.
    if (alive)
        alive->shutdown();

    lock.lock();
    if (mode == Mode::ThreadPool)
        chassert(active_tasks.load() == queue.size());
}

NamedJob ThreadPoolCallbackRunnerFast::makeWorkerJob()
{
    return NamedJob{thread_name, makeServerOwnedJob([this, alive_ = alive]
    {
        std::shared_lock lock(*alive_, std::try_to_lock);
        if (lock.owns_lock())
            threadFunction();
    })};
}

void ThreadPoolCallbackRunnerFast::startMoreThreadsIfNeeded(size_t active_tasks_, std::unique_lock<std::mutex> &)
{
    while (threads < max_threads && threads < active_tasks_ && !shutdown_requested)
    {
        pool->scheduleOrThrow(makeWorkerJob());
        ++threads; // only if scheduleOrThrow didn't throw
    }
}

void ThreadPoolCallbackRunnerFast::operator()(std::function<void()> f)
{
    if (mode == Mode::Disabled)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Thread pool runner is not initialized");

    size_t active_tasks_ = 1 + active_tasks.fetch_add(1, std::memory_order_relaxed);

    {
        std::unique_lock lock(mutex);
        queue.push_back(std::move(f));

        try
        {
            startMoreThreadsIfNeeded(active_tasks_, lock);
        }
        catch (...)
        {
            /// Keep `queue` consistent with `queue_size` (as in `bulkSchedule`): the task must not
            /// stay in the queue with no ticket for it, and the caller expects a task it failed to
            /// schedule not to run.
            queue.pop_back();
            active_tasks.fetch_sub(1, std::memory_order_relaxed);
            throw;
        }
    }

    if (mode == Mode::ThreadPool)
    {
#ifdef OS_LINUX
        UInt32 prev_size = queue_size.fetch_add(1, std::memory_order_release);
        if (prev_size < max_threads)
            futexWake(&queue_size, 1);
#else
        queue_cv.notify_one();
#endif
    }
}

bool ThreadPoolCallbackRunnerFast::trySchedule(std::function<void()> f)
{
    if (mode == Mode::Disabled)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Thread pool runner is not initialized");

    {
        std::unique_lock lock(mutex);
        queue.push_back(std::move(f));
        size_t active_tasks_ = 1 + active_tasks.fetch_add(1, std::memory_order_relaxed);

        if (mode == Mode::ThreadPool)
        {
            try
            {
                while (threads < max_threads && threads < active_tasks_ && !shutdown_requested)
                {
                    if (!pool->trySchedule(makeWorkerJob()))
                        break;
                    ++threads;
                }
            }
            catch (...)
            {
                /// Same as in `operator()`.
                queue.pop_back();
                active_tasks.fetch_sub(1, std::memory_order_relaxed);
                throw;
            }

            if (threads == 0)
            {
                queue.pop_back();
                active_tasks.fetch_sub(1, std::memory_order_relaxed);
                return false;
            }
        }
    }

    if (mode == Mode::ThreadPool)
    {
#ifdef OS_LINUX
        UInt32 prev_size = queue_size.fetch_add(1, std::memory_order_release);
        if (prev_size < max_threads)
            futexWake(&queue_size, 1);
#else
        queue_cv.notify_one();
#endif
    }

    return true;
}

void ThreadPoolCallbackRunnerFast::bulkSchedule(VectorWithMemoryTracking<std::function<void()>> fs)
{
    if (fs.empty())
        return;

    if (mode == Mode::Disabled)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Thread pool runner is not initialized");

    size_t n = fs.size();
    size_t active_tasks_ = n + active_tasks.fetch_add(n, std::memory_order_relaxed);

    {
        std::unique_lock lock(mutex);
        queue.insert(queue.end(), std::move_iterator(fs.begin()), std::move_iterator(fs.end()));

        try
        {
            startMoreThreadsIfNeeded(active_tasks_, lock);
        }
        catch (...)
        {
            /// Keep `queue` consistent with `queue_size`.
            queue.erase(queue.end() - n, queue.end());
            active_tasks.fetch_sub(n, std::memory_order_relaxed);
            throw;
        }
    }

    if (mode == Mode::ThreadPool)
    {
#ifdef OS_LINUX
        UInt32 prev_size = queue_size.fetch_add(static_cast<UInt32>(n), std::memory_order_release);
        if (prev_size < max_threads)
            futexWake(&queue_size, static_cast<int>(n));
#else
        if (n < 4)
            for (size_t i = 0; i < n; ++i)
                queue_cv.notify_one();
        else
            queue_cv.notify_all();
#endif
    }
}

bool ThreadPoolCallbackRunnerFast::runTaskInline()
{
    std::function<void()> f;
    {
        std::unique_lock lock(mutex);
        if (queue.empty())
            return false;
        f = std::move(queue.front());
        queue.pop_front();
    }
    f();
    active_tasks.fetch_sub(1, std::memory_order_relaxed);
    return true;
}

void ThreadPoolCallbackRunnerFast::threadFunction()
{
    std::optional<ThreadGroupSwitcher> switcher;
    switcher.emplace(thread_group, thread_name);

    while (true)
    {
        bool timed_out = false;

#ifdef OS_LINUX
        /// One deadline per idle period: wake-ups that leave the queue empty (e.g. signals) do not extend it.
        UInt64 idle_deadline_ns = 0;
        UInt32 x = queue_size.load(std::memory_order_relaxed);
        while (true)
        {
            if (x == 0)
            {
                const UInt64 now_ns = clock_gettime_ns(CLOCK_MONOTONIC);
                if (idle_deadline_ns == 0)
                    idle_deadline_ns = now_ns + THREAD_IDLE_TIMEOUT_NS;
                else if (now_ns >= idle_deadline_ns)
                {
                    timed_out = true;
                    break;
                }

                futexTimedWait(&queue_size, 0, idle_deadline_ns - now_ns);
                x = queue_size.load(std::memory_order_relaxed);
            }
            else if (queue_size.compare_exchange_weak(
                        x, x - 1, std::memory_order_acquire, std::memory_order_relaxed))
                break;
        }
#endif

        std::function<void()> f;
        {
            std::unique_lock lock(mutex);

#ifdef OS_LINUX
            /// Important to never stop the last thread if queue is not empty (checked under the
            /// same `lock` as decrementing `threads`). Otherwise we'll deadlock like this:
            ///  0. `threads` == 1, queue is empty.
            ///  1. The worker thread times out; it didn't lock mutex or decrement `threads` yet.
            ///  2. A manager thread enqueues a task. It sees active_tasks == 1 and `threads` == 1,
            ///     so it doesn't start another thread.
            ///  3. The worker thread exits.
            ///  4. There are no threads, but the queue is not empty, oops.
            if (timed_out && !queue.empty() && !shutdown_requested)
                /// We can't just proceed to `queue.pop_front()` here because we haven't
                /// decremented queue_size.
                continue;
#else
            timed_out = !queue_cv.wait_for(
                lock, std::chrono::nanoseconds(THREAD_IDLE_TIMEOUT_NS),
                [&] { return shutdown_requested || !queue.empty(); });
#endif

            if (shutdown_requested || timed_out)
            {
                /// Important that we destroy the `ThreadGroupSwitcher` before `shutdown()` returns.
                /// Otherwise ~ThreadGroupSwitcher may access global Context after the query is
                /// finished, which may race with mutating Context (specifically, Settings) at the
                /// start of next query.
                switcher.reset();

                threads -= 1;

                return;
            }

            chassert(!queue.empty());

            f = std::move(queue.front());
            queue.pop_front();
        }

        try
        {
            f();

            CurrentThread::updatePerformanceCountersIfNeeded();
        }
        catch (...)
        {
            tryLogCurrentException("FastThreadPool");
            chassert(false);
        }

        active_tasks.fetch_sub(1, std::memory_order_relaxed);
    }

    chassert(false);
}

bool ShutdownHelper::try_lock_shared()
{
    Int64 n = val.fetch_add(1, std::memory_order_acquire) + 1;
    chassert(n != SHUTDOWN_START);
    if (n >= SHUTDOWN_START)
    {
        unlock_shared();
        return false;
    }
    return true;
}

void ShutdownHelper::unlock_shared()
{
    Int64 n = val.fetch_sub(1, std::memory_order_release) - 1;
    chassert(n >= 0);
    if (n == SHUTDOWN_START)
    {
        /// We're the last completed task. Add SHUTDOWN_END to indicate that no further waiting
        /// or cv notifying is needed, even though `val` can get briefly bumped up and down by
        /// unsuccessful try_lock_shared() calls.
        val.fetch_add(SHUTDOWN_END);
        {
            /// Lock and unlock the mutex. This may look weird, but this is usually (always?)
            /// required to avoid race conditions when combining condition_variable with atomics.
            ///
            /// In this case, the prevented race condition is:
            ///  1. unlock_shared() sees n == SHUTDOWN_START,
            ///  2. shutdown thread enters cv.wait(lock, [&] { return val.load() >= SHUTDOWN_END; });
            ///     the callback does val.load(), gets SHUTDOWN_START, and is about
            ///     to return false; at this point, the cv.wait call is not monitoring
            ///     condition_variable notifications (remember that cv.wait with callback is
            ///     equivalent to a wait without callback in a loop),
            ///  3. the unlock_shared() assigns `val` and calls cv.notify_all(), which does
            ///     nothing because no thread is blocked on the condition variable,
            ///  4. the cv.wait callback returns false; the wait goes back to sleep and never
            ///     wakes up.
            std::unique_lock lock(mutex);
        }
        cv.notify_all();
    }
}

bool ShutdownHelper::shutdown_requested()
{
    return val.load(std::memory_order_relaxed) >= SHUTDOWN_START;
}

bool ShutdownHelper::begin_shutdown()
{
    Int64 n = val.fetch_add(SHUTDOWN_START) + SHUTDOWN_START;
    bool already_called = n >= SHUTDOWN_START * 2;
    if (already_called)
        n = val.fetch_sub(SHUTDOWN_START) - SHUTDOWN_START;
    if (n == SHUTDOWN_START)
    {
        val.fetch_add(SHUTDOWN_END);
        {
            std::unique_lock lock(mutex);
        }
        cv.notify_all();
    }
    return !already_called;
}

void ShutdownHelper::wait_shutdown()
{
    std::unique_lock lock(mutex);
    cv.wait(lock, [&] { return val.load() >= SHUTDOWN_END; });
}

void ShutdownHelper::shutdown()
{
    begin_shutdown();
    wait_shutdown();
}

template ThreadPoolCallbackRunnerUnsafe<void> threadPoolCallbackRunnerUnsafe<void>(ThreadPool & thread_pool, ThreadName thread);
template class ThreadPoolCallbackRunnerLocal<void>;

}
