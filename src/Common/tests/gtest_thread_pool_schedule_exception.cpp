#include <future>
#include <stdexcept>
#include <Common/ThreadPool.h>
#include <Common/CurrentMemoryTracker.h>
#include <Common/CurrentMetrics.h>
#include <Common/CurrentThread.h>
#include <Common/MemoryTracker.h>
#include <Common/ThreadStatus.h>

#include <base/defines.h>
#include <gtest/gtest.h>


namespace CurrentMetrics
{
    extern const Metric LocalThread;
    extern const Metric LocalThreadActive;
    extern const Metric LocalThreadScheduled;
}

static bool check()
{
    ThreadPool pool(CurrentMetrics::LocalThread, CurrentMetrics::LocalThreadActive, CurrentMetrics::LocalThreadScheduled, 10);

    /// The throwing thread.
    pool.scheduleOrThrowOnError([] { throw std::runtime_error("Hello, world!"); });

    try
    {
        while (true)
        {
            /// An exception from the throwing thread will be rethrown from this method
            /// as soon as the throwing thread executed.

            /// This innocent thread may or may not be executed, the following possibilities exist:
            /// 1. The throwing thread has already thrown exception and the attempt to schedule the innocent thread will rethrow it.
            /// 2. The throwing thread has not executed, the innocent thread will be scheduled and executed.
            /// 3. The throwing thread has not executed, the innocent thread will be scheduled but before it will be executed,
            ///    the throwing thread will be executed and throw exception and it will prevent starting of execution of the innocent thread
            ///    the method will return and the exception will be rethrown only on call to "wait" or on next call on next loop iteration as (1).
            pool.scheduleOrThrowOnError([]{});

            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
    }
    catch (const std::runtime_error &)
    {
        pool.wait();
        return true;
    }

    UNREACHABLE();
}


TEST(ThreadPool, ExceptionFromSchedule)
{
    EXPECT_TRUE(check());
}

static bool check2()
{
    ThreadPool pool(CurrentMetrics::LocalThread, CurrentMetrics::LocalThreadActive, CurrentMetrics::LocalThreadScheduled, 2);

    try
    {
        pool.scheduleOrThrowOnError([&]{ throw std::runtime_error("Hello, world!"); });
        pool.scheduleOrThrowOnError([]{});
    }
    catch (const std::runtime_error &)
    {
        /// Sometimes exception may be thrown from schedule.
        /// Just retry test in that case.
        return true;
    }

    try
    {
        pool.wait();
    }
    catch (const std::runtime_error &)
    {
        return true;
    }

    return false;
}

TEST(ThreadPool, ExceptionFromWait)
{
    for (size_t i = 0; i < 1000; ++i)
        EXPECT_TRUE(check2());
}

/// Sanitizers replace `operator new`, so its allocations are not tracked and cannot hit the memory limit.
#if !defined(SANITIZER)

namespace
{

/// Makes every tracked allocation throw `MEMORY_LIMIT_EXCEEDED`, like a server at its memory limit with
/// `min_allocation_size_to_throw_on_memory_limit` set. Restores the limits on every exit.
class MemoryAtLimit
{
public:
    MemoryAtLimit()
        : thread_tracker(DB::CurrentThread::get().memory_tracker)
        , saved_untracked_limit(DB::CurrentThread::get().untracked_memory_limit)
        , saved_thread_hard_limit(thread_tracker.getHardLimit())
        , saved_total_hard_limit(total_memory_tracker.getHardLimit())
        , saved_min_alloc_to_throw(CurrentMemoryTracker::getMinAllocationSizeBytesToThrow())
    {
    }

    ~MemoryAtLimit() { disarm(); }

    void arm()
    {
        CurrentMemoryTracker::setMinAllocationSizeBytesToThrow(1);
        DB::CurrentThread::get().untracked_memory_limit = 0;
        DB::CurrentThread::flushUntrackedMemory();
        total_memory_tracker.resetCounters();
        thread_tracker.resetCounters();
        total_memory_tracker.setHardLimit(1);
        thread_tracker.setHardLimit(1);
    }

    void disarm()
    {
        total_memory_tracker.setHardLimit(saved_total_hard_limit);
        thread_tracker.setHardLimit(saved_thread_hard_limit);
        DB::CurrentThread::get().untracked_memory_limit = saved_untracked_limit;
        CurrentMemoryTracker::setMinAllocationSizeBytesToThrow(saved_min_alloc_to_throw);
    }

private:
    MemoryTracker & thread_tracker;
    const Int64 saved_untracked_limit;
    const Int64 saved_thread_hard_limit;
    const Int64 saved_total_hard_limit;
    const UInt64 saved_min_alloc_to_throw;
};

/// Occupies the only thread of a pool until `release` is set.
struct BlockingJob
{
    std::promise<void> started;
    std::promise<void> release;
    std::future<void> released = release.get_future();

    void schedule(ThreadPool & pool)
    {
        pool.scheduleOrThrowOnError([this] { started.set_value(); released.wait(); });
        started.get_future().wait();
    }
};

}

/// `trySchedule` is `noexcept`: a refused allocation must make it return false, never throw.
TEST(ThreadPool, TryScheduleAtMemoryLimitCannotStartThread)
{
    DB::MainThreadStatus::getInstance();
    ThreadPool pool(CurrentMetrics::LocalThread, CurrentMetrics::LocalThreadActive, CurrentMetrics::LocalThreadScheduled, 1);
    ThreadPool::Job job = []{};

    MemoryAtLimit memory;
    memory.arm();
    bool scheduled = pool.trySchedule(std::move(job));
    memory.disarm();

    EXPECT_FALSE(scheduled);
    pool.wait();
}

TEST(ThreadPool, TryScheduleAtMemoryLimitQueueFull)
{
    DB::MainThreadStatus::getInstance();
    ThreadPool pool(CurrentMetrics::LocalThread, CurrentMetrics::LocalThreadActive, CurrentMetrics::LocalThreadScheduled, 1, 1, 1);
    BlockingJob blocking;
    blocking.schedule(pool);
    ThreadPool::Job job = []{};

    MemoryAtLimit memory;
    memory.arm();
    bool scheduled = pool.trySchedule(std::move(job));
    memory.disarm();

    EXPECT_FALSE(scheduled);
    blocking.release.set_value();
    pool.wait();
}

TEST(ThreadPool, TryScheduleAtMemoryLimitCannotQueueJob)
{
    DB::MainThreadStatus::getInstance();
    ThreadPool pool(CurrentMetrics::LocalThread, CurrentMetrics::LocalThreadActive, CurrentMetrics::LocalThreadScheduled, 1, 1, 0);
    BlockingJob blocking;
    blocking.schedule(pool);
    /// Fills the job queue to its capacity, so that queueing one more job has to grow it.
    pool.scheduleOrThrowOnError([]{});
    ThreadPool::Job job = []{};

    MemoryAtLimit memory;
    memory.arm();
    bool scheduled = pool.trySchedule(std::move(job));
    memory.disarm();

    EXPECT_FALSE(scheduled);
    blocking.release.set_value();
    pool.wait();
}

#endif
