#include <Interpreters/FileCache/FileCacheMaintenanceTask.h>

#include <Core/BackgroundSchedulePool.h>
#include <Common/CurrentMetrics.h>
#include <gtest/gtest.h>
#include <condition_variable>
#include <mutex>

using namespace DB;
using namespace std::chrono_literals;

using TimePoint = FileCacheMaintenanceTask::TimePoint;

namespace
{

/// Counts the calls of a job which runs on a thread of the pool and lets the test wait for them.
class JobRunCounter
{
public:
    size_t increment()
    {
        std::lock_guard lock(mutex);
        ++runs;
        changed.notify_all();
        return runs;
    }

    /// Returns false if `expected_runs` were not reached in a minute.
    bool waitFor(size_t expected_runs)
    {
        std::unique_lock lock(mutex);
        return changed.wait_for(lock, 60s, [&] { return runs >= expected_runs; });
    }

    size_t get()
    {
        std::lock_guard lock(mutex);
        return runs;
    }

private:
    std::mutex mutex;
    std::condition_variable changed;
    size_t runs = 0;
};

BackgroundSchedulePoolPtr createPool()
{
    return BackgroundSchedulePool::create(2, 2, 0, CurrentMetrics::end(), CurrentMetrics::end(), ThreadName::TEST_SCHEDULER);
}

}

TEST(FileCacheMaintenanceTask, JobReturningNowRunsAgainAtOnce)
{
    auto pool = createPool();
    FileCacheMaintenanceTask task("test");
    JobRunCounter runs;
    task.addJob("two full batches", [&](TimePoint now) { return runs.increment() < 3 ? now : FileCacheMaintenanceTask::never; });

    task.start(*pool);
    const bool reached = runs.waitFor(3);

    /// The destructor of the pool requires `join`, so a fatal assertion must not precede it.
    task.stop();
    pool->join();
    EXPECT_TRUE(reached);
    EXPECT_EQ(runs.get(), 3);
}

TEST(FileCacheMaintenanceTask, WakeDuringRunCausesAnotherRun)
{
    auto pool = createPool();
    FileCacheMaintenanceTask task("test");
    JobRunCounter runs;
    task.addJob("wakes the task from its first run", [&](TimePoint)
    {
        if (runs.increment() == 1)
            task.wake();
        return FileCacheMaintenanceTask::never;
    });

    task.start(*pool);
    const bool reached = runs.waitFor(2);

    task.stop();
    pool->join();
    EXPECT_TRUE(reached);
    EXPECT_EQ(runs.get(), 2);
}

TEST(FileCacheMaintenanceTask, StartAfterStopRunsTheJobsAgain)
{
    auto pool = createPool();
    FileCacheMaintenanceTask task("test");
    JobRunCounter runs;
    task.addJob("counts its runs", [&](TimePoint) { runs.increment(); return FileCacheMaintenanceTask::never; });

    task.start(*pool);
    const bool first_run_reached = runs.waitFor(1);
    task.stop();

    /// As when the initialization of the cache is retried.
    task.start(*pool);
    const bool second_run_reached = runs.waitFor(2);

    task.stop();
    pool->join();
    EXPECT_TRUE(first_run_reached);
    EXPECT_TRUE(second_run_reached);
}
