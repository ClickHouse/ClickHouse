#include <Common/threadPoolCallbackRunner.h>
#include <Common/ThreadPool.h>
#include <Common/CurrentMetrics.h>
#include <base/scope_guard.h>

#include <atomic>
#include <chrono>
#include <functional>
#include <future>
#include <memory>
#include <gtest/gtest.h>

namespace CurrentMetrics
{
    extern const Metric LocalThread;
    extern const Metric LocalThreadActive;
    extern const Metric LocalThreadScheduled;
}

using namespace DB;

namespace
{

/// A shared pool whose only thread is busy with another job: the worker that `schedule` asks for stays in the pool's queue.
/// The task is run by the scheduling thread itself, then the runner is destroyed. That must not wait for the worker to start.
void checkShutdownDoesNotWaitForQueuedWorker(const std::function<void(ThreadPoolCallbackRunnerFast &, std::function<void()>)> & schedule)
{
    ThreadPool pool(
        CurrentMetrics::LocalThread,
        CurrentMetrics::LocalThreadActive,
        CurrentMetrics::LocalThreadScheduled,
        /*max_threads=*/ 1,
        /*max_free_threads=*/ 1,
        /*queue_size=*/ 0);

    std::promise<void> busy_started;
    std::promise<void> release_busy;
    std::shared_future<void> busy_released = release_busy.get_future().share();
    pool.scheduleOrThrowOnError([&busy_started, busy_released]
    {
        busy_started.set_value();
        busy_released.wait();
    });
    busy_started.get_future().wait();

    bool released = false;
    auto release = [&]
    {
        if (released)
            return;
        released = true;
        release_busy.set_value();
        pool.wait();
    };
    SCOPE_EXIT({ release(); });

    auto runner = std::make_unique<ThreadPoolCallbackRunnerFast>();
    runner->initThreadPool(pool, /*max_threads_=*/ 2, ThreadName::UNKNOWN, /*thread_group_=*/ nullptr);

    bool task_ran = false;
    schedule(*runner, [&task_ran] { task_ran = true; });
    EXPECT_TRUE(runner->runTaskInline());
    EXPECT_TRUE(task_ran);

    auto destroyed = std::async(std::launch::async, [&runner] { runner.reset(); });
    const auto status = destroyed.wait_for(std::chrono::seconds(10));

    /// The queued worker runs now, after the runner is gone, and must not touch it.
    release();
    destroyed.wait();

    EXPECT_EQ(status, std::future_status::ready) << "destroying the runner waited for a worker that had not started";
}

}

TEST(ThreadPoolCallbackRunnerFast, ShutdownDoesNotWaitForWorkersThatHaveNotStarted)
{
    checkShutdownDoesNotWaitForQueuedWorker([](ThreadPoolCallbackRunnerFast & runner, std::function<void()> task)
    {
        runner(std::move(task));
    });

    checkShutdownDoesNotWaitForQueuedWorker([](ThreadPoolCallbackRunnerFast & runner, std::function<void()> task)
    {
        ASSERT_TRUE(runner.trySchedule(std::move(task)));
    });
}

/// A worker is running a task when the runner is destroyed: the destructor must wait for it.
TEST(ThreadPoolCallbackRunnerFast, ShutdownWaitsForRunningWorker)
{
    ThreadPool pool(
        CurrentMetrics::LocalThread,
        CurrentMetrics::LocalThreadActive,
        CurrentMetrics::LocalThreadScheduled,
        /*max_threads=*/ 1,
        /*max_free_threads=*/ 1,
        /*queue_size=*/ 0);

    std::promise<void> task_started;
    std::future<void> started = task_started.get_future();
    std::promise<void> release_task;
    std::shared_future<void> task_released = release_task.get_future().share();
    std::atomic<bool> task_finished{false};

    bool released = false;
    auto release = [&]
    {
        if (released)
            return;
        released = true;
        release_task.set_value();
    };

    auto runner = std::make_unique<ThreadPoolCallbackRunnerFast>();
    runner->initThreadPool(pool, /*max_threads_=*/ 1, ThreadName::UNKNOWN, /*thread_group_=*/ nullptr);

    std::future<void> destroyed;
    SCOPE_EXIT({ release(); });

    (*runner)([&task_started, task_released, &task_finished]
    {
        task_started.set_value();
        task_released.wait();
        task_finished = true;
    });
    started.wait();

    destroyed = std::async(std::launch::async, [&runner] { runner.reset(); });
    EXPECT_EQ(destroyed.wait_for(std::chrono::milliseconds(200)), std::future_status::timeout)
        << "destroying the runner did not wait for a running worker";

    release();
    const auto status_after_release = destroyed.wait_for(std::chrono::seconds(10));
    destroyed.wait();
    pool.wait();

    EXPECT_EQ(status_after_release, std::future_status::ready);
    EXPECT_TRUE(task_finished);
}
