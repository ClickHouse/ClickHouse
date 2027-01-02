#include <gtest/gtest.h>

#include <Common/Exception.h>
#include <Common/Stopwatch.h>
#include <Common/setThreadName.h>
#include <Storages/MergeTree/IExecutableTask.h>
#include <Storages/MergeTree/MergeTreeBackgroundExecutor.h>
#include <base/scope_guard.h>

#include <array>
#include <atomic>
#include <barrier>
#include <chrono>
#include <functional>
#include <future>
#include <latch>
#include <memory>
#include <optional>
#include <random>
#include <thread>
#include <utility>


using namespace DB;

namespace CurrentMetrics
{
    extern const Metric BackgroundMergesAndMutationsPoolTask;
    extern const Metric BackgroundMergesAndMutationsPoolSize;
}

namespace ProfileEvents
{
    extern const Event CommonBackgroundExecutorTaskExecuteStepMicroseconds;
    extern const Event CommonBackgroundExecutorTaskCancelMicroseconds;
    extern const Event CommonBackgroundExecutorTaskResetMicroseconds;
    extern const Event CommonBackgroundExecutorWaitMicroseconds;
}

std::random_device device;

class FakeExecutableTask : public IExecutableTask
{
public:
    explicit FakeExecutableTask(String name_) : generator(device()), distribution(0, 5), name(std::move(name_))
    {
    }

    bool executeStep() override
    {
        auto sleep_time = distribution(generator);
        std::this_thread::sleep_for(std::chrono::milliseconds(5 * sleep_time));

        auto choice = distribution(generator);
        if (choice == 0)
            throw TestException();

        return false;
    }

    void cancel() noexcept override { /* no op */ }

    [[nodiscard]] StorageID getStorageID() const override
    {
        return {"test", name};
    }

    void onCompleted() override
    {
        auto choice = distribution(generator);
        if (choice == 0)
            throw TestException();
    }

    [[nodiscard]] Priority getPriority() const override { return {}; }
    [[nodiscard]] String getQueryId() const override { return {}; }

private:
    std::mt19937 generator;
    std::uniform_int_distribution<> distribution;

    String name;
};

using StepFunc = std::function<void(const String & name, size_t steps_left)>;

class LambdaExecutableTask : public IExecutableTask
{
public:
    explicit LambdaExecutableTask(const String & name_, size_t step_count_, StepFunc step_func_ = {}, Int64 priority_value = 0)
        : name(name_)
        , step_count(step_count_)
        , step_func(std::move(step_func_))
        , priority{priority_value}
    {}

    bool executeStep() override
    {
        if (step_func)
            step_func(name, step_count);
        --step_count;
        return step_count;
    }

    void cancel() noexcept override { chassert(false, "Not implemented"); }

    StorageID getStorageID() const override
    {
        return {"test", name};
    }

    void onCompleted() override {}

    Priority getPriority() const override { return priority; }
    String getQueryId() const override { return "test::lambda"; }

private:
    String name;
    size_t step_count;
    StepFunc step_func;
    Priority priority;
};

class BlockingExecutableTask : public IExecutableTask
{
public:
    BlockingExecutableTask(std::latch & started_, std::latch & finish_, std::latch & destroyed_)
        : started(started_)
        , finish(finish_)
        , destroyed(destroyed_)
    {
    }

    ~BlockingExecutableTask() override { destroyed.count_down(); }

    bool executeStep() override
    {
        started.count_down();
        finish.wait();
        return false;
    }

    void cancel() noexcept override { }
    [[nodiscard]] StorageID getStorageID() const override { return {"test", "blocking"}; }
    void onCompleted() override { }
    [[nodiscard]] Priority getPriority() const override { return {}; }
    [[nodiscard]] String getQueryId() const override { return "test::blocking"; }

private:
    std::latch & started;
    std::latch & finish;
    std::latch & destroyed;
};


class DestructionTrackingExecutableTask : public IExecutableTask
{
public:
    explicit DestructionTrackingExecutableTask(std::latch & destroyed_)
        : destroyed(destroyed_)
    {
    }

    ~DestructionTrackingExecutableTask() override { destroyed.count_down(); }

    bool executeStep() override { return false; }
    void cancel() noexcept override { }
    [[nodiscard]] StorageID getStorageID() const override { return {"test", "destruction_tracking"}; }
    void onCompleted() override { }
    [[nodiscard]] Priority getPriority() const override { return {}; }
    [[nodiscard]] String getQueryId() const override { return "test::destruction_tracking"; }

private:
    std::latch & destroyed;
};


class BlockingDestructorTask : public IExecutableTask
{
public:
    BlockingDestructorTask(std::latch & destruction_started_, std::latch & finish_destruction_)
        : destruction_started(destruction_started_)
        , finish_destruction(finish_destruction_)
    {
    }

    ~BlockingDestructorTask() override
    {
        destruction_started.count_down();
        finish_destruction.wait();
    }

    bool executeStep() override { return false; }
    void cancel() noexcept override { }
    [[nodiscard]] StorageID getStorageID() const override { return {"test", "blocking_destructor"}; }
    void onCompleted() override { }
    [[nodiscard]] Priority getPriority() const override { return {}; }
    [[nodiscard]] String getQueryId() const override { return "test::blocking_destructor"; }

private:
    std::latch & destruction_started;
    std::latch & finish_destruction;
};


TEST(Executor, Simple)
{
    auto executor = std::make_shared<DB::MergeTreeBackgroundExecutor<RoundRobinRuntimeQueue>>
    (
        ThreadName::TEST_SCHEDULER,
        1, // threads
        100, // max_tasks
        CurrentMetrics::BackgroundMergesAndMutationsPoolTask,
        CurrentMetrics::BackgroundMergesAndMutationsPoolSize,
        ProfileEvents::CommonBackgroundExecutorTaskExecuteStepMicroseconds,
        ProfileEvents::CommonBackgroundExecutorTaskCancelMicroseconds,
        ProfileEvents::CommonBackgroundExecutorTaskResetMicroseconds,
        ProfileEvents::CommonBackgroundExecutorWaitMicroseconds
    );

    String schedule; // mutex is not required because we have a single worker
    String expected_schedule = "ABCDEABCDABCDBCDCDD";
    std::barrier<std::__empty_completion> barrier(2);
    auto task = [&] (const String & name, size_t)
    {
        schedule += name;
        if (schedule.size() == expected_schedule.size())
            barrier.arrive_and_wait();
    };

    // Schedule tasks from this `init_task` to guarantee atomicity.
    // Worker will see pending queue when we push all tasks.
    // This is required to check scheduling properties of round-robin in deterministic way.
    auto init_task = [&] (const String &, size_t)
    {
        executor->trySchedule(std::make_shared<LambdaExecutableTask>("A", 3, task));
        executor->trySchedule(std::make_shared<LambdaExecutableTask>("B", 4, task));
        executor->trySchedule(std::make_shared<LambdaExecutableTask>("C", 5, task));
        executor->trySchedule(std::make_shared<LambdaExecutableTask>("D", 6, task));
        executor->trySchedule(std::make_shared<LambdaExecutableTask>("E", 1, task));
    };

    executor->trySchedule(std::make_shared<LambdaExecutableTask>("init_task", 1, init_task));
    barrier.arrive_and_wait(); // Do not finish until tasks are done
    executor->wait();
    ASSERT_EQ(schedule, expected_schedule);
}

TEST(Executor, ReserveTaskSlotsWaitsForAvailableSlot)
{
    auto executor = std::make_shared<DB::MergeTreeBackgroundExecutor<RoundRobinRuntimeQueue>>
    (
        ThreadName::TEST_SCHEDULER,
        1, // threads
        1, // max_tasks
        CurrentMetrics::BackgroundMergesAndMutationsPoolTask,
        CurrentMetrics::BackgroundMergesAndMutationsPoolSize,
        ProfileEvents::CommonBackgroundExecutorTaskExecuteStepMicroseconds,
        ProfileEvents::CommonBackgroundExecutorTaskCancelMicroseconds,
        ProfileEvents::CommonBackgroundExecutorTaskResetMicroseconds,
        ProfileEvents::CommonBackgroundExecutorWaitMicroseconds
    );

    ASSERT_EQ(executor->tryReserveTaskSlots(1), 1);

    auto reserved_slot = std::async(std::launch::async, [&]
    {
        return executor->reserveTaskSlots(1);
    });

    ASSERT_EQ(reserved_slot.wait_for(std::chrono::milliseconds(100)), std::future_status::timeout);
    executor->releaseTaskSlots(1);
    ASSERT_EQ(reserved_slot.get(), 1);
    executor->releaseTaskSlots(1);
    executor->wait();
}


TEST(Executor, SchedulingPauseWaitsForTaskDestruction)
{
    std::latch task_started(1);
    std::latch finish_task(1);
    std::latch task_destroyed(1);
    std::latch scheduling_paused(1);
    std::latch release_pause(1);
    std::atomic_bool pause_succeeded = false;
    bool task_released = false;
    bool pause_released = false;
    const auto release_task = [&]
    {
        if (!std::exchange(task_released, true))
            finish_task.count_down();
    };
    const auto release_pause_thread = [&]
    {
        if (!std::exchange(pause_released, true))
            release_pause.count_down();
    };

    auto executor = std::make_shared<DB::MergeTreeBackgroundExecutor<RoundRobinRuntimeQueue>>(
        ThreadName::TEST_SCHEDULER,
        1, // threads
        1, // max_tasks
        CurrentMetrics::BackgroundMergesAndMutationsPoolTask,
        CurrentMetrics::BackgroundMergesAndMutationsPoolSize,
        ProfileEvents::CommonBackgroundExecutorTaskExecuteStepMicroseconds,
        ProfileEvents::CommonBackgroundExecutorTaskCancelMicroseconds,
        ProfileEvents::CommonBackgroundExecutorTaskResetMicroseconds,
        ProfileEvents::CommonBackgroundExecutorWaitMicroseconds);

    std::future<bool> pause;
    /// Unblock both threads on every exit path before `pause` and `executor` join them.
    SCOPE_EXIT({
        release_task();
        release_pause_thread();
    });

    ASSERT_TRUE(executor->trySchedule(std::make_shared<BlockingExecutableTask>(task_started, finish_task, task_destroyed)));
    task_started.wait();

    pause = std::async(
        std::launch::async,
        [&]
        {
            const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
            auto guard = executor->pauseScheduling();
            if (!guard.waitForIdle(deadline))
            {
                scheduling_paused.count_down();
                return false;
            }

            pause_succeeded = true;
            scheduling_paused.count_down();
            release_pause.wait();
            return task_destroyed.try_wait();
        });

    EXPECT_EQ(pause.wait_for(std::chrono::milliseconds(100)), std::future_status::timeout);
    release_task();
    scheduling_paused.wait();

    EXPECT_TRUE(pause_succeeded);
    EXPECT_FALSE(executor->trySchedule(std::make_shared<LambdaExecutableTask>("while_paused", 1)));

    release_pause_thread();
    EXPECT_TRUE(pause.get());
    EXPECT_TRUE(executor->trySchedule(std::make_shared<LambdaExecutableTask>("after_pause", 1)));

    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    {
        auto final_pause = executor->pauseScheduling();
        ASSERT_TRUE(final_pause.waitForIdle(deadline));
    }
    executor->wait();
}


TEST(Executor, SchedulingCallerDoesNotRetainAcceptedTask)
{
    std::latch scheduling_caller_held(1);
    std::latch release_scheduling_caller(1);
    std::latch task_destroyed(1);
    bool caller_released = false;
    const auto release_caller = [&]
    {
        if (!std::exchange(caller_released, true))
            release_scheduling_caller.count_down();
    };

    auto executor = std::make_shared<DB::MergeTreeBackgroundExecutor<RoundRobinRuntimeQueue>>(
        ThreadName::TEST_SCHEDULER,
        1, // threads
        1, // max_tasks
        CurrentMetrics::BackgroundMergesAndMutationsPoolTask,
        CurrentMetrics::BackgroundMergesAndMutationsPoolSize,
        ProfileEvents::CommonBackgroundExecutorTaskExecuteStepMicroseconds,
        ProfileEvents::CommonBackgroundExecutorTaskCancelMicroseconds,
        ProfileEvents::CommonBackgroundExecutorTaskResetMicroseconds,
        ProfileEvents::CommonBackgroundExecutorWaitMicroseconds);

    auto task_to_schedule = std::make_shared<DestructionTrackingExecutableTask>(task_destroyed);
    std::weak_ptr<IExecutableTask> weak_task = task_to_schedule;
    std::future<bool> scheduling_caller;
    /// Unblock the scheduling caller on every exit path before `scheduling_caller` joins it.
    SCOPE_EXIT({ release_caller(); });

    scheduling_caller = std::async(
        std::launch::async,
        [&, owned_task = std::move(task_to_schedule)]() mutable
        {
            bool scheduled = false;
            {
                SCOPE_EXIT({ scheduling_caller_held.count_down(); });
                scheduled = executor->trySchedule(std::move(owned_task));
            }
            release_scheduling_caller.wait();
            return scheduled;
        });

    scheduling_caller_held.wait();

    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    auto pause = executor->pauseScheduling();
    const bool became_idle = pause.waitForIdle(deadline);
    EXPECT_TRUE(became_idle);
    EXPECT_TRUE(task_destroyed.try_wait());
    EXPECT_TRUE(weak_task.expired());
    EXPECT_EQ(scheduling_caller.wait_for(std::chrono::milliseconds(0)), std::future_status::timeout);

    release_caller();
    EXPECT_TRUE(scheduling_caller.get());
    executor->wait();
}


using RoundRobinExecutor = MergeTreeBackgroundExecutor<RoundRobinRuntimeQueue>;

/// Calls `release` at a varying offset from a paused `waitForIdle` running on another thread.
/// Returns false if a wait slept until its deadline, i.e. missed the notification of a release.
static bool idleWaitObservesEveryRelease(
    RoundRobinExecutor & executor, const std::function<bool()> & prepare, const std::function<void()> & release)
{
    static constexpr size_t iterations = 100'000;
    static constexpr size_t max_release_delay = 1024;

    std::optional<RoundRobinExecutor::SchedulingPause> pause;
    std::atomic<size_t> started = 0;
    std::atomic<size_t> finished = 0;
    std::atomic<bool> missed = false;
    std::atomic<bool> stop = false;

    std::thread waiter([&]
    {
        for (size_t i = 1;; ++i)
        {
            while (started.load() < i)
                if (stop.load())
                    return;

            const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
            if (!pause->waitForIdle(deadline) || std::chrono::steady_clock::now() >= deadline)
                missed = true;
            finished.store(i);
        }
    });
    SCOPE_EXIT({
        stop = true;
        waiter.join();
    });

    for (size_t i = 1; i <= iterations && !missed.load(); ++i)
    {
        if (!prepare())
        {
            ADD_FAILURE() << "Could not occupy a task slot before pausing";
            break;
        }

        pause.emplace(executor.pauseScheduling());
        started.store(i);
        for (size_t delay = i % max_release_delay; delay; --delay)
            __asm__ volatile("nop");

        release();
        while (finished.load() < i)
            std::this_thread::yield();
        pause.reset();
    }

    return !missed.load();
}


TEST(Executor, SchedulingPauseObservesReleasedTaskSlots)
{
    auto executor = std::make_shared<RoundRobinExecutor>(
        ThreadName::TEST_SCHEDULER,
        1, // threads
        1, // max_tasks
        CurrentMetrics::BackgroundMergesAndMutationsPoolTask,
        CurrentMetrics::BackgroundMergesAndMutationsPoolSize,
        ProfileEvents::CommonBackgroundExecutorTaskExecuteStepMicroseconds,
        ProfileEvents::CommonBackgroundExecutorTaskCancelMicroseconds,
        ProfileEvents::CommonBackgroundExecutorTaskResetMicroseconds,
        ProfileEvents::CommonBackgroundExecutorWaitMicroseconds);

    {
        std::optional<RoundRobinExecutor::SchedulingPause> pause = executor->pauseScheduling();
        const size_t granted_while_paused = executor->tryReserveTaskSlots(1);
        EXPECT_EQ(granted_while_paused, 0);
        executor->releaseTaskSlots(granted_while_paused);

        std::future<size_t> reserved;
        /// Resume scheduling on every exit path before `reserved` joins the blocked reservation.
        SCOPE_EXIT({ pause.reset(); });

        reserved = std::async(std::launch::async, [&] { return executor->reserveTaskSlots(1); });
        EXPECT_EQ(reserved.wait_for(std::chrono::milliseconds(100)), std::future_status::timeout);
        pause.reset();

        const size_t granted = reserved.get();
        EXPECT_EQ(granted, 1);
        executor->releaseTaskSlots(granted);
    }

    EXPECT_TRUE(idleWaitObservesEveryRelease(
        *executor, [&] { return executor->tryReserveTaskSlots(1) == 1; }, [&] { executor->releaseTaskSlots(1); }));
    executor->wait();
}


TEST(Executor, SchedulingPauseObservesRemovedTasks)
{
    /// No workers, so the scheduled task stays pending until `removeTasksCorrespondingToStorage`.
    auto executor = std::make_shared<RoundRobinExecutor>(
        ThreadName::TEST_SCHEDULER,
        0, // threads
        1, // max_tasks
        CurrentMetrics::BackgroundMergesAndMutationsPoolTask,
        CurrentMetrics::BackgroundMergesAndMutationsPoolSize,
        ProfileEvents::CommonBackgroundExecutorTaskExecuteStepMicroseconds,
        ProfileEvents::CommonBackgroundExecutorTaskCancelMicroseconds,
        ProfileEvents::CommonBackgroundExecutorTaskResetMicroseconds,
        ProfileEvents::CommonBackgroundExecutorWaitMicroseconds);

    EXPECT_TRUE(idleWaitObservesEveryRelease(
        *executor,
        [&] { return executor->trySchedule(std::make_shared<FakeExecutableTask>("removed")); },
        [&] { executor->removeTasksCorrespondingToStorage({"test", "removed"}); }));
    executor->wait();
}


TEST(Executor, SchedulingPauseWaitsForRemovedTaskDestruction)
{
    std::latch destruction_started(1);
    std::latch finish_destruction(1);
    bool destruction_released = false;
    const auto release_destruction = [&]
    {
        if (!std::exchange(destruction_released, true))
            finish_destruction.count_down();
    };

    /// No workers, so the task stays pending until `removeTasksCorrespondingToStorage` destroys it.
    auto executor = std::make_shared<RoundRobinExecutor>(
        ThreadName::TEST_SCHEDULER,
        0, // threads
        1, // max_tasks
        CurrentMetrics::BackgroundMergesAndMutationsPoolTask,
        CurrentMetrics::BackgroundMergesAndMutationsPoolSize,
        ProfileEvents::CommonBackgroundExecutorTaskExecuteStepMicroseconds,
        ProfileEvents::CommonBackgroundExecutorTaskCancelMicroseconds,
        ProfileEvents::CommonBackgroundExecutorTaskResetMicroseconds,
        ProfileEvents::CommonBackgroundExecutorWaitMicroseconds);

    ASSERT_TRUE(executor->trySchedule(std::make_shared<BlockingDestructorTask>(destruction_started, finish_destruction)));
    auto pause = executor->pauseScheduling();

    std::future<void> remover;
    /// Unblock the task destructor on every exit path before `remover` joins it.
    SCOPE_EXIT({ release_destruction(); });

    remover = std::async(std::launch::async, [&] { executor->removeTasksCorrespondingToStorage({"test", "blocking_destructor"}); });
    destruction_started.wait();
    EXPECT_FALSE(pause.waitForIdle(std::chrono::steady_clock::now() + std::chrono::milliseconds(100)));

    release_destruction();
    remover.get();
    EXPECT_TRUE(pause.waitForIdle(std::chrono::steady_clock::now() + std::chrono::seconds(5)));
    executor->wait();
}


TEST(Executor, RemoveTasks)
{
    const size_t tasks_kinds = 25;
    const size_t batch = 100;

    auto executor = std::make_shared<DB::MergeTreeBackgroundExecutor<RoundRobinRuntimeQueue>>
    (
        ThreadName::TEST_SCHEDULER,
        tasks_kinds,
        tasks_kinds * batch,
        CurrentMetrics::BackgroundMergesAndMutationsPoolTask,
        CurrentMetrics::BackgroundMergesAndMutationsPoolSize,
        ProfileEvents::CommonBackgroundExecutorTaskExecuteStepMicroseconds,
        ProfileEvents::CommonBackgroundExecutorTaskCancelMicroseconds,
        ProfileEvents::CommonBackgroundExecutorTaskResetMicroseconds,
        ProfileEvents::CommonBackgroundExecutorWaitMicroseconds
    );

    for (size_t i = 0; i < batch; ++i)
        for (size_t j = 0; j < tasks_kinds; ++j)
            ASSERT_TRUE(
                executor->trySchedule(std::make_shared<FakeExecutableTask>(std::to_string(j))));

    std::vector<std::thread> threads(batch);

    auto remover_routine = [&] ()
    {
        for (size_t j = 0; j < tasks_kinds; ++j)
            executor->removeTasksCorrespondingToStorage({"test", std::to_string(j)});
    };

    for (auto & thread : threads)
        thread = std::thread(remover_routine);

    for (auto & thread : threads)
        thread.join();

    ASSERT_EQ(CurrentMetrics::values[CurrentMetrics::BackgroundMergesAndMutationsPoolTask], 0);

    executor->wait();
}


TEST(Executor, RemoveTasksStress)
{
    const size_t tasks_kinds = 25;
    const size_t batch = 100;
    const size_t schedulers_count = 5;
    const size_t removers_count = 5;

    auto executor = std::make_shared<DB::MergeTreeBackgroundExecutor<RoundRobinRuntimeQueue>>
    (
        ThreadName::TEST_SCHEDULER,
        tasks_kinds,
        tasks_kinds * batch * (schedulers_count + removers_count),
        CurrentMetrics::BackgroundMergesAndMutationsPoolTask,
        CurrentMetrics::BackgroundMergesAndMutationsPoolSize,
        ProfileEvents::CommonBackgroundExecutorTaskExecuteStepMicroseconds,
        ProfileEvents::CommonBackgroundExecutorTaskCancelMicroseconds,
        ProfileEvents::CommonBackgroundExecutorTaskResetMicroseconds,
        ProfileEvents::CommonBackgroundExecutorWaitMicroseconds
    );

    std::barrier<std::__empty_completion> barrier(schedulers_count + removers_count);

    auto scheduler_routine = [&] ()
    {
        barrier.arrive_and_wait();
        for (size_t i = 0; i < batch; ++i)
            for (size_t j = 0; j < tasks_kinds; ++j)
                executor->trySchedule(std::make_shared<FakeExecutableTask>(std::to_string(j)));
    };

    auto remover_routine = [&] ()
    {
        barrier.arrive_and_wait();
        for (size_t j = 0; j < tasks_kinds; ++j)
            executor->removeTasksCorrespondingToStorage({"test", std::to_string(j)});
    };

    std::vector<std::thread> schedulers(schedulers_count);
    for (auto & scheduler : schedulers)
        scheduler = std::thread(scheduler_routine);

    std::vector<std::thread> removers(removers_count);
    for (auto & remover : removers)
        remover = std::thread(remover_routine);

    for (auto & scheduler : schedulers)
        scheduler.join();

    for (auto & remover : removers)
        remover.join();

    for (size_t j = 0; j < tasks_kinds; ++j)
        executor->removeTasksCorrespondingToStorage({"test", std::to_string(j)});

    executor->wait();

    ASSERT_EQ(CurrentMetrics::values[CurrentMetrics::BackgroundMergesAndMutationsPoolTask], 0);
}


TEST(Executor, UpdatePolicy)
{
    auto executor = std::make_shared<DB::MergeTreeBackgroundExecutor<DynamicRuntimeQueue>>
    (
        ThreadName::TEST_SCHEDULER,
        1, // threads
        100, // max_tasks
        CurrentMetrics::BackgroundMergesAndMutationsPoolTask,
        CurrentMetrics::BackgroundMergesAndMutationsPoolSize,
        ProfileEvents::CommonBackgroundExecutorTaskExecuteStepMicroseconds,
        ProfileEvents::CommonBackgroundExecutorTaskCancelMicroseconds,
        ProfileEvents::CommonBackgroundExecutorTaskResetMicroseconds,
        ProfileEvents::CommonBackgroundExecutorWaitMicroseconds
    );

    String schedule; // mutex is not required because we have a single worker
    String expected_schedule = "ABCDEDDDDDCCBACBACB";
    std::barrier<std::__empty_completion> barrier(2);
    auto task = [&] (const String & name, size_t)
    {
        schedule += name;
        if (schedule.size() == 5)
            executor->updateSchedulingPolicy(PriorityRuntimeQueue::name);
        if (schedule.size() == 12)
            executor->updateSchedulingPolicy(RoundRobinRuntimeQueue::name);
        if (schedule.size() == expected_schedule.size())
            barrier.arrive_and_wait();
    };

    // Schedule tasks from this `init_task` to guarantee atomicity.
    // Worker will see pending queue when we push all tasks.
    // This is required to check scheduling properties in a deterministic way.
    auto init_task = [&] (const String &, size_t)
    {
        executor->trySchedule(std::make_shared<LambdaExecutableTask>("A", 3, task, 5));
        executor->trySchedule(std::make_shared<LambdaExecutableTask>("B", 4, task, 4));
        executor->trySchedule(std::make_shared<LambdaExecutableTask>("C", 5, task, 3));
        executor->trySchedule(std::make_shared<LambdaExecutableTask>("D", 6, task, 2));
        executor->trySchedule(std::make_shared<LambdaExecutableTask>("E", 1, task, 1));
    };

    executor->trySchedule(std::make_shared<LambdaExecutableTask>("init_task", 1, init_task));
    barrier.arrive_and_wait(); // Do not finish until tasks are done
    executor->wait();
    ASSERT_EQ(schedule, expected_schedule);
}


/// Task whose destructor is artificially slow, simulating expensive cleanup
/// (e.g. finalizing write buffers, releasing table locks).
class SlowDestructorTask : public IExecutableTask
{
public:
    SlowDestructorTask(const String & name_, std::latch & destruction_started_, std::chrono::milliseconds delay_)
        : name(name_)
        , destruction_started(destruction_started_)
        , delay(delay_)
    {}

    ~SlowDestructorTask() override
    {
        destruction_started.count_down();
        std::this_thread::sleep_for(delay);
    }

    bool executeStep() override { return false; }
    void cancel() noexcept override {}
    [[nodiscard]] StorageID getStorageID() const override { return {"test", name}; }
    void onCompleted() override {}
    [[nodiscard]] Priority getPriority() const override { return {}; }
    [[nodiscard]] String getQueryId() const override { return "test::slow_destructor"; }

private:
    String name;
    std::latch & destruction_started;
    std::chrono::milliseconds delay;
};


/// Demonstrates that slow task destruction blocks `removeTasksCorrespondingToStorage`
/// because `resetTask` is called while holding the executor's mutex.
///
/// The test schedules a task with a slow destructor for storage "slow_storage",
/// waits for destruction to begin (meaning the mutex is held), then calls
/// `removeTasksCorrespondingToStorage` for a completely UNRELATED storage.
/// That call should complete instantly but instead gets blocked for the
/// entire duration of the task destructor.
TEST(Executor, SlowTaskDestructionBlocksRemoveTasks)
{
    static constexpr int DESTRUCTION_DELAY_MS = 500;

    /// Declared before executor so it outlives it (executor's destructor calls `wait`).
    std::latch destruction_started(1);

    auto executor = std::make_shared<MergeTreeBackgroundExecutor<RoundRobinRuntimeQueue>>
    (
        ThreadName::TEST_SCHEDULER,
        1, // threads
        10, // max_tasks
        CurrentMetrics::BackgroundMergesAndMutationsPoolTask,
        CurrentMetrics::BackgroundMergesAndMutationsPoolSize,
        ProfileEvents::CommonBackgroundExecutorTaskExecuteStepMicroseconds,
        ProfileEvents::CommonBackgroundExecutorTaskCancelMicroseconds,
        ProfileEvents::CommonBackgroundExecutorTaskResetMicroseconds,
        ProfileEvents::CommonBackgroundExecutorWaitMicroseconds
    );

    executor->trySchedule(std::make_shared<SlowDestructorTask>(
        "slow_storage", destruction_started, std::chrono::milliseconds(DESTRUCTION_DELAY_MS)));

    /// Wait until the worker thread enters the task's destructor,
    /// which means the executor's mutex is held by `release_task`.
    destruction_started.wait();

    /// Call `removeTasksCorrespondingToStorage` for a completely unrelated storage.
    /// This needs the mutex only briefly (scan queues, find nothing, return),
    /// but will be blocked for the entire duration of the slow destructor.
    Stopwatch watch;
    executor->removeTasksCorrespondingToStorage({"test", "unrelated_storage"});
    auto elapsed_ms = watch.elapsedMilliseconds();

    /// After fixing the issue (moving `resetTask` outside the lock),
    /// this should complete in under 50 ms. Currently it takes ~500 ms.
    EXPECT_LT(elapsed_ms, 100)
        << "removeTasksCorrespondingToStorage for an unrelated storage was blocked for "
        << elapsed_ms << " ms by slow task destruction holding the mutex";

    executor->wait();
}


/// Task that always asks for another step, so `routine` keeps re-pushing it to the pending queue.
/// It records whether it was cancelled; a real merge task releases most of its resources in
/// `cancel` and keeps its `TableLockHolder` alive for as long as the task object exists.
class NeverFinishingTask : public IExecutableTask
{
public:
    NeverFinishingTask(const String & name_, std::latch & step_executed_, std::atomic<bool> & cancelled_)
        : name(name_)
        , step_executed(step_executed_)
        , cancelled(cancelled_)
    {}

    bool executeStep() override
    {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
        if (!step_reported.exchange(true))
            step_executed.count_down();
        return true;
    }

    void cancel() noexcept override { cancelled = true; }
    StorageID getStorageID() const override { return {"test", name}; }
    void onCompleted() override {}
    Priority getPriority() const override { return {}; }
    String getQueryId() const override { return "test::never_finishing"; }

private:
    String name;
    std::latch & step_executed;
    std::atomic<bool> & cancelled;
    std::atomic<bool> step_reported{false};
};


/// A multi-step task waiting in the pending queue must not survive `wait()`.
///
/// `threadFunction` breaks out of its loop before popping once `shutdown` is set, so a task that
/// `routine` re-pushed for another step is neither resumed nor cancelled. A real merge task holds
/// a `TableLockHolder` (a table share lock) for its whole lifetime, so such an abandoned task
/// blocks every later exclusive lock on its table until the acquisition times out. That is how a
/// `RENAME` rotating an obsolete `system.session_log` during shutdown ends in `DEADLOCK_AVOIDED`
/// once that timeout expires.
TEST(Executor, ShutdownReleasesPendingTasks)
{
    /// More than one task, so that draining a single one is not enough to pass.
    static constexpr size_t tasks_count = 3;

    /// Declared before the executor so they outlive it (its destructor calls `wait`).
    std::latch step_executed(tasks_count);
    std::array<std::atomic<bool>, tasks_count> cancelled{};
    std::array<std::weak_ptr<IExecutableTask>, tasks_count> weak_tasks;

    auto executor = std::make_shared<MergeTreeBackgroundExecutor<RoundRobinRuntimeQueue>>
    (
        ThreadName::TEST_SCHEDULER,
        1, // threads
        10, // max_tasks
        CurrentMetrics::BackgroundMergesAndMutationsPoolTask,
        CurrentMetrics::BackgroundMergesAndMutationsPoolSize,
        ProfileEvents::CommonBackgroundExecutorTaskExecuteStepMicroseconds,
        ProfileEvents::CommonBackgroundExecutorTaskCancelMicroseconds,
        ProfileEvents::CommonBackgroundExecutorTaskResetMicroseconds,
        ProfileEvents::CommonBackgroundExecutorWaitMicroseconds
    );

    for (size_t i = 0; i < tasks_count; ++i)
    {
        auto task = std::make_shared<NeverFinishingTask>(
            "pending_storage_" + std::to_string(i), step_executed, cancelled[i]);
        weak_tasks[i] = task;
        ASSERT_TRUE(executor->trySchedule(std::move(task)));
    }

    /// Wait until every task has run a step, so each is known to be cycling through the pending
    /// queue rather than never having been picked up. The single worker pops them in turn, and
    /// `routine` re-pushes each one, so all of them are queued again by the time `wait()` runs.
    step_executed.wait();

    executor->wait();

    for (size_t i = 0; i < tasks_count; ++i)
    {
        EXPECT_TRUE(weak_tasks[i].expired())
            << "task " << i << " was left in the pending queue and outlived executor shutdown, so "
               "the resources it owns (for a merge task, a table share lock) were never released";
        EXPECT_TRUE(cancelled[i].load())
            << "task " << i << " was left in the pending queue and not cancelled on executor shutdown";
    }
}
