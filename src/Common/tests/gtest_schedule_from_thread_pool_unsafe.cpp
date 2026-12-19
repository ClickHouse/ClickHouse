#include <gtest/gtest.h>

#include <Common/CurrentMetrics.h>
#include <Common/ThreadPool.h>
#include <Common/setThreadName.h>
#include <Common/threadPoolCallbackRunner.h>

#include <base/scope_guard.h>

#include <atomic>
#include <future>
#include <string_view>
#include <vector>

namespace CurrentMetrics
{
    extern const Metric LocalThread;
    extern const Metric LocalThreadActive;
    extern const Metric LocalThreadScheduled;
}

using namespace DB;

/// `scheduleFromThreadPoolUnsafe` takes the task by forwarding reference.
/// The pool must own its task before the call returns: a copy of an lvalue, or the moved rvalue.
/// It must never run the object of the caller, because that object can be destroyed before the task runs.

namespace
{

struct Counters
{
    std::atomic<size_t> copies = 0;
    /// The address of the task object that was called.
    std::atomic<const void *> ran_on = nullptr;
};

/// A task that counts how many times it is copied, and records which object was called.
struct CountingTask
{
    explicit CountingTask(Counters & counters_) : counters(&counters_) {}

    CountingTask(const CountingTask & other) : counters(other.counters), moved_from(other.moved_from) { ++counters->copies; }

    CountingTask(CountingTask && other) noexcept : counters(other.counters), moved_from(other.moved_from)
    {
        other.moved_from = true;
    }

    CountingTask & operator=(const CountingTask &) = delete;
    CountingTask & operator=(CountingTask &&) = delete;

    int operator()() const
    {
        counters->ran_on = this;
        return 42;
    }

    /// Lives longer than every copy of the task: the test waits for the pool.
    Counters * counters;
    bool moved_from = false;
};

enum class PassAs : uint8_t
{
    Lvalue,
    ConstLvalue,
    Rvalue,
    ConstRvalue,
};

struct Expected
{
    int result;
    /// Copies made by the time `scheduleFromThreadPoolUnsafe` returns. The task has not run yet.
    size_t copies_before_run;
    /// Copies made by the time the task is finished.
    size_t copies;
    /// Is the task of the caller moved-from after the call.
    bool caller_task_moved_from;
};

struct Case
{
    std::string_view description;
    PassAs pass_as;
    Expected expected;
};

void runCase(const Case & c, ThreadPool & pool)
{
    SCOPED_TRACE(c.description);

    Counters counters;
    CountingTask task(counters);
    const CountingTask & const_task = task;

    /// The only thread of the pool is busy, so the task cannot run before we look at the counters.
    /// The waiting job owns its future: it does not use anything of this function by reference.
    std::promise<void> release;
    pool.scheduleOrThrowOnError([released = release.get_future().share()] { released.wait(); });

    /// On every way out, also on an exception, the jobs are finished before `counters` and `task` are destroyed.
    bool is_released = false;
    SCOPE_EXIT({
        if (!is_released)
            release.set_value();
        pool.wait();
    });

    std::future<int> future;
    switch (c.pass_as)
    {
        case PassAs::Lvalue:
            future = scheduleFromThreadPoolUnsafe<int>(task, pool, ThreadName::UNKNOWN);
            break;
        case PassAs::ConstLvalue:
            future = scheduleFromThreadPoolUnsafe<int>(const_task, pool, ThreadName::UNKNOWN);
            break;
        case PassAs::Rvalue:
            future = scheduleFromThreadPoolUnsafe<int>(std::move(task), pool, ThreadName::UNKNOWN);
            break;
        case PassAs::ConstRvalue:
            future = scheduleFromThreadPoolUnsafe<int>(std::move(const_task), pool, ThreadName::UNKNOWN); /// NOLINT(performance-move-const-arg)
            break;
    }

    EXPECT_EQ(counters.copies, c.expected.copies_before_run);

    release.set_value();
    is_released = true;
    EXPECT_EQ(future.get(), c.expected.result);
    pool.wait();

    EXPECT_EQ(counters.copies, c.expected.copies);
    EXPECT_EQ(task.moved_from, c.expected.caller_task_moved_from); /// NOLINT(bugprone-use-after-move,clang-analyzer-cplusplus.Move)
    /// For every way to pass the task: the pool runs its own object.
    EXPECT_NE(counters.ran_on, static_cast<const void *>(&task));
}

}

TEST(ScheduleFromThreadPoolUnsafe, PoolOwnsTheTask)
{
    /// One thread, and a queue without a limit: the task waits in the queue while the thread is busy.
    ThreadPool pool(
        CurrentMetrics::LocalThread,
        CurrentMetrics::LocalThreadActive,
        CurrentMetrics::LocalThreadScheduled,
        /* max_threads */ 1,
        /* max_free_threads */ 1,
        /* queue_size */ 0);

    const std::vector<Case> cases = {
        /// positive
        {"rvalue: the task is moved, not copied", PassAs::Rvalue, {42, 0, 0, true}},
        /// negative
        {"const lvalue: the task is copied once, before the call returns", PassAs::ConstLvalue, {42, 1, 1, false}},
        /// boundary: this did not compile before the fix
        {"lvalue: the task is copied once, the object of the caller is not moved from", PassAs::Lvalue, {42, 1, 1, false}},
        /// corner: a const object cannot be moved from, so it is copied
        {"const rvalue: the task is copied once", PassAs::ConstRvalue, {42, 1, 1, false}},
    };

    for (const auto & c : cases)
        runCase(c, pool);
}
