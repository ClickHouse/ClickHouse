#pragma once

#include <Common/CurrentMemoryTracker.h>
#include <Common/CurrentThread.h>
#include <Common/MemoryTracker.h>
#include <Common/ThreadStatus.h>
#include <base/types.h>

#include <gtest/gtest.h>

#include <chrono>
#include <cstdlib>
#include <future>

namespace DB
{

/// While alive, every allocation of the current thread throws `MEMORY_LIMIT_EXCEEDED` once the thread has
/// allocated more than `budget` bytes in this scope (as `min_allocation_size_to_throw_on_memory_limit = 1` does).
/// A zero `budget` sets no limit.
struct FailAllocationsBeyond
{
    explicit FailAllocationsBeyond(Int64 budget)
    {
        MainThreadStatus::getInstance();
        auto & thread = CurrentThread::get();
        saved_untracked_limit = thread.untracked_memory_limit;
        saved_hard_limit = thread.memory_tracker.getHardLimit();
        saved_min_allocation_to_throw = CurrentMemoryTracker::getMinAllocationSizeBytesToThrow();

        CurrentMemoryTracker::setMinAllocationSizeBytesToThrow(1);
        thread.untracked_memory_limit = 0;
        CurrentThread::flushUntrackedMemory();
        thread.memory_tracker.resetCounters();
        thread.memory_tracker.setHardLimit(budget);
    }

    ~FailAllocationsBeyond()
    {
        auto & thread = CurrentThread::get();
        thread.memory_tracker.setHardLimit(saved_hard_limit);
        thread.untracked_memory_limit = saved_untracked_limit;
        CurrentMemoryTracker::setMinAllocationSizeBytesToThrow(saved_min_allocation_to_throw);
    }

    Int64 saved_untracked_limit = 0;
    Int64 saved_hard_limit = 0;
    UInt64 saved_min_allocation_to_throw = 0;
};

/// Peak of the bytes allocated by the current thread in `f`. With a budget of one byte less, the allocation that
/// reaches the peak fails, which is the last one if `f` frees nothing before it.
template <typename F>
Int64 peakAllocatedBytes(F && f)
{
    FailAllocationsBeyond no_limit(0);
    f();
    return CurrentThread::get().memory_tracker.getPeak();
}

/// Runs `f` and aborts the process if it does not return within 30 seconds, so that a self-deadlock fails the test
/// instead of hanging it. Arm `FailAllocationsBeyond` inside `f`: starting the watchdog allocates.
template <typename F>
void abortIfStuck(F && f)
{
    std::promise<void> returned;
    auto watchdog = std::async(std::launch::async, [future = returned.get_future()]
    {
        if (future.wait_for(std::chrono::seconds(30)) != std::future_status::ready)
        {
            ADD_FAILURE() << "The call did not return in 30 seconds: a self-deadlock";
            std::abort();
        }
    });
    f();
    returned.set_value();
}

}
