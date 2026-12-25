#include <gtest/gtest.h>

#include <chrono>
#include <utility>

#include <Common/Exception.h>
#include <Common/CurrentMemoryTracker.h>
#include <Common/CurrentThread.h>
#include <Common/ProfileEvents.h>
#include <Common/ThreadStatus.h>
#include <Common/scope_guard_safe.h>
#include <Interpreters/QueryPriorities.h>

using namespace DB;

TEST(QueryPriorities, InsertDoesNotLeakCountWhenHandleAllocationFails)
{
    MainThreadStatus::getInstance();

    auto & thread_tracker = CurrentThread::get().memory_tracker;
    const Int64 saved_untracked_limit = CurrentThread::get().untracked_memory_limit;
    const Int64 saved_thread_hard_limit = thread_tracker.getHardLimit();
    const Int64 saved_total_hard_limit = total_memory_tracker.getHardLimit();
    const UInt64 saved_min_alloc_to_throw = CurrentMemoryTracker::getMinAllocationSizeBytesToThrow();

    SCOPE_EXIT_SAFE({
        total_memory_tracker.setHardLimit(saved_total_hard_limit);
        thread_tracker.setHardLimit(saved_thread_hard_limit);
        CurrentThread::get().untracked_memory_limit = saved_untracked_limit;
        CurrentMemoryTracker::setMinAllocationSizeBytesToThrow(saved_min_alloc_to_throw);
    });

    QueryPriorities priorities;
    {
        /// Leave the map entry in place while making the subsequent HandleImpl allocation fail.
        auto handle = priorities.insert(1, std::chrono::milliseconds(1));
    }

    CurrentThread::get().untracked_memory_limit = 0;
    CurrentThread::flushUntrackedMemory();
    CurrentMemoryTracker::setMinAllocationSizeBytesToThrow(1);
    total_memory_tracker.setHardLimit(total_memory_tracker.get() + 1);
    thread_tracker.setHardLimit(thread_tracker.get() + 1);

    try
    {
        std::ignore = priorities.insert(1, std::chrono::milliseconds(1));
        FAIL() << "Expected HandleImpl allocation to fail under the memory limit";
    }
    catch (const DB::Exception &)
    {
    }

    /// Lift limits before making further allocations and before the assertions below.
    total_memory_tracker.setHardLimit(saved_total_hard_limit);
    thread_tracker.setHardLimit(saved_thread_hard_limit);
    CurrentThread::get().untracked_memory_limit = saved_untracked_limit;
    CurrentMemoryTracker::setMinAllocationSizeBytesToThrow(saved_min_alloc_to_throw);

    const auto preempted_before = ProfileEvents::global_counters[ProfileEvents::QueryPreempted];
    auto lower_priority = priorities.insert(2, std::chrono::milliseconds(0));
    lower_priority->waitIfNeed();
    EXPECT_EQ(ProfileEvents::global_counters[ProfileEvents::QueryPreempted], preempted_before);
}
