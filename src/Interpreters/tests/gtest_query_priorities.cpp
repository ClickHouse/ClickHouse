#if !defined(SANITIZER)

#include <gtest/gtest.h>

#include <Common/CurrentMemoryTracker.h>
#include <Common/CurrentThread.h>
#include <Common/Exception.h>
#include <Common/MemoryTrackerSwitcher.h>
#include <Common/ProfileEvents.h>
#include <Common/ThreadStatus.h>
#include <Interpreters/QueryPriorities.h>
#include <base/scope_guard.h>

#include <chrono>
#include <tuple>

namespace DB::ErrorCodes
{
    extern const int MEMORY_LIMIT_EXCEEDED;
}

using namespace DB;
using namespace std::chrono_literals;

TEST(QueryPriorities, InsertDoesNotLeakCountWhenHandleAllocationFails)
{
    MainThreadStatus::getInstance();

    QueryPriorities priorities;
    /// Keep the map entry at count zero so the next insert only needs to allocate the `HandleImpl`.
    std::ignore = priorities.insert(1, 0ms);

    int error_code = 0;
    {
        MemoryTracker tracker(&total_memory_tracker, VariableContext::Process, /*log_peak_memory_usage_in_destructor=*/ false);
        MemoryTrackerSwitcher switcher(&tracker);
        auto & thread = CurrentThread::get();
        const auto saved_untracked_limit = thread.untracked_memory_limit;
        const auto saved_threshold = CurrentMemoryTracker::getMinAllocationSizeBytesToThrow();
        SCOPE_EXIT({
            thread.untracked_memory_limit = saved_untracked_limit;
            CurrentMemoryTracker::setMinAllocationSizeBytesToThrow(saved_threshold);
        });

        /// Make even a small `operator new` check this thread's limit immediately.
        thread.untracked_memory_limit = 0;
        CurrentMemoryTracker::setMinAllocationSizeBytesToThrow(1);
        tracker.setHardLimit(1);

        try
        {
            std::ignore = priorities.insert(1, 0ms);
        }
        catch (const DB::Exception & e)
        {
            error_code = e.code();
        }
    }
    ASSERT_EQ(error_code, ErrorCodes::MEMORY_LIMIT_EXCEEDED);

    auto lower_priority = priorities.insert(2, 0ms);
    const auto & events = CurrentThread::getProfileEvents();
    const auto preempted_before = events[ProfileEvents::QueryPreempted];
    lower_priority->waitIfNeed();
    EXPECT_EQ(events[ProfileEvents::QueryPreempted], preempted_before);
}

#endif
