/// Sanitizer runtimes replace `operator new`, so it never throws `MEMORY_LIMIT_EXCEEDED` there.
#if !defined(SANITIZER)

#include <gtest/gtest.h>

#include <Common/CurrentMemoryTracker.h>
#include <Common/CurrentThread.h>
#include <Common/Exception.h>
#include <Common/MemoryTracker.h>
#include <Common/ThreadStatus.h>
#include <Common/scope_guard_safe.h>

#include <Poco/Logger.h>

#include <string>

using namespace DB;

/// If allocating the `shared_ptr` control block throws, its deleter runs immediately.
/// The deleter takes the logger mutex, so the mutex must not be held at that point.
/// Without the fix this test deadlocks inside `getShared`.
TEST(PocoLogger, GetSharedControlBlockAllocationFailureDoesNotDeadlock)
{
    MainThreadStatus::getInstance();

    const std::string name = "gtest_poco_logger_alloc_failure";

    /// Create the logger up front, so that the next `getShared` only allocates the control block.
    auto held = Poco::Logger::getShared(name);

    auto & thread_tracker = CurrentThread::get().memory_tracker;
    const Int64 saved_untracked_limit = CurrentThread::get().untracked_memory_limit;
    const Int64 saved_thread_hard_limit = thread_tracker.getHardLimit();
    const Int64 saved_total_hard_limit = total_memory_tracker.getHardLimit();
    const UInt64 saved_min_alloc_to_throw = CurrentMemoryTracker::getMinAllocationSizeBytesToThrow();

    auto disarm = [&]
    {
        total_memory_tracker.setHardLimit(saved_total_hard_limit);
        thread_tracker.setHardLimit(saved_thread_hard_limit);
        CurrentThread::get().untracked_memory_limit = saved_untracked_limit;
        CurrentMemoryTracker::setMinAllocationSizeBytesToThrow(saved_min_alloc_to_throw);
    };
    SCOPE_EXIT_SAFE({ disarm(); });

    CurrentMemoryTracker::setMinAllocationSizeBytesToThrow(1);
    CurrentThread::get().untracked_memory_limit = 0;
    CurrentThread::flushUntrackedMemory();
    /// Cap at the current usage: resetting the counters would corrupt them once live allocations are freed.
    total_memory_tracker.setHardLimit(std::max<Int64>(total_memory_tracker.get(), 1));
    thread_tracker.setHardLimit(std::max<Int64>(thread_tracker.get(), 1));

    bool threw = false;
    try
    {
        auto unused = Poco::Logger::getShared(name);
    }
    catch (const Exception &)
    {
        threw = true;
    }
    disarm();

    ASSERT_TRUE(threw) << "allocating the control block was expected to throw under the memory limit";

    /// The failed call released the reference it took: dropping the last pointer destroys the logger.
    held.reset();
    EXPECT_EQ(Poco::Logger::has(name), nullptr);
}

#endif
