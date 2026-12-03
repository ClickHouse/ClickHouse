#include "config.h"

#if USE_ARROWFLIGHT

#include <gtest/gtest.h>

#include <Columns/ColumnsNumber.h>
#include <Core/Block.h>
#include <DataTypes/DataTypesNumber.h>
#include <Processors/Sources/ArrowFlightSource.h>
#include <Common/CurrentMemoryTracker.h>
#include <Common/CurrentThread.h>
#include <Common/MemoryTracker.h>
#include <Common/ThreadStatus.h>
#include <Common/scope_guard_safe.h>

using namespace DB;

/// Destroying the stream of an `ArrowFlightSource` allocates (resetting its pipeline builds an empty one). With
/// `min_allocation_size_to_throw_on_memory_limit` set, such an allocation can throw `MEMORY_LIMIT_EXCEEDED`,
/// and an exception leaving the destructor calls `std::terminate`. Without the fix this test aborts.
TEST(ArrowFlightSource, DestructorDoesNotThrowOnMemoryLimit)
{
    MainThreadStatus::getInstance();

    Block header{ColumnWithTypeAndName(ColumnInt64::create(), std::make_shared<DataTypeInt64>(), "x")};
    auto source = std::make_shared<ArrowFlightSource>([](ArrowIPC::IPCMessage &) { return false; }, header, nullptr);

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
    total_memory_tracker.resetCounters();
    thread_tracker.resetCounters();
    total_memory_tracker.setHardLimit(1);
    thread_tracker.setHardLimit(1);

    source.reset();

    disarm();
    EXPECT_EQ(source, nullptr);
}

#endif
