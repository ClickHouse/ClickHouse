/// Sanitizer runtimes replace `operator new`, so it never throws `MEMORY_LIMIT_EXCEEDED` there.
#if !defined(SANITIZER)

#include <gtest/gtest.h>

#include <DataTypes/Serializations/SerializationNumber.h>
#include <DataTypes/Serializations/SerializationObjectPool.h>
#include <Common/CurrentMemoryTracker.h>
#include <Common/CurrentThread.h>
#include <Common/Exception.h>
#include <Common/MemoryTracker.h>
#include <Common/ThreadStatus.h>
#include <Common/scope_guard_safe.h>

#include <vector>

using namespace DB;

namespace
{

struct TestSerialization : SerializationNumber<UInt64>
{
};

/// The high limb selects the pool shard, so all these keys share one shard.
UInt128 makeKey(UInt64 low)
{
    return UInt128(low);
}

}

/// If allocating the `shared_ptr` control block throws, its deleter runs immediately.
/// The deleter takes the shard mutex, so the shard must not be locked at that point.
/// Without the fix this test deadlocks inside `getOrCreate`.
TEST(SerializationObjectPool, ControlBlockAllocationFailureDoesNotDeadlock)
{
    MainThreadStatus::getInstance();

    /// Grow the shard's table up front, so inserting the tested key does not allocate.
    std::vector<SerializationPtr> warm_up;
    for (UInt64 i = 0; i < 16; ++i)
        warm_up.push_back(SerializationObjectPool::getOrCreate(makeKey(0xA000 + i), [] { return new TestSerialization; }));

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

    const UInt128 key = makeKey(0xB000);

    /// Armed at the end of the creator, so the first allocation that can throw is the control block.
    auto arming_creator = [&]() -> ISerialization *
    {
        auto * obj = new TestSerialization;
        CurrentMemoryTracker::setMinAllocationSizeBytesToThrow(1);
        CurrentThread::get().untracked_memory_limit = 0;
        CurrentThread::flushUntrackedMemory();
        /// Cap at the current usage: resetting the counters would corrupt them once live allocations are freed.
        total_memory_tracker.setHardLimit(std::max<Int64>(total_memory_tracker.get(), 1));
        thread_tracker.setHardLimit(std::max<Int64>(thread_tracker.get(), 1));
        return obj;
    };

    bool threw = false;
    try
    {
        auto unused = SerializationObjectPool::getOrCreate(key, arming_creator);
    }
    catch (const Exception &)
    {
        threw = true;
    }
    disarm();

    ASSERT_TRUE(threw) << "allocating the control block was expected to throw under the memory limit";

    /// The shard is usable again and the failed attempt left no entry behind.
    bool created = false;
    auto res = SerializationObjectPool::getOrCreate(key, [&] { created = true; return new TestSerialization; });
    EXPECT_TRUE(created);
    EXPECT_NE(res, nullptr);
}

#endif
