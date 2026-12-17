#include <gtest/gtest.h>

#include <Common/AbslFlatHashMap.h>
#include <Common/CurrentMemoryTracker.h>
#include <Common/CurrentThread.h>
#include <Common/Exception.h>
#include <Common/MemoryTracker.h>
#include <Common/ThreadStatus.h>
#include <base/types.h>

#include <exception>
#include <new>

namespace DB::ErrorCodes
{
    extern const int MEMORY_LIMIT_EXCEEDED;
}

/// Sanitizers replace `operator new`, so its allocations are not tracked and cannot hit the memory limit.
#if !defined(SANITIZER)

using namespace DB;

namespace
{

/// With `min_allocation_size_to_throw_on_memory_limit` set and the limit reached, every allocation through the
/// throwing `operator new` raises `MEMORY_LIMIT_EXCEEDED`. No gtest macro may run while armed (they allocate).
class MemoryLimitReached
{
public:
    MemoryLimitReached()
        : thread_tracker(CurrentThread::get().memory_tracker)
        , saved_untracked_limit(CurrentThread::get().untracked_memory_limit)
        , saved_thread_hard_limit(thread_tracker.getHardLimit())
        , saved_total_hard_limit(total_memory_tracker.getHardLimit())
        , saved_min_alloc_to_throw(CurrentMemoryTracker::getMinAllocationSizeBytesToThrow())
    {
    }

    ~MemoryLimitReached() { disarm(); }

    void arm()
    {
        CurrentMemoryTracker::setMinAllocationSizeBytesToThrow(1);
        CurrentThread::get().untracked_memory_limit = 0;
        CurrentThread::flushUntrackedMemory();
        total_memory_tracker.resetCounters();
        thread_tracker.resetCounters();
        total_memory_tracker.setHardLimit(1);
        thread_tracker.setHardLimit(1);
    }

    void disarm()
    {
        total_memory_tracker.setHardLimit(saved_total_hard_limit);
        thread_tracker.setHardLimit(saved_thread_hard_limit);
        CurrentThread::get().untracked_memory_limit = saved_untracked_limit;
        CurrentMemoryTracker::setMinAllocationSizeBytesToThrow(saved_min_alloc_to_throw);
    }

private:
    MemoryTracker & thread_tracker;
    const Int64 saved_untracked_limit;
    const Int64 saved_thread_hard_limit;
    const Int64 saved_total_hard_limit;
    const UInt64 saved_min_alloc_to_throw;
};

/// True if a plain tracked allocation is refused, i.e. the limit is armed and nothing blocks the exception.
bool allocationIsRefused()
{
    try
    {
        /// A direct call: the compiler may omit the allocation of an unused new-expression, not a call of `operator new`.
        ::operator delete(::operator new(4096));
    }
    catch (const Exception & e)
    {
        return e.code() == ErrorCodes::MEMORY_LIMIT_EXCEEDED;
    }
    return false;
}

}

TEST(AbslAllocator, GrowthDoesNotThrowOnMemoryLimit)
{
    MainThreadStatus::getInstance();

    AbslFlatHashMap<UInt64, UInt64> map;
    for (UInt64 key = 0; key < 1000; ++key)
        map.emplace(key, key);
    const size_t capacity_before = map.capacity();

    MemoryLimitReached limit;
    std::exception_ptr error;
    UInt64 next_key = 1000;
    limit.arm();
    try
    {
        while (map.capacity() == capacity_before && next_key < 1'000'000)
        {
            map.emplace(next_key, next_key);
            ++next_key;
        }
    }
    catch (...)
    {
        error = std::current_exception();
    }
    const bool refused_after = allocationIsRefused();
    limit.disarm();

    EXPECT_FALSE(error);
    EXPECT_TRUE(refused_after);
    EXPECT_GT(map.capacity(), capacity_before);
    size_t found = 0;
    for (UInt64 key = 0; key < next_key; ++key)
        if (map.contains(key))
            ++found;
    EXPECT_EQ(found, next_key);
}

TEST(AbslAllocator, ConstructionDoesNotThrowOnMemoryLimit)
{
    MainThreadStatus::getInstance();

    AbslFlatHashMap<String, UInt64> map;
    map.reserve(16);
    const String key(1000, 'x');

    MemoryLimitReached limit;
    std::exception_ptr error;
    limit.arm();
    try
    {
        map.emplace(key, 1);
    }
    catch (...)
    {
        error = std::current_exception();
    }
    const bool refused_after = allocationIsRefused();
    limit.disarm();

    EXPECT_FALSE(error);
    EXPECT_TRUE(refused_after);
    EXPECT_EQ(map.size(), 1);
    EXPECT_EQ(map.at(key), 1);
}

#endif
