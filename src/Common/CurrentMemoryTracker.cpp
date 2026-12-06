#include <Common/CurrentMemoryTracker.h>
#include <Common/CurrentThread.h>
#include <Common/ThreadStatus.h>
#include <Common/Exception.h>
#include <Common/MemoryTracker.h>
#include <Common/LockMemoryExceptionInThread.h>
#include <Common/MemoryTrackerBlockerInThread.h>
#include <Common/PerCPUMemory.h>

#include <algorithm>
#include <atomic>
#include <limits>
#include <tuple>


#ifdef MEMORY_TRACKER_DEBUG_CHECKS
constinit FiberLocal<bool, FiberLocalSlot::MEMORY_TRACKER_ALWAYS_THROW_ON_ALLOCATION> memory_tracker_always_throw_logical_error_on_allocation;
#endif

namespace
{
    std::atomic<UInt64> min_allocation_size_to_throw_on_memory_limit{std::numeric_limits<UInt64>::max()};
}

namespace DB
{
namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}
}

namespace
{

MemoryTracker * getMemoryTracker()
{
    if (auto * thread_memory_tracker = DB::CurrentThread::getMemoryTracker())
        return thread_memory_tracker;

    /// total_memory_tracker can be used before MainThreadStatus is initialized,
    /// but only after its own initialization and before teardown.
    if (DB::MainThreadStatus::initialized() || isTotalMemoryTrackerInitialized())
        return &total_memory_tracker;

    return nullptr;
}

}

using DB::current_thread;

namespace
{

/// Whether an enforced allocation of the thread checks the limit of its query now: blockers and locks of the memory
/// exceptions, e.g. while logging, skip the check, and a thread switched to the server tracker, e.g. by a connection
/// pool, does not reach the tracker of its query.
bool canCheckQueryLimit(MemoryTracker * memory_tracker)
{
    if (MemoryTrackerBlockerInThread::isBlocked(VariableContext::Process)
        || LockMemoryExceptionInThread::isBlocked(VariableContext::Process, /*fault_injection=*/ false) || std::uncaught_exceptions())
        return false;

    for (MemoryTracker * tracker = memory_tracker; tracker; tracker = tracker->getParent())
    {
        if (tracker->level == VariableContext::Process)
            return true;
    }
    return false;
}

}

AllocationTrace CurrentMemoryTracker::allocImpl(Int64 size, bool enforce_memory_limit)
{
#ifdef MEMORY_TRACKER_DEBUG_CHECKS
    if (unlikely(memory_tracker_always_throw_logical_error_on_allocation))
    {
        memory_tracker_always_throw_logical_error_on_allocation = false;
        throw DB::Exception(DB::ErrorCodes::LOGICAL_ERROR, "Memory tracker: allocations not allowed.");
    }
#endif

    if (auto * memory_tracker = getMemoryTracker())
    {
        /// Optimization (needed for ARM only) as current_thread is a FiberLocal
        DB::ThreadStatus * cur_thread = current_thread;
        if (!cur_thread)
        {
            /// total_memory_tracker only, ignore untracked_memory
            return memory_tracker->allocImpl(size, enforce_memory_limit);
        }

        /// Make sure we do memory tracker calls with the correct level in MemoryTrackerBlockerInThread.
        /// E.g. suppose allocImpl is called twice: first for 2 MB with blocker set to
        /// VariableContext::User, then for 3 MB with no blocker. This should increase the
        /// Global memory tracker by 5 MB and the User memory tracker by 3 MB. So we can't group
        /// these two calls into one memory_tracker->allocImpl call.
        VariableContext blocker_level = MemoryTrackerBlockerInThread::getLevel();
        if (blocker_level != cur_thread->untracked_memory_blocker_level)
        {
            cur_thread->flushUntrackedMemory();
        }
        cur_thread->untracked_memory_blocker_level = blocker_level;

        DB::PerCPUMemoryThreadState previous_per_cpu = cur_thread->per_cpu_untracked_memory;
        Int64 new_untracked_memory = cur_thread->untracked_memory.add(size);
        Int64 previous_untracked_memory = new_untracked_memory - size;

        /// The trackers already hold the unchecked flushes, so an enforced call of any size checks them against the limits.
        const bool check_unchecked_flushes = enforce_memory_limit
            && cur_thread->untracked_memory_flushed_unchecked > cur_thread->untracked_memory_limit && canCheckQueryLimit(memory_tracker);

        /// Flush when the per-thread cap is hit, or when the per-CPU budget cannot cover the deferral.
        if (new_untracked_memory > cur_thread->untracked_memory_limit || check_unchecked_flushes
            || !DB::per_cpu_memory.sync(new_untracked_memory, cur_thread->per_cpu_untracked_memory))
        {
            DB::per_cpu_memory.release(cur_thread->per_cpu_untracked_memory);

            cur_thread->untracked_memory.store(0);

            try
            {
                /// We cannot return the AllocationTrace from here, since its sample_probability was calculated on the (batched) flushed size, which may not match the original allocation size.
                if (new_untracked_memory > 0)
                {
                    std::ignore = memory_tracker->allocImpl(new_untracked_memory, enforce_memory_limit, /*query_tracker=*/ nullptr, /*_sample_probability=*/ 0.0);
                }
                else
                {
                    /// Checked before the free, so that a throw leaves nothing to undo.
                    if (check_unchecked_flushes)
                        std::ignore = memory_tracker->allocImpl(0, /*enforce_memory_limit=*/ true, /*query_tracker=*/ nullptr, /*_sample_probability=*/ 0.0);
                    std::ignore = memory_tracker->free(-new_untracked_memory, /*_sample_probability=*/ 0.0);
                }
            }
            catch (...)
            {
                cur_thread->untracked_memory.add(previous_untracked_memory);
                DB::per_cpu_memory.rollback(cur_thread->per_cpu_untracked_memory, previous_per_cpu);
                throw;
            }

            /// A flush that did not check the limit leaves the unchecked flushes to the next allocation.
            if (enforce_memory_limit && canCheckQueryLimit(memory_tracker))
                cur_thread->untracked_memory_flushed_unchecked = 0;
        }

        return AllocationTrace(cur_thread->getEffectiveSampleProbability(size));
    }

    return AllocationTrace(0);
}

Int64 CurrentMemoryTracker::getHeadroom()
{
    Int64 headroom = std::numeric_limits<Int64>::max();
    for (MemoryTracker * memory_tracker = getMemoryTracker(); memory_tracker; memory_tracker = memory_tracker->getParent())
    {
        const Int64 limit = memory_tracker->getHardLimit();
        if (limit > 0)
            headroom = std::min(headroom, limit - memory_tracker->get());
    }
    return headroom;
}

void CurrentMemoryTracker::check()
{
    if (auto * memory_tracker = getMemoryTracker())
        std::ignore = memory_tracker->allocImpl(0, true);
}

AllocationTrace CurrentMemoryTracker::alloc(Int64 size)
{
    return allocImpl(size, /*enforce_memory_limit=*/ true);
}

AllocationTrace CurrentMemoryTracker::allocNoThrow(Int64 size)
{
    return allocImpl(size, /*enforce_memory_limit=*/ false);
}

AllocationTrace CurrentMemoryTracker::allocThrow(Int64 size)
{
    const bool enforce_memory_limit = static_cast<UInt64>(size) >= min_allocation_size_to_throw_on_memory_limit.load(std::memory_order_relaxed);
    return allocImpl(size, enforce_memory_limit);
}

void CurrentMemoryTracker::setMinAllocationSizeBytesToThrow(UInt64 value)
{
    min_allocation_size_to_throw_on_memory_limit.store(
        value == 0 ? std::numeric_limits<UInt64>::max() : value,
        std::memory_order_relaxed);
}

UInt64 CurrentMemoryTracker::getMinAllocationSizeBytesToThrow()
{
    const auto value = min_allocation_size_to_throw_on_memory_limit.load(std::memory_order_relaxed);
    return value == std::numeric_limits<UInt64>::max() ? 0 : value;
}

AllocationTrace CurrentMemoryTracker::free(Int64 size)
{
    return freeImpl(size, size);
}

AllocationTrace CurrentMemoryTracker::freeWithSampleSize(Int64 size, Int64 sample_size)
{
    return freeImpl(size, sample_size);
}

AllocationTrace CurrentMemoryTracker::freeImpl(Int64 size, Int64 sample_size)
{
    if (auto * memory_tracker = getMemoryTracker())
    {
        /// Optimization (needed for ARM only) as current_thread is a FiberLocal
        DB::ThreadStatus * cur_thread = current_thread;
        if (!cur_thread)
        {
            if (size == sample_size) [[likely]]
                return memory_tracker->free(size);

            /// Without a thread, `allocImpl` samples by the configuration of the tracker itself.
            std::ignore = memory_tracker->free(size, /*_sample_probability=*/ 0.0);
            if (!memory_tracker->isSizeOkForSampling(sample_size))
                return AllocationTrace(0);
            return AllocationTrace(memory_tracker->getResolvedSampleConfig().probability);
        }

        VariableContext blocker_level = MemoryTrackerBlockerInThread::getLevel();
        if (blocker_level != cur_thread->untracked_memory_blocker_level)
        {
            cur_thread->flushUntrackedMemory();
        }
        cur_thread->untracked_memory_blocker_level = blocker_level;

        Int64 new_untracked_memory = cur_thread->untracked_memory.add(-size);

        /// Flush when the per-thread cap is hit, or when the per-CPU budget cannot cover the deferral.
        if (new_untracked_memory < -cur_thread->untracked_memory_limit
            || !DB::per_cpu_memory.sync(new_untracked_memory, cur_thread->per_cpu_untracked_memory))
        {
            DB::per_cpu_memory.release(cur_thread->per_cpu_untracked_memory);

            cur_thread->untracked_memory.store(0);
            /// We cannot return the AllocationTrace from here, since its sample_probability was calculated on the (batched) flushed size, which may not match the original allocation size.
            if (new_untracked_memory > 0)
                std::ignore = memory_tracker->allocImpl(new_untracked_memory, /*enforce_memory_limit=*/ false, /*query_tracker=*/ nullptr, /*_sample_probability=*/ 0.0);
            else
                std::ignore = memory_tracker->free(-new_untracked_memory, /*_sample_probability=*/ 0.0);
        }

        return AllocationTrace(cur_thread->getEffectiveSampleProbability(sample_size));
    }

    return AllocationTrace(0);
}

void CurrentMemoryTracker::injectFault()
{
    if (auto * memory_tracker = getMemoryTracker())
        memory_tracker->injectFault();
}
