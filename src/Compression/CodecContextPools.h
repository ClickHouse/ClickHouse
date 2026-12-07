#pragma once

#include <Common/CurrentMemoryTracker.h>
#include <Common/MemoryTracker.h>
#include <Common/MemoryTrackerBlockerInThread.h>
#include <Common/PerCPU.h>
#include <Common/ServerOwnedMemory.h>
#include <Common/getNumberOfCPUCoresToUse.h>
#include <base/types.h>

#include <atomic>
#include <memory>
#include <mutex>
#include <tuple>

namespace DB
{

/// Server-owned pools of idle contexts of a codec: the working memory that a codec needs for the time of one block
/// and that keeps nothing of the block afterwards. A codec takes a context for a call and puts it back, so the memory
/// is not allocated, and its pages are not taken from the OS again, for every block.
///
/// There is one pool per CPU for each pool index. Idle contexts take at most two of the largest pooled contexts
/// per usable core in all. Pools are intrusive lists, so that returning a context never allocates.
///
/// `Context` has:
/// - `static constexpr size_t num_pool_indices`: contexts of different pool indices are not interchangeable;
/// - `static constexpr size_t max_pooled_size`: the size in bytes of the largest context that is pooled;
/// - `size_t poolIndex() const`;
/// - `bool canBePooled() const`: false for a context that is too large or that no later call can use;
/// - `Int64 trackedSize() const`: the memory of the context as the memory tracker counts it;
/// - `Context * next`: the next idle context in the same pool.
template <typename Context>
class CodecContextPools
{
public:
    /// An idle context from the pool of the current CPU, or else of another CPU (threads roam over CPUs), or nullptr.
    static std::unique_ptr<Context> take(size_t index)
    {
        auto & state = getState();
        auto & of_index = state.of_index[index];
        const size_t num_cpus = numCPUs();
        const size_t current = currentCPU();
        for (size_t i = 0; i < num_cpus && of_index.num_idle.load(std::memory_order_relaxed) > 0; ++i)
        {
            auto & pool = of_index.pools[(current + i) % num_cpus];
            Context * context = nullptr;
            {
                std::lock_guard lock(pool.mutex);
                context = pool.head;
                if (context)
                {
                    pool.head = context->next;
                    --of_index.num_idle;
                }
            }
            if (context)
            {
                context->next = nullptr;
                state.idle_bytes.fetch_sub(context->trackedSize(), std::memory_order_relaxed);
                return std::unique_ptr<Context>(context);
            }
        }
        return nullptr;
    }

    /// Moves `context` into the pool of the current CPU, unless it cannot be pooled or does not fit in the budget:
    /// then it stays with the caller and false is returned.
    static bool tryPut(std::unique_ptr<Context> & context)
    {
        if (!context->canBePooled())
            return false;

        auto & state = getState();
        const size_t index = context->poolIndex();
        auto & of_index = state.of_index[index];
        const Int64 size = context->trackedSize();
        while (!tryReserve(state, size))
        {
            /// The budget is held by contexts of other pool indices only: the workload has changed, so make room for this one.
            if (of_index.num_idle.load(std::memory_order_relaxed) > 0 || !evictOther(index))
                return false;
        }

        auto & pool = of_index.pools[currentCPU()];
        std::lock_guard lock(pool.mutex);
        context->next = pool.head;
        pool.head = context.release();
        ++of_index.num_idle;
        return true;
    }

private:
    struct Pool
    {
        std::mutex mutex;
        Context * head = nullptr;
    };

    struct PoolsOfIndex
    {
        std::atomic<size_t> num_idle = 0;
        std::unique_ptr<Pool[]> pools;
    };

    struct State
    {
        PoolsOfIndex of_index[Context::num_pool_indices];
        std::atomic<Int64> idle_bytes = 0;
    };

    static size_t numCPUs()
    {
        static const size_t num_cpus = PerCPU::getNumPossibleCPUs();
        return num_cpus;
    }

    static size_t currentCPU() { return static_cast<size_t>(PerCPU::getCurrentCPU()) % numCPUs(); }

    static State & getState()
    {
        static State * state = []
        {
            ServerOwnedMemoryScope server_owned;
            auto * res = new State;
            for (auto & of_index : res->of_index)
                of_index.pools = std::make_unique<Pool[]>(numCPUs());
            return res;
        }();
        return *state;
    }

    static bool tryReserve(State & state, Int64 size)
    {
        const Int64 budget = 2 * static_cast<Int64>(getNumberOfCPUCoresToUse()) * static_cast<Int64>(Context::max_pooled_size);
        if (state.idle_bytes.fetch_add(size, std::memory_order_relaxed) + size <= budget)
            return true;
        state.idle_bytes.fetch_sub(size, std::memory_order_relaxed);
        return false;
    }

    /// Frees an idle context of another pool index; false if there is none.
    static bool evictOther(size_t index)
    {
        for (size_t i = 1; i < Context::num_pool_indices; ++i)
        {
            if (auto victim = take((index + i) % Context::num_pool_indices))
            {
                ServerOwnedMemoryScope server_owned;
                victim.reset();
                return true;
            }
        }
        return false;
    }
};

/// Moves the charge of a pooled context between the global tracker and the query: a context that is in a pool is
/// counted by the global tracker only, and a query can be charged for the context while it uses it.
inline void chargeQueryForPooledContext(Int64 bytes)
{
    std::ignore = bytes > 0 ? CurrentMemoryTracker::allocNoThrow(bytes) : CurrentMemoryTracker::free(-bytes);
    MemoryTrackerBlockerInThread blocker(VariableContext::Global);
    total_memory_tracker.adjustWithUntrackedMemory(-bytes);
}

/// Charges the query for a context that it took out of a pool the way an allocation of the same size is charged:
/// the memory limits are checked, and if one is exceeded, `MEMORY_LIMIT_EXCEEDED` is thrown and nothing is charged.
/// So whether a query that has no memory for the context fails does not depend on what was in the pools.
inline void chargeQueryForTakenContextWithLimits(Int64 bytes)
{
    /// The global tracker counts the context already. It is taken from there first, so that the context
    /// is not counted twice when the limits are checked.
    {
        MemoryTrackerBlockerInThread blocker(VariableContext::Global);
        total_memory_tracker.adjustWithUntrackedMemory(-bytes);
    }

    try
    {
        std::ignore = CurrentMemoryTracker::alloc(bytes);
    }
    catch (...)
    {
        MemoryTrackerBlockerInThread blocker(VariableContext::Global);
        total_memory_tracker.adjustWithUntrackedMemory(bytes);
        throw;
    }
}

}
