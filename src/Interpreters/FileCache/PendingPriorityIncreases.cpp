#include <Interpreters/FileCache/PendingPriorityIncreases.h>

#include <algorithm>
#include <cstddef>
#include <type_traits>
#include <utility>
#include <vector>
#include <Common/CacheLine.h>
#include <Common/Exception.h>
#include <Common/getNumberOfCPUCoresToUse.h>
#include <Interpreters/FileCache/FileCache_fwd.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

/// Cache hits add increases concurrently. Increases are popped to be applied, always under the write lock of the queue,
/// so one pop runs at a time. An add takes the next position by incrementing `add_position`, writes its increase into the
/// slot, then sets the slot's `sequence` to mark it written. A pop takes slots in order while they are marked written, and
/// sets `sequence` so that each slot is free for the next pass. Positions only grow, they are not reset to 0 after the last
/// slot: position `p` uses slot `p % slots.size()`, so `add_position - pop_position` is the number of increases not yet popped.
class PendingPriorityIncreases::Buffers
{
public:
    Buffers(size_t buffers_count, size_t buffer_size)
        : buffers(buffers_count)
    {
        for (auto & buffer : buffers)
            buffer.createSlots(buffer_size);
    }

    [[nodiscard]] size_t getSizeApprox() const
    {
        size_t size = 0;
        for (const auto & buffer : buffers)
            size += buffer.getSizeApprox();
        return size;
    }

    AddResult tryAdd(PriorityIncrease & increase)
    {
        return getBufferOfCurrentThread().tryAdd(increase);
    }

    void pop(PriorityIncreases & increases, size_t max_increases)
    {
        size_t i = 0;
        for (; i < buffers.size(); ++i)
        {
            max_increases -= buffers[(first_buffer_to_pop + i) % buffers.size()].pop(increases, max_increases);
            if (!max_increases)
                break;
        }
        /// Each pop starts one buffer later than the previous one stopped, so that the first buffers are not always popped first.
        first_buffer_to_pop = (first_buffer_to_pop + i + 1) % buffers.size();
    }

    void popBufferOfCurrentThread(PriorityIncreases & increases) { getBufferOfCurrentThread().popAll(increases); }

private:
    struct Slot
    {
        /// For an add position `position` which maps to this slot, `sequence` equals `position` while the slot is free,
        /// `position + 1` once its increase is written, and `position + slots.size()` once popped (free for the next pass).
        /// Needs at least 2 slots, otherwise "written" and "free for the next pass" are the same value.
        std::atomic<size_t> sequence = 0;
        PriorityIncrease increase;
    };

    class Buffer
    {
    public:
        void createSlots(size_t slots_count)
        {
            slots = std::vector<Slot>(slots_count);
            for (size_t i = 0; i < slots.size(); ++i)
                slots[i].sequence.store(i, std::memory_order_relaxed);
        }

        AddResult tryAdd(PriorityIncrease & increase)
        {
            /// If the move threw after the slot is taken, the slot would never be marked written, and pops would stop at it forever.
            static_assert(std::is_nothrow_move_assignable_v<PriorityIncrease>);

            size_t position = add_position.load(std::memory_order_relaxed);
            while (true)
            {
                auto & slot = slots[position % slots.size()];
                const size_t sequence = slot.sequence.load(std::memory_order_acquire);
                /// The slot is still used by the previous pass and not popped yet: the buffer is full.
                if (sequence < position)
                    return AddResult::Full;

                if (sequence > position)
                {
                    /// Another add has already taken this position, so retry with the current `add_position`.
                    position = add_position.load(std::memory_order_relaxed);
                    continue;
                }

                if (!add_position.compare_exchange_weak(position, position + 1, std::memory_order_relaxed))
                    continue;

                slot.increase = std::move(increase);
                slot.sequence.store(position + 1, std::memory_order_release);
                return isHalfFullWith(position) ? AddResult::AddedAndHalfFull : AddResult::Added;
            }
        }

        /// Whether adding the increase at `position` made the buffer exactly half full. Checks for exactly half so that a buffer
        /// which fills up reports it once. The report is missed if a pop left the buffer above half, or runs during this add.
        bool isHalfFullWith(size_t position) const
        {
            return position + 1 - pop_position.load(std::memory_order_relaxed) == (slots.size() + 1) / 2;
        }

        size_t pop(PriorityIncreases & increases, size_t max_increases)
        {
            static_assert(std::is_nothrow_move_constructible_v<PriorityIncrease>);

            const size_t max_count = std::min({max_increases, slots.size(), PriorityIncreases::capacity() - increases.size()});
            size_t position = pop_position.load(std::memory_order_relaxed);
            size_t count = 0;
            for (; count < max_count; ++count, ++position)
            {
                auto & slot = slots[position % slots.size()];
                /// Stop at the first slot which is not marked written: it is free, or an add has taken it but not written it yet.
                if (slot.sequence.load(std::memory_order_acquire) != position + 1)
                    break;

                increases.push_back(std::move(slot.increase));
                slot.sequence.store(position + slots.size(), std::memory_order_release);
            }
            /// Only if something was popped: the store invalidates the cache line which every add reads in `isHalfFullWith`.
            if (count)
                pop_position.store(position, std::memory_order_relaxed);
            return count;
        }

        size_t popAll(PriorityIncreases & increases) { return pop(increases, slots.size()); }

        [[nodiscard]] size_t getSizeApprox() const
        {
            /// Relaxed loads may see an older `add_position` than `pop_position`, so the check keeps the subtraction from going
            /// below zero.
            const size_t popped = pop_position.load(std::memory_order_relaxed);
            const size_t added = add_position.load(std::memory_order_relaxed);
            return added > popped ? added - popped : 0;
        }

    private:
        std::vector<Slot> slots;
        /// On separate cache lines, so that the adds' increments of `add_position` do not invalidate `pop_position`, which every add reads.
        alignas(CH_CACHE_LINE_SIZE) std::atomic<size_t> add_position = 0;
        alignas(CH_CACHE_LINE_SIZE) std::atomic<size_t> pop_position = 0;
    };

    Buffer & getBufferOfCurrentThread()
    {
        static std::atomic<size_t> threads_count = 0;
        static thread_local const size_t thread_index = threads_count.fetch_add(1, std::memory_order_relaxed);
        return buffers[thread_index % buffers.size()];
    }

    std::vector<Buffer> buffers;
    /// Used only by pops, which run one at a time, so not atomic.
    size_t first_buffer_to_pop = 0;
};

PendingPriorityIncreases::PendingPriorityIncreases(size_t buffer_size)
{
    /// `FileCacheSettings::validate` rejects such a size.
    if (buffer_size < FILECACHE_MIN_BATCH_PRIORITY_INCREASE_BUFFER_SIZE || buffer_size > FILECACHE_MAX_BATCH_PRIORITY_INCREASE_BUFFER_SIZE)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Buffer size of priority increases is out of range: {}", buffer_size);

    buffers = std::make_unique<Buffers>(std::max(1u, getNumberOfCPUCoresToUse()), buffer_size);
}

PendingPriorityIncreases::~PendingPriorityIncreases() = default;

PendingPriorityIncreases::AddResult PendingPriorityIncreases::tryAdd(PriorityIncrease & increase)
{
    return buffers->tryAdd(increase);
}

void PendingPriorityIncreases::pop(PriorityIncreases & increases, size_t max_increases, const CachePriorityGuard::WriteLock &)
{
    buffers->pop(increases, max_increases);
}

void PendingPriorityIncreases::popBufferOfCurrentThread(PriorityIncreases & increases, const CachePriorityGuard::WriteLock &)
{
    buffers->popBufferOfCurrentThread(increases);
}

size_t PendingPriorityIncreases::getSizeApprox() const
{
    return buffers->getSizeApprox();
}

}
