#include <Interpreters/FileCache/PendingPriorityIncreases.h>

#include <algorithm>
#include <bit>
#include <cstddef>
#include <utility>
#include <vector>
#include <Common/Exception.h>
#include <Common/NonblockingBoundedQueue.h>
#include <Common/getNumberOfCPUCoresToUse.h>
#include <Interpreters/FileCache/FileCache_fwd.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

/// A buffer rounds its capacity up to a power of two, and `PriorityIncreases` has room for a buffer of the maximum size.
static_assert(std::has_single_bit(FILECACHE_MAX_BATCH_PRIORITY_INCREASE_BUFFER_SIZE));

/// Cache hits add increases concurrently. Increases are popped to be applied, always under the write lock of the queue,
/// so one pop runs at a time.
class PendingPriorityIncreases::Buffers
{
public:
    Buffers(size_t buffers_count, size_t buffer_size)
        : buffers(buffers_count)
    {
        for (auto & buffer : buffers)
            buffer.init(buffer_size);
    }

    [[nodiscard]] size_t getSizeApprox() const
    {
        size_t size = 0;
        for (const auto & buffer : buffers)
            size += buffer.size();
        return size;
    }

    AddResult tryAdd(PriorityIncrease & increase)
    {
        auto & buffer = getBufferOfCurrentThread();
        size_t size_after_add = 0;
        if (!buffer.tryPush(increase, &size_after_add))
            return AddResult::Full;
        /// Checks for exactly half so that a buffer which fills up reports it once. The report is missed if a pop left the
        /// buffer above half, or runs during the add.
        return size_after_add == buffer.capacity() / 2 ? AddResult::AddedAndShouldApply : AddResult::Added;
    }

    void pop(PriorityIncreases & increases, size_t max_increases)
    {
        size_t i = 0;
        for (; i < buffers.size(); ++i)
        {
            max_increases -= popBuffer(buffers[(first_buffer_to_pop + i) % buffers.size()], increases, max_increases);
            if (!max_increases)
                break;
        }
        /// Each pop starts one buffer later than the previous one stopped, so that the first buffers are not always popped first.
        first_buffer_to_pop = (first_buffer_to_pop + i + 1) % buffers.size();
    }

    void popBufferOfCurrentThread(PriorityIncreases & increases)
    {
        auto & buffer = getBufferOfCurrentThread();
        popBuffer(buffer, increases, buffer.capacity());
    }

private:
    using Buffer = NonblockingBoundedQueue<PriorityIncrease>;

    static size_t popBuffer(Buffer & buffer, PriorityIncreases & increases, size_t max_increases)
    {
        const size_t free_space_in_increases = PriorityIncreases::capacity() - increases.size();
        const size_t max_count = std::min({max_increases, buffer.capacity(), free_space_in_increases});
        /// Stops at the first increase which is not written yet: its add has taken the position but not finished.
        return buffer.tryPopBatch(max_count, [&](PriorityIncrease && increase) noexcept { increases.push_back(std::move(increase)); });
    }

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
