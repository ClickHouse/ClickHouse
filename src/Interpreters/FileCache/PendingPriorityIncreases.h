#pragma once

#include <algorithm>
#include <atomic>
#include <list>
#include <memory>
#include <boost/container/static_vector.hpp>
#include <Interpreters/FileCache/FileCache_fwd.h>
#include <Interpreters/FileCache/IFileCachePriority.h>

namespace DB
{

struct PriorityIncrease
{
    std::weak_ptr<IFileCachePriority::Entry> entry;
    std::list<IFileCachePriority::EntryPtr>::iterator iterator;
};

/// Increases popped from `PendingPriorityIncreases`, in a fixed capacity so that popping does not allocate.
/// Fits the largest `pop`, or a full buffer plus the increase of the hit which found it full.
using PriorityIncreases = boost::container::static_vector<
    PriorityIncrease,
    std::max(FILECACHE_MAX_BATCH_PRIORITY_INCREASE_MAX_APPLIED_PER_LOCK, FILECACHE_MAX_BATCH_PRIORITY_INCREASE_BUFFER_SIZE) + 1>;

/// Priority increases recorded by cache hits and not yet applied to the priority queue
class PendingPriorityIncreases
{
public:
    /// As many buffers as CPU cores, of `buffer_size` increases each, rounded up to a power of two.
    explicit PendingPriorityIncreases(size_t buffer_size);
    ~PendingPriorityIncreases();

    /// Approximate: adds and pops running at the same time can change the count while it is read.
    [[nodiscard]] size_t getSizeApprox() const;

    enum class AddResult
    {
        Full,
        Added,
        AddedAndShouldApply,
    };

    /// Returns `Full`, without moving from `increase`, if the buffer of the calling thread is full, and `AddedAndShouldApply`
    /// if the buffer now holds enough increases for the caller to wake the task which applies them.
    [[nodiscard]] AddResult tryAdd(PriorityIncrease & increase);

    /// Moves up to `max_increases` increases to the end of `increases`. Increases of one thread keep their order.
    /// The write lock of the queue makes the callers pop one at a time.
    void pop(PriorityIncreases & increases, size_t max_increases, const CachePriorityGuard::WriteLock &);

    /// Same, for the increases in the buffer which the calling thread adds to, up to the first one still being written.
    void popBufferOfCurrentThread(PriorityIncreases & increases, const CachePriorityGuard::WriteLock &);

private:
    class Buffers;
    std::unique_ptr<Buffers> buffers;
};

}
