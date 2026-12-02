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

/// Increases popped from `PendingPriorityIncreases`. On the stack, so that popping does not allocate.
/// One more than a full buffer, for the hit which found it full.
using PriorityIncreases = boost::container::static_vector<
    PriorityIncrease,
    std::max(FILECACHE_MAX_BATCH_PRIORITY_INCREASE_MAX_APPLIED_PER_LOCK, FILECACHE_MAX_BATCH_PRIORITY_INCREASE_BUFFER_SIZE) + 1>;

/// Priority increases recorded by cache hits and not yet applied to the priority queue
class PendingPriorityIncreases
{
public:
    /// As many buffers as CPU cores, of `buffer_size` increases each.
    explicit PendingPriorityIncreases(size_t buffer_size);
    ~PendingPriorityIncreases();

    /// Current number of pending priority increases taken lock-free, i.e. does not account concurrent changes.
    [[nodiscard]] size_t getSizeApprox() const;

    enum class AddResult
    {
        Full,
        Added,
        AddedAndHalfFull,
    };

    /// Returns `Full`, without moving from `increase`, if the buffer of the calling thread is full, and `AddedAndHalfFull`
    /// if this increase filled the buffer to half.
    [[nodiscard]] AddResult tryAdd(PriorityIncrease & increase);

    /// Moves up to `max_increases` increases to the end of `increases`. Increases of one thread keep their order.
    /// The write lock of the queue makes the callers pop one at a time.
    void pop(PriorityIncreases & increases, size_t max_increases, const CachePriorityGuard::WriteLock &);

    /// Same, for all the increases in the buffer which the calling thread adds to.
    void popBufferOfCurrentThread(PriorityIncreases & increases, const CachePriorityGuard::WriteLock &);

private:
    class Buffers;
    std::unique_ptr<Buffers> buffers;
};

}
