#include <Columns/ColumnCacheMemory.h>
#include <Columns/IColumn.h>
#include <Common/MemoryTrackerBlockerInThread.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/memory.h>
#include <algorithm>
#include <atomic>
#include <iterator>
#include <mutex>

namespace DB
{

namespace
{

/// Keep evicted server-owned columns alive while a query still holds them.
/// The memory has to be released under `MemoryTrackerBlockerInThread`, and the query would release it
/// unblocked when it drops its reference, so the column is kept here until the query is done with it.
/// Never destroyed: an entry can outlive every static.
struct ParkedColumns
{
    std::mutex mutex;
    VectorWithMemoryTracking<ColumnPtr> columns TSA_GUARDED_BY(mutex);
    std::atomic<size_t> count{0};

    /// Both block the global tracker too, so that their own allocations cannot reach `autoResize`, which
    /// evicts entries and so parks columns itself. A free under the blocker still reaches the global
    /// tracker, see `MemoryTracker::free`.
    void park(ColumnPtr column)
    {
        MemoryTrackerBlockerInThread not_charged_to_query_or_user(VariableContext::Global);
        std::lock_guard lock(mutex);
        columns.push_back(std::move(column));
        count.store(columns.size(), std::memory_order_relaxed);
    }

    /// Release the columns nobody else holds any more. Nobody can take a new reference to a parked
    /// column, so one whose only holder is this list stays so.
    void releaseUnused()
    {
        if (count.load(std::memory_order_relaxed) == 0)
            return;

        MemoryTrackerBlockerInThread not_charged_to_query_or_user(VariableContext::Global);
        VectorWithMemoryTracking<ColumnPtr> unused;
        {
            if (!mutex.try_lock())
                return;
            std::lock_guard lock(mutex, std::adopt_lock);
            auto in_use_end = std::partition(columns.begin(), columns.end(), [](const ColumnPtr & column) { return column->use_count() > 1; });
            std::move(in_use_end, columns.end(), std::back_inserter(unused));
            columns.erase(in_use_end, columns.end());
            count.store(columns.size(), std::memory_order_relaxed);
        }
    }
};

ParkedColumns & parkedColumns()
{
    static auto * parked = new ParkedColumns;
    return *parked;
}

}

void releaseCachedColumn(ColumnPtr & column)
{
    if (column->use_count() > 1)
        parkedColumns().park(std::move(column));
    else
        column.reset();
}

void releaseUnusedCachedColumns()
{
    parkedColumns().releaseUnused();
}

/// What the query was charged for `column`: its data, and the column objects, as `operator new` charged them.
/// A `LowCardinality` dictionary shared by N entries is counted N times, so the query is undercounted by up to
/// N - 1 dictionaries while it runs (its user is not). Accepted: bounded by the dictionary size.
size_t chargedBytesOfColumn(const IColumn & column)
{
    size_t bytes = column.allocatedBytes() + ::Memory::getActualAllocationSize(column.sizeOfObject());
    column.forEachSubcolumnRecursively([&](const IColumn & subcolumn) { bytes += ::Memory::getActualAllocationSize(subcolumn.sizeOfObject()); });
    return bytes;
}

}
