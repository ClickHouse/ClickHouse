#include <Columns/ColumnAggregateFunction.h>
#include <Columns/ColumnBLOB.h>
#include <IO/NullWriteBuffer.h>
#include <Processors/Formats/LazyOutputFormat.h>
#include <Processors/Formats/IInputFormat.h>
#include <Processors/Port.h>
#include <Processors/Transforms/AggregatingTransform.h>
#include <Common/Scheduler/CurrentCPULease.h>
#include <Common/saturatedDuration.h>


namespace DB
{

NullWriteBuffer LazyOutputFormat::out;

LazyOutputFormat::LazyOutputFormat(SharedHeader header, bool buffer_small_chunks)
    : IOutputFormat(std::move(header), out)
    , queue(buffer_small_chunks ? buffered_chunks : 2, buffer_small_chunks ? buffered_bytes : 0)
{
}

Chunk LazyOutputFormat::getChunk(UInt64 milliseconds)
{
    if (isFinished())
        return {};

    Chunk chunk;
    if (!queue.pop(chunk, milliseconds ? std::optional<UInt64>(milliseconds) : std::nullopt))
        return {};

    if (chunk)
        info.update(chunk.getNumRows(), chunk.allocatedBytes());

    return chunk;
}

Chunk LazyOutputFormat::getTotals()
{
    return std::move(totals);
}

Chunk LazyOutputFormat::getExtremes()
{
    return std::move(extremes);
}

void LazyOutputFormat::setRowsBeforeLimit(size_t rows_before_limit)
{
    info.setRowsBeforeLimit(rows_before_limit);
}

void LazyOutputFormat::setRowsBeforeAggregation(size_t rows_before_aggregation)
{
    info.setRowsBeforeAggregation(rows_before_aggregation);
}

namespace
{

bool hasAggregateFunctionColumn(const IColumn & column)
{
    /// A `ColumnBLOB` of a result that is sent to the initiator keeps the column it serialized.
    if (const auto * blob = typeid_cast<const ColumnBLOB *>(&column))
        return hasAggregateFunctionColumn(*blob->getWrappedColumn());

    bool found = typeid_cast<const ColumnAggregateFunction *>(&column) != nullptr;
    column.forEachSubcolumnRecursively([&](const IColumn & subcolumn)
    {
        found = found || typeid_cast<const ColumnAggregateFunction *>(&subcolumn) != nullptr;
    });
    return found;
}

/// Gives the CPU slot of the thread back before a wait. Releases `lock` meanwhile, so the condition has to be checked again.
void parkCPULease(std::unique_lock<std::mutex> & lock, std::optional<CPULeaseParkGuard> & park)
{
    lock.unlock();
    park.emplace();
    lock.lock();
}

}

bool LazyOutputFormat::ChunkQueue::push(Chunk chunk)
{
    /// `allocatedBytes` counts only the columns. The memory owned by aggregate function states is unknown, so a chunk with them
    /// never counts as small. The row mask of a chunk read from a file can be larger than the rows that passed it.
    size_t chunk_bytes = 0;
    if (max_chunks > min_chunks)
    {
        const bool has_aggregate_states = std::ranges::any_of(
            chunk.getColumns(), [](const ColumnPtr & column) { return hasAggregateFunctionColumn(*column); });
        chunk_bytes = has_aggregate_states ? max_bytes + 1 : chunk.allocatedBytes();
        if (const auto row_numbers = chunk.getChunkInfos().get<ChunkInfoRowNumbers>(); row_numbers && row_numbers->applied_filter)
            chunk_bytes += row_numbers->applied_filter->allocated_bytes();
    }

    std::optional<CPULeaseParkGuard> park;
    {
        std::unique_lock lock(mutex);
        auto ready = [&]
        {
            return finished || chunks.size() < min_chunks || (chunks.size() < max_chunks && bytes + chunk_bytes <= max_bytes);
        };
        if (!ready())
        {
            parkCPULease(lock, park);
            push_condition.wait(lock, ready);
        }
        if (finished)
            return false;
        chunks.emplace_back(std::move(chunk), chunk_bytes);
        bytes += chunk_bytes;
    }
    pop_condition.notify_one();
    return true;
}

bool LazyOutputFormat::ChunkQueue::pop(Chunk & chunk, std::optional<UInt64> timeout_milliseconds)
{
    std::optional<CPULeaseParkGuard> park;
    {
        std::unique_lock lock(mutex);
        auto ready = [&] { return finished || !chunks.empty(); };
        if (!ready())
        {
            parkCPULease(lock, park);
            if (!timeout_milliseconds)
                pop_condition.wait(lock, ready);
            else if (!pop_condition.wait_for(lock, saturatedMilliseconds(*timeout_milliseconds), ready))
                return false;
        }

        if (chunks.empty())
            return false;
        chunk = std::move(chunks.front().first);
        bytes -= chunks.front().second;
        chunks.pop_front();
    }
    push_condition.notify_one();
    return true;
}

void LazyOutputFormat::ChunkQueue::finish()
{
    {
        std::lock_guard lock(mutex);
        finished = true;
    }
    pop_condition.notify_all();
    push_condition.notify_all();
}

void LazyOutputFormat::ChunkQueue::clearAndFinish() noexcept
{
    DequeWithMemoryTracking<std::pair<Chunk, size_t>> cleared;
    {
        std::lock_guard lock(mutex);
        finished = true;
        cleared.swap(chunks);
        bytes = 0;
    }
    pop_condition.notify_all();
    push_condition.notify_all();
}

bool LazyOutputFormat::ChunkQueue::isFinishedAndEmpty() const
{
    std::lock_guard lock(mutex);
    return finished && chunks.empty();
}

}
