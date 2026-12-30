#include <DataTypes/DataTypeAggregateFunction.h>
#include <IO/NullWriteBuffer.h>
#include <Processors/Formats/LazyOutputFormat.h>
#include <Processors/Formats/IInputFormat.h>
#include <Processors/Port.h>
#include <Processors/Transforms/AggregatingTransform.h>
#include <Common/Scheduler/CurrentCPULease.h>
#include <Common/saturatedDuration.h>


namespace DB
{

namespace
{

/// `allocatedBytes` misses the memory of aggregate function states and of the paths and type names in `JSON` and `Dynamic`.
bool allocatedBytesCountsAllMemory(const Block & header)
{
    return std::ranges::none_of(
        header,
        [](const ColumnWithTypeAndName & column) { return hasAggregateFunctionType(column.type) || column.type->hasDynamicStructure(); });
}

/// Gives the CPU slot of the thread back before a wait. Releases `lock` meanwhile, so the condition has to be checked again.
void parkCPULease(std::unique_lock<std::mutex> & lock, std::optional<CPULeaseParkGuard> & park)
{
    lock.unlock();
    park.emplace();
    lock.lock();
}

}

NullWriteBuffer LazyOutputFormat::out;

LazyOutputFormat::LazyOutputFormat(SharedHeader header, bool buffer_small_chunks)
    : IOutputFormat(header, out)
    , queue(buffer_small_chunks && allocatedBytesCountsAllMemory(*header))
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

bool LazyOutputFormat::ChunkQueue::push(Chunk chunk)
{
    /// The row mask of a chunk read from a file is not a part of its columns, and can be larger than the rows that passed it.
    size_t chunk_bytes = 0;
    if (buffersSmallChunks())
    {
        chunk_bytes = chunk.allocatedBytes();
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

void LazyOutputFormat::ChunkQueue::finish() noexcept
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

bool LazyOutputFormat::ChunkQueue::empty() const
{
    std::lock_guard lock(mutex);
    return chunks.empty();
}

}
