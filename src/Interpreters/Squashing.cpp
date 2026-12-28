#include <utility>
#include <vector>
#include <Interpreters/Squashing.h>
#include <Interpreters/InsertDeduplication.h>
#include <Core/Block.h>
#include <Columns/ColumnBatch.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnReplicated.h>
#include <Common/CurrentThread.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/Logger.h>
#include <Common/logger_useful.h>
#include <Common/typeid_cast.h>
#include <base/arithmeticOverflow.h>
#include <base/defines.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

Squashing::Squashing(SharedHeader header_, size_t min_block_size_rows_, size_t min_block_size_bytes_,
                     size_t max_block_size_rows_, size_t max_block_size_bytes_, bool squash_with_strict_limits_)
    : pending(squash_with_strict_limits_)
    , header(std::move(header_))
    , min_block_size_rows(min_block_size_rows_)
    , min_block_size_bytes(min_block_size_bytes_)
    , max_block_size_rows(max_block_size_rows_)
    , max_block_size_bytes(max_block_size_bytes_)
    , squash_with_strict_limits(squash_with_strict_limits_)
{
}

Squashing::Input::Input(Chunk && chunk_, Sizing sizing) : chunk(std::move(chunk_))
{
    if (!chunk.hasRows())
        return;

    /// A selective `JOIN` can retain more data than its selected rows would occupy. On the probe
    /// side there is no output byte limit, so counting stored bytes also avoids sampling the values.
    const bool count_stored_bytes = sizing.replicated_bytes == ReplicatedBytes::Stored;
    if (count_stored_bytes && !sizing.need_output_bytes)
    {
        bytes = chunk.bytes();
        return;
    }

    bool compact = false;
    for (const auto & column : chunk.getColumns())
    {
        const auto * replicated = typeid_cast<const ColumnReplicated *>(column.get());
        const auto expanded_size = replicated && sizing.replicated_bytes == ReplicatedBytes::Exact
            ? replicated->byteSizeOfFull() : column->estimateByteSizeOfFull();
        if (replicated && !count_stored_bytes)
            compact |= replicated->getNestedColumn()->byteSize() > expanded_size;

        const auto size = count_stored_bytes ? column->byteSize() : expanded_size;
        if (common::addOverflow(bytes, size, bytes))
            bytes = std::numeric_limits<size_t>::max();

        if (!sizing.need_output_bytes)
            continue;

        /// Use the size of the one stored row because `byteSizeAt` walks every element of a constant array.
        const auto * column_const = typeid_cast<const ColumnConst *>(column.get());
        size_t output_size = expanded_size;
        if ((column_const && common::mulOverflow(column_const->getDataColumn().byteSize(), column_const->size(), output_size))
            || common::addOverflow(output_bytes, output_size, output_bytes))
            output_bytes = std::numeric_limits<size_t>::max();
    }

    /// A filter can leave two short rows holding a large dictionary alive. The queue budgets
    /// their expanded bytes, so release unused values before accumulating more such chunks.
    if (compact)
        chunk.compactReplicatedColumns();
}

Chunk Squashing::flush()
{
    /// Move all remaining pending data to accumulated (ignore thresholds)

    /// In strict limits mode, the front chunk may be partially consumed (offset_first > 0).
    /// Consume the remaining portion before pulling whole chunks.
    /// In non-strict mode, chunks are never partially consumed, so we skip directly to pulling.
    if (squash_with_strict_limits && !pending.empty() && pending.peekFront())
    {
        size_t rows = pending.peekFront().getNumRows();
        auto result = pending.consumeUpTo(rows);
        accumulated.append(std::move(result.chunk), result.rows, result.bytes, result.offset);
    }

    while (!pending.empty())
    {
        if (!pending.peekFront())
        {
            pending.dropFront();
            continue;
        }

        auto input = pending.pullFront();
        accumulated.append(std::move(input.chunk), input.bytes);
    }

    if (!accumulated)
        return {};

    return convertToChunk();
}

Chunk Squashing::squash(Chunk && input_chunk, SharedHeader header)
{
    if (!input_chunk)
        return std::move(input_chunk);

    auto squash_info = input_chunk.getChunkInfos().extract<ChunksToSquash>();

    if (!squash_info)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "There is no ChunksToSquash in ChunkInfoPtr");

    return squash(std::move(squash_info->data), std::move(input_chunk.getChunkInfos()), std::move(header));
}

Chunk Squashing::squash(ChunksWithOffsetsAndLengths && input_data, Chunk::ChunkInfoCollection && infos, SharedHeader header)
{
    auto input_data_size = input_data.size();
    LOG_TEST(getLogger("squashing"), "input chunks count {}", input_data_size);

    Chunk::ChunkInfoCollection result_info;
    /// merge all infos before squashing the chunks in order to release original block in deduplication info
    for (auto & data : input_data)
    {
        LOG_TEST(getLogger("squashing"), "merge deduplication info debug: {}",
            data.chunk.getChunkInfos().get<DeduplicationInfo>() ? data.chunk.getChunkInfos().get<DeduplicationInfo>()->debug() : "null");
        result_info.mergeWith(std::move(data.chunk.getChunkInfos()));
        data.chunk.setChunkInfos({});
    }
    LOG_TEST(getLogger("squashing"), "merge deduplication info debug: {}",
    infos.get<DeduplicationInfo>() ? infos.get<DeduplicationInfo>()->debug() : "null");
    result_info.mergeWith(std::move(infos));

    auto result = [](ChunksWithOffsetsAndLengths && input_data_) -> Chunk
    {
        auto & front_data = input_data_[0];
        bool no_slice = front_data.length == front_data.chunk.getNumRows();
        if (input_data_.size() == 1 && no_slice)
            /// this is just optimization, no logic changes
            return std::move(input_data_.front().chunk);
        return Squashing::squash(std::move(input_data_));
    }(std::move(input_data));

    // Update original block in deduplication info after squashing
    if (auto deduplication_info = result_info.get<DeduplicationInfo>())
    {
        LOG_TEST(getLogger("squashing"), "Updating original block in deduplication info after squashing, rows: {}, input_chunks count {}, debug: {}",
            result.getNumRows(), input_data_size, deduplication_info->debug());
        deduplication_info->updateOriginalBlock(result, std::move(header));
    }

    result.setChunkInfos(std::move(result_info));

    chassert(result);
    return result;
}

void Squashing::add(Chunk && chunk)
{
    /// Strict insert limits split a chunk using its average row size. A sample can miss a
    /// few large values and change the block boundaries compared with the expanded column.
    const bool exact = squash_with_strict_limits && (min_block_size_bytes || max_block_size_bytes);
    add(Input(std::move(chunk), {
        .replicated_bytes = exact ? Input::ReplicatedBytes::Exact : Input::ReplicatedBytes::Estimate,
        .need_output_bytes = false,
    }));
}

void Squashing::add(Input && input)
{
    if (input.chunk.hasRows())
        pending.pushBack(std::move(input));
}

bool Squashing::canGenerate()
{
    if (squash_with_strict_limits)
    {
        if (!accumulated.empty() && (allMinReached() || oneMaxReached()))
        {
            planned_generate_rows = 0;
            return true;
        }

        if (pending.getRows() == 0)
            return false;

        size_t remaining_max_rows = max_block_size_rows
            ? (accumulated.getRows() >= max_block_size_rows ? 0 : max_block_size_rows - accumulated.getRows())
            : 0;
        size_t remaining_max_bytes = max_block_size_bytes
            ? (accumulated.getBytes() >= max_block_size_bytes ? 0 : max_block_size_bytes - accumulated.getBytes())
            : 0;
        size_t remaining_min_rows = accumulated.getRows() >= min_block_size_rows
            ? 0 : min_block_size_rows - accumulated.getRows();
        size_t remaining_min_bytes = accumulated.getBytes() >= min_block_size_bytes
            ? 0 : min_block_size_bytes - accumulated.getBytes();

        auto plan = pending.planConsumption(
            remaining_max_rows, remaining_max_bytes,
            remaining_min_rows, remaining_min_bytes);

        size_t total_rows = accumulated.getRows() + plan.rows;
        size_t total_bytes = accumulated.getBytes() + plan.bytes;

        if (allMinReached(total_rows, total_bytes) || oneMaxReached(total_rows, total_bytes))
        {
            planned_generate_rows = plan.rows;
            return true;
        }
        return false;
    }

    size_t total_rows = accumulated.getRows() + pending.getRows();
    size_t total_bytes = accumulated.getBytes() + pending.getBytes();

    if (total_rows == 0 && total_bytes == 0)
        return false;
    return oneMinReached(total_rows, total_bytes);
}

Chunk Squashing::generate(bool flush_if_enough_size)
{
    return squash_with_strict_limits ? generateUsingStrictBounds() : generateUsingOneMinBound(flush_if_enough_size);
}

Chunk Squashing::generateUsingStrictBounds()
{
    /// This return happens when we had enough rows or bytes
    /// in accumulated, and  canGenerate() returned true because
    /// of it
    if (planned_generate_rows == 0)
        return convertToChunk();

    chassert(planned_generate_rows <= pending.getRows());

    size_t rows_budget = planned_generate_rows;
    planned_generate_rows = 0;

    while (rows_budget > 0 && !pending.empty())
    {
        if (!pending.peekFront())
        {
            pending.dropFront();
            continue;
        }

        auto result = pending.consumeUpTo(rows_budget);
        rows_budget -= result.rows;
        accumulated.append(std::move(result.chunk), result.rows, result.bytes, result.offset);
    }

    return convertToChunk();
}

Chunk Squashing::generateUsingOneMinBound(bool flush_if_enough_size)
{
    while (!pending.empty())
    {
        auto input = pending.pullFront();

        if (!input.chunk)
            continue;

        /// Just read block is already enough.
        if (oneMinReached(input.chunk.getNumRows(), input.bytes))
        {
            /// If no accumulated data, return just read block.
            if (!accumulated || flush_if_enough_size)
            {
                accumulated.append(std::move(input.chunk), input.bytes);
                return convertToChunk();
            }

            /// Return accumulated data (maybe it has small size) and place new block to accumulated data.
            Chunk res_chunk = convertToChunk();
            accumulated.append(std::move(input.chunk), input.bytes);
            return res_chunk;
        }

        /// Accumulated block is already enough.
        if (oneMinReached())
        {
            /// Return accumulated data and place new block to accumulated data.
            Chunk res_chunk = convertToChunk();
            accumulated.append(std::move(input.chunk), input.bytes);
            return res_chunk;
        }

        /// Pushing data into accumulating vector
        accumulated.append(std::move(input.chunk), input.bytes);

        /// If accumulated data is big enough, we send it
        if (oneMinReached())
            return convertToChunk();
    }

    if (oneMinReached())
        return convertToChunk();

    return {};
}

Chunk Squashing::convertToChunk()
{
    if (accumulated.empty())
        return {};

    auto info = std::make_shared<ChunksToSquash>();

    size_t total_rows = accumulated.getRows();
    info->data = accumulated.extract();

    // It is important that chunk is not empty, it has to have columns even if they are empty
    // Sometimes there are could be no columns in header but not empty rows in chunks
    // That happens when we intend to add defaults for the missing columns after
    auto aggr_chunk = Chunk(header->getColumns(), 0);
    if (header->columns() == 0)
        aggr_chunk = Chunk(header->getColumns(), total_rows);

    aggr_chunk.getChunkInfos().add(std::move(info));
    chassert(aggr_chunk);
    return aggr_chunk;
}

Chunk Squashing::squashWithoutChunkInfo(Chunks && input_chunks)
{
    ChunksWithOffsetsAndLengths data;
    data.reserve(input_chunks.size());
    for (auto & chunk : input_chunks)
    {
        size_t rows = chunk.getNumRows();
        data.emplace_back(std::move(chunk), 0, rows);
    }
    return Squashing::squash(std::move(data));
}

Chunk Squashing::squash(ChunksWithOffsetsAndLengths && input_data)
{
    if (input_data.empty())
        return {};

    size_t rows = 0;
    for (const auto & data : input_data)
        rows += data.length;

    const auto & front_data = input_data.front();
    const bool front_is_whole = front_data.offset == 0 && front_data.length == front_data.chunk.getNumRows();

    /// Information in a chunk, like `DeduplicationInfo`, might break the logic of the algorithm if the chunk is cut.
    if (!front_is_whole && !front_data.chunk.getChunkInfos().empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Chunks for slicing in Squashing must have no additional information.");

    VectorWithMemoryTracking<ColumnBatch::Slice> slices;
    slices.reserve(input_data.size());
    for (auto & data : input_data)
        slices.push_back({data.chunk.detachColumns(), data.offset, data.length});

    Chunk result_chunk(ColumnBatch::concatenate(std::move(slices)), rows);
    chassert(result_chunk);
    return result_chunk;
}

bool Squashing::oneMinReached(size_t rows, size_t bytes) const
{
    return (!min_block_size_rows && !min_block_size_bytes)
        || (min_block_size_rows && rows >= min_block_size_rows)
        || (min_block_size_bytes && bytes >= min_block_size_bytes);
}

bool Squashing::oneMinReached() const
{
    return oneMinReached(accumulated.getRows(), accumulated.getBytes());
};

bool Squashing::allMinReached() const
{
    return allMinReached(accumulated.getRows(), accumulated.getBytes());
}

bool Squashing::allMinReached(size_t rows, size_t bytes) const
{
    return rows >= min_block_size_rows && bytes >= min_block_size_bytes;
}

bool Squashing::oneMaxReached(size_t rows, size_t bytes) const
{
    return (max_block_size_rows && rows >= max_block_size_rows)
        || (max_block_size_bytes && bytes >= max_block_size_bytes);
}

bool Squashing::oneMaxReached() const
{
    return oneMaxReached(accumulated.getRows(), accumulated.getBytes());
}

void Squashing::AccumulatedChunks::append(Chunk && chunk, size_t bytes_to_add)
{
    size_t rows_to_add = chunk.getNumRows();
    append(std::move(chunk), rows_to_add, bytes_to_add, 0);
}

void Squashing::AccumulatedChunks::append(Chunk && chunk, size_t rows_to_add, size_t bytes_to_add, size_t offset)
{
    rows += rows_to_add;
    bytes += bytes_to_add;
    data.emplace_back(std::move(chunk), offset, rows_to_add);
}

ChunksWithOffsetsAndLengths Squashing::AccumulatedChunks::extract()
{
    rows = 0;
    bytes = 0;
    return std::move(data);
}

void Squashing::PendingQueue::pushBack(Input && input)
{
    chunks.push_back(std::move(input));
    total_rows += chunks.back().chunk.getNumRows();
    total_bytes += chunks.back().bytes;
}

size_t Squashing::PendingQueue::getBytes() const
{
    if (!strict_limits || offset_first == 0)
        return total_bytes;

    size_t result = total_bytes;
    result -= chunks.front().bytes;
    size_t total_rows_in_front = chunks.front().chunk.getNumRows();
    size_t rows_in_front = total_rows_in_front - offset_first;
    double bytes_per_row = static_cast<double>(chunks.front().bytes) / static_cast<double>(total_rows_in_front);

    result += static_cast<size_t>(bytes_per_row * static_cast<double>(rows_in_front));
    return result;
}

void Squashing::PendingQueue::dropFront()
{
    auto & front = chunks.front();
    total_rows -= front.chunk.getNumRows();
    total_bytes -= front.bytes;
    offset_first = 0;
    chunks.pop_front();
}

Squashing::Input Squashing::PendingQueue::pullFront()
{
    auto result = std::move(chunks.front());
    total_rows -= result.chunk.getNumRows();
    total_bytes -= result.bytes;
    chunks.pop_front();
    return result;
}

Squashing::PendingQueue::ConsumptionPlan Squashing::PendingQueue::calculateConsumable(const Input & chunk, size_t offset, size_t max_rows, size_t max_bytes)
{
    size_t total_rows_in_chunk = chunk.chunk.getNumRows();
    size_t total_bytes_in_chunk = chunk.bytes;

    if (offset == 0 &&
        (!max_rows || total_rows_in_chunk <= max_rows) &&
        (!max_bytes || total_bytes_in_chunk <= max_bytes))
        return {total_rows_in_chunk, total_bytes_in_chunk};

    double bytes_per_row = total_rows_in_chunk != 0 ? static_cast<double>(total_bytes_in_chunk) / static_cast<double>(total_rows_in_chunk) : 0.;
    chassert(total_rows_in_chunk > offset);
    size_t available_rows = total_rows_in_chunk - offset;

    /// No limits: return entire available portion of the chunk
    if (max_rows == 0 && max_bytes == 0)
        return {available_rows, static_cast<size_t>(static_cast<double>(available_rows) * bytes_per_row)};

    size_t rows_to_take = available_rows;

    if (max_rows != 0)
        rows_to_take = std::min(max_rows, rows_to_take);

    if (max_bytes != 0 && bytes_per_row > 0.)
    {
        size_t rows_by_bytes = static_cast<size_t>(static_cast<double>(max_bytes) / bytes_per_row);

        if (rows_by_bytes == 0 && max_bytes > 0)
            rows_by_bytes = 1;

        rows_to_take = std::min(rows_by_bytes, rows_to_take);
    }

    auto bytes_to_take = static_cast<size_t>(static_cast<double>(rows_to_take) * bytes_per_row);

    if (bytes_to_take == 0 && rows_to_take > 0 && total_bytes_in_chunk > 0)
        bytes_to_take = 1;

    return {rows_to_take, bytes_to_take};
}

Squashing::PendingQueue::ConsumptionPlan Squashing::PendingQueue::planConsumption(
    size_t max_rows, size_t max_bytes, size_t min_rows, size_t min_bytes) const
{
    size_t simulated_rows = 0;
    size_t simulated_bytes = 0;
    size_t simulated_offset = offset_first;

    for (size_t i = 0; i < chunks.size();)
    {
        const Input & chunk = chunks[i];
        if (!chunk.chunk)
        {
            ++i;
            continue;
        }

        size_t remaining_rows = max_rows ? max_rows - simulated_rows : 0;
        size_t remaining_bytes = max_bytes ? max_bytes - simulated_bytes : 0;

        auto [rows_to_take, bytes_to_take] = calculateConsumable(
            chunk, simulated_offset, remaining_rows, remaining_bytes);

        chassert(rows_to_take > 0);

        simulated_rows += rows_to_take;
        simulated_bytes += bytes_to_take;

        size_t available = chunk.chunk.getNumRows() - simulated_offset;
        if (rows_to_take == available)
        {
            simulated_offset = 0;
            ++i;
        }
        else
        {
            simulated_offset += rows_to_take;
        }

        if (simulated_rows >= min_rows && simulated_bytes >= min_bytes)
            break;
        if ((max_rows && simulated_rows >= max_rows) || (max_bytes && simulated_bytes >= max_bytes))
            break;
    }

    return {simulated_rows, simulated_bytes};
}

Squashing::PendingQueue::ConsumeResult Squashing::PendingQueue::consumeUpTo(size_t rows_budget)
{
    Input & front = chunks.front();
    size_t rows_in_front = front.chunk.getNumRows();
    chassert(rows_in_front);
    size_t available_rows = rows_in_front - offset_first;

    size_t rows_to_take = std::min(rows_budget, available_rows);
    bool exhaust_chunk = (rows_to_take == available_rows);

    size_t bytes_to_take = 0;
    if (exhaust_chunk && offset_first == 0)
        bytes_to_take = front.bytes;
    else
    {
        double bytes_per_row = static_cast<double>(front.bytes) / static_cast<double>(rows_in_front);
        bytes_to_take = static_cast<size_t>(static_cast<double>(rows_to_take) * bytes_per_row);
    }

    Chunk result_chunk;
    size_t offset_old = offset_first;

    if (exhaust_chunk)
        result_chunk = pullFront().chunk;
    else
        result_chunk = front.chunk.clone();

    offset_first = (offset_first + rows_to_take) % rows_in_front;

    return {std::move(result_chunk), rows_to_take, bytes_to_take, offset_old};
}

}
