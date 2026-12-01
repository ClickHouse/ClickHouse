#include <GPU/QueryPlan/GPUReadPlan.h>

#if USE_GPU

#include <Storages/MergeTree/IMergeTreeDataPart.h>

#include <cuda_runtime_api.h>

#include <algorithm>

namespace DB
{

namespace
{

using PartToRead = ReadFromGPUCompressedColumns::PartToRead;

/// On S3 a read waits for requests in flight. Over cold TPC-H SF100 on an A10G, 32 readers instead of 16 took Q1 from
/// 4.5 s to 3.8 s and Q6 from 2.6 s to 2.1 s; 48 were not faster.
constexpr size_t remote_disk_readers = 32;

/// On a local disk two readers leave the device idle (cold Q1 of SF100: 4.0 s with two, 3.1 s with four), and eight with
/// batches of 256 MiB ran out of the 24 GB of an A10G.
constexpr size_t local_disk_readers = 4;

/// The batches of all readers take at most this share of the memory of the device. A reader holds about three batches
/// there: one expanding, one waiting for a lane, one being grouped. 32 readers of 256 MiB of `GROUP BY l_shipmode` over S3
/// ran out of the 24 GB of an A10G; of 128 MiB took 1.4 s, as long as of 64 MiB.
constexpr size_t device_memory_share_of_batches = 8;

/// cuDF takes at most this many rows in a column.
constexpr size_t max_batch_rows = (1UL << 31) - 1;

/// A piece of fewer rows than twice this is not cut in two.
constexpr size_t min_rows_to_split = 1UL << 20;

MarkRanges wholeRangesOf(const IMergeTreeDataPart & part, const MarkRanges & ranges)
{
    if (!ranges.empty())
        return ranges;
    return {MarkRange(0, part.index_granularity->getMarksCountWithoutFinal())};
}

size_t readersFor(const std::vector<PartToRead> & parts, size_t num_readers)
{
    if (num_readers != 0)
        return num_readers;
    if (std::ranges::any_of(parts, [](const PartToRead & part) { return part.part->isStoredOnRemoteDisk(); }))
        return remote_disk_readers;
    return local_disk_readers;
}

size_t batchBytesFor(size_t batch_bytes, size_t readers)
{
    size_t free_bytes = 0;
    size_t total_bytes = 0;
    GPU::checkCuda(cudaMemGetInfo(&free_bytes, &total_bytes), "Cannot get the memory of the device");
    return std::min(batch_bytes, total_bytes / device_memory_share_of_batches / readers);
}

/// A `String` row takes its bytes and its size on the device, its bytes as many as an average row of the parts has.
/// Counted as one byte, a batch of `l_shipmode` took twelve times its share, and 32 readers ran out of the device.
size_t batchRowsFor(
    const std::vector<PartToRead> & parts,
    const std::vector<NameAndTypePair> & columns,
    const std::vector<GPU::GPUElementType> & column_types,
    size_t batch_bytes)
{
    size_t rows = 0;
    for (const auto & part : parts)
        rows += part.part->rows_count;

    constexpr double min_string_row_bytes = 1.0 + sizeof(UInt64);
    double row_bytes = 0;
    size_t i = 0;
    for (const auto & column : columns)
    {
        const GPU::GPUElementType type = column_types[i++];
        if (type != GPU::GPUElementType::String)
        {
            row_bytes += static_cast<double>(GPU::sizeOf(type));
            continue;
        }

        size_t bytes = 0;
        for (const auto & part : parts)
            bytes += part.part->getColumnSize(column.name).data_uncompressed;
        const double average = rows == 0 ? 0 : static_cast<double>(bytes) / static_cast<double>(rows);
        row_bytes += std::max(average, min_string_row_bytes);
    }

    const double batch_rows = static_cast<double>(batch_bytes) / std::max(row_bytes, 1.0);
    return std::clamp<size_t>(static_cast<size_t>(batch_rows), 1, max_batch_rows);
}

/// Cuts the largest piece in two until there are `min_pieces`, or none is large enough.
std::vector<PartToRead> splitAmongReaders(std::vector<PartToRead> parts, size_t min_pieces)
{
    if (parts.empty() || parts.size() >= min_pieces)
        return parts;

    struct Piece
    {
        DataPartPtr part;
        MarkRanges ranges;
        size_t rows = 0;
    };

    std::vector<Piece> pieces;
    pieces.reserve(min_pieces);
    for (const auto & part : parts)
    {
        MarkRanges ranges = wholeRangesOf(*part.part, part.ranges);
        const size_t rows = part.part->index_granularity->getRowsCountInRanges(ranges);
        pieces.push_back({.part = part.part, .ranges = std::move(ranges), .rows = rows});
    }

    while (pieces.size() < min_pieces)
    {
        auto largest = std::ranges::max_element(pieces, {}, &Piece::rows);
        if (largest->rows < 2 * min_rows_to_split)
            break;

        const auto & granularity = *largest->part->index_granularity;
        Piece second{.part = largest->part, .ranges = {}, .rows = 0};
        if (largest->ranges.size() > 1)
        {
            /// Between ranges, at the first range that starts past half of the rows.
            size_t rows_before = 0;
            size_t split_at = 0;
            while (split_at + 1 < largest->ranges.size()
                   && rows_before + granularity.getRowsCountInRange(largest->ranges[split_at]) <= largest->rows / 2)
                rows_before += granularity.getRowsCountInRange(largest->ranges[split_at++]);
            split_at = std::max<size_t>(split_at, 1);
            second.ranges.assign(largest->ranges.begin() + split_at, largest->ranges.end());
            largest->ranges.resize(split_at);
        }
        else
        {
            /// Within the only range, at its middle mark.
            MarkRange & range = largest->ranges.front();
            if (range.end - range.begin < 2)
                break;
            const size_t middle = (range.begin + range.end) / 2;
            second.ranges.push_back(MarkRange(middle, range.end));
            range.end = middle;
        }
        second.rows = granularity.getRowsCountInRanges(second.ranges);
        largest->rows -= second.rows;
        pieces.push_back(std::move(second));
    }

    std::vector<PartToRead> result;
    result.reserve(pieces.size());
    for (auto & piece : pieces)
        result.push_back({.part = std::move(piece.part), .ranges = std::move(piece.ranges)});
    return result;
}

}

GPUReadPlan planGPURead(
    std::vector<PartToRead> parts,
    const std::vector<NameAndTypePair> & columns,
    const std::vector<GPU::GPUElementType> & column_types,
    size_t batch_bytes,
    size_t num_readers)
{
    GPUReadPlan plan;
    plan.readers = readersFor(parts, num_readers);
    /// Of the parts whole, before they are cut.
    plan.batch_rows = batchRowsFor(parts, columns, column_types, batchBytesFor(batch_bytes, plan.readers));
    plan.pieces = splitAmongReaders(std::move(parts), 2 * plan.readers);
    return plan;
}

MarkRanges batchRangesOf(const IMergeTreeDataPart & part, const MarkRanges & ranges, size_t batch_rows)
{
    const auto & granularity = *part.index_granularity;
    MarkRanges result;
    for (const MarkRange & range : wholeRangesOf(part, ranges))
    {
        size_t begin = range.begin;
        while (begin < range.end)
        {
            size_t end = begin + 1;
            size_t rows = granularity.getMarkRows(begin);
            while (end < range.end && rows + granularity.getMarkRows(end) <= batch_rows)
                rows += granularity.getMarkRows(end++);
            result.push_back(MarkRange(begin, end));
            begin = end;
        }
    }
    return result;
}

}

#endif
