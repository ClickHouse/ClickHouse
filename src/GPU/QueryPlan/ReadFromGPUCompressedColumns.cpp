#include <GPU/QueryPlan/ReadFromGPUCompressedColumns.h>

#if USE_GPU

#include <GPU/GPUColumns.h>
#include <GPU/QueryPlan/GPUReadSource.h>

#include <Core/Block.h>
#include <IO/Operators.h>
#include <Interpreters/Context.h>
#include <Processors/QueryPlan/BuildQueryPipelineSettings.h>
#include <Processors/QueryPlan/QueryPlanFormat.h>
#include <QueryPipeline/Pipe.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <Storages/MergeTree/IMergeTreeDataPart.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Common/typeid_cast.h>
#include <Common/JSONBuilder.h>

#include <cuda_runtime_api.h>

#include <algorithm>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace
{

/// Of a part on a remote disk, the bytes a stream reads at a time, at least: a reader reads a stream as long as its
/// column, and larger reads take fewer requests for the same bytes.
constexpr size_t remote_read_buffer_bytes = 4UL << 20;


/// The batches of all readers take at most this share of the memory of the device. A reader holds about three batches
/// there: one expanding, one waiting for a lane, one being grouped. 32 readers of 256 MiB of `GROUP BY l_shipmode` over S3
/// ran out of the 24 GB of an A10G; of 128 MiB took 1.4 s, as long as of 64 MiB.
constexpr size_t device_memory_share_of_batches = 8;

/// The batches of a task that a reader takes from the pool: it reads its streams on from one batch of a task to the next,
/// while a task of one batch would start them, and their prefetches, anew at every batch. Over S3, tasks of 16 batches
/// took cold queries of TPC-H 30-45% longer than of 4, too few to keep 32 readers busy to the end.
constexpr size_t batches_per_task = 4;

/// A read of few rows is cut into batches of fewer rows, down to this many, so that every reader has some: the 23M rows of
/// TPC-H A15 that a skip index leaves made two tasks of the batches by bytes, which two of the 32 readers read in 1.1 s.
constexpr size_t min_batch_rows = 1UL << 18;

/// Or of fewer rows yet, if they are as wide as tensors: 200 thousand vectors of 4 KiB made three batches, which one reader of
/// eight read most of.
constexpr size_t min_batch_bytes = 8UL << 20;

}

/// The reader reads the columns of a part as they are stored. The read on the CPU changes them as it reads them where a
/// mutation is not applied to the part yet: an `UPDATE`, an `ALTER` of a type, a `DROP COLUMN` of a column added again since,
/// whose obsolete values are still in the part, a patch part or a lightweight delete. So none of them may be pending.
const char * whyNotReadOnDevice(const MergeTreeData::IMutationsSnapshot & mutations)
{
    if (mutations.hasDataMutations() || mutations.hasAlterMutations() || mutations.hasMetadataMutations() || mutations.hasPatchParts()
        || mutations.hasLightweightDeletedMask())
        return "mutations, patch parts or a lightweight delete mask";
    return nullptr;
}

const char * whyNotReadOnDevice(const MergeTreeData::IMutationsSnapshot & mutations, const MergeTreeData::DataPartPtr & part)
{
    if (part->hasLightweightDelete())
        return "a part with a lightweight delete mask";
    if (!mutations.getOnFlyMutationCommandsForPart(part).empty() || !mutations.getPatchesForPart(part).empty())
        return "a part with an on-the-fly mutation or a patch";
    return nullptr;
}

namespace
{

void checkNoPendingMutations(const StorageSnapshotPtr & storage_snapshot, const RangesInDataParts & parts)
{
    const auto * snapshot_data
        = storage_snapshot ? typeid_cast<const MergeTreeData::SnapshotData *>(storage_snapshot->data.get()) : nullptr;
    if (!snapshot_data || !snapshot_data->mutations_snapshot)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "A read on the GPU without the mutations snapshot of its table");

    const auto & mutations = *snapshot_data->mutations_snapshot;
    if (const char * reason = whyNotReadOnDevice(mutations))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "A read on the GPU of a table with {}", reason);

    for (const auto & part : parts)
    {
        if (const char * reason = whyNotReadOnDevice(mutations, part.data_part))
            throw Exception(ErrorCodes::LOGICAL_ERROR, "A read on the GPU of part {}, {}", part.data_part->name, reason);
    }
}

/// Of the parts, those of which the ranges leave out some rows.
size_t partsReadInRanges(const RangesInDataParts & parts)
{
    return std::ranges::count_if(parts, [](const RangesInDataPart & part) { return part.getRowsCount() != part.data_part->rows_count; });
}

/// The rows of a batch of at most `batch_bytes`, and fewer if the batches of all `readers` would take more than their share
/// of the device. A `String` row takes its bytes and its size there, its bytes as many as an average row of the parts.
///
/// Also at least two batches a reader, unless they would be smaller than the least batch.
size_t batchRowsOf(const RangesInDataParts & parts, const GPUReadSettings & read, size_t batch_bytes, size_t readers)
{
    size_t free_bytes = 0;
    size_t total_bytes = 0;
    GPU::checkCuda(cudaMemGetInfo(&free_bytes, &total_bytes), "Cannot get the memory of the device");
    batch_bytes = std::min(batch_bytes, total_bytes / device_memory_share_of_batches / readers);

    size_t rows = 0;
    for (const auto & part : parts)
        rows += part.data_part->rows_count;

    double row_bytes = 0;
    for (size_t i = 0; i < read.columns.size(); ++i)
    {
        if (read.column_types[i] != GPU::GPUElementType::String)
        {
            row_bytes += static_cast<double>(GPU::sizeOf(read.column_types[i]) * read.column_widths[i]);
            continue;
        }
        size_t bytes = 0;
        for (const auto & part : parts)
            bytes += part.data_part->getColumnSize(read.columns[i].name).data_uncompressed;
        const double average = rows == 0 ? 0 : static_cast<double>(bytes) / static_cast<double>(rows);
        row_bytes += std::max(average, 1.0 + sizeof(UInt64));
    }

    row_bytes = std::max(row_bytes, 1.0);
    const auto rows_of = [&](size_t bytes) { return static_cast<size_t>(static_cast<double>(bytes) / row_bytes); };
    const size_t least_rows = std::min(min_batch_rows, rows_of(min_batch_bytes));
    const size_t batch_rows = std::min(rows_of(batch_bytes), std::max(least_rows, parts.getRowsCountAllParts() / readers / 2));
    return std::clamp<size_t>(batch_rows, 1, GPU::max_batch_rows);
}

/// The ranges of the parts cut into batches of at most `batch_rows` rows and at least a granule, so that every column of a
/// batch starts and ends at a mark, and the batches into tasks of `task_batches`: each the part with the ranges of its
/// batches.
RangesInDataParts tasksOf(const RangesInDataParts & parts, size_t batch_rows, size_t task_batches)
{
    RangesInDataParts tasks;
    for (const auto & part : parts)
    {
        const auto & granularity = *part.data_part->index_granularity;
        MarkRanges batches;
        for (const MarkRange & range : part.ranges)
        {
            for (size_t begin = range.begin; begin < range.end;)
            {
                size_t end = begin + 1;
                size_t rows = granularity.getMarkRows(begin);
                while (end < range.end && rows + granularity.getMarkRows(end) <= batch_rows)
                {
                    rows += granularity.getMarkRows(end);
                    ++end;
                }
                batches.push_back(MarkRange(begin, end));
                begin = end;
            }
        }
        for (size_t i = 0; i < batches.size(); i += task_batches)
        {
            const auto end = batches.begin() + std::min(i + task_batches, batches.size());
            RangesInDataPart & task = tasks.emplace_back(part);
            task.ranges = MarkRanges(batches.begin() + i, end);
            task.exact_ranges.clear();
        }
    }
    return tasks;
}

}

ReadFromGPUCompressedColumns::ReadFromGPUCompressedColumns(
    SharedHeader output_header_,
    RangesInDataParts parts_,
    StorageSnapshotPtr storage_snapshot_,
    ContextPtr context_,
    std::shared_ptr<const StorageLimitsList> storage_limits_,
    size_t batch_bytes_,
    size_t num_readers_)
    : ISourceStep(std::move(output_header_))
    , parts(std::move(parts_))
    , storage_snapshot(std::move(storage_snapshot_))
    , context(std::move(context_))
    , storage_limits(std::move(storage_limits_))
    , batch_bytes(batch_bytes_)
    , num_readers(num_readers_)
{
    if (output_header->columns() == 0)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "A read on the GPU of no columns");
    if (num_readers == 0)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "A read on the GPU of no readers");
    checkNoPendingMutations(storage_snapshot, parts);
}

void ReadFromGPUCompressedColumns::initializePipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings & settings)
{
    auto read = std::make_shared<GPUReadSettings>();
    read->reader_settings = MergeTreeReaderSettings::createFromContext(context);
    auto & remote_buffer_size = read->reader_settings.read_settings.remote_fs_settings.buffer_size;
    remote_buffer_size = std::max(remote_buffer_size, remote_read_buffer_bytes);
    /// nvcomp does not check what it expands, and corrupted input of its decoders is undefined behavior: the checksum of a
    /// block is the only check that it is as it was written.
    read->reader_settings.checksum_on_read = true;
    for (const auto & column : *output_header)
    {
        read->columns.emplace_back(column.name, column.type);
        read->column_types.push_back(GPU::uploadTypeOrThrow(*column.type));
        read->column_widths.push_back(GPU::uploadWidthOf(*column.type));
    }

    const size_t rows_to_read = parts.getRowsCountAllParts();
    const size_t batch_rows = batchRowsOf(parts, *read, batch_bytes, num_readers);
    /// Tasks of fewer batches where there would be fewer tasks than readers.
    const size_t num_batches = (rows_to_read + batch_rows - 1) / batch_rows;
    const size_t task_batches = std::clamp<size_t>(num_batches / num_readers, 1, batches_per_task);
    RangesInDataParts tasks = tasksOf(parts, batch_rows, task_batches);
    const size_t num_sources = std::max<size_t>(1, std::min(num_readers, tasks.size()));
    auto pool = std::make_shared<GPUReadPool>(std::move(tasks));
    Pipes sources;
    sources.reserve(num_sources);
    for (size_t i = 0; i < num_sources; ++i)
    {
        auto source = makeGPUReadSource(pool, read, settings.process_list_element);
        /// As `ReadFromMergeTree` does, so that the limits of rows and bytes read apply to what the sources read.
        source->setStorageLimits(storage_limits);
        sources.emplace_back(std::move(source));
    }
    Pipe pipe = Pipe::unitePipes(std::move(sources));

    for (const auto & processor : pipe.getProcessors())
        processors.emplace_back(processor);

    pipeline.init(std::move(pipe));
}

void ReadFromGPUCompressedColumns::describeActions(FormatSettings & format_settings) const
{
    format_settings.out << format_settings.detail_prefix << "Parts: " << parts.size() << "\n";
    if (const size_t ranged = partsReadInRanges(parts))
        format_settings.out << format_settings.detail_prefix << "Parts read in ranges of marks: " << ranged << "\n";
    format_settings.out << format_settings.detail_prefix << "Columns: ";
    for (size_t i = 0; i < output_header->columns(); ++i)
        format_settings.out << (i == 0 ? "" : ", ") << output_header->getByPosition(i).name;
    format_settings.out << "\n";
}

void ReadFromGPUCompressedColumns::describeActions(JSONBuilder::JSONMap & map) const
{
    map.add("Parts", parts.size());
    map.add("Parts Read In Ranges", partsReadInRanges(parts));

    auto columns_array = std::make_unique<JSONBuilder::JSONArray>();
    for (const auto & column : *output_header)
        columns_array->add(column.name);
    map.add("Columns", std::move(columns_array));
}

}

#endif
