#include <GPU/QueryPlan/ReadFromGPUCompressedColumns.h>

#if USE_GPU

#include <GPU/GPUColumns.h>
#include <GPU/QueryPlan/GPUReadPlan.h>
#include <GPU/QueryPlan/GPUReadSource.h>

#include <Core/Block.h>
#include <IO/Operators.h>
#include <Interpreters/Context.h>
#include <Processors/QueryPlan/BuildQueryPipelineSettings.h>
#include <Processors/QueryPlan/QueryPlanFormat.h>
#include <QueryPipeline/Pipe.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <Common/JSONBuilder.h>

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

size_t partsReadInRanges(const std::vector<ReadFromGPUCompressedColumns::PartToRead> & parts)
{
    return std::ranges::count_if(parts, [](const auto & part) { return !part.ranges.empty(); });
}

}

ReadFromGPUCompressedColumns::ReadFromGPUCompressedColumns(
    SharedHeader output_header_,
    std::vector<PartToRead> parts_,
    StorageSnapshotPtr storage_snapshot_,
    ContextPtr context_,
    size_t batch_bytes_,
    size_t num_readers_)
    : ISourceStep(std::move(output_header_))
    , parts(std::move(parts_))
    , storage_snapshot(std::move(storage_snapshot_))
    , context(std::move(context_))
    , batch_bytes(batch_bytes_)
    , num_readers(num_readers_)
{
    if (output_header->columns() == 0)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "A read on the GPU of no columns");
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
    }

    GPUReadPlan plan = planGPURead(parts, read->columns, read->column_types, batch_bytes, num_readers);
    read->batch_rows = plan.batch_rows;

    const size_t num_sources = std::max<size_t>(1, std::min(plan.readers, plan.pieces.size()));
    auto pool = std::make_shared<GPUReadPool>(std::move(plan.pieces));
    Pipes sources;
    sources.reserve(num_sources);
    for (size_t i = 0; i < num_sources; ++i)
        sources.emplace_back(makeGPUReadSource(pool, read, settings.process_list_element));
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
