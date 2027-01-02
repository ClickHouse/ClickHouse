#include <GPU/QueryPlan/GPUChunk.h>

#if USE_GPU

#include <GPU/CudfGroupBy.cuh>
#include <GPU/GPUColumns.h>
#include <GPU/GPUDevice.h>

#include <Core/Block.h>
#include <Common/Exception.h>

#include <algorithm>
#include <utility>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace
{

/// What the columns a filter keeps view: its own, or where it keeps every row, those of the chunk it filtered.
struct KeptRows
{
    std::shared_ptr<const GPU::CudfRowFilter> filter;
    std::shared_ptr<const GPUChunk> source;
};

struct GPUChunkInfo : public ChunkInfoCloneable<GPUChunkInfo>
{
    explicit GPUChunkInfo(GPUChunkPtr chunk_) : chunk(std::move(chunk_)) { }
    GPUChunkPtr chunk;
};

}

GPUChunk::GPUChunk(GPU::StreamPtr stream_, size_t rows_)
    : allocation_stream(stream_)
    , current_stream(std::move(stream_))
    , num_rows(rows_)
{
}

GPUChunk::~GPUChunk()
{
    releaseMemory();
}

GPUChunk::GPUChunk(GPUChunk && other) noexcept
{
    *this = std::move(other);
}

GPUChunk & GPUChunk::operator=(GPUChunk && other) noexcept
{
    if (this == &other)
        return *this;

    releaseMemory();
    allocation_stream = std::exchange(other.allocation_stream, nullptr);
    current_stream = std::exchange(other.current_stream, nullptr);
    num_rows = std::exchange(other.num_rows, 0);
    device_columns = std::exchange(other.device_columns, {});
    filter_mask = std::exchange(other.filter_mask, {});
    memory_of_columns = std::exchange(other.memory_of_columns, {});
    return *this;
}

void GPUChunk::releaseMemory() noexcept
{
    if (current_stream != allocation_stream)
    {
        GPU::waitForInDestructor(cuda::stream_ref{allocation_stream.get()}, stream());
    }

    while (!memory_of_columns.empty())
        memory_of_columns.pop_back();
}

const GPU::DeviceColumnView & GPUChunk::column(size_t position) const
{
    if (position >= device_columns.size())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Column {} of {} rows on the GPU of {} columns", position, num_rows, device_columns.size());
    return device_columns[position];
}

void GPUChunk::addColumn(const GPU::DeviceColumnView & column, std::shared_ptr<const void> memory)
{
    if (column.rows() != num_rows)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "A column of {} rows among {} rows on the GPU", column.rows(), num_rows);
    if (!memory)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "A column on the GPU of no memory");
    device_columns.push_back(column);
    memory_of_columns.push_back(std::move(memory));
}

void GPUChunk::applyFilter(GPU::DeviceBitmask mask, std::shared_ptr<const void> memory)
{
    if (!filter_mask.keepsAll())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Rows on the GPU filtered twice");
    if (!mask.keepsAll() && mask.rows != num_rows)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "A filter of {} rows over {} rows on the GPU", mask.rows, num_rows);
    filter_mask = mask;
    memory_of_columns.push_back(std::move(memory));
}

GPUChunkPtr GPUChunk::filtered() const
{
    std::vector<GPU::GPUElementType> types;
    types.reserve(device_columns.size());
    for (const auto & column : device_columns)
        types.push_back(column.type());

    /// Holds the rows it keeps, or views the columns of this chunk where it keeps them all.
    auto kept = std::make_shared<GPU::CudfRowFilter>(types, stream());
    const size_t kept_rows = kept->filter(device_columns, filter_mask);
    if (kept_rows == 0)
        return nullptr;

    auto result = std::make_shared<GPUChunk>(current_stream, kept_rows);
    const auto memory = std::make_shared<const KeptRows>(KeptRows{.filter = kept, .source = shared_from_this()});
    for (size_t i = 0; i < types.size(); ++i)
        result->addColumn(kept->value(i), memory);
    return result;
}

void GPUChunk::switchStream(GPU::StreamPtr to)
{
    if (current_stream != allocation_stream)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Rows on the GPU switched to another stream twice");
    GPU::waitFor(cuda::stream_ref{to.get()}, stream());
    current_stream = std::move(to);
}

Chunk toChunk(GPUChunkPtr chunk)
{
    /// A chunk of no rows is skipped by the transforms, and the rows a filter left out are still in the columns.
    Chunk result(Columns{}, std::max<size_t>(chunk->rows(), 1));
    result.getChunkInfos().add(std::make_shared<GPUChunkInfo>(std::move(chunk)));
    return result;
}

GPUChunkPtr extractGPUChunk(Chunk & chunk, std::string_view processor)
{
    const auto info = chunk.getChunkInfos().extract<GPUChunkInfo>();
    if (!info)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "A chunk without rows on the GPU for {}", processor);
    return info->chunk;
}

LoadedGPUExpression::~LoadedGPUExpression()
{
    for (const auto & stream : streams)
        cudaStreamSynchronize(stream.get());
}

std::vector<GPU::GPUExpressionInput> LoadedGPUExpression::inputsOn(const GPUChunk & chunk, const std::vector<size_t> & positions)
{
    /// `evaluateGPUExpression` checks them against the kernel.
    std::vector<GPU::GPUExpressionInput> inputs;
    inputs.reserve(positions.size());
    for (const size_t position : positions)
    {
        const GPU::DeviceFixedColumn & column = GPU::fixedOrThrow(chunk.column(position));
        inputs.push_back({.data = column.data, .type = column.element_type});
    }

    if (std::ranges::find(streams, chunk.sharedStream()) == streams.end())
        streams.push_back(chunk.sharedStream());
    return inputs;
}

ITransformingStep::Traits gpuStepTraits(bool per_stream, bool preserves_number_of_rows)
{
    ITransformingStep::Traits traits;
    traits.data_stream_traits.returns_single_stream = false;
    traits.data_stream_traits.preserves_number_of_streams = per_stream;
    traits.data_stream_traits.preserves_sorting = per_stream;
    traits.transform_traits.preserves_number_of_rows = preserves_number_of_rows;
    return traits;
}

SharedHeader gpuPortHeader()
{
    static const SharedHeader header = std::make_shared<const Block>();
    return header;
}

Names namesOf(const std::vector<NameAndTypePair> & columns)
{
    Names names;
    names.reserve(columns.size());
    for (const auto & column : columns)
        names.push_back(column.name);
    return names;
}

std::vector<size_t> positionsIn(const Block & header, const Names & names, std::string_view step)
{
    std::vector<size_t> positions;
    positions.reserve(names.size());
    for (const auto & name : names)
    {
        const auto position = header.findPositionByName(name);
        if (!position)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Column {} of {} is not in its input {}", name, step, header.dumpStructure());
        positions.push_back(*position);
    }
    return positions;
}

}

#endif
