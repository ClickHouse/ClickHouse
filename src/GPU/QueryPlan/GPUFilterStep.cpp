#include <GPU/QueryPlan/GPUFilterStep.h>

#if USE_GPU

#include <GPU/GPUExpression.cuh>
#include <GPU/GPUMemory.h>
#include <GPU/QueryPlan/GPUChunk.h>

#include <Core/Block.h>
#include <IO/Operators.h>
#include <Processors/ISimpleTransform.h>
#include <Processors/QueryPlan/QueryPlanFormat.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <Common/Exception.h>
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

Names namesOf(const std::vector<NameAndTypePair> & columns)
{
    Names names;
    names.reserve(columns.size());
    for (const auto & column : columns)
        names.push_back(column.name);
    return names;
}

/// The bytes of a mask of `rows` rows, a bit each, as cuDF allocates them: in words of 32 bits, padded to 64 bytes.
size_t maskBytesOf(size_t rows)
{
    constexpr size_t padding_bytes = 64;
    constexpr size_t rows_per_padding = padding_bytes * 8;
    return (rows + rows_per_padding - 1) / rows_per_padding * padding_bytes;
}

/// Evaluates the predicate over the rows of each chunk, on the stream of the chunk, into the mask of the rows it keeps. The
/// rows stay in the columns, to be left out by what takes them: a `GROUP BY` by the mask, `GPUToHostStep` by compacting
/// them. Of a chunk a filter masked already, the rows it keeps are compacted first.
class GPUFilterTransform : public ISimpleTransform
{
public:
    GPUFilterTransform(GPU::CompiledGPUExpression filter, std::vector<size_t> positions_)
        : ISimpleTransform(gpuPortHeader(), gpuPortHeader(), /*skip_empty_chunks=*/true)
        , predicate(std::move(filter))
        , positions(std::move(positions_))
    {
    }

    String getName() const override { return "GPUFilter"; }

protected:
    void transform(Chunk & chunk) override
    {
        GPUChunkPtr device_batch = extractGPUChunk(chunk, getName());
        if (!device_batch->filterMask().keepsAll())
        {
            device_batch = device_batch->filtered();
            if (!device_batch)
            {
                chunk.clear();
                return;
            }
        }

        const size_t rows = device_batch->rows();
        const std::vector<GPU::GPUExpressionInput> inputs = predicate.inputsOn(*device_batch, positions);

        auto mask = std::make_shared<GPU::DeviceBuffer>(device_batch->stream());
        char * const words = mask->grow(maskBytesOf(rows));
        GPU::evaluateGPUExpression(
            predicate.expression(), {.columns = inputs.data(), .count = static_cast<uint32_t>(inputs.size())}, rows, words, device_batch->stream());
        device_batch->applyFilter({.words = reinterpret_cast<const uint32_t *>(words), .rows = rows}, std::move(mask));
        chunk = toChunk(device_batch);
    }

private:
    LoadedGPUExpression predicate;
    const std::vector<size_t> positions;
};

}

GPUFilter::GPUFilter(GPU::CompiledGPUExpression predicate_, String description_)
    : predicate(std::move(predicate_))
    , description(std::move(description_))
{
}

std::optional<GPUFilter> GPUFilter::compile(const ActionsDAG & dag, const String & filter_column_name, String & refusal)
{
    auto compiled = GPU::compileGPUFilter(dag, filter_column_name, refusal);
    if (!compiled)
        return {};
    return GPUFilter(std::move(*compiled), filter_column_name);
}

bool GPUFilter::isOver(const Block & input) const
{
    return std::ranges::all_of(
        predicate.columns,
        [&](const NameAndTypePair & column)
        {
            const auto * input_column = input.findByName(column.name);
            return input_column && input_column->type->equals(*column.type);
        });
}

GPUFilterStep::GPUFilterStep(SharedHeader input_header_, GPUFilter filter_)
    : ITransformingStep(input_header_, input_header_, gpuStepTraits(/*per_stream=*/true, /*preserves_number_of_rows=*/false))
    , filter(std::move(filter_))
{
    if (!filter.isOver(*input_header_))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "A filter on the GPU over columns its input has not: {}", filter.description);
}

void GPUFilterStep::transformPipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &)
{
    const std::vector<size_t> positions = positionsIn(*input_headers.front(), namesOf(filter.columns()), getName());
    pipeline.addSimpleTransform([&](const SharedHeader &) { return std::make_shared<GPUFilterTransform>(filter.predicate, positions); });
}

void GPUFilterStep::describeActions(FormatSettings & format_settings) const
{
    format_settings.out << format_settings.detail_prefix << "Filter on the device: " << filter.description << "\n";
    format_settings.out << format_settings.detail_prefix << "Filter columns: ";
    for (size_t i = 0; i < filter.columns().size(); ++i)
        format_settings.out << (i == 0 ? "" : ", ") << filter.columns()[i].name;
    format_settings.out << "\n";
}

void GPUFilterStep::describeActions(JSONBuilder::JSONMap & map) const
{
    map.add("Filter on the device", filter.description);
    auto columns_array = std::make_unique<JSONBuilder::JSONArray>();
    for (const auto & column : filter.columns())
        columns_array->add(column.name);
    map.add("Filter columns", std::move(columns_array));
}

}

#endif
