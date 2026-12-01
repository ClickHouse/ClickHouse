#include <GPU/QueryPlan/GPUFilterStep.h>

#if USE_GPU

#include <GPU/CudfGroupBy.cuh>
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

/// Leaves out of the columns of `device` the rows out of its mask, on its stream, which waits for it to count them. None if
/// it keeps none.
GPUChunkPtr keptRowsOf(const GPUChunkPtr & device_batch)
{
    std::vector<GPU::GPUElementType> types;
    for (const auto & column : device_batch->columns())
        types.push_back(column.type());

    /// Holds the rows it keeps, or views the columns of the chunk where it keeps them all.
    auto kept = std::make_shared<GPU::CudfRowFilter>(types, device_batch->stream());
    const size_t rows = kept->filter(device_batch->columns(), device_batch->filterMask());
    if (rows == 0)
        return nullptr;

    auto compacted = std::make_shared<GPUChunk>(device_batch->sharedStream(), rows);
    for (size_t i = 0; i < types.size(); ++i)
        compacted->addColumn(kept->value(i));
    compacted->addUploadChecksOf(*device_batch);
    compacted->holdMemory(device_batch);
    compacted->holdMemory(std::move(kept));
    return compacted;
}

/// Evaluates the predicate over the rows of each chunk, on the stream of the chunk, into the mask of the rows it keeps, and
/// leaves the others out unless `only_mask`.
class GPUFilterTransform : public ISimpleTransform
{
public:
    GPUFilterTransform(GPU::CompiledGPUExpression filter, std::vector<size_t> positions_, bool only_mask_)
        : ISimpleTransform(gpuPortHeader(), gpuPortHeader(), /*skip_empty_chunks=*/true)
        , launches(std::move(filter))
        , positions(std::move(positions_))
        , only_mask(only_mask_)
    {
    }

    String getName() const override { return "GPUFilter"; }

protected:
    void transform(Chunk & chunk) override
    {
        const GPUChunkPtr device_batch = extractGPUChunk(chunk, getName());
        const size_t rows = device_batch->rows();
        const std::vector<GPU::GPUExpressionInput> inputs = launches.inputsOn(*device_batch, positions);

        auto mask = std::make_shared<GPU::DeviceBuffer>(device_batch->stream());
        char * const words = mask->grow(maskBytesOf(rows));
        GPU::evaluateGPUExpression(
            launches.expression(), {.columns = inputs.data(), .count = static_cast<uint32_t>(inputs.size())}, rows, words, device_batch->stream());
        device_batch->holdMemory(std::move(mask));
        device_batch->applyFilter({.words = reinterpret_cast<const uint32_t *>(words), .rows = rows});

        if (only_mask)
        {
            chunk = toChunk(device_batch);
            return;
        }
        if (const GPUChunkPtr kept = keptRowsOf(device_batch))
            chunk = toChunk(kept);
        else
            chunk.clear();
    }

private:
    GPUExpressionLaunches launches;
    const std::vector<size_t> positions;
    const bool only_mask;
};

}

GPUFilterStep::GPUFilterStep(SharedHeader input_header_, GPU::CompiledGPUExpression filter_, String description_, bool only_mask_)
    : ITransformingStep(input_header_, input_header_, gpuStepTraits(/*per_stream=*/true, /*preserves_number_of_rows=*/false))
    , filter(std::move(filter_))
    , description(std::move(description_))
    , only_mask(only_mask_)
{
    if (filter.expression.result != GPU::GPUExpressionResult::Bitmask)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "A filter on the GPU by an expression that is not a predicate: {}", description);
    for (const auto & column : filter.columns)
    {
        const auto * input = input_header_->findByName(column.name);
        if (!input || !input->type->equals(*column.type))
            throw Exception(ErrorCodes::LOGICAL_ERROR, "A filter on the GPU over column {}, which its input has not of type {}", column.name, column.type->getName());
    }
}

void GPUFilterStep::transformPipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &)
{
    const std::vector<size_t> positions = positionsIn(*input_headers.front(), namesOf(filter.columns), getName());
    pipeline.addSimpleTransform([&](const SharedHeader &) { return std::make_shared<GPUFilterTransform>(filter, positions, only_mask); });
}

void GPUFilterStep::describeActions(FormatSettings & format_settings) const
{
    format_settings.out << format_settings.detail_prefix << "Filter on the device: " << description << "\n";
    format_settings.out << format_settings.detail_prefix << "Filter columns: ";
    for (size_t i = 0; i < filter.columns.size(); ++i)
        format_settings.out << (i == 0 ? "" : ", ") << filter.columns[i].name;
    format_settings.out << "\n";
    if (only_mask)
        format_settings.out << format_settings.detail_prefix << "Rows left out by the GROUP BY above\n";
}

void GPUFilterStep::describeActions(JSONBuilder::JSONMap & map) const
{
    map.add("Filter on the device", description);
    auto columns_array = std::make_unique<JSONBuilder::JSONArray>();
    for (const auto & column : filter.columns)
        columns_array->add(column.name);
    map.add("Filter columns", std::move(columns_array));
    map.add("Only Mask", only_mask);
}

}

#endif
