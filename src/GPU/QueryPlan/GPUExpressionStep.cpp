#include <GPU/QueryPlan/GPUExpressionStep.h>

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

#include <memory>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace
{

ITransformingStep::Traits expressionTraits()
{
    return ITransformingStep::Traits{
        {
            .returns_single_stream = false,
            .preserves_number_of_streams = true,
            .preserves_sorting = true,
        },
        {
            .preserves_number_of_rows = true,
        }};
}

Block withValues(const Block & input, const std::vector<GPUExpressionStep::Expression> & expressions)
{
    Block output = input;
    for (const auto & expression : expressions)
        output.insert({expression.compiled.result_type, expression.name});
    return output;
}

/// An expression, and the positions in the input of the columns it reads.
struct Launch
{
    std::unique_ptr<GPUExpressionLaunches> launches;
    std::vector<size_t> positions;
};

/// Computes the values of each chunk, on the stream of the chunk, after its columns.
class GPUExpressionTransform : public ISimpleTransform
{
public:
    GPUExpressionTransform(const std::vector<GPUExpressionStep::Expression> & expressions, const Block & input_header)
        : ISimpleTransform(gpuPortHeader(), gpuPortHeader(), /*skip_empty_chunks=*/true)
    {
        for (const auto & expression : expressions)
        {
            Names names;
            for (const auto & column : expression.compiled.columns)
                names.push_back(column.name);
            launches.push_back({
                .launches = std::make_unique<GPUExpressionLaunches>(expression.compiled),
                .positions = positionsIn(input_header, names, "GPUExpression"),
            });
        }
    }

    String getName() const override { return "GPUExpression"; }

protected:
    void transform(Chunk & chunk) override
    {
        const GPUChunkPtr device = gpuChunkOf(chunk, getName());
        const size_t rows = device->rows();
        for (const auto & launch : launches)
        {
            const GPU::GPUExpression & expression = launch.launches->expression();
            const std::vector<GPU::GPUExpressionInput> inputs = launch.launches->inputsOn(*device, launch.positions);

            auto values = std::make_shared<GPU::DeviceBuffer>(device->stream());
            char * const data = values->grow(rows * GPU::sizeOf(expression.value_type));
            GPU::evaluateGPUExpression(
                expression, {.columns = inputs.data(), .count = static_cast<uint32_t>(inputs.size())}, rows, data, device->stream());
            device->hold(std::move(values));
            device->addColumn(GPU::DeviceFixedColumn{.element_type = expression.value_type, .data = data, .rows = rows});
        }
        chunk = chunkOf(device);
    }

private:
    std::vector<Launch> launches;
};

}

GPUExpressionStep::GPUExpressionStep(SharedHeader input_header_, std::vector<Expression> expressions_)
    : ITransformingStep(input_header_, std::make_shared<const Block>(withValues(*input_header_, expressions_)), expressionTraits())
    , expressions(std::move(expressions_))
{
    for (const auto & expression : expressions)
    {
        if (expression.compiled.expression.result != GPU::GPUExpressionResult::Value)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "A value on the GPU computed by a predicate: {}", expression.name);
        for (const auto & column : expression.compiled.columns)
        {
            const auto * input = input_header_->findByName(column.name);
            if (!input || !input->type->equals(*column.type))
                throw Exception(
                    ErrorCodes::LOGICAL_ERROR,
                    "A value on the GPU of column {}, which its input has not of type {}: {}",
                    column.name,
                    column.type->getName(),
                    expression.name);
        }
    }
}

void GPUExpressionStep::updateOutputHeader()
{
    output_header = std::make_shared<const Block>(withValues(*input_headers.front(), expressions));
}

void GPUExpressionStep::transformPipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &)
{
    const Block & input = *input_headers.front();
    pipeline.addSimpleTransform([&](const SharedHeader &) { return std::make_shared<GPUExpressionTransform>(expressions, input); });
}

void GPUExpressionStep::describeActions(FormatSettings & format_settings) const
{
    format_settings.out << format_settings.detail_prefix << "Computed on the device: ";
    for (size_t i = 0; i < expressions.size(); ++i)
        format_settings.out << (i == 0 ? "" : ", ") << expressions[i].name;
    format_settings.out << "\n";
}

void GPUExpressionStep::describeActions(JSONBuilder::JSONMap & map) const
{
    auto expressions_array = std::make_unique<JSONBuilder::JSONArray>();
    for (const auto & expression : expressions)
        expressions_array->add(expression.name);
    map.add("Computed on the device", std::move(expressions_array));
}

}

#endif
