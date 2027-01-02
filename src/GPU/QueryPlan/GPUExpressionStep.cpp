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

#include <algorithm>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace
{

Block outputHeaderOf(const Block & input, const std::vector<GPUExpressionStep::Column> & columns)
{
    Block output;
    for (const auto & column : columns)
    {
        if (column.compiled)
            output.insert({column.compiled->result_type, column.name});
        else
            output.insert({input.getByPosition(positionsIn(input, {column.input}, "GPUExpression").front()).type, column.name});
    }
    return output;
}

struct OutputColumn
{
    std::unique_ptr<LoadedGPUExpression> expression;
    std::vector<size_t> input_positions;
};

class GPUExpressionTransform : public ISimpleTransform
{
public:
    GPUExpressionTransform(const std::vector<GPUExpressionStep::Column> & columns, const Block & input_header)
        : ISimpleTransform(gpuPortHeader(), gpuPortHeader(), /*skip_empty_chunks=*/true)
    {
        for (const auto & column : columns)
        {
            const Names inputs = column.compiled ? namesOf(column.compiled->columns) : Names{column.input};
            output_columns.push_back({
                .expression = column.compiled ? std::make_unique<LoadedGPUExpression>(*column.compiled) : nullptr,
                .input_positions = positionsIn(input_header, inputs, "GPUExpression"),
            });
        }
    }

    String getName() const override { return "GPUExpression"; }

protected:
    void transform(Chunk & chunk) override
    {
        const GPUChunkPtr input = extractGPUChunk(chunk, getName());
        const size_t rows = input->rows();
        auto result = std::make_shared<GPUChunk>(input->sharedStream(), rows);
        for (const auto & column : output_columns)
        {
            if (!column.expression)
            {
                result->addColumn(input->column(column.input_positions.front()), input);
                continue;
            }

            const GPU::GPUExpression & expression = column.expression->expression();
            const std::vector<GPU::GPUExpressionInput> inputs = column.expression->inputsOn(*input, column.input_positions);

            auto values = std::make_shared<GPU::DeviceBuffer>(input->stream());
            char * const data = values->grow(rows * GPU::sizeOf(expression.value_type));
            GPU::evaluateGPUExpression(
                expression, {.columns = inputs.data(), .count = static_cast<uint32_t>(inputs.size())}, rows, data, input->stream());
            const GPU::DeviceFixedColumn values_column{.element_type = expression.value_type, .data = data, .rows = rows};
            result->addColumn(values_column, std::move(values));
        }
        result->applyFilter(input->filterMask(), input);
        chunk = toChunk(std::move(result));
    }

private:
    std::vector<OutputColumn> output_columns;
};

}

GPUExpressionStep::GPUExpressionStep(SharedHeader input_header_, std::vector<Column> columns_)
    : ITransformingStep(input_header_, std::make_shared<const Block>(outputHeaderOf(*input_header_, columns_)), gpuStepTraits(/*per_stream=*/true, /*preserves_number_of_rows=*/true))
    , columns(std::move(columns_))
{
    for (const auto & column : columns)
    {
        if (!column.compiled)
            continue;
        if (column.compiled->expression.result != GPU::GPUExpressionResult::Value)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "A value on the GPU computed by a predicate: {}", column.name);
        for (const auto & read : column.compiled->columns)
        {
            const auto * input = input_header_->findByName(read.name);
            if (!input || !input->type->equals(*read.type))
                throw Exception(
                    ErrorCodes::LOGICAL_ERROR,
                    "A value on the GPU of column {}, which its input has not of type {}: {}",
                    read.name,
                    read.type->getName(),
                    column.name);
        }
    }
}

std::optional<String> GPUExpressionStep::inputOf(const String & name) const
{
    const auto column = std::ranges::find(columns, name, &Column::name);
    if (column == columns.end() || column->compiled)
        return {};
    return column->input;
}

void GPUExpressionStep::updateOutputHeader()
{
    output_header = std::make_shared<const Block>(outputHeaderOf(*input_headers.front(), columns));
}

void GPUExpressionStep::transformPipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &)
{
    const Block & input = *input_headers.front();
    pipeline.addSimpleTransform([&](const SharedHeader &) { return std::make_shared<GPUExpressionTransform>(columns, input); });
}

void GPUExpressionStep::describeActions(FormatSettings & format_settings) const
{
    format_settings.out << format_settings.detail_prefix << "Columns: ";
    for (size_t i = 0; i < columns.size(); ++i)
        format_settings.out << (i == 0 ? "" : ", ") << columns[i].name << (columns[i].compiled ? " (computed)" : "");
    format_settings.out << "\n";
}

void GPUExpressionStep::describeActions(JSONBuilder::JSONMap & map) const
{
    auto columns_array = std::make_unique<JSONBuilder::JSONArray>();
    auto computed_array = std::make_unique<JSONBuilder::JSONArray>();
    for (const auto & column : columns)
    {
        columns_array->add(column.name);
        if (column.compiled)
            computed_array->add(column.name);
    }
    map.add("Columns", std::move(columns_array));
    map.add("Computed on the device", std::move(computed_array));
}

}

#endif
