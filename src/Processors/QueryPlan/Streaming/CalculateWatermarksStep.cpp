#include <Processors/QueryPlan/Streaming/CalculateWatermarksStep.h>
#include <Processors/Streaming/Watermarks/CalculateWatermarksTransform.h>

#include <QueryPipeline/QueryPipelineBuilder.h>

#include <Core/Block.h>
#include <Core/ColumnWithTypeAndName.h>

#include <DataTypes/IDataType.h>

#include <utility>

namespace DB
{

namespace
{

ITransformingStep::Traits getTraits()
{
    return ITransformingStep::Traits
    {
        .data_stream_traits = {
            .returns_single_stream = false,
            .preserves_number_of_streams = true,
            .preserves_sorting = true,
        },
        .transform_traits = {
            .preserves_number_of_rows = true,
        },
    };
}

SharedHeader buildOutputHeader(const Block & input_header, const String & time_attribute_column)
{
    Block header = input_header;

    const auto type = input_header.getByName(time_attribute_column).type;
    header.insert(ColumnWithTypeAndName(type->createColumn(), type, WatermarkColumn::name));

    return std::make_shared<const Block>(std::move(header));
}

}

CalculateWatermarksStep::CalculateWatermarksStep(
    SharedHeader input_header_, String time_column_, ActionsDAG watermark_expression_, Field initial_watermark_, ContextPtr context_)
    : ITransformingStep(input_header_, buildOutputHeader(*input_header_, time_column_), getTraits())
    , time_column(std::move(time_column_))
    , watermark_expression(std::move(watermark_expression_))
    , initial_watermark(std::move(initial_watermark_))
    , context(std::move(context_))
{
}

void CalculateWatermarksStep::transformPipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &)
{
    pipeline.addSimpleTransform([&](const SharedHeader & header)
    {
        return std::make_shared<CalculateWatermarksTransform>(header, getOutputHeader(), watermark_expression.clone(), initial_watermark, context);
    });
}

void CalculateWatermarksStep::updateOutputHeader()
{
    output_header = buildOutputHeader(*input_headers.front(), time_column);
}

QueryPlanStepPtr CalculateWatermarksStep::clone() const
{
    return std::make_unique<CalculateWatermarksStep>(input_headers.front(), time_column, watermark_expression.clone(), initial_watermark, context);
}

}
