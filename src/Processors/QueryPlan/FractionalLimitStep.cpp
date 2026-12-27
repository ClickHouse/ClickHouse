#include <IO/Operators.h>
#include <Formats/FormatSettings.h>
#include <IO/ReadBuffer.h>
#include <IO/ReadHelpers.h>
#include <IO/VarInt.h>
#include <IO/WriteHelpers.h>
#include <Processors/FractionalLimitTransform.h>
#include <Processors/LimitTransform.h>
#include <Processors/Port.h>
#include <Processors/QueryPlan/HeaderLayout.h>
#include <Processors/QueryPlan/FractionalLimitStep.h>
#include <Processors/QueryPlan/QueryPlanFormat.h>
#include <Processors/QueryPlan/QueryPlanStepRegistry.h>
#include <Processors/QueryPlan/Serialization.h>
#include <Processors/QueryPlan/Optimizations/RuntimeDataflowStatistics.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <Common/JSONBuilder.h>

namespace DB
{

static ITransformingStep::Traits getTraits()
{
    return ITransformingStep::Traits
    {
        {
            .returns_single_stream = false,
            .preserves_number_of_streams = true,
            .preserves_sorting = true,
        },
        {
            .preserves_number_of_rows = false,
        }
    };
}

FractionalLimitStep::FractionalLimitStep(
    const SharedHeader & input_header_,
    Float64 limit_fraction_,
    Float64 offset_fraction_,
    UInt64 offset_,
    bool with_ties_,
    PositionalSortDescription description_)
    : ITransformingStep(input_header_, input_header_, getTraits())
    , limit_fraction(limit_fraction_)
    , offset_fraction(offset_fraction_)
    , offset(offset_)
    , with_ties(with_ties_)
    , description(std::move(description_))
{
}

FractionalLimitStep::FractionalLimitStep(
    const SharedHeader & input_header_,
    Float64 limit_fraction_,
    Float64 offset_fraction_,
    UInt64 offset_,
    bool with_ties_,
    const SortDescription & description_)
    : FractionalLimitStep(
        input_header_, limit_fraction_, offset_fraction_, offset_, with_ties_, bindSortDescription(description_, *input_header_))
{
}

void FractionalLimitStep::transformPipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &)
{
    checkHeaderLayout(pipeline.getHeader(), *input_headers.front(), "the pipeline before FractionalLimitStep");

    auto transform = std::make_shared<FractionalLimitTransform>(
        pipeline.getSharedHeader(), limit_fraction, offset_fraction, offset, pipeline.getNumStreams(), with_ties, description);

    pipeline.addTransform(std::move(transform));

    if (dataflow_cache_updater)
        pipeline.addSimpleTransform([&](const SharedHeader & header)
                                    { return std::make_shared<RuntimeDataflowStatisticsCollector>(header, dataflow_cache_updater); });
}

void FractionalLimitStep::describeActions(FormatSettings & settings) const
{
    const String & prefix = settings.detail_prefix;
    settings.out << prefix << "Fractional Limit " << limit_fraction << '\n';
    settings.out << prefix << "Fractional Offset " << offset_fraction << '\n';

    if (with_ties)
        settings.out << prefix << "WITH TIES" << '\n';
}

void FractionalLimitStep::describeActions(JSONBuilder::JSONMap & map) const
{
    map.add("Fractional Limit", limit_fraction);
    map.add("Fractional Offset", offset_fraction);
    map.add("With Ties", with_ties);
}

QueryPlanStepPtr FractionalLimitStep::clone() const
{
    return std::make_unique<FractionalLimitStep>(*this);
}

void FractionalLimitStep::serialize(Serialization & ctx) const
{
    UInt8 flags = 0;
    if (with_ties)
        flags |= 1;

    writeIntBinary(flags, ctx.out);

    writeFloatBinary(limit_fraction, ctx.out);
    writeFloatBinary(offset_fraction, ctx.out);
    writeVarUInt(offset, ctx.out);

    if (with_ties)
        serializeSortDescription(description, *input_headers.front(), ctx.out, ctx.version, ctx.for_cache_key, ctx.input_header);
}

QueryPlanStepPtr FractionalLimitStep::deserialize(Deserialization & ctx)
{
    UInt8 flags = 0;
    readIntBinary(flags, ctx.in);
    bool with_ties = bool(flags & 1);

    Float64 limit_fraction = 0;
    Float64 offset_fraction = 0;
    UInt64 offset = 0;

    readFloatBinary(limit_fraction, ctx.in);
    readFloatBinary(offset_fraction, ctx.in);
    readVarUInt(offset, ctx.in);

    SortDescription description;
    if (with_ties)
        deserializeSortDescription(description, ctx.in, ctx.max_type_complexity);

    return std::make_unique<FractionalLimitStep>(
        ctx.input_headers.front(), limit_fraction, offset_fraction, offset, with_ties, description);
}

void registerFractionalLimitStep(QueryPlanStepRegistry & registry);
void registerFractionalLimitStep(QueryPlanStepRegistry & registry)
{
    registry.registerStep("FractionalLimit", FractionalLimitStep::deserialize);
}

}
