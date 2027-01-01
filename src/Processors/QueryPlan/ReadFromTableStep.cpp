#include <Processors/QueryPlan/ReadFromTableStep.h>
#include <Processors/QueryPlan/QueryPlanFormat.h>
#include <Processors/QueryPlan/QueryPlanStepRegistry.h>
#include <Processors/QueryPlan/Serialization.h>
#include <Processors/QueryPlan/SourceStepWithFilter.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <Core/QueryPlanProtocolDefines.h>
#include <Storages/SelectQueryInfo.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int NOT_IMPLEMENTED;
    extern const int SUPPORT_IS_DISABLED;
}

/// Version of the `ReadFromTable` step which carries `FilterDAGInfo::row_policy_step` and `has_additional_table_filters`.
static constexpr UInt64 STEP_VERSION_WITH_ROW_LEVEL_FILTER_STEPS = 2;

ReadFromTableStep::ReadFromTableStep(
    SharedHeader header,
    String table_name_,
    TableExpressionModifiers table_expression_modifiers_,
    FilterDAGInfoPtr row_level_filter_,
    bool use_parallel_replicas_)
    : ISourceStep(std::move(header))
    , table_name(std::move(table_name_))
    , table_expression_modifiers(std::move(table_expression_modifiers_))
    , row_level_filter(std::move(row_level_filter_))
    , use_parallel_replicas(use_parallel_replicas_)
{
}

void ReadFromTableStep::initializePipeline(QueryPipelineBuilder &, const BuildQueryPipelineSettings &)
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "initializePipeline is not implementad for ReadFromTableStep");
}

void ReadFromTableStep::describeActions(FormatSettings & format_settings) const
{
    if (row_level_filter)
        SourceStepWithFilter::describeRowLevelFilter(*row_level_filter, format_settings, format_settings.detail_prefix);
}

void ReadFromTableStep::describeActions(JSONBuilder::JSONMap & map) const
{
    if (row_level_filter)
        SourceStepWithFilter::describeRowLevelFilter(*row_level_filter, map);
}

void ReadFromTableStep::serialize(Serialization & ctx) const
{
    writeStringBinary(table_name, ctx.out);

    UInt8 flags = 0;
    if (table_expression_modifiers.hasFinal())
        flags |= 1;
    if (table_expression_modifiers.hasSampleSizeRatio())
        flags |= 2;
    if (table_expression_modifiers.hasSampleOffsetRatio())
        flags |= 4;
    if (use_parallel_replicas)
        flags |= 8;
    if (row_level_filter)
    {
        /// An older peer ignores the filter and returns the rows that it excludes, or takes `additional_table_filters` for a row policy.
        const UInt64 required_step_version
            = row_level_filter->row_policy_step || row_level_filter->has_additional_table_filters ? STEP_VERSION_WITH_ROW_LEVEL_FILTER_STEPS : 1;
        if (ctx.step_version < required_step_version)
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                "The peer cannot apply the row policy or `additional_table_filters` of table {}: upgrade all nodes", table_name);
        flags |= 16;
    }

    writeIntBinary(flags, ctx.out);
    if (table_expression_modifiers.hasSampleSizeRatio())
        serializeRational(*table_expression_modifiers.getSampleSizeRatio(), ctx.out);

    if (table_expression_modifiers.hasSampleOffsetRatio())
        serializeRational(*table_expression_modifiers.getSampleOffsetRatio(), ctx.out);

    if (use_parallel_replicas)
        writeIntBinary(use_parallel_replicas, ctx.out);

    if (row_level_filter)
    {
        row_level_filter->serialize(ctx);
        if (ctx.step_version >= STEP_VERSION_WITH_ROW_LEVEL_FILTER_STEPS)
            row_level_filter->serializeSteps(ctx);
    }
}

QueryPlanStepPtr ReadFromTableStep::deserialize(Deserialization & ctx)
{
    String table_name;
    readStringBinary(table_name, ctx.in);

    UInt8 flags = 0;
    readIntBinary(flags, ctx.in);

    bool has_final = false;
    std::optional<TableExpressionModifiers::Rational> sample_size_ratio;
    std::optional<TableExpressionModifiers::Rational> sample_offset_ratio;

    if (flags & 1)
        has_final = true;

    if (flags & 2)
        sample_size_ratio = deserializeRational(ctx.in);

    if (flags & 4)
        sample_offset_ratio = deserializeRational(ctx.in);

    char use_parallel_replicas = 0;
    if (flags & 8)
        readIntBinary(use_parallel_replicas, ctx.in);

    FilterDAGInfoPtr row_level_filter;
    if (flags & 16)
    {
        row_level_filter = std::make_shared<FilterDAGInfo>(FilterDAGInfo::deserialize(ctx));
        if (ctx.step_version >= STEP_VERSION_WITH_ROW_LEVEL_FILTER_STEPS)
            row_level_filter->deserializeSteps(ctx);
    }

    TableExpressionModifiers table_expression_modifiers(has_final, sample_size_ratio, sample_offset_ratio);
    return std::make_unique<ReadFromTableStep>(
        ctx.output_header, table_name, table_expression_modifiers, std::move(row_level_filter), use_parallel_replicas);
}

QueryPlanStepPtr ReadFromTableStep::clone() const
{
    return std::make_unique<ReadFromTableStep>(*this);
}

void registerReadFromTableStep(QueryPlanStepRegistry & registry);
void registerReadFromTableStep(QueryPlanStepRegistry & registry)
{
    /// Version 1 carries the row policy filter (bit 16 of the flags byte). Version 2 adds the row policy step and the
    /// `additional_table_filters` flag of this filter.
    registry.registerStep(
        "ReadFromTable",
        &ReadFromTableStep::deserialize,
        {{0, 0},
         {1, DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_ROW_LEVEL_FILTER},
         {STEP_VERSION_WITH_ROW_LEVEL_FILTER_STEPS, DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_ROW_LEVEL_FILTER_STEPS}});
}

}
