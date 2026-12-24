#include <Processors/QueryPlan/ReadFromTableStep.h>
#include <Processors/QueryPlan/QueryPlanStepRegistry.h>
#include <Processors/QueryPlan/Serialization.h>
#include <Storages/SelectQueryInfo.h>
#include <Core/QueryPlanProtocolDefines.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int NOT_IMPLEMENTED;
    extern const int SUPPORT_IS_DISABLED;
    extern const int INCORRECT_DATA;
}

ReadFromTableStep::ReadFromTableStep(
    SharedHeader header,
    String table_name_,
    TableExpressionModifiers table_expression_modifiers_,
    bool use_parallel_replicas_)
    : ISourceStep(std::move(header))
    , table_name(std::move(table_name_))
    , table_expression_modifiers(std::move(table_expression_modifiers_))
    , use_parallel_replicas(use_parallel_replicas_)
{
}

void ReadFromTableStep::initializePipeline(QueryPipelineBuilder &, const BuildQueryPipelineSettings &)
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "initializePipeline is not implementad for ReadFromTableStep");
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
        /// Version 0 of the step has no room for the row-level filter, and its payload is not length-delimited,
        /// so an older peer would misparse the following bytes. Dropping the filter instead would bypass the row policy.
        if (ctx.step_version < 1)
            throw Exception(
                ErrorCodes::SUPPORT_IS_DISABLED,
                "Serializing a `ReadFromTable` step with a row-level filter requires query plan serialization version >= {}",
                DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_READ_FROM_TABLE_ROW_LEVEL_FILTER);
        flags |= 16;
    }
    /// A read shape that cannot be serialized is dropped: the read then follows the settings, as before version 1.
    if (!read_shape.isDefault() && ctx.step_version >= 1)
        flags |= 32;

    writeIntBinary(flags, ctx.out);
    if (table_expression_modifiers.hasSampleSizeRatio())
        serializeRational(*table_expression_modifiers.getSampleSizeRatio(), ctx.out);

    if (table_expression_modifiers.hasSampleOffsetRatio())
        serializeRational(*table_expression_modifiers.getSampleOffsetRatio(), ctx.out);

    if (use_parallel_replicas)
        writeIntBinary(use_parallel_replicas, ctx.out);

    if (row_level_filter)
        row_level_filter->serialize(ctx);

    if (flags & 32)
    {
        writeVarUInt(read_shape.max_block_size, ctx.out);
        writeBinary(read_shape.single_stream, ctx.out);
        writeVarUInt(read_shape.limit, ctx.out);
    }
}

QueryPlanStepPtr ReadFromTableStep::deserialize(Deserialization & ctx)
{
    String table_name;
    readStringBinary(table_name, ctx.in);

    UInt8 flags = 0;
    readIntBinary(flags, ctx.in);

    const UInt8 known_flags = ctx.step_version >= 1 ? 63 : 15;
    if (flags & ~known_flags)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Unknown flags {} of the `ReadFromTable` step at serialization version {}",
            static_cast<UInt32>(flags), ctx.step_version);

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
        row_level_filter = std::make_shared<FilterDAGInfo>(FilterDAGInfo::deserialize(ctx));

    ReadShape read_shape;
    if (flags & 32)
    {
        readVarUInt(read_shape.max_block_size, ctx.in);
        readBinary(read_shape.single_stream, ctx.in);
        readVarUInt(read_shape.limit, ctx.in);
    }

    TableExpressionModifiers table_expression_modifiers(has_final, sample_size_ratio, sample_offset_ratio);
    auto step = std::make_unique<ReadFromTableStep>(ctx.output_header, table_name, table_expression_modifiers, use_parallel_replicas);
    step->setRowLevelFilter(std::move(row_level_filter));
    step->setReadShape(read_shape);
    return step;
}

QueryPlanStepPtr ReadFromTableStep::clone() const
{
    auto cloned = std::make_unique<ReadFromTableStep>(getOutputHeader(), table_name, table_expression_modifiers, use_parallel_replicas);
    cloned->setReadsOnlyInjectedColumn(reads_only_injected_column);
    cloned->setAccessCheckedColumns(access_checked_columns);
    cloned->setReadShape(read_shape);
    if (row_level_filter)
        cloned->setRowLevelFilter(std::make_shared<FilterDAGInfo>(
            FilterDAGInfo{row_level_filter->actions.clone(), row_level_filter->column_name, row_level_filter->do_remove_column}));
    return cloned;
}

void registerReadFromTableStep(QueryPlanStepRegistry & registry);
void registerReadFromTableStep(QueryPlanStepRegistry & registry)
{
    /// Version 1 adds the row-level filter (flag `16`) of a plan built for the query plan cache and the read shape (flag `32`).
    const QueryPlanStepRegistry::StepVersions versions{{0, 0}, {1, DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_READ_FROM_TABLE_ROW_LEVEL_FILTER}};
    registry.registerStep("ReadFromTable", &ReadFromTableStep::deserialize, versions);
}

}
