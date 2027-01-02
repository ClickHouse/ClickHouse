#include <Processors/QueryPlan/ReadNothingStep.h>
#include <Processors/QueryPlan/QueryPlanStepRegistry.h>
#include <Processors/QueryPlan/Serialization.h>
#include <Processors/Sources/NullSource.h>

#include <QueryPipeline/QueryPipelineBuilder.h>

#include <Storages/StorageSnapshot.h>

#include <Interpreters/Streaming/Utils.h>

#include <Core/Streaming/Settings.h>
#include <Core/Streaming/StreamColumns.h>

namespace DB
{

static Block makeTableExpressionHeader(
    const StorageSnapshotPtr & storage_snapshot,
    const Names & column_names,
    const ColumnsWithTypeAndName & additional_columns,
    const std::optional<TableExpressionModifiers> & modifiers)
{
    auto header = storage_snapshot->getSampleBlockForColumns(column_names);

    for (const auto & column : additional_columns)
        header.insert(column);

    if (modifiers && modifiers->hasStream())
        if (const auto type = tryGetTimeAttributeType(*modifiers->getStreamSettings(), storage_snapshot))
            header.insert({type->createColumn(), type, getStreamColumnName(StreamColumn::TimeAttribute)});

    return header;
}

ReadNothingStep::ReadNothingStep(SharedHeader output_header_, std::optional<TableExpressionModifiers> table_expression_modifiers_)
    : ISourceStep(std::move(output_header_))
    , table_expression_modifiers(std::move(table_expression_modifiers_))
{
}

std::unique_ptr<ReadNothingStep> ReadNothingStep::create(SharedHeader header)
{
    return std::unique_ptr<ReadNothingStep>(new ReadNothingStep(std::move(header), {}));
}

std::unique_ptr<ReadNothingStep> ReadNothingStep::create(
    const StorageSnapshotPtr & storage_snapshot,
    const Names & column_names,
    const ColumnsWithTypeAndName & additional_columns,
    std::optional<TableExpressionModifiers> table_expression_modifiers)
{
    auto header = std::make_shared<const Block>(
        makeTableExpressionHeader(storage_snapshot, column_names, additional_columns, table_expression_modifiers));
    return std::unique_ptr<ReadNothingStep>(new ReadNothingStep(std::move(header), std::move(table_expression_modifiers)));
}

QueryPlanStepPtr ReadNothingStep::clone() const
{
    return std::unique_ptr<ReadNothingStep>(new ReadNothingStep(getOutputHeader(), table_expression_modifiers));
}

void ReadNothingStep::initializePipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &)
{
    pipeline.init(Pipe(std::make_shared<NullSource>(getOutputHeader())));
}

bool ReadNothingStep::isSerializable() const
{
    return !table_expression_modifiers || !table_expression_modifiers->hasStream();
}

void ReadNothingStep::serialize(Serialization & ctx) const
{
    /// The output header is the whole state, and the plan writes it generically for every node.
    (void)ctx;
}

QueryPlanStepPtr ReadNothingStep::deserialize(Deserialization & ctx)
{
    return create(ctx.output_header);
}

void registerReadNothingStep(QueryPlanStepRegistry & registry);
void registerReadNothingStep(QueryPlanStepRegistry & registry)
{
    registry.registerStep("ReadNothing", &ReadNothingStep::deserialize);
}

}
