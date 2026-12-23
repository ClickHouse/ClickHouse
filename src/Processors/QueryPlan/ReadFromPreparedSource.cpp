#include <Processors/Formats/IInputFormat.h>
#include <Processors/QueryPlan/ReadFromPreparedSource.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <Storages/IStorage.h>
#include <Core/Settings.h>
#include <Interpreters/Context.h>
#include <Interpreters/ExpressionActions.h>


#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/Serialization.h>
#include <Processors/QueryPlan/QueryPlanStepRegistry.h>
#include <Processors/Sources/NullSource.h>
#include <Processors/Sources/SourceFromSingleChunk.h>
#include <Processors/Transforms/FilterTransform.h>
#include <Columns/ColumnConst.h>
#include <DataTypes/DataTypesNumber.h>
#include <IO/WriteHelpers.h>
#include <IO/ReadHelpers.h>

namespace DB
{

namespace Setting
{
    extern const SettingsUInt64 query_plan_max_step_description_length;
}

namespace ErrorCodes
{
    extern const int INCORRECT_DATA;
    extern const int NOT_IMPLEMENTED;
}

ReadFromPreparedSource::ReadFromPreparedSource(Pipe pipe_)
    : ISourceStep(pipe_.getSharedHeader())
    , pipe(std::move(pipe_))
{
}

void ReadFromPreparedSource::initializePipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &)
{
    for (const auto & processor : pipe.getProcessors())
        processors.emplace_back(processor);

    pipeline.init(std::move(pipe));
}

ReadFromStorageStep::ReadFromStorageStep(
    Pipe pipe_,
    StoragePtr storage_,
    ContextPtr context_,
    const SelectQueryInfo & query_info_)
    : ReadFromPreparedSource(std::move(pipe_))
    , storage(std::move(storage_))
    , context(std::move(context_))
    , query_info(query_info_)
{
    auto description = storage->getName();
    setStepDescription(description, context->getSettingsRef()[Setting::query_plan_max_step_description_length]);

    for (const auto & processor : pipe.getProcessors())
        processor->setStorageLimits(query_info.storage_limits);
}

void ReadFromStorageStep::serialize(Serialization & ctx) const
{
    /// Not a logical error: a caller (e.g. the distributed-plan serializability check) may probe an
    /// unsupported plan, and a logical error would abort debug/fuzzer builds instead of being handled.
    if (storage->getName() != "SystemOne")
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "ReadFromStorageStep serialization is implemented only for StorageSystemOne, got: {}", storage->getName());

    writeStringBinary(storage->getName(), ctx.out);
}

bool ReadFromStorageStep::isSerializable() const
{
    return storage && storage->getName() == "SystemOne";
}

/// The single row of `system.one`, as `StorageSystemOne` produces it.
static Pipe makeSystemOnePipe(SharedHeader header)
{
    auto column = DataTypeUInt8().createColumnConst(1, 0u)->convertToFullColumnIfConst();
    Chunk chunk({ std::move(column) }, 1);

    auto source = std::make_shared<SourceFromSingleChunk>(std::move(header), std::move(chunk));
    source->addTotalRowsApprox(1);
    return Pipe(std::move(source));
}

QueryPlanStepPtr ReadFromStorageStep::clone() const
{
    if (!isSerializable())
        return IQueryPlanStep::clone();

    return std::make_unique<ReadFromStorageStep>(makeSystemOnePipe(getOutputHeader()), storage, context, query_info);
}

void checkSystemOneHeader(const Block & header, std::string_view step_name)
{
    if (header.columns() != 1 || !isUInt8(header.getByPosition(0).type))
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "The output header of a deserialized {} step that reads `system.one` must be a single UInt8 column, got: {}",
            step_name, header.dumpStructure());
}

std::unique_ptr<IQueryPlanStep> ReadFromStorageStep::deserialize(Deserialization & ctx)
{
    String storage_name;
    readStringBinary(storage_name, ctx.in);
    if (storage_name != "SystemOne")
        throw Exception(ErrorCodes::INCORRECT_DATA, "ReadFromStorageStep deserialization is implemented only for StorageSystemOne, got: {}", storage_name);

    checkSystemOneHeader(*ctx.output_header, "ReadFromStorage");

    /// "Fake" system.one represented by a chunk with single row
    return std::make_unique<ReadFromPreparedSource>(makeSystemOnePipe(ctx.output_header));
}

void registerReadFromStorageStep(QueryPlanStepRegistry & registry);
void registerReadFromStorageStep(QueryPlanStepRegistry & registry)
{
    registry.registerStep("ReadFromStorage", ReadFromStorageStep::deserialize);
}

void addEmptySourceToQueryPlan(QueryPlan & query_plan, const Block & source_header, const SelectQueryInfo & query_info)
{
    Pipe pipe(std::make_shared<NullSource>(std::make_shared<const Block>(source_header)));

    if (query_info.row_level_filter)
    {
        auto row_level_actions = std::make_shared<ExpressionActions>(query_info.row_level_filter->actions.clone());
        pipe.addSimpleTransform([&](const SharedHeader & header)
        {
            return std::make_shared<FilterTransform>(header,
                row_level_actions,
                query_info.row_level_filter->column_name,
                query_info.row_level_filter->do_remove_column);
        });
    }

    if (query_info.prewhere_info)
    {
        auto & prewhere_info = *query_info.prewhere_info;
        auto filter_actions = std::make_shared<ExpressionActions>(prewhere_info.prewhere_actions.clone());
        pipe.addSimpleTransform([&](const SharedHeader & header)
        {
            return std::make_shared<FilterTransform>(
                header, filter_actions,
                prewhere_info.prewhere_column_name, prewhere_info.remove_prewhere_column);
        });
    }

    auto read_from_pipe = std::make_unique<ReadFromPreparedSource>(std::move(pipe));
    read_from_pipe->setStepDescription("Read from NullSource");
    query_plan.addStep(std::move(read_from_pipe));
}

}
