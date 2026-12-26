#include <Processors/QueryPlan/ReadFromStreamLikeEngine.h>

#include <Columns/IColumn.h>
#include <Common/quoteString.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeString.h>
#include <Functions/FunctionFactory.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/Context.h>
#include <Interpreters/ExpressionActions.h>
#include <Interpreters/InterpreterSelectQuery.h>
#include <Processors/IProcessor.h>
#include <Processors/Transforms/ExpressionTransform.h>
#include <QueryPipeline/QueryPipelineBuilder.h>

#include <algorithm>

namespace DB
{
namespace Setting
{
    extern const SettingsBool stream_like_engine_allow_direct_select;
}

namespace ErrorCodes
{
extern const int NOT_FOUND_COLUMN_IN_BLOCK;
extern const int QUERY_NOT_ALLOWED;
}

namespace
{

NamesAndTypesList getRequestedColumns(const Names & column_names, const StorageSnapshotPtr & storage_snapshot)
{
    NamesAndTypesList res;
    for (const auto & name : column_names)
    {
        auto column = storage_snapshot->tryGetSampleColumn(name);
        if (!column)
            throw Exception(ErrorCodes::NOT_FOUND_COLUMN_IN_BLOCK,
                "Column {} not found in table {}", backQuote(name), storage_snapshot->storage.getStorageID().getNameForLogs());
        res.push_back(std::move(*column));
    }
    return res;
}

Names getColumnsToRead(const NamesAndTypesList & requested_columns)
{
    Names res;
    NameSet added;
    for (const auto & column : requested_columns)
    {
        auto name_in_storage = column.getNameInStorage();
        if (added.insert(name_in_storage).second)
            res.push_back(std::move(name_in_storage));
    }
    return res;
}

}

ReadFromStreamLikeEngine::ReadFromStreamLikeEngine(
    const Names & column_names_,
    const StorageSnapshotPtr & storage_snapshot_,
    std::shared_ptr<const StorageLimitsList> storage_limits_,
    ContextPtr context_)
    : ISourceStep{std::make_shared<const Block>(storage_snapshot_->getSampleBlockForColumns(column_names_))}
    , WithContext{context_}
    , storage_limits{std::move(storage_limits_)}
    , requested_columns{getRequestedColumns(column_names_, storage_snapshot_)}
    , columns_to_read{getColumnsToRead(requested_columns)}
{
}

void ReadFromStreamLikeEngine::initializePipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &)
{
    if (!getContext()->getSettingsRef()[Setting::stream_like_engine_allow_direct_select])
        throw Exception(
            ErrorCodes::QUERY_NOT_ALLOWED, "Direct select is not allowed. To enable use setting `stream_like_engine_allow_direct_select`, but be aware that usually the read data is removed from the queue.");

    auto pipe = makePipe();

    /// The sources read the whole columns, so the requested subcolumns are taken from them,
    /// the same way as `StorageValues::read` does.
    if (std::ranges::any_of(requested_columns, [](const auto & column) { return column.isSubcolumn(); }))
    {
        const auto & pipe_header = pipe.getHeader();
        ActionsDAG dag(pipe_header.getColumnsWithTypeAndName());
        const auto inputs = dag.getOutputs();

        ActionsDAG::NodeRawConstPtrs outputs;
        outputs.reserve(requested_columns.size());
        for (const auto & column : requested_columns)
        {
            const auto * column_node = inputs[pipe_header.getPositionByName(column.getNameInStorage())];
            if (!column.isSubcolumn())
            {
                outputs.push_back(column_node);
                continue;
            }

            auto subcolumn_name_type = make_intrusive<DataTypeString>();
            auto subcolumn_name_column = subcolumn_name_type->createColumnConst(0, column.getSubcolumnName());
            const auto & subcolumn_name_node
                = dag.addColumn(std::move(subcolumn_name_column), std::move(subcolumn_name_type), column.getSubcolumnName());

            auto get_subcolumn = FunctionFactory::instance().get("getSubcolumn", getContext());
            const auto & get_subcolumn_node = dag.addFunction(get_subcolumn, {column_node, &subcolumn_name_node}, {});
            outputs.push_back(&dag.addAlias(get_subcolumn_node, column.name));
        }

        dag.getOutputs().swap(outputs);
        auto expression = std::make_shared<ExpressionActions>(std::move(dag));
        pipe.addSimpleTransform([&](const SharedHeader & header)
        {
            return std::make_shared<ExpressionTransform>(header, expression);
        });
    }

    /// Add storage limits.
    for (const auto & processor : pipe.getProcessors())
        processor->setStorageLimits(storage_limits);

    /// Add to processors to get processor info through explain pipeline statement.
    for (const auto & processor : pipe.getProcessors())
        processors.emplace_back(processor);

    pipeline.init(std::move(pipe));
}
}
