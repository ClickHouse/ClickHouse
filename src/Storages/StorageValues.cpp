#include <Storages/IStorage.h>
#include <Storages/ColumnsDescription.h>
#include <Storages/StorageValues.h>
#include <Processors/Sources/SourceFromSingleChunk.h>
#include <Processors/Transforms/ExpressionTransform.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/ExpressionActions.h>
#include <DataTypes/DataTypeString.h>
#include <Functions/FunctionFactory.h>
#include <QueryPipeline/Pipe.h>
#include <Storages/SelectQueryInfo.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
}

namespace
{

NameSet getColumnsMissingIn(const ColumnsDescription & columns, const Block & data)
{
    NameSet missing;
    for (const auto & column : columns.getAllPhysical())
        if (!data.has(column.name))
            missing.insert(column.name);
    return missing;
}

}

StorageValues::StorageValues(
    const StorageID & table_id_,
    const ColumnsDescription & columns_,
    Block res_block_,
    VirtualColumnsDescription virtuals_)
    : IStorage(table_id_), res_block(std::move(res_block_))
{
    StorageInMemoryMetadata storage_metadata;
    storage_metadata.setColumns(columns_);
    storage_metadata.setVirtuals(std::move(virtuals_));
    setInMemoryMetadata(storage_metadata);
    unreadable_columns = getColumnsMissingIn(columns_, res_block);
}

StorageValues::StorageValues(
    const StorageID & table_id_,
    const ColumnsDescription & columns_,
    Pipe prepared_pipe_,
    VirtualColumnsDescription virtuals_)
    : IStorage(table_id_), prepared_pipe(std::move(prepared_pipe_)), has_prepared_pipe(!prepared_pipe.empty())
{
    StorageInMemoryMetadata storage_metadata;
    storage_metadata.setColumns(columns_);
    storage_metadata.setVirtuals(std::move(virtuals_));
    setInMemoryMetadata(storage_metadata);
    if (has_prepared_pipe)
        unreadable_columns = getColumnsMissingIn(columns_, prepared_pipe.getHeader());
}

Pipe StorageValues::read(
    const Names & column_names,
    const StorageSnapshotPtr & storage_snapshot,
    SelectQueryInfo & /*query_info*/,
    ContextPtr context,
    QueryProcessingStage::Enum /*processed_stage*/,
    size_t /*max_block_size*/,
    size_t /*num_streams*/)
{
    storage_snapshot->check(column_names);

    if (has_prepared_pipe)
    {
        if (!prepared_pipe_read_allowed)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "The data of table {} cannot be read while the query is analyzed, e.g. in a scalar subquery or in `EXISTS`",
                getStorageID().getNameForLogs());
        if (prepared_pipe_was_read)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "The data of table {} can be read only once in a query", getStorageID().getNameForLogs());
        prepared_pipe_was_read = true;

        const auto & pipe_header = prepared_pipe.getHeader();
        ActionsDAG dag(pipe_header.getColumnsWithTypeAndName());
        ActionsDAG::NodeRawConstPtrs outputs;
        outputs.reserve(column_names.size());
        for (const auto & name : column_names)
        {
            if (pipe_header.has(name))
            {
                outputs.push_back(dag.getOutputs()[pipe_header.getPositionByName(name)]);
                continue;
            }

            /// The pipe contains only the physical columns, so the subcolumns are extracted from them.
            auto column = storage_snapshot->getColumn(GetColumnsOptions(GetColumnsOptions::All).withSubcolumns(), name);
            if (!column.isSubcolumn())
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Column {} is not found in the data of table {}", name, getStorageID().getNameForLogs());

            const auto * column_node = dag.getOutputs()[pipe_header.getPositionByName(column.getNameInStorage())];
            auto subcolumn_name_type = make_intrusive<DataTypeString>();
            auto subcolumn_name_column = subcolumn_name_type->createColumnConst(0, column.getSubcolumnName());
            const auto & subcolumn_name_node = dag.addColumn(std::move(subcolumn_name_column), std::move(subcolumn_name_type), column.getSubcolumnName());

            auto get_subcolumn = FunctionFactory::instance().get("getSubcolumn", context);
            const auto & get_subcolumn_node = dag.addFunction(get_subcolumn, {column_node, &subcolumn_name_node}, {});
            outputs.push_back(&dag.addAlias(get_subcolumn_node, name));
        }

        dag.getOutputs().swap(outputs);
        auto expression = std::make_shared<ExpressionActions>(std::move(dag));

        prepared_pipe.addSimpleTransform([&](const SharedHeader & header)
        {
            return std::make_shared<ExpressionTransform>(header, expression);
        });

        return std::move(prepared_pipe);
    }

    /// Get only required columns.
    Block block;
    for (const auto & name : column_names)
        block.insert(res_block.getColumnOrSubcolumnByName(name));

    Chunk chunk(block.getColumns(), block.rows());

    /// The columns of the chunk can be replicated. The header must not have replicated columns,
    /// because it is compared with the headers of other parts of the query.
    auto header = block.cloneEmpty();
    for (auto & column : header)
        column.column = column.column->convertToFullColumnIfReplicated();

    return Pipe(std::make_shared<SourceFromSingleChunk>(std::make_shared<const Block>(std::move(header)), std::move(chunk)));
}

std::optional<UInt64> StorageValues::totalRows(ContextPtr) const
{
    if (has_prepared_pipe)
        return {};
    return res_block.rows();
}

NameSet StorageValues::getUnreadableColumns(const ContextPtr &) const
{
    return unreadable_columns;
}

std::optional<Pipe> StorageValues::extractPreparedPipe()
{
    if (!has_prepared_pipe || prepared_pipe_was_read)
        return {};

    prepared_pipe_was_read = true;
    return std::move(prepared_pipe);
}

}
