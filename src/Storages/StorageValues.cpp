#include <Analyzer/TableFunctionNode.h>
#include <Core/Settings.h>
#include <Interpreters/Context.h>
#include <Storages/IStorage.h>
#include <Storages/ColumnsDescription.h>
#include <Storages/StorageValues.h>
#include <Processors/ISource.h>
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

namespace Setting
{
    extern const SettingsUInt64 max_bytes_to_sort;
    extern const SettingsUInt64 max_rows_to_sort;
}

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
}

namespace
{

/// Returns the rows of a chain of `UNION` of queries with no `FROM`, and reports to the progress of reading
/// what the queries of the chain would: each of them reads one row of `system.one`, which is one byte.
class UnionOfConstantsSource final : public ISource
{
public:
    UnionOfConstantsSource(SharedHeader header, Chunk chunk_)
        : ISource(std::move(header), /*enable_auto_progress=*/ false), chunk(std::move(chunk_))
    {
        addTotalRowsApprox(chunk.getNumRows());
    }

    String getName() const override { return "UnionOfConstants"; }

protected:
    Chunk generate() override
    {
        size_t rows = chunk.getNumRows();
        if (rows)
            progress(rows, rows);
        return std::move(chunk);
    }

private:
    Chunk chunk;
};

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
}

Pipe StorageValues::read(
    const Names & column_names,
    const StorageSnapshotPtr & storage_snapshot,
    SelectQueryInfo & query_info,
    ContextPtr context,
    QueryProcessingStage::Enum /*processed_stage*/,
    size_t /*max_block_size*/,
    size_t num_streams)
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
    auto header = std::make_shared<const Block>(block.cloneEmpty());

    /// What the rows stand for is a property of the table expression that is read, not of the storage:
    /// the identical calls of a table function in a query share one storage (see `Context::executeTableFunction`),
    /// and a call of `values` written in the query shares it with the one made of a chain of `UNION` of the same constants.
    const auto * table_function_node = query_info.table_expression ? query_info.table_expression->as<TableFunctionNode>() : nullptr;
    if (!table_function_node || !table_function_node->isUnionOfConstants())
        return Pipe(std::make_shared<SourceFromSingleChunk>(std::move(header), std::move(chunk)));

    /// Every query of the chain was a stream of its own, so what the query around the chain does with every row
    /// (an expensive function, `ARRAY JOIN`) was done for the rows in parallel. It is kept so: the rows are spread
    /// evenly over as many streams as the query reads a table in. The order of the rows was arbitrary, and so it is.
    size_t rows = chunk.getNumRows();
    size_t streams = std::min(num_streams, rows);

    /// The limits on sorting are checked for every stream on its own (see `SortingStep`), after what the query around
    /// the chain does with the rows: an expression can make a row larger, and `ARRAY JOIN` can make several rows of it.
    /// Every query of the chain was a stream of one row, so a limit that is set is kept as it was: a row in a stream.
    /// The limit can be set for the query around the chain and not for the chain itself, so the settings of the query
    /// as a whole are looked at as well.
    auto has_limits_on_sorting = [](const Settings & settings)
    {
        return settings[Setting::max_rows_to_sort] || settings[Setting::max_bytes_to_sort];
    };
    if (has_limits_on_sorting(context->getSettingsRef())
        || (context->hasQueryContext() && has_limits_on_sorting(context->getQueryContext()->getSettingsRef())))
        streams = rows;
    if (streams <= 1)
        return Pipe(std::make_shared<UnionOfConstantsSource>(std::move(header), std::move(chunk)));

    const auto & columns = chunk.getColumns();

    Pipes pipes;
    pipes.reserve(streams);
    for (size_t stream = 0; stream < streams; ++stream)
    {
        size_t begin = rows * stream / streams;
        size_t end = rows * (stream + 1) / streams;

        Columns columns_of_stream;
        columns_of_stream.reserve(columns.size());
        for (const auto & column : columns)
            columns_of_stream.push_back(column->cut(begin, end - begin));

        pipes.emplace_back(std::make_shared<UnionOfConstantsSource>(header, Chunk(std::move(columns_of_stream), end - begin)));
    }

    return Pipe::unitePipes(std::move(pipes));
}

std::optional<UInt64> StorageValues::totalRows(ContextPtr) const
{
    if (has_prepared_pipe)
        return {};
    return res_block.rows();
}

std::optional<Pipe> StorageValues::extractPreparedPipe()
{
    if (!has_prepared_pipe || prepared_pipe_was_read)
        return {};

    prepared_pipe_was_read = true;
    return std::move(prepared_pipe);
}

}
