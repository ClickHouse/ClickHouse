#include <TableFunctions/TableFunctionTimeSeriesFindMetricFamilies.h>

#include <Parsers/ASTFunction.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}


void TableFunctionTimeSeriesFindMetricFamilies::parseArguments(IAST & ast_function, ContextPtr context)
{
    auto & args_func = ast_function.as<ASTFunction &>();

    if (!args_func.arguments)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Table function '{}' must have arguments.", name);

    auto & args = args_func.mutableChild(args_func.arguments).children;
    config = StorageTimeSeriesFindMetricFamilies::getConfiguration(args, context);
}

VectorWithMemoryTracking<size_t> TableFunctionTimeSeriesFindMetricFamilies::skipAnalysisForArguments(
    const QueryTreeNodePtr & query_node_table_function, ContextPtr) const
{
    /// The name in `name = value` is the name of an argument, not a column or an alias.
    VectorWithMemoryTracking<size_t> result;
    appendNamedArgumentIndexes(query_node_table_function, result);
    return result;
}

ColumnsDescription TableFunctionTimeSeriesFindMetricFamilies::getActualTableStructure(ContextPtr /* context */, bool /* is_insert_query */) const
{
    return StorageTimeSeriesFindMetricFamilies::getColumnsDescription();
}

StoragePtr TableFunctionTimeSeriesFindMetricFamilies::executeImpl(
    const ASTPtr & /* ast_function */,
    ContextPtr /* context */,
    const String & table_name,
    ColumnsDescription /* cached_columns */,
    bool /* is_insert_query */) const
{
    auto res = std::make_shared<StorageTimeSeriesFindMetricFamilies>(StorageID(getDatabaseName(), table_name), config);
    res->startup();
    return res;
}

}
