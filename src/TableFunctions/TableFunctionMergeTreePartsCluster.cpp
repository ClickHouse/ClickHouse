#include <Access/Common/AccessFlags.h>
#include <Analyzer/TableFunctionNode.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/evaluateConstantExpression.h>
#include <Parsers/ASTFunction.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/StorageMergeTreePartsCluster.h>
#include <Storages/StorageProxy.h>
#include <Storages/checkAndGetLiteralArgument.h>
#include <TableFunctions/ITableFunction.h>
#include <TableFunctions/TableFunctionFactory.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
}

namespace
{

/// mergeTreePartsCluster(cluster, database, table)
///
/// Reads a `MergeTree` table of this server on the nodes of a cluster that have neither the table nor any
/// other state, through the `mergeTreeParts` table function. It exists for testing `mergeTreeParts` as a
/// building block of distributed queries, see `StorageMergeTreePartsCluster`.
class TableFunctionMergeTreePartsCluster final : public ITableFunction
{
public:
    static constexpr auto name = "mergeTreePartsCluster";

    std::string getName() const override { return name; }

    /// The arguments are names, not expressions.
    VectorWithMemoryTracking<size_t> skipAnalysisForArguments(const QueryTreeNodePtr & query_node_table_function, ContextPtr) const override
    {
        const auto & table_function_node = query_node_table_function->as<TableFunctionNode &>();
        VectorWithMemoryTracking<size_t> result;
        for (size_t i = 0; i < table_function_node.getArguments().getNodes().size(); ++i)
            result.push_back(i);
        return result;
    }

    /// The data is read from a table, and `SELECT` on it is checked in `getSourceTable`.
    std::optional<AccessTypeObjects::Source> getSourceAccessObject() const override { return std::nullopt; }

private:
    StoragePtr executeImpl(
        const ASTPtr & /*ast_function*/, ContextPtr context, const std::string & table_name, ColumnsDescription /*cached_columns*/, bool /*is_insert_query*/) const override
    {
        auto source_table = getSourceTable(context);
        const auto metadata = source_table->getInMemoryMetadataPtr(context, false);
        return std::make_shared<StorageMergeTreePartsCluster>(
            cluster_name, StorageID(getDatabaseName(), table_name), source_table, metadata->getColumns());
    }

    const char * getStorageEngineName() const override { return ""; }

    ColumnsDescription getActualTableStructure(ContextPtr context, bool /*is_insert_query*/) const override
    {
        const auto metadata = getSourceTable(context)->getInMemoryMetadataPtr(context, false);
        return metadata->getColumns();
    }

    void parseArguments(const ASTPtr & ast_function, ContextPtr context) override
    {
        const auto & function = ast_function->as<ASTFunction &>();
        if (!function.arguments || function.arguments->children.size() != 3)
            throw Exception(
                ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH, "Table function `{}` requires three arguments: cluster, database, table", name);

        auto get_name = [&](size_t index, const char * what)
        {
            auto literal = evaluateConstantExpressionOrIdentifierAsLiteral(function.arguments->children[index], context);
            return checkAndGetLiteralArgument<String>(literal, what);
        };

        cluster_name = get_name(0, "cluster");
        database = get_name(1, "database");
        table = get_name(2, "table");
    }

    StoragePtr getSourceTable(const ContextPtr & context) const
    {
        const StorageID table_id(database, table);
        context->checkAccess(AccessType::SELECT, table_id);

        auto storage = DatabaseCatalog::instance().getTable(table_id, context);
        if (!castStorage<MergeTreeData>(storage, DeferredTable::Load))
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS, "Table function `{}` requires a MergeTree table, and {} is not", name, table_id.getNameForLogs());

        return storage;
    }

    String cluster_name;
    String database;
    String table;
};

}

void registerTableFunctionMergeTreePartsCluster(TableFunctionFactory & factory);
void registerTableFunctionMergeTreePartsCluster(TableFunctionFactory & factory)
{
    factory.registerFunction<TableFunctionMergeTreePartsCluster>(
        {.description = R"DOCS_MD(
Reads a `MergeTree` table of this server on the nodes of a cluster that have neither the table nor any
other state. The server analyzes the indexes of the table, divides the selected mark ranges between the
nodes, and sends every node the query with the table replaced by the `mergeTreeParts` table function over
its share of the parts. The table has to be defined with `SETTINGS disk = disk(...)`, and the disk has to
be reachable from the nodes.

It exists for testing `mergeTreeParts` as a building block of distributed queries and is not a finished
feature: the division is static, so a node that is unavailable fails the query.

## Syntax {#syntax}

```sql
mergeTreePartsCluster(cluster, database, table)
```

## Usage example {#usage-example}

```sql
SELECT station, min(temperature), max(temperature)
FROM mergeTreePartsCluster(workers, datasets, one_trillion_row_challenge)
GROUP BY station
```
)DOCS_MD",
         .category = FunctionDocumentation::Category::TableFunction},
        {});
}

}
