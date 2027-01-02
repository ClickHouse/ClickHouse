#include <Common/OptimizedRegularExpression.h>
#include <Common/typeid_cast.h>
#include <Core/Settings.h>
#include <Storages/StorageMerge.h>
#include <Storages/checkAndGetLiteralArgument.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTLiteral.h>
#include <TableFunctions/ITableFunction.h>
#include <Analyzer/FunctionNode.h>
#include <Analyzer/TableFunctionNode.h>
#include <Interpreters/evaluateConstantExpression.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/Context.h>
#include <Access/ContextAccess.h>
#include <TableFunctions/TableFunctionFactory.h>
#include <TableFunctions/registerTableFunctions.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
    extern const int BAD_ARGUMENTS;
    extern const int UNKNOWN_DATABASE;
}

namespace Setting
{
    extern const SettingsUInt64 merge_table_max_tables_to_look_for_schema_inference;
}

namespace
{

[[noreturn]] void throwNoTablesMatchRegexp(const String & source_database_regexp, const String & source_table_regexp)
{
    throw Exception(
        ErrorCodes::BAD_ARGUMENTS,
        "Error while executing table function merge. Either there is no database, which matches regular expression `{}`, or there are "
        "no tables in the database matches `{}`, which fit tables expression: {}",
        source_database_regexp,
        source_database_regexp,
        source_table_regexp);
}

/* merge (db_name, tables_regexp) - creates a temporary StorageMerge.
 * The structure of the table is taken from the first table that came up, suitable for regexp.
 * If there is no such table, an exception is thrown.
 */
class TableFunctionMerge : public ITableFunction
{
public:
    static constexpr auto name = "merge";
    std::string getName() const override { return name; }

    ASTPtr getTableEngineDefinition(bool /*columns_inferred_from_this_call*/) const override;
    bool canRewriteStoredDefinitionToTableEngine() const override { return has_database_argument; }

private:
    StoragePtr executeImpl(const ASTPtr & ast_function, ContextPtr context, const std::string & table_name, ColumnsDescription cached_columns, bool is_insert_query) const override;
    const char * getStorageEngineName() const override { return "Merge"; }

    ColumnsDescription getActualTableStructure(ContextPtr context, bool is_insert_query) const override;
    VectorWithMemoryTracking<size_t> skipAnalysisForArguments(const QueryTreeNodePtr & query_node_table_function, ContextPtr context) const override;
    void parseArguments(const ASTPtr & ast_function, ContextPtr context) override;

    /// The database and the regular expression of the tables are evaluated when the function is parsed. In the target of
    /// a table defined by `remote`, the access to what they match is checked for the user who defines the table, and the
    /// tables are read later with other credentials, so the definition keeps their values: a computed name could match
    /// other tables then. The argument of `REGEXP` is a literal already.
    void evaluateArgumentsOfTableDefinition(ASTFunction & ast_function, const ContextPtr & context) const override
    {
        if (!ast_function.arguments)
            return;
        auto & args = ast_function.arguments->children;
        if (args.size() == 1)
        {
            args[0] = evaluateConstantExpressionAsLiteral(args[0], context);
        }
        else if (args.size() == 2)
        {
            auto [is_regexp, database_ast] = StorageMerge::evaluateDatabaseName(args[0], context);
            if (!is_regexp)
                args[0] = database_ast;
            args[1] = evaluateConstantExpressionAsLiteral(args[1], context);
        }
    }

    String source_database_name_or_regexp;
    String source_table_regexp;
    bool database_is_regexp = false;
    /// Without a database argument the call reads the current database of each evaluation.
    bool has_database_argument = false;
};

VectorWithMemoryTracking<size_t> TableFunctionMerge::skipAnalysisForArguments(const QueryTreeNodePtr & query_node_table_function, ContextPtr) const
{
    auto & table_function_node = query_node_table_function->as<TableFunctionNode &>();
    auto & table_function_arguments_nodes = table_function_node.getArguments().getNodes();
    size_t table_function_arguments_size = table_function_arguments_nodes.size();

    VectorWithMemoryTracking<size_t> result;

    for (size_t i = 0; i < table_function_arguments_size; ++i)
    {
        auto * function_node = table_function_arguments_nodes[i]->as<FunctionNode>();
        if (function_node && function_node->getFunctionName() == "REGEXP")
            result.push_back(i);
    }

    return result;
}

void TableFunctionMerge::parseArguments(const ASTPtr & ast_function, ContextPtr context)
{
    ASTs & args_func = ast_function->children;

    if (args_func.size() != 1)
        throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                        "Table function 'merge' requires from 1 to 2 parameters: "
                        "merge(['db_name',] 'tables_regexp')");

    ASTs & args = args_func.at(0)->children;

    if (args.size() == 1)
    {
        database_is_regexp = false;
        source_database_name_or_regexp = context->getCurrentDatabase();

        /// The current database is not set, for example, in a background thread that interprets a mutation.
        if (source_database_name_or_regexp.empty())
            throw Exception(
                ErrorCodes::UNKNOWN_DATABASE,
                "Table function 'merge' is called with a single argument, so it uses the current database, "
                "but the current database is not set. Specify the database explicitly: merge('db_name', 'tables_regexp')");

        args[0] = evaluateConstantExpressionAsLiteral(args[0], context);
        source_table_regexp = checkAndGetLiteralArgument<String>(args[0], "table_name_regexp");
    }
    else if (args.size() == 2)
    {
        auto [is_regexp, database_ast] = StorageMerge::evaluateDatabaseName(args[0], context);

        has_database_argument = true;
        database_is_regexp = is_regexp;

        if (!is_regexp)
            args[0] = database_ast;
        source_database_name_or_regexp = checkAndGetLiteralArgument<String>(database_ast, "database_name");

        args[1] = evaluateConstantExpressionAsLiteral(args[1], context);
        source_table_regexp = checkAndGetLiteralArgument<String>(args[1], "table_name_regexp");
    }
    else
    {
        throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                        "Table function 'merge' requires from 1 to 2 parameters: "
                        "merge(['db_name',] 'tables_regexp')");
    }
}

ASTPtr TableFunctionMerge::getTableEngineDefinition(bool /*columns_inferred_from_this_call*/) const
{
    ASTPtr database = make_intrusive<ASTLiteral>(source_database_name_or_regexp);
    if (database_is_regexp)
        database = makeASTFunction("REGEXP", database);

    ASTPtr table_regexp = make_intrusive<ASTLiteral>(source_table_regexp);
    return makeTableEngineDefinition("Merge", {database, table_regexp});
}

ColumnsDescription TableFunctionMerge::getActualTableStructure(ContextPtr context, bool /*is_insert_query*/) const
{
    auto res = StorageMerge::getColumnsDescriptionFromSourceTables(
        context,
        source_database_name_or_regexp,
        database_is_regexp,
        source_table_regexp,
        context->getSettingsRef()[Setting::merge_table_max_tables_to_look_for_schema_inference]);
    if (res.empty())
        throwNoTablesMatchRegexp(source_database_name_or_regexp, source_table_regexp);

    return res;
}


StoragePtr TableFunctionMerge::executeImpl(const ASTPtr & /*ast_function*/, ContextPtr context, const std::string & table_name, ColumnsDescription cached_columns, bool /*is_insert_query*/) const
{
    auto res = std::make_shared<StorageMerge>(
        StorageID(getDatabaseName(), table_name),
        std::move(cached_columns),
        String{},
        source_database_name_or_regexp,
        database_is_regexp,
        source_table_regexp,
        context,
        /*keep_inferred_source_metadata=*/ true);

    res->startup();
    return res;
}

}

void registerTableFunctionMerge(TableFunctionFactory & factory)
{
    factory.registerFunction<TableFunctionMerge>(
        {.description = R"DOCS_MD(
Creates a temporary [Merge](/reference/engines/table-engines/special/merge) table.
The table schema is derived from underlying tables by using a union of their columns and by deriving common types.
The same virtual columns are available as for the [Merge](/reference/engines/table-engines/special/merge) table engine.

## Syntax {#syntax}

```sql
merge(['db_name',] 'tables_regexp')
```
## Arguments {#arguments}

| Argument        | Description                                                                                                                                                                                                                                                                                     |
|-----------------|-------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `db_name`       | Possible values (optional, default is `currentDatabase()`):<br/>    - database name,<br/>    - constant expression that returns a string with a database name, for example, `currentDatabase()`,<br/>    - `REGEXP(expression)`, where `expression` is a regular expression to match the DB names. |
| `tables_regexp` | A regular expression to match the table names in the specified DB or DBs.                                                                                                                                                                                                                       |

## Access rights {#access-rights}

The matched tables are read with the same access rules as for the [Merge](/reference/engines/table-engines/special/merge#access-rights) table engine. Data is read only from the matched tables that the current user can see, that is, has the [`SHOW TABLES`](/reference/statements/grant#show) privilege on, and the table schema is derived only from them. A matched table that the user cannot see is skipped without an error. Deriving the schema requires the [`SHOW COLUMNS`](/reference/statements/grant#show) privilege on the tables it is derived from. Reading a matched table that the user can see requires the [`SELECT`](/reference/statements/grant#select) privilege on the columns that the query reads, otherwise the query fails with `ACCESS_DENIED`.

## Related {#related}

- [Merge](/reference/engines/table-engines/special/merge) table engine
)DOCS_MD", .category = FunctionDocumentation::Category::TableFunction}, SecretArgumentsSpec{},
        {.allow_readonly = true}
    );
}

}
