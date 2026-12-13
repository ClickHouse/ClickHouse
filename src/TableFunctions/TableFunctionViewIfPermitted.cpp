#include <Core/Settings.h>
#include <Interpreters/InterpreterSelectQueryAnalyzer.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTSelectWithUnionQuery.h>
#include <Parsers/ASTCreateQuery.h>
#include <base/types.h>
#include <Storages/StorageNull.h>
#include <Storages/StorageView.h>
#include <Storages/checkAndGetLiteralArgument.h>
#include <TableFunctions/ITableFunction.h>
#include <TableFunctions/TableFunctionFactory.h>
#include <Interpreters/parseColumnsListForTableFunction.h>
#include <Interpreters/evaluateConstantExpression.h>
#include <Interpreters/Context.h>
#include <TableFunctions/registerTableFunctions.h>


namespace DB
{
namespace Setting
{
}

namespace ErrorCodes
{
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
    extern const int BAD_ARGUMENTS;
    extern const int ACCESS_DENIED;
    extern const int NOT_IMPLEMENTED;
}

namespace
{

/* viewIfPermitted(query ELSE null('structure'))
 * Works as "view(query)" if the current user has the permissions required to execute "query"; works as "null('structure')" otherwise.
 */
class TableFunctionViewIfPermitted : public ITableFunction
{
public:
    static constexpr auto name = "viewIfPermitted";

    std::string getName() const override { return name; }

    /// Both paths of this function resolve the `ELSE` function's structure and nothing else, so it
    /// owes what resolving that structure owes no matter which seam asks. The `ELSE` function is
    /// executed separately, where its own execution-mode checks run.
    void checkSourceObjectAccess(const ContextPtr & context, bool /*for_structure*/) const override
    {
        else_table_function->checkSourceAccess(context, /*is_insert_query=*/ false);
        else_table_function->checkEngineAccess(context);
        else_table_function->checkSourceObjectAccess(context, /*for_structure=*/ true);
        else_table_function->checkCreateTemporaryTableAccess(context, /*is_insert_query=*/ false);
    }

    /// The branch this function chooses depends on the current user, and a persisted table has no
    /// user: under the global context it is created and attached with, the `ELSE` branch is unreachable.
    bool canBeUsedToCreateTable() const override { return false; }

    /// For the same reason the function cannot be persisted nested in another table function either,
    /// e.g. `CREATE TABLE ... AS remote(..., viewIfPermitted(...))`: on a local shard the branch is
    /// then decided under the connection's credentials instead of the reader's grants.
    bool dependsOnCurrentUserGrants() const override { return true; }

    void checkCanBeUsedInQueryForAnotherUser() const override
    {
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Table function '{}' cannot be used in the query of a materialized view, of a view or a handler with SQL SECURITY "
            "DEFINER or NONE, or of a view that such a query reads, because the query it chooses would not depend on the user "
            "who reads the result",
            getName());
    }

private:
    StoragePtr executeImpl(const ASTPtr & ast_function, ContextPtr context, const String & table_name, ColumnsDescription cached_columns, bool is_insert_query) const override;

    const char * getStorageEngineName() const override { return "View"; }

    VectorWithMemoryTracking<size_t> skipAnalysisForArguments(const QueryTreeNodePtr & query_node_table_function, ContextPtr context) const override;

    void parseArguments(const ASTPtr & ast_function, ContextPtr context) override;

    ColumnsDescription getActualTableStructure(ContextPtr context, bool is_insert_query) const override;

    bool isPermitted(const ContextPtr & context, const ColumnsDescription & else_columns) const;

    ASTCreateQuery create;
    ASTPtr else_ast;
    TableFunctionPtr else_table_function;
};


VectorWithMemoryTracking<size_t> TableFunctionViewIfPermitted::skipAnalysisForArguments(const QueryTreeNodePtr &, ContextPtr) const
{
    return {0};
}

void TableFunctionViewIfPermitted::parseArguments(const ASTPtr & ast_function, ContextPtr context)
{
    const auto * function = ast_function->as<ASTFunction>();
    if (!function || !function->arguments || (function->arguments->children.size() != 2))
        throw Exception(
            ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
            "Table function '{}' requires two arguments: a SELECT query and a table function",
            getName());

    const auto & arguments = function->arguments->children;
    auto * select = arguments[0]->as<ASTSelectWithUnionQuery>();
    if (!select)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Table function '{}' requires a SELECT query as its first argument", getName());
    create.set(create.select, select->clone());

    else_ast = arguments[1];
    if (!else_ast->as<ASTFunction>())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Table function '{}' requires a table function as its second argument", getName());
    else_table_function = TableFunctionFactory::instance().get(else_ast, context);
}

ColumnsDescription TableFunctionViewIfPermitted::getActualTableStructure(ContextPtr context, bool is_insert_query) const
{
    return else_table_function->getActualTableStructure(context, is_insert_query);
}

StoragePtr TableFunctionViewIfPermitted::executeImpl(
    const ASTPtr & /* ast_function */, ContextPtr context, const std::string & table_name, ColumnsDescription /* cached_columns */, bool is_insert_query) const
{
    StoragePtr storage;
    auto columns = getActualTableStructure(context, is_insert_query);

    if (isPermitted(context, columns))
    {
        storage = std::make_shared<StorageView>(
            StorageID(getDatabaseName(), table_name), create, columns, "", /* is_parameterized_view_ = */ false,
            /* query_is_table_function_argument_ = */ true);
    }
    else
    {
        /// The query names this function, so a `*Cluster` storage of the `ELSE` function could not rewrite it for the replicas.
        if (!is_insert_query && else_table_function->isClusterFunction())
            throw Exception(
                ErrorCodes::NOT_IMPLEMENTED,
                "Table function '{}' does not support reading from a cluster table function '{}' after 'ELSE'",
                getName(),
                else_table_function->getName());

        ContextMutablePtr else_context = Context::createCopy(context);
        else_context->setSetting("parallel_replicas_for_cluster_engines", false);
        storage = else_table_function->execute(
            else_ast, else_context, table_name, /*cached_columns_=*/ {}, /*use_global_context=*/ false, is_insert_query);
    }

    storage->startup();
    return storage;
}

bool TableFunctionViewIfPermitted::isPermitted(const ContextPtr & context, const ColumnsDescription & else_columns) const
{
    SharedHeader sample_block;

    try
    {
        /// Will throw ACCESS_DENIED if the current user is not allowed to execute the SELECT query.
        /// The query argument is a part of the calling query, not a stored definition.
        sample_block = InterpreterSelectQueryAnalyzer::getSampleBlock(
            create.children[0], context, SelectQueryOptions().allowCompoundTableIdentifierQualification());
    }
    catch (Exception & e)
    {
        if (e.code() == ErrorCodes::ACCESS_DENIED)
            return false;
        throw;
    }

    /// We check that columns match only if permitted (otherwise we could reveal the structure to a user who must not know it).
    ColumnsDescription columns{sample_block->getNamesAndTypesList()};
    if (columns != else_columns)
    {
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Table function '{}' requires a SELECT query with the result columns matching a table function after 'ELSE'. "
            "Currently the result columns of the SELECT query are {}, and the table function after 'ELSE' gives {}",
            getName(),
            columns.toString(true),
            else_columns.toString(true));
    }

    return true;
}

}

void registerTableFunctionViewIfPermitted(TableFunctionFactory & factory)
{
    factory.registerFunction<TableFunctionViewIfPermitted>({.description = R"DOC(Returns the result of a SELECT query as a view, but only if the current user has the permissions required to run it; otherwise it returns the result of the ELSE table function. The privileges needed to resolve the structure of the `ELSE` table function are required either way.)DOC", .category = FunctionDocumentation::Category::TableFunction}, SecretArgumentsSpec{}, {.allow_readonly = true});
}

}
