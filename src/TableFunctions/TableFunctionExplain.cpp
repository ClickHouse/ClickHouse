#include <Analyzer/TableFunctionNode.h>
#include <Core/Block_fwd.h>
#include <Core/Settings.h>
#include <Interpreters/Context.h>
#include <Interpreters/InterpreterExplainQuery.h>
#include <Interpreters/InterpreterSetQuery.h>
#include <Interpreters/SelectQueryOptions.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTSelectWithUnionQuery.h>
#include <Parsers/ASTSubquery.h>
#include <Parsers/ParserSetQuery.h>
#include <Parsers/parseQuery.h>
#include <Processors/Executors/PullingPipelineExecutor.h>
#include <Storages/StorageValues.h>
#include <TableFunctions/ITableFunction.h>
#include <TableFunctions/TableFunctionFactory.h>
#include <TableFunctions/registerTableFunctions.h>


namespace DB
{
namespace Setting
{
    extern const SettingsUInt64 max_parser_backtracks;
    extern const SettingsUInt64 max_parser_depth;
    extern const SettingsUInt64 max_query_size;
}

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int BAD_ARGUMENTS;
    extern const int UNEXPECTED_AST_STRUCTURE;
}

namespace
{

class TableFunctionExplain : public ITableFunction
{
public:
    static constexpr auto name = "viewExplain";

    std::string getName() const override { return name; }

    /// The `EXPLAIN` is executed when the storage is created. For a persisted table it happens on the first access,
    /// with the global context (see `ITableFunction::execute`), so it would explain, and evaluate constant expressions
    /// of, a query with the global access rights, which discloses what the user may have no access to.
    bool canBeUsedToCreateTable() const override { return false; }

    /// For the same reason the function cannot be persisted nested in another table function either,
    /// e.g. `CREATE TABLE ... AS remote(..., viewExplain(...))`.
    bool dependsOnCurrentUserGrants() const override { return true; }

private:
    StoragePtr executeImpl(const ASTPtr & ast_function, ContextPtr context, const String & table_name, ColumnsDescription cached_columns, bool is_insert_query) const override;

    const char * getStorageEngineName() const override
    {
        /// No underlying storage engine
        return "";
    }

    VectorWithMemoryTracking<size_t> skipAnalysisForArguments(const QueryTreeNodePtr & query_node_table_function, ContextPtr context) const override;

    void parseArguments(const ASTPtr & ast_function, ContextPtr context) override;

    ColumnsDescription getActualTableStructure(ContextPtr context, bool is_insert_query) const override;

    InterpreterExplainQuery getInterpreter(ContextPtr context) const;

    ASTPtr query = nullptr;
};

VectorWithMemoryTracking<size_t> TableFunctionExplain::skipAnalysisForArguments(const QueryTreeNodePtr & query_node_table_function, ContextPtr /*context*/) const
{
    const auto & table_function_node = query_node_table_function->as<TableFunctionNode &>();
    const auto & table_function_node_arguments = table_function_node.getArguments().getNodes();
    size_t table_function_node_arguments_size = table_function_node_arguments.size();

    /// `viewExplain` is the internal lowered form of `SELECT * FROM (EXPLAIN ...)`.
    /// Its first two arguments must remain string literals: the `EXPLAIN` kind and
    /// serialized settings, for example `indexes = 1`. The optional third argument
    /// must remain the unresolved `SELECT` query being explained. `parseArguments`
    /// consumes these AST shapes directly, so they do not need expression analysis.
    VectorWithMemoryTracking<size_t> result;
    result.reserve(table_function_node_arguments_size);
    for (size_t i = 0; i < table_function_node_arguments_size; ++i)
        result.push_back(i);

    return result;
}

void TableFunctionExplain::parseArguments(const ASTPtr & ast_function, ContextPtr context)
{
    const auto * function = ast_function->as<ASTFunction>();
    if (!function || !function->arguments)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Table function '{}' cannot be called directly, use `SELECT * FROM (EXPLAIN ...)` syntax", getName());

    size_t num_args = function->arguments->children.size();
    if (num_args < 2 || num_args > 4)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Table function '{}' requires 2 or 3 arguments, or 4 for EXPLAIN AI, got {}", getName(), num_args);

    const auto & kind_arg = function->arguments->children[0];
    const auto * kind_literal = kind_arg->as<ASTLiteral>();
    if (!kind_literal || kind_literal->value.getType() != Field::Types::String)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Table function '{}' requires a String argument for EXPLAIN kind, got '{}'",
            getName(), kind_arg->formatForErrorMessage());

    ASTExplainQuery::ExplainKind kind = ASTExplainQuery::fromString(kind_literal->value.safeGet<String>());
    auto explain_query = make_intrusive<ASTExplainQuery>(kind);
    if (num_args == 4)
    {
        const auto * hash = function->arguments->children[3]->as<ASTLiteral>();
        if (kind != ASTExplainQuery::AI || !hash || hash->value.getType() != Field::Types::UInt64)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Only EXPLAIN AI accepts a query hash");
        explain_query->explained_query_hash = hash->value.safeGet<UInt64>();
    }

    const auto * settings_arg = function->arguments->children[1]->as<ASTLiteral>();
    if (!settings_arg || settings_arg->value.getType() != Field::Types::String)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Table function '{}' requires a serialized string settings argument, got '{}'",
            getName(), function->arguments->children[1]->formatForErrorMessage());

    const auto & settings_str = settings_arg->value.safeGet<String>();
    if (!settings_str.empty())
    {
        const Settings & settings = context->getSettingsRef();

        /// parse_only_internals_ = true - we don't want to parse `SET` keyword.
        /// shorthand_syntax_ = false - `EXPLAIN` settings are read as numbers by
        /// `InterpreterExplainQuery::checkAndGetSettings`, with no schema to check a bare
        /// `SETTINGS name` against, so the shorthand must be rejected here exactly as
        /// `ParserExplainQuery` rejects it for `EXPLAIN` itself.
        ParserSetQuery settings_parser(/* parse_only_internals_ = */ true, /* shorthand_syntax_ = */ false);
        ASTPtr settings_ast = parseQuery(
            settings_parser, settings_str, settings[Setting::max_query_size], settings[Setting::max_parser_depth], settings[Setting::max_parser_backtracks]);
        explain_query->setSettings(std::move(settings_ast));
    }

    if (function->arguments->children.size() > 2)
    {
        const auto & subquery_arg = function->arguments->children[2];
        const auto * subquery = subquery_arg->as<ASTSubquery>();

        if (!subquery)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Table function '{}' requires a subquery argument, got '{}'",
                getName(), subquery_arg->formatForErrorMessage());

        if (subquery->children.empty())
            throw Exception(ErrorCodes::UNEXPECTED_AST_STRUCTURE,
                "A subquery AST element must have a child");

        const auto & query_arg = subquery->children[0];

        if (!query_arg->as<ASTSelectWithUnionQuery>())
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Table function '{}' requires a EXPLAIN's SELECT query argument, got '{}'",
                getName(), query_arg->formatForErrorMessage());

        explain_query->setExplainedQuery(query_arg);
    }
    else if (kind != ASTExplainQuery::ExplainKind::CurrentTransaction)
    {
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Table function '{}' requires a query argument", getName());
    }

    query = std::move(explain_query);
}

ColumnsDescription TableFunctionExplain::getActualTableStructure(ContextPtr context, bool /*is_insert_query*/) const
{
    Block sample_block = getInterpreter(context).getSampleBlock(query->as<ASTExplainQuery>()->getKind()); /// NOLINT(readability-static-accessed-through-instance)
    ColumnsDescription columns_description;
    for (const auto & column : sample_block.getColumnsWithTypeAndName())
        columns_description.add(ColumnDescription(column.name, column.type));
    return columns_description;
}

Block executeMonoBlock(QueryPipeline & pipeline)
{
    if (!pipeline.pulling())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Expected pulling pipeline");

    PullingPipelineExecutor pulling_executor(pipeline);
    Blocks blocks;
    while (true)
    {
        Block block;
        if (pulling_executor.pull(block))
            blocks.push_back(std::move(block));
        else
            break;
    }

    return concatenateBlocks(blocks);
}

StoragePtr TableFunctionExplain::executeImpl(
    const ASTPtr & /*ast_function*/, ContextPtr context, const std::string & table_name, ColumnsDescription cached_columns, bool is_insert_query) const
{
    /// Only a persisted table passes its columns: it was created before such tables were refused (see above).
    if (!cached_columns.empty())
    {
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "A table created with table function '{}' cannot be used any more, because the function cannot be used to create a "
            "table. Drop the table",
            getName());
    }

    /// To support settings inside explain subquery.
    auto mutable_context = Context::createCopy(context);
    InterpreterSetQuery::applySettingsFromQuery(query, mutable_context);
    /// The explained query is a part of the calling query, not a stored definition.
    mutable_context->setAllowCompoundTableIdentifierQualification(true);
    BlockIO blockio = getInterpreter(mutable_context).execute();
    Block block = executeMonoBlock(blockio.pipeline);

    StorageID storage_id(getDatabaseName(), table_name);
    auto storage = std::make_shared<StorageValues>(storage_id, getActualTableStructure(context, is_insert_query), std::move(block));
    storage->startup();
    return storage;
}

InterpreterExplainQuery TableFunctionExplain::getInterpreter(ContextPtr context) const
{
    if (!query)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Table function '{}' requires a explain query argument", getName());

    return InterpreterExplainQuery(query, context, SelectQueryOptions{});
}

}

void registerTableFunctionExplain(TableFunctionFactory & factory)
{
    factory.registerFunction<TableFunctionExplain>({
            .description=R"(
                Returns result of EXPLAIN query.
                The function should not be called directly but can be invoked via `SELECT * FROM (EXPLAIN <query>)`.
                You can use this query to process the result of EXPLAIN further using SQL (e.g., in tests).
                Example:
                [example:1]
                )",
            .examples={
                {"1",
                 "SELECT explain FROM (EXPLAIN AST SELECT * FROM system.numbers) WHERE explain LIKE '%Asterisk%'",
                 R"(
┌─explain──────┐
│     Asterisk │
└──────────────┘
)"}},
            .category = FunctionDocumentation::Category::TableFunction
        }, SecretArgumentsSpec{}, {.is_expression_argument_fn = [](const ASTs &, size_t position) { return position == 2; }});
}

}
