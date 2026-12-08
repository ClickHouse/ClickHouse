#include <Interpreters/qualifyTableNamesInViewDefinition.h>

#include <Analyzer/Identifier.h>
#include <Analyzer/Passes/QueryAnalysisPass.h>
#include <Analyzer/QueryTreeBuilder.h>
#include <Analyzer/Resolve/TableReferenceResolutions.h>
#include <Common/quoteString.h>
#include <Core/Field.h>
#include <Interpreters/Context.h>
#include <Interpreters/misc.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTSelectWithUnionQuery.h>
#include <Parsers/ASTSetQuery.h>
#include <Parsers/ASTSubquery.h>
#include <Parsers/ASTTablesInSelectQuery.h>

#include <fmt/ranges.h>

#include <unordered_map>


namespace DB
{

namespace ErrorCodes
{
    extern const int AMBIGUOUS_IDENTIFIER;
    extern const int BAD_QUERY_PARAMETER;
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
    extern const int UNKNOWN_TABLE;
}

namespace
{

void checkGlobalWithSettingIsNotChanged(const IAST & ast)
{
    if (const auto * set_query = ast.as<ASTSetQuery>())
    {
        bool is_changed = std::ranges::find(set_query->default_settings, "enable_global_with_statement") != set_query->default_settings.end();
        for (const auto & change : set_query->changes)
            is_changed |= change.name == "enable_global_with_statement";

        if (is_changed)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Setting `enable_global_with_statement` is not supported in a view definition: "
                "the query of a view is always analyzed with it enabled");
    }

    for (const auto & child : ast.children)
        checkGlobalWithSettingIsNotChanged(*child);
}

String describe(const TableReferenceResolution & resolution)
{
    switch (resolution.kind)
    {
        case TableReferenceResolution::Kind::CatalogTable:
            return "table " + resolution.storage_id.getFullTableName();
        case TableReferenceResolution::Kind::TemporaryTable:
            return "temporary table";
        case TableReferenceResolution::Kind::CTE:
            return "common table expression";
        case TableReferenceResolution::Kind::TableExpression:
            return "table expression of the query";
        case TableReferenceResolution::Kind::Expression:
            return "expression";
    }
}

bool needsDatabase(const ASTIdentifier & identifier)
{
    return !identifier.compound() && !identifier.isParam();
}

/// The identifier of the right operand of `IN`, if the operand is an identifier.
const ASTIdentifier * tryGetIdentifierOperandOfIn(const IAST & ast)
{
    const auto * function = ast.as<ASTFunction>();
    if (!function || !function->arguments || !functionIsInOrGlobalInOperator(function->name) || function->arguments->children.size() != 2)
        return nullptr;
    return function->arguments->children[1]->as<ASTIdentifier>();
}

/// Whether the analyzed query has a name without a database that has no resolution.
bool hasUnresolvedNames(const IAST & ast, const TableReferenceResolutions & resolutions)
{
    if (const auto * table_expression = ast.as<ASTTableExpression>(); table_expression && table_expression->database_and_table_name)
    {
        if (needsDatabase(table_expression->database_and_table_name->as<ASTTableIdentifier &>()) && !resolutions.by_ast.contains(&ast))
            return true;
    }
    else if (const auto * identifier = tryGetIdentifierOperandOfIn(ast))
    {
        if (needsDatabase(*identifier) && !resolutions.by_ast.contains(identifier))
            return true;
    }

    for (const auto & child : ast.children)
        if (hasUnresolvedNames(*child, resolutions))
            return true;
    return false;
}

void analyze(const ASTPtr & query, const ContextPtr & context, bool is_parameterized_view, TableReferenceResolutions & resolutions)
{
    /// Without a copy, so that the resolutions refer to the nodes of `query`.
    auto query_tree = buildQueryTreeOfViewDefinition(query, context, is_parameterized_view);
    QueryAnalysisPass analysis_pass(
        /*only_analyze_=*/ true,
        /*positional_arguments_already_resolved_=*/ false,
        /*replaced_storage_=*/ nullptr,
        /*view_source_in_subqueries_=*/ false,
        /*allow_compound_table_identifier_qualification_=*/ true,
        &resolutions);
    analysis_pass.run(query_tree, context);
}

/// A query in an argument of a table function (`view`, `viewExplain`, `remote(..., view(...))`) can be skipped
/// by the analysis of the enclosing query. Then it is analyzed on its own, as the table function runs it.
void analyzeQueriesInArgumentsOfTableFunction(const IAST & ast, const ContextPtr & context, bool is_parameterized_view, TableReferenceResolutions & resolutions)
{
    const auto * function = ast.as<ASTFunction>();
    if (!function || !function->arguments)
        return;

    for (const auto & argument : function->arguments->children)
    {
        ASTPtr query = argument->as<ASTSubquery>() && !argument->children.empty() ? argument->children.front() : argument;
        if (query->as<ASTSelectWithUnionQuery>())
        {
            if (hasUnresolvedNames(*query, resolutions))
                analyze(query, context, is_parameterized_view, resolutions);
        }
        else
            analyzeQueriesInArgumentsOfTableFunction(*argument, context, is_parameterized_view, resolutions);
    }
}

void analyzeQueriesInTableFunctionArguments(const IAST & ast, const ContextPtr & context, bool is_parameterized_view, TableReferenceResolutions & resolutions)
{
    if (const auto * table_expression = ast.as<ASTTableExpression>(); table_expression && table_expression->table_function)
        analyzeQueriesInArgumentsOfTableFunction(*table_expression->table_function, context, is_parameterized_view, resolutions);

    for (const auto & child : ast.children)
        analyzeQueriesInTableFunctionArguments(*child, context, is_parameterized_view, resolutions);
}

/// Returns the table of the catalog that the name was resolved to, if it was.
std::optional<StorageID> getResolvedCatalogTable(const IAST * analyzed_key, const ASTIdentifier & identifier, const TableReferenceResolutions & resolutions)
{
    auto it = resolutions.by_ast.find(analyzed_key);
    if (it == resolutions.by_ast.end())
        throw Exception(ErrorCodes::UNKNOWN_TABLE,
            "Name {} in the view definition was not resolved, because it is in a part of the query that is not analyzed "
            "(an expression that is not used or not evaluated). Specify the database explicitly or remove that part of the query",
            backQuoteIfNeed(identifier.name()));

    if (it->second.size() > 1)
    {
        Strings descriptions;
        for (const auto & resolution : it->second)
            descriptions.push_back(describe(resolution));
        throw Exception(ErrorCodes::AMBIGUOUS_IDENTIFIER,
            "Name {} in the view definition is resolved in different ways ({}) depending on where "
            "the common table expression that contains it is referenced from. Specify the database explicitly or rename one of them",
            backQuoteIfNeed(identifier.name()), fmt::join(descriptions, ", "));
    }

    const auto & resolution = it->second.front();
    if (!resolution.isCatalogTable())
        return {};
    return resolution.storage_id;
}

/// With the name of the table itself: the right operand of `IN` can be an alias of it (`WITH t AS a ... IN a`).
ASTPtr makeQualifiedTableIdentifier(const StorageID & table_id, const ASTIdentifier & identifier)
{
    auto qualified = make_intrusive<ASTTableIdentifier>(table_id.database_name, table_id.table_name);
    if (!identifier.alias.empty())
        qualified->setAlias(identifier.alias);
    return qualified;
}

using CopiedNodes = std::unordered_map<const IAST *, const IAST *>;

/// Maps every node of an AST to the node of its copy at the same position.
void pairWithCopy(const IAST & ast, const IAST & copy, CopiedNodes & copied_nodes)
{
    if (ast.children.size() != copy.children.size() || ast.getID() != copy.getID())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "A copy of {} has another structure: {}", ast.getID(), copy.getID());

    copied_nodes.emplace(&ast, &copy);
    for (size_t i = 0; i < ast.children.size(); ++i)
        pairWithCopy(*ast.children[i], *copy.children[i], copied_nodes);
}

void addDatabaseToResolvedTables(IAST & ast, const CopiedNodes & analyzed_nodes, const TableReferenceResolutions & resolutions)
{
    /// Before a child is replaced.
    for (auto & child : ast.children)
        addDatabaseToResolvedTables(*child, analyzed_nodes, resolutions);

    if (auto * table_expression = ast.as<ASTTableExpression>(); table_expression && table_expression->database_and_table_name)
    {
        const auto & identifier = table_expression->database_and_table_name->as<ASTTableIdentifier &>();
        if (needsDatabase(identifier))
        {
            if (auto table_id = getResolvedCatalogTable(analyzed_nodes.at(&ast), identifier, resolutions))
            {
                auto qualified = makeQualifiedTableIdentifier(*table_id, identifier);
                for (auto & child : table_expression->children)
                    if (child.get() == table_expression->database_and_table_name.get())
                        child = qualified;
                table_expression->database_and_table_name = qualified;
            }
        }
    }
    else if (table_expression && table_expression->table_function)
    {
        /// A call of a parameterized view: `v(p = 1)` is stored as `db.v(p = 1)`. Table functions have no resolution.
        auto & function = table_expression->table_function->as<ASTFunction &>();
        auto it = resolutions.by_ast.find(analyzed_nodes.at(&function));
        if (it != resolutions.by_ast.end() && it->second.size() == 1 && it->second.front().isCatalogTable())
        {
            /// The parts of a compound function name are kept joined, so a name with a dot in a part is left as written.
            const String & database = it->second.front().storage_id.database_name;
            Identifier qualified_name(database + "." + function.name);
            if (qualified_name.getPartsSize() == 2 && qualified_name[0] == database && qualified_name[1] == function.name)
            {
                function.name = qualified_name.getFullName();
                function.setIsCompoundName(true);
            }
        }
    }
    else if (const auto * identifier = tryGetIdentifierOperandOfIn(ast); identifier && needsDatabase(*identifier))
    {
        if (auto table_id = getResolvedCatalogTable(analyzed_nodes.at(identifier), *identifier, resolutions))
            ast.as<ASTFunction &>().arguments->children[1] = makeQualifiedTableIdentifier(*table_id, *identifier);
    }
}

}

ASTPtr qualifyTableNamesInViewDefinition(const ASTPtr & select, const ContextPtr & context, bool is_parameterized_view)
{
    checkGlobalWithSettingIsNotChanged(*select);

    auto analysis_context = Context::createCopy(context);
    /// The definition is analyzed like the query of an initial query, see `getMaterializedViewSampleBlock`.
    analysis_context->setQueryKindInitial();
    analysis_context->setAllowCompoundTableIdentifierQualification(false);
    analysis_context->setSetting("enable_global_with_statement", Field{true});

    /// Building a query tree changes the AST (`limit` is dropped from `SETTINGS`), so a copy is analyzed.
    /// A copy of a copy has its children in the same order, so the nodes of the two correspond by position.
    ASTPtr result = select->clone();
    ASTPtr analyzed = result->clone();
    CopiedNodes analyzed_nodes;
    pairWithCopy(*result, *analyzed, analyzed_nodes);

    TableReferenceResolutions resolutions;
    try
    {
        analyze(analyzed, analysis_context, is_parameterized_view, resolutions);
        analyzeQueriesInTableFunctionArguments(*analyzed, analysis_context, is_parameterized_view, resolutions);
    }
    catch (Exception & e)
    {
        /// The placeholder has its own message.
        if (is_parameterized_view && e.code() != ErrorCodes::BAD_QUERY_PARAMETER)
            e.addMessage("While analyzing the definition of a parameterized view (a query parameter is not a constant there: "
                "it has no value and is analyzed as `__queryParameter('name', 'Type')`)");
        throw;
    }

    addDatabaseToResolvedTables(*result, analyzed_nodes, resolutions);
    return result;
}

}
