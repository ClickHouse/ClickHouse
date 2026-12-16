#include <Analyzer/Resolve/TableFunctionsWithClusterAlternativesVisitor.h>

#include <Analyzer/FunctionNode.h>
#include <Analyzer/IdentifierNode.h>
#include <Analyzer/QueryNode.h>
#include <Analyzer/UnionNode.h>
#include <Analyzer/Resolve/IdentifierResolveScope.h>
#include <Analyzer/Resolve/QueryExpressionsAliasVisitor.h>
#include <Analyzer/Utils.h>
#include <Core/Settings.h>
#include <Functions/UserDefined/UserDefinedSQLFunctionFactory.h>
#include <Interpreters/Context.h>
#include <Parsers/ASTCreateSQLFunctionQuery.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTSubquery.h>
#include <TableFunctions/TableFunctionFactory.h>

#include <set>

namespace DB
{

namespace Setting
{
    extern const SettingsBool enable_global_with_statement;
    extern const SettingsBool enable_scopes_for_with_statement;
    extern const SettingsBool execute_exists_as_scalar_subquery;
}

namespace
{

bool rewritesExistsToIn(const ContextPtr & context)
{
    return !context->getSettingsRef()[Setting::execute_exists_as_scalar_subquery];
}

/// The lambda `(parameters) -> body` of the SQL user-defined function `function_name`, if there is one.
ASTPtr tryGetSQLUserDefinedFunctionLambda(const String & function_name)
{
    auto function_ast = UserDefinedSQLFunctionFactory::instance().tryGet(function_name);
    if (!function_ast)
        return {};
    const auto * create_function_query = function_ast->as<ASTCreateSQLFunctionQuery>();
    if (!create_function_query)
        return {};
    return create_function_query->function_core->children.at(0);
}

std::unordered_set<String> getParameterNames(const ASTPtr & lambda)
{
    std::unordered_set<String> parameter_names;
    for (const auto & parameter : lambda->children.at(0)->children.at(0)->children)
        parameter_names.insert(parameter->as<ASTIdentifier &>().name());
    return parameter_names;
}

}

TableFunctionsWithClusterAlternativesVisitor::TableFunctionsWithClusterAlternativesVisitor(const IdentifierResolveScope & scope)
    : global_with_aliases(&scope.global_with_aliases)
    , visited_aliased_expressions(std::make_shared<NodeSet>())
{
    alias_scopes.push_back({&scope.aliases, rewritesExistsToIn(scope.context)});

    /// The same as `tryResolveIdentifierInParentScopes`: from a query, the aliases of a parent scope are visible only with
    /// `enable_global_with_statement`.
    for (const auto * current_scope = &scope; current_scope->parent_scope; current_scope = current_scope->parent_scope)
    {
        const bool scope_is_query = current_scope->scope_node->getNodeType() == QueryTreeNodeType::QUERY
            || current_scope->scope_node->getNodeType() == QueryTreeNodeType::UNION;
        if (scope_is_query && !current_scope->context->getSettingsRef()[Setting::enable_global_with_statement])
            break;
        alias_scopes.push_back({&current_scope->parent_scope->aliases, rewritesExistsToIn(current_scope->parent_scope->context)});
    }
}

TableFunctionsWithClusterAlternativesVisitor::TableFunctionsWithClusterAlternativesVisitor(
    const TableFunctionsWithClusterAlternativesVisitor & parent, const QueryNode & subquery)
    : global_with_aliases(parent.global_with_aliases)
    , own_aliases(std::make_shared<ScopeAliases>())
    , visited_aliased_expressions(parent.visited_aliased_expressions)
{
    /// The same aliases as `QueryAnalyzer::resolveQuery` collects for the scope of the subquery, with its own settings.
    const auto & context = subquery.getContext();
    const auto & settings = context->getSettingsRef();

    QueryTreeNodePtr with_node = subquery.getWithNode();
    QueryExpressionsAliasVisitor alias_visitor(*own_aliases, context);
    if (settings[Setting::enable_scopes_for_with_statement])
    {
        alias_visitor.visit(with_node);
    }
    else
    {
        own_global_with_aliases = std::make_shared<ScopeAliases>(*parent.global_with_aliases);
        QueryExpressionsAliasVisitor global_alias_visitor(*own_global_with_aliases, context);
        global_alias_visitor.visit(with_node);
        *own_aliases = *own_global_with_aliases;
        global_with_aliases = own_global_with_aliases.get();
    }

    for (QueryTreeNodePtr node : {subquery.getProjectionNode(), subquery.getPrewhere(), subquery.getWhere(), subquery.getGroupByNode(),
             subquery.getHaving(), subquery.getWindowNode(), subquery.getQualify(), subquery.getOrderByNode(), subquery.getInterpolate()})
        if (node)
            alias_visitor.visit(node);

    alias_scopes.push_back({own_aliases.get(), rewritesExistsToIn(context)});
    if (settings[Setting::enable_global_with_statement])
        alias_scopes.insert(alias_scopes.end(), parent.alias_scopes.begin(), parent.alias_scopes.end());
}

TableFunctionsWithClusterAlternativesVisitor::TableFunctionsWithClusterAlternativesVisitor(
    const TableFunctionsWithClusterAlternativesVisitor & parent, size_t first_scope)
    : alias_scopes(parent.alias_scopes.begin() + first_scope, parent.alias_scopes.end())
    , global_with_aliases(parent.global_with_aliases)
    , visited_aliased_expressions(parent.visited_aliased_expressions)
{
}

void TableFunctionsWithClusterAlternativesVisitor::visitImpl(const QueryTreeNodePtr & node)
{
    switch (node->getNodeType())
    {
        case QueryTreeNodeType::TABLE_FUNCTION:
            ++table_function_count;
            break;
        case QueryTreeNodeType::TABLE:
            ++table_count;
            break;
        case QueryTreeNodeType::QUERY:
            if (node->as<QueryNode &>().isSubquery())
                ++subquery_count;
            break;
        case QueryTreeNodeType::JOIN:
            has_join = true;
            break;
        case QueryTreeNodeType::IDENTIFIER:
            visitAliasedExpression(node->as<IdentifierNode &>().getIdentifier().front());
            break;
        case QueryTreeNodeType::FUNCTION:
        {
            const auto & function_node = node->as<FunctionNode &>();
            const auto & function_name = function_node.getFunctionName();
            const auto & arguments = function_node.getArguments().getNodes();
            if (isNameOfInFunction(function_name))
            {
                if (arguments.size() == 2 && mayBeSubquery(arguments[1]))
                    has_in_with_subquery = true;
            }
            else if (function_name == "exists" && arguments.size() == 1
                && (arguments[0]->getNodeType() == QueryTreeNodeType::QUERY || arguments[0]->getNodeType() == QueryTreeNodeType::UNION))
            {
                if (existsIsRewrittenToIn())
                    has_in_with_subquery = true;
            }
            else
            {
                /// A lambda bound to an alias.
                visitAliasedExpression(function_name);
                /// The body of a SQL user-defined function is expanded only while resolving, so it may hide an `IN`.
                std::unordered_set<String> functions_in_expansion;
                visitSQLUserDefinedFunction(function_name, functions_in_expansion);
            }
            break;
        }
        default:
            break;
    }
}

bool TableFunctionsWithClusterAlternativesVisitor::needChildVisit(const QueryTreeNodePtr & parent, const QueryTreeNodePtr & child)
{
    /// A subquery is a scope of its own.
    if (const auto * subquery = child->as<QueryNode>())
    {
        TableFunctionsWithClusterAlternativesVisitor subquery_visitor(*this, *subquery);
        subquery_visitor.visit(child);
        merge(subquery_visitor, /*with_in=*/ true);
        return false;
    }

    /// An expression of the `WITH` section is used only through its alias, so an `IN` in it counts only where the alias
    /// is used (see `visitAliasedExpression`), but its tables and subqueries count anyway.
    if (const auto * query = parent->as<QueryNode>(); query && child == query->getWithNode())
    {
        TableFunctionsWithClusterAlternativesVisitor with_visitor(*this, /*first_scope=*/ 0);
        /// The aliases it follows must still be followed where they are used.
        with_visitor.visited_aliased_expressions = std::make_shared<NodeSet>();
        with_visitor.visit(child);
        merge(with_visitor, /*with_in=*/ false);
        return false;
    }

    return true;
}

void TableFunctionsWithClusterAlternativesVisitor::visitAliasedExpression(const String & name)
{
    for (size_t i = 0; i < alias_scopes.size(); ++i)
    {
        const auto & aliases = *alias_scopes[i].aliases;
        auto it = aliases.alias_name_to_expression_node.find(name);
        if (it == aliases.alias_name_to_expression_node.end())
        {
            it = aliases.alias_name_to_lambda_node.find(name);
            if (it == aliases.alias_name_to_lambda_node.end())
                continue;
        }

        const auto & aliased_node = it->second;
        if (!visited_aliased_expressions->insert(aliased_node.get()).second)
            return;

        /// The aliased expression is resolved in the scope of the alias.
        TableFunctionsWithClusterAlternativesVisitor alias_visitor(*this, i);
        if (const auto * aliased_query = aliased_node->as<QueryNode>())
        {
            TableFunctionsWithClusterAlternativesVisitor subquery_visitor(alias_visitor, *aliased_query);
            subquery_visitor.visit(aliased_node);
            merge(subquery_visitor, /*with_in=*/ true, /*with_counts=*/ false);
        }
        else
        {
            alias_visitor.visit(aliased_node);
            merge(alias_visitor, /*with_in=*/ true, /*with_counts=*/ false);
        }
        return;
    }
}

/// Whether the right side of `IN` may be a set built from a subquery. The tree is not resolved yet, so `x IN t` and
/// `x IN cte` are only identifiers here, as is `x IN s` with an alias `s` of a set of constants.
bool TableFunctionsWithClusterAlternativesVisitor::mayBeSubquery(const QueryTreeNodePtr & set_node) const
{
    switch (set_node->getNodeType())
    {
        case QueryTreeNodeType::QUERY:
        case QueryTreeNodeType::UNION:
        case QueryTreeNodeType::TABLE_FUNCTION:
            return true;
        case QueryTreeNodeType::IDENTIFIER:
        {
            const auto & identifier = set_node->as<const IdentifierNode &>().getIdentifier();
            return !identifier.isShort() || aliasMayBeSubquery(identifier.getFullName());
        }
        default:
            return false;
    }
}

/// Whether `name` may be a table or a CTE. An alias of an expression (`[1, 3]`, `tuple(1, 3)`, a function) is not: the
/// set is built from its value, which is computed before the query is sent to the replicas. So is an alias of a subquery
/// (`WITH (SELECT [1, 3]) AS s`), which is a scalar subquery, as is a SQL user-defined function that returns a subquery.
/// An alias of an identifier (`WITH s1 AS s2`) is followed.
bool TableFunctionsWithClusterAlternativesVisitor::aliasMayBeSubquery(String name) const
{
    /// An alias found in a scope is resolved there, so the aliased identifier is looked up from that scope outwards.
    size_t first_scope = 0;
    std::set<std::pair<size_t, String>> visited;
    while (visited.emplace(first_scope, name).second)
    {
        const QueryTreeNodePtr * aliased_node = nullptr;
        for (size_t i = first_scope; i < alias_scopes.size() && !aliased_node; ++i)
        {
            const auto & alias_map = alias_scopes[i].aliases->alias_name_to_expression_node;
            auto it = alias_map.find(name);
            if (it != alias_map.end())
            {
                aliased_node = &it->second;
                first_scope = i;
            }
        }
        if (!aliased_node)
            return true;

        const auto * aliased_identifier = (*aliased_node)->as<IdentifierNode>();
        if (!aliased_identifier)
            return false;
        if (!aliased_identifier->getIdentifier().isShort())
            return true;
        name = aliased_identifier->getIdentifier().getFullName();
    }
    /// A cycle of aliases, which the analyzer rejects.
    return true;
}

/// Account for `IN` and `EXISTS` with a subquery in the body of the SQL user-defined function `function_name`, which
/// appear once it is expanded.
void TableFunctionsWithClusterAlternativesVisitor::visitSQLUserDefinedFunction(
    const String & function_name, std::unordered_set<String> & functions_in_expansion)
{
    auto lambda = tryGetSQLUserDefinedFunctionLambda(function_name);
    if (!lambda)
        return;
    /// A recursive call is rejected when the body is expanded.
    if (!functions_in_expansion.insert(function_name).second)
        return;

    /// The arguments of the call are resolved before they are bound to the parameters, so a subquery argument is a
    /// scalar subquery, and a parameter on the right side of `IN` is never a set built from a subquery.
    visitSQLUserDefinedFunctionBody(lambda->children.at(1), getParameterNames(lambda), functions_in_expansion);
    functions_in_expansion.erase(function_name);
}

/// A scalar subquery in the body is executed before the query is sent to the replicas, so only a subquery on the right
/// side of `IN` or in `EXISTS` counts. So does `IN` a table, a CTE or a table function.
void TableFunctionsWithClusterAlternativesVisitor::visitSQLUserDefinedFunctionBody(
    const ASTPtr & ast, const std::unordered_set<String> & parameter_names, std::unordered_set<String> & functions_in_expansion)
{
    if (const auto * function = ast->as<ASTFunction>())
    {
        const auto * arguments = function->arguments.get();
        if (isNameOfInFunction(function->name) && arguments && arguments->children.size() == 2
            && astMayBeSubquery(arguments->children[1], parameter_names))
            has_in_with_subquery = true;
        else if (function->name == "exists" && arguments && arguments->children.size() == 1 && arguments->children[0]->as<ASTSubquery>())
            has_in_with_subquery |= existsIsRewrittenToIn();
        else
            visitSQLUserDefinedFunction(function->name, functions_in_expansion);
    }
    for (const auto & child : ast->children)
        visitSQLUserDefinedFunctionBody(child, parameter_names, functions_in_expansion);
}

/// The same as `mayBeSubquery`, for the right side of `IN` in the body of a SQL user-defined function.
bool TableFunctionsWithClusterAlternativesVisitor::astMayBeSubquery(const ASTPtr & ast, const std::unordered_set<String> & parameter_names) const
{
    if (ast->as<ASTSubquery>() || ast->as<ASTTableIdentifier>())
        return true;
    if (const auto * identifier = ast->as<ASTIdentifier>())
    {
        if (identifier->compound())
            return true;
        return !parameter_names.contains(identifier->name()) && aliasMayBeSubquery(identifier->name());
    }
    if (const auto * function = ast->as<ASTFunction>())
        return TableFunctionFactory::instance().isTableFunctionName(function->name);
    return false;
}

void TableFunctionsWithClusterAlternativesVisitor::merge(const TableFunctionsWithClusterAlternativesVisitor & other, bool with_in, bool with_counts)
{
    if (with_counts)
    {
        table_count += other.table_count;
        table_function_count += other.table_function_count;
        subquery_count += other.subquery_count;
        has_join |= other.has_join;
    }
    if (with_in)
        has_in_with_subquery |= other.has_in_with_subquery;
}

}
