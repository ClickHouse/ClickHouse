#include <Analyzer/Resolve/TableFunctionsWithClusterAlternativesVisitor.h>

#include <Access/AccessRights.h>
#include <Access/ContextAccess.h>
#include <Analyzer/ArrayJoinNode.h>
#include <Analyzer/FunctionNode.h>
#include <Analyzer/IdentifierNode.h>
#include <Analyzer/JoinNode.h>
#include <Analyzer/LambdaNode.h>
#include <Analyzer/QueryNode.h>
#include <Analyzer/UnionNode.h>
#include <Analyzer/Resolve/FunctionCompositionRewrite.h>
#include <Analyzer/Resolve/IdentifierResolveScope.h>
#include <Analyzer/Resolve/QueryExpressionsAliasVisitor.h>
#include <Analyzer/Utils.h>
#include <Core/Settings.h>
#include <Functions/FunctionFactory.h>
#include <Functions/UserDefined/UserDefinedSQLFunctionFactory.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Parsers/ASTCreateSQLFunctionQuery.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTSubquery.h>
#include <Storages/StorageAlias.h>
#include <Storages/StorageProxy.h>
#include <Storages/StorageSet.h>
#include <TableFunctions/TableFunctionFactory.h>
#include <base/sort.h>

#include <set>

namespace DB
{

namespace Setting
{
    extern const SettingsBool enable_global_with_statement;
    extern const SettingsBool enable_scopes_for_with_statement;
    extern const SettingsBool enable_table_namespaces;
    extern const SettingsBool execute_exists_as_scalar_subquery;
    extern const SettingsBool parallel_replicas_allow_in_with_subquery;
    extern const SettingsBool parallel_replicas_for_cluster_engines;
}

namespace
{

bool rewritesExistsToIn(const ContextPtr & context)
{
    return !context->getSettingsRef()[Setting::execute_exists_as_scalar_subquery];
}

/// The arguments `(tuple(parameters), body)` of the lambda of the SQL user-defined function `function_name`, if there is one.
ASTPtr tryGetSQLUserDefinedFunctionLambdaArguments(const String & function_name)
{
    auto function_ast = UserDefinedSQLFunctionFactory::instance().tryGet(function_name);
    if (!function_ast)
        return {};
    const auto * create_function_query = function_ast->as<ASTCreateSQLFunctionQuery>();
    if (!create_function_query)
        return {};
    return create_function_query->function_core->children.at(0);
}

/// The same as `TableExpressionsAliasVisitor`: the aliases of the table expressions of a join tree.
void collectTableExpressionAliases(const QueryTreeNodePtr & node, NameSet & aliases)
{
    if (!node)
        return;
    if (node->hasAlias())
        aliases.insert(node->getAlias());
    switch (node->getNodeType())
    {
        case QueryTreeNodeType::ARRAY_JOIN:
            collectTableExpressionAliases(node->as<const ArrayJoinNode &>().getTableExpressionNode(), aliases);
            break;
        case QueryTreeNodeType::CROSS_JOIN:
            for (const auto & child : node->getChildren())
                collectTableExpressionAliases(child, aliases);
            break;
        case QueryTreeNodeType::JOIN:
            collectTableExpressionAliases(node->as<const JoinNode &>().getLeftTableExpressionNode(), aliases);
            collectTableExpressionAliases(node->as<const JoinNode &>().getRightTableExpressionNode(), aliases);
            break;
        default:
            break;
    }
}

/// The names of the parameters of a lambda, from its arguments `(tuple(parameters), body)`.
NameSet getParameterNames(const ASTPtr & lambda_arguments)
{
    NameSet parameter_names;
    if (lambda_arguments->children.empty())
        return parameter_names;
    const auto * parameters = lambda_arguments->children[0]->as<ASTFunction>();
    if (!parameters || !parameters->arguments)
        return parameter_names;
    for (const auto & parameter : parameters->arguments->children)
        if (const auto * identifier = parameter->as<ASTIdentifier>())
            parameter_names.insert(identifier->name());
    return parameter_names;
}

}

TableFunctionsWithClusterAlternativesVisitor::TableFunctionsWithClusterAlternativesVisitor(const IdentifierResolveScope & scope)
    : global_with_aliases(&scope.global_with_aliases)
    , context(scope.context)
    , visited_aliased_expressions(std::make_shared<NodeSet>())
    , table_expression_names(std::make_shared<NameSet>())
{
    /// `QueryAnalyzer::resolveQuery` uses `mayHaveInWithSubquery` only with these settings. Otherwise only count, as the
    /// analysis is not free: the visitor of each query visits all of its subqueries.
    const auto & settings = scope.context->getSettingsRef();
    analyze_in = !settings[Setting::parallel_replicas_allow_in_with_subquery] && settings[Setting::parallel_replicas_for_cluster_engines];

    alias_scopes.push_back({.aliases = &scope.aliases, .exists_is_rewritten_to_in = rewritesExistsToIn(scope.context)});

    /// The same as `tryResolveIdentifierInParentScopes`: from a query, the aliases of a parent scope are visible only with
    /// `enable_global_with_statement`.
    for (const auto * current_scope = &scope; current_scope->parent_scope; current_scope = current_scope->parent_scope)
    {
        const bool scope_is_query = current_scope->scope_node->getNodeType() == QueryTreeNodeType::QUERY
            || current_scope->scope_node->getNodeType() == QueryTreeNodeType::UNION;
        if (scope_is_query && !current_scope->context->getSettingsRef()[Setting::enable_global_with_statement])
            break;
        alias_scopes.push_back({
            .aliases = &current_scope->parent_scope->aliases,
            .exists_is_rewritten_to_in = rewritesExistsToIn(current_scope->parent_scope->context)});
    }

    if (!analyze_in)
        return;

    /// The CTEs of the scope of the query are already removed from its `WITH` section, and the aliases of its table
    /// expressions are collected.
    for (const auto * current_scope = &scope; current_scope; current_scope = current_scope->parent_scope)
    {
        for (const auto & [cte_name, _] : current_scope->cte_name_to_query_node)
            table_expression_names->insert(cte_name);
        for (const auto & [alias, _] : current_scope->aliases.alias_name_to_table_expression_node)
            table_expression_names->insert(alias);
    }
}

TableFunctionsWithClusterAlternativesVisitor::TableFunctionsWithClusterAlternativesVisitor(
    const TableFunctionsWithClusterAlternativesVisitor & parent, const QueryNode & subquery)
    : global_with_aliases(parent.global_with_aliases)
    , own_aliases(std::make_shared<ScopeAliases>())
    , context(subquery.getContext())
    , visited_aliased_expressions(parent.visited_aliased_expressions)
    , table_expression_names(parent.table_expression_names)
    , analyze_in(parent.analyze_in)
{
    /// The same aliases as `QueryAnalyzer::resolveQuery` collects for the scope of the subquery, with its own settings.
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

    collectTableExpressionAliases(subquery.getJoinTreeNode(), *table_expression_names);

    alias_scopes.push_back({.aliases = own_aliases.get(), .exists_is_rewritten_to_in = rewritesExistsToIn(context)});
    if (settings[Setting::enable_global_with_statement])
        alias_scopes.insert(alias_scopes.end(), parent.alias_scopes.begin(), parent.alias_scopes.end());
}

TableFunctionsWithClusterAlternativesVisitor::TableFunctionsWithClusterAlternativesVisitor(
    const TableFunctionsWithClusterAlternativesVisitor & parent, size_t first_scope)
    : alias_scopes(parent.alias_scopes.begin() + first_scope, parent.alias_scopes.end())
    , global_with_aliases(parent.global_with_aliases)
    , context(parent.context)
    , visited_aliased_expressions(parent.visited_aliased_expressions)
    , table_expression_names(parent.table_expression_names)
    , analyze_in(parent.analyze_in)
{
}

TableFunctionsWithClusterAlternativesVisitor::TableFunctionsWithClusterAlternativesVisitor(
    const TableFunctionsWithClusterAlternativesVisitor & parent, const LambdaNode & lambda)
    : global_with_aliases(parent.global_with_aliases)
    , own_aliases(std::make_shared<ScopeAliases>())
    , own_lambda_arguments(std::make_shared<NameSet>(lambda.getArguments().getNames().begin(), lambda.getArguments().getNames().end()))
    , context(parent.context)
    , visited_aliased_expressions(parent.visited_aliased_expressions)
    , table_expression_names(parent.table_expression_names)
    , analyze_in(parent.analyze_in)
{
    /// The same as `QueryAnalyzer::resolveLambda`. The arguments are bound to the arguments of the call, which are resolved
    /// first, as expressions and never as tables, so an argument on the right side of `IN` is never a set built from a subquery.
    QueryTreeNodePtr expression = lambda.getExpression();
    QueryExpressionsAliasVisitor alias_visitor(*own_aliases, context);
    alias_visitor.visit(expression);

    alias_scopes.push_back({
        .aliases = own_aliases.get(),
        .lambda_arguments = own_lambda_arguments.get(),
        .exists_is_rewritten_to_in = parent.existsIsRewrittenToIn()});
    alias_scopes.insert(alias_scopes.end(), parent.alias_scopes.begin(), parent.alias_scopes.end());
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
            if (analyze_in)
                visitAliasedExpression(node->as<IdentifierNode &>().getIdentifier().front(), AliasLookup::Expression);
            break;
        case QueryTreeNodeType::FUNCTION:
        {
            if (!analyze_in)
                break;
            const auto & function_node = node->as<FunctionNode &>();
            const auto & function_name = function_node.getFunctionName();
            const auto & arguments = function_node.getArguments().getNodes();
            /// The same as `QueryAnalyzer::resolveFunction`: a lambda bound to an alias has priority over a function with the
            /// same name, `IN` and `exists` included.
            const bool is_lambda = visitAliasedExpression(function_name, AliasLookup::Function);
            if (!is_lambda && isNameOfInFunction(function_name))
            {
                if (arguments.size() == 2)
                    visitSetOfIn(arguments[1]);
            }
            else if (!is_lambda && function_name == "exists" && arguments.size() == 1
                && (arguments[0]->getNodeType() == QueryTreeNodeType::QUERY || arguments[0]->getNodeType() == QueryTreeNodeType::UNION))
            {
                if (existsIsRewrittenToIn())
                    has_in_with_subquery = true;
            }
            else
            {
                if (!is_lambda)
                {
                    /// The body of a SQL user-defined function is expanded only while resolving, so it may hide an `IN`.
                    visitSQLUserDefinedFunction(function_name);
                }

                if (isFunctionComposition(function_node))
                {
                    for (const auto & argument : arguments)
                    {
                        visitSQLUserDefinedFunction(getSQLUserDefinedFunctionReference(argument));
                    }
                }
                else if (arguments.size() >= 2)
                {
                    auto reference = getSQLUserDefinedFunctionReference(arguments[0]);
                    if (!reference.empty() && isHigherOrderFunction(function_name))
                    {
                        visitSQLUserDefinedFunction(reference);
                    }
                }
            }
            break;
        }
        default:
            break;
    }
}

bool TableFunctionsWithClusterAlternativesVisitor::needChildVisit(const QueryTreeNodePtr & parent, const QueryTreeNodePtr & child)
{
    if (!analyze_in)
        return true;

    if (const auto * union_node = child->as<UnionNode>(); union_node && union_node->isCTE())
        table_expression_names->insert(union_node->getCTEName());

    /// A subquery is a scope of its own.
    if (const auto * subquery = child->as<QueryNode>())
    {
        if (subquery->isCTE())
            table_expression_names->insert(subquery->getCTEName());
        TableFunctionsWithClusterAlternativesVisitor subquery_visitor(*this, *subquery);
        subquery_visitor.visit(child);
        merge(subquery_visitor, /*with_in=*/ true);
        return false;
    }

    /// So is a lambda.
    if (const auto * lambda = child->as<LambdaNode>())
    {
        TableFunctionsWithClusterAlternativesVisitor lambda_visitor(*this, *lambda);
        lambda_visitor.visit(child);
        merge(lambda_visitor, /*with_in=*/ true);
        return false;
    }

    /// An expression of the `WITH` section is used only through its alias, so an `IN` in it counts only where the alias
    /// is used (see `visitAliasedExpression`), but its tables and subqueries count anyway.
    if (const auto * query = parent->as<QueryNode>(); query && child == query->getWithNode())
    {
        for (const auto & with_node : query->getWith().getNodes())
        {
            if (const auto * cte_query = with_node->as<QueryNode>(); cte_query && cte_query->isCTE())
                table_expression_names->insert(cte_query->getCTEName());
            else if (const auto * cte_union = with_node->as<UnionNode>(); cte_union && cte_union->isCTE())
                table_expression_names->insert(cte_union->getCTEName());
        }

        TableFunctionsWithClusterAlternativesVisitor with_visitor(*this, /*first_scope=*/ 0);
        with_visitor.analyze_in = false;
        with_visitor.visit(child);
        merge(with_visitor, /*with_in=*/ false);
        return false;
    }

    return true;
}

bool TableFunctionsWithClusterAlternativesVisitor::visitAliasedExpression(const String & name, AliasLookup lookup)
{
    for (size_t i = 0; i < alias_scopes.size(); ++i)
    {
        const auto & alias_scope = alias_scopes[i];
        if (lookup == AliasLookup::Expression && alias_scope.lambda_arguments && alias_scope.lambda_arguments->contains(name))
            return true;

        const QueryTreeNodePtr * aliased_node = nullptr;
        if (lookup == AliasLookup::Expression)
        {
            auto it = alias_scope.aliases->alias_name_to_expression_node.find(name);
            if (it != alias_scope.aliases->alias_name_to_expression_node.end())
                aliased_node = &it->second;
        }
        if (!aliased_node)
        {
            auto it = alias_scope.aliases->alias_name_to_lambda_node.find(name);
            if (it == alias_scope.aliases->alias_name_to_lambda_node.end())
                continue;
            aliased_node = &it->second;
        }

        if (!visited_aliased_expressions->insert(aliased_node->get()).second)
            return true;

        /// The aliased expression is resolved in the scope of the alias.
        TableFunctionsWithClusterAlternativesVisitor alias_visitor(*this, i);
        if (const auto * aliased_query = (*aliased_node)->as<QueryNode>())
        {
            TableFunctionsWithClusterAlternativesVisitor subquery_visitor(alias_visitor, *aliased_query);
            subquery_visitor.visit(*aliased_node);
            merge(subquery_visitor, /*with_in=*/ true, /*with_counts=*/ false);
        }
        else if (const auto * aliased_lambda = (*aliased_node)->as<LambdaNode>())
        {
            TableFunctionsWithClusterAlternativesVisitor lambda_visitor(alias_visitor, *aliased_lambda);
            lambda_visitor.visit(*aliased_node);
            merge(lambda_visitor, /*with_in=*/ true, /*with_counts=*/ false);
        }
        else
        {
            alias_visitor.visit(*aliased_node);
            merge(alias_visitor, /*with_in=*/ true, /*with_counts=*/ false);
        }
        return true;
    }
    return false;
}

/// The analyzer turns the name of a function passed to a higher-order function (`arrayExists(f, arr)`) or composed with
/// `|` into a call to it, unless the name is bound to an expression or a lambda (an alias that `visitAliasedExpression`
/// follows), so the body of a SQL user-defined function of this name is expanded. Returns the name of this function, or
/// an empty string.
String TableFunctionsWithClusterAlternativesVisitor::getSQLUserDefinedFunctionReference(const QueryTreeNodePtr & argument) const
{
    const auto * identifier_node = argument->as<IdentifierNode>();
    if (!identifier_node || !identifier_node->getIdentifier().isShort())
        return {};

    const auto & name = identifier_node->getIdentifier().getFullName();
    if (isBound(name) || !UserDefinedSQLFunctionFactory::instance().has(name))
        return {};
    return name;
}

bool TableFunctionsWithClusterAlternativesVisitor::isBound(const String & name) const
{
    for (const auto & alias_scope : alias_scopes)
    {
        if ((alias_scope.lambda_arguments && alias_scope.lambda_arguments->contains(name))
            || alias_scope.aliases->alias_name_to_expression_node.contains(name)
            || alias_scope.aliases->alias_name_to_lambda_node.contains(name))
            return true;
    }
    return false;
}

bool TableFunctionsWithClusterAlternativesVisitor::isHigherOrderFunction(const String & function_name) const
{
    auto resolver = FunctionFactory::instance().tryGet(function_name, context);
    return resolver && resolver->isHigherOrderFunction();
}

bool TableFunctionsWithClusterAlternativesVisitor::mayHaveInWithSubquery() const
{
    if (has_in_with_subquery)
        return true;
    for (const auto & [identifier, identifier_context] : possible_tables_of_in)
        if (mayBeTable(identifier, identifier_context))
            return true;
    return false;
}

/// Account for the right side of `IN`, if it may be a set built from a subquery. The tree is not resolved yet, so `x IN t`
/// and `x IN cte` are only identifiers here, as are `x IN s` with an alias `s` of a set of constants and `x IN arr` with a
/// column `arr`.
void TableFunctionsWithClusterAlternativesVisitor::visitSetOfIn(const QueryTreeNodePtr & set_node)
{
    switch (set_node->getNodeType())
    {
        case QueryTreeNodeType::QUERY:
        case QueryTreeNodeType::UNION:
        case QueryTreeNodeType::TABLE_FUNCTION:
            has_in_with_subquery = true;
            break;
        case QueryTreeNodeType::IDENTIFIER:
            if (auto table = getPossibleTable(set_node->as<const IdentifierNode &>().getIdentifier()))
                possible_tables_of_in.emplace_back(std::move(*table), context);
            break;
        default:
            break;
    }
}

/// The identifier on the right side of `IN` that may name a table or a CTE: `identifier`, or the identifier that an alias
/// of it (`WITH t AS s`) is bound to. None if it is bound to a value. An alias of an expression (`[1, 3]`, `tuple(1, 3)`,
/// a function) is a value: the set is built from its value, which is computed before the query
/// is sent to the replicas. So is an alias of a subquery (`WITH (SELECT [1, 3]) AS s`), which is a scalar subquery, as is
/// a SQL user-defined function that returns a subquery, and a lambda argument.
std::optional<Identifier> TableFunctionsWithClusterAlternativesVisitor::getPossibleTable(Identifier identifier) const
{
    /// An alias found in a scope is resolved there, so the aliased identifier is looked up from that scope outwards.
    size_t first_scope = 0;
    std::set<std::pair<size_t, String>> visited;
    while (identifier.isShort())
    {
        String name = identifier.getFullName();
        /// A cycle of aliases, which the analyzer rejects.
        if (!visited.emplace(first_scope, name).second)
            return {};

        const QueryTreeNodePtr * aliased_node = nullptr;
        for (size_t i = first_scope; i < alias_scopes.size() && !aliased_node; ++i)
        {
            /// A lambda argument is bound to a value.
            if (alias_scopes[i].lambda_arguments && alias_scopes[i].lambda_arguments->contains(name))
                return {};

            const auto & alias_map = alias_scopes[i].aliases->alias_name_to_expression_node;
            auto it = alias_map.find(name);
            if (it != alias_map.end())
            {
                aliased_node = &it->second;
                first_scope = i;
            }
        }
        if (!aliased_node)
            return identifier;

        const auto * aliased_identifier = (*aliased_node)->as<IdentifierNode>();
        if (!aliased_identifier)
            return {};
        identifier = aliased_identifier->getIdentifier();
    }
    return identifier;
}

/// Whether `identifier` names a CTE, a table expression or a table, the same as `IdentifierResolver::tryResolveTableIdentifier`,
/// other than a `Set` table. Only then the analyzer may resolve an identifier on the right side of `IN` as a set built from
/// a subquery, or else as a column (`x IN arr`), whose values are checked row by row. The check is deferred to here, so
/// that the database catalog is not searched for every query.
bool TableFunctionsWithClusterAlternativesVisitor::mayBeTable(const Identifier & identifier, const ContextPtr & identifier_context) const
{
    /// A CTE or an alias of a table expression of any scope of the query, as the scope of `identifier` is not known here.
    if (table_expression_names->contains(identifier.getFullName()))
        return true;
    /// The source of a view is not in the database catalog.
    if (identifier_context->getViewSource())
        return true;
    if (identifier.isCompound() && identifier_context->getSettingsRef()[Setting::enable_table_namespaces])
        return true;
    if (identifier.getPartsSize() > 2)
        return false;

    StorageID storage_id = identifier.isCompound() ? StorageID(identifier[0], identifier[1]) : StorageID("", identifier[0]);
    storage_id = identifier_context->tryResolveStorageID(storage_id);
    if (storage_id.empty())
        return false;
    /// The analyzer resolves the identifier to a table that the user cannot see only to throw (see
    /// `IdentifierResolver::tryResolveTableIdentifier`), so such a table counts as missing: neither its existence nor its
    /// engine may change the plan. So the check is by name, before the catalog is searched, as even the search may throw
    /// (`DatabaseURL` checks the access). `SHOW_TABLES` is enough, as it shows the engine too. The raw rights are probed,
    /// so that `used_privileges` of the query log stay clean.
    auto access_rights = identifier_context->getAccess()->getAccessRightsWithImplicit();
    auto is_visible = [&](const String & database, const String & table)
    {
        return database == DatabaseCatalog::TEMPORARY_DATABASE || access_rights->isGranted(AccessType::SHOW_TABLES, database, table);
    };
    if (!is_visible(storage_id.database_name, storage_id.table_name))
        return false;
    auto storage = DatabaseCatalog::instance().tryGetTable(storage_id, identifier_context);
    if (!storage)
        return false;

    /// An `Alias` counts as an ordinary table unless the user can see every table it resolves through.
    if (auto alias = castStorage<StorageAlias>(storage, DeferredTable::Load))
        for (const auto & [database, table] : alias->getTargetChain())
            if (!is_visible(database, table))
                return true;

    /// `IN` a `Set` table, or an `Alias` of one, uses its set, which is not built from a subquery (see `CollectSets`). Its
    /// access is checked while resolving.
    return !getSetStorageFromTable(storage);
}

/// Account for `IN` and `EXISTS` with a subquery in the body of the SQL user-defined function `function_name`, which
/// appear once it is expanded.
void TableFunctionsWithClusterAlternativesVisitor::visitSQLUserDefinedFunction(
    const String & function_name, const NameSet & enclosing_parameter_names)
{
    if (function_name.empty())
        return;
    /// The body is visited once in the scopes of this visitor with the same parameters of the enclosing functions, as it
    /// brings in the same `IN` wherever it is called so. This also stops a recursive call, which is rejected when the body
    /// is expanded.
    std::vector<String> sorted_enclosing_parameter_names(enclosing_parameter_names.begin(), enclosing_parameter_names.end());
    ::sort(sorted_enclosing_parameter_names.begin(), sorted_enclosing_parameter_names.end());
    String key = function_name;
    for (const auto & name : sorted_enclosing_parameter_names)
    {
        key += '\0';
        key += name;
    }
    if (!visited_sql_user_defined_functions.insert(std::move(key)).second)
        return;
    auto lambda_arguments = tryGetSQLUserDefinedFunctionLambdaArguments(function_name);
    if (!lambda_arguments)
        return;

    /// The arguments of the call are resolved before they are bound to the parameters, so a subquery argument is a
    /// scalar subquery, and a parameter on the right side of `IN` is never a set built from a subquery. The body is
    /// expanded inside the lambda of an enclosing function, so it sees the parameters of that one as well.
    NameSet parameter_names = enclosing_parameter_names;
    parameter_names.merge(getParameterNames(lambda_arguments));
    visitSQLUserDefinedFunctionBody(lambda_arguments->children.at(1), parameter_names);
}

/// A scalar subquery in the body is executed before the query is sent to the replicas, so only a subquery on the right
/// side of `IN` or in `EXISTS` counts. So does `IN` a table, a CTE or a table function. The body is resolved in a scope
/// inside the scope of the call, so an identifier other than a parameter may be an alias of the query, and so may be a
/// function name.
void TableFunctionsWithClusterAlternativesVisitor::visitSQLUserDefinedFunctionBody(
    const ASTPtr & ast, const NameSet & parameter_names)
{
    if (const auto * identifier = ast->as<ASTIdentifier>())
    {
        if (!identifier->name_parts.empty() && !parameter_names.contains(identifier->name_parts.front()))
            visitAliasedExpression(identifier->name_parts.front(), AliasLookup::Expression);
        return;
    }

    if (const auto * function = ast->as<ASTFunction>())
    {
        const auto * arguments = function->arguments.get();
        if (function->name == "lambda" && arguments && arguments->children.size() == 2)
        {
            /// A nested lambda, whose parameters are bound to values as well.
            NameSet lambda_parameter_names = parameter_names;
            lambda_parameter_names.merge(getParameterNames(function->arguments));
            visitSQLUserDefinedFunctionBody(arguments->children[1], lambda_parameter_names);
            return;
        }

        /// A lambda bound to an alias has priority over a function with the same name, as above.
        const bool is_lambda = visitAliasedExpression(function->name, AliasLookup::Function);
        if (!is_lambda && isNameOfInFunction(function->name) && arguments && arguments->children.size() == 2)
        {
            visitSetOfIn(arguments->children[1], parameter_names);
        }
        else if (!is_lambda && function->name == "exists" && arguments && arguments->children.size() == 1
            && arguments->children[0]->as<ASTSubquery>())
        {
            has_in_with_subquery |= existsIsRewrittenToIn();
        }
        else
        {
            if (!is_lambda)
                visitSQLUserDefinedFunction(function->name, parameter_names);

            if (arguments && function->name == function_composition_name && function->isOperator())
            {
                for (const auto & argument : arguments->children)
                    visitSQLUserDefinedFunction(getSQLUserDefinedFunctionReference(argument, parameter_names), parameter_names);
            }
            else if (arguments && arguments->children.size() >= 2)
            {
                auto reference = getSQLUserDefinedFunctionReference(arguments->children[0], parameter_names);
                if (!reference.empty() && isHigherOrderFunction(function->name))
                    visitSQLUserDefinedFunction(reference, parameter_names);
            }
        }
    }

    for (const auto & child : ast->children)
        visitSQLUserDefinedFunctionBody(child, parameter_names);
}

/// The same as above, in the body of a SQL user-defined function.
String TableFunctionsWithClusterAlternativesVisitor::getSQLUserDefinedFunctionReference(
    const ASTPtr & argument, const NameSet & parameter_names) const
{
    const auto * identifier = argument->as<ASTIdentifier>();
    if (!identifier || !identifier->isShort())
        return {};

    const auto & name = identifier->name();
    if (parameter_names.contains(name) || isBound(name) || !UserDefinedSQLFunctionFactory::instance().has(name))
        return {};
    return name;
}

/// The same as above, for the right side of `IN` in the body of a SQL user-defined function.
void TableFunctionsWithClusterAlternativesVisitor::visitSetOfIn(const ASTPtr & ast, const NameSet & parameter_names)
{
    if (ast->as<ASTSubquery>() || ast->as<ASTTableIdentifier>())
    {
        has_in_with_subquery = true;
    }
    else if (const auto * identifier = ast->as<ASTIdentifier>())
    {
        if (identifier->compound() || !parameter_names.contains(identifier->name()))
            if (auto table = getPossibleTable(Identifier(identifier->name_parts)))
                possible_tables_of_in.emplace_back(std::move(*table), context);
    }
    else if (const auto * function = ast->as<ASTFunction>())
    {
        has_in_with_subquery |= TableFunctionFactory::instance().isTableFunctionName(function->name);
    }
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
    {
        has_in_with_subquery |= other.has_in_with_subquery;
        possible_tables_of_in.insert(possible_tables_of_in.end(), other.possible_tables_of_in.begin(), other.possible_tables_of_in.end());
    }
}

}
