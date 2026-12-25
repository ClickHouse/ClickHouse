#include <Planner/PlannerProjectionAnalysis.h>

#include <AggregateFunctions/AggregateFunctionFactory.h>
#include <Analyzer/AggregationUtils.h>
#include <Analyzer/ColumnNode.h>
#include <Analyzer/ConstantNode.h>
#include <Analyzer/FunctionNode.h>
#include <Analyzer/LambdaNode.h>
#include <Analyzer/QueryNode.h>
#include <Analyzer/QueryTreeBuilder.h>
#include <Analyzer/QueryTreePassManager.h>
#include <Analyzer/Resolve/QueryAnalyzer.h>
#include <Analyzer/TableNode.h>
#include <Analyzer/Utils.h>
#include <Common/checkStackSize.h>
#include <Core/Settings.h>
#include <Interpreters/Context.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTSelectQuery.h>
#include <Parsers/ASTSetQuery.h>
#include <Parsers/ASTSubquery.h>
#include <Storages/IStorage.h>

#include <algorithm>
#include <ranges>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace Setting
{
    extern const SettingsBool enable_positional_arguments_for_projections;
    extern const SettingsBool prefer_column_name_to_alias;
}

namespace
{

ASTPtr makeStoredNameAST(const QueryTreeNodePtr & node, const ContextPtr & context);

ASTPtr makeStoredNameASTs(const QueryTreeNodes & nodes, const ContextPtr & context)
{
    auto list = make_intrusive<ASTExpressionList>();
    list->children = nodes | std::views::transform([&](const auto & node) { return makeStoredNameAST(node, context); }) | std::ranges::to<ASTs>();
    return list;
}

/// the expression as the old analyzer kept it: its column name is the stored name
ASTPtr makeStoredNameAST(const QueryTreeNodePtr & node, const ContextPtr & context)
{
    checkStackSize();

    if (const auto * column_node = node->as<ColumnNode>())
        return make_intrusive<ASTIdentifier>(column_node->getColumnName());

    if (const auto * constant_node = node->as<ConstantNode>())
    {
        /// folded from a written expression: named as that expression
        if (constant_node->hasSourceExpression() && constant_node->getSourceExpression()->hasOriginalAST())
            return makeStoredNameAST(constant_node->getSourceExpression(), context);

        /// made by the analyzer: named by its value
        if (constant_node->hasSourceExpression() || !node->hasOriginalAST())
            return make_intrusive<ASTLiteral>(constant_node->getValue());
    }

    if (const auto * function_node = node->as<FunctionNode>())
    {
        /// keep the written aggregate name (`median`, not `quantile`), unless the analyzer changed the arguments (`count(*)`)
        const auto * written_function
            = function_node->isAggregationCall() && node->hasOriginalAST() ? node->getOriginalAST()->as<ASTFunction>() : nullptr;
        bool has_written_name = written_function
            && (written_function->arguments ? written_function->arguments->children.size() : 0) == function_node->getArguments().getNodes().size();

        auto function = make_intrusive<ASTFunction>();
        function->setNullsAction(has_written_name ? written_function->getNullsAction() : function_node->getNullsAction());
        function->name = has_written_name
            ? getAggregateFunctionCanonicalNameIfAny(QueryAnalyzer::rewriteAggregateFunctionNameIfNeeded(
                written_function->name, function->getNullsAction(), function_node->getArgumentTypes(), function_node->getAggregateFunction()->getParameters(), context))
            : function_node->getFunctionName();

        if (!function_node->getParameters().getNodes().empty())
        {
            function->parameters = makeStoredNameASTs(function_node->getParameters().getNodes(), context);
            function->children.push_back(function->parameters);
        }

        function->arguments = makeStoredNameASTs(function_node->getArguments().getNodes(), context);
        function->children.push_back(function->arguments);
        return function;
    }

    if (const auto * lambda_node = node->as<LambdaNode>())
    {
        auto arguments = lambda_node->getArguments().getNames()
            | std::views::transform([](const auto & name) -> ASTPtr { return make_intrusive<ASTIdentifier>(name); })
            | std::ranges::to<ASTs>();

        return makeASTFunction("lambda", makeASTFunction("tuple", std::move(arguments)), makeStoredNameAST(lambda_node->getExpression(), context));
    }

    /// a table on the right of `IN`
    if (const auto * table_node = node->as<TableNode>())
        return table_node->toASTIdentifier();

    /// literals and subqueries are named as written
    if (node->hasOriginalAST())
        return node->getOriginalAST();

    if (!isQueryOrUnionNode(node))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Expression {} of a projection has no original AST", node->formatASTForErrorMessage());

    /// the subquery the analyzer makes for `exists`
    auto hash = node->getTreeHash();
    return make_intrusive<ASTIdentifier>(fmt::format("__subquery_{}_{}", hash.low64, hash.high64));
}

/// `ALIAS` columns and constants folded over a column become expressions again, as in the old analyzer
bool restoreExpressionsOverColumns(QueryTreeNodePtr & node, const QueryTreeNodePtr & table_node)
{
    checkStackSize();

    while (const auto * column_node = node->as<ColumnNode>())
    {
        if (!column_node->hasExpression())
            break;

        auto expression = column_node->getExpression();
        node = std::move(expression);
    }

    if (const auto * constant_node = node->as<ConstantNode>();
        constant_node && constant_node->hasSourceExpression() && !isQueryOrUnionNode(constant_node->getSourceExpression()))
    {
        auto source_expression = constant_node->getSourceExpression();
        if (!restoreExpressionsOverColumns(source_expression, table_node))
            return false;

        node = std::move(source_expression);
        return true;
    }

    const auto * column_node = node->as<ColumnNode>();
    bool reads_column = column_node && column_node->getColumnSourceOrNull() == table_node;
    for (auto & child : node->getChildren())
        if (child && !isQueryOrUnionNode(child))
            reads_column |= restoreExpressionsOverColumns(child, table_node);

    return reads_column;
}

void collectAliasColumns(const QueryTreeNodePtr & node, const QueryTreeNodePtr & table_node, NameSet & alias_columns)
{
    checkStackSize();

    if (const auto * column_node = node->as<ColumnNode>();
        column_node && column_node->hasExpression() && column_node->getColumnSourceOrNull() == table_node)
        alias_columns.insert(column_node->getColumnName());

    if (const auto * constant_node = node->as<ConstantNode>(); constant_node && constant_node->hasSourceExpression())
        collectAliasColumns(constant_node->getSourceExpression(), table_node, alias_columns);

    for (const auto & child : node->getChildren())
        if (child)
            collectAliasColumns(child, table_node, alias_columns);
}

/// the constant that a key is for the analyzer; an `ALIAS` column is the expression that it has
QueryTreeNodePtr getConstantOfKey(QueryTreeNodePtr key)
{
    while (const auto * column_node = key->as<ColumnNode>())
    {
        if (!column_node->hasExpression())
            return nullptr;

        key = column_node->getExpression();
    }

    return key->as<ConstantNode>() ? key : nullptr;
}

/// constant keys are dropped; one key stays if there are no aggregate functions
void removeConstantGroupByKeys(QueryNode & query_node, bool has_aggregate_functions)
{
    if (!query_node.hasGroupBy() || query_node.isGroupByWithGroupingSets())
        return;

    auto & keys = query_node.getGroupBy().getNodes();
    for (size_t i = 0; i < keys.size();)
    {
        auto constant = getConstantOfKey(keys[i]);
        if (!constant || (!has_aggregate_functions && keys.size() == 1))
        {
            ++i;
            continue;
        }

        /// the query still writes the key, so the columns that it reads stay columns of the query
        const auto & constant_node = constant->as<ConstantNode &>();
        if (constant_node.hasSourceExpression() && !isQueryOrUnionNode(constant_node.getSourceExpression()))
            query_node.getProjection().getNodes().push_back(keys[i]);

        /// the last key takes its place: existing parts are sorted in this order
        if (i + 1 < keys.size())
            keys[i] = std::move(keys.back());
        keys.pop_back();
    }
}

bool hasSubquery(const ASTPtr & ast)
{
    return ast->as<ASTSubquery>() || std::ranges::any_of(ast->children, [](const auto & child) { return child && hasSubquery(child); });
}

using ScalarSubqueryValues = std::unordered_map<const IAST *, ASTPtr>;

void collectScalarSubqueryValues(const QueryTreeNodePtr & node, ScalarSubqueryValues & values)
{
    checkStackSize();

    if (const auto * constant_node = node->as<ConstantNode>(); constant_node && constant_node->hasSourceExpression())
    {
        const auto & source_expression = constant_node->getSourceExpression();
        if (isQueryOrUnionNode(source_expression))
        {
            if (!source_expression->hasOriginalAST())
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Scalar subquery {} of a projection has no original AST", source_expression->formatASTForErrorMessage());

            values.emplace(
                source_expression->getOriginalAST().get(),
                makeASTFunction(
                    "_CAST",
                    make_intrusive<ASTLiteral>(constant_node->getValue()),
                    make_intrusive<ASTLiteral>(constant_node->getResultType()->getName())));
            return;
        }

        collectScalarSubqueryValues(source_expression, values);
    }

    for (const auto & child : node->getChildren())
        if (child)
            collectScalarSubqueryValues(child, values);
}

size_t replaceScalarSubqueries(const ASTPtr & ast, const ScalarSubqueryValues & values)
{
    size_t replaced = 0;
    for (auto & child : ast->children)
    {
        if (!child)
            continue;

        if (auto it = values.find(child.get()); it != values.end())
        {
            it->second->setAlias(child->tryGetAlias());
            child = it->second;
            ++replaced;
        }
        else
            replaced += replaceScalarSubqueries(child, values);
    }

    return replaced;
}

/// the settings that change what a projection query means: the stored query has their values that are not the default
constexpr std::array kept_settings{"count_distinct_implementation", "rewrite_count_distinct_if_with_count_distinct_implementation"};

/// the settings that change the result type of a function: a projection has the types of the server settings, as on a table reload
constexpr std::array server_settings{
    "to_start_of_interval_preserves_argument_type", "function_date_trunc_return_type_behavior",
    "enable_extended_results_for_datetime_functions", "array_count_legacy_uint32_result",
    "geo_distance_returns_float64_on_float64_arguments", "function_json_value_return_type_allow_nullable",
    "allow_lossy_numeric_supertype", "use_variant_as_common_type", "optimize_if_transform_const_strings_to_lowcardinality",
    "optimize_if_transform_strings_to_enum", "enable_named_columns_in_function_tuple", "least_greatest_legacy_null_behavior",
    /// the parts store the states of the type that the server settings give, as a table reload resolves it
    "cast_keep_nullable"};

/// session settings must not change what a projection means
ContextMutablePtr createProjectionAnalysisContext(const ASTPtr & query_ast, const ContextPtr & context)
{
    auto query_context = Context::createCopy(context);
    query_context->setSetting("enable_positional_arguments", false);
    query_context->setSetting("rewrite_in_to_join", false);
    query_context->setSetting("optimize_redundant_distinct_in_aggregate_functions", false);
    /// The parts store the states of the aggregate functions as they are written in the stored query, so the meaning of
    /// a function must not depend on the settings of an insert, a merge or a query: a state passed to a function of the
    /// same name is an ordinary value, as when the projection was created. States are merged with -Merge or `merge`.
    query_context->setSetting("implicit_merge_of_aggregate_function_states", false);
    /// A projection is stored SQL: read table names in it as written.
    query_context->setAllowCompoundTableIdentifierQualification(false);
    query_context->resetSettingsToDefaultValue(kept_settings | std::ranges::to<Strings>());
    /// `*` in a projection never has `MATERIALIZED` and `ALIAS` columns
    query_context->setSetting("asterisk_include_materialized_columns", false);
    query_context->setSetting("asterisk_include_alias_columns", false);
    /// keep `exists` as `IN`, not as a scalar constant
    query_context->setSetting("execute_exists_as_scalar_subquery", false);
    /// keep scalar values in the tree, not references to query scalars
    query_context->setSetting("enable_scalar_subquery_optimization", false);
    /// parallel replicas would turn a `GLOBAL IN` set into a temporary table
    query_context->setSetting("enable_parallel_replicas", Field(0));
    /// resolve aliases and result types with the server settings, as a table reload does
    const auto & settings_of_server = context->getGlobalContext()->getSettingsRef();
    query_context->setSetting("prefer_column_name_to_alias", settings_of_server[Setting::prefer_column_name_to_alias].value);
    for (const auto * setting : server_settings)
        query_context->setSetting(setting, settings_of_server.get(setting));
    /// positional arguments are resolved only in an initial query
    query_context->setQueryKindInitial();

    /// settings stored with the query win over the session
    if (const auto & settings = query_ast->as<ASTSelectQuery &>().settings())
        for (const auto & change : settings->as<ASTSetQuery &>().changes)
            query_context->setSetting(change.name, change.value);

    return query_context;
}

/// the query as the analyzer resolves it, before the changes that give the stored columns
QueryTreeNodePtr resolveProjectionQuery(const ASTPtr & query_ast, const StoragePtr & source, const ContextPtr & context, bool only_analyze)
{
    auto query_context = createProjectionAnalysisContext(query_ast, context);
    auto query_tree = buildQueryTree(query_ast, query_context);
    auto & query_node = query_tree->as<QueryNode &>();

    /// the stored query has no `FROM`: put the source in place of `system.one`
    query_node.getJoinTreeNode() = std::make_shared<TableNode>(source, query_context);

    /// the analyzer splits a `tuple` key into its elements, but the part stores it as one column: wrap it once more
    if (query_node.hasGroupBy() && !query_node.isGroupByWithGroupingSets())
    {
        for (auto & group_by_key_node : query_node.getGroupBy().getNodes())
        {
            const auto * function_node = group_by_key_node->as<FunctionNode>();
            if (!function_node || function_node->getFunctionName() != "tuple")
                continue;

            auto wrapped_key_node = std::make_shared<FunctionNode>("tuple");
            wrapped_key_node->getArguments().getNodes().push_back(group_by_key_node);
            group_by_key_node = std::move(wrapped_key_node);
        }
    }

    QueryTreePassManager query_tree_pass_manager(query_context);
    addQueryTreePasses(query_tree_pass_manager, only_analyze);
    /// resolve only: an optimization pass can change a stored expression (`GROUP BY -c0` into `GROUP BY c0`)
    query_tree_pass_manager.runOnlyResolve(query_tree);

    return query_tree;
}

}

void storeSettingsOfProjectionQuery(const ASTPtr & query_ast, const ContextPtr & context)
{
    const auto & settings = context->getSettingsRef();
    auto & stored_settings = query_ast->as<ASTSelectQuery &>().settings()->as<ASTSetQuery &>().changes;
    if (settings[Setting::enable_positional_arguments_for_projections])
        stored_settings.setSetting("enable_positional_arguments", true);
    for (const auto * setting : kept_settings)
        if (settings.isChanged(setting))
            stored_settings.setSetting(setting, settings.get(setting));
}

QueryTreeNodePtr buildProjectionQueryTree(const ASTPtr & query_ast, const StoragePtr & source, const ContextPtr & context, bool only_analyze)
{
    auto query_tree = resolveProjectionQuery(query_ast, source, context, only_analyze);
    auto & query_node = query_tree->as<QueryNode &>();

    /// first, while the analyzer's constants are constants: the old analysis did not keep such a key
    removeConstantGroupByKeys(query_node, hasAggregateFunctionNodes(query_tree));

    auto table_node = query_node.getJoinTreeNode();
    for (auto & child : query_node.getChildren())
        if (child)
            restoreExpressionsOverColumns(child, table_node);

    return query_tree;
}

NameSet getAliasColumnsOfProjectionQuery(const ASTPtr & query_ast, const StoragePtr & source, const ContextPtr & context)
{
    auto query_tree = resolveProjectionQuery(query_ast, source, context, /*only_analyze=*/true);

    NameSet alias_columns;
    collectAliasColumns(query_tree, query_tree->as<QueryNode &>().getJoinTreeNode(), alias_columns);
    return alias_columns;
}

String getStoredName(const QueryTreeNodePtr & node, const ContextPtr & context)
{
    return makeStoredNameAST(node, context)->getColumnName();
}

void storeValuesOfScalarSubqueries(ASTPtr & query_ast, const StoragePtr & source, const ContextPtr & context)
{
    if (!hasSubquery(query_ast))
        return;

    /// only resolved: a later change can remove the expression that holds a subquery (`count((SELECT 1))`)
    auto query_tree = resolveProjectionQuery(query_ast, source, context, /*only_analyze=*/false);
    ScalarSubqueryValues values;
    collectScalarSubqueryValues(query_tree, values);

    /// the tree points into the analyzer's copy of the query, so that copy becomes the stored query
    query_ast = query_tree->getOriginalAST();
    if (replaceScalarSubqueries(query_ast, values) != values.size())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "A scalar subquery of a projection is not in the query {}", query_ast->formatForErrorMessage());
}

}
