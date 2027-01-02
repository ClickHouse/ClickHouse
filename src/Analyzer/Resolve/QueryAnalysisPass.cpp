#include <Analyzer/FunctionNode.h>
#include <Analyzer/InDepthQueryTreeVisitor.h>
#include <Analyzer/IQueryTreeNode.h>
#include <Analyzer/JoinNode.h>
#include <Analyzer/Passes/QueryAnalysisPass.h>
#include <Analyzer/Resolve/QueryAnalyzer.h>
#include <Analyzer/QueryNode.h>
#include <Analyzer/TableFunctionNode.h>
#include <Analyzer/TableNode.h>
#include <Analyzer/UnionNode.h>
#include <Analyzer/Utils.h>
#include <Analyzer/ValidationUtils.h>
#include <Analyzer/createUniqueAliasesIfNecessary.h>
#include <Core/Settings.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Interpreters/Context.h>
#include <Planner/Utils.h>
#include <Planner/findQueryForParallelReplicas.h>
#include <Storages/IStorage.h>

#include <ranges>

namespace DB
{

namespace Setting
{
    extern const SettingsMap additional_table_filters;
    extern const SettingsUInt64 max_expanded_ast_elements;
    extern const SettingsBool parallel_replicas_plan_based;
    extern const SettingsBool serialize_query_plan;
}

namespace
{

/// A query or a union can have its own `SETTINGS`.
ContextPtr getQueryContext(const QueryTreeNodePtr & node, const ContextPtr & context)
{
    if (const auto * query_node = node->as<QueryNode>())
        return query_node->getContext();
    if (const auto * union_node = node->as<UnionNode>())
        return union_node->getContext();
    return context;
}

/// Other servers see only the unique table aliases, so expressions that differ only in a filter selected by alias are one column for them.
bool canBeSentToOtherServers(const QueryTreeNodePtr & query_or_union_node)
{
    if (const auto * query_node = query_or_union_node->as<QueryNode>())
    {
        /// Only the servers of the leftmost table can get the query. Other remote tables return only columns, and so does an external database.
        const auto table_expression = extractLeftTableExpression(query_node->getJoinTreeNodeTyped());
        const auto * table_node = table_expression->as<TableNode>();
        const auto * table_function_node = table_expression->as<TableFunctionNode>();
        const auto storage = table_node ? table_node->getStorage() : table_function_node ? table_function_node->getStorage() : nullptr;

        if (storage && storage->isRemote() && !storage->isExternalDatabase())
            return true;
    }

    const auto context = getQueryContext(query_or_union_node, {});
    const auto & settings = context->getSettingsRef();

    /// Plan-based parallel replicas send the plan of this server. Without a serialized plan the filters turn parallel replicas off.
    return context->canUseParallelReplicasOnInitiator()
        && !settings[Setting::parallel_replicas_plan_based]
        && (settings[Setting::serialize_query_plan] || settings[Setting::additional_table_filters].value.empty())
        && canQueryPossiblyUseParallelReplicas(query_or_union_node, context);
}

/// This server runs such a subquery, and other servers get only its result, as a temporary table.
QueryTreeNodePtr getSubqueryRunOnThisServer(const QueryTreeNodePtr & node)
{
    if (const auto * function_node = node->as<FunctionNode>(); function_node && isNameOfGlobalInFunction(function_node->getFunctionName()))
        return function_node->getArguments().getNodes().at(1);

    if (const auto * join_node = node->as<JoinNode>(); join_node && join_node->getLocality() == JoinLocality::Global)
        return join_node->getRightTableExpressionNode();

    if (const auto * table_node = node->as<TableNode>())
        return table_node->getMaterializedCTESubquery();

    return nullptr;
}

class RecordFiltersSelectedByAliasVisitor : public InDepthQueryTreeVisitorWithContext<RecordFiltersSelectedByAliasVisitor>
{
public:
    using Base = InDepthQueryTreeVisitorWithContext<RecordFiltersSelectedByAliasVisitor>;
    using Base::Base;

    void enterImpl(QueryTreeNodePtr & node)
    {
        if (auto subquery = getSubqueryRunOnThisServer(node))
            subqueries_run_on_this_server.insert(subquery.get());

        const auto * query_node = node->as<QueryNode>();
        if (!query_node && !node->as<UnionNode>())
            return;

        if (subqueries_run_on_this_server.contains(node.get()))
            enclosing_queries.push_back(nullptr);

        /// Only the enclosing queries compare this query or use its hash in names.
        if (query_node)
        {
            for (const auto & table_expression : extractTableExpressions(query_node->getJoinTreeNodeTyped()))
            {
                if (auto * table_node = table_expression->as<TableNode>())
                    recordFilter(*table_node);
                else if (auto * table_function_node = table_expression->as<TableFunctionNode>())
                    recordFilter(*table_function_node);
            }
        }

        enclosing_queries.push_back(node);
    }

    void leaveImpl(QueryTreeNodePtr & node)
    {
        if (!node->as<QueryNode>() && !node->as<UnionNode>())
            return;

        enclosing_queries.pop_back();
        if (subqueries_run_on_this_server.contains(node.get()))
            enclosing_queries.pop_back();
    }

private:
    template <typename TableExpression>
    void recordFilter(TableExpression & table_expression) const
    {
        const auto & storage = table_expression.getStorage();
        if (!storage)
            return;

        auto filter = getAdditionalTableFilter(*storage, table_expression.getOriginalAlias(), getContext());
        if (!filter || filter == getAdditionalTableFilter(*storage, storage->getStorageID().getFullNameNotQuoted(), getContext()))
            return;

        for (const auto & enclosing_query : enclosing_queries | std::views::reverse)
        {
            if (!enclosing_query)
                break;
            if (canBeSentToOtherServers(enclosing_query))
                return;
        }

        auto & modifiers = table_expression.getTableExpressionModifiers();
        if (!modifiers)
            modifiers.emplace();
        modifiers->setFilterSelectedByAlias(std::move(*filter));
    }

    /// A null separates a subquery that runs on this server from the queries around it.
    QueryTreeNodes enclosing_queries;
    UnorderedSetWithMemoryTracking<const IQueryTreeNode *> subqueries_run_on_this_server;
};

}

QueryAnalysisPass::QueryAnalysisPass(
    TableExpressionNodePtr table_expression_,
    bool only_analyze_,
    StoragePtr replaced_storage_,
    bool view_source_in_subqueries_,
    bool allow_compound_table_identifier_qualification_,
    bool record_filters_selected_by_alias_)
    : table_expression(std::move(table_expression_))
    , only_analyze(only_analyze_)
    , replaced_storage(std::move(replaced_storage_))
    , view_source_in_subqueries(view_source_in_subqueries_)
    , allow_compound_table_identifier_qualification(allow_compound_table_identifier_qualification_)
    , record_filters_selected_by_alias(record_filters_selected_by_alias_)
{}

QueryAnalysisPass::QueryAnalysisPass(
    bool only_analyze_,
    bool positional_arguments_already_resolved_,
    StoragePtr replaced_storage_,
    bool view_source_in_subqueries_,
    bool allow_compound_table_identifier_qualification_,
    bool record_filters_selected_by_alias_)
    : only_analyze(only_analyze_)
    , positional_arguments_already_resolved(positional_arguments_already_resolved_)
    , replaced_storage(std::move(replaced_storage_))
    , view_source_in_subqueries(view_source_in_subqueries_)
    , allow_compound_table_identifier_qualification(allow_compound_table_identifier_qualification_)
    , record_filters_selected_by_alias(record_filters_selected_by_alias_)
{}

void QueryAnalysisPass::run(QueryTreeNodePtr & query_tree_node, ContextPtr context)
{
    QueryAnalyzer analyzer(
        only_analyze,
        positional_arguments_already_resolved,
        replaced_storage,
        view_source_in_subqueries,
        allow_compound_table_identifier_qualification);
    analyzer.resolve(query_tree_node, table_expression, context);

    /// Every expression is within the limit, but the query tree passes and the planner process all of them together.
    /// An expression that is resolved for a table is a part of a query or a stored expression, not a whole query.
    if (!table_expression)
        validateTreeTraversalSize(query_tree_node, getQueryContext(query_tree_node, context)->getSettingsRef()[Setting::max_expanded_ast_elements]);

    createUniqueAliasesIfNecessary(query_tree_node, context);

    if (record_filters_selected_by_alias)
        RecordFiltersSelectedByAliasVisitor(context).visit(query_tree_node);
}

}
