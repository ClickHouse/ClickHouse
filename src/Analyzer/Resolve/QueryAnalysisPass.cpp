#include <Analyzer/IQueryTreeNode.h>
#include <Analyzer/Passes/QueryAnalysisPass.h>
#include <Analyzer/Resolve/QueryAnalyzer.h>
#include <Analyzer/QueryNode.h>
#include <Analyzer/UnionNode.h>
#include <Analyzer/ValidationUtils.h>
#include <Analyzer/createUniqueAliasesIfNecessary.h>
#include <Core/Settings.h>
#include <Interpreters/Context.h>

namespace DB
{

namespace Setting
{
    extern const SettingsUInt64 max_expanded_ast_elements;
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

}

QueryAnalysisPass::QueryAnalysisPass(
    TableExpressionNodePtr table_expression_,
    bool only_analyze_,
    StoragePtr replaced_storage_,
    bool view_source_in_subqueries_,
    bool allow_compound_table_identifier_qualification_)
    : table_expression(std::move(table_expression_))
    , only_analyze(only_analyze_)
    , replaced_storage(std::move(replaced_storage_))
    , view_source_in_subqueries(view_source_in_subqueries_)
    , allow_compound_table_identifier_qualification(allow_compound_table_identifier_qualification_)
{}

QueryAnalysisPass::QueryAnalysisPass(
    bool only_analyze_,
    bool positional_arguments_already_resolved_,
    StoragePtr replaced_storage_,
    bool view_source_in_subqueries_,
    bool allow_compound_table_identifier_qualification_)
    : only_analyze(only_analyze_)
    , positional_arguments_already_resolved(positional_arguments_already_resolved_)
    , replaced_storage(std::move(replaced_storage_))
    , view_source_in_subqueries(view_source_in_subqueries_)
    , allow_compound_table_identifier_qualification(allow_compound_table_identifier_qualification_)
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
}

}
