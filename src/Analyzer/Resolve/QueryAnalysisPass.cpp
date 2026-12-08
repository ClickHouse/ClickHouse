#include <Analyzer/IQueryTreeNode.h>
#include <Analyzer/Passes/QueryAnalysisPass.h>
#include <Analyzer/Resolve/QueryAnalyzer.h>
#include <Analyzer/createUniqueAliasesIfNecessary.h>

namespace DB
{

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
    bool allow_compound_table_identifier_qualification_,
    TableReferenceResolutions * table_reference_resolutions_)
    : only_analyze(only_analyze_)
    , positional_arguments_already_resolved(positional_arguments_already_resolved_)
    , replaced_storage(std::move(replaced_storage_))
    , view_source_in_subqueries(view_source_in_subqueries_)
    , allow_compound_table_identifier_qualification(allow_compound_table_identifier_qualification_)
    , table_reference_resolutions(table_reference_resolutions_)
{}

void QueryAnalysisPass::run(QueryTreeNodePtr & query_tree_node, ContextPtr context)
{
    QueryAnalyzer analyzer(
        only_analyze,
        positional_arguments_already_resolved,
        replaced_storage,
        view_source_in_subqueries,
        allow_compound_table_identifier_qualification,
        /* identifier_typo_hint_columns */ {},
        /* typo_correction_columns */ nullptr,
        table_reference_resolutions);
    analyzer.resolve(query_tree_node, table_expression, context);
    createUniqueAliasesIfNecessary(query_tree_node, context);
}

}
