#include <Planner/Streaming/PlannerStreamingQuery.h>
#include <Planner/Streaming/PlannerStreamingAggregation.h>
#include <Planner/Streaming/validateStreamingQueryNode.h>

#include <Planner/PlannerContext.h>
#include <Planner/PlannerExpressionAnalysis.h>
#include <Planner/PlannerQueryProcessingInfo.h>
#include <Planner/QueryAnalysisResult.h>

#include <Analyzer/QueryNode.h>

#include <Processors/QueryPlan/QueryPlan.h>

#include <Interpreters/SelectQueryOptions.h>

#include <Common/Exception.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

bool isStreamingPlanStage(const PlannerQueryProcessingInfo & query_processing_info)
{
    return query_processing_info.getFromStage() == QueryProcessingStage::FetchColumns
        && query_processing_info.getToStage() == QueryProcessingStage::Complete;
}

void buildStreamingPlan(
    QueryPlan & query_plan,
    PlannerContextPtr & planner_context,
    PlannerExpressionsAnalysisResult & expression_analysis_result,
    UsefulSets & useful_sets,
    const QueryTreeNodePtr & query_tree,
    const SelectQueryOptions & select_query_options,
    const PlannerQueryProcessingInfo & query_processing_info,
    const QueryAnalysisResult & query_analysis_result,
    const OrderedMaterializedCTEs & materialized_ctes)
{
    validateStreamingQueryNode(query_tree);
    if (!isStreamingPlanStage(query_processing_info))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "A streaming plan is built only from FetchColumns to Complete, got from {} to {}",
            QueryProcessingStage::toString(query_processing_info.getFromStage()),
            QueryProcessingStage::toString(query_processing_info.getToStage()));

    const auto & query_node = query_tree->as<QueryNode &>();
    auto & projection = expression_analysis_result.getProjection();

    /// A streaming query has no joins, so none of its steps evaluates an `IN` with one.
    if (expression_analysis_result.hasWhere())
        addFilterStep(planner_context, query_plan, expression_analysis_result.getWhere(), select_query_options, "WHERE", useful_sets, /*allow_in_to_join=*/ false);

    if (expression_analysis_result.hasAggregation())
        addStreamingAggregationStep(query_plan, expression_analysis_result, planner_context, select_query_options, useful_sets, query_node);

    if (expression_analysis_result.hasHaving())
        addFilterStep(planner_context, query_plan, expression_analysis_result.getHaving(), select_query_options, "HAVING", useful_sets, /*allow_in_to_join=*/ false);

    addExpressionStep(planner_context, query_plan, projection.projection_actions, projection.correlated_subtrees, select_query_options, "Projection", useful_sets, /*allow_in_to_join=*/ false);

    if (query_node.isDistinct())
        addDistinctStep(query_plan, query_analysis_result, planner_context, projection.projection_column_names, query_node, false, false);

    if (expression_analysis_result.hasLimitBy())
    {
        auto & limit_by = expression_analysis_result.getLimitBy();
        addExpressionStep(planner_context, query_plan, limit_by.before_limit_by_actions, {}, select_query_options, "Before LIMIT BY", useful_sets, /*allow_in_to_join=*/ false);
        addLimitByStep(query_plan, limit_by, query_analysis_result, planner_context, query_node, false);
    }

    if (query_node.hasLimit())
        addLimitStep(query_plan, query_analysis_result, planner_context, query_node);
    else if (query_node.hasOffset())
        addOffsetStep(query_plan, query_analysis_result);

    addExpressionStep(planner_context, query_plan, projection.project_names_actions, {}, select_query_options, "Project names", useful_sets, /*allow_in_to_join=*/ false);
    addAdditionalFilterStepIfNeeded(query_plan, query_node, select_query_options, planner_context, useful_sets);

    if (!select_query_options.only_analyze)
    {
        addBuildSubqueriesForSetsStepIfNeeded(query_plan, select_query_options, planner_context, useful_sets);
        addBuildSubqueriesForMaterializedCTEsIfNeeded(query_plan, select_query_options, materialized_ctes);
    }
}

}
