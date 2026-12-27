#include <Planner/Streaming/PlannerStreamingQuery.h>
#include <Planner/Streaming/PlannerStreamingAggregation.h>
#include <Planner/Streaming/validateStreamingQueryNode.h>

#include <Planner/PlannerContext.h>
#include <Planner/PlannerExpressionAnalysis.h>
#include <Planner/QueryAnalysisResult.h>

#include <Analyzer/QueryNode.h>

#include <Processors/QueryPlan/AggregatingStep.h>
#include <Processors/QueryPlan/QueryPlan.h>

#include <Interpreters/Context.h>
#include <Interpreters/SelectQueryOptions.h>

#include <Common/typeid_cast.h>

namespace DB
{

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
    validateStreamingQueryNode(query_tree, query_processing_info);

    const auto & query_node = query_tree->as<QueryNode &>();
    auto & projection = expression_analysis_result.getProjection();

    /// A streaming query has no joins, so none of its steps evaluates an `IN` with one.
    if (expression_analysis_result.hasWhere())
        addFilterStep(planner_context, query_plan, expression_analysis_result.getWhere(), select_query_options, "WHERE", useful_sets, /*allow_in_to_join=*/ false);

    if (expression_analysis_result.hasAggregation())
    {
        if (tryGetPaneGrid(query_node))
        {
            addStreamingAggregationStep(query_plan, expression_analysis_result, planner_context, select_query_options, useful_sets, query_node);
        }
        else
        {
            /// Without a window, an aggregation is allowed only if it emits every group as soon as the time changes:
            /// a key of `GROUP BY` is the current time computed for every block (see `applyCurrentTimeOrderToAggregation`).
            auto & aggregation = expression_analysis_result.getAggregation();
            if (aggregation.before_aggregation_actions)
                addExpressionStep(planner_context, query_plan, aggregation.before_aggregation_actions, {}, select_query_options, "Before GROUP BY", useful_sets, /*allow_in_to_join=*/ false);

            addAggregationStep(query_plan, query_node, expression_analysis_result, query_analysis_result, planner_context, planner_context->getQueryContext()->getSettingsRef(), {});
            typeid_cast<AggregatingStep &>(*query_plan.getRootNode()->step).requireFlushOnOrderKeyChange();
        }
    }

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
