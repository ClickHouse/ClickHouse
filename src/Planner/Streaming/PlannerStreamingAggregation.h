#pragma once

#include <Planner/PlannerSteps.h>

#include <Core/ColumnsWithTypeAndName.h>
#include <Core/Streaming/Time/PaneGrid.h>

#include <optional>

namespace DB
{

class PlannerExpressionsAnalysisResult;
class QueryNode;

/// Returns the window of the table expression of query_node as a grid in the unit of its time, or nothing if it has no window.
std::optional<PaneGrid> tryGetPaneGrid(const QueryNode & query_node);

/// Returns the plan columns that the streaming aggregation of query_node writes for its result rows.
ColumnsWithTypeAndName getStreamColumnsAfterAggregation(const QueryNode & query_node);

/// Adds the expression before GROUP BY and the streaming aggregation step of query_node.
void addStreamingAggregationStep(
    QueryPlan & query_plan,
    PlannerExpressionsAnalysisResult & expression_analysis_result,
    const PlannerContextPtr & planner_context,
    const SelectQueryOptions & select_query_options,
    UsefulSets & useful_sets,
    const QueryNode & query_node);

}
