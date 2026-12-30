#pragma once

#include <Planner/PlannerContext.h>

#include <Analyzer/IQueryTreeNode.h>

#include <Common/VectorWithMemoryTracking.h>

#include <memory>

namespace DB
{

class QueryPlan;

/// Builds the plan of a union that has an arm over an unbounded stream, from the plans of its arms.
void buildStreamingUnionPlan(
    QueryPlan & query_plan,
    VectorWithMemoryTracking<std::unique_ptr<QueryPlan>> query_plans,
    const QueryTreeNodePtr & query_tree,
    const PlannerContextPtr & planner_context,
    const SelectQueryOptions & select_query_options);

}
