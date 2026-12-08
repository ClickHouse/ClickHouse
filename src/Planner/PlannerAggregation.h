#pragma once

#include <Planner/PlannerActionsVisitor.h>
#include <Interpreters/Aggregator.h>

#include <Interpreters/AggregateDescription.h>
#include <Analyzer/IQueryTreeNode.h>

namespace DB
{

class PlannerContext;

}


namespace DB
{

/// Extract aggregate descriptions from aggregate function nodes
AggregateDescriptions extractAggregateDescriptions(const QueryTreeNodes & aggregate_function_nodes, const PlannerContext & planner_context);

/// the aggregator parameters that the settings of the query give
Aggregator::Params getAggregatorParams(const ContextPtr & query_context, const Names & keys, const AggregateDescriptions & aggregates, bool overflow_row = false);

}
