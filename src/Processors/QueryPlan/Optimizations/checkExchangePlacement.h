#pragma once

#include <Processors/QueryPlan/QueryPlan.h>
#include <base/types.h>

#include <optional>

namespace DB
{

namespace QueryPlanOptimizations
{

/// Finds a step of a distributed plan that would return other rows than the same step on one node, because the
/// exchanges below it do not bring together the rows that it needs. For example: a join whose inputs are not split
/// by the join keys, a final aggregation that sees a part of a group, a gather of copies of the same rows.
/// The plan must have its logical exchange steps, so it is a plan before `makeDistributedPlan`.
/// The check knows a limited set of shapes. For a step that it does not know, it requires all rows on one node.
/// Returns what is wrong, or nothing for a correct plan.
std::optional<String> findWrongExchangePlacement(const QueryPlan::Node & root);

}

}
