#pragma once

#include <Analyzer/IQueryTreeNode.h>
#include <DataTypes/IDataType.h>
#include <Interpreters/Context_fwd.h>

#include <memory>

namespace DB
{

class PlannerContext;
struct SelectQueryOptions;

/** Collect prepared sets and sets for subqueries that are necessary to execute IN function and its variations.
  * Collected sets are registered in planner context.
  */
void collectSets(const QueryTreeNodePtr & node, PlannerContext & planner_context);

/// The query that builds the set of `lhs IN subquery_or_table`, and the key that identifies the set. A `String` of the subquery that faces
/// a `FixedString(N, 'representation')` of the left side is parsed to it, so the set depends on the type of the left side: the same subquery
/// has a different key when the left sides differ, and the key of the planner and of `collectSets` must agree.
struct SubquerySetSource
{
    QueryTreeNodePtr query;
    IQueryTreeNode::Hash key;
};
/// The type of the left side of `IN`. A `Field` and a `Variant` or `Dynamic` type do not tell the type of the value, so the type of a constant is the
/// one of the value that it holds: two constants of the same `Variant` type can be read in different ways.
DataTypePtr getInProbeType(const QueryTreeNodePtr & in_first_argument);

SubquerySetSource prepareSubquerySetSource(const QueryTreeNodePtr & in_first_argument, const QueryTreeNodePtr & in_second_argument, const ContextPtr & query_context);

}
