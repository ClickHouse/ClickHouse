#pragma once

#include <memory>

namespace DB
{

class IQueryTreeNode;
using QueryTreeNodePtr = std::shared_ptr<IQueryTreeNode>;
class PlannerContext;
struct SelectQueryOptions;

/** Collect prepared sets and sets for subqueries that are necessary to execute IN function and its variations.
  * Collected sets are registered in planner context.
  */
void collectSets(const QueryTreeNodePtr & node, PlannerContext & planner_context);

/** Whether `collectSets` would register a set built from a subquery for the node: an IN with a subquery,
  * or with a table that is not a `Set` table. Unlike `collectSets`, it builds no set.
  */
bool hasSetsFromSubqueries(const QueryTreeNodePtr & node);

}
