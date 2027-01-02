#pragma once

#include <Interpreters/Context_fwd.h>

#include <memory>

namespace DB
{

class IQueryTreeNode;
using QueryTreeNodePtr = std::shared_ptr<IQueryTreeNode>;
class PlannerContext;
struct SelectQueryOptions;

/** Collect prepared sets and sets for subqueries that are necessary to execute IN function and its variations.
  * Collected sets are registered in planner context.
  * `row_policy_context`: the context of a row policy restricted by `updateContextForRowPolicySubquery`. The sets from
  * subqueries are made with it, and all sets are registered as sets of a row policy (see `PlannerContext::createSetHash`).
  */
void collectSets(const QueryTreeNodePtr & node, PlannerContext & planner_context, const ContextPtr & row_policy_context = nullptr);

}
