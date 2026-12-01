#pragma once

#include <Analyzer/IQueryTreePass.h>

namespace DB
{

class QueryNode;

/** Replace `if` or `multiIf` with the only value that it can return because of constant conditions.
  * Not done when an argument that goes away contains an aggregate function or `arrayJoin`,
  * or when the value does not have the type of the function.
  *
  * Example: SELECT if(1, a, b);
  * Result: SELECT a;
  *
  * Example: SELECT multiIf(0, a, 1, b, x, c, d);
  * Result: SELECT b;
  */
class IfConstantConditionPass final : public IQueryTreePass
{
public:
    String getName() override { return "IfConstantCondition"; }

    String getDescription() override { return "Optimize if, multiIf for constant condition."; }

    void run(QueryTreeNodePtr & query_tree_node, ContextPtr context) override;

};

/// Whether `IfConstantConditionPass` leaves the expressions of `query_node` unfolded, because folding them would merge
/// ROLLUP, CUBE or GROUPING SETS keys of different grouping sets.
bool ifConstantConditionFoldingMergesGroupingKeys(const QueryNode & query_node, const ContextPtr & context);

}
