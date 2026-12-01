#pragma once

#include <Analyzer/IQueryTreePass.h>

namespace DB
{

class QueryNode;

/** Remove the branches that `if` and `multiIf` cannot take because of constant conditions.
  * Not done when a removed argument contains an aggregate function or `arrayJoin`.
  *
  * Example: SELECT if(1, true_value, false_value);
  * Result: SELECT true_value;
  *
  * Example: SELECT if(0, true_value, false_value);
  * Result: SELECT false_value;
  *
  * Example: SELECT multiIf(0, a, x, b, 1, c, y, d, e);
  * Result: SELECT multiIf(x, b, c);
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
