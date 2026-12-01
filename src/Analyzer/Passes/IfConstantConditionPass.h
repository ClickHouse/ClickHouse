#pragma once

#include <Analyzer/IQueryTreePass.h>

namespace DB
{

class QueryNode;

/** Remove the expressions that `if` and `multiIf` cannot use because of constant conditions.
  * Not done when such an argument contains an aggregate function or `arrayJoin`.
  *
  * If one argument is reachable and it has the type of the function, the function becomes this argument.
  * Example: SELECT multiIf(1, a, x, b, c);
  * Result: SELECT a;
  *
  * Otherwise each unreachable argument with a window function becomes a column of default values of its type.
  * The function keeps the number and the types of its arguments, and thus its result type.
  * Example: SELECT multiIf(0, w, x, b, c), where w has a window function;
  * Result: SELECT multiIf(0, materialize(defaultValueOfTypeName('T')), x, b, c), where T is the type of w;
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
