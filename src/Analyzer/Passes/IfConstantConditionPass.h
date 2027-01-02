#pragma once

#include <Analyzer/IQueryTreePass.h>

namespace DB
{

class QueryNode;

/** Convert `if` with constant condition or `multiIf` with single constant condition into true condition argument value
  * or false condition argument value.
  * Not done when the other argument contains `arrayJoin`, or contains an aggregate function while the chosen argument
  * does not, or while the other argument is the only reader of a column whose calculation can change the result
  * of a subquery or of a view, such as their last aggregate function.
  *
  * Example: SELECT if(1, true_value, false_value);
  * Result: SELECT true_value;
  *
  * Example: SELECT if(0, true_value, false_value);
  * Result: SELECT false_value;
  */
class IfConstantConditionPass final : public IQueryTreePass
{
public:
    String getName() override { return "IfConstantCondition"; }

    String getDescription() override { return "Optimize if, multiIf for constant condition."; }

    void run(QueryTreeNodePtr & query_tree_node, ContextPtr context) override;

};

/** Remove the -If combinator of an aggregate function with a constant true condition, so that the optimizations of
  * the function without it apply. Not done when the result type changes.
  *
  * Example: SELECT uniqExactIf(s, 1);
  * Result: SELECT uniqExact(s);
  */
class AggregateFunctionIfConstantConditionPass final : public IQueryTreePass
{
public:
    String getName() override { return "AggregateFunctionIfConstantCondition"; }
    String getDescription() override { return "Remove the -If combinator with constant true condition."; }
    void run(QueryTreeNodePtr & query_tree_node, ContextPtr context) override;
};

/// Whether `IfConstantConditionPass` leaves the expressions of `query_node` unfolded, because folding them would merge
/// ROLLUP, CUBE or GROUPING SETS keys of different grouping sets.
bool ifConstantConditionFoldingMergesGroupingKeys(const QueryNode & query_node, const ContextPtr & context);

}
