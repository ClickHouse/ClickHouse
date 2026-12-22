#pragma once

#include <Analyzer/IQueryTreePass.h>

namespace DB
{

/** Remove the conversions that do nothing, because the value is already what they convert it to:
  * `toString(x)` if `x` is a string.
  *
  * Example: SELECT count() FROM test_table WHERE ifNull(toString(s), '') = 'abc';
  * Result: SELECT count() FROM test_table WHERE ifNull(s, '') = 'abc';
  *
  * The remaining `ifNull` of a value that cannot be NULL is unwrapped by the analysis of indexes (`KeyCondition`),
  * and is left in the query itself.
  *
  * A query that is generated without the knowledge of the types of the columns has such conversions around every column.
  * The value is the same without them, and so is whether it is a constant, but the column itself is what the analysis
  * of indexes and the other optimizations recognize.
  *
  * Not done in a query with ROLLUP, CUBE or GROUPING SETS, where the keys must remain different expressions.
  */
class RemoveRedundantConversionsPass final : public IQueryTreePass
{
public:
    String getName() override { return "RemoveRedundantConversions"; }

    String getDescription() override { return "Remove the conversions that do nothing: toString of a string"; }

    void run(QueryTreeNodePtr & query_tree_node, ContextPtr context) override;
};

}
