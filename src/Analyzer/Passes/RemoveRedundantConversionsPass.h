#pragma once

#include <Analyzer/IQueryTreePass.h>

namespace DB
{

/** Remove the conversions that do nothing, because the value is already what they convert it to:
  *
  * - `toString(x)` if `x` is a string;
  * - `ifNull(x, c)` with a constant `c` if `x` cannot be NULL.
  *
  * Example: SELECT count() FROM test_table WHERE ifNull(toString(s), '') = 'abc';
  * Result: SELECT count() FROM test_table WHERE s = 'abc';
  *
  * A query that is generated without the knowledge of the types of the columns has such conversions around every column.
  * The value is the same without them, and so is whether it is a constant, but the column itself is what the analysis
  * of indexes and the other optimizations recognize.
  *
  * Not done in a query with ROLLUP, CUBE or GROUPING SETS, where the keys must remain different expressions,
  * and inside `arrayJoin` and the functions that are not deterministic, where two calls that differ by a conversion
  * must remain two calls.
  *
  * Controlled by the setting `optimize_redundant_conversions`, which is off by default: the optimizations that match
  * the expressions of a query with the stored expressions of a table, such as the key, compare them by names.
  * If the setting is not changed, the pass runs for the queries of the LogsQL dialect.
  */
class RemoveRedundantConversionsPass final : public IQueryTreePass
{
public:
    String getName() override { return "RemoveRedundantConversions"; }

    String getDescription() override { return "Remove the conversions that do nothing: toString of a string, ifNull of a value that cannot be NULL"; }

    void run(QueryTreeNodePtr & query_tree_node, ContextPtr context) override;
};

}
