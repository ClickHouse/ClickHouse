#pragma once

#include <Analyzer/IQueryTreePass.h>

namespace DB
{

/** Rewrites the `-OrNull` forms of `sum`, `avg`, `min` and `max` into the plain function and a check
  * that there was a row to aggregate:
  *
  * sumOrNull(x) -> if(count() = 0, NULL, sum(x))
  * sumOrNull(nullable_x) -> sum(nullable_x)
  *
  * The plain functions are the ones that the query plan can answer from the statistics of the parts
  * and from projections. None of that applies to `sumOrNull`, which is what a query has under
  * `aggregate_functions_null_for_empty`, and what a client that needs the SQL standard `NULL` over
  * an empty set has to write.
  *
  * The pass runs after the passes that match aggregate functions by name, so the function it makes
  * has the argument of the `-OrNull` form as it is: `sumOrNull(x + 1)` is `sum(x + 1)` and not
  * `sum(x) + count(x)`, and `minOrNull(x + 1)` is not `min(x) + 1`.
  *
  * A function that a projection of a table of the query stores in the `-OrNull` form is not rewritten:
  * that projection answers the `-OrNull` form only.
  */
class RewriteAggregateFunctionOrNullPass final : public IQueryTreePass
{
public:
    String getName() override { return "RewriteAggregateFunctionOrNullPass"; }

    String getDescription() override
    {
        return "Rewrite sumOrNull(x), avgOrNull(x), minOrNull(x) and maxOrNull(x) into if(count() = 0, NULL, sum(x)) and so on";
    }

    void run(QueryTreeNodePtr & query_tree_node, ContextPtr context) override;
};

}
