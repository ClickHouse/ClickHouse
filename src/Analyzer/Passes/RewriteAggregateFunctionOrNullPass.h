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
  * The plain functions are the ones that the other optimizations know: they are answered from the
  * statistics of the parts and from projections, `sum(x + 1)` is calculated as `sum(x) + count(x)`,
  * `min(key)` reads the first granule, and so on. None of that applies to `sumOrNull`, which is what
  * a query has under `aggregate_functions_null_for_empty`, and what a client that needs the SQL
  * standard `NULL` over an empty set has to write.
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
