#pragma once

#include <Analyzer/IQueryTreePass.h>

namespace DB
{

/** Remove a conjunct `k IN (SELECT k FROM t)` from `WHERE` and `PREWHERE` of a query that reads only from `t`.
  * Every row of `t` passes it, because the set holds the value of `k` of every row of `t`.
  *
  * Example: SELECT * FROM t WHERE k IN (SELECT k FROM t) AND x > 0
  * Result: SELECT * FROM t WHERE x > 0
  *
  * The rewrite requires that:
  * - the condition is `in`, `globalIn`, `nullIn` or `globalNullIn` and a conjunct of the filter, possibly in nested `and`;
  * - the FROM of the query is the table `t` alone, without JOIN and ARRAY JOIN;
  * - the subquery reads only the column `k` of the same table `t`, and has no clauses besides `DISTINCT`;
  * - both reads of `t` have the same `FINAL` and `SAMPLE` modifiers, so they read the same rows;
  * - `t` is a table of the `MergeTree` family, which returns the same rows on each read;
  * - `k` is an ordinary column of `t` without a default expression, which could be computed differently on each read;
  * - the type of `k` is a comparable scalar type, which is not `Nullable`: a `NULL` is not found in a set.
  */
class OptimizeRedundantInSubqueryPass final : public IQueryTreePass
{
public:
    String getName() override { return "OptimizeRedundantInSubquery"; }

    String getDescription() override { return "Remove a condition `k IN (SELECT k FROM t)` from the filter of a query that reads from `t`."; }

    void run(QueryTreeNodePtr & query_tree_node, ContextPtr context) override;
};

}
