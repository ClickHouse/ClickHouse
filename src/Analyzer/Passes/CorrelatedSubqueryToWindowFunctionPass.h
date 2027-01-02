#pragma once

#include <Analyzer/IQueryTreePass.h>

namespace DB
{

/** Rewrite a correlated scalar subquery that aggregates the rows of the same table which come before the current row
  * in its group into a window function over the table of the query.
  *
  * Example: SELECT k, v FROM t AS o WHERE coalesce((SELECT count() FROM t AS i WHERE i.k = o.k AND i.v > o.v), 0) < 3;
  * Result: SELECT k, v FROM t AS o
  *     QUALIFY coalesce(nullIf(count() OVER (PARTITION BY k ORDER BY v DESC GROUPS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING), 0), 0) < 3;
  *
  * Example: SELECT k, id, (SELECT sum(v) FROM t AS i WHERE i.k = o.k AND i.id <= o.id) FROM t AS o;
  * Result: SELECT k, id, CAST(sum(v) OVER (PARTITION BY k ORDER BY id), 'Nullable(UInt64)') FROM t AS o;
  */
class CorrelatedSubqueryToWindowFunctionPass final : public IQueryTreePass
{
public:
    String getName() override { return "CorrelatedSubqueryToWindowFunction"; }

    String getDescription() override
    {
        return "Rewrite a correlated scalar count or sum over the preceding rows of the same group into a window function";
    }

    void run(QueryTreeNodePtr & query_tree_node, ContextPtr context) override;
};

}
