#pragma once

#include <Analyzer/IQueryTreePass.h>

namespace DB
{

/** Flatten a redundant subquery in `FROM`: a subquery that passes every row of its only table expression
  * through unchanged, so the outer query reads that table expression directly.
  *
  * Example: SELECT x FROM (SELECT a AS x, b FROM test_table) WHERE b > 0;
  * Result: SELECT a AS x FROM test_table WHERE b > 0;
  *
  * The subquery must be the whole `FROM` of the outer query, and the outer query must not have `PREWHERE`,
  * whose rows a subquery defines differently than a table (e.g. with `FINAL`).
  *
  * The subquery is redundant when its projection only has columns of its table expression, and it has no other
  * clause that changes rows: no `WHERE`, `GROUP BY`, `ORDER BY`, `LIMIT`, `DISTINCT`, `JOIN`, `ARRAY JOIN`, etc.
  * It must not change how the outer query is executed either: it has no `SETTINGS` and it is not a view's inner query
  * (both are part of its context, which must be the same as the outer query's one), it is not a materialized CTE,
  * and it does not read a remote table (e.g. `Distributed`), where it defines which part of the query runs remotely.
  * For the same reason, nothing is flattened when parallel replicas are enabled.
  *
  * The table expression of the subquery may be another subquery, so a chain of redundant subqueries is removed
  * as a whole.
  */
class FlattenRedundantSubqueriesPass final : public IQueryTreePass
{
public:
    String getName() override { return "FlattenRedundantSubqueriesPass"; }

    String getDescription() override { return "Flatten subqueries in FROM that pass all rows of their table expression through unchanged."; }

    void run(QueryTreeNodePtr & query_tree_node, ContextPtr context) override;
};

}
