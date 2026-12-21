#pragma once

#include <Analyzer/IQueryTreePass.h>

namespace DB
{

/** Replace the tables of a `CROSS JOIN` that do not contribute any column to the result with `EXISTS` checks.
  *
  * The result of a query that only computes `min`, `max` or distinct values does not depend on how many times
  * each row of the cross product is repeated. So a table of the cross join that no expression of the query refers to
  * only matters by being empty or not, and it is enough to read a single row of it.
  * This is the same as the distinct optimization of MySQL: https://dev.mysql.com/doc/refman/8.0/en/distinct-optimization.html
  *
  * The conditions of `WHERE` that use only such a table are moved into its `EXISTS` subquery.
  *
  * Example: SELECT max(t1.k) FROM t1, t2 WHERE t2.x > 0
  * Result: SELECT max(t1.k) FROM t1 WHERE EXISTS (SELECT 1 FROM t2 WHERE t2.x > 0 LIMIT 1)
  *
  * Example: SELECT DISTINCT t1.k FROM t1, t2
  * Result: SELECT DISTINCT t1.k FROM t1 WHERE EXISTS (SELECT 1 FROM t2 LIMIT 1)
  *
  * As in the query analysis, the non-correlated `EXISTS (subquery)` is built as `1 IN (SELECT 1 FROM ... LIMIT 1)`.
  */
class CrossJoinToExistsPass final : public IQueryTreePass
{
public:
    String getName() override { return "CrossJoinToExists"; }

    String getDescription() override
    {
        return "Replace the tables of a CROSS JOIN that do not contribute to the result of min, max or DISTINCT with EXISTS checks";
    }

    void run(QueryTreeNodePtr & query_tree_node, ContextPtr context) override;
};

}
