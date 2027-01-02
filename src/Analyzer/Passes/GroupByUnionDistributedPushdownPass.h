#pragma once

#include <Analyzer/IQueryTreePass.h>

namespace DB
{

/** Push GROUP BY down into the branches of a UNION ALL (or into a single subquery)
  * when every branch reads from a Distributed table.
  *
  * Example:
  *   SELECT x, avg(y) FROM (SELECT x, y FROM dist_1 UNION ALL SELECT x, y FROM dist_2) GROUP BY x
  * is rewritten into the form the user would write by hand:
  *   SELECT x, avgMerge(__pushdown_state_0) FROM (
  *       SELECT x, avgState(y) AS __pushdown_state_0 FROM dist_1 GROUP BY x
  *       UNION ALL
  *       SELECT x, avgState(y) AS __pushdown_state_0 FROM dist_2 GROUP BY x) GROUP BY x
  *
  * The shards then perform the aggregation and transfer aggregate states instead of raw rows.
  * Controlled by the setting `optimize_group_by_pushdown_over_union`.
  */
class GroupByUnionDistributedPushdownPass final : public IQueryTreePass
{
public:
    String getName() override { return "GroupByUnionDistributedPushdown"; }

    String getDescription() override
    {
        return "Push GROUP BY into UNION ALL branches (or a single subquery) that read from Distributed tables";
    }

    void run(QueryTreeNodePtr & query_tree_node, ContextPtr context) override;
};

}
