#pragma once

#include <Analyzer/IQueryTreePass.h>

namespace DB
{

/* Eliminates functions of other keys in GROUP BY section.
 * Ex.:    GROUP BY x, f(x)
 * Output: GROUP BY x
 *
 * A key that the subquery in FROM calculates from other keys is eliminated as well:
 * Ex.:    SELECT x, y, count() FROM (SELECT x, f(x) AS y FROM t) GROUP BY x, y
 * Output: SELECT x, f(x) AS y, count() FROM (SELECT x FROM t) GROUP BY x
 */
class OptimizeGroupByFunctionKeysPass final : public IQueryTreePass
{
public:
    String getName() override { return "OptimizeGroupByFunctionKeys"; }

    String getDescription() override { return "Eliminates functions of other keys in GROUP BY section."; }

    void run(QueryTreeNodePtr & query_tree_node, ContextPtr context) override;
};

}
