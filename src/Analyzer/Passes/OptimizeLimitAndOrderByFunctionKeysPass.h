#pragma once

#include <Analyzer/IQueryTreePass.h>

namespace DB
{

/* Eliminates functions of other keys and injective functions in LIMIT BY section.
 * Ex.:    LIMIT 5 BY x, f(x)
 * Output: LIMIT 5 BY x
 *
 * Ex.:    LIMIT 5 BY toString(x)
 * Output: LIMIT 5 BY x
 *
 * Also eliminates duplicate columns from ORDER BY and LIMIT BY.
 *
 * Example: SELECT * FROM test_table ORDER BY id, id;
 * Result: SELECT * FROM test_table ORDER BY id;
 *
 * Example: SELECT * FROM test_table LIMIT 5 BY id, id;
 * Result: SELECT * FROM test_table LIMIT 5 BY id;
 */
class OptimizeLimitAndOrderByFunctionKeysPass final : public IQueryTreePass
{
public:
    String getName() override { return "OptimizeLimitByFunctionKeys"; }

    String getDescription() override { return "Eliminates functions of other keys and replaces injective functions/duplicates by their arguments in LIMIT/ORDER BY section."; }

    void run(QueryTreeNodePtr & query_tree_node, ContextPtr context) override;
};

}
