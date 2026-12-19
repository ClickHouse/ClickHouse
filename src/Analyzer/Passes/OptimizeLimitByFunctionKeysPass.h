#pragma once

#include <Analyzer/Passes/AggregateFunctionOfGroupByKeysPass.h>

namespace DB
{

/* Eliminates functions of other keys in LIMIT BY section.
 * Ex.:    LIMIT 5 BY x, f(x)
 * Output: LIMIT 5 BY x
 */
class OptimizeLimitByFunctionKeysPass final : public IQueryTreePass
{
public:
    explicit OptimizeLimitByFunctionKeysPass(AggregateFunctionOfGroupByKeysPass::Queries queries_with_changed_result_)
        : queries_with_changed_result(std::move(queries_with_changed_result_))
    {
    }

    String getName() override { return "OptimizeLimitByFunctionKeys"; }

    String getDescription() override { return "Eliminates functions of other keys in LIMIT BY section."; }

    void run(QueryTreeNodePtr & query_tree_node, ContextPtr context) override;

private:
    AggregateFunctionOfGroupByKeysPass::Queries queries_with_changed_result;
};

}
