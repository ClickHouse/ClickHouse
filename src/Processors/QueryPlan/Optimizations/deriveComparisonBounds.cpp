#include <Processors/QueryPlan/Optimizations/Optimizations.h>

#include <Functions/logical.h>
#include <Interpreters/ActionsDAG.h>
#include <Processors/QueryPlan/Optimizations/comparisonChains.h>

namespace DB::QueryPlanOptimizations
{

std::optional<ActionsDAG> deriveComparisonBounds(const ActionsDAG::NodeRawConstPtrs & filters)
{
    /// Most filters have no chain, and need no further work.
    if (!hasComparisonOfExpressions(filters))
        return {};

    auto dag = ActionsDAG::buildFilterActionsDAG(filters);
    if (!dag)
        return {};
    dag->deduplicateSubtrees();

    /// The filters are in the index analysis already, so take only what is new.
    ActionsDAG::NodeRawConstPtrs conjuncts;
    for (const auto & bound : deriveBoundsFromComparisonChains(ActionsDAG::extractConjunctionAtoms(dag->getOutputs().front())))
        conjuncts.push_back(&addComparison(*dag, bound));
    if (conjuncts.empty())
        return {};

    const auto * condition = conjuncts.front();
    if (conjuncts.size() > 1)
        condition = &dag->addFunction(createInternalFunctionAndOverloadResolver(), std::move(conjuncts), {});

    dag->getOutputs() = {condition};
    dag->removeUnusedActions();
    return dag;
}

}
