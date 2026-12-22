#pragma once

#include <Analyzer/IQueryTreePass.h>

namespace DB
{

/** Simplifies a filter that compares a monotonic function of an expression with a constant and also compares
  * the expression itself with constants.
  *
  * A function tells where it is monotonic (`IFunctionBase::getMonotonicityForRange`), and the index analysis
  * reads `floor(x) = 3` or `intDiv(x, 10) < 5` through it. The same property tells what a comparison of the
  * expression says about a comparison of the function, for every function that has it:
  *
  *     floor(x) = 3 AND x > 10            ->  false
  *     intDiv(n, 10) = 5 AND n < 20       ->  false
  *     ceil(x / 2) >= 3 AND x = 9         ->  x = 9
  *     round(x, 1) < 2 AND x < 1          ->  x < 1
  *     -x < 5 AND x > 0                   ->  x > 0
  *
  * The function is calculated for constants of the filter, which are not values of rows, so it also has to tell
  * that it cannot throw (`IFunctionBase::canThrow`). A function that describes both properties takes part with
  * no change here.
  *
  * A comparison of the function is never replaced by a range of the expression, see the comment in the pass.
  */
class OptimizeComparisonsOfMonotonicFunctionsPass final : public IQueryTreePass
{
public:
    String getName() override { return "OptimizeComparisonsOfMonotonicFunctionsPass"; }

    String getDescription() override
    {
        return "Simplify a filter that compares a monotonic function of an expression with a constant and also compares the expression itself";
    }

    void run(QueryTreeNodePtr & query_tree_node, ContextPtr context) override;
};

}
