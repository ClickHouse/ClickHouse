#pragma once

#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/ConverterDefs.h>

namespace DB
{
class PrometheusQueryTree;
}

namespace DB::PrometheusQueryToSQL
{
/// Finds the largest subtrees of a PromQL query whose result is the same at every evaluation step, e.g. `rate(x[5m] @ 100)`
/// in `rate(x[5m] @ 100) / y`. `NodeEvaluationRangeGetter` gives the root of such a subtree only the first step of its range,
/// and `repeatExpressionResult` repeats its result at the other steps.
class StepInvariantSubtreesFinder
{
public:
    explicit StepInvariantSubtreesFinder(const PrometheusQueryTree & promql_tree);

    /// Whether `node` is step-invariant and its parent, if any, is not, e.g. `rate(x[5m] @ 100)` in `rate(x[5m] @ 100) / y`,
    /// but not `x[5m] @ 100`. A literal or a range vector is never a root.
    bool isStepInvariantSubtreeRoot(const Node * node) const { return step_invariant_roots.contains(node); }

    /// Whether the tree contains an aggregation that is step-invariant due to its vector argument while its parameter
    /// is not, e.g. `topk(time() / 3600, vector(1))`, whose parameter is read at the first step of the converted range.
    [[nodiscard]] bool hasStepInvariantAggregationWithVaryingParameter() const { return has_step_invariant_aggregation_with_varying_parameter; }

private:
    /// Returns whether `node` is step-invariant, and adds the roots below it. Whether `node` itself is a root depends on
    /// its parent.
    bool visit(const Node * node);

    /// Returns `visit` of each child of `node`, in the order of `node->children`.
    VectorWithMemoryTracking<bool> visitChildren(const Node * node);

    UnorderedSetWithMemoryTracking<const Node *> step_invariant_roots;
    bool has_step_invariant_aggregation_with_varying_parameter = false;
};
}
