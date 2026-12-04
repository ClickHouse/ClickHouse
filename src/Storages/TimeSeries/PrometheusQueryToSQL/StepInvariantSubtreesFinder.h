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
class StepInvariantSubtreesFinder
{
public:
    explicit StepInvariantSubtreesFinder(const PrometheusQueryTree & promql_tree);

    bool isStepInvariantSubtreeRoot(const Node * node) const { return step_invariant_roots.contains(node); }

private:
    bool visit(const Node * node);
    VectorWithMemoryTracking<bool> visitChildren(const Node * node);

    UnorderedSetWithMemoryTracking<const Node *> step_invariant_roots;
};
}
