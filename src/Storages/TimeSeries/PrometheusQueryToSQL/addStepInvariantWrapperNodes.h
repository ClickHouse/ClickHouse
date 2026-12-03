#pragma once

namespace DB
{
class PrometheusQueryTree;
}

namespace DB::PrometheusQueryToSQL
{

/// Wraps each highest step-invariant subtree in a `StepInvariantWrapper` node: the converter evaluates it at one step and
/// repeats the result.
void addStepInvariantWrapperNodes(PrometheusQueryTree & promql_tree);

}
