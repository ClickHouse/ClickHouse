#pragma once

#include <Common/UnorderedMapWithMemoryTracking.h>
#include <DataTypes/IDataType.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/ConverterDefs.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/NodeEvaluationRange.h>


namespace DB::PrometheusQueryToSQL
{
class StepInvariantSubtreesFinder;

/// Calculates and keeps evaluation ranges for each node of a PrometheusQueryTree.
class NodeEvaluationRangeGetter
{
public:
    NodeEvaluationRangeGetter(std::shared_ptr<const PrometheusQueryTree> promql_tree_,
                              const PrometheusQueryEvaluationSettings & settings_);

    /// Returns the evaluation range for a specific node of a PrometheusQueryTree.
    const NodeEvaluationRange & get(const Node * node) const;

    /// Returns the evaluation range of the whole query.
    const NodeEvaluationRange & getQueryRange() const { return query_range; }

    /// Returns the range the result of `node` is repeated over if `node` is the root of a step-invariant subtree, whose own
    /// range (see `get`) is the first step only. Returns nullptr for other nodes.
    const NodeEvaluationRange * tryGetNodeRepeatRange(const Node * node) const;

private:
    void visitNode(const Node * node, const NodeEvaluationRange & range,
                   const StepInvariantSubtreesFinder & step_invariant_subtrees_finder);
    void visitChildren(const Node * node, const NodeEvaluationRange & range,
                       const StepInvariantSubtreesFinder & step_invariant_subtrees_finder);

    /// Assigns proper windows to nodes.
    void setWindows();

    /// Propagates the range of a range selector or a subquery up to its parents until we meet a range-vector function
    /// (e.g. avg_over_time) if any, so such function could user a proper window.
    void propagateRangeToParents(const PrometheusQueryTree::Node * node, Decimal64 range);

    std::shared_ptr<const PrometheusQueryTree> promql_tree;

    /// The scale of all timestamps and durations here, the same as `PrometheusQueryEvaluationSettings::time_scale`.
    UInt32 time_scale;

    NodeEvaluationRange query_range{};
    DurationType instant_selector_window{};
    DurationType default_subquery_step{};

    UnorderedMapWithMemoryTracking<const Node *, NodeEvaluationRange> map;
    UnorderedMapWithMemoryTracking<const Node *, NodeEvaluationRange> node_result_repeat_range_map;
};

}
