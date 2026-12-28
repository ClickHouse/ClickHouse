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

    /// Validate a query and calculate its grid without walking the tree or allocating per-node ranges.
    static NodeEvaluationRange calculateQueryRange(const PrometheusQueryTree & tree, const PrometheusQueryEvaluationSettings & settings);

    /// Returns the evaluation range for a specific node of a PrometheusQueryTree. For example, in the range query
    /// `max_over_time(abs(x @ 100)[300s:100s])` from 1000 to 2000 with step 100, it's 1000 to 2000 with step 100 for
    /// `max_over_time`, only 800 for the step-invariant `abs(x @ 100)`, the first step of the subquery (see `tryGetRepeatRange`),
    /// and only 100 for `x`.
    [[nodiscard]] const NodeEvaluationRange & getEvaluationRange(const Node * node) const;

    /// Returns the evaluation range of the whole query: 1000 to 2000 with step 100 in the example above.
    [[nodiscard]] const NodeEvaluationRange & getQueryRange() const { return query_range; }

    /// Returns the range the result of `node` is repeated over if `node` is the root of a step-invariant subtree, whose own
    /// range (see `getEvaluationRange`) is the first step only. Returns nullptr for other nodes. In the example above, it's
    /// 800 to 2000 with step 100 for `abs(x @ 100)`: the grid of the subquery, not of the query.
    [[nodiscard]] const NodeEvaluationRange * tryGetRepeatRange(const Node * node) const;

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

    UnorderedMapWithMemoryTracking<const Node *, NodeEvaluationRange> evaluation_ranges;
    UnorderedMapWithMemoryTracking<const Node *, NodeEvaluationRange> repeat_ranges;
};

}
