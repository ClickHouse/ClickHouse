#include <Storages/TimeSeries/PrometheusQueryToSQL/tryExtractRollup.h>

#include <Common/ProfileEvents.h>
#include <Storages/TimeSeries/PrometheusQueryEvaluationSettings.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/NodeEvaluationRange.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/applyFunctionOverRange.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/applyFunctionQuantileOverTime.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/applyMathBinaryOperator.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/applyOneArgumentAggregationOperator.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/transformGroupASTForAggregationOperator.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/tryGetInstantSelector.h>
#include <algorithm>
#include <limits>


namespace ProfileEvents
{
    extern const Event TimeSeriesRollupCacheShortRangeBypasses;
}


namespace DB::PrometheusQueryToSQL
{

bool RollupMatch::canReadAhead() const
{
    /// Extra timestamps could expose duplicate labels in a multi-metric selector.
    return is_unaggregated_counter && selectsSingleMetric(*selector->getInstantSelector());
}


std::optional<TimeSeriesRollupGrid> RollupMatch::getGrid(const NodeEvaluationRange & range, Int128 cutoff, bool is_subquery) const
{
    const Int64 start = range.start_time.value;
    const Int64 step = range.step.value;
    const Int128 span = Int128(range.end_time.value) - start;
    if (step <= 0 || span < step || span > std::numeric_limits<Int64>::max())
        return {};

    const Int64 steps = static_cast<Int64>(span) / step;
    const Int64 end = start + steps * step;
    const Int128 deadline = cutoff - step;
    /// A negative index means the whole grid is recent. Never form a timestamp before `start`.
    Int64 last_stable_step = steps;
    if (deadline < end)
        last_stable_step = deadline < start ? -1 : static_cast<Int64>((deadline - start) / step);

    /// Keep a counter in the parent query when the uncached tail and its lookback cover at least half the input.
    if (is_subquery && is_unaggregated_counter && deadline < end)
    {
        const Int128 window = selector->range.value;
        const Int64 first_recent = start + (last_stable_step + 1) * step;
        if (2 * (end - first_recent + window) >= end - start + window)
        {
            ProfileEvents::increment(ProfileEvents::TimeSeriesRollupCacheShortRangeBypasses);
            return {};
        }
    }
    if (last_stable_step < 0)
        return {};
    return TimeSeriesRollupGrid{start, step, static_cast<size_t>(steps) + 1, start + last_stable_step * step, deadline};
}


std::optional<RollupMatch> tryMatchRollup(const Node & node, DurationType step)
{
    const Node * argument = &node;
    const PrometheusQueryTree::AggregationOperator * aggregation = nullptr;
    if (node.node_type == NodeType::AggregationOperator)
    {
        aggregation = static_cast<const PrometheusQueryTree::AggregationOperator *>(&node);
        if (!canRollupAggregation(*aggregation))
            return {};
        argument = aggregation->getArguments().front();
    }
    if (argument->node_type != NodeType::Function)
        return {};

    const auto & function = static_cast<const PrometheusQueryTree::Function &>(*argument);
    const auto & args = function.getArguments();
    if (args.empty() || args.back()->node_type != NodeType::RangeSelector)
        return {};

    const auto * selector = static_cast<const PrometheusQueryTree::RangeSelector *>(args.back());
    const bool group_by_name = aggregation && aggregationOperatorKeepsMetricName(aggregation);

    /// These two functions have their own translators outside `applyFunctionOverRange`.
    const auto & name = function.function_name;
    if (isFunctionQuantileOverTime(name))
    {
        if (args.size() != 2 || args.front()->node_type != NodeType::Scalar)
            return {};
        return RollupMatch{selector, group_by_name, false};
    }
    if (args.size() != 1)
        return {};
    if (name == "absent_over_time")
        return RollupMatch{selector, group_by_name, false};

    const auto * info = getFunctionOverRangeInfo(name);
    if (!info || info->rollup == RollupPolicy::Disabled)
        return {};

    /// Shifting overlapping windows can change the order in which centered moments are combined.
    if (info->rollup == RollupPolicy::NonOverlappingWindows && selector->range > step)
        return {};

    return RollupMatch{
        .selector = selector,
        .keeps_metric_name = aggregation ? group_by_name : !info->drop_metric_name,
        .is_unaggregated_counter = !aggregation && info->rollup == RollupPolicy::Counter,
    };
}


std::shared_ptr<const PrometheusQueryTree> RollupExpression::getQueryTree(const std::shared_ptr<const PrometheusQueryTree> & original) const
{
    if (root == original->getRoot())
        return original;

    VectorWithMemoryTracking<std::unique_ptr<Node>> nodes;
    const auto * cloned_root = root->clone(nodes);
    return std::make_shared<PrometheusQueryTree>(std::move(nodes), cloned_root, original->getTimeScale());
}


std::optional<RollupExpression> tryExtractRollup(const PrometheusQueryTree & tree, const PrometheusQueryEvaluationSettings & evaluation)
{
    const auto * node = tree.getRoot();
    if (!node || evaluation.mode != PrometheusQueryEvaluationMode::QUERY_RANGE || !evaluation.step)
        return {};

    VectorWithMemoryTracking<RollupExpression::ScalarOperation> operations;
    while (node->node_type == NodeType::BinaryOperator || node->node_type == NodeType::UnaryOperator)
    {
        if (node->node_type == NodeType::UnaryOperator)
        {
            const auto & op = static_cast<const PrometheusQueryTree::UnaryOperator &>(*node);
            if (op.operator_name == "-")
                operations.push_back({op.operator_name, std::nullopt});
            else if (op.operator_name != "+")
                return {};
            node = op.getArgument();
            continue;
        }

        const auto & op = static_cast<const PrometheusQueryTree::BinaryOperator &>(*node);
        if (!isMathBinaryOperator(op.operator_name) || op.hasModifiers())
            return {};

        const bool scalar_left = op.getLeftArgument()->result_type == ResultType::SCALAR;
        const auto * constant = scalar_left ? op.getLeftArgument() : op.getRightArgument();
        node = scalar_left ? op.getRightArgument() : op.getLeftArgument();
        if (node->result_type != ResultType::INSTANT_VECTOR)
            return {};
        auto value = tryGetConstantScalar(*constant);
        if (!value)
            return {};
        operations.push_back({op.operator_name, *value, scalar_left});
    }

    const auto rollup = tryMatchRollup(*node, *evaluation.step);
    if (!rollup)
        return {};
    std::ranges::reverse(operations);
    return RollupExpression{node, *rollup, std::move(operations)};
}

}
