#include <Storages/TimeSeries/PrometheusQueryToSQL/findMetricsWithUsedName.h>

#include <Common/checkStackSize.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/applyAggregationOperatorCountValues.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/applyBinaryOperatorAnd.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/applyBinaryOperatorUnless.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/applyClampFunction.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/applyComparisonOperator.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/applyDateTimeFunction.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/applyFunctionAbsent.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/applyFunctionDoubleExponentialSmoothing.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/applyFunctionIntegral.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/applyFunctionOverRange.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/applyFunctionPredictLinear.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/applyFunctionQuantileOverTime.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/applyFunctionScalar.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/applyFunctionSort.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/applyFunctionTimestamp.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/applyHistogramQuantile.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/applyLabelManipulationFunction.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/applyMathBinaryOperator.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/applyOneArgumentMathFunction.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/applyRoundFunction.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/transformGroupASTForAggregationOperator.h>
#include <algorithm>


namespace DB::PrometheusQueryToSQL
{

namespace
{
    /// Whether the function removes the metric name from its result and doesn't use it otherwise.
    bool functionRemovesMetricName(std::string_view function_name)
    {
        return (isFunctionOverRange(function_name) && !functionOverRangeKeepsMetricName(function_name))
            || isFunctionQuantileOverTime(function_name) || isFunctionPredictLinear(function_name)
            || isFunctionDoubleExponentialSmoothing(function_name) || isFunctionIntegral(function_name)
            || isOneArgumentMathFunction(function_name) || isDateTimeFunction(function_name) || isClampFunction(function_name)
            || isRoundFunction(function_name) || isFunctionTimestamp(function_name) || isHistogramQuantile(function_name)
            || isFunctionScalar(function_name) || isFunctionAbsent(function_name);
    }

    /// Whether the function returns the series of its argument with the metric name and doesn't read the name itself.
    bool functionKeepsMetricName(const PrometheusQueryTree::Function * function)
    {
        const auto & function_name = function->function_name;
        if (functionOverRangeKeepsMetricName(function_name) || isFunctionSort(function_name))
            return true;

        /// `label_replace` and `label_join` use only the labels listed in their arguments.
        return isLabelManipulationFunction(function_name)
            && std::ranges::none_of(function->getArguments(), [](const Node * argument)
            {
                return (argument->node_type == NodeType::StringLiteral)
                    && (static_cast<const PrometheusQueryTree::StringLiteral *>(argument)->string == kMetricName);
            });
    }

    bool isUsedByBinaryOperator(const PrometheusQueryTree::BinaryOperator * binary_operator, const Node * argument, bool is_used_in_result)
    {
        const bool labels_have_metric_name = std::ranges::contains(binary_operator->labels, kMetricName);

        /// The series are matched by the metric name only if `on(...)` lists it.
        if (binary_operator->on && labels_have_metric_name)
            return true;

        const auto & operator_name = binary_operator->operator_name;
        const auto * left = binary_operator->getLeftArgument();
        const auto * right = binary_operator->getRightArgument();

        /// The right argument only filters the series of the left one.
        if (isBinaryOperatorAnd(operator_name) || isBinaryOperatorUnless(operator_name))
            return (argument == left) && is_used_in_result;

        /// `or` merges the series of its arguments which have equal labels.
        const bool is_comparison = isComparisonOperator(operator_name);
        if (!is_comparison && !isMathBinaryOperator(operator_name))
            return true;

        /// `group_left(__name__)` and `group_right(__name__)` take the metric name from the side "one".
        if (std::ranges::contains(binary_operator->extra_labels, kMetricName))
            return (argument == (binary_operator->group_left ? right : left)) && is_used_in_result;

        if (!is_comparison || binary_operator->bool_modifier)
            return false;

        /// A comparison with a scalar only filters the series.
        if ((left->result_type == ResultType::SCALAR) || (right->result_type == ResultType::SCALAR))
            return is_used_in_result;

        /// The result of a one-to-one match has only the labels of `on(...)`, or no labels of `ignoring(...)`.
        const bool is_one_to_one = !binary_operator->group_left && !binary_operator->group_right;
        if (is_one_to_one && (binary_operator->on || labels_have_metric_name))
            return false;

        /// Otherwise the result has the series of the side "many", or of the left side if the match is one-to-one.
        return (argument == (binary_operator->group_right ? right : left)) && is_used_in_result;
    }

    /// Whether the metric name of an argument of the node is used: by the node itself or, if the result of the node keeps it,
    /// above the node (`is_used_in_result`). Returns `true` if it's not known.
    bool isUsedInArgument(const Node * node, const Node * argument, bool is_used_in_result)
    {
        switch (node->node_type)
        {
            case NodeType::RangeSelector:
            case NodeType::Subquery:
            case NodeType::Offset:
                return is_used_in_result;

            case NodeType::Function:
            {
                const auto * function = static_cast<const PrometheusQueryTree::Function *>(node);
                if (functionKeepsMetricName(function))
                    return is_used_in_result;
                return !functionRemovesMetricName(function->function_name);
            }

            case NodeType::UnaryOperator:
                /// "-" removes the metric name, "+" keeps it.
                return (static_cast<const PrometheusQueryTree::UnaryOperator *>(node)->operator_name != "-") && is_used_in_result;

            case NodeType::BinaryOperator:
                return isUsedByBinaryOperator(static_cast<const PrometheusQueryTree::BinaryOperator *>(node), argument, is_used_in_result);

            case NodeType::AggregationOperator:
            {
                const auto * aggregation = static_cast<const PrometheusQueryTree::AggregationOperator *>(node);
                const auto & operator_name = aggregation->operator_name;
                /// They return series of the argument as they are. `limitk` does too, but it chooses them by a hash of all the labels.
                if ((operator_name == "topk") || (operator_name == "bottomk"))
                    return is_used_in_result;
                if (isAggregationOperatorCountValues(operator_name))
                    return aggregationOperatorKeepsMetricName(aggregation);
                return !aggregationOperatorRemovesMetricName(aggregation);
            }

            default:
                return true;
        }
    }

    void visit(const Node * node, bool is_used, UnorderedSetWithMemoryTracking<String> & metrics)
    {
        checkStackSize();

        if (is_used && (node->node_type == NodeType::InstantSelector))
        {
            if (String metric_name = getExactMetricName(static_cast<const PrometheusQueryTree::InstantSelector *>(node)); !metric_name.empty())
                metrics.insert(std::move(metric_name));
        }

        for (const auto * child : node->children)
            visit(child, isUsedInArgument(node, child, is_used), metrics);
    }
}


String getExactMetricName(const PrometheusQueryTree::InstantSelector * instant_selector_node)
{
    for (const auto & matcher : instant_selector_node->matchers)
    {
        if ((matcher.label_name == kMetricName) && (matcher.matcher_type == PrometheusQueryTree::MatcherType::EQ)
            && !matcher.label_value.empty())
            return matcher.label_value;
    }
    return {};
}


UnorderedSetWithMemoryTracking<String> findMetricsWithUsedName(const PrometheusQueryTree & promql_tree)
{
    UnorderedSetWithMemoryTracking<String> metrics;
    visit(promql_tree.getRoot(), /* is_used = */ true, metrics);
    return metrics;
}

}
