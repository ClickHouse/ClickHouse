#include <Storages/TimeSeries/PrometheusQueryToSQL/getStoredTags.h>

#include <Common/SipHash.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/ConverterContext.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/applyBinaryOperatorAnd.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/applyBinaryOperatorUnless.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/applyClampFunction.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/applyComparisonOperator.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/applyDateTimeFunction.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/applyFunction.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/applyFunctionOverRange.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/applyMathBinaryOperator.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/applyOneArgumentMathFunction.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/applyRoundFunction.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/fromSelector.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/transformGroupASTForAggregationOperator.h>
#include <algorithm>


namespace DB::PrometheusQueryToSQL
{

namespace
{
    using BinaryOperatorNode = PrometheusQueryTree::BinaryOperator;
    using FunctionNode = PrometheusQueryTree::Function;

    bool contains(const Strings & labels, std::string_view label)
    {
        return std::ranges::find(labels, label) != labels.end();
    }

    /// Returns the tags of the result of the aggregation operator applied to the selector, maybe through a function over range,
    /// for example `sum by (job) (m)` or `sum by (job) (rate(m[5m]))`. Returns nullopt if there is no such aggregation operator.
    std::optional<StoredTags> getTagsForAggregation(const Node * selector_node)
    {
        const Node * node = selector_node;
        while (node->parent && (node->parent->node_type == NodeType::Offset))
            node = node->parent;

        bool has_metric_name = true;
        if (selector_node->node_type == NodeType::RangeSelector)
        {
            node = node->parent;
            if (!node || (node->node_type != NodeType::Function))
                return {};
            const auto & function_name = static_cast<const FunctionNode *>(node)->function_name;
            if (!isLabelPreservingRangeFunction(function_name))
                return {};
            has_metric_name = functionOverRangeKeepsMetricName(function_name);
        }

        const auto * aggregation = getParentAggregationOperator(node);
        if (!aggregation)
            return {};

        StoredTags res;
        res.for_aggregation = true;
        res.keep = !aggregation->without;
        if (aggregation->by || aggregation->without)
            res.tags = aggregation->labels;
        if (aggregation->without)
            res.tags.push_back(kMetricName);
        else if (!has_metric_name)
            std::erase(res.tags, kMetricName);

        std::ranges::sort(res.tags);
        const auto duplicates = std::ranges::unique(res.tags);
        res.tags.erase(duplicates.begin(), duplicates.end());
        return res;
    }

    /// Whether the metric name of the time series of the selector can be returned by the query or can affect its result.
    /// The answer for a node not listed here is always `true`.
    bool isMetricNameUsed(const Node * selector_node)
    {
        for (const Node * node = selector_node; node->parent; node = node->parent)
        {
            const Node * parent = node->parent;
            switch (parent->node_type)
            {
                case NodeType::RangeSelector:
                case NodeType::Subquery:
                case NodeType::Offset:
                    break;

                case NodeType::Function:
                {
                    const auto & function_name = static_cast<const FunctionNode *>(parent)->function_name;
                    if (functionOverRangeKeepsMetricName(function_name))
                        break;
                    return !isLabelPreservingRangeFunction(function_name) && !isOneArgumentMathFunction(function_name)
                        && !isDateTimeFunction(function_name) && !isClampFunction(function_name) && !isRoundFunction(function_name);
                }

                case NodeType::BinaryOperator:
                {
                    const auto * binary_operator = static_cast<const BinaryOperatorNode *>(parent);
                    const auto & operator_name = binary_operator->operator_name;

                    if (contains(binary_operator->labels, kMetricName) || contains(binary_operator->extra_labels, kMetricName))
                        return true;

                    if (isMathBinaryOperator(operator_name) || (isComparisonOperator(operator_name) && binary_operator->bool_modifier))
                        return false;

                    const bool is_left = (node == binary_operator->getLeftArgument());
                    if (isBinaryOperatorAnd(operator_name) || isBinaryOperatorUnless(operator_name))
                    {
                        /// The right argument only filters the series of the left one.
                        if (!is_left)
                            return false;
                        break;
                    }

                    const auto * other_argument = is_left ? binary_operator->getRightArgument() : binary_operator->getLeftArgument();
                    if (isComparisonOperator(operator_name) && (other_argument->result_type == ResultType::SCALAR))
                        break;

                    return true;
                }

                case NodeType::AggregationOperator:
                {
                    const auto * aggregation = getParentAggregationOperator(node);
                    return !aggregation || aggregationOperatorKeepsMetricName(aggregation);
                }

                case NodeType::Scalar:
                case NodeType::StringLiteral:
                case NodeType::InstantSelector:
                case NodeType::UnaryOperator:
                    return true;
            }
        }
        return true;
    }
}


bool StoredTags::isStored(std::string_view tag_name) const
{
    return contains(tags, tag_name) == keep;
}


UInt64 StoredTags::getScope() const
{
    SipHash hash;
    hash.update(keep);
    for (const auto & tag : tags)
    {
        hash.update(tag.size());
        hash.update(tag);
    }
    return hash.get64();
}


std::optional<StoredTags> getStoredTags(const Node * selector_node, const ConverterContext & context)
{
    /// A table of an earlier version stores one sample per row, so the tags would be looked up for each sample.
    /// If the time series with the same tags can have different identifiers, the samples must be grouped by the tags.
    if (context.time_series_version < TimeSeriesVersion::MIN_WITH_BUCKETED_SAMPLES)
        return {};
    if (!context.has_deterministic_ids)
        return {};

    const auto * instant_selector = (selector_node->node_type == NodeType::RangeSelector)
        ? static_cast<const PrometheusQueryTree::RangeSelector *>(selector_node)->getInstantSelector()
        : static_cast<const PrometheusQueryTree::InstantSelector *>(selector_node);

    /// Series of multiple metrics can become the same series without the metric name, that must be detected.
    if (!selectsSingleMetric(instant_selector))
        return {};

    if (auto stored_tags = getTagsForAggregation(selector_node))
        return stored_tags;

    if (!isMetricNameUsed(selector_node))
        return StoredTags{.keep = false, .tags = {kMetricName}, .for_aggregation = false};

    return {};
}

}
