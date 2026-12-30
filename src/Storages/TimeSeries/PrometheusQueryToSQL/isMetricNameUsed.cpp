#include <Storages/TimeSeries/PrometheusQueryToSQL/isMetricNameUsed.h>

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
}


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
