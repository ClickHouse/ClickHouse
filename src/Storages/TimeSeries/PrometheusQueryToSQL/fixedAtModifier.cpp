#include <Storages/TimeSeries/PrometheusQueryToSQL/fixedAtModifier.h>

#include <Common/Exception.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/ConverterContext.h>
#include <base/defines.h>


namespace DB::ErrorCodes
{
    extern const int NOT_IMPLEMENTED;
}


namespace DB::PrometheusQueryToSQL
{

const PrometheusQueryTree::Offset * getFixedAtModifier(const SQLQueryPiece & argument)
{
    if (argument.type != ResultType::RANGE_VECTOR || !argument.node || argument.node->node_type != NodeType::Offset)
        return nullptr;

    const auto * offset_node = static_cast<const PrometheusQueryTree::Offset *>(argument.node);
    return offset_node->hasAtModifier() ? offset_node : nullptr;
}


void checkNoTimeVaryingArgumentWithFixedAt(
    const PrometheusQueryTree::Node * function_node,
    const SQLQueryPiece & scalar_argument,
    std::string_view scalar_argument_description,
    const SQLQueryPiece & range_argument,
    const ConverterContext & context)
{
    /// A fixed @ freezes the samples but not such an argument, so PromQL still evaluates per step, while a
    /// `timeSeries*ToGrid` aggregate function derives its window from each grid point and cannot apply one frozen
    /// window with a value per grid point.
    /// Only a scalar grid has a value per grid point.
    const bool is_time_varying = (scalar_argument.store_method == StoreMethod::SCALAR_GRID);
    if (is_time_varying && getFixedAtModifier(range_argument))
    {
        throw Exception(
            ErrorCodes::NOT_IMPLEMENTED,
            "{} does not support a time-varying {} together with a fixed @ modifier on the range vector {}",
            function_node->getTypeAndName(),
            scalar_argument_description,
            getPromQLText(range_argument, context));
    }
}


NodeEvaluationRange getRangeAggregationRange(
    const SQLQueryPiece & range_argument, const NodeEvaluationRange & node_range, ConverterContext & context)
{
    if (range_argument.type != ResultType::RANGE_VECTOR || !range_argument.node || range_argument.node->node_type != NodeType::Offset)
        return node_range;

    /// The range function aggregates on the evaluation range of the expression under the offset node, that is where
    /// its samples are: the function's own grid shifted back by an offset, or the single point of a fixed @ timestamp.
    const auto * offset_node = static_cast<const PrometheusQueryTree::Offset *>(range_argument.node);
    NodeEvaluationRange aggregation_range = context.node_range_getter.getEvaluationRange(offset_node->getExpression());
    aggregation_range.window = node_range.window;
    chassert(!offset_node->hasAtModifier() || aggregation_range.start_time == aggregation_range.end_time);
    return aggregation_range;
}

}
