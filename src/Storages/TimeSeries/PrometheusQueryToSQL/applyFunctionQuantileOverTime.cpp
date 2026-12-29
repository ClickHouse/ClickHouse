#include <Storages/TimeSeries/PrometheusQueryToSQL/applyFunctionQuantileOverTime.h>

#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTFunction.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/ConverterContext.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/NodeEvaluationRange.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/aggregateRangeVector.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/checkArguments.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/fixedAtModifier.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/dropMetricName.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/getGridAggregateFunctionArguments.h>
#include <Storages/TimeSeries/timeSeriesTypesToAST.h>


namespace DB::PrometheusQueryToSQL
{

bool isFunctionQuantileOverTime(std::string_view function_name)
{
    return function_name == "quantile_over_time";
}


SQLQueryPiece applyFunctionQuantileOverTime(
    const PrometheusQueryTree::Function * function_node, std::vector<SQLQueryPiece> && arguments, ConverterContext & context)
{
    checkNumberOfArguments(function_node, arguments, 2);
    checkArgumentType(function_node, arguments, 0, ResultType::SCALAR, context);
    checkArgumentType(function_node, arguments, 1, ResultType::RANGE_VECTOR, context);

    auto node_range = context.node_range_getter.getEvaluationRange(function_node);
    if (node_range.empty())
        return SQLQueryPiece{function_node, ResultType::INSTANT_VECTOR, StoreMethod::EMPTY};

    auto range_argument = std::move(arguments[1]);

    /// The range vector or the quantile level is empty, so is the result. This is checked before the level is converted:
    /// the conversion may register a scalar subquery, which would be left unused in an empty result.
    if (range_argument.store_method == StoreMethod::EMPTY || arguments[0].store_method == StoreMethod::EMPTY)
        return SQLQueryPiece{function_node, ResultType::INSTANT_VECTOR, StoreMethod::EMPTY};

    ASTs aggregate_function_arguments = getGridAggregateFunctionSampleArguments(range_argument, context);

    checkNoTimeVaryingArgumentWithFixedAt(function_node, arguments[0], "quantile", range_argument, context);

    const auto aggregation_range = getRangeAggregationRange(range_argument, node_range, context);

    /// timeSeriesQuantileToGrid(<start_timestamp>, <end_timestamp>, <step>, <staleness_window>)(<timestamps>, <values>, <phi>) AS values
    /// For each grid point it returns the phi-quantile of the values inside that window (NULL if the window is empty),
    /// with the Prometheus edge cases of `phi` (below 0 gives -Inf, above 1 gives +Inf, NaN gives NaN).
    /// `phi` is either one number or, for a quantile level varying with the evaluation time, an array with one number per
    /// grid point.
    aggregate_function_arguments.push_back(getGridAggregateFunctionScalarArgument(std::move(arguments[0]), context).ast);
    ASTPtr result_values = addParametersToAggregateFunction(
        makeASTFunction("timeSeriesQuantileToGrid", std::move(aggregate_function_arguments)),
        timeSeriesTimestampToAST(aggregation_range.start_time, context.result_timestamp_type),
        timeSeriesTimestampToAST(aggregation_range.end_time, context.result_timestamp_type),
        timeSeriesDurationToAST(aggregation_range.step, context.result_timestamp_type),
        timeSeriesDurationToAST(node_range.window, context.result_timestamp_type));

    auto res = aggregateRangeVector(function_node, std::move(range_argument), std::move(result_values), node_range, context);

    /// `quantile_over_time` always drops the metric name (PromQL: function outputs have no `__name__`).
    return dropMetricNameUnlessParentRemovesIt(std::move(res), context);
}

}
