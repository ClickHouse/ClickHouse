#include <Storages/TimeSeries/PrometheusQueryToSQL/applyFunctionDoubleExponentialSmoothing.h>

#include <Parsers/ASTFunction.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/ConverterContext.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/NodeEvaluationRange.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/aggregateRangeVector.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/checkArguments.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/dropMetricName.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/fixedAtModifier.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/getGridAggregateFunctionArguments.h>
#include <Storages/TimeSeries/timeSeriesTypesToAST.h>


namespace DB::PrometheusQueryToSQL
{

SQLQueryPiece applyFunctionDoubleExponentialSmoothing(
    const PrometheusQueryTree::Function * function_node, std::vector<SQLQueryPiece> && arguments, ConverterContext & context)
{
    checkNumberOfArguments(function_node, arguments, 3);
    checkArgumentType(function_node, arguments, 0, ResultType::RANGE_VECTOR, context);
    checkArgumentType(function_node, arguments, 1, ResultType::SCALAR, context);
    checkArgumentType(function_node, arguments, 2, ResultType::SCALAR, context);

    auto node_range = context.node_range_getter.getEvaluationRange(function_node);
    if (node_range.empty())
        return SQLQueryPiece{function_node, ResultType::INSTANT_VECTOR, StoreMethod::EMPTY};

    auto range_argument = std::move(arguments[0]);
    auto smoothing_factor_argument = std::move(arguments[1]);
    auto trend_factor_argument = std::move(arguments[2]);

    /// The range vector or a factor is empty, so is the result. Both factors are checked before either is converted:
    /// the conversion may register a scalar subquery, which would be left unused if the other factor were empty.
    if (range_argument.store_method == StoreMethod::EMPTY || smoothing_factor_argument.store_method == StoreMethod::EMPTY
        || trend_factor_argument.store_method == StoreMethod::EMPTY)
        return SQLQueryPiece{function_node, ResultType::INSTANT_VECTOR, StoreMethod::EMPTY};

    checkNoTimeVaryingArgumentWithFixedAt(function_node, smoothing_factor_argument, "smoothing factor", range_argument, context);
    checkNoTimeVaryingArgumentWithFixedAt(function_node, trend_factor_argument, "trend factor", range_argument, context);

    /// timeSeriesDoubleExponentialSmoothingToGrid(<start_timestamp>, <end_timestamp>, <step>, <staleness_window>)(<timestamps>, <values>, <smoothing_factor>, <trend_factor>) AS values
    /// For each grid point it returns the last smoothed value of the window (NULL if the window has fewer than two samples).
    /// Each factor is either one number or, for a factor varying with the evaluation time, an array with one number per
    /// grid point.
    ASTs aggregate_function_arguments = getGridAggregateFunctionSampleArguments(range_argument, context);
    auto smoothing_factor = getGridAggregateFunctionScalarArgument(std::move(smoothing_factor_argument), context);
    auto trend_factor = getGridAggregateFunctionScalarArgument(std::move(trend_factor_argument), context);
    aggregate_function_arguments.push_back(std::move(smoothing_factor.ast));
    aggregate_function_arguments.push_back(std::move(trend_factor.ast));

    const auto aggregation_range = getRangeAggregationRange(range_argument, node_range, context);
    ASTPtr result_values = addParametersToAggregateFunction(
        makeASTFunction("timeSeriesDoubleExponentialSmoothingToGrid", std::move(aggregate_function_arguments)),
        timeSeriesTimestampToAST(aggregation_range.start_time, context.result_timestamp_type),
        timeSeriesTimestampToAST(aggregation_range.end_time, context.result_timestamp_type),
        timeSeriesDurationToAST(aggregation_range.step, context.result_timestamp_type),
        timeSeriesDurationToAST(node_range.window, context.result_timestamp_type));

    auto res = aggregateRangeVector(function_node, std::move(range_argument), std::move(result_values), node_range, context);

    /// `double_exponential_smoothing` always drops the metric name (PromQL: function outputs have no `__name__`).
    return dropMetricNameUnlessParentRemovesIt(std::move(res), context);
}

}
