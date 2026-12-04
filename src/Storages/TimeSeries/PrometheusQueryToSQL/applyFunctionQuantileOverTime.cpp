#include <Storages/TimeSeries/PrometheusQueryToSQL/applyFunctionQuantileOverTime.h>

#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/Prometheus/stepsInTimeSeriesRange.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/ConverterContext.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/NodeEvaluationRange.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/SelectQueryBuilder.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/checkArguments.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/fixedAtModifier.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/hasExactMetricNameMatcher.h>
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

    auto node_range = context.node_range_getter.get(function_node);
    if (node_range.empty())
        return SQLQueryPiece{function_node, ResultType::INSTANT_VECTOR, StoreMethod::EMPTY};

    auto start_time = node_range.start_time;
    auto end_time = node_range.end_time;
    auto step = node_range.step;
    auto window = node_range.window;

    auto range_argument = std::move(arguments[1]);

    /// The range vector or the quantile level is empty, so is the result. This is checked before the level is converted:
    /// the conversion may register a scalar subquery, which would be left unused in an empty result.
    if (range_argument.store_method == StoreMethod::EMPTY || arguments[0].store_method == StoreMethod::EMPTY)
        return SQLQueryPiece{function_node, ResultType::INSTANT_VECTOR, StoreMethod::EMPTY};

    ASTs aggregate_function_arguments = getGridAggregateFunctionSampleArguments(range_argument, context);

    checkNoTimeVaryingArgumentWithFixedAt(function_node, arguments[0], "quantile", range_argument, context);

    const auto aggregation_range = getRangeAggregationRange(range_argument, node_range, context);

    /// A range vector made from a scalar has no `group` column. The result is still a vector grid with one series without
    /// tags, because the aggregate function returns NULL for a window without enough samples and only VECTOR_GRID can hold NULL.
    const bool from_scalar = (range_argument.store_method == StoreMethod::CONST_SCALAR)
        || (range_argument.store_method == StoreMethod::SINGLE_SCALAR) || (range_argument.store_method == StoreMethod::SCALAR_GRID);
    const bool can_fuse_drop_metric_name = ((range_argument.store_method == StoreMethod::SAMPLES)
            || (range_argument.store_method == StoreMethod::TIMESTAMP_AND_VALUE))
        && hasExactMetricNameMatcher(range_argument.node);

    SelectQueryBuilder builder;

    if (range_argument.select_query)
    {
        auto & subqueries = context.subqueries;
        subqueries.emplace_back(subqueries.size(), std::move(range_argument.select_query), SQLSubqueryType::TABLE);
        builder.from_table = subqueries.back().name;
    }

    if (from_scalar)
    {
        builder.select_list.push_back(timeSeriesNoTagsGroupToAST());
        builder.select_list.back()->setAlias(ColumnNames::Group);
    }
    else
    {
        addGroupToSelectListAndGroupBy(builder, can_fuse_drop_metric_name);
    }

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
        timeSeriesDurationToAST(window, context.result_timestamp_type));

    /// With a constant level, a fixed @ on the range vector makes the whole call step-invariant in PromQL, so it is evaluated once.
    const auto * const fixed_at_node = getFixedAtModifier(range_argument);
    if (fixed_at_node)
        result_values = repeatFixedAtResultOverGrid(
            std::move(result_values), aggregation_range, stepsInTimeSeriesRange(start_time, end_time, step));

    builder.select_list.push_back(std::move(result_values));
    builder.select_list.back()->setAlias(ColumnNames::Values);

    SQLQueryPiece res = range_argument;
    res.store_method = StoreMethod::VECTOR_GRID;
    res.scalar_value = {};
    res.node = function_node;

    res.select_query = builder.getSelectQuery();
    res.type = ResultType::INSTANT_VECTOR;
    res.start_time = start_time;
    res.end_time = end_time;
    res.step = step;
    if (can_fuse_drop_metric_name)
        res.metric_name_dropped = true;

    /// `quantile_over_time` always drops the metric name (PromQL: function outputs have no `__name__`). A scalar has no metric name.
    if (from_scalar)
        res.metric_name_dropped = true;
    else if (!res.metric_name_dropped)
        res = dropMetricName(std::move(res), context);

    return res;
}

}
