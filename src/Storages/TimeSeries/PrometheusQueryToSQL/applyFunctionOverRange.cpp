#include <Storages/TimeSeries/PrometheusQueryToSQL/applyFunctionOverRange.h>

#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/ConverterContext.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/NodeEvaluationRange.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/SelectQueryBuilder.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/checkArguments.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/dropMetricName.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/getGridAggregateFunctionArguments.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/fixedAtModifier.h>
#include <Storages/TimeSeries/timeSeriesTypesToAST.h>
#include <unordered_map>


namespace DB::PrometheusQueryToSQL
{

const FunctionOverRangeInfo * getFunctionOverRangeInfo(std::string_view function_name)
{
    static const std::unordered_map<std::string_view, FunctionOverRangeInfo> impl_map = {
        {"rate",
         {.ch_function_name = "timeSeriesRateToGrid", .rollup = RollupPolicy::Counter}},
        {"increase",
         {.ch_function_name = "timeSeriesIncreaseToGrid", .rollup = RollupPolicy::Counter}},
        {"irate",
         {.ch_function_name = "timeSeriesInstantRateToGrid", .rollup = RollupPolicy::Counter}},
        {"delta",
         {.ch_function_name = "timeSeriesDeltaToGrid"}},
        {"idelta",
         {.ch_function_name = "timeSeriesInstantDeltaToGrid"}},
        {"first_over_time",
         {.ch_function_name = "timeSeriesFirstToGrid", .rollup = RollupPolicy::PerStep, .drop_metric_name = false, .needs_cast_to_float64 = true}},
        {"ts_of_first_over_time",
         {.ch_function_name = "timeSeriesTimestampOfFirstToGrid", .rollup = RollupPolicy::PerStep, .needs_cast_to_float64 = true}},
        {"last_over_time",
         {.ch_function_name = "timeSeriesLastToGrid", .rollup = RollupPolicy::PerStep, .drop_metric_name = false, .needs_cast_to_float64 = true}},
        {"ts_of_last_over_time",
         {.ch_function_name = "timeSeriesTimestampOfLastToGrid", .rollup = RollupPolicy::PerStep, .needs_cast_to_float64 = true}},
        {"max_over_time",
         {.ch_function_name = "timeSeriesMaxToGrid", .rollup = RollupPolicy::PerStep, .needs_cast_to_float64 = true}},
        {"ts_of_max_over_time",
         {.ch_function_name = "timeSeriesTimestampOfMaxToGrid", .rollup = RollupPolicy::PerStep, .needs_cast_to_float64 = true}},
        {"min_over_time",
         {.ch_function_name = "timeSeriesMinToGrid", .rollup = RollupPolicy::PerStep, .needs_cast_to_float64 = true}},
        {"ts_of_min_over_time",
         {.ch_function_name = "timeSeriesTimestampOfMinToGrid", .rollup = RollupPolicy::PerStep, .needs_cast_to_float64 = true}},
        {"present_over_time",
         {.ch_function_name = "timeSeriesPresentToGrid", .rollup = RollupPolicy::PerStep, .needs_cast_to_float64 = true}},
        {"deriv",
         {.ch_function_name = "timeSeriesDerivToGrid"}},
        {"changes",
         {.ch_function_name = "timeSeriesChangesToGrid", .needs_cast_to_float64 = true}},
        {"resets",
         {.ch_function_name = "timeSeriesResetsToGrid", .needs_cast_to_float64 = true}},
        {"sum_over_time",
         {.ch_function_name = "timeSeriesSumToGrid", .rollup = RollupPolicy::PerStep}},
        {"avg_over_time",
         {.ch_function_name = "timeSeriesAvgToGrid", .rollup = RollupPolicy::PerStep}},
        {"count_over_time",
         {.ch_function_name = "timeSeriesCountToGrid", .rollup = RollupPolicy::PerStep, .needs_cast_to_float64 = true}},
        {"mad_over_time",
         {.ch_function_name = "timeSeriesMadToGrid", .rollup = RollupPolicy::PerStep}},
        {"stddev_over_time",
         {.ch_function_name = "timeSeriesStddevToGrid", .rollup = RollupPolicy::NonOverlappingWindows}},
        {"stdvar_over_time",
         {.ch_function_name = "timeSeriesStdvarToGrid", .rollup = RollupPolicy::NonOverlappingWindows}},
    };

    auto it = impl_map.find(function_name);
    return it == impl_map.end() ? nullptr : &it->second;
}


SQLQueryPiece applyFunctionOverRange(
    const PrometheusQueryTree::Function * function_node, std::vector<SQLQueryPiece> && arguments, ConverterContext & context)
{
    checkNumberOfArguments(function_node, arguments, 1);
    checkArgumentType(function_node, arguments, 0, ResultType::RANGE_VECTOR, context);

    return applyFunctionOverRange(function_node, function_node->function_name, std::move(arguments), context);
}


SQLQueryPiece applyFunctionOverRange(
    const Node * node,
    std::string_view function_name,
    std::vector<SQLQueryPiece> && arguments,
    ConverterContext & context,
    std::optional<bool> drop_metric_name)
{
    const auto * impl_info = getFunctionOverRangeInfo(function_name);
    chassert(impl_info);

    auto node_range = context.node_range_getter.getEvaluationRange(node);
    if (node_range.empty())
        return SQLQueryPiece{node, ResultType::INSTANT_VECTOR, StoreMethod::EMPTY};

    auto start_time = node_range.start_time;
    auto end_time = node_range.end_time;
    auto step = node_range.step;
    auto window = node_range.window;

    auto argument = std::move(arguments[0]);

    if (argument.store_method == StoreMethod::EMPTY)
        return SQLQueryPiece{node, ResultType::INSTANT_VECTOR, StoreMethod::EMPTY}; /// The range vector is empty, so is the result.

    ASTs aggregate_function_arguments = getGridAggregateFunctionSampleArguments(argument, context);

    const auto aggregation_range = getRangeAggregationRange(argument, node_range, context);

    /// A range vector made from a scalar has no `group` column. The result is still a vector grid with one series without
    /// tags, because the aggregate function returns NULL for a window without enough samples and only VECTOR_GRID can hold NULL.
    const bool from_scalar = (argument.store_method == StoreMethod::CONST_SCALAR)
        || (argument.store_method == StoreMethod::SINGLE_SCALAR) || (argument.store_method == StoreMethod::SCALAR_GRID);

    SelectQueryBuilder builder;

    if (from_scalar)
    {
        builder.select_list.push_back(timeSeriesNoTagsGroupToAST());
        builder.select_list.back()->setAlias(ColumnNames::Group);
    }
    else
    {
        builder.select_list.push_back(make_intrusive<ASTIdentifier>(ColumnNames::Group));
    }

    /// <aggregate_function>(<timestamps>, <values>) AS values
    ASTPtr aggregate_values = addParametersToAggregateFunction(
        makeASTFunction(impl_info->ch_function_name, std::move(aggregate_function_arguments)),
        timeSeriesTimestampToAST(aggregation_range.start_time, context.result_timestamp_type),
        timeSeriesTimestampToAST(aggregation_range.end_time, context.result_timestamp_type),
        timeSeriesDurationToAST(aggregation_range.step, context.result_timestamp_type),
        timeSeriesDurationToAST(window, context.result_timestamp_type));

    if (impl_info->needs_cast_to_float64)
    {
        /// CAST(<aggregate_function>(timestamp, value), 'Array(Nullable(Float64))')
        /// See `needs_cast_to_float64`; a timestamp becomes seconds since 1970-01-01 as in Prometheus. The cast does nothing
        /// for Float64 and is cheap anyway: the aggregated grid is much smaller than the raw data.
        aggregate_values = makeASTFunction("CAST", std::move(aggregate_values), make_intrusive<ASTLiteral>("Array(Nullable(Float64))"));
    }

    builder.select_list.push_back(std::move(aggregate_values));
    builder.select_list.back()->setAlias(ColumnNames::Values);

    if (!from_scalar)
        builder.group_by.push_back(make_intrusive<ASTIdentifier>(ColumnNames::Group));

    if (argument.select_query)
    {
        auto & subqueries = context.subqueries;
        subqueries.emplace_back(subqueries.size(), std::move(argument.select_query), SQLSubqueryType::TABLE);
        builder.from_table = subqueries.back().name;
    }

    SQLQueryPiece res = argument;
    res.node = node;
    res.scalar_value = {};

    res.select_query = builder.getSelectQuery();
    res.type = ResultType::INSTANT_VECTOR;
    res.store_method = StoreMethod::VECTOR_GRID;
    res.start_time = start_time;
    res.end_time = end_time;
    res.step = step;

    if (drop_metric_name.value_or(impl_info->drop_metric_name))
        res = dropMetricNameUnlessParentRemovesIt(std::move(res), context);

    return res;
}

}
