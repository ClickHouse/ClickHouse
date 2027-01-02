#include <Storages/TimeSeries/PrometheusQueryToSQL/applyFunctionPredictLinear.h>

#include <Core/DecimalFunctions.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/stepsInTimeSeriesRange.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/ConverterContext.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/NodeEvaluationRange.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/SelectQueryBuilder.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/checkArguments.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/dropMetricName.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/fixedAtModifier.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/getGridAggregateFunctionArguments.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/hasExactMetricNameMatcher.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/repeatExpressionResult.h>
#include <Storages/TimeSeries/timeSeriesTypesToAST.h>

#include <iterator>
#include <optional>


namespace DB::PrometheusQueryToSQL
{

namespace
{

/// How a fixed @ modifier or an offset shifts the prediction horizons: the horizon of the grid point `i` becomes
/// `horizon + (shift_at_start + i * step_in_seconds)`, where `shift_at_start` is the distance in seconds from the frozen
/// timestamp to the first grid point.
struct HorizonShift
{
    Float64 shift_at_start;
    Float64 step_in_seconds;
    size_t grid_size;
};

/// Calculates the predictions `intercept + slope * horizon` from the result of timeSeriesLinearRegressionToGrid.
ASTPtr makePredictions(ASTPtr && regression, GridAggregateFunctionScalarArgument && prediction_offset, const std::optional<HorizonShift> & horizon_shift)
{
    /// The result of timeSeriesLinearRegressionToGrid is the tuple `(intercept, slope)` for every grid point, so:
    /// arrayMap((r[, t][, i]) -> r.1 + r.2 * <horizon>, <regression>[, <horizons>][, range(<grid_size>)])
    /// where `t` is the horizon of the grid point if the horizons vary, and `i` is the index of the grid point if the
    /// horizons are shifted. NULLs (no fit in the window) pass through.
    Strings lambda_parameters{"r"};
    ASTs arrays{std::move(regression)};

    ASTPtr horizon;
    if (prediction_offset.is_constant)
    {
        horizon = std::move(prediction_offset.ast);
    }
    else
    {
        lambda_parameters.push_back("t");
        arrays.push_back(std::move(prediction_offset.ast));
        horizon = make_intrusive<ASTIdentifier>("t");
    }

    if (horizon_shift)
    {
        ASTPtr shift = make_intrusive<ASTLiteral>(horizon_shift->shift_at_start);
        if (horizon_shift->step_in_seconds != 0)
        {
            shift = makeASTFunction(
                "plus",
                std::move(shift),
                makeASTFunction("multiply", make_intrusive<ASTIdentifier>("i"), make_intrusive<ASTLiteral>(horizon_shift->step_in_seconds)));
            lambda_parameters.push_back("i");
            arrays.push_back(makeASTFunction("range", make_intrusive<ASTLiteral>(horizon_shift->grid_size)));
        }
        horizon = makeASTFunction("plus", std::move(horizon), std::move(shift));
    }

    ASTPtr prediction = makeASTFunction(
        "plus",
        makeASTFunction("tupleElement", make_intrusive<ASTIdentifier>("r"), make_intrusive<ASTLiteral>(1u)),
        makeASTFunction(
            "multiply",
            makeASTFunction("tupleElement", make_intrusive<ASTIdentifier>("r"), make_intrusive<ASTLiteral>(2u)),
            std::move(horizon)));

    ASTs array_map_arguments{makeASTLambda(lambda_parameters, std::move(prediction))};
    array_map_arguments.insert(array_map_arguments.end(), std::make_move_iterator(arrays.begin()), std::make_move_iterator(arrays.end()));
    return makeASTFunction("arrayMap", std::move(array_map_arguments));
}

}


bool isFunctionPredictLinear(std::string_view function_name)
{
    return function_name == "predict_linear";
}


SQLQueryPiece applyFunctionPredictLinear(
    const PrometheusQueryTree::Function * function_node, std::vector<SQLQueryPiece> && arguments, ConverterContext & context)
{
    checkNumberOfArguments(function_node, arguments, 2);
    checkArgumentType(function_node, arguments, 0, ResultType::RANGE_VECTOR, context);
    checkArgumentType(function_node, arguments, 1, ResultType::SCALAR, context);

    auto node_range = context.node_range_getter.getEvaluationRange(function_node);
    if (node_range.empty())
        return SQLQueryPiece{function_node, ResultType::INSTANT_VECTOR, StoreMethod::EMPTY};

    auto start_time = node_range.start_time;
    auto end_time = node_range.end_time;
    auto step = node_range.step;
    auto window = node_range.window;

    auto range_argument = std::move(arguments[0]);

    if (range_argument.store_method == StoreMethod::EMPTY)
        return SQLQueryPiece{function_node, ResultType::INSTANT_VECTOR, StoreMethod::EMPTY}; /// The range vector is empty, so is the result.

    /// The horizon goes last: it may register a scalar subquery, which is left unused if the result is found empty above.
    auto prediction_offset = getGridAggregateFunctionScalarArgument(std::move(arguments[1]), context);
    if (!prediction_offset.ast)
        return SQLQueryPiece{function_node, ResultType::INSTANT_VECTOR, StoreMethod::EMPTY};

    ASTs aggregate_function_arguments = getGridAggregateFunctionSampleArguments(range_argument, context);

    /// A fixed @ on the range vector freezes the sample window, and an offset shifts it back.
    const auto * fixed_at_node = getFixedAtModifier(range_argument);
    const auto aggregation_range = getRangeAggregationRange(range_argument, node_range, context);
    const size_t result_grid_size = stepsInTimeSeriesRange(start_time, end_time, step);

    /// A range vector made from a scalar has no `group` column. The result is still a vector grid with one series without
    /// tags, because the aggregate function returns NULL for a window without enough samples and only VECTOR_GRID can hold NULL.
    const bool from_scalar = (range_argument.store_method == StoreMethod::CONST_SCALAR)
        || (range_argument.store_method == StoreMethod::SINGLE_SCALAR) || (range_argument.store_method == StoreMethod::SCALAR_GRID);
    const bool can_fuse_drop_metric_name = ((range_argument.store_method == StoreMethod::SAMPLES)
            || (range_argument.store_method == StoreMethod::TIMESTAMP_AND_VALUE))
        && hasExactMetricNameMatcher(range_argument.node)
        && !parentAggregationRemovesMetricName(function_node);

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

    ASTPtr regression = addParametersToAggregateFunction(
        makeASTFunction("timeSeriesLinearRegressionToGrid", std::move(aggregate_function_arguments)),
        timeSeriesTimestampToAST(aggregation_range.start_time, context.result_timestamp_type),
        timeSeriesTimestampToAST(aggregation_range.end_time, context.result_timestamp_type),
        timeSeriesDurationToAST(aggregation_range.step, context.result_timestamp_type),
        timeSeriesDurationToAST(window, context.result_timestamp_type));

    std::optional<HorizonShift> horizon_shift;
    if (fixed_at_node)
    {
        /// The line fitted to the frozen window is the same at every step, so the single result of the aggregation
        /// is repeated over the grid.
        chassert(stepsInTimeSeriesRange(aggregation_range.start_time, aggregation_range.end_time, aggregation_range.step) == 1);
        regression = repeatFirstGridValue(std::move(regression), result_grid_size);

        /// A fixed @ freezes only the sample window, the prediction is still made from the evaluation time: PromQL evaluates
        /// `predict_linear` at every step even if all its arguments are fixed (see AtModifierUnsafeFunctions in Prometheus).
        /// The fit is linear, so predicting further ahead by the distance from the frozen timestamp to the step moves the
        /// origin there exactly.
        horizon_shift = HorizonShift{
            .shift_at_start = DecimalUtils::convertTo<Float64>(
                DurationType{start_time.value - aggregation_range.start_time.value}, context.result_timestamp_scale),
            .step_in_seconds = DecimalUtils::convertTo<Float64>(step, context.result_timestamp_scale),
            .grid_size = result_grid_size};
    }
    else if (aggregation_range.start_time != start_time)
    {
        /// An offset shifts only the sample window back, the prediction is still made from the evaluation time.
        horizon_shift = HorizonShift{
            .shift_at_start = DecimalUtils::convertTo<Float64>(
                DurationType{start_time.value - aggregation_range.start_time.value}, context.result_timestamp_scale),
            .step_in_seconds = 0,
            .grid_size = result_grid_size};
    }

    ASTPtr aggregate_values = makePredictions(std::move(regression), std::move(prediction_offset), horizon_shift);

    builder.select_list.push_back(std::move(aggregate_values));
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
        res.metric_name_count = MetricNameCount::ZERO;

    /// `predict_linear` always drops the metric name (PromQL: function outputs have no `__name__`). A scalar has no metric name.
    if (from_scalar)
        res.metric_name_count = MetricNameCount::ZERO;
    else if (res.metric_name_count != MetricNameCount::ZERO)
        res = dropMetricNameUnlessParentRemovesIt(std::move(res), context);

    return res;
}

}
