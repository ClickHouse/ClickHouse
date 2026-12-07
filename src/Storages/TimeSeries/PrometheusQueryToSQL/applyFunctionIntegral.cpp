#include <Storages/TimeSeries/PrometheusQueryToSQL/applyFunctionIntegral.h>

#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/Prometheus/stepsInTimeSeriesRange.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/ConverterContext.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/NodeEvaluationRange.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/SelectQueryBuilder.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/checkArguments.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/dropMetricName.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/fixedAtModifier.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/getGridAggregateFunctionArguments.h>
#include <Storages/TimeSeries/timeSeriesTypesToAST.h>


namespace DB::PrometheusQueryToSQL
{

namespace
{
    /// The strategy of a query that gives none: the trapezoidal one, see `Strategy` of `timeSeriesIntegralToGrid`.
    constexpr Float64 DEFAULT_STRATEGY = 2;
}

SQLQueryPiece applyFunctionIntegral(
    const PrometheusQueryTree::Function * function_node, std::vector<SQLQueryPiece> && arguments, ConverterContext & context)
{
    checkNumberOfArgumentsBetween(function_node, arguments, 1, 2);
    checkArgumentType(function_node, arguments, 0, ResultType::RANGE_VECTOR, context);
    if (arguments.size() == 2)
        checkArgumentType(function_node, arguments, 1, ResultType::SCALAR, context);

    auto node_range = context.node_range_getter.get(function_node);
    if (node_range.empty())
        return SQLQueryPiece{function_node, ResultType::INSTANT_VECTOR, StoreMethod::EMPTY};

    auto range_argument = std::move(arguments[0]);

    std::optional<SQLQueryPiece> strategy_argument;
    if (arguments.size() == 2)
        strategy_argument = std::move(arguments[1]);

    /// The range vector or the strategy is empty, so is the result. The check comes before the strategy is converted:
    /// the conversion may register a scalar subquery, which would be left unused.
    if (range_argument.store_method == StoreMethod::EMPTY || (strategy_argument && strategy_argument->store_method == StoreMethod::EMPTY))
        return SQLQueryPiece{function_node, ResultType::INSTANT_VECTOR, StoreMethod::EMPTY};

    if (strategy_argument)
        checkNoTimeVaryingArgumentWithFixedAt(function_node, *strategy_argument, "strategy", range_argument, context);

    /// A range vector made from a scalar has no `group` column. The result is still a vector grid with one series without
    /// tags, because a window without samples has no value and only a vector grid can hold a missing value.
    const bool from_scalar = (range_argument.store_method == StoreMethod::CONST_SCALAR)
        || (range_argument.store_method == StoreMethod::SINGLE_SCALAR) || (range_argument.store_method == StoreMethod::SCALAR_GRID);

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

    /// timeSeriesIntegralToGrid(<start_timestamp>, <end_timestamp>, <step>, <staleness_window>)(<timestamps>, <values>, <strategy>) AS values
    ASTs aggregate_function_arguments = getGridAggregateFunctionSampleArguments(range_argument, context);
    if (strategy_argument)
    {
        auto strategy = getGridAggregateFunctionScalarArgument(std::move(*strategy_argument), context);
        aggregate_function_arguments.push_back(std::move(strategy.ast));
    }
    else
    {
        aggregate_function_arguments.push_back(make_intrusive<ASTLiteral>(DEFAULT_STRATEGY));
    }

    const auto aggregation_range = getRangeAggregationRange(range_argument, node_range, context);
    ASTPtr result_values = addParametersToAggregateFunction(
        makeASTFunction("timeSeriesIntegralToGrid", std::move(aggregate_function_arguments)),
        timeSeriesTimestampToAST(aggregation_range.start_time, context.result_timestamp_type),
        timeSeriesTimestampToAST(aggregation_range.end_time, context.result_timestamp_type),
        timeSeriesDurationToAST(aggregation_range.step, context.result_timestamp_type),
        timeSeriesDurationToAST(node_range.window, context.result_timestamp_type));

    /// With a constant strategy, a fixed @ on the range vector makes the whole call step-invariant in PromQL, so it is evaluated once.
    const auto * const fixed_at_node = getFixedAtModifier(range_argument);
    if (fixed_at_node)
        result_values = repeatFixedAtResultOverGrid(
            std::move(result_values), aggregation_range, stepsInTimeSeriesRange(node_range.start_time, node_range.end_time, node_range.step));

    builder.select_list.push_back(std::move(result_values));
    builder.select_list.back()->setAlias(ColumnNames::Values);

    if (!from_scalar)
        builder.group_by.push_back(make_intrusive<ASTIdentifier>(ColumnNames::Group));

    if (range_argument.select_query)
    {
        auto & subqueries = context.subqueries;
        subqueries.emplace_back(subqueries.size(), std::move(range_argument.select_query), SQLSubqueryType::TABLE);
        builder.from_table = subqueries.back().name;
    }

    SQLQueryPiece res = range_argument;
    res.store_method = StoreMethod::VECTOR_GRID;
    res.scalar_value = {};
    res.node = function_node;

    res.select_query = builder.getSelectQuery();
    res.type = ResultType::INSTANT_VECTOR;
    res.start_time = node_range.start_time;
    res.end_time = node_range.end_time;
    res.step = node_range.step;

    /// A range vector made from a scalar has no metric name to drop.
    if (from_scalar)
        res.metric_name_dropped = true;
    else
        res = dropMetricName(std::move(res), context);

    return res;
}

}
