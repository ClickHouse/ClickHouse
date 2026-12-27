#include <Storages/TimeSeries/PrometheusQueryToSQL/fromQueryContextFunction.h>

#include <Core/DecimalFunctions.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/ConverterContext.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/checkArguments.h>


namespace DB::PrometheusQueryToSQL
{

SQLQueryPiece fromQueryContextFunction(
    const PrometheusQueryTree::Function * function_node, std::vector<SQLQueryPiece> && arguments, ConverterContext & context)
{
    const auto & function_name = function_node->function_name;
    chassert(isQueryContextFunction(function_name));

    checkNumberOfArguments(function_node, arguments, 0);

    const auto & node_range = context.node_range_getter.getEvaluationRange(function_node);
    if (node_range.empty())
        return SQLQueryPiece{function_node, ResultType::SCALAR, StoreMethod::EMPTY};

    /// The grid of the node isn't the outer query's: a subquery changes it, and a step-invariant subtree, even the whole query,
    /// is evaluated at its first step only.
    const auto & query_range = context.node_range_getter.getQueryRange();

    SQLQueryPiece res{function_node, ResultType::SCALAR, StoreMethod::CONST_SCALAR};
    res.start_time = node_range.start_time;
    res.end_time = node_range.end_time;
    res.step = node_range.step;

    if (function_name == "step")
    {
        /// As in Prometheus, a range query of one point has step 0, like an instant query.
        if (query_range.start_time == query_range.end_time)
            res.scalar_value = 0;
        else
            res.scalar_value = DecimalUtils::convertTo<Float64>(query_range.step, context.result_timestamp_scale);
    }
    else if (function_name == "range")
    {
        /// Subtract ticks before converting to seconds so modern timestamps keep small ranges precise.
        const Decimal128 duration{Int128(query_range.end_time.value) - Int128(query_range.start_time.value)};
        res.scalar_value = DecimalUtils::convertTo<Float64>(duration, context.result_timestamp_scale);
    }
    else if (function_name == "start")
    {
        res.scalar_value = DecimalUtils::convertTo<Float64>(query_range.start_time, context.result_timestamp_scale);
    }
    else if (function_name == "end")
    {
        res.scalar_value = DecimalUtils::convertTo<Float64>(query_range.end_time, context.result_timestamp_scale);
    }

    return res;
}

}
