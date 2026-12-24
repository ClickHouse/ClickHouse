#include <Storages/TimeSeries/PrometheusQueryToSQL/getSupportedFeatures.h>

#include <algorithm>

namespace DB::PrometheusQueryToSQL
{

std::vector<std::string_view> getSupportedFunctions()
{
    return {
        "abs", "absent", "absent_over_time", "acos", "acosh", "asin", "asinh", "atan", "atanh",
        "avg_over_time", "ceil", "changes", "clamp", "clamp_max", "clamp_min", "cos", "cosh",
        "count_over_time", "day_of_month", "day_of_week", "day_of_year", "days_in_month", "deg",
        "delta", "deriv", "double_exponential_smoothing", "end", "exp", "first_over_time", "floor",
        "histogram_quantile", "hour", "idelta", "increase", "integral", "irate", "label_join",
        "label_replace", "last_over_time", "ln", "log10", "log2", "mad_over_time", "max_of",
        "max_over_time", "min_of", "min_over_time", "minute", "month", "pi", "predict_linear",
        "present_over_time", "quantile_over_time", "rad", "range", "rate", "resets", "round", "scalar",
        "sgn", "sin", "sinh", "sort", "sort_by_label", "sort_by_label_desc", "sort_desc", "sqrt",
        "start", "stddev_over_time", "stdvar_over_time", "step", "sum_over_time", "tan", "tanh", "time",
        "timestamp", "ts_of_first_over_time", "ts_of_last_over_time", "ts_of_max_over_time",
        "ts_of_min_over_time", "vector", "year",
    };
}

std::vector<std::string_view> getSupportedSyntaxFeatures()
{
    return {
        "at_modifier", "bool", "by", "group_left", "group_right", "ignoring", "negative_offset",
        "offset", "on", "per_query_lookback_delta", "subqueries", "without",
    };
}

std::vector<std::string_view> getSupportedAggregationOperators()
{
    return {
        "avg", "bottomk", "count", "count_values", "group", "limitk", "max", "min", "quantile",
        "stddev", "stdvar", "sum", "topk",
    };
}

std::vector<std::string_view> getSupportedUnaryOperators()
{
    return {
        "+", "-",
    };
}

std::vector<std::string_view> getSupportedBinaryOperators()
{
    return {
        "!=", "%", "*", "+", "-", "/", "<", "<=", "==", ">", ">=", "^", "and", "atan2", "or", "unless",
    };
}

std::vector<std::string_view> getSupportedOperators()
{
    auto operators = getSupportedAggregationOperators();
    const auto unary_operators = getSupportedUnaryOperators();
    const auto binary_operators = getSupportedBinaryOperators();

    operators.insert(operators.end(), unary_operators.begin(), unary_operators.end());
    operators.insert(operators.end(), binary_operators.begin(), binary_operators.end());
    operators.insert(operators.end(), {"=~", "!~", "@"});

    std::sort(operators.begin(), operators.end());
    operators.erase(std::unique(operators.begin(), operators.end()), operators.end());
    return operators;
}

}
