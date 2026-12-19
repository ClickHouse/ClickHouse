#pragma once

#include <Storages/TimeSeries/PrometheusQueryToSQL/SQLQueryPiece.h>


namespace DB::PrometheusQueryToSQL
{

/// Checks if the specified string is the name of the `integral` function.
inline bool isFunctionIntegral(std::string_view function_name) { return function_name == "integral"; }

/// Applies the `integral(v range-vector [, strategy scalar])` function: for each series it returns the area under
/// the samples in the range. Without a strategy the trapezoidal rule is used. The metric name is dropped.
SQLQueryPiece applyFunctionIntegral(
    const PrometheusQueryTree::Function * function_node, std::vector<SQLQueryPiece> && arguments, ConverterContext & context);

}
