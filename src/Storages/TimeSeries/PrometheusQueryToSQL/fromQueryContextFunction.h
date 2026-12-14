#pragma once

#include <algorithm>
#include <Storages/TimeSeries/PrometheusQueryToSQL/SQLQueryPiece.h>

namespace DB::PrometheusQueryToSQL
{

/// Returns true if a function is query context.
inline bool isQueryContextFunction(std::string_view function_name)
{
    static constexpr std::string_view query_context_functions[] = {
        "step",
        "range",
        "start",
        "end",
    };
    return std::ranges::contains(query_context_functions, function_name);
}

/// Returns a scalar from the outer query's evaluation context.
SQLQueryPiece fromQueryContextFunction(
    const PrometheusQueryTree::Function * function_node, std::vector<SQLQueryPiece> && arguments, ConverterContext & context);

}
