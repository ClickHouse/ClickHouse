#pragma once

#include <Storages/TimeSeries/PrometheusQueryToSQL/SQLQueryPiece.h>

#include <optional>
#include <string_view>


namespace DB::PrometheusQueryToSQL
{

/// Only opt in functions whose results are independent of the requested range boundaries.
enum class RollupPolicy
{
    Disabled,
    PerStep,
    Counter,
    NonOverlappingWindows,
};

struct FunctionOverRangeInfo
{
    std::string_view ch_function_name;
    RollupPolicy rollup = RollupPolicy::Disabled;
    bool drop_metric_name = true;
    /// Convert non-`Float64` samples, timestamps and counts to the PromQL value type.
    bool needs_cast_to_float64 = false;
};

/// Lookup shared by SQL translation and rollup selection. Returns nullptr for unknown functions.
const FunctionOverRangeInfo * getFunctionOverRangeInfo(std::string_view function_name);

inline bool isFunctionOverRange(std::string_view function_name)
{
    return getFunctionOverRangeInfo(function_name) != nullptr;
}

/// Applies a prometheus function taking a range vector.
SQLQueryPiece applyFunctionOverRange(
    const PrometheusQueryTree::Function * function_node, std::vector<SQLQueryPiece> && arguments, ConverterContext & context);

/// `drop_metric_name` overrides the function's own metric-name policy. Internal callers that reuse a
/// translation for a private intermediate (e.g. absent_over_time's presence grid) pass `false`: dropping
/// the name there could only manufacture duplicate label sets, which the public path rejects.
SQLQueryPiece applyFunctionOverRange(
    const Node * node,
    std::string_view function_name,
    std::vector<SQLQueryPiece> && arguments,
    ConverterContext & context,
    std::optional<bool> drop_metric_name = std::nullopt);

}
