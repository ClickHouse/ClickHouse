#pragma once

#include <Storages/TimeSeries/PrometheusQueryToSQL/SQLQueryPiece.h>


namespace DB::PrometheusQueryToSQL
{

struct ConverterContext;

/// Builds the aggregate expression of a one-argument aggregation operator over the `values` column of a vector grid, or with
/// `handle_histograms` over the `values` and `histograms` columns of a vector grid with histograms. An operator aggregating the
/// histograms returns a tuple of both grids then (see HistogramsInAggregation).
using OneArgumentAggregationTransform = ASTPtr (*)(bool handle_histograms);

/// Returns whether a specified string is the name of a one-argument aggregation operator,
/// i.e. one of these: "sum", "min", "max", "avg", "count", "stddev", "stdvar", "group".
bool isOneArgumentAggregationOperator(std::string_view operator_name);

/// Returns nullptr if `operator_name` is not a one-argument aggregation operator.
OneArgumentAggregationTransform getOneArgumentAggregationTransform(std::string_view operator_name);

/// What an aggregation operator does with the native histograms of its argument, as in PromQL: `sum` and `avg` aggregate them into
/// histograms, `count` and `group` count them as they count floats, the other operators skip them, so the selectors below them don't read
/// them (see selectorRequestsHistograms).
enum class HistogramsInAggregation : uint8_t
{
    Skipped,
    Aggregated,
    Counted,
};

/// `Skipped` for a name which isn't a one-argument aggregation operator.
HistogramsInAggregation getHistogramsInAggregation(std::string_view operator_name);

/// Applies a one-argument aggregation operator.
SQLQueryPiece applyOneArgumentAggregationOperator(
    const PrometheusQueryTree::AggregationOperator * operator_node, std::vector<SQLQueryPiece> && arguments, ConverterContext & context);

}
