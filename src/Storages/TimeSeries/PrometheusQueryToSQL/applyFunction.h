#pragma once

#include <Storages/TimeSeries/PrometheusQueryToSQL/SQLQueryPiece.h>


namespace DB::PrometheusQueryToSQL
{

/// Returns whether the function gives one result series, with the same labels, for each series of its range vector.
/// Most of such functions drop the metric name, see `functionOverRangeKeepsMetricName`.
bool isLabelPreservingRangeFunction(std::string_view function_name);

/// Applies a prometheus function.
SQLQueryPiece applyFunction(
    const PrometheusQueryTree::Function * function_node, std::vector<SQLQueryPiece> && arguments, ConverterContext & context);

}
