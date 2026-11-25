#pragma once

#include <Storages/TimeSeries/PrometheusQueryToSQL/SQLQueryPiece.h>


namespace DB::PrometheusQueryToSQL
{

/// Returns whether the specified string is the name of a prometheus function over native histograms implemented by
/// `applyNativeHistogramFunction`: `histogram_count`, `histogram_sum`, `histogram_avg`.
bool isNativeHistogramFunction(std::string_view function_name);

/// Applies `histogram_count`, `histogram_sum` or `histogram_avg` to an instant vector: the count of the observations, their sum or their
/// mean for every native histogram sample of the argument, computed from the elements of the histogram grid. The float samples of the
/// argument are skipped, as Prometheus does, so an argument over a table storing no histograms gives an empty result. Over a table
/// storing them the argument must be an instant selector or a range function evaluating histograms over a range selector: any other
/// expression throws NOT_IMPLEMENTED.
SQLQueryPiece applyNativeHistogramFunction(
    const PrometheusQueryTree::Function * function_node, std::vector<SQLQueryPiece> && arguments, ConverterContext & context);

}
