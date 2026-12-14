#pragma once

#include <Storages/TimeSeries/PrometheusQueryToSQL/SQLQueryPiece.h>

namespace DB::PrometheusQueryToSQL
{

/// Checks if a function name is histogram_quantile.
bool isHistogramQuantile(std::string_view function_name);

/// Applies the histogram_quantile function to its arguments: the quantiles of the classic histograms (float samples with an `le` tag) and
/// of the native histograms of an instant vector.
SQLQueryPiece applyHistogramQuantile(
    const PrometheusQueryTree::Function * function_node,
    std::vector<SQLQueryPiece> && arguments,
    ConverterContext & context);

/// Checks if a function name is histogram_fraction.
bool isHistogramFraction(std::string_view function_name);

/// Applies the histogram_fraction function to its arguments: the fractions of the observations between two bounds of the classic
/// histograms (float samples with an `le` tag) and of the native histograms of an instant vector.
SQLQueryPiece applyHistogramFraction(
    const PrometheusQueryTree::Function * function_node,
    std::vector<SQLQueryPiece> && arguments,
    ConverterContext & context);

}
