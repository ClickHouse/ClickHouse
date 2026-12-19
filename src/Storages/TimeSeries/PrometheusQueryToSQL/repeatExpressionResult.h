#pragma once

#include <Storages/TimeSeries/PrometheusQueryToSQL/SQLQueryPiece.h>


namespace DB::PrometheusQueryToSQL
{

struct ConverterContext;
struct NodeEvaluationRange;

/// Repeats the first `grid_values` element over the `result_grid_size` points of the outer query grid. An empty array stays empty:
/// it means a series without a sample at any point (see StoreMethod::VECTOR_GRID_WITH_HISTOGRAMS).
ASTPtr repeatFirstGridValue(ASTPtr && grid_values, size_t result_grid_size);

/// Repeats `expression` result at the first step, at every step of the `repeat_range`.
SQLQueryPiece repeatExpressionResult(
    SQLQueryPiece && expression, const NodeEvaluationRange & repeat_range, ConverterContext & context);

}
