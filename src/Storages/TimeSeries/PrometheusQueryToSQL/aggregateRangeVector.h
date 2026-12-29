#pragma once

#include <Storages/TimeSeries/PrometheusQueryToSQL/SQLQueryPiece.h>


namespace DB::PrometheusQueryToSQL
{
struct NodeEvaluationRange;

/// Aggregates each time series of a range vector to values on the time grid of `node_range`, the result is a vector grid.
///
/// `values` is an expression with a `timeSeries*ToGrid` aggregate function over the columns of the range vector
/// (see getGridAggregateFunctionSampleArguments). The range vector must not be empty.
SQLQueryPiece aggregateRangeVector(
    const Node * node, SQLQueryPiece && range_vector, ASTPtr && values, const NodeEvaluationRange & node_range, ConverterContext & context);

}
