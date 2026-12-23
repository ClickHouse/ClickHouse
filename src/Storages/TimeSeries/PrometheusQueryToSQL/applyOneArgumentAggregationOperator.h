#pragma once

#include <Storages/TimeSeries/PrometheusQueryToSQL/SQLQueryPiece.h>


namespace DB::PrometheusQueryToSQL
{

struct ConverterContext;

/// Builds the aggregate expression of a one-argument aggregation operator over the `values` column of a vector grid.
using OneArgumentAggregationTransform = ASTPtr (*)(ASTPtr && values);

/// Returns whether a specified string is the name of a one-argument aggregation operator,
/// i.e. one of these: "sum", "min", "max", "avg", "count", "stddev", "stdvar", "group".
bool isOneArgumentAggregationOperator(std::string_view operator_name);

/// Whether this aggregation can be evaluated over independent rollup blocks.
bool canRollupAggregation(const PrometheusQueryTree::AggregationOperator & aggregation);

/// Only an explicit `by (__name__)` preserves the input metric name.
bool groupsByMetricName(const PrometheusQueryTree::AggregationOperator & aggregation);

/// Returns nullptr if `operator_name` is not a one-argument aggregation operator.
OneArgumentAggregationTransform getOneArgumentAggregationTransform(std::string_view operator_name);

/// Applies a one-argument aggregation operator.
SQLQueryPiece applyOneArgumentAggregationOperator(
    const PrometheusQueryTree::AggregationOperator * operator_node, std::vector<SQLQueryPiece> && arguments, ConverterContext & context);

}
