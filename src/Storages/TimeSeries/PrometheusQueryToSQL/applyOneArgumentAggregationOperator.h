#pragma once

#include <Storages/TimeSeries/PrometheusQueryToSQL/SQLQueryPiece.h>

#include <functional>


namespace DB::PrometheusQueryToSQL
{

struct ConverterContext;

/// Builds the aggregate expression of a one-argument aggregation operator over the `values` column of a vector grid.
using OneArgumentAggregationTransform = std::function<ASTPtr(ASTPtr && values)>;

/// Returns whether a specified string is the name of a one-argument aggregation operator,
/// i.e. one of these: "sum", "min", "max", "avg", "count", "stddev", "stdvar", "group".
bool isOneArgumentAggregationOperator(std::string_view operator_name);

/// Returns an empty function if `operator_name` is not a one-argument aggregation operator.
OneArgumentAggregationTransform getOneArgumentAggregationTransform(std::string_view operator_name);

/// Applies a one-argument aggregation operator.
SQLQueryPiece applyOneArgumentAggregationOperator(
    const PrometheusQueryTree::AggregationOperator * operator_node, std::vector<SQLQueryPiece> && arguments, ConverterContext & context);

}
