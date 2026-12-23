#pragma once

#include <Parsers/IAST_fwd.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/NodeEvaluationRange.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/SQLQueryPiece.h>

#include <optional>


namespace DB::PrometheusQueryToSQL
{

/// Returns whether the specified string is the name of a prometheus function taking a range vector.
/// Examples: rate(), idelta(), last_over_time().
bool isFunctionOverRange(std::string_view function_name);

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

/// Returns `<function_name>(<start_time>, <end_time>, <step>, <window>)(<arguments>)`: a `timeSeries*ToGrid` aggregate
/// function on the grid of `aggregation_range` (see `getRangeAggregationRange`).
ASTPtr makeGridAggregateFunction(
    std::string_view function_name, ASTs && arguments, const NodeEvaluationRange & aggregation_range, const ConverterContext & context);

/// Returns the instant vector grid `SELECT group, <values> AS values FROM <range_argument> GROUP BY group` evaluated on `node_range`,
/// where `values` aggregates the samples of `range_argument`. A range vector made from a scalar gives one series without tags.
SQLQueryPiece makeInstantVectorGridFromRange(
    const Node * node,
    SQLQueryPiece && range_argument,
    ASTPtr && values,
    const NodeEvaluationRange & node_range,
    bool drop_metric_name,
    ConverterContext & context);

}
