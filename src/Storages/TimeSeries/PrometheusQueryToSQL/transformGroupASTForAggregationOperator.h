#pragma once

#include <Storages/TimeSeries/PrometheusQueryToSQL/SQLQueryPiece.h>


namespace DB::PrometheusQueryToSQL
{

/// Applies the `by(labels)` or `without(labels)` modifier from an aggregation operator to a `group` expression,
/// produces a new group expression with the appropriate tags, and updates `metric_name_count` accordingly:
/// it is the count of `group` on input and of the returned expression on output, and becomes `ZERO` when the metric name is removed.
/// If `drop_metric_name` is true, the metric name `__name__` is automatically added to the remove list
/// in the `without(labels)` case even if it is not explicitly listed.
ASTPtr transformGroupASTForAggregationOperator(
    const PrometheusQueryTree::AggregationOperator * operator_node,
    ASTPtr && group,
    MetricNameCount & metric_name_count,
    bool drop_metric_name);

/// Returns the group expression of the result of an aggregation operator applied to `argument`: the column `group` if it's already
/// that group, otherwise the result of transformGroupASTForAggregationOperator() removing the metric name.
/// Changes `argument.metric_name_count` and `argument.is_aggregation_group` to the ones of the result.
ASTPtr makeGroupASTForAggregationOperator(const PrometheusQueryTree::AggregationOperator * operator_node, SQLQueryPiece & argument);

/// Whether transformGroupASTForAggregationOperator() keeps the metric name in the new group: only if `by` lists it.
bool aggregationOperatorKeepsMetricName(const PrometheusQueryTree::AggregationOperator * operator_node);

/// Returns the parent of the node if it's an aggregation operator which aggregates the series of the node into the series of the groups,
/// for example `sum` or `quantile` but not `topk`. Otherwise returns nullptr.
const PrometheusQueryTree::AggregationOperator * getParentAggregationOperator(const Node * node);

}
