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

/// Returns the group of the aggregation result; `argument.metric_name_count` and `argument.is_aggregation_group` are updated to match it.
ASTPtr makeGroupASTForAggregationOperator(const PrometheusQueryTree::AggregationOperator * operator_node, SQLQueryPiece & argument);

/// Whether transformGroupASTForAggregationOperator() keeps the metric name in the new group: only if `by` lists it.
bool aggregationOperatorKeepsMetricName(const PrometheusQueryTree::AggregationOperator * operator_node);

/// Returns the parent of the node if it aggregates series into groups, as `sum` or `quantile` but not `topk`, otherwise nullptr.
const PrometheusQueryTree::AggregationOperator * getParentAggregationOperator(const Node * node);

}
