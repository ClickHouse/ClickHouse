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

/// Whether transformGroupASTForAggregationOperator() keeps the metric name in the new group: only if `by` lists it.
bool aggregationOperatorKeepsMetricName(const PrometheusQueryTree::AggregationOperator * operator_node);

/// Whether the result of the operator has no metric name and doesn't depend on the metric name of the argument.
bool aggregationOperatorRemovesMetricName(const PrometheusQueryTree::AggregationOperator * operator_node);

}
