#pragma once

#include <Storages/TimeSeries/PrometheusQueryToSQL/SQLQueryPiece.h>


namespace DB::PrometheusQueryToSQL
{

/// Checks whether the specified AST is the zero group, i.e. either the literal 0 or CAST(0, 'UInt64').
bool isZeroGroupAST(const ASTPtr & group);

/// Applies the `on(tags)` or `ignoring(tags)` matching rules to a `group` expression,
/// produces a reduced set of tags that can be used to match time series from both sides of a binary operator,
/// and also to calculate the result group if there is no grouping modifier used.
/// `metric_name_count` is the count of `group` on input and of the returned expression on output: it becomes `ZERO`
/// when the metric name is removed. If `drop_metric_name` is true, the metric name is removed unless `on(__name__, ...)` keeps it.
ASTPtr transformGroupASTForBinaryOperator(
    const PrometheusQueryTree::BinaryOperator * operator_node,
    ASTPtr && group,
    MetricNameCount & metric_name_count,
    bool drop_metric_name);

}
