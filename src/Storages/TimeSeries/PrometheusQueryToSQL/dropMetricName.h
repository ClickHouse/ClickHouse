#pragma once

#include <Storages/TimeSeries/PrometheusQueryToSQL/SQLQueryPiece.h>


namespace DB::PrometheusQueryToSQL
{

/// Drops the metric name (i.e. tag '__name__') if it hasn't been dropped before.
/// Prometheus functions and operators returning instant vectors almost always do that.
/// A piece without a metric name is returned as is; otherwise it must be a vector grid.
/// If `query_piece.metric_name_count` is `ONE`, all series share the same `__name__` tag, so dropping it cannot
/// produce duplicate series and the duplicate series check is skipped.
SQLQueryPiece dropMetricName(SQLQueryPiece && query_piece, ConverterContext & context);

/// Same as dropMetricName(), except that series with one metric name keep it if the parent of `query_piece.node` is an
/// aggregation operator which removes it from every group anyway.
SQLQueryPiece dropMetricNameUnlessParentRemovesIt(SQLQueryPiece && query_piece, ConverterContext & context);

/// Returns true if the parent of `node` is an aggregation operator which removes the metric name from every group.
/// The window-function converter stands its fused metric drop down in that case, just as dropMetricNameUnlessParentRemovesIt()
/// stands the separate pass down, so that no redundant timeSeriesRemoveTag(group, '__name__') is emitted.
bool parentAggregationRemovesMetricName(const Node * node);

}
