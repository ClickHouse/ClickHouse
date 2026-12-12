#pragma once

#include <Storages/TimeSeries/PrometheusQueryToSQL/SQLQueryPiece.h>


namespace DB::PrometheusQueryToSQL
{

/// Drops the metric name (i.e. tag '__name__') if it hasn't been dropped before.
/// Prometheus functions and operators returning instant vectors almost always do that.
/// The function must not be called with StoreMethod::SAMPLES or StoreMethod::TIMESTAMP_AND_VALUE.
/// If `query_piece.single_metric_name` is set, all series share the same `__name__` tag, so dropping it cannot
/// produce duplicate series and the duplicate series check is skipped.
SQLQueryPiece dropMetricName(SQLQueryPiece && query_piece, ConverterContext & context);

}
