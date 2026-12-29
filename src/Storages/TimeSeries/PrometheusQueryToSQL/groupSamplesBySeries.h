#pragma once

#include <Storages/TimeSeries/PrometheusQueryToSQL/SQLQueryPiece.h>


namespace DB::PrometheusQueryToSQL
{
class SelectQueryBuilder;

/// Adds the column `group` and GROUP BY to a query aggregating the samples of each time series of a range vector.
void groupSamplesBySeries(SelectQueryBuilder & builder, SQLQueryPiece & range_vector);

}
