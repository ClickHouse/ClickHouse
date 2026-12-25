#pragma once

#include <Storages/TimeSeries/PrometheusQueryToSQL/SQLQueryPiece.h>


namespace DB::PrometheusQueryToSQL
{
class SelectQueryBuilder;

/// Adds the column `group` and GROUP BY to a query calculating an aggregate function over the samples of each time series
/// of a range vector. The result of the query is a vector grid.
void groupSamplesBySeries(SelectQueryBuilder & builder, SQLQueryPiece & range_vector);

}
