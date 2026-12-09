#pragma once

#include <Storages/TimeSeries/PrometheusQueryToSQL/SQLQueryPiece.h>


namespace DB::PrometheusQueryToSQL
{

/// Makes a SQL query to read from an instant selector, for example
/// http_requests{job="prometheus"}
SQLQueryPiece fromSelector(const PrometheusQueryTree::InstantSelector * instant_selector_node, ConverterContext & context);

/// Makes a SQL query to evaluate the PromQL function timestamp() on an instant selector, for example
/// timestamp(http_requests{job="prometheus"})
/// It selects the same samples as `fromSelector(instant_selector_node)` does, but returns their timestamps
/// (in seconds since epoch) instead of their values.
SQLQueryPiece fromSelectorSampleTimestamps(const PrometheusQueryTree::InstantSelector * instant_selector_node, ConverterContext & context);

/// Makes a SQL query to read from a range selector, for example
/// http_requests{job="prometheus"}[20m]
SQLQueryPiece fromSelector(const PrometheusQueryTree::RangeSelector * range_selector_node, ConverterContext & context);

/// Makes a SQL query evaluating `values` over the samples of each series on its shard, and collecting the grids:
/// it outputs the columns `group` and `values`. Used when all samples of each series are on one shard.
ASTPtr selectGridsOnShards(const ShardSelector & shard_selector, ASTPtr values, const ConverterContext & context);

}
