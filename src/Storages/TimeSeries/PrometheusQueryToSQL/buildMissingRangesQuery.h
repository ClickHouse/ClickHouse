#pragma once

#include <Parsers/IAST_fwd.h>
#include <Storages/TimeSeries/TimeSeriesRollupRange.h>
#include <memory>
#include <span>


namespace DB
{
class PrometheusQueryTree;
struct PrometheusQueryEvaluationSettings;
}


namespace DB::PrometheusQueryToSQL
{

/// Evaluate the missing ranges of a rollup and return one array of samples per label set.
ASTPtr buildMissingRangesQuery(
    const std::shared_ptr<const PrometheusQueryTree> & tree,
    PrometheusQueryEvaluationSettings evaluation,
    std::span<const TimeSeriesRollupRange> ranges,
    bool drop_metric_name);

}
