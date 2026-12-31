#pragma once

#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/ConverterDefs.h>


namespace DB::PrometheusQueryToSQL
{

/// Returns the name of the metric whose series the selector selects: the value of its matcher `__name__="m"`.
/// Returns an empty string if the selector can select the series of several metrics.
String getExactMetricName(const PrometheusQueryTree::InstantSelector * instant_selector_node);

/// Returns the metrics whose name can affect the result of the query: a metric is included if at least one place of the query
/// where it's selected by its exact name uses the name, or if that is not known.
UnorderedSetWithMemoryTracking<String> findMetricsWithUsedName(const PrometheusQueryTree & promql_tree);

}
