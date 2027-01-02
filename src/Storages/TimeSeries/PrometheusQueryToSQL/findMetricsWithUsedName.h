#pragma once

#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/ConverterDefs.h>


namespace DB::PrometheusQueryToSQL
{

/// Returns the name from the matcher `__name__="m"`, or an empty string if the selector can select several metrics.
String getExactMetricName(const PrometheusQueryTree::InstantSelector * instant_selector_node);

/// Returns the metrics selected by their exact name whose name can affect the result in at least one place of the query.
UnorderedSetWithMemoryTracking<String> findMetricsWithUsedName(const PrometheusQueryTree & promql_tree);

}
