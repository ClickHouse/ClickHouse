#pragma once

#include <Storages/TimeSeries/PrometheusQueryToSQL/ConverterDefs.h>


namespace DB::PrometheusQueryToSQL
{

/// Whether the query can return the metric name of the selector's series, or the name can affect the result; `true` if it's not known.
bool isMetricNameUsed(const Node * selector_node);

}
