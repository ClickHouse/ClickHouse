#pragma once

#include <Storages/TimeSeries/PrometheusQueryToSQL/ConverterDefs.h>


namespace DB::PrometheusQueryToSQL
{

/// Whether the query can return the metric name of the series of an instant or range selector, or the name can affect its result;
/// `true` if it's not known.
bool isMetricNameUsed(const Node * selector_node);

}
