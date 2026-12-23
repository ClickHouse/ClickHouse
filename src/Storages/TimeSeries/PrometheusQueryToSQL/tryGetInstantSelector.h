#pragma once

#include <Storages/TimeSeries/PrometheusQueryToSQL/ConverterDefs.h>


namespace DB::PrometheusQueryToSQL
{

/// Returns the instant selector if `node` is one, or an `Offset` node directly over one, which holds the selector's @ modifier
/// and offset. Returns nullptr for any other expression.
const PrometheusQueryTree::InstantSelector * tryGetInstantSelector(const Node * node);

/// An equality matcher on a non-empty `__name__` limits the selector to one metric.
bool selectsSingleMetric(const PrometheusQueryTree::InstantSelector & selector);

}
