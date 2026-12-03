#pragma once

#include <Storages/TimeSeries/PrometheusQueryToSQL/ConverterDefs.h>


namespace DB::PrometheusQueryToSQL
{

/// Copies label matchers across binary operators for the labels they match by, so `b / on(job) a{job="x"}` reads only `b{job="x"}`.
/// Changes the selectors of `promql_tree` in place.
void pushDownLabelMatchers(PrometheusQueryTree & promql_tree);

}
