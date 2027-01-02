#pragma once

#include <Storages/TimeSeries/PrometheusQueryToSQL/ConverterDefs.h>


namespace DB
{
    class Block;
    class ColumnsDescription;
}


namespace DB::PrometheusQueryToSQL
{

/// Returns description of the columns returned by the table function `prometheusQuery`.
ColumnsDescription getResultColumns(const PrometheusQueryTree & promql_tree, const PrometheusQueryEvaluationSettings & settings);

/// Returns the result type of a query by the columns of its result, which are the columns returned by `getResultColumns`.
ResultType getResultTypeByColumns(const Block & result_header);

}
