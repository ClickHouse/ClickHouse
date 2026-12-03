#pragma once

#include <Storages/TimeSeries/PrometheusQueryToSQL/SQLQueryPiece.h>


namespace DB::PrometheusQueryToSQL
{

struct ConverterContext;

/// Repeats the result of a step-invariant subtree, evaluated at one step, at every step of the range of `wrapper_node`.
SQLQueryPiece applyStepInvariantWrapper(
    const PrometheusQueryTree::StepInvariantWrapper * wrapper_node, SQLQueryPiece && expression, ConverterContext & context);

}
