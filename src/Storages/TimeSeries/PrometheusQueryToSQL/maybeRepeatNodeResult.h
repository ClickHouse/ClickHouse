#pragma once

#include <Storages/TimeSeries/PrometheusQueryToSQL/SQLQueryPiece.h>


namespace DB::PrometheusQueryToSQL
{

struct ConverterContext;

/// If `node` is the root of a step-invariant subtree, repeats `expression`, its result at the first step, at every step of the
/// range its parent needs. The result of any other node is returned as is.
SQLQueryPiece maybeRepeatNodeResult(
    const PrometheusQueryTree::Node * node, SQLQueryPiece && expression, ConverterContext & context);

}
