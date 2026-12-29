#pragma once

#include <Storages/TimeSeries/PrometheusQueryToSQL/SQLQueryPiece.h>


namespace DB::PrometheusQueryToSQL
{

/// Whether the function gives one result series, with the same labels except maybe `__name__`, for each series of its range vector.
bool isLabelPreservingRangeFunction(std::string_view function_name);

/// Applies a prometheus function.
SQLQueryPiece applyFunction(
    const PrometheusQueryTree::Function * function_node, std::vector<SQLQueryPiece> && arguments, ConverterContext & context);

}
