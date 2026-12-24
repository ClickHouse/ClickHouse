#pragma once

#include <Storages/TimeSeries/PrometheusQueryToSQL/SQLQueryPiece.h>


namespace DB::PrometheusQueryToSQL
{

/// Keep a series if at least one step in `values` has a sample.
ASTPtr makeGridHasValuesCondition();

/// Converts a query piece of type INSTANT_VECTOR to StoreMethod::VECTOR_GRID.
/// We use that when we need to aggregate by tags.
/// The passed argument must be an instant vector of one of the following store methods:
/// CONST_SCALAR, SINGLE_SCALAR, SCALAR_GRID, VECTOR_GRID. An EMPTY one has no time grid to convert.
SQLQueryPiece toVectorGrid(SQLQueryPiece && query_piece, ConverterContext & context);

}
