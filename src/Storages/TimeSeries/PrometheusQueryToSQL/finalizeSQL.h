#pragma once

#include <Parsers/IAST_fwd.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/SQLQueryPiece.h>


namespace DB::PrometheusQueryToSQL
{

struct ConversionOptions;

/// Finalizes an AST built to execute a prometheus query.
/// The function makes a SQL query returning either:
/// 1. Two columns named "timestamp", "value" (where the "value" column contain a floating-point number), one row
///    (if the result of the prometheus query is SCALAR).
/// 2. Two columns named "timestamp", "value" (where the "value" column contain a string), one row
///    (if the result of the prometheus query is STRING).
/// 3. Three columns named "tags", "timestamp", "value" (if the result of the prometheus query is INSTANT VECTOR).
/// 4. A range vector with `tags` and the requested `samples` or `_rollup_grid` columns, or both.
ASTPtr finalizeSQL(SQLQueryPiece && result, ConverterContext & context, const ConversionOptions & options);

}
