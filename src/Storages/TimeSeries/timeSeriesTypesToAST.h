#pragma once

#include <DataTypes/DataTypePtr_fwd.h>
#include <Parsers/IAST_fwd.h>
#include <base/Decimal.h>


namespace DB
{
class IDataType;

/// Converts a timestamp to SQL.
/// The function assumes that `timestamp` uses the same decimal scale as `timestamp_data_type`.
ASTPtr timeSeriesTimestampToAST(DateTime64 timestamp, const DataTypePtr & timestamp_data_type);

/// Converts a duration to SQL.
/// The function assumes that `duration` uses the same decimal scale as `timestamp_data_type`.
ASTPtr timeSeriesDurationToAST(Decimal64 duration, const DataTypePtr & timestamp_data_type);

/// Converts a scalar value to SQL (a Float64 literal).
ASTPtr timeSeriesScalarToAST(Float64 value);

/// Converts the group of a time series without tags to SQL: `CAST(0, 'UInt64')`.
/// Group 0 is reserved for an empty set of tags (see ContextTimeSeriesTagsCollector).
ASTPtr timeSeriesNoTagsGroupToAST();

/// Makes the identifier which the table function `timeSeriesSelector` with the argument `stored_tags_scope` stores the tags of
/// a time series for: `tuple(CAST(<scope>, 'UInt64'), id)`.
ASTPtr timeSeriesScopedIDToAST(UInt64 scope);

/// Makes an AST casting an expression representing a timestamp to a specified `timestamp_data_type`.
ASTPtr timeSeriesTimestampASTCast(ASTPtr && ast, const DataTypePtr & timestamp_data_type);

/// Makes an AST casting an expression representing a duration to the duration data type corresponding to a specified `timestamp_data_type`.
ASTPtr timeSeriesDurationASTCast(ASTPtr && ast, const DataTypePtr & timestamp_data_type);

/// Makes an AST casting an expression representing a scalar value to Float64.
ASTPtr timeSeriesScalarASTCast(ASTPtr && ast);

}
