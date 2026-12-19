#pragma once

#include <Analyzer/IQueryTreeNode.h>
#include <Columns/IColumn_fwd.h>
#include <DataTypes/IDataType_fwd.h>
#include <Interpreters/Context_fwd.h>


namespace DB
{

/// A constant of a date and time type is written as the text of its value in its time zone.
/// With `date_time_constants_as_points_in_time`, a value of the `DateTime` and `DateTime64` types, also inside a `Nullable`,
/// a tuple or an array, is written as a point in time in the form of ISO 8601 with the `Z` suffix, such as
/// `2024-02-29T12:34:56.789Z`: for an external database that stores local times, where the caller turns a point in time
/// into the local time of the time zone in which ClickHouse reads the column that it is compared with.
MutableASTPtr getASTForExternalDatabaseFromQueryTree(
    ContextPtr context, const QueryTreeNodePtr & query_tree, const TableExpressionNodePtr & table_expression,
    bool date_time_constants_as_points_in_time = false);

/// Whether the size-1 `column` holds an `Enum` value, also inside a `Nullable`, `Variant`, `Dynamic` or `Tuple`.
/// `Array` and `Map` are not searched.
bool holdsEnumValue(const ColumnPtr & column, const DataTypePtr & type);

}
