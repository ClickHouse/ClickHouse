#pragma once

#include <Analyzer/IQueryTreeNode.h>
#include <Columns/IColumn_fwd.h>
#include <DataTypes/IDataType_fwd.h>
#include <Interpreters/Context_fwd.h>


namespace DB
{

/// A constant of a date and time type is written as the text of its value. With `date_time_constants_in_session_time_zone`,
/// the text of a constant whose type has an explicit time zone is the local time of the time zone of the session and not of
/// its own one: for an external database that compares it with local times that ClickHouse reads in the time zone of the session.
ASTPtr getASTForExternalDatabaseFromQueryTree(
    ContextPtr context, const QueryTreeNodePtr & query_tree, const TableExpressionNodePtr & table_expression,
    bool date_time_constants_in_session_time_zone = false);

/// Whether the size-1 `column` holds an `Enum` value, also inside a `Nullable`, `Variant`, `Dynamic` or `Tuple`.
/// `Array` and `Map` are not searched.
bool holdsEnumValue(const ColumnPtr & column, const DataTypePtr & type);

}
