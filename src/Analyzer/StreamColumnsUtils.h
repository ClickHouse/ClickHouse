#pragma once

#include <Analyzer/IQueryTreeNode.h>

#include <Core/NamesAndTypes.h>
#include <Core/Streaming/Settings.h>
#include <Core/Streaming/StreamColumns.h>

#include <optional>

namespace DB
{

/// Returns whether the rows of node, a query, a union or a table expression, are an unbounded stream.
bool isUnboundedStream(const QueryTreeNodePtr & node);

/// Returns the stream column that a function node reads, or nothing if the node is not a call of an accessor.
std::optional<StreamColumn> tryGetStreamColumnOfFunctionNode(const QueryTreeNodePtr & node);

/// Returns the column of table_expression from which the stream column of its rows is taken, or nothing if the rows have no such column.
std::optional<NameAndTypePair> tryGetStreamColumnSource(const TableExpressionNodePtr & table_expression, StreamColumn stream_column);

/// Returns the window of the stream that table_expression reads, or null if it reads no stream with a window.
WindowSettingsPtr tryGetWindowSettings(const TableExpressionNodePtr & table_expression);

/// Throws if subquery_node, a query or a union whose rows have stream columns, has a column with the name of a stream column.
void validateStreamColumnNamesOfSubquery(const TableExpressionNodePtr & subquery_node, const NamesAndTypes & columns);

}
