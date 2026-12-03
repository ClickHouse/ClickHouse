#pragma once

#include <Analyzer/IQueryTreeNode.h>

#include <Core/NamesAndTypes.h>
#include <Core/Streaming/StreamColumns.h>

#include <Common/MapWithMemoryTracking.h>

#include <optional>

namespace DB
{

using StreamColumnSources = MapWithMemoryTracking<StreamColumn, NameAndTypePair>;

/// Returns the stream column that a function node reads, or nothing if the node is not a call of an accessor.
std::optional<StreamColumn> tryGetStreamColumnOfFunctionNode(const QueryTreeNodePtr & node);

/// Returns, by stream column, the columns of table_expression from which the stream columns of its rows are taken.
StreamColumnSources getStreamColumnSources(const TableExpressionNodePtr & table_expression);

}
