#include <Analyzer/StreamColumnsUtils.h>
#include <Analyzer/ArrayJoinNode.h>
#include <Analyzer/FunctionNode.h>
#include <Analyzer/InterpolateNode.h>
#include <Analyzer/JoinNode.h>
#include <Analyzer/LambdaNode.h>
#include <Analyzer/QueryNode.h>
#include <Analyzer/TableFunctionNode.h>
#include <Analyzer/TableNode.h>
#include <Analyzer/UnionNode.h>

#include <Functions/IFunctionAdaptors.h>
#include <Functions/FunctionStreamColumnAccessor.h>

#include <Interpreters/Streaming/Utils.h>

#include <Storages/StorageSnapshot.h>

#include <Common/Exception.h>
#include <Common/typeid_cast.h>

#include <algorithm>

namespace DB
{

namespace ErrorCodes
{
    extern const int ILLEGAL_STREAM;
    extern const int LOGICAL_ERROR;
}

namespace
{

std::optional<NameAndTypePair> tryGetStreamColumnSourceOfTable(const TableExpressionNodePtr & table_expression, StreamColumn stream_column)
{
    const auto * table_node = table_expression->as<TableNode>();
    const auto * table_function_node = table_expression->as<TableFunctionNode>();
    const auto & modifiers = table_node ? table_node->getTableExpressionModifiers() : table_function_node->getTableExpressionModifiers();

    if (stream_column == StreamColumn::TimeAttribute && modifiers && modifiers->hasStream())
    {
        const auto & storage_snapshot = table_node ? table_node->getStorageSnapshot() : table_function_node->getStorageSnapshot();
        if (const auto type = tryGetTimeAttributeType(*modifiers->getStreamSettings(), storage_snapshot))
            return NameAndTypePair{getStreamColumnName(stream_column), type};
    }

    return std::nullopt;
}

std::optional<NameAndTypePair> tryGetStreamColumnSourceOfTableFunction(const TableExpressionNodePtr & table_expression, StreamColumn stream_column)
{
    if (!table_expression->as<TableFunctionNode>()->isResolved())
        throw Exception(ErrorCodes::ILLEGAL_STREAM,
            "A stream column cannot be read in the arguments of a table function: table function {} is not resolved yet",
            table_expression->as<TableFunctionNode>()->getTableFunctionName());

    return tryGetStreamColumnSourceOfTable(table_expression, stream_column);
}

std::optional<NameAndTypePair> tryGetStreamColumnSourceOfQuery(const QueryNode & query_node, StreamColumn stream_column)
{
    if (query_node.getJoinTreeNode())
        return tryGetStreamColumnSource(query_node.getJoinTreeNodeTyped(), stream_column);

    return std::nullopt;
}

std::optional<NameAndTypePair> tryGetStreamColumnSourceOfFirst(const QueryTreeNodes & table_expressions, StreamColumn stream_column)
{
    for (const auto & table_expression : table_expressions)
        if (auto source = tryGetStreamColumnSource(std::static_pointer_cast<ITableExpressionNode>(table_expression), stream_column))
            return source;

    return std::nullopt;
}

WindowSettingsPtr tryGetWindowSettingsOfTable(const TableExpressionNodePtr & table_expression)
{
    const auto * table_node = table_expression->as<TableNode>();
    const auto * table_function_node = table_expression->as<TableFunctionNode>();
    const auto & modifiers = table_node ? table_node->getTableExpressionModifiers() : table_function_node->getTableExpressionModifiers();

    if (modifiers && modifiers->hasStream())
        return modifiers->getStreamSettings()->window;

    return nullptr;
}

WindowSettingsPtr tryGetWindowSettingsOfFirst(const QueryTreeNodes & table_expressions)
{
    for (const auto & table_expression : table_expressions)
        if (auto window = tryGetWindowSettings(std::static_pointer_cast<ITableExpressionNode>(table_expression)))
            return window;

    return nullptr;
}

bool isUnboundedStreamOfTable(const std::optional<TableExpressionModifiers> & modifiers)
{
    return modifiers && modifiers->hasStream() && modifiers->getStreamSettings()->subscribe_for_updates;
}

}

bool isUnboundedStream(const QueryTreeNodePtr & node)
{
    if (const auto * table_node = node->as<TableNode>())
        return isUnboundedStreamOfTable(table_node->getTableExpressionModifiers());
    else if (const auto * table_function_node = node->as<TableFunctionNode>())
        return isUnboundedStreamOfTable(table_function_node->getTableExpressionModifiers());
    else if (const auto * query_node = node->as<QueryNode>())
        return query_node->getJoinTreeNode() && isUnboundedStream(query_node->getJoinTreeNode());
    else if (const auto * union_node = node->as<UnionNode>())
        return !union_node->hasRecursiveCTETable() && std::ranges::any_of(union_node->getQueries().getNodes(), isUnboundedStream);
    else if (const auto * array_join_node = node->as<ArrayJoinNode>())
        return isUnboundedStream(array_join_node->getTableExpressionNode());
    else if (const auto * join_node = node->as<JoinNode>())
        return isUnboundedStream(join_node->getLeftTableExpressionNode()) || isUnboundedStream(join_node->getRightTableExpressionNode());
    else if (const auto * cross_join_node = node->as<CrossJoinNode>())
        return std::ranges::any_of(cross_join_node->getTableExpressions(), isUnboundedStream);
    else
        return false;
}

std::optional<StreamColumn> tryGetStreamColumnOfFunctionNode(const QueryTreeNodePtr & node)
{
    const auto * function_node = node->as<FunctionNode>();
    if (function_node && function_node->isOrdinaryCall())
        if (const auto * adaptor = typeid_cast<const FunctionToFunctionBaseAdaptor *>(function_node->getFunction().get()))
            if (const auto * accessor = typeid_cast<const FunctionStreamColumnAccessor *>(adaptor->getFunction().get()))
                return accessor->getStreamColumn();

    return std::nullopt;
}

std::optional<NameAndTypePair> tryGetStreamColumnSource(const TableExpressionNodePtr & table_expression, StreamColumn stream_column)
{
    if (table_expression->as<TableNode>())
        return tryGetStreamColumnSourceOfTable(table_expression, stream_column);
    else if (table_expression->as<TableFunctionNode>())
        return tryGetStreamColumnSourceOfTableFunction(table_expression, stream_column);
    /// A subquery that is not resolved yet comes later in FROM than the expression being resolved, so its rows are not visible there.
    else if (const auto * query_node = table_expression->as<QueryNode>())
        return query_node->isResolved() ? tryGetStreamColumnSourceOfQuery(*query_node, stream_column) : std::nullopt;
    else if (const auto * union_node = table_expression->as<UnionNode>())
        return union_node->isResolved() ? tryGetStreamColumnSourceOfFirst(union_node->getQueries().getNodes(), stream_column) : std::nullopt;
    else if (const auto * array_join_node = table_expression->as<ArrayJoinNode>())
        return tryGetStreamColumnSource(array_join_node->getTableExpressionNodeTyped(), stream_column);
    else if (const auto * join_node = table_expression->as<JoinNode>())
        return tryGetStreamColumnSourceOfFirst({join_node->getLeftTableExpressionNode(), join_node->getRightTableExpressionNode()}, stream_column);
    else if (const auto * cross_join_node = table_expression->as<CrossJoinNode>())
        return tryGetStreamColumnSourceOfFirst(cross_join_node->getTableExpressions(), stream_column);
    else if (table_expression->as<LambdaArgumentsNode>())
        return std::nullopt;
    else if (table_expression->as<InterpolateNode>())
        return std::nullopt;
    else
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "Unexpected table expression node {} for a stream column",
            table_expression->formatASTForErrorMessage());
}

WindowSettingsPtr tryGetWindowSettings(const TableExpressionNodePtr & table_expression)
{
    if (table_expression->as<TableNode>() || table_expression->as<TableFunctionNode>())
        return tryGetWindowSettingsOfTable(table_expression);
    else if (const auto * array_join_node = table_expression->as<ArrayJoinNode>())
        return tryGetWindowSettings(array_join_node->getTableExpressionNodeTyped());
    else if (const auto * join_node = table_expression->as<JoinNode>())
        return tryGetWindowSettingsOfFirst({join_node->getLeftTableExpressionNode(), join_node->getRightTableExpressionNode()});
    else if (const auto * cross_join_node = table_expression->as<CrossJoinNode>())
        return tryGetWindowSettingsOfFirst(cross_join_node->getTableExpressions());

    return nullptr;
}

void validateStreamColumnNamesOfSubquery(const TableExpressionNodePtr & subquery_node, const NamesAndTypes & columns)
{
    const auto it = std::ranges::find_if(columns, [](const NameAndTypePair & column) { return isStreamColumnName(column.name); });
    if (it != columns.end() && tryGetStreamColumnSource(subquery_node, StreamColumn::TimeAttribute))
        throw Exception(ErrorCodes::ILLEGAL_STREAM,
            "Subquery {} reads a table as a stream with WATERMARK or PROCTIME, so it cannot have a column named '{}': this is the name of a stream column",
            subquery_node->formatASTForErrorMessage(),
            it->name);
}

}
