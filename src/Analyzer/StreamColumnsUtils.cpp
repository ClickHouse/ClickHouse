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

    if (stream_column == StreamColumn::TimeAttribute && modifiers && modifiers->hasStream() && modifiers->getStreamSettings()->watermark)
    {
        const auto & storage_snapshot = table_node ? table_node->getStorageSnapshot() : table_function_node->getStorageSnapshot();
        const auto & watermark = *modifiers->getStreamSettings()->watermark;

        return storage_snapshot->tryGetColumn(GetColumnsOptions::AllPhysical, watermark.time_attribute_column);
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

std::optional<StreamSettings> tryGetStreamSettingsOfTable(const TableExpressionNodePtr & table_expression)
{
    const auto * table_node = table_expression->as<TableNode>();
    const auto * table_function_node = table_expression->as<TableFunctionNode>();
    const auto & modifiers = table_node ? table_node->getTableExpressionModifiers() : table_function_node->getTableExpressionModifiers();

    if (modifiers)
        return modifiers->getStreamSettings();

    return std::nullopt;
}

std::optional<StreamSettings> tryGetStreamSettingsOfFirst(const QueryTreeNodes & table_expressions)
{
    for (const auto & table_expression : table_expressions)
        if (auto stream_settings = tryGetStreamSettings(std::static_pointer_cast<ITableExpressionNode>(table_expression)))
            return stream_settings;

    return std::nullopt;
}

bool isUnboundedStreamOfTable(const TableExpressionNodePtr & table_expression)
{
    const auto stream_settings = tryGetStreamSettingsOfTable(table_expression);
    return stream_settings && stream_settings->subscribe_for_updates;
}

bool isUnboundedStreamOfQuery(const QueryNode & query_node)
{
    if (query_node.getJoinTreeNode())
        return isUnboundedStream(query_node.getJoinTreeNodeTyped());

    return false;
}

bool isUnboundedStreamOfAny(const QueryTreeNodes & table_expressions)
{
    for (const auto & table_expression : table_expressions)
        if (isUnboundedStream(std::static_pointer_cast<ITableExpressionNode>(table_expression)))
            return true;

    return false;
}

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

std::optional<StreamSettings> tryGetStreamSettings(const TableExpressionNodePtr & table_expression)
{
    if (table_expression->as<TableNode>() || table_expression->as<TableFunctionNode>())
        return tryGetStreamSettingsOfTable(table_expression);
    else if (const auto * array_join_node = table_expression->as<ArrayJoinNode>())
        return tryGetStreamSettings(array_join_node->getTableExpressionNodeTyped());
    else if (const auto * join_node = table_expression->as<JoinNode>())
        return tryGetStreamSettingsOfFirst({join_node->getLeftTableExpressionNode(), join_node->getRightTableExpressionNode()});
    else if (const auto * cross_join_node = table_expression->as<CrossJoinNode>())
        return tryGetStreamSettingsOfFirst(cross_join_node->getTableExpressions());

    return std::nullopt;
}

bool isUnboundedStream(const TableExpressionNodePtr & table_expression)
{
    if (table_expression->as<TableNode>() || table_expression->as<TableFunctionNode>())
        return isUnboundedStreamOfTable(table_expression);
    else if (const auto * query_node = table_expression->as<QueryNode>())
        return isUnboundedStreamOfQuery(*query_node);
    else if (const auto * union_node = table_expression->as<UnionNode>())
        return isUnboundedStreamOfAny(union_node->getQueries().getNodes());
    else if (const auto * array_join_node = table_expression->as<ArrayJoinNode>())
        return isUnboundedStream(array_join_node->getTableExpressionNodeTyped());
    else if (const auto * join_node = table_expression->as<JoinNode>())
        return isUnboundedStreamOfAny({join_node->getLeftTableExpressionNode(), join_node->getRightTableExpressionNode()});
    else if (const auto * cross_join_node = table_expression->as<CrossJoinNode>())
        return isUnboundedStreamOfAny(cross_join_node->getTableExpressions());

    return false;
}

void validateStreamColumnNamesOfSubquery(const TableExpressionNodePtr & subquery_node, const NamesAndTypes & columns)
{
    const auto it = std::ranges::find_if(columns, [](const NameAndTypePair & column) { return isStreamColumnName(column.name); });
    if (it != columns.end() && tryGetStreamColumnSource(subquery_node, StreamColumn::TimeAttribute))
        throw Exception(ErrorCodes::ILLEGAL_STREAM,
            "Subquery {} reads a table as a stream with WATERMARK, so it cannot have a column named '{}': this is the name of a stream column",
            subquery_node->formatASTForErrorMessage(),
            it->name);
}

}
