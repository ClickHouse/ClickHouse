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

namespace DB
{

namespace ErrorCodes
{
    extern const int ILLEGAL_STREAM;
    extern const int LOGICAL_ERROR;
}

namespace
{

StreamColumnSources getStreamColumnSourcesOfTable(const TableExpressionNodePtr & table_expression)
{
    const auto * table_node = table_expression->as<TableNode>();
    const auto * table_function_node = table_expression->as<TableFunctionNode>();
    const auto & modifiers = table_node ? table_node->getTableExpressionModifiers() : table_function_node->getTableExpressionModifiers();

    StreamColumnSources sources;

    if (modifiers && modifiers->hasStream() && modifiers->getStreamSettings()->watermark)
    {
        const auto & storage_snapshot = table_node ? table_node->getStorageSnapshot() : table_function_node->getStorageSnapshot();
        const auto & watermark = *modifiers->getStreamSettings()->watermark;

        if (const auto time_attribute = storage_snapshot->tryGetColumn(GetColumnsOptions::AllPhysical, watermark.time_attribute_column))
            sources.emplace(StreamColumn::TimeAttribute, *time_attribute);
    }

    return sources;
}

StreamColumnSources getStreamColumnSourcesOfTableFunction(const TableExpressionNodePtr & table_expression)
{
    if (!table_expression->as<TableFunctionNode>()->isResolved())
        throw Exception(ErrorCodes::ILLEGAL_STREAM,
            "A stream column cannot be read in the arguments of a table function: table function {} is not resolved yet",
            table_expression->as<TableFunctionNode>()->getTableFunctionName());

    return getStreamColumnSourcesOfTable(table_expression);
}

StreamColumnSources getStreamColumnSourcesOfQuery(const QueryNode & query_node)
{
    const auto & projection = query_node.getProjection().getNodes();
    StreamColumnSources sources;

    for (size_t i = 0; i < projection.size(); ++i)
        if (const auto stream_column = tryGetStreamColumnOfFunctionNode(projection[i]))
            sources.emplace(*stream_column, query_node.getProjectionColumns().at(i));

    return sources;
}

StreamColumnSources getStreamColumnSourcesOfFirst(const QueryTreeNodes & table_expressions)
{
    StreamColumnSources sources;

    for (const auto & table_expression : table_expressions)
        sources.merge(getStreamColumnSources(std::static_pointer_cast<ITableExpressionNode>(table_expression)));

    return sources;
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

StreamColumnSources getStreamColumnSources(const TableExpressionNodePtr & table_expression)
{
    if (table_expression->as<TableNode>())
        return getStreamColumnSourcesOfTable(table_expression);
    else if (table_expression->as<TableFunctionNode>())
        return getStreamColumnSourcesOfTableFunction(table_expression);
    else if (const auto * query_node = table_expression->as<QueryNode>())
        return getStreamColumnSourcesOfQuery(*query_node);
    else if (const auto * union_node = table_expression->as<UnionNode>())
        return getStreamColumnSourcesOfFirst(union_node->getQueries().getNodes());
    else if (const auto * array_join_node = table_expression->as<ArrayJoinNode>())
        return getStreamColumnSources(array_join_node->getTableExpressionNodeTyped());
    else if (const auto * join_node = table_expression->as<JoinNode>())
        return getStreamColumnSourcesOfFirst({join_node->getLeftTableExpressionNode(), join_node->getRightTableExpressionNode()});
    else if (const auto * cross_join_node = table_expression->as<CrossJoinNode>())
        return getStreamColumnSourcesOfFirst(cross_join_node->getTableExpressions());
    else if (table_expression->as<LambdaArgumentsNode>())
        return {};
    else if (table_expression->as<InterpolateNode>())
        return {};
    else
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "Unexpected table expression node {} for a stream column",
            table_expression->formatASTForErrorMessage());
}

}
