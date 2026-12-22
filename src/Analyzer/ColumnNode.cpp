#include <Analyzer/ColumnNode.h>
#include <Analyzer/TableNode.h>
#include <IO/Operators.h>
#include <IO/WriteBuffer.h>
#include <IO/WriteHelpers.h>
#include <Parsers/ASTIdentifier.h>
#include <Common/SipHash.h>
#include <Common/assert_cast.h>
#include <algorithm>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

ColumnNode::ColumnNode(
    NameAndTypePair column_,
    QueryTreeNodePtr expression_node_,
    TableExpressionNodeWeakPtr column_source_
)
    : IQueryTreeNode(QueryTreeNodeType::COLUMN, children_size)
    , column(std::move(column_))
{
    children[expression_child_index] = std::move(expression_node_);
    source = std::move(column_source_);
}

ColumnNode::ColumnNode(
    NameAndTypePair column_,
    TableExpressionNodeWeakPtr column_source_
)
    : ColumnNode(std::move(column_), nullptr /*expression_node*/, std::move(column_source_))
{}

TableExpressionNodePtr ColumnNode::getColumnSource() const
{
    auto lock = source.lock();
    if (!lock)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "Column {} {} query tree node does not have valid source node",
            column.name,
            column.type->getName());

    return lock;
}

TableExpressionNodePtr ColumnNode::getColumnSourceOrNull() const
{
    return source.lock();
}

void ColumnNode::dumpTreeImpl(WriteBuffer & buffer, FormatState & state, size_t indent) const
{
    buffer << std::string(indent, ' ') << "COLUMN id: " << state.getNodeId(this);

    if (hasAlias())
        buffer << ", alias: " << getAlias();

    buffer << ", column_name: " << column.name << ", result_type: " << column.type->getName();

    if (pushdown_metadata)
        for (const auto & name : pushdown_metadata->access_check_column_names)
            buffer << ", access_check_column: " << name;

    auto column_source_ptr = source.lock();
    if (column_source_ptr)
        buffer << ", source_id: " << state.getNodeId(column_source_ptr.get());

    const auto & expression = getExpression();

    if (expression)
    {
        buffer << '\n' << std::string(indent + 2, ' ') << "EXPRESSION\n";
        expression->dumpTreeImpl(buffer, state, indent + 4);
    }
}

bool ColumnNode::isEqualImpl(const IQueryTreeNode & rhs, CompareOptions /*compare_options*/) const
{
    const auto & rhs_typed = assert_cast<const ColumnNode &>(rhs);
    if (column.name != rhs_typed.column.name || !column.type->equals(*rhs_typed.column.type))
        return false;
    if (static_cast<bool>(pushdown_metadata) != static_cast<bool>(rhs_typed.pushdown_metadata))
        return false;
    return !pushdown_metadata
        || pushdown_metadata->access_check_column_names == rhs_typed.pushdown_metadata->access_check_column_names;
}

void ColumnNode::updateTreeHashImpl(HashState & hash_state, CompareOptions /*compare_options*/) const
{
    hash_state.update(column.name.size());
    hash_state.update(column.name);

    column.type->updateHash(hash_state);

    if (pushdown_metadata)
    {
        hash_state.update(pushdown_metadata->access_check_column_names.size());
        for (const auto & name : pushdown_metadata->access_check_column_names)
        {
            hash_state.update(name.size());
            hash_state.update(name);
        }
    }
}

void ColumnNode::setPushdownMetadata(VectorWithMemoryTracking<String> names, const IQueryTreeNode & original_lookup)
{
    std::sort(names.begin(), names.end());
    names.erase(std::unique(names.begin(), names.end()), names.end());
    pushdown_metadata = std::make_unique<PushdownMetadata>(std::move(names), original_lookup.clone());
}

QueryTreeNodePtr ColumnNode::cloneImpl() const
{
    auto cloned = std::make_shared<ColumnNode>(column, source);
    if (pushdown_metadata)
        cloned->pushdown_metadata = std::make_unique<PushdownMetadata>(*pushdown_metadata);
    return cloned;
}

ASTPtr ColumnNode::toASTImpl(const ConvertToASTOptions & options) const
{
    if (pushdown_metadata)
        return pushdown_metadata->original_node->toAST(options);
    std::vector<std::string> column_identifier_parts;

    auto column_source = getColumnSourceOrNull();
    if (column_source && options.fully_qualified_identifiers)
    {
        auto node_type = column_source->getNodeType();
        if (node_type == QueryTreeNodeType::TABLE ||
            node_type == QueryTreeNodeType::TABLE_FUNCTION ||
            node_type == QueryTreeNodeType::QUERY ||
            node_type == QueryTreeNodeType::UNION)
        {
            if (column_source->hasAlias())
            {
                column_identifier_parts = {column_source->getAlias()};
            }
            else if (auto * table_node = column_source->as<TableNode>())
            {
                if (!table_node->getTemporaryTableName().empty())
                {
                    column_identifier_parts = { table_node->getTemporaryTableName() };
                }
                else
                {
                    const auto & table_storage_id = table_node->getStorageID();
                    if (table_storage_id.hasDatabase() && options.qualify_indentifiers_with_database)
                        column_identifier_parts = { table_storage_id.getDatabaseName(), table_storage_id.getTableName() };
                    else
                        column_identifier_parts = { table_storage_id.getTableName() };
                }
            }
        }
    }

    column_identifier_parts.push_back(column.name);

    return make_intrusive<ASTIdentifier>(std::move(column_identifier_parts));
}

}
