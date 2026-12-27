#include <Analyzer/TableFunctionNode.h>
#include <Analyzer/Identifier.h>

#include <Common/assert_cast.h>
#include <Common/SipHash.h>

#include <IO/WriteBuffer.h>
#include <IO/WriteHelpers.h>
#include <IO/Operators.h>

#include <Storages/IStorage.h>
#include <Storages/StorageView.h>

#include <TableFunctions/ITableFunction.h>

#include <Parsers/ASTFunction.h>
#include <Parsers/ASTSetQuery.h>

#include <Interpreters/Context.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace
{

/// An unqualified parameterized-view name re-resolves against the receiving server's default
/// database, so it is sent qualified. Only a 2-part result is resolvable as a parameterized view,
/// so a dotted database name is left alone.
bool isSentQualified(const TableFunctionNode & node)
{
    if (!node.isParameterizedView() || node.getTableFunctionName().contains('.'))
        return false;

    const auto & storage_id = node.getStorageID();
    return storage_id.hasDatabase() && !storage_id.getDatabaseName().contains('.');
}

}

TableFunctionNode::TableFunctionNode(String table_function_name_)
    : ITableExpressionNode(QueryTreeNodeType::TABLE_FUNCTION, children_size)
    , table_function_name(std::move(table_function_name_))
    , storage_id("system", "one")
{
    children[arguments_child_index] = std::make_shared<ListNode>();
}

void TableFunctionNode::resolve(TableFunctionPtr table_function_value, StoragePtr storage_value, ContextPtr context, VectorWithMemoryTracking<size_t> unresolved_arguments_indexes_)
{
    table_function = std::move(table_function_value);
    storage = std::move(storage_value);
    storage_id = storage->getStorageID();
    /// A parameterized view is resolved as a table function node but has no `ITableFunction` object
    /// (see `QueryAnalyzer::resolveTableFunction`), and it cannot be the coordinated read itself.
    parallel_replicas_read_id = table_function ? table_function->getParallelReplicasReadID() : std::nullopt;
    unresolved_arguments_indexes = std::move(unresolved_arguments_indexes_);
    external_tables_isolated = context->areExternalTablesIsolated();

    const auto metadata_snapshot = storage->getInMemoryMetadataPtr(context, false);
    storage_snapshot = storage->getStorageSnapshot(metadata_snapshot, context);
}

void TableFunctionNode::setTableExpressionModifiers(TableExpressionModifiers table_expression_modifiers_value)
{
    table_expression_modifiers = std::move(table_expression_modifiers_value);
}

const StorageID & TableFunctionNode::getStorageID() const
{
    if (!storage)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Table function node {} is not resolved", table_function_name);

    return storage_id;
}

const StorageSnapshotPtr & TableFunctionNode::getStorageSnapshot() const
{
    if (!storage)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Table function node {} is not resolved", table_function_name);

    return storage_snapshot;
}

bool TableFunctionNode::isParameterizedView() const
{
    const auto * storage_view = storage ? storage->as<StorageView>() : nullptr;
    return storage_view && storage_view->isParameterizedView();
}

void TableFunctionNode::dumpTreeImpl(WriteBuffer & buffer, FormatState & format_state, size_t indent) const
{
    buffer << std::string(indent, ' ') << "TABLE_FUNCTION id: " << format_state.getNodeId(this);

    if (hasAlias())
        buffer << ", alias: " << getAlias();

    buffer << ", table_function_name: " << table_function_name;

    if (table_expression_modifiers)
    {
        buffer << ", ";
        table_expression_modifiers->dump(buffer);
    }

    const auto & arguments = getArguments();
    if (!arguments.getNodes().empty())
    {
        buffer << '\n' << std::string(indent + 2, ' ') << "ARGUMENTS\n";
        arguments.dumpTreeImpl(buffer, format_state, indent + 4);
    }

    if (!settings_changes.empty())
    {
        buffer << '\n' << std::string(indent + 2, ' ') << "SETTINGS";
        for (const auto & change : settings_changes)
            buffer << fmt::format(" {}={}", change.name, fieldToString(change.value));
    }
}

bool TableFunctionNode::isEqualImpl(const IQueryTreeNode & rhs, CompareOptions) const
{
    const auto & rhs_typed = assert_cast<const TableFunctionNode &>(rhs);

    /// A parameterized view is identified by its storage, whether it is spelled `pv` or `db.pv`.
    const bool both_parameterized_views = isParameterizedView() && rhs_typed.isParameterizedView();
    if (!both_parameterized_views && table_function_name != rhs_typed.table_function_name)
        return false;

    if (storage && rhs_typed.storage && storage_id != rhs_typed.storage_id)
        return false;

    if (settings_changes != rhs_typed.settings_changes)
        return false;

    if (external_tables_isolated != rhs_typed.external_tables_isolated)
        return false;

    return table_expression_modifiers == rhs_typed.table_expression_modifiers;
}

void TableFunctionNode::updateTreeHashImpl(HashState & state, CompareOptions) const
{
    const auto full_name = storage ? storage_id.getFullNameNotQuoted() : String{};

    /// Hash the name `toASTImpl` sends to other servers: `IN` set names derive from this hash.
    const auto & name = isSentQualified(*this) ? full_name : table_function_name;
    state.update(name.size());
    state.update(name);

    if (storage)
    {
        state.update(full_name.size());
        state.update(full_name);
    }

    if (table_expression_modifiers)
        table_expression_modifiers->updateTreeHash(state);

    state.update(settings_changes.size());
    for (const auto & change : settings_changes)
    {
        state.update(change.name.size());
        state.update(change.name);
        state.update(change.shorthand);

        const auto & value_dump = change.value.dump();
        state.update(value_dump.size());
        state.update(value_dump);
    }

    /// Other hashes stay as an older server computes them.
    if (external_tables_isolated)
        state.update(external_tables_isolated);
}

QueryTreeNodePtr TableFunctionNode::cloneImpl() const
{
    auto result = std::make_shared<TableFunctionNode>(table_function_name);

    result->storage = storage;
    result->storage_id = storage_id;
    result->parallel_replicas_read_id = parallel_replicas_read_id;
    result->storage_snapshot = storage_snapshot;
    result->table_expression_modifiers = table_expression_modifiers;
    result->settings_changes = settings_changes;
    result->unresolved_arguments_indexes = unresolved_arguments_indexes;
    result->is_compound_name = is_compound_name;
    result->external_tables_isolated = external_tables_isolated;

    return result;
}

ASTPtr TableFunctionNode::toASTImpl(const ConvertToASTOptions & options) const
{
    auto table_function_ast = make_intrusive<ASTFunction>();

    /// A parameterized view whose name or database name has a dot is sent unqualified: one function name cannot be `db`.`v.x`.
    /// Another server resolves it again (`v.x` as `v`.`x` first, then in its default database): the query fails or reads another view.
    table_function_ast->name = isSentQualified(*this) ? storage_id.getFullNameNotQuoted() : table_function_name;
    /// A parameterized view's name is compound when the analyzer split it as `db.view`, not when it is the view's whole name (`v.x`).
    if (isParameterizedView())
        table_function_ast->setIsCompoundName(
            Identifier{table_function_ast->name}.getPartsSize() == 2 && storage_id.getTableName() != table_function_ast->name);
    else
        table_function_ast->setIsCompoundName(is_compound_name);

    const auto & arguments = getArguments();
    table_function_ast->children.push_back(arguments.toAST(options));
    table_function_ast->arguments = table_function_ast->children.back();

    if (!settings_changes.empty())
    {
        auto settings_ast = make_intrusive<ASTSetQuery>();
        settings_ast->changes = settings_changes;
        settings_ast->is_standalone = false;
        table_function_ast->arguments->children.push_back(std::move(settings_ast));
    }

    return table_function_ast;
}

}
