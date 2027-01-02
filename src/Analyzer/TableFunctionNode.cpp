#include <Analyzer/TableFunctionNode.h>
#include <Analyzer/Identifier.h>

#include <Common/assert_cast.h>
#include <Common/SipHash.h>

#include <DataTypes/IDataType.h>
#include <DataTypes/Utils.h>

#include <IO/WriteBuffer.h>
#include <IO/WriteHelpers.h>
#include <IO/Operators.h>

#include <Storages/IStorage.h>
#include <Storages/StorageView.h>

#include <TableFunctions/ITableFunction.h>

#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTSelectQuery.h>
#include <Parsers/ASTSelectWithUnionQuery.h>
#include <Parsers/ASTSetQuery.h>
#include <Parsers/ASTSubquery.h>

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

    if (isUnionOfConstants())
        buffer << ", is_union_of_constants: 1";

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
    result->union_of_constants = union_of_constants;
    result->union_of_constants_read_row_per_stream = union_of_constants_read_row_per_stream;

    return result;
}

void TableFunctionNode::setUnionOfConstants(
    ASTPtr list_of_selects, VectorWithMemoryTracking<String> column_names, UnionOfConstantsConstantColumns constant_columns)
{
    union_of_constants = std::make_shared<const UnionOfConstants>(std::move(list_of_selects), std::move(column_names), std::move(constant_columns));
}

std::optional<size_t> TableFunctionNode::tryGetUnionOfConstantsColumnIndex(std::string_view column_name) const
{
    if (!union_of_constants)
        return {};

    const auto & column_names = union_of_constants->column_names;
    for (size_t index = 0; index < column_names.size(); ++index)
        if (column_names[index] == column_name)
            return index;

    return {};
}

std::optional<size_t> TableFunctionNode::tryGetUnionOfConstantsColumnIndex(const IColumn & column, const DataTypePtr & type, std::string_view name) const
{
    if (!union_of_constants)
        return {};

    std::optional<size_t> result;

    const String type_name = type->getName();
    for (const auto & constant_column : union_of_constants->constant_columns)
    {
        if (constant_column.type_name != type_name || !isSameValue(*constant_column.column, *type, 0, column, *type, 0))
            continue;

        if (constant_column.name == name)
            return constant_column.column_index;

        if (!result)
            result = constant_column.column_index;
    }

    return result;
}

const ASTPtr & TableFunctionNode::getUnionOfConstantsFirstLiteral(size_t column_index) const
{
    if (!union_of_constants)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Table function {} does not stand for a chain of UNION of constants", table_function_name);

    return union_of_constants->list_of_selects->children.front()->as<const ASTSelectQuery &>().select()->children.at(column_index);
}

ASTPtr TableFunctionNode::getUnionOfConstantsQueries(const UnionOfConstantsColumns & columns) const
{
    if (!union_of_constants)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Table function {} does not stand for a chain of UNION of constants", table_function_name);

    const auto & selects = union_of_constants->list_of_selects->children;

    /// The queries are written anew. The literals are copies of the literals of the chain, so that they are of
    /// the same types, and only the first query names the columns, as it is where the names of the columns of `UNION` are from.
    auto list_of_selects = make_intrusive<ASTExpressionList>();
    list_of_selects->children.reserve(selects.size());

    for (size_t row = 0; row < selects.size(); ++row)
    {
        const auto & literals = selects[row]->as<const ASTSelectQuery &>().select()->children;

        auto select_expression_list = make_intrusive<ASTExpressionList>();
        select_expression_list->children.reserve(columns.size());
        for (const auto & column : columns)
        {
            auto expression = column.expression ? column.expression->clone() : literals.at(column.column_index)->clone();
            expression->setAlias(row == 0 ? column.alias : String());
            select_expression_list->children.push_back(std::move(expression));
        }

        auto select_query = make_intrusive<ASTSelectQuery>();
        select_query->setExpression(ASTSelectQuery::Expression::SELECT, std::move(select_expression_list));
        list_of_selects->children.push_back(std::move(select_query));
    }

    return list_of_selects;
}

static ASTPtr makeQueryOfUnionAll(ASTPtr list_of_selects)
{
    auto select_with_union_query = make_intrusive<ASTSelectWithUnionQuery>();
    select_with_union_query->union_mode = SelectUnionMode::UNION_ALL;
    select_with_union_query->is_normalized = true;
    select_with_union_query->children.push_back(std::move(list_of_selects));
    select_with_union_query->list_of_selects = select_with_union_query->children.back();
    return select_with_union_query;
}

ASTPtr TableFunctionNode::getUnionOfConstantsAsQuery(const Names & names) const
{
    UnionOfConstantsColumns columns;
    columns.reserve(names.size());
    for (const auto & name : names)
    {
        auto column_index = tryGetUnionOfConstantsColumnIndex(name);
        if (!column_index)
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Table function {} does not stand for a chain of UNION of constants with a column {}", table_function_name, name);

        columns.push_back({.column_index = *column_index, .expression = nullptr, .alias = name});
    }

    return makeQueryOfUnionAll(getUnionOfConstantsQueries(columns));
}

ASTPtr TableFunctionNode::getUnionOfConstantsAsSubquery() const
{
    if (!union_of_constants)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Table function {} does not stand for a chain of UNION of constants", table_function_name);

    /// The columns are named after the columns of the table function, as the query that reads the table function
    /// refers to them. That query has the `SETTINGS` clause of the chain.
    const auto & column_names = union_of_constants->column_names;

    UnionOfConstantsColumns columns;
    columns.reserve(column_names.size());
    for (size_t index = 0; index < column_names.size(); ++index)
        columns.push_back({.column_index = index, .expression = nullptr, .alias = column_names[index]});

    return make_intrusive<ASTSubquery>(makeQueryOfUnionAll(getUnionOfConstantsQueries(columns)));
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
