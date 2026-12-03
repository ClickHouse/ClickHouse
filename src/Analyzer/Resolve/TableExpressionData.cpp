#include <Analyzer/Resolve/TableExpressionData.h>
#include <Common/Exception.h>
#include <Common/quoteString.h>
#include <Storages/ColumnsDescription.h>
#include <Storages/StorageInMemoryMetadata.h>
#include <Storages/StorageSnapshot.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int CYCLIC_ALIASES;
}

void AnalysisTableExpressionData::ensureColumnIndexIsBuilt() const
{
    if (column_index_built)
        return;

    decltype(column_name_to_position) name_to_position;
    decltype(compound_column_name_first_parts) first_parts;
    name_to_position.reserve(column_names_and_types.size());
    for (size_t position = 0; position < column_names_and_types.size(); ++position)
    {
        const auto & name = column_names_and_types[position].name;
        name_to_position.emplace(name, position);
        /// For a name without a dot `Identifier(name).at(0)` is the name itself, which `hasColumn` answers.
        if (auto dot_position = name.find('.'); dot_position != std::string::npos)
            first_parts.emplace(name.substr(0, dot_position));
    }

    column_name_to_position = std::move(name_to_position);
    compound_column_name_first_parts = std::move(first_parts);
    column_index_built = true;
}

const NameAndTypePair * AnalysisTableExpressionData::tryGetColumnNameAndType(std::string_view column_name) const
{
    ensureColumnIndexIsBuilt();
    auto it = column_name_to_position.find(column_name);
    if (it == column_name_to_position.end())
        return nullptr;
    return &column_names_and_types[it->second];
}

bool AnalysisTableExpressionData::hasColumn(std::string_view column_name) const
{
    return tryGetColumnNameAndType(column_name) != nullptr;
}

bool AnalysisTableExpressionData::isFirstPartOfCompoundColumnName(std::string_view name) const
{
    ensureColumnIndexIsBuilt();
    return compound_column_name_first_parts.contains(name);
}

bool AnalysisTableExpressionData::isSubcolumnName(std::string_view column_name) const
{
    if (!storage_snapshot)
        return false;

    if (!subcolumn_names)
    {
        decltype(subcolumn_names)::value_type names;
        const auto & columns_description = storage_snapshot->metadata->getColumns();
        for (const auto & column_name_and_type : column_names_and_types)
            for (const auto & subcolumn : columns_description.getSubcolumns(column_name_and_type.name))
                names.insert(subcolumn.name);
        subcolumn_names = std::move(names);
    }

    return subcolumn_names->contains(column_name);
}

ColumnNodePtr AnalysisTableExpressionData::addColumnNode(const NameAndTypePair & column) const
{
    auto column_node = std::make_shared<ColumnNode>(column, column_source);

    /// Registered before the node is added to the map, so that a node in the map is always resolved on request.
    const auto & column_default = storage_snapshot->metadata->getColumns().getDefault(column.name);
    if (column_default && column_default->kind == ColumnDefaultKind::Alias)
        unresolved_alias_columns.insert(column.name);

    column_name_to_column_node.emplace(column.name, column_node);
    return column_node;
}

const ColumnNameToColumnNodeMap & AnalysisTableExpressionData::getColumnNodeMap() const
{
    if (column_node_map_complete)
        return column_name_to_column_node;

    if (column_source)
    {
        column_name_to_column_node.reserve(column_names_and_types.size());
        for (const auto & column_name_and_type : column_names_and_types)
        {
            /// Keeps the nodes already returned by `tryGetColumnNode`, and the first of the columns with the same name.
            if (!column_name_to_column_node.contains(column_name_and_type.name))
                addColumnNode(column_name_and_type);
        }
    }

    column_node_map_complete = true;
    return column_name_to_column_node;
}

ColumnNodePtr AnalysisTableExpressionData::tryGetColumnNode(std::string_view column_name) const
{
    ColumnNodePtr column_node;
    if (auto it = column_name_to_column_node.find(column_name); it != column_name_to_column_node.end())
    {
        column_node = it->second;
    }
    else if (column_node_map_complete)
    {
        return nullptr;
    }
    else if (const auto * column = tryGetColumnNameAndType(column_name))
    {
        chassert(column_source);
        column_node = addColumnNode(*column);
    }
    else
    {
        return nullptr;
    }

    /// Checked before `unresolved_alias_columns`: a copy of this data may have started the resolution.
    auto in_resolution_it = std::ranges::find(alias_columns_in_resolution, column_name);
    if (in_resolution_it != alias_columns_in_resolution.end())
    {
        std::string cycle;
        for (; in_resolution_it != alias_columns_in_resolution.end(); ++in_resolution_it)
            cycle += backQuote(*in_resolution_it) + " -> ";
        cycle += backQuote(column_name);
        throw Exception(ErrorCodes::CYCLIC_ALIASES, "Cyclic aliases: {}", cycle);
    }

    if (unresolved_alias_columns.contains(column_name))
    {
        /// A copy of this data shares the nodes built before the copy, and could have resolved this column already.
        if (!column_node->hasExpression())
            resolve_alias_column(column_node);
        /// Erased after resolving, so the column stays unresolved when its resolution throws.
        /// Found again, because the resolution can add other columns to the set.
        if (auto unresolved_it = unresolved_alias_columns.find(column_name); unresolved_it != unresolved_alias_columns.end())
            unresolved_alias_columns.erase(unresolved_it);
    }

    return column_node;
}

std::optional<AnalysisTableExpressionData::SubcolumnInfo> AnalysisTableExpressionData::tryGetSubcolumnInfo(std::string_view full_identifier_name) const
{
    for (auto [column_name, subcolumn_name] : Nested::getAllColumnAndSubcolumnPairs(full_identifier_name))
    {
        const auto * column = tryGetColumnNameAndType(column_name);
        if (!column)
            continue;

        DataTypePtr column_type = column->type;
        if (auto it = column_name_to_column_node.find(column_name); it != column_name_to_column_node.end())
            column_type = it->second->getResultType();

        /// The type is checked first: `tryGetColumnNode` resolves an ALIAS column, and this lookup is only a probe.
        if (auto subcolumn_type = column_type->tryGetSubcolumnType(subcolumn_name))
            return SubcolumnInfo{tryGetColumnNode(column_name), subcolumn_name, subcolumn_type};
    }

    return std::nullopt;
}

void AnalysisTableExpressionData::setTableColumnsSource(
    TableExpressionNodePtr column_source_, StorageSnapshotPtr storage_snapshot_, AliasColumnResolver alias_column_resolver)
{
    column_source = std::move(column_source_);
    storage_snapshot = std::move(storage_snapshot_);
    resolve_alias_column = std::move(alias_column_resolver);
}

ColumnNameToColumnNodeMap & AnalysisTableExpressionData::emplaceColumnNodeMap() const
{
    column_name_to_column_node.clear();
    column_node_map_complete = true;
    return column_name_to_column_node;
}

}
