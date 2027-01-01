#include <Analyzer/Resolve/TableExpressionData.h>
#include <Common/Exception.h>
#include <Common/StringUtils.h>
#include <Common/quoteString.h>
#include <Storages/ColumnsDescription.h>
#include <Storages/StorageInMemoryMetadata.h>
#include <Storages/StorageSnapshot.h>

#include <algorithm>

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
        auto key = lower_case_column_keys ? toLowerCopyASCII(name) : name;
        if (auto dot_position = key.find('.'); dot_position != std::string::npos)
            first_parts.emplace(key.substr(0, dot_position));
        name_to_position.emplace(std::move(key), position);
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

ColumnNodePtr AnalysisTableExpressionData::buildColumnNode(const NameAndTypePair & column) const
{
    auto column_node = std::make_shared<ColumnNode>(column, column_source);

    /// Registered before the node is added to the map, so that a node in the map is always resolved on request.
    const auto & column_default = storage_snapshot->metadata->getColumns().getDefault(column.name);
    if (column_default && column_default->kind == ColumnDefaultKind::Alias)
        unresolved_alias_columns.insert(column.name);

    addColumnNode(column_name_to_column_node, column_node);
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
            /// With lower-cased keys the entry can be another column, and `addColumnNode` compares the names.
            if (lower_case_column_keys || !column_name_to_column_node.contains(column_name_and_type.name))
                buildColumnNode(column_name_and_type);
        }
    }

    column_node_map_complete = true;
    return column_name_to_column_node;
}

ColumnNodePtr AnalysisTableExpressionData::tryGetColumnNode(std::string_view column_name) const
{
    /// Whether a name is ambiguous depends on all the columns.
    if (lower_case_column_keys)
        getColumnNodeMap();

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
        column_node = buildColumnNode(*column);
    }
    else
    {
        return nullptr;
    }

    resolveAliasColumnIfNeeded(column_node);
    return column_node;
}

void AnalysisTableExpressionData::resolveAliasColumnIfNeeded(const ColumnNodePtr & column_node) const
{
    /// The real name: the key of the map can be lower-cased.
    const auto & column_name = column_node->getColumnName();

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
        unresolved_alias_columns.erase(column_name);
    }
}

std::optional<AnalysisTableExpressionData::SubcolumnInfo> AnalysisTableExpressionData::tryGetSubcolumnInfo(std::string_view full_identifier_name) const
{
    for (auto [column_name, subcolumn_name] : Nested::getAllColumnAndSubcolumnPairs(full_identifier_name))
    {
        const auto * column = tryGetColumnNameAndType(column_name);
        if (!column || tryGetAmbiguousColumns(column_name))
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

void AnalysisTableExpressionData::addColumnNode(ColumnNameToColumnNodeMap & node_map, ColumnNodePtr column_node) const
{
    const auto & column_name = column_node->getColumnName();
    if (!lower_case_column_keys)
    {
        node_map.emplace(column_name, std::move(column_node));
        return;
    }

    auto key = toLowerCopyASCII(column_name);

    if (auto ambiguous_it = ambiguous_columns.find(key); ambiguous_it != ambiguous_columns.end())
    {
        auto has_same_name = [&](const auto & node) { return node->getColumnName() == column_name; };
        if (std::ranges::none_of(ambiguous_it->second, has_same_name))
            ambiguous_it->second.push_back(std::move(column_node));
        return;
    }

    auto [it, inserted] = node_map.try_emplace(std::move(key), column_node);
    if (inserted || it->second->getColumnName() == column_name)
        return;

    auto & nodes = ambiguous_columns[it->first];
    nodes.push_back(std::move(it->second));
    nodes.push_back(std::move(column_node));
    node_map.erase(it);
}

ColumnNodePtr AnalysisTableExpressionData::tryGetColumnNodeByRealName(const std::string & column_name) const
{
    if (!lower_case_column_keys)
        return tryGetColumnNode(column_name);

    auto key = toLowerCopyASCII(column_name);

    /// Builds the map, and `ambiguous_columns` with it.
    const auto & node_map = getColumnNodeMap();
    if (const auto * nodes = tryGetAmbiguousColumns(key))
    {
        for (const auto & node : *nodes)
        {
            if (node->getColumnName() == column_name)
            {
                resolveAliasColumnIfNeeded(node);
                return node;
            }
        }
        return nullptr;
    }

    auto it = node_map.find(key);
    if (it == node_map.end() || it->second->getColumnName() != column_name)
        return nullptr;
    return tryGetColumnNode(key);
}

const VectorWithMemoryTracking<ColumnNodePtr> * AnalysisTableExpressionData::tryGetAmbiguousColumns(std::string_view key) const
{
    if (!lower_case_column_keys)
        return nullptr;

    getColumnNodeMap();
    auto it = ambiguous_columns.find(key);
    return it == ambiguous_columns.end() ? nullptr : &it->second;
}

}
