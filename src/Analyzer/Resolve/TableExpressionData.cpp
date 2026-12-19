#include <Analyzer/Resolve/TableExpressionData.h>
#include <Common/Exception.h>
#include <Common/StringUtils.h>
#include <Common/quoteString.h>

#include <algorithm>

namespace DB
{

namespace ErrorCodes
{
    extern const int CYCLIC_ALIASES;
}

void AnalysisTableExpressionData::ensureColumnMembershipSetsArePopulated() const
{
    if (column_membership_sets_populated)
        return;
    column_names.reserve(column_names_and_types.size());
    column_identifier_first_parts.reserve(column_names_and_types.size());
    for (const auto & column_name_and_type : column_names_and_types)
    {
        column_names.insert(column_name_and_type.name);
        Identifier column_name_identifier(column_name_and_type.name);
        column_identifier_first_parts.insert(column_name_identifier.at(0));
    }
    column_membership_sets_populated = true;
}

const ColumnNameToColumnNodeMap & AnalysisTableExpressionData::getColumnNodeMap() const
{
    if (column_name_to_column_node.has_value())
        return *column_name_to_column_node;
    /// Emplace the (initially empty) map before invoking the populator, so that a re-entrant
    /// call finds the map present.
    auto & node_map = column_name_to_column_node.emplace();
    ensureColumnMembershipSetsArePopulated();
    if (populate_column_node_map)
    {
        for (auto & alias_column_name : populate_column_node_map(node_map))
            unresolved_alias_columns.insert(std::move(alias_column_name));
    }
    return node_map;
}

ColumnNodePtr AnalysisTableExpressionData::tryGetColumnNode(std::string_view column_name) const
{
    const auto & node_map = getColumnNodeMap();
    auto it = node_map.find(column_name);
    if (it == node_map.end())
        return nullptr;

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

    auto unresolved_it = unresolved_alias_columns.find(column_name);
    if (unresolved_it != unresolved_alias_columns.end())
    {
        /// A copy of this data shares the nodes of the map, and could have resolved this column already.
        /// `node_map` is not changed by the resolution (only the nodes in it), so `it` remains valid.
        if (!it->second->hasExpression())
            resolve_alias_column(it->second);
        /// Erased after resolving, so the column stays unresolved when its resolution throws.
        unresolved_alias_columns.erase(unresolved_it);
    }

    return it->second;
}

void AnalysisTableExpressionData::setColumnNodeMapPopulator(ColumnNodeMapPopulator populator, AliasColumnResolver alias_column_resolver)
{
    populate_column_node_map = std::move(populator);
    resolve_alias_column = std::move(alias_column_resolver);
}

ColumnNameToColumnNodeMap & AnalysisTableExpressionData::emplaceColumnNodeMap() const
{
    return column_name_to_column_node.emplace();
}

NamesAndTypes AnalysisTableExpressionData::getColumnsIgnoringCase(std::string_view column_name) const
{
    if (!lowercase_column_name_to_positions)
    {
        auto & index = lowercase_column_name_to_positions.emplace();
        index.reserve(column_names_and_types.size());
        for (size_t i = 0; i < column_names_and_types.size(); ++i)
            index[toLowerCopyASCII(column_names_and_types[i].name)].push_back(i);
    }

    NamesAndTypes result;
    auto it = lowercase_column_name_to_positions->find(toLowerCopyASCII(column_name));
    if (it == lowercase_column_name_to_positions->end())
        return result;

    for (size_t position : it->second)
    {
        const auto & column = column_names_and_types[position];
        bool is_duplicate = std::ranges::any_of(result, [&](const auto & added) { return added.name == column.name; });
        if (!is_duplicate)
            result.push_back(column);
    }
    return result;
}

}
