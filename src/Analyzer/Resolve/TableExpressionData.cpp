#include <Analyzer/Resolve/TableExpressionData.h>
#include <DataTypes/subcolumnResolution.h>
#include <Common/Exception.h>
#include <Common/quoteString.h>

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
        for (auto & alias_column_name : populate_column_node_map(node_map, ephemeral_columns))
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

std::optional<AnalysisTableExpressionData::SubcolumnInfo> AnalysisTableExpressionData::tryGetSubcolumnInfo(std::string_view full_identifier_name) const
{
    ensureColumnMembershipSetsArePopulated();
    auto pairs = Nested::getAllColumnAndSubcolumnPairs(full_identifier_name);
    /// Use `column_names` as a fast existence check before forcing the
    /// `column_name_to_column_node` map to be built.
    if (std::ranges::none_of(pairs, [&](const auto & pair) { return column_names.contains(pair.first); }))
        return std::nullopt;

    const auto & node_map = getColumnNodeMap();
    auto find_among = [&](bool ephemeral) -> std::optional<SubcolumnInfo>
    {
        std::vector<std::string_view> claimant_names;
        for (auto [column_name, _] : pairs)
        {
            auto it = node_map.find(column_name);
            if (it != node_map.end() && !subcolumn_names.contains(String(column_name)) && !unresolved_alias_columns.contains(column_name)
                && !it->second->hasExpression() && ephemeral_columns.contains(column_name) == ephemeral)
                claimant_names.push_back(column_name);
        }

        NamesAndTypes claimants;
        if (claimant_names.size() == 1)
            claimants.emplace_back(String(claimant_names.front()), node_map.find(claimant_names.front())->second->getResultType());
        else if (claimant_names.size() > 1)
        {
            for (const auto & column : column_names_and_types)
            {
                if (std::ranges::contains(claimant_names, std::string_view(column.name))
                    && std::ranges::none_of(claimants, [&](const auto & claimant) { return claimant.name == column.name; }))
                    claimants.emplace_back(column.name, node_map.find(column.name)->second->getResultType());
            }
        }

        if (auto position = SubcolumnResolution::findColumnOfSubcolumn(full_identifier_name, claimants))
        {
            const auto & column = claimants[*position];
            auto subcolumn_name = full_identifier_name.substr(column.name.size() + 1);
            if (auto subcolumn_type = column.type->tryGetSubcolumnType(subcolumn_name))
                return SubcolumnInfo{tryGetColumnNode(column.name), subcolumn_name, subcolumn_type};
        }
        return std::nullopt;
    };

    if (auto info = find_among(/*ephemeral=*/ false))
        return info;
    if (auto info = find_among(/*ephemeral=*/ true))
        return info;

    for (auto [column_name, subcolumn_name] : pairs)
    {
        auto it = node_map.find(column_name);
        if (it == node_map.end())
            continue;
        /// The type is checked first: `tryGetColumnNode` resolves an ALIAS column, and this lookup is only a probe.
        if (auto subcolumn_type = it->second->getResultType()->tryGetSubcolumnType(subcolumn_name))
            return SubcolumnInfo{tryGetColumnNode(column_name), subcolumn_name, subcolumn_type};
    }

    return std::nullopt;
}

}
