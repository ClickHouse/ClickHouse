#include <Analyzer/Resolve/TableExpressionData.h>
#include <DataTypes/subcolumnResolution.h>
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
        if (lower_case_column_keys)
        {
            auto key = toLowerCopyASCII(column_name_and_type.name);
            column_identifier_first_parts.insert(Identifier(key).at(0));
            column_names.insert(std::move(key));
            continue;
        }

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
        for (auto & alias_column_name : populate_column_node_map(*this, node_map))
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

    resolveAliasColumnIfNeeded(it->second);
    return it->second;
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

    auto unresolved_it = unresolved_alias_columns.find(column_name);
    if (unresolved_it != unresolved_alias_columns.end())
    {
        /// A copy of this data shares the nodes of the map, and could have resolved this column already.
        if (!column_node->hasExpression())
            resolve_alias_column(column_node);
        /// Erased after resolving, so the column stays unresolved when its resolution throws.
        unresolved_alias_columns.erase(unresolved_it);
    }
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
    /// The columns go by their keys in `node_map`, which can be lower-cased, as `full_identifier_name` is.
    std::vector<std::string_view> claimant_keys;
    for (auto [column_key, _] : pairs)
    {
        auto it = node_map.find(column_key);
        if (it != node_map.end() && isSubcolumnClaimant(it->second))
            claimant_keys.push_back(column_key);
    }

    NamesAndTypes claimants;
    if (claimant_keys.size() == 1)
        claimants.emplace_back(String(claimant_keys.front()), node_map.find(claimant_keys.front())->second->getResultType());
    else if (claimant_keys.size() > 1)
    {
        for (const auto & column : column_names_and_types)
        {
            auto key = lower_case_column_keys ? toLowerCopyASCII(column.name) : column.name;
            if (std::ranges::contains(claimant_keys, std::string_view(key))
                && std::ranges::none_of(claimants, [&](const auto & claimant) { return claimant.name == key; }))
                claimants.emplace_back(key, node_map.find(key)->second->getResultType());
        }
    }

    if (auto position = SubcolumnResolution::findColumnOfSubcolumn(full_identifier_name, claimants))
    {
        const auto & column = claimants[*position];
        auto subcolumn_name = full_identifier_name.substr(column.name.size() + 1);
        if (auto subcolumn_type = column.type->tryGetSubcolumnType(subcolumn_name))
            return SubcolumnInfo{tryGetColumnNode(column.name), subcolumn_name, subcolumn_type};
    }

    for (auto [column_key, subcolumn_name] : pairs)
    {
        auto it = node_map.find(column_key);
        if (it == node_map.end())
            continue;
        /// The type is checked first: `tryGetColumnNode` resolves an ALIAS column, and this lookup is only a probe.
        if (auto subcolumn_type = it->second->getResultType()->tryGetSubcolumnType(subcolumn_name))
            return SubcolumnInfo{tryGetColumnNode(column_key), subcolumn_name, subcolumn_type};
    }

    return std::nullopt;
}

ColumnNodePtr AnalysisTableExpressionData::tryGetColumnOfSubcolumn(std::string_view real_name) const
{
    /// The name is exact, so a column that differs from another one only in case can have it.
    auto find_column_node = [&](const String & column_name) -> ColumnNodePtr
    {
        auto key = lower_case_column_keys ? toLowerCopyASCII(column_name) : column_name;
        if (auto it = getColumnNodeMap().find(key); it != getColumnNodeMap().end())
            return it->second;
        if (const auto * nodes = tryGetAmbiguousColumns(key))
            if (auto it = std::ranges::find(*nodes, column_name, [](const auto & node) { return node->getColumnName(); }); it != nodes->end())
                return *it;
        return nullptr;
    };

    NamesAndTypes claimants;
    std::vector<ColumnNodePtr> claimant_nodes;
    for (const auto & column : column_names_and_types)
    {
        if (real_name.size() <= column.name.size() || !real_name.starts_with(column.name) || real_name[column.name.size()] != '.')
            continue;

        if (auto column_node = find_column_node(column.name); column_node && isSubcolumnClaimant(column_node))
        {
            claimants.push_back(column);
            claimant_nodes.push_back(std::move(column_node));
        }
    }

    auto position = SubcolumnResolution::findColumnOfSubcolumn(real_name, claimants);
    if (!position || !claimants[*position].type->hasSubcolumn(real_name.substr(claimants[*position].name.size() + 1)))
        return nullptr;

    return claimant_nodes[*position];
}

bool AnalysisTableExpressionData::isSubcolumnClaimant(const ColumnNodePtr & column_node) const
{
    return !column_node->getColumn().isSubcolumn() && !column_node->hasExpression()
        && !unresolved_alias_columns.contains(column_node->getColumnName());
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
