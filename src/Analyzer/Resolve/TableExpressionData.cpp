#include <Analyzer/Resolve/TableExpressionData.h>
#include <Common/Exception.h>
#include <Common/StringUtils.h>
#include <Common/quoteString.h>

#include <algorithm>

namespace DB
{

namespace ErrorCodes
{
    extern const int AMBIGUOUS_IDENTIFIER;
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

    checkColumnIsUnambiguous(it->second);
    resolveAliasColumnIfNeeded(it->second);
    return it->second;
}

void AnalysisTableExpressionData::checkColumnIsUnambiguous(const ColumnNodePtr & column_node) const
{
    /// The real name: the key of the map can be lower-cased.
    const auto & column_name = column_node->getColumnName();
    if (conflicting_column_names.contains(column_name))
        throw Exception(ErrorCodes::AMBIGUOUS_IDENTIFIER,
            "Column {} is ambiguous: the subquery returns several different columns with this name. Use different aliases to read them",
            backQuote(column_name));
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
                checkColumnIsUnambiguous(node);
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
