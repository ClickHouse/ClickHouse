#include <Analyzer/Resolve/CaseInsensitiveResolution.h>

#include <Analyzer/ArrayJoinNode.h>
#include <Analyzer/IQueryTreeNode.h>
#include <Analyzer/JoinNode.h>
#include <Analyzer/QueryNode.h>
#include <Analyzer/TableNode.h>

#include <Analyzer/Resolve/IdentifierResolveScope.h>
#include <Analyzer/Resolve/IdentifierResolver.h>
#include <Analyzer/Resolve/TableExpressionData.h>

#include <Common/Exception.h>
#include <Common/StringUtils.h>
#include <Core/Settings.h>
#include <DataTypes/IDataType.h>
#include <Interpreters/Context.h>
#include <Interpreters/MaterializedCTE.h>

#include <fmt/ranges.h>

#include <algorithm>

namespace DB
{

namespace Setting
{
    extern const SettingsBool enable_case_insensitive_identifiers;
    extern const SettingsBool enable_table_namespaces;
}

namespace ErrorCodes
{
    extern const int AMBIGUOUS_IDENTIFIER;
}

bool isCaseInsensitiveIdentifiersSettingActive(const ContextPtr & context)
{
    return context->getSettingsRef()[Setting::enable_case_insensitive_identifiers]
        && context->getClientInfo().query_kind != ClientInfo::QueryKind::SECONDARY_QUERY;
}

namespace
{

using Parts = std::vector<std::string>;

String joinParts(const Parts & parts, size_t begin, size_t end)
{
    String result;
    for (size_t i = begin; i < end; ++i)
    {
        if (i != begin)
            result += '.';
        result += parts[i];
    }
    return result;
}

/// Appends `canonical` cut at the byte offsets of `parts[begin, end)`.
/// `canonical` is equal to these parts joined with dots ignoring ASCII case, so the lengths are the same.
void appendRespelledParts(Parts & result, const Parts & parts, size_t begin, size_t end, std::string_view canonical)
{
    size_t offset = 0;
    for (size_t i = begin; i < end; ++i)
    {
        result.emplace_back(canonical.substr(offset, parts[i].size()));
        offset += parts[i].size() + 1;
    }
}

/// Spellings of the subcolumn path `parts[begin, ...)` of `type`: as written if it is a subcolumn or the type
/// is unknown, otherwise the static subcolumns equal to it ignoring case (none if there is no such subcolumn).
std::vector<Parts> respellSubcolumnPath(const DataTypePtr & type, const Parts & parts, size_t begin)
{
    std::vector<Parts> result;

    if (type && begin < parts.size())
    {
        auto path = joinParts(parts, begin, parts.size());
        if (!type->hasSubcolumn(path))
        {
            for (const auto & subcolumn_name : CaseInsensitiveResolution::collectSubcolumnCandidates(type, path))
                appendRespelledParts(result.emplace_back(), parts, begin, parts.size(), subcolumn_name);
            return result;
        }
    }

    result.emplace_back(parts.begin() + begin, parts.end());
    return result;
}

/// Candidates where `parts[begin, ...)` is a column of the table expression, with `qualifier` put before it.
/// The column is the longest prefix by parts that matches some column names.
void collectColumnCandidates(
    const Parts & parts,
    size_t begin,
    const Parts & qualifier,
    const AnalysisTableExpressionData & table_expression_data,
    Identifiers & candidates)
{
    for (size_t end = parts.size(); end > begin; --end)
    {
        auto columns = table_expression_data.getColumnsIgnoringCase(joinParts(parts, begin, end));
        if (columns.empty())
            continue;

        for (const auto & column : columns)
        {
            for (auto & nested_path : respellSubcolumnPath(column.type, parts, end))
            {
                Parts candidate = qualifier;
                appendRespelledParts(candidate, parts, begin, end, column.name);
                candidate.insert(candidate.end(), std::make_move_iterator(nested_path.begin()), std::make_move_iterator(nested_path.end()));
                candidates.emplace_back(std::move(candidate));
            }
        }

        return;
    }
}

void collectQualifiedColumnCandidates(
    const Parts & parts,
    size_t qualifier_parts,
    std::string_view qualifier_name,
    const AnalysisTableExpressionData & table_expression_data,
    Identifiers & candidates)
{
    if (qualifier_parts >= parts.size() || !equalsCaseInsensitive(joinParts(parts, 0, qualifier_parts), qualifier_name))
        return;

    Parts qualifier;
    appendRespelledParts(qualifier, parts, 0, qualifier_parts, qualifier_name);
    collectColumnCandidates(parts, qualifier_parts, qualifier, table_expression_data, candidates);
}

void collectTableExpressionCandidatesWithQualifiers(
    const Parts & parts,
    const TableExpressionNodePtr & table_expression_node,
    const AnalysisTableExpressionData & table_expression_data,
    bool allow_table_paths,
    Identifiers & candidates)
{
    collectColumnCandidates(parts, 0, {}, table_expression_data, candidates);

    if (parts.size() < 2)
        return;

    size_t candidates_before_qualifiers = candidates.size();

    /// Aliases and CTE names are already lower-cased on both sides (the builder), so they match exactly and are not
    /// a source of case-insensitive candidates; they are checked only to stay in step with the exact qualifier logic.
    if (table_expression_node->hasAlias())
        collectQualifiedColumnCandidates(parts, 1, table_expression_node->getAlias(), table_expression_data, candidates);

    if (const auto * table_node = table_expression_node->as<TableNode>(); table_node && table_node->isMaterializedCTE())
        collectQualifiedColumnCandidates(parts, 1, table_node->getMaterializedCTE()->cte_name, table_expression_data, candidates);

    /// The alias and the table name qualify the same columns, so one of them is enough.
    if (candidates.size() != candidates_before_qualifiers)
        return;

    const auto & table_name = table_expression_data.table_name;
    const auto & database_name = table_expression_data.database_name;
    if (table_name.empty())
        return;

    /// A table path (`ns.t`) takes several parts, see `numberOfPartsMatchingTableName`.
    size_t max_table_name_parts = allow_table_paths ? parts.size() - 1 : 1;
    for (size_t table_name_parts = 1; table_name_parts <= max_table_name_parts; ++table_name_parts)
        collectQualifiedColumnCandidates(parts, table_name_parts, table_name, table_expression_data, candidates);

    /// The database name is matched ignoring case too (the written qualifier was lower-cased).
    if (database_name.empty() || !equalsCaseInsensitive(parts[0], database_name))
        return;

    auto database_and_table_name = database_name + "." + table_name;
    for (size_t table_name_parts = 1; table_name_parts <= max_table_name_parts; ++table_name_parts)
        collectQualifiedColumnCandidates(parts, 1 + table_name_parts, database_and_table_name, table_expression_data, candidates);
}

/// Collects the leaf table expressions of a subtree of the join tree.
void collectJoinTreeTableExpressions(const QueryTreeNodePtr & join_tree_node, QueryTreeNodes & table_expressions)
{
    if (!join_tree_node)
        return;

    switch (join_tree_node->getNodeType())
    {
        case QueryTreeNodeType::JOIN:
        {
            const auto & join_node = join_tree_node->as<const JoinNode &>();
            collectJoinTreeTableExpressions(join_node.getLeftTableExpressionNode(), table_expressions);
            collectJoinTreeTableExpressions(join_node.getRightTableExpressionNode(), table_expressions);
            break;
        }
        case QueryTreeNodeType::CROSS_JOIN:
        {
            for (const auto & table_expression : join_tree_node->as<const CrossJoinNode &>().getTableExpressions())
                collectJoinTreeTableExpressions(table_expression, table_expressions);
            break;
        }
        case QueryTreeNodeType::ARRAY_JOIN:
        {
            collectJoinTreeTableExpressions(join_tree_node->as<const ArrayJoinNode &>().getTableExpressionNode(), table_expressions);
            break;
        }
        default:
        {
            table_expressions.push_back(join_tree_node);
            break;
        }
    }
}

void finalizeCandidates(const Identifier & identifier, Identifiers & candidates)
{
    std::erase(candidates, identifier);
    std::ranges::sort(candidates, {}, &Identifier::getFullName);
    auto duplicates = std::ranges::unique(candidates);
    candidates.erase(duplicates.begin(), duplicates.end());
}

}

Identifiers CaseInsensitiveResolution::collectScopeCandidates(const Identifier & identifier, const IdentifierResolveScope & scope)
{
    const auto & parts = identifier.getParts();
    if (parts.empty())
        return {};

    for (const auto * current_scope = &scope; current_scope; current_scope = current_scope->parent_scope)
    {
        Identifiers candidates;

        bool allow_table_paths = current_scope->context->getSettingsRef()[Setting::enable_table_namespaces];
        for (const auto & [table_expression_node, table_expression_data] : current_scope->table_expression_node_to_data)
        {
            if (IdentifierResolver::isTableExpressionHiddenBySemiAntiJoin(table_expression_node.get(), *current_scope))
                continue;

            collectTableExpressionCandidatesWithQualifiers(
                parts, table_expression_node, table_expression_data, allow_table_paths, candidates);
        }

        finalizeCandidates(identifier, candidates);
        if (!candidates.empty())
            return candidates;
    }

    return {};
}

Identifiers CaseInsensitiveResolution::collectJoinTreeCandidates(
    const Identifier & identifier,
    const QueryTreeNodePtr & join_tree_node,
    const IdentifierResolveScope & scope)
{
    const auto & parts = identifier.getParts();
    if (parts.empty())
        return {};

    Identifiers candidates;
    QueryTreeNodes table_expressions;
    collectJoinTreeTableExpressions(join_tree_node, table_expressions);

    bool allow_table_paths = scope.context->getSettingsRef()[Setting::enable_table_namespaces];
    for (const auto & table_expression : table_expressions)
    {
        auto table_expression_node = std::dynamic_pointer_cast<ITableExpressionNode>(table_expression);
        if (!table_expression_node)
            continue;

        auto table_expression_data_it = scope.table_expression_node_to_data.find(table_expression_node);
        if (table_expression_data_it == scope.table_expression_node_to_data.end())
            continue;

        if (IdentifierResolver::isTableExpressionHiddenBySemiAntiJoin(table_expression.get(), scope))
            continue;

        collectTableExpressionCandidatesWithQualifiers(
            parts, table_expression_node, table_expression_data_it->second, allow_table_paths, candidates);
    }

    finalizeCandidates(identifier, candidates);
    return candidates;
}

Identifiers CaseInsensitiveResolution::collectTableExpressionNameCandidates(
    const Identifier & identifier,
    const IdentifierResolveScope & scope,
    bool check_cte,
    bool check_join_tree)
{
    auto full_name = identifier.getFullName();
    bool check_aliases = true;

    for (const auto * current_scope = &scope; current_scope; current_scope = current_scope->parent_scope)
    {
        Identifiers candidates;
        auto add_candidate = [&](std::string_view name)
        {
            if (equalsCaseInsensitive(full_name, name))
                candidates.emplace_back(String(name));
        };

        /// CTE names and aliases are already lower-cased on both sides, so they match exactly; checking them here
        /// keeps the lookup order in step with the exact resolution. Only the real table name of a join-tree table
        /// expression can differ from the (lower-cased) qualifier in case.
        if (check_cte)
        {
            for (const auto & [cte_name, _] : current_scope->cte_name_to_query_node)
                add_candidate(cte_name);
        }

        if (check_aliases)
        {
            for (const auto & [alias_name, _] : current_scope->aliases.alias_name_to_table_expression_node)
                add_candidate(alias_name);
        }

        if (check_join_tree)
        {
            for (const auto & [table_expression_node, table_expression_data] : current_scope->table_expression_node_to_data)
            {
                if (IdentifierResolver::isTableExpressionHiddenBySemiAntiJoin(table_expression_node.get(), *current_scope))
                    continue;

                size_t candidates_before = candidates.size();

                if (table_expression_node->hasAlias())
                    add_candidate(table_expression_node->getAlias());

                if (const auto * table_node = table_expression_node->as<TableNode>(); table_node && table_node->isMaterializedCTE())
                    add_candidate(table_node->getMaterializedCTE()->cte_name);

                /// The alias and the table name refer to the same table, so one of them is enough.
                const auto & table_name = table_expression_data.table_name;
                const auto & database_name = table_expression_data.database_name;
                if (table_name.empty() || candidates.size() != candidates_before)
                    continue;

                add_candidate(table_name);

                /// The database name is matched ignoring case too (the written qualifier was lower-cased).
                if (!database_name.empty() && equalsCaseInsensitive(full_name.substr(0, database_name.size() + 1), database_name + "."))
                    add_candidate(database_name + "." + table_name);
            }
        }

        finalizeCandidates(identifier, candidates);
        if (!candidates.empty())
            return candidates;

        /// From a parent of a query scope a table identifier is resolved only as a CTE,
        /// see `QueryAnalyzer::tryResolveIdentifierInParentScopes`.
        if (current_scope->scope_node && current_scope->scope_node->getNodeType() == QueryTreeNodeType::QUERY)
        {
            check_aliases = false;
            check_join_tree = false;
        }
    }

    return {};
}

std::optional<Identifier> CaseInsensitiveResolution::getUniqueCandidate(
    const Identifier & identifier,
    const Identifiers & candidates,
    const IdentifierResolveScope & scope)
{
    if (candidates.empty())
        return {};

    if (candidates.size() > 1)
    {
        Names spellings;
        for (const auto & candidate : candidates)
            spellings.push_back(candidate.getFullName());
        throwAmbiguousIdentifier(identifier.getFullName(), std::move(spellings), scope);
    }

    return candidates.front();
}

Names CaseInsensitiveResolution::collectSubcolumnCandidates(const DataTypePtr & type, std::string_view subcolumn_path)
{
    Names result;

    IDataType::forEachSubcolumn([&](const auto &, const auto & name, const auto &)
    {
        if (equalsCaseInsensitive(name, subcolumn_path))
            result.push_back(name);
    }, ISerialization::SubstreamData(type->getDefaultSerialization()).withType(type));

    std::ranges::sort(result);
    auto duplicates = std::ranges::unique(result);
    result.erase(duplicates.begin(), duplicates.end());
    return result;
}

void CaseInsensitiveResolution::throwAmbiguousIdentifier(
    std::string_view name,
    Names spellings,
    const IdentifierResolveScope & scope)
{
    std::ranges::sort(spellings);
    throw Exception(ErrorCodes::AMBIGUOUS_IDENTIFIER,
        "Identifier '{}' matches several names ignoring case: {}. In scope {}",
        name,
        fmt::join(spellings, ", "),
        scope.scope_node->formatASTForErrorMessage());
}

}
