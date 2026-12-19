#include <Analyzer/Resolve/CaseInsensitiveResolution.h>

#include <Analyzer/ArrayJoinNode.h>
#include <Analyzer/IQueryTreeNode.h>
#include <Analyzer/JoinNode.h>
#include <Analyzer/QueryNode.h>
#include <Analyzer/TableNode.h>

#include <Analyzer/Resolve/IdentifierLookup.h>
#include <Analyzer/Resolve/IdentifierResolveScope.h>
#include <Analyzer/Resolve/IdentifierResolver.h>
#include <Analyzer/Resolve/TableExpressionData.h>

#include <Common/Exception.h>
#include <Common/StringUtils.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/IDataType.h>
#include <DataTypes/NestedUtils.h>
#include <Interpreters/Context.h>
#include <Interpreters/MaterializedCTE.h>
#include <Parsers/ASTIdentifier.h>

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
        && context->getClientInfo().query_kind != ClientInfo::QueryKind::SECONDARY_QUERY
        && !context->areIdentifiersReadAsWritten();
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

/// Appends `canonical`, equal to `parts[begin, end)` joined with dots ignoring case, cut at the same offsets.
void appendRespelledParts(Parts & result, const Parts & parts, size_t begin, size_t end, std::string_view canonical)
{
    size_t offset = 0;
    for (size_t i = begin; i < end; ++i)
    {
        result.emplace_back(canonical.substr(offset, parts[i].size()));
        offset += parts[i].size() + 1;
    }
}

/// Spellings of the subcolumn path `parts[begin, ...)` of `type`: a dynamic path as the query spells it, a static one as written or ignoring case.
VectorWithMemoryTracking<Parts> respellSubcolumnPath(const DataTypePtr & type, const Parts & parts, const Strings * written_parts, size_t begin)
{
    VectorWithMemoryTracking<Parts> result;

    if (type && begin < parts.size())
    {
        auto path = joinParts(parts, begin, parts.size());

        if (written_parts)
        {
            auto written_path = joinParts(*written_parts, begin, parts.size());
            if (auto dynamic_path = CaseInsensitiveResolution::respellDynamicSubcolumnPath(type, path, written_path))
            {
                appendRespelledParts(result.emplace_back(), parts, begin, parts.size(), *dynamic_path);
                return result;
            }
        }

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

/// Candidates where the longest prefix of `parts[begin, ...)` that names columns is a column, with `qualifier` before it.
void collectColumnCandidates(
    const Parts & parts,
    const Strings * written_parts,
    size_t begin,
    const Parts & qualifier,
    const AnalysisTableExpressionData & table_expression_data,
    Identifiers & candidates)
{
    for (size_t end = parts.size(); end > begin; --end)
    {
        bool found = false;
        for (const auto & column : table_expression_data.getColumnsIgnoringCase(joinParts(parts, begin, end)))
        {
            /// A subcolumn is found from its column.
            if (table_expression_data.subcolumn_names.contains(column.name))
                continue;

            found = true;
            for (auto & nested_path : respellSubcolumnPath(column.type, parts, written_parts, end))
            {
                Parts candidate = qualifier;
                appendRespelledParts(candidate, parts, begin, end, column.name);
                candidate.insert(candidate.end(), std::make_move_iterator(nested_path.begin()), std::make_move_iterator(nested_path.end()));
                candidates.emplace_back(std::move(candidate));
            }
        }

        if (found)
            return;
    }

    /// The prefix of the columns of a `Nested` (`n` for `n.a`, `n.b`), see `tryResolveIdentifierAsNestedPrefix`.
    if (begin + 1 != parts.size())
        return;

    for (const auto & column : table_expression_data.column_names_and_types)
    {
        if (!typeid_cast<const DataTypeArray *>(column.type.get()) || table_expression_data.subcolumn_names.contains(column.name))
            continue;

        Identifier column_identifier(column.name);
        if (column_identifier.getPartsSize() < 2 || !equalsCaseInsensitive(column_identifier[0], parts[begin]))
            continue;

        Parts candidate = qualifier;
        candidate.push_back(column_identifier[0]);
        candidates.emplace_back(std::move(candidate));
    }
}

void collectQualifiedColumnCandidates(
    const Parts & parts,
    const Strings * written_parts,
    size_t qualifier_parts,
    std::string_view qualifier_name,
    const AnalysisTableExpressionData & table_expression_data,
    Identifiers & candidates)
{
    if (qualifier_parts >= parts.size() || !equalsCaseInsensitive(joinParts(parts, 0, qualifier_parts), qualifier_name))
        return;

    Parts qualifier;
    appendRespelledParts(qualifier, parts, 0, qualifier_parts, qualifier_name);
    collectColumnCandidates(parts, written_parts, qualifier_parts, qualifier, table_expression_data, candidates);
}

/// Candidates for a column of the table expression, as written or behind its alias, table name or database and table name.
void collectTableExpressionColumnCandidates(
    const Parts & parts,
    const Strings * written_parts,
    const TableExpressionNodePtr & table_expression_node,
    const AnalysisTableExpressionData & table_expression_data,
    bool allow_table_paths,
    Identifiers & candidates)
{
    collectColumnCandidates(parts, written_parts, 0, {}, table_expression_data, candidates);

    if (parts.size() < 2)
        return;

    size_t candidates_before_qualifiers = candidates.size();

    if (table_expression_node->hasAlias())
        collectQualifiedColumnCandidates(parts, written_parts, 1, table_expression_node->getAlias(), table_expression_data, candidates);

    if (const auto * table_node = table_expression_node->as<TableNode>(); table_node && table_node->isMaterializedCTE())
        collectQualifiedColumnCandidates(parts, written_parts, 1, table_node->getMaterializedCTE()->cte_name, table_expression_data, candidates);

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
        collectQualifiedColumnCandidates(parts, written_parts, table_name_parts, table_name, table_expression_data, candidates);

    if (database_name.empty() || !equalsCaseInsensitive(parts[0], database_name))
        return;

    auto database_and_table_name = database_name + "." + table_name;
    for (size_t table_name_parts = 1; table_name_parts <= max_table_name_parts; ++table_name_parts)
        collectQualifiedColumnCandidates(parts, written_parts, 1 + table_name_parts, database_and_table_name, table_expression_data, candidates);
}

/// Candidates for the name of the table expression: its table name, or database and table name.
void collectTableExpressionNameCandidates(
    const Identifier & identifier,
    const AnalysisTableExpressionData & table_expression_data,
    Identifiers & candidates)
{
    const auto & table_name = table_expression_data.table_name;
    const auto & database_name = table_expression_data.database_name;
    if (table_name.empty())
        return;

    /// Table paths (`enable_table_namespaces`) are matched only as written.
    const auto & parts = identifier.getParts();
    if (parts.size() == 1 && equalsCaseInsensitive(parts[0], table_name))
        candidates.emplace_back(Parts{table_name});
    else if (parts.size() == 2 && equalsCaseInsensitive(parts[0], database_name) && equalsCaseInsensitive(parts[1], table_name))
        candidates.emplace_back(Parts{database_name, table_name});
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

}

Identifiers CaseInsensitiveResolution::collectJoinTreeCandidates(const IdentifierLookup & identifier_lookup, const IdentifierResolveScope & scope)
{
    if (scope.expression_join_tree_node)
        return collectJoinTreeCandidates(identifier_lookup, scope.expression_join_tree_node, scope);

    const auto * query_scope_node = scope.scope_node->as<QueryNode>();
    if (!query_scope_node || !query_scope_node->getJoinTreeNode())
        return {};

    return collectJoinTreeCandidates(identifier_lookup, query_scope_node->getJoinTreeNode(), scope);
}

Identifiers CaseInsensitiveResolution::collectJoinTreeCandidates(
    const IdentifierLookup & identifier_lookup,
    const QueryTreeNodePtr & join_tree_node,
    const IdentifierResolveScope & scope)
{
    const auto & identifier = identifier_lookup.identifier;
    const auto & parts = identifier.getParts();
    if (parts.empty() || identifier_lookup.isFunctionLookup())
        return {};

    Identifiers candidates;
    QueryTreeNodes table_expressions;
    collectJoinTreeTableExpressions(join_tree_node, table_expressions);

    const auto * written_parts = tryGetWrittenParts(identifier_lookup);
    bool allow_table_paths = scope.context->getSettingsRef()[Setting::enable_table_namespaces];
    for (const auto & table_expression : table_expressions)
    {
        auto table_expression_node = std::dynamic_pointer_cast<ITableExpressionNode>(table_expression);
        if (!table_expression_node)
            continue;

        /// Not initialized yet, or being resolved: the lookup as written does not see it either.
        auto table_expression_data_it = scope.table_expression_node_to_data.find(table_expression_node);
        if (table_expression_data_it == scope.table_expression_node_to_data.end()
            || scope.table_expressions_in_resolve_process.contains(table_expression.get()))
            continue;

        if (IdentifierResolver::isTableExpressionHiddenBySemiAntiJoin(table_expression.get(), scope))
            continue;

        if (identifier_lookup.isTableExpressionLookup())
            collectTableExpressionNameCandidates(identifier, table_expression_data_it->second, candidates);
        else
            collectTableExpressionColumnCandidates(
                parts, written_parts, table_expression_node, table_expression_data_it->second, allow_table_paths, candidates);
    }

    std::erase(candidates, identifier);
    std::ranges::sort(candidates, {}, &Identifier::getFullName);
    auto duplicates = std::ranges::unique(candidates);
    candidates.erase(duplicates.begin(), duplicates.end());
    return candidates;
}

std::optional<IdentifierLookup> CaseInsensitiveResolution::tryCorrectLookup(
    const IdentifierLookup & identifier_lookup,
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
        throwAmbiguousIdentifier(identifier_lookup.identifier.getFullName(), std::move(spellings), scope);
    }

    auto corrected_lookup = identifier_lookup;
    corrected_lookup.identifier = candidates.front();
    corrected_lookup.spelling_corrected = true;
    return corrected_lookup;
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

const Strings * CaseInsensitiveResolution::tryGetWrittenParts(const IdentifierLookup & identifier_lookup)
{
    if (!identifier_lookup.original_ast_node)
        return nullptr;

    const auto * ast_identifier = identifier_lookup.original_ast_node->as<ASTIdentifier>();
    if (!ast_identifier)
        return nullptr;

    /// The lookup can be for another identifier than the node it comes from.
    const auto & written_parts = ast_identifier->name_parts;
    const auto & parts = identifier_lookup.identifier.getParts();
    if (written_parts.size() != parts.size())
        return nullptr;

    for (size_t i = 0; i < parts.size(); ++i)
        if (!equalsCaseInsensitive(written_parts[i], parts[i]))
            return nullptr;

    return &written_parts;
}

String CaseInsensitiveResolution::getWrittenName(const IdentifierLookup & identifier_lookup)
{
    if (const auto * written_parts = tryGetWrittenParts(identifier_lookup))
        return joinParts(*written_parts, 0, written_parts->size());
    return identifier_lookup.identifier.getFullName();
}

std::optional<String> CaseInsensitiveResolution::respellDynamicSubcolumnPath(
    const DataTypePtr & type, std::string_view path, std::string_view written_path, size_t * dynamic_path_size)
{
    if (!type->hasDynamicSubcolumns() || path.size() != written_path.size())
        return {};

    size_t unused_size = 0;
    if (!dynamic_path_size)
        dynamic_path_size = &unused_size;

    auto has_dynamic_paths = [](DataTypePtr data_type)
    {
        while (const auto * array_type = typeid_cast<const DataTypeArray *>(data_type.get()))
            data_type = array_type->getNestedType();
        WhichDataType which(data_type);
        return which.isObject() || which.isDynamic();
    };

    if (has_dynamic_paths(type))
    {
        *dynamic_path_size = written_path.size();
        return String(written_path);
    }

    /// The shortest static prefix wins: everything after it is a dynamic path.
    for (size_t prefix_size = path.find('.'); prefix_size != std::string_view::npos; prefix_size = path.find('.', prefix_size + 1))
    {
        String prefix(path.substr(0, prefix_size));
        auto prefix_type = type->tryGetSubcolumnType(prefix);
        if (!prefix_type)
        {
            auto prefixes = collectSubcolumnCandidates(type, prefix);
            if (prefixes.size() != 1)
                continue;
            prefix = std::move(prefixes.front());
            prefix_type = type->tryGetSubcolumnType(prefix);
        }

        if (prefix_type && has_dynamic_paths(prefix_type))
        {
            *dynamic_path_size = written_path.size() - prefix_size - 1;
            return prefix + String(written_path.substr(prefix_size));
        }
    }

    return {};
}

bool CaseInsensitiveResolution::isSpelledDifferently(const IdentifierLookup & identifier_lookup)
{
    const auto * written_parts = tryGetWrittenParts(identifier_lookup);
    return written_parts && *written_parts != identifier_lookup.identifier.getParts();
}

std::optional<String> CaseInsensitiveResolution::respellDynamicSubcolumnPath(
    const IdentifierLookup & identifier_lookup, size_t bind_parts, const DataTypePtr & type)
{
    const auto * written_parts = tryGetWrittenParts(identifier_lookup);
    if (!written_parts || bind_parts >= written_parts->size())
        return {};

    const auto & parts = identifier_lookup.identifier.getParts();
    return respellDynamicSubcolumnPath(type, joinParts(parts, bind_parts, parts.size()), joinParts(*written_parts, bind_parts, parts.size()));
}

std::optional<CaseInsensitiveResolution::DynamicSubcolumn> CaseInsensitiveResolution::tryGetDynamicSubcolumn(
    const IdentifierLookup & identifier_lookup,
    size_t qualifier_parts,
    const AnalysisTableExpressionData & table_expression_data)
{
    const auto * written_parts = tryGetWrittenParts(identifier_lookup);
    if (!written_parts)
        return {};

    const auto & parts = identifier_lookup.identifier.getParts();
    auto name = joinParts(parts, qualifier_parts, parts.size());
    auto written_name = joinParts(*written_parts, qualifier_parts, parts.size());

    const auto & column_node_map = table_expression_data.getColumnNodeMap();
    for (auto [column_name, subcolumn_name] : Nested::getAllColumnAndSubcolumnPairs(name))
    {
        auto column_node_it = column_node_map.find(column_name);
        if (column_node_it == column_node_map.end())
            continue;

        size_t dynamic_path_size = 0;
        const auto & column_type = column_node_it->second->getResultType();
        auto written_subcolumn_name = std::string_view(written_name).substr(column_name.size() + 1);
        if (auto path = respellDynamicSubcolumnPath(column_type, subcolumn_name, written_subcolumn_name, &dynamic_path_size))
            return DynamicSubcolumn{.name = String(column_name) + "." + *path, .dynamic_path_size = dynamic_path_size};

        /// This is the column that the lookup of the subcolumn takes.
        if (column_type->tryGetSubcolumnType(subcolumn_name))
            return {};
    }

    return {};
}

}
