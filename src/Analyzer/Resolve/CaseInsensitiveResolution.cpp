#include <Analyzer/Resolve/CaseInsensitiveResolution.h>

#include <Analyzer/ArrayJoinNode.h>
#include <Analyzer/ColumnNode.h>
#include <Analyzer/FunctionNode.h>
#include <Analyzer/IQueryTreeNode.h>
#include <Analyzer/JoinNode.h>
#include <Analyzer/ListNode.h>
#include <Analyzer/QueryNode.h>
#include <Analyzer/TableNode.h>
#include <Analyzer/Utils.h>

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
    extern const SettingsBool enable_table_namespaces;
}

namespace ErrorCodes
{
    extern const int AMBIGUOUS_IDENTIFIER;
}

namespace
{

using Parts = std::vector<std::string>;

/// Columns replaced by a `USING` column: the table expression and the column name.
using HiddenColumns = std::vector<std::pair<const IQueryTreeNode *, String>>;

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
/// is unknown, otherwise the subcolumns equal to it ignoring case (none if there is no such subcolumn).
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

/// Candidates where `name` replaces the first part of the identifier.
void collectNamedExpressionCandidates(const Parts & parts, const String & name, const DataTypePtr & type, Identifiers & candidates)
{
    for (auto & nested_path : respellSubcolumnPath(type, parts, 1))
    {
        Parts candidate{name};
        candidate.insert(candidate.end(), std::make_move_iterator(nested_path.begin()), std::make_move_iterator(nested_path.end()));
        candidates.emplace_back(std::move(candidate));
    }
}

/// Candidates where `parts[begin, ...)` is a column of the table expression, with `qualifier` put before it.
/// The column is the longest prefix by parts that matches some column names.
/// Columns of `hidden_columns` that belong to `table_expression_node` are skipped.
void collectColumnCandidates(
    const Parts & parts,
    size_t begin,
    const Parts & qualifier,
    const AnalysisTableExpressionData & table_expression_data,
    const IQueryTreeNode * table_expression_node,
    const HiddenColumns & hidden_columns,
    Identifiers & candidates)
{
    for (size_t end = parts.size(); end > begin; --end)
    {
        auto columns = table_expression_data.getColumnsIgnoringCase(joinParts(parts, begin, end));
        std::erase_if(columns, [&](const auto & column)
        {
            return std::ranges::any_of(hidden_columns, [&](const auto & hidden_column)
            {
                return hidden_column.first == table_expression_node && hidden_column.second == column.name;
            });
        });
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
    collectColumnCandidates(parts, qualifier_parts, qualifier, table_expression_data, nullptr, {}, candidates);
}

void collectTableExpressionCandidatesWithQualifiers(
    const Parts & parts,
    const TableExpressionNodePtr & table_expression_node,
    const AnalysisTableExpressionData & table_expression_data,
    bool allow_table_paths,
    const HiddenColumns & hidden_columns,
    Identifiers & candidates)
{
    collectColumnCandidates(parts, 0, {}, table_expression_data, table_expression_node.get(), hidden_columns, candidates);

    if (parts.size() < 2)
        return;

    size_t candidates_before_qualifiers = candidates.size();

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

    /// The database name is compared as written.
    if (database_name.empty() || parts[0] != database_name)
        return;

    auto database_and_table_name = database_name + "." + table_name;
    for (size_t table_name_parts = 1; table_name_parts <= max_table_name_parts; ++table_name_parts)
        collectQualifiedColumnCandidates(parts, 1 + table_name_parts, database_and_table_name, table_expression_data, candidates);
}

/// Columns of the table expressions that the `USING` column `node` is made of.
void collectColumnsOfJoinUsingColumn(const QueryTreeNodePtr & node, HiddenColumns & hidden_columns)
{
    if (const auto * column_node = node->as<ColumnNode>())
    {
        if (auto column_source = column_node->getColumnSourceOrNull())
            hidden_columns.emplace_back(column_source.get(), column_node->getColumnName());

        if (!column_node->hasExpression())
            return;

        if (const auto * expression_list = column_node->getExpression()->as<ListNode>())
            for (const auto & expression : expression_list->getNodes())
                collectColumnsOfJoinUsingColumn(expression, hidden_columns);
    }
    else if (const auto * function_node = node->as<FunctionNode>())
    {
        for (const auto & argument : function_node->getArguments().getNodes())
            collectColumnsOfJoinUsingColumn(argument, hidden_columns);
    }
}

/// Walks a subtree of the join tree. Collects its table expressions into `table_expressions`, candidates that
/// are `USING` columns or ARRAY JOIN columns into `candidates`, and the columns replaced by them into `hidden_columns`.
void collectJoinTreeNames(
    const Parts & parts,
    const QueryTreeNodePtr & join_tree_node,
    const IdentifierResolveScope & scope,
    QueryTreeNodes & table_expressions,
    HiddenColumns & hidden_columns,
    Identifiers & candidates)
{
    if (!join_tree_node)
        return;

    bool in_resolve_process = scope.table_expressions_in_resolve_process.contains(join_tree_node.get());

    switch (join_tree_node->getNodeType())
    {
        case QueryTreeNodeType::JOIN:
        {
            const auto & join_node = join_tree_node->as<const JoinNode &>();

            if (scope.allow_resolve_from_using && !in_resolve_process && join_node.isUsingJoinExpression())
            {
                for (const auto & join_using_node : join_node.getJoinExpression()->as<const ListNode &>().getNodes())
                {
                    const auto * join_using_column = join_using_node->as<ColumnNode>();
                    if (!join_using_column || !equalsCaseInsensitive(parts[0], join_using_column->getColumnName()))
                        continue;

                    collectNamedExpressionCandidates(parts, join_using_column->getColumnName(), join_using_column->getColumnType(), candidates);
                    collectColumnsOfJoinUsingColumn(join_using_node, hidden_columns);
                }
            }

            collectJoinTreeNames(parts, join_node.getLeftTableExpressionNode(), scope, table_expressions, hidden_columns, candidates);
            collectJoinTreeNames(parts, join_node.getRightTableExpressionNode(), scope, table_expressions, hidden_columns, candidates);
            break;
        }
        case QueryTreeNodeType::CROSS_JOIN:
        {
            for (const auto & table_expression : join_tree_node->as<const CrossJoinNode &>().getTableExpressions())
                collectJoinTreeNames(parts, table_expression, scope, table_expressions, hidden_columns, candidates);
            break;
        }
        case QueryTreeNodeType::ARRAY_JOIN:
        {
            const auto & array_join_node = join_tree_node->as<const ArrayJoinNode &>();

            if (!in_resolve_process)
            {
                for (const auto & array_join_expression : array_join_node.getJoinExpressions().getNodes())
                {
                    const auto * array_join_column = array_join_expression->as<ColumnNode>();
                    if (!array_join_column || !equalsCaseInsensitive(parts[0], array_join_column->getColumnName()))
                        continue;

                    collectNamedExpressionCandidates(parts, array_join_column->getColumnName(), array_join_column->getColumnType(), candidates);
                }
            }

            collectJoinTreeNames(parts, array_join_node.getTableExpressionNode(), scope, table_expressions, hidden_columns, candidates);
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

        for (const auto & [argument_name, argument_node] : current_scope->expression_argument_name_to_node)
        {
            if (current_scope->hidden_expression_arguments.contains(argument_name))
                continue;
            if (!isExpressionNodeType(argument_node->getNodeType()) || !equalsCaseInsensitive(parts[0], argument_name))
                continue;

            collectNamedExpressionCandidates(parts, argument_name, getExpressionNodeResultTypeOrNull(argument_node), candidates);
        }

        for (const auto & [alias_name, _] : current_scope->aliases.alias_name_to_expression_node)
        {
            if (!equalsCaseInsensitive(parts[0], alias_name))
                continue;
            /// The expression with this alias is being resolved, see `QueryAnalyzer::tryResolveIdentifierFromAliases`.
            if (current_scope->expressions_in_resolve_process_stack.getExpressionWithAlias(alias_name))
                continue;

            DataTypePtr alias_type;
            auto type_it = current_scope->aliases.alias_name_to_expression_type.find(alias_name);
            if (type_it != current_scope->aliases.alias_name_to_expression_type.end())
                alias_type = type_it->second;

            collectNamedExpressionCandidates(parts, alias_name, alias_type, candidates);
        }

        HiddenColumns hidden_columns;
        if (const auto * query_node = current_scope->scope_node ? current_scope->scope_node->as<QueryNode>() : nullptr)
        {
            QueryTreeNodes table_expressions;
            collectJoinTreeNames(parts, query_node->getJoinTreeNode(), *current_scope, table_expressions, hidden_columns, candidates);
        }

        bool allow_table_paths = current_scope->context->getSettingsRef()[Setting::enable_table_namespaces];
        for (const auto & [table_expression_node, table_expression_data] : current_scope->table_expression_node_to_data)
        {
            if (IdentifierResolver::isTableExpressionHiddenBySemiAntiJoin(table_expression_node.get(), *current_scope))
                continue;

            collectTableExpressionCandidatesWithQualifiers(
                parts, table_expression_node, table_expression_data, allow_table_paths, hidden_columns, candidates);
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
    HiddenColumns hidden_columns;
    QueryTreeNodes table_expressions;
    collectJoinTreeNames(parts, join_tree_node, scope, table_expressions, hidden_columns, candidates);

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
            parts, table_expression_node, table_expression_data_it->second, allow_table_paths, hidden_columns, candidates);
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

                /// The database name is compared as written.
                if (!database_name.empty() && full_name.starts_with(database_name + "."))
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
