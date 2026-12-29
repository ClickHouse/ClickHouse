#include <Analyzer/UnionNode.h>

#include <Common/assert_cast.h>
#include <Common/SipHash.h>
#include <Common/FieldVisitorToString.h>
#include <Common/quoteString.h>

#include <IO/WriteBuffer.h>
#include <IO/WriteHelpers.h>
#include <IO/Operators.h>

#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTTablesInSelectQuery.h>
#include <Parsers/ASTWithElement.h>
#include <Parsers/ASTSubquery.h>
#include <Parsers/ASTSelectQuery.h>
#include <Parsers/ASTSelectIntersectExceptQuery.h>
#include <Parsers/ASTSelectWithUnionQuery.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTSetQuery.h>

#include <Core/ColumnWithTypeAndName.h>
#include <Core/NamesAndTypes.h>
#include <Core/Settings.h>

#include <Common/SettingsChanges.h>

#include <DataTypes/getLeastSupertype.h>

#include <Storages/IStorage.h>

#include <Interpreters/Context.h>

#include <Analyzer/ColumnNode.h>
#include <Analyzer/QueryNode.h>
#include <Analyzer/Utils.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int TYPE_MISMATCH;
    extern const int BAD_ARGUMENTS;
    extern const int LOGICAL_ERROR;
}

namespace Setting
{
    extern const SettingsBool use_variant_as_common_type;
}

UnionNode::UnionNode(
    ContextMutablePtr context_,
    SelectUnionMode union_mode_,
    SettingsChanges settings_changes_,
    std::vector<String> default_settings_,
    NameToNameVector query_parameters_)
    : ITableExpressionNode(QueryTreeNodeType::UNION, children_size)
    , context(std::move(context_))
    , union_mode(union_mode_)
    , settings_changes(std::move(settings_changes_))
    , default_settings(std::move(default_settings_))
    , query_parameters(std::move(query_parameters_))
{
    if (union_mode == SelectUnionMode::UNION_DEFAULT ||
        union_mode == SelectUnionMode::EXCEPT_DEFAULT ||
        union_mode == SelectUnionMode::INTERSECT_DEFAULT)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "UNION mode {} must be normalized", toString(union_mode));

    children[queries_child_index] = std::make_shared<ListNode>();
    children[correlated_columns_list_index] = std::make_shared<ListNode>();
}

bool UnionNode::isResolved() const
{
    for (const auto & query_node : getQueries().getNodes())
    {
        bool is_resolved = false;

        if (auto * query_node_typed = query_node->as<QueryNode>())
            is_resolved = query_node_typed->isResolved();
        else if (auto * union_node_typed = query_node->as<UnionNode>())
            is_resolved = union_node_typed->isResolved();
        else
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected query tree node type in UNION node");

        if (!is_resolved)
            return false;
    }

    return true;
}

NamesAndTypes UnionNode::computeProjectionColumns() const
{
    if (recursive_cte_table)
        return recursive_cte_table->columns;

    std::vector<NamesAndTypes> projections;

    NamesAndTypes query_node_projection;

    const auto & query_nodes = getQueries().getNodes();
    projections.reserve(query_nodes.size());

    for (const auto & query_node : query_nodes)
    {
        if (auto * query_node_typed = query_node->as<QueryNode>())
            query_node_projection = query_node_typed->getProjectionColumns();
        else if (auto * union_node_typed = query_node->as<UnionNode>())
            query_node_projection = union_node_typed->computeProjectionColumns();

        projections.push_back(query_node_projection);

        if (query_node_projection.size() != projections.front().size())
            throw Exception(ErrorCodes::TYPE_MISMATCH, "UNION different number of columns in queries");
    }

    NamesAndTypes result_columns;

    size_t projections_size = projections.size();
    DataTypes projection_column_types;
    projection_column_types.resize(projections_size);

    size_t columns_size = query_node_projection.size();
    for (size_t column_index = 0; column_index < columns_size; ++column_index)
    {
        for (size_t projection_index = 0; projection_index < projections_size; ++projection_index)
            projection_column_types[projection_index] = projections[projection_index][column_index].type;

        auto result_type = getContext()->getSettingsRef()[Setting::use_variant_as_common_type]
            ? getLeastSupertypeOrVariant(projection_column_types)
            : getLeastSupertype(projection_column_types);
        result_columns.emplace_back(projections.front()[column_index].name, std::move(result_type));
    }

    return result_columns;
}

void UnionNode::removeUnusedProjectionColumns(const std::unordered_set<size_t> & used_projection_columns_indexes)
{
    if (recursive_cte_table)
        return;

    /// We can't remove unused projections in the case of EXCEPT and INTERSECT
    /// because it can lead to incorrect query results. Example:
    ///
    /// SELECT count()
    /// FROM
    /// (
    ///     SELECT
    ///         1 AS a,
    ///         2 AS b
    ///     INTERSECT ALL
    ///     SELECT
    ///         1,
    ///         1
    /// )
    ///
    /// Will be transformed into the following query with output 1 instead of 0:
    ///
    /// SELECT count()
    /// FROM
    /// (
    ///     SELECT
    ///         1 AS a, -- we must keep at least 1 column
    ///     INTERSECT ALL
    ///     SELECT
    ///         1
    /// );
    if (union_mode > SelectUnionMode::UNION_DISTINCT)
        return;

    const auto & query_nodes = getQueries().getNodes();
    for (const auto & query_node : query_nodes)
    {
        if (auto * query_node_typed = query_node->as<QueryNode>())
            query_node_typed->removeUnusedProjectionColumns(used_projection_columns_indexes);
        else if (auto * union_node_typed = query_node->as<UnionNode>())
            union_node_typed->removeUnusedProjectionColumns(used_projection_columns_indexes);
    }

    if (!projection_column_display_names.empty())
    {
        Names kept_display_names;
        kept_display_names.reserve(used_projection_columns_indexes.size());
        for (size_t i = 0; i < projection_column_display_names.size(); ++i)
            if (used_projection_columns_indexes.contains(i))
                kept_display_names.push_back(projection_column_display_names[i]);
        projection_column_display_names = std::move(kept_display_names);
    }
}

void UnionNode::addCorrelatedColumn(const QueryTreeNodePtr & correlated_column)
{
    auto & correlated_columns = getCorrelatedColumns().getNodes();
    for (const auto & column : correlated_columns)
    {
        if (column->isEqual(*correlated_column))
            return;
    }
    correlated_columns.push_back(correlated_column);
}

void UnionNode::dumpTreeImpl(WriteBuffer & buffer, FormatState & format_state, size_t indent) const
{
    buffer << std::string(indent, ' ') << "UNION id: " << format_state.getNodeId(this);

    if (hasAlias())
        buffer << ", alias: " << getAlias();

    if (is_subquery)
        buffer << ", is_subquery: " << is_subquery;

    if (is_cte)
        buffer << ", is_cte: " << is_cte;

    if (is_materialized)
        buffer << ", is_materialized: " << is_materialized;

    if (is_recursive_cte)
        buffer << ", is_recursive_cte: " << is_recursive_cte;

    if (is_removal_of_unused_columns_deferred)
        buffer << ", is_removal_of_unused_columns_deferred: " << is_removal_of_unused_columns_deferred;

    if (recursive_cte_table)
        buffer << ", recursive_cte_table: " << recursive_cte_table->storage->getStorageID().getNameForLogs();

    if (!recursive_cte_key_columns.empty())
    {
        buffer << ", recursive_cte_key_columns: ";
        for (size_t i = 0; i < recursive_cte_key_columns.size(); ++i)
            buffer << (i != 0 ? ", " : "") << recursive_cte_key_columns[i];
    }

    if (!cte_name.empty())
        buffer << ", cte_name: " << cte_name;

    buffer << ", union_mode: " << toString(union_mode);

    if (isCorrelated())
    {
        buffer << ", is_correlated: 1\n" << std::string(indent + 2, ' ') << "CORRELATED COLUMNS\n";
        getCorrelatedColumns().dumpTreeImpl(buffer, format_state, indent + 4);
    }

    if (hasSettingsChanges())
    {
        buffer << '\n' << std::string(indent + 2, ' ') << "SETTINGS";
        for (const auto & change : settings_changes)
            buffer << fmt::format(" {}={}", change.name, fieldToString(change.value));
        for (const auto & setting_name : default_settings)
            buffer << fmt::format(" {}=DEFAULT", setting_name);
        for (const auto & [name, value] : query_parameters)
            buffer << fmt::format(" param_{}={}", name, quoteString(value));
    }

    buffer << '\n' << std::string(indent + 2, ' ') << "QUERIES\n";
    getQueriesNode()->dumpTreeImpl(buffer, format_state, indent + 4);
}

bool UnionNode::isEqualImpl(const IQueryTreeNode & rhs, CompareOptions options) const
{
    const auto & rhs_typed = assert_cast<const UnionNode &>(rhs);

    if (recursive_cte_table && rhs_typed.recursive_cte_table &&
        recursive_cte_table->getStorageID() != rhs_typed.recursive_cte_table->getStorageID())
        return false;
    if ((recursive_cte_table && !rhs_typed.recursive_cte_table) || (!recursive_cte_table && rhs_typed.recursive_cte_table))
        return false;

    return is_subquery == rhs_typed.is_subquery
        && is_cte == rhs_typed.is_cte
        && is_materialized == rhs_typed.is_materialized
        && is_recursive_cte == rhs_typed.is_recursive_cte
        && recursive_cte_key_columns == rhs_typed.recursive_cte_key_columns
        && cte_name == rhs_typed.cte_name
        && (!options.compare_name_quotes || cte_name_quote == rhs_typed.cte_name_quote)
        && union_mode == rhs_typed.union_mode
        && projection_column_display_names == rhs_typed.projection_column_display_names
        && settings_changes == rhs_typed.settings_changes
        && default_settings == rhs_typed.default_settings
        && query_parameters == rhs_typed.query_parameters;
}

void UnionNode::updateTreeHashImpl(HashState & state, CompareOptions options) const
{
    state.update(is_subquery);
    state.update(is_cte);
    state.update(is_materialized);
    state.update(is_recursive_cte);

    if (recursive_cte_table)
    {
        auto full_name = recursive_cte_table->getStorageID().getFullNameNotQuoted();
        state.update(full_name.size());
        state.update(full_name);
    }

    state.update(recursive_cte_key_columns.size());
    for (const auto & key_column_name : recursive_cte_key_columns)
    {
        state.update(key_column_name.size());
        state.update(key_column_name);
    }

    state.update(cte_name.size());
    state.update(cte_name);
    if (options.compare_name_quotes && cte_name_quote != IdentifierPartQuote::Unquoted)
        state.update(static_cast<UInt8>(cte_name_quote));

    state.update(static_cast<size_t>(union_mode));

    state.update(settings_changes.size());
    for (const auto & change : settings_changes)
    {
        state.update(change.name.size());
        state.update(change.name);

        const auto & setting_change_value_dump = change.value.dump();
        state.update(setting_change_value_dump.size());
        state.update(setting_change_value_dump);
    }

    state.update(default_settings.size());
    for (const auto & setting_name : default_settings)
    {
        state.update(setting_name.size());
        state.update(setting_name);
    }

    state.update(query_parameters.size());
    for (const auto & [name, value] : query_parameters)
    {
        state.update(name.size());
        state.update(name);
        state.update(value.size());
        state.update(value);
    }
}

QueryTreeNodePtr UnionNode::cloneImpl() const
{
    auto result_union_node = std::make_shared<UnionNode>(context, union_mode, settings_changes, default_settings, query_parameters);

    result_union_node->is_subquery = is_subquery;
    result_union_node->is_cte = is_cte;
    result_union_node->is_materialized = is_materialized;
    result_union_node->is_recursive_cte = is_recursive_cte;
    result_union_node->is_removal_of_unused_columns_deferred = is_removal_of_unused_columns_deferred;
    result_union_node->recursive_cte_table = recursive_cte_table;
    result_union_node->recursive_cte_key_columns = recursive_cte_key_columns;
    result_union_node->cte_name = cte_name;
    result_union_node->cte_name_quote = cte_name_quote;
    result_union_node->projection_column_display_names = projection_column_display_names;

    return result_union_node;
}

ASTPtr UnionNode::toASTImpl(const ConvertToASTOptions & options) const
{
    /// The union's own query-level `SETTINGS` clause is intentionally NOT serialized onto the
    /// `ASTSelectWithUnionQuery` here. The SQL grammar has no place for it on a *nested* union: the
    /// parser attaches a trailing `SETTINGS` clause of a union to its LAST arm (only the top-level
    /// query gets `ASTQueryWithOutput::settings_ast`), and `QueryTreeBuilder` reads it back from
    /// there. That last arm is a `QueryNode` which carries the very same clause and serializes it
    /// itself, so the clause survives the query-tree -> AST -> text round trip in the one form that
    /// can be re-parsed. Writing it to `settings_ast` instead would format a nested union as
    /// `((SELECT ...) UNION ALL (SELECT ...) SETTINGS ...)`, which no parser accepts.
    auto select_with_union_query = make_intrusive<ASTSelectWithUnionQuery>();
    select_with_union_query->union_mode = union_mode;
    select_with_union_query->is_normalized = true;
    select_with_union_query->children.push_back(getQueriesNode()->toAST(options));
    select_with_union_query->list_of_selects = select_with_union_query->children.back();

    /// Every `QueryNode` is converted to a `ASTSelectWithUnionQuery` wrapping its `ASTSelectQuery`, which is
    /// formatted in parentheses, and a parenthesized SELECT keeps its `SETTINGS` clause to itself
    /// (see `ParserUnionQueryElement`). So if the clause of the last arm is the union's own trailing clause,
    /// leave the arm bare, so that it is read back as the clause of the whole union.
    if (hasSettingsChanges())
    {
        auto is_own_trailing_clause = [&](const ASTPtr & arm)
        {
            const auto * select = arm->as<ASTSelectQuery>();
            const auto * select_settings = select && select->settings() ? select->settings()->as<ASTSetQuery>() : nullptr;
            return select_settings
                && select_settings->changes == settings_changes
                && select_settings->default_settings == default_settings
                && select_settings->query_parameters == query_parameters;
        };

        auto is_intersect = [](SelectUnionMode mode)
        {
            return mode == SelectUnionMode::INTERSECT_ALL || mode == SelectUnionMode::INTERSECT_DISTINCT;
        };

        auto & arms = select_with_union_query->list_of_selects->children;
        auto * last_arm = arms.empty() ? nullptr : arms.back()->as<ASTSelectWithUnionQuery>();
        if (last_arm && last_arm->list_of_selects && !last_arm->list_of_selects->children.empty())
        {
            auto & last_arm_selects = last_arm->list_of_selects->children;
            if (last_arm_selects.size() == 1)
            {
                if (is_own_trailing_clause(last_arm_selects.front()))
                {
                    ASTPtr bare_select = last_arm_selects.front();
                    arms.back() = std::move(bare_select);
                }
            }
            else if (is_intersect(last_arm->union_mode) && !is_intersect(union_mode) && is_own_trailing_clause(last_arm_selects.back()))
            {
                /// The last arm is an `INTERSECT` that got the same clause, as in `A UNION ALL B INTERSECT ALL C SETTINGS ...`:
                /// its own last arm is already bare. Parenthesized, it would again keep the clause to itself, so emit it
                /// in the shape the parser gives it: `INTERSECT` binds tighter than `UNION` and `EXCEPT`, so no parentheses
                /// are needed around it (see `ASTSelectWithUnionQuery::formatQueryImpl`).
                auto intersect_query = make_intrusive<ASTSelectIntersectExceptQuery>();
                intersect_query->final_operator = last_arm->union_mode == SelectUnionMode::INTERSECT_ALL
                    ? ASTSelectIntersectExceptQuery::Operator::INTERSECT_ALL
                    : ASTSelectIntersectExceptQuery::Operator::INTERSECT_DISTINCT;
                intersect_query->children = std::move(last_arm_selects);
                arms.back() = std::move(intersect_query);
            }
        }
    }

    ASTPtr result_query = std::move(select_with_union_query);
    bool set_subquery_cte_name = options.set_subquery_cte_name;

    if (recursive_cte_table)
    {
        auto recursive_select_query = make_intrusive<ASTSelectQuery>();
        recursive_select_query->recursive_with = true;

        auto with_element_ast = make_intrusive<ASTWithElement>();
        with_element_ast->name = cte_name;
        with_element_ast->name_quote = cte_name_quote;
        if (!recursive_cte_key_columns.empty())
        {
            auto key_columns_list_ast = make_intrusive<ASTExpressionList>();
            for (const auto & key_column_name : recursive_cte_key_columns)
                key_columns_list_ast->children.push_back(make_intrusive<ASTIdentifier>(key_column_name));
            with_element_ast->key_columns = std::move(key_columns_list_ast);
        }
        with_element_ast->subquery = make_intrusive<ASTSubquery>(std::move(result_query));
        with_element_ast->children.push_back(with_element_ast->subquery);

        auto with_expression_list_ast = make_intrusive<ASTExpressionList>();
        with_expression_list_ast->children.push_back(std::move(with_element_ast));

        recursive_select_query->setExpression(ASTSelectQuery::Expression::WITH, std::move(with_expression_list_ast));

        /// A union takes its column names from its first select, and so do the pinned (double-quoted) ones.
        /// Keep their quotes, so the round trip preserves `standard` name matching.
        const QueryNode * first_query = nullptr;
        for (const IQueryTreeNode * current = this; current && !first_query;)
        {
            if (const auto * query_node = current->as<QueryNode>())
                first_query = query_node;
            else if (const auto * union_node = current->as<UnionNode>(); union_node && !union_node->getQueries().getNodes().empty())
                current = union_node->getQueries().getNodes().front().get();
            else
                break;
        }
        const Names empty_pinned_names;
        const Names & pinned_column_names = first_query ? first_query->getPinnedProjectionColumnNames() : empty_pinned_names;

        auto select_expression_list_ast = make_intrusive<ASTExpressionList>();
        select_expression_list_ast->children.reserve(recursive_cte_table->columns.size());
        for (const auto & recursive_cte_table_column : recursive_cte_table->columns)
        {
            auto column_quote = std::binary_search(pinned_column_names.begin(), pinned_column_names.end(), recursive_cte_table_column.name)
                ? IdentifierPartQuote::DoubleQuoted
                : IdentifierPartQuote::Unquoted;
            select_expression_list_ast->children.push_back(
                make_intrusive<ASTIdentifier>(IdentifierName({IdentifierPart{recursive_cte_table_column.name, column_quote}})));
        }

        recursive_select_query->setExpression(ASTSelectQuery::Expression::SELECT, std::move(select_expression_list_ast));

        auto table_expression_ast = make_intrusive<ASTTableExpression>();
        table_expression_ast->children.push_back(make_intrusive<ASTTableIdentifier>(IdentifierName({IdentifierPart{cte_name, cte_name_quote}})));
        table_expression_ast->database_and_table_name = table_expression_ast->children.back();

        auto tables_in_select_query_element_ast = make_intrusive<ASTTablesInSelectQueryElement>();
        tables_in_select_query_element_ast->children.push_back(std::move(table_expression_ast));
        tables_in_select_query_element_ast->table_expression = tables_in_select_query_element_ast->children.back();

        ASTPtr tables_in_select_query_ast = make_intrusive<ASTTablesInSelectQuery>();
        tables_in_select_query_ast->children.push_back(std::move(tables_in_select_query_element_ast));

        recursive_select_query->setExpression(ASTSelectQuery::Expression::TABLES, std::move(tables_in_select_query_ast));

        auto recursive_select_with_union_query = make_intrusive<ASTSelectWithUnionQuery>();
        auto recursive_select_with_union_query_list_of_selects = make_intrusive<ASTExpressionList>();
        recursive_select_with_union_query_list_of_selects->children.push_back(std::move(recursive_select_query));
        recursive_select_with_union_query->children.push_back(std::move(recursive_select_with_union_query_list_of_selects));
        recursive_select_with_union_query->list_of_selects = recursive_select_with_union_query->children.back();

        result_query = std::move(recursive_select_with_union_query);
        set_subquery_cte_name = false;
    }

    if (is_subquery)
    {
        auto subquery = make_intrusive<ASTSubquery>(std::move(result_query));
        if (set_subquery_cte_name)
            subquery->cte_name = cte_name;

        result_query = std::move(subquery);
    }

    return result_query;
}

}
