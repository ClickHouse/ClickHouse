#include <memory>
#include <Analyzer/QueryNode.h>

#include <fmt/core.h>

#include <Common/assert_cast.h>
#include <Common/SipHash.h>
#include <Common/FieldVisitorToString.h>
#include <Common/StringUtils.h>
#include <Common/quoteString.h>

#include <Core/NamesAndTypes.h>
#include <Core/Settings.h>

#include <DataTypes/DataTypeCustomSimpleAggregateFunction.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/IDataType.h>

#include <IO/WriteBuffer.h>
#include <IO/WriteHelpers.h>
#include <IO/Operators.h>

#include <Interpreters/Context.h>

#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTInterpolateElement.h>
#include <Parsers/ASTTablesInSelectQuery.h>
#include <Parsers/ASTWithElement.h>
#include <Parsers/ASTSubquery.h>
#include <Parsers/ASTSelectQuery.h>
#include <Parsers/ASTSelectWithUnionQuery.h>
#include <Parsers/ASTSetQuery.h>

#include <Analyzer/ColumnNode.h>
#include <Analyzer/FunctionNode.h>
#include <Analyzer/InterpolateNode.h>
#include <Analyzer/UnionNode.h>
#include <Analyzer/Utils.h>

namespace DB
{

namespace Setting
{
    extern const SettingsBool enable_case_insensitive_syntax;
}

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int BAD_ARGUMENTS;
    extern const int NUMBER_OF_COLUMNS_DOESNT_MATCH;
    extern const int UNSUPPORTED_METHOD;
}

namespace
{

ASTPtr groupByKeyToAST(const QueryTreeNodePtr & key, const ConvertToASTOptions & options)
{
    auto key_ast = key->toAST(options);
    /// The analyzer expands a `tuple` GROUP BY key into its arguments, so wrap it to keep it as one key.
    const auto * function_node = key->as<FunctionNode>();
    if (function_node && function_node->isResolved() && function_node->getFunctionName() == "tuple")
        return makeASTFunction("tuple", std::move(key_ast));
    return key_ast;
}

}

QueryNode::QueryNode(
    ContextMutablePtr context_, SettingsChanges settings_changes_, std::vector<String> default_settings_, NameToNameVector query_parameters_)
    : ITableExpressionNode(QueryTreeNodeType::QUERY, children_size)
    , context(std::move(context_))
    , settings_changes(std::move(settings_changes_))
    , default_settings(std::move(default_settings_))
    , query_parameters(std::move(query_parameters_))
{
    children[with_child_index] = std::make_shared<ListNode>();
    children[projection_child_index] = std::make_shared<ListNode>();
    children[group_by_child_index] = std::make_shared<ListNode>();
    children[window_child_index] = std::make_shared<ListNode>();
    children[order_by_child_index] = std::make_shared<ListNode>();
    children[limit_by_child_index] = std::make_shared<ListNode>();
    children[correlated_columns_list_index] = std::make_shared<ListNode>();
}

QueryNode::QueryNode(ContextMutablePtr context_)
    : QueryNode(std::move(context_), {} /*settings_changes*/)
{}

void QueryNode::resolveProjectionColumns(NamesAndTypes projection_columns_value)
{
    // Ensure the number of aliases matches the number of projection columns
    if (!this->projection_aliases_to_override.empty())
    {
        if (this->projection_aliases_to_override.size() != projection_columns_value.size())
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Number of aliases does not match number of projection columns. "
                "Expected {}, got {}",
                projection_columns_value.size(),
                this->projection_aliases_to_override.size());

        /// The projection can be renamed more than once: e.g. the columns of a CTE `t(a, b)` get one more name
        /// when `x IN t` is rewritten to a join. The second time the names passed here are the overridden ones,
        /// while the `INTERPOLATE` items still refer to the names the columns have in this query, so keep the earliest.
        const bool keep_names_before_override = projection_column_names_before_override.size() == projection_columns_value.size();
        if (!keep_names_before_override)
        {
            projection_column_names_before_override.clear();
            projection_column_names_before_override.reserve(projection_columns_value.size());
        }

        for (size_t i = 0; i < projection_columns_value.size(); ++i)
        {
            if (!keep_names_before_override)
                projection_column_names_before_override.push_back(std::move(projection_columns_value[i].name));
            projection_columns_value[i].name = this->projection_aliases_to_override[i];
        }

        /// The names are kept only if they differ, so that a subquery whose columns are renamed to the same names,
        /// e.g. `(SELECT 1 AS x) AS t(x)`, is the same expression as the subquery without the column aliases.
        bool has_renamed_columns = false;
        for (size_t i = 0; i < projection_columns_value.size(); ++i)
            has_renamed_columns |= projection_column_names_before_override[i] != projection_columns_value[i].name;
        if (!has_renamed_columns)
            projection_column_names_before_override.clear();
    }
    else
    {
        projection_column_names_before_override.clear();
    }
    projection_columns = std::move(projection_columns_value);
}

void QueryNode::removeUnusedProjectionColumns(const std::unordered_set<size_t> & used_projection_columns_indexes)
{
    auto & projection_nodes = getProjection().getNodes();
    size_t projection_columns_size = projection_columns.size();
    size_t write_index = 0;

    for (size_t i = 0; i < projection_columns_size; ++i)
    {
        if (!used_projection_columns_indexes.contains(i))
            continue;

        projection_nodes[write_index] = projection_nodes[i];
        projection_columns[write_index] = projection_columns[i];
        if (!projection_column_names_before_override.empty())
            projection_column_names_before_override[write_index] = projection_column_names_before_override[i];
        ++write_index;
    }

    projection_nodes.erase(projection_nodes.begin() + write_index, projection_nodes.end());
    projection_columns.erase(projection_columns.begin() + write_index, projection_columns.end());
    if (!projection_column_names_before_override.empty())
        projection_column_names_before_override.resize(write_index);

    /// A bare `INTERPOLATE` has an empty list and interpolates every column that is not a sort key, so there is nothing to remove from it.
    if (hasInterpolate() && !getInterpolate()->as<ListNode &>().getNodes().empty())
    {
        /// An `INTERPOLATE` item names its target by the name the column has in this query,
        /// not by the name given to it from outside, e.g. by the column aliases of a CTE `t(a, b)`.
        std::unordered_set<String> used_projection_columns;
        /// The targets are lower-cased with `enable_case_insensitive_syntax`, a projection column of `*` keeps its real name.
        const bool ignore_case = getContext()->getSettingsRef()[Setting::enable_case_insensitive_syntax];
        auto add_used_projection_column = [&](const String & name)
        {
            used_projection_columns.insert(ignore_case ? toLowerCopyASCII(name) : name);
        };
        if (!projection_column_names_before_override.empty())
            for (const auto & name : projection_column_names_before_override)
                add_used_projection_column(name);
        else
            for (const auto & projection : projection_columns)
                add_used_projection_column(projection.name);

        auto & interpolate_node = getInterpolate();
        auto & interpolate_list_nodes = interpolate_node->as<ListNode &>().getNodes();
        std::erase_if(
            interpolate_list_nodes,
            [&used_projection_columns](const QueryTreeNodePtr & interpolate)
            { return !used_projection_columns.contains(interpolate->as<InterpolateNode &>().getExpressionName()); });

        if (interpolate_list_nodes.empty())
            interpolate_node = nullptr;
    }
}

ColumnNodePtrWithLocalHashSet QueryNode::getCorrelatedColumnsSet() const
{
    ColumnNodePtrWithLocalHashSet result;

    const auto & correlated_columns = getCorrelatedColumns().getNodes();
    result.reserve(correlated_columns.size());

    for (const auto & column : correlated_columns)
    {
        result.insert(std::static_pointer_cast<ColumnNode>(column));
    }
    return result;
}

void QueryNode::addCorrelatedColumn(const QueryTreeNodePtr & correlated_column)
{
    auto & correlated_columns = getCorrelatedColumns().getNodes();
    for (const auto & column : correlated_columns)
    {
        if (column->isEqual(*correlated_column))
            return;
    }
    correlated_columns.push_back(correlated_column);
}

DataTypePtr QueryNode::getResultType() const
{
    if (isCorrelated())
    {
        if (projection_columns.size() == 1)
        {
            /// Scalar correlated subquery must return nullable result,
            /// because it must return NULL value if subquery produces an empty result set.
            ///
            /// Example:
            ///
            /// SELECT
            ///     *
            /// FROM partsupp as ps
            /// WHERE ps.ps_availqty > (
            ///         SELECT 0.5 * sum(l.l_quantity)
            ///         FROM lineitem as l
            ///         WHERE (l.l_partkey = ps.ps_partkey) AND (l.l_suppkey = ps.ps_suppkey)
            ///     )
            ///
            /// In this case, if the subquery returns a non-nullable value, it'll be evaluate to `0` for empty result set.
            /// It will lead to incorrect result, because the condition `ps.ps_availqty > 0` will be true.
            /// To avoid this, we return Null value here and the condition will evaluate to false.
            const auto & type = projection_columns[0].type;
            return makeNullableOrLowCardinalityNullableSafe(isNullableOrLowCardinalityNullable(type) ? type : removeSimpleAggregateFunction(type));
        }
        else
            /// Reachable from plain SQL: dropping `EXISTS` from `NOT EXISTS (SELECT * FROM t WHERE t.a = o.b)`
            /// leaves a correlated subquery of several columns where a single value is expected, so describe
            /// the query rather than the method that could not answer for it.
            throw Exception(ErrorCodes::NUMBER_OF_COLUMNS_DOESNT_MATCH,
                "A correlated subquery used as an expression must return exactly one column, but it returns {}",
                projection_columns.size());
    }
    throw Exception(ErrorCodes::UNSUPPORTED_METHOD, "Method getResultType is supported only for correlated query node");
}

void QueryNode::dumpTreeImpl(WriteBuffer & buffer, FormatState & format_state, size_t indent) const
{
    buffer << std::string(indent, ' ') << "QUERY id: " << format_state.getNodeId(this);

    if (hasAlias())
        buffer << ", alias: " << getAlias();

    if (is_subquery)
        buffer << ", is_subquery: " << is_subquery;

    if (is_cte)
        buffer << ", is_cte: " << is_cte;

    if (is_materialized)
        buffer << ", is_materialized: " << is_materialized;

    if (is_recursive_with)
        buffer << ", is_recursive_with: " << is_recursive_with;

    if (is_distinct)
        buffer << ", is_distinct: " << is_distinct;

    if (is_limit_with_ties)
        buffer << ", is_limit_with_ties: " << is_limit_with_ties;

    if (is_group_by_with_totals)
        buffer << ", is_group_by_with_totals: " << is_group_by_with_totals;

    if (is_group_by_all)
        buffer << ", is_group_by_all: " << is_group_by_all;

    if (is_order_by_all)
        buffer << ", is_order_by_all: " << is_order_by_all;

    if (is_limit_by_all)
        buffer << ", is_limit_by_all: " << is_limit_by_all;

    if (is_shuffle)
        buffer << ", is_shuffle: " << is_shuffle;
    if (is_limit_after_all)
        buffer << ", is_limit_after_all: " << is_limit_after_all;
    if (is_removal_of_unused_columns_deferred)
        buffer << ", is_removal_of_unused_columns_deferred: " << is_removal_of_unused_columns_deferred;

    std::string group_by_type;
    if (is_group_by_with_rollup)
        group_by_type = "rollup";
    else if (is_group_by_with_cube)
        group_by_type = "cube";
    else if (is_group_by_with_grouping_sets)
        group_by_type = "grouping_sets";

    if (!group_by_type.empty())
        buffer << ", group_by_type: " << group_by_type;

    if (!cte_name.empty())
        buffer << ", cte_name: " << cte_name;

    if (isCorrelated())
    {
        buffer << ", is_correlated: 1\n" << std::string(indent + 2, ' ') << "CORRELATED COLUMNS\n";
        getCorrelatedColumns().dumpTreeImpl(buffer, format_state, indent + 4);
    }

    if (hasWith())
    {
        buffer << '\n' << std::string(indent + 2, ' ') << "WITH\n";
        getWith().dumpTreeImpl(buffer, format_state, indent + 4);
    }

    if (!projection_columns.empty())
    {
        buffer << '\n';
        buffer << std::string(indent + 2, ' ') << "PROJECTION COLUMNS\n";

        size_t projection_columns_size = projection_columns.size();
        for (size_t i = 0; i < projection_columns_size; ++i)
        {
            const auto & projection_column = projection_columns[i];
            buffer << std::string(indent + 4, ' ') << projection_column.name << " " << projection_column.type->getName();
            if (i + 1 != projection_columns_size)
                buffer << '\n';
        }
    }

    buffer << '\n';
    buffer << std::string(indent + 2, ' ') << "PROJECTION\n";
    getProjection().dumpTreeImpl(buffer, format_state, indent + 4);

    if (children[join_tree_child_index])
    {
        buffer << '\n' << std::string(indent + 2, ' ') << "JOIN TREE\n";
        children[join_tree_child_index]->dumpTreeImpl(buffer, format_state, indent + 4);
    }

    if (getPrewhere())
    {
        buffer << '\n' << std::string(indent + 2, ' ') << "PREWHERE\n";
        getPrewhere()->dumpTreeImpl(buffer, format_state, indent + 4);
    }

    if (getWhere())
    {
        buffer << '\n' << std::string(indent + 2, ' ') << "WHERE\n";
        getWhere()->dumpTreeImpl(buffer, format_state, indent + 4);
    }

    if (!is_group_by_all && hasGroupBy())
    {
        buffer << '\n' << std::string(indent + 2, ' ') << "GROUP BY\n";
        getGroupBy().dumpTreeImpl(buffer, format_state, indent + 4);
    }

    if (hasHaving())
    {
        buffer << '\n' << std::string(indent + 2, ' ') << "HAVING\n";
        getHaving()->dumpTreeImpl(buffer, format_state, indent + 4);
    }

    if (hasWindow())
    {
        buffer << '\n' << std::string(indent + 2, ' ') << "WINDOW\n";
        getWindow().dumpTreeImpl(buffer, format_state, indent + 4);
    }

    if (hasQualify())
    {
        buffer << '\n' << std::string(indent + 2, ' ') << "QUALIFY\n";
        getQualify()->dumpTreeImpl(buffer, format_state, indent + 4);
    }

    if (hasOrderBy())
    {
        buffer << '\n' << std::string(indent + 2, ' ') << "ORDER BY\n";
        getOrderBy().dumpTreeImpl(buffer, format_state, indent + 4);
    }

    if (hasInterpolate())
    {
        buffer << '\n' << std::string(indent + 2, ' ') << "INTERPOLATE\n";
        getInterpolate()->dumpTreeImpl(buffer, format_state, indent + 4);
    }

    if (hasLimitByLimit())
    {
        buffer << '\n' << std::string(indent + 2, ' ') << "LIMIT BY LIMIT\n";
        getLimitByLimit()->dumpTreeImpl(buffer, format_state, indent + 4);
    }

    if (hasLimitByOffset())
    {
        buffer << '\n' << std::string(indent + 2, ' ') << "LIMIT BY OFFSET\n";
        getLimitByOffset()->dumpTreeImpl(buffer, format_state, indent + 4);
    }

    if (hasLimitBy())
    {
        buffer << '\n' << std::string(indent + 2, ' ') << "LIMIT BY\n";
        getLimitBy().dumpTreeImpl(buffer, format_state, indent + 4);
    }

    if (hasLimit())
    {
        buffer << '\n' << std::string(indent + 2, ' ') << "LIMIT\n";
        getLimit()->dumpTreeImpl(buffer, format_state, indent + 4);
    }

    if (hasLimitAfter())
    {
        buffer << '\n' << std::string(indent + 2, ' ') << "LIMIT AFTER\n";
        getLimitAfter()->dumpTreeImpl(buffer, format_state, indent + 4);
    }

    if (hasLimitUntil())
    {
        buffer << '\n' << std::string(indent + 2, ' ') << "LIMIT UNTIL\n";
        getLimitUntil()->dumpTreeImpl(buffer, format_state, indent + 4);
    }

    if (hasOffset())
    {
        buffer << '\n' << std::string(indent + 2, ' ') << "OFFSET\n";
        getOffset()->dumpTreeImpl(buffer, format_state, indent + 4);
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
}

bool QueryNode::isEqualImpl(const IQueryTreeNode & rhs, CompareOptions options) const
{
    const auto & rhs_typed = assert_cast<const QueryNode &>(rhs);

    return is_subquery == rhs_typed.is_subquery &&
        (options.ignore_cte || (is_cte == rhs_typed.is_cte && cte_name == rhs_typed.cte_name && is_materialized == rhs_typed.is_materialized)) &&
        is_recursive_with == rhs_typed.is_recursive_with &&
        is_distinct == rhs_typed.is_distinct &&
        is_limit_with_ties == rhs_typed.is_limit_with_ties &&
        is_group_by_with_totals == rhs_typed.is_group_by_with_totals &&
        is_group_by_with_rollup == rhs_typed.is_group_by_with_rollup &&
        is_group_by_with_cube == rhs_typed.is_group_by_with_cube &&
        is_group_by_with_grouping_sets == rhs_typed.is_group_by_with_grouping_sets &&
        is_group_by_all == rhs_typed.is_group_by_all &&
        is_order_by_all == rhs_typed.is_order_by_all &&
        is_limit_by_all == rhs_typed.is_limit_by_all &&
        is_shuffle == rhs_typed.is_shuffle &&
        is_limit_after_all == rhs_typed.is_limit_after_all &&
        projection_columns == rhs_typed.projection_columns &&
        projection_column_names_before_override == rhs_typed.projection_column_names_before_override &&
        settings_changes == rhs_typed.settings_changes &&
        default_settings == rhs_typed.default_settings &&
        query_parameters == rhs_typed.query_parameters;
}

void QueryNode::updateTreeHashImpl(HashState & state, CompareOptions options) const
{
    state.update(is_subquery);

    if (options.ignore_cte)
    {
        state.update(false);
        state.update(size_t(0));
        state.update(std::string());
    }
    else
    {
        state.update(is_cte);
        state.update(cte_name.size());
        state.update(cte_name);
    }

    state.update(projection_columns.size());
    for (const auto & projection_column : projection_columns)
    {
        state.update(projection_column.name.size());
        state.update(projection_column.name);

        projection_column.type->updateHash(state);
    }

    /// A resolved node has already applied these aliases to `projection_columns`.
    if (!isResolved())
    {
        for (const auto & projection_alias : projection_aliases_to_override)
        {
            state.update(projection_alias.size());
            state.update(projection_alias);
        }
    }

    /// The `INTERPOLATE` items refer to the columns by these names, so they decide which column is interpolated.
    state.update(projection_column_names_before_override.size());
    for (const auto & name_before_override : projection_column_names_before_override)
    {
        state.update(name_before_override.size());
        state.update(name_before_override);
    }

    state.update(is_materialized);
    state.update(is_recursive_with);
    state.update(is_distinct);
    state.update(is_limit_with_ties);
    state.update(is_group_by_with_totals);
    state.update(is_group_by_with_rollup);
    state.update(is_group_by_with_cube);
    state.update(is_group_by_with_grouping_sets);
    state.update(is_group_by_all);
    state.update(is_order_by_all);
    state.update(is_limit_by_all);
    state.update(is_shuffle);
    state.update(is_limit_after_all);

    state.update(settings_changes.size());

    for (const auto & setting_change : settings_changes)
    {
        state.update(setting_change.name.size());
        state.update(setting_change.name);
        state.update(setting_change.shorthand);

        auto setting_change_value_dump = setting_change.value.dump();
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

QueryTreeNodePtr QueryNode::cloneImpl() const
{
    auto result_query_node = std::make_shared<QueryNode>(context);

    result_query_node->is_subquery = is_subquery;
    result_query_node->is_cte = is_cte;
    result_query_node->is_materialized = is_materialized;
    result_query_node->is_recursive_with = is_recursive_with;
    result_query_node->is_distinct = is_distinct;
    result_query_node->is_limit_with_ties = is_limit_with_ties;
    result_query_node->is_group_by_with_totals = is_group_by_with_totals;
    result_query_node->is_group_by_with_rollup = is_group_by_with_rollup;
    result_query_node->is_group_by_with_cube = is_group_by_with_cube;
    result_query_node->is_group_by_with_grouping_sets = is_group_by_with_grouping_sets;
    result_query_node->is_group_by_all = is_group_by_all;
    result_query_node->is_order_by_all = is_order_by_all;
    result_query_node->is_limit_by_all = is_limit_by_all;
    result_query_node->is_shuffle = is_shuffle;
    result_query_node->is_limit_after_all = is_limit_after_all;
    result_query_node->is_removal_of_unused_columns_deferred = is_removal_of_unused_columns_deferred;
    result_query_node->cte_name = cte_name;
    result_query_node->projection_columns = projection_columns;
    result_query_node->settings_changes = settings_changes;
    result_query_node->default_settings = default_settings;
    result_query_node->query_parameters = query_parameters;
    result_query_node->projection_aliases_to_override = projection_aliases_to_override;
    result_query_node->projection_column_names_before_override = projection_column_names_before_override;

    return result_query_node;
}

namespace
{

/// Collect the names a fresh name must not collide with: short identifiers and alias declarations, e.g. `y_1` in `(1 AS y_1)`.
void collectShortIdentifierNames(const ASTPtr & ast, std::unordered_set<String> & names)
{
    if (auto alias = ast->tryGetAlias(); !alias.empty())
        names.insert(alias);

    if (auto * identifier = ast->as<ASTIdentifier>())
    {
        if (identifier->isShort())
            names.insert(identifier->shortName());
        return;
    }

    for (const auto & child : ast->children)
        collectShortIdentifierNames(child, names);
}

/// Inside the expression of an `INTERPOLATE` item, the interpolated column is the only one written as a short identifier
/// with this name: it shadows everything else there. Subqueries have their own names and are not visited.
/// A lambda parameter with the same name shadows the column in the lambda body, so the body is left as is there.
/// A lambda parameter with the new name is renamed to a fresh name first, so that it does not capture the renamed column.
void renameShortIdentifier(const ASTPtr & ast, const String & name, const String & new_name)
{
    if (ast->as<ASTSubquery>() || ast->as<ASTSelectWithUnionQuery>() || ast->as<ASTSelectQuery>())
        return;

    if (auto * identifier = ast->as<ASTIdentifier>())
    {
        if (identifier->isShort() && identifier->shortName() == name)
            identifier->setShortName(new_name);
        return;
    }

    if (auto * function = ast->as<ASTFunction>(); function && function->isLambdaFunction() && function->arguments
        && function->arguments->children.size() == 2)
    {
        const auto * parameters_function = function->arguments->children[0]->as<ASTFunction>();
        const auto & body = function->arguments->children[1];
        if (parameters_function && parameters_function->arguments)
        {
            ASTIdentifier * parameter_with_new_name = nullptr;
            for (const auto & parameter_ast : parameters_function->arguments->children)
            {
                auto * parameter = parameter_ast->as<ASTIdentifier>();
                if (!parameter)
                    continue;
                if (parameter->name() == name)
                    return;
                if (parameter->name() == new_name)
                    parameter_with_new_name = parameter;
            }

            if (parameter_with_new_name)
            {
                std::unordered_set<String> used_names;
                collectShortIdentifierNames(ast, used_names);
                used_names.insert(name);

                String fresh_name;
                for (size_t i = 1;; ++i)
                {
                    fresh_name = new_name + "_" + std::to_string(i);
                    if (!used_names.contains(fresh_name))
                        break;
                }

                renameShortIdentifier(body, new_name, fresh_name);
                parameter_with_new_name->setShortName(fresh_name);
            }

            renameShortIdentifier(body, name, new_name);
            return;
        }
    }

    for (const auto & child : ast->children)
        renameShortIdentifier(child, name, new_name);
}

/// Collect the alias declarations of an `INTERPOLATE` item expression. Subqueries have their own aliases and are not visited.
void collectAliasDeclarations(const ASTPtr & ast, std::unordered_set<String> & aliases)
{
    if (ast->as<ASTSubquery>() || ast->as<ASTSelectWithUnionQuery>() || ast->as<ASTSelectQuery>())
        return;

    if (auto alias = ast->tryGetAlias(); !alias.empty())
        aliases.insert(alias);

    for (const auto & child : ast->children)
        collectAliasDeclarations(child, aliases);
}

/// Rename the alias declarations with the name `name` in an `INTERPOLATE` item expression. Subqueries are not visited.
void renameAliasDeclarations(const ASTPtr & ast, const String & name, const String & new_name)
{
    if (ast->as<ASTSubquery>() || ast->as<ASTSelectWithUnionQuery>() || ast->as<ASTSelectQuery>())
        return;

    if (ast->tryGetAlias() == name)
        ast->setAlias(new_name);

    for (const auto & child : ast->children)
        renameAliasDeclarations(child, name, new_name);
}

}

ASTPtr QueryNode::toASTImpl(const ConvertToASTOptions & options) const
{
    auto select_query = make_intrusive<ASTSelectQuery>();
    /// Preserve the parser invariant `recursive_with -> with() != nullptr`.
    select_query->recursive_with = is_recursive_with && hasWith();
    select_query->distinct = is_distinct;
    select_query->limit_with_ties = is_limit_with_ties;
    select_query->group_by_with_totals = is_group_by_with_totals;
    select_query->group_by_with_rollup = is_group_by_with_rollup;
    select_query->group_by_with_cube = is_group_by_with_cube;
    select_query->group_by_with_grouping_sets = is_group_by_with_grouping_sets;
    select_query->group_by_all = is_group_by_all;
    select_query->order_by_all = is_order_by_all;
    select_query->shuffle = is_shuffle;
    select_query->limit_by_all = is_limit_by_all;
    select_query->limit_after_all = is_limit_after_all;
    select_query->is_view_inner_query = getContext()->isViewInnerQuery();

    if (hasWith())
    {
        const auto & with = getWith();
        auto expression_list_ast = make_intrusive<ASTExpressionList>();
        expression_list_ast->children.reserve(with.getNodes().size());

        for (const auto & with_node : with)
        {
            auto with_node_ast = with_node->toAST(options);
            expression_list_ast->children.push_back(with_node_ast);

            const auto * with_query_node = with_node->as<QueryNode>();
            const auto * with_union_node = with_node->as<UnionNode>();
            if (!with_query_node && !with_union_node)
                continue;

            bool is_with_node_cte = with_query_node ? with_query_node->isCTE() : with_union_node->isCTE();
            if (!is_with_node_cte)
                continue;

            const auto & with_node_cte_name = with_query_node ? with_query_node->cte_name : with_union_node->getCTEName();

            auto * with_node_ast_subquery = with_node_ast->as<ASTSubquery>();
            if (with_node_ast_subquery)
                with_node_ast_subquery->cte_name = "";

            auto with_element_ast = make_intrusive<ASTWithElement>();
            with_element_ast->name = with_node_cte_name;
            with_element_ast->subquery = std::move(with_node_ast);
            with_element_ast->children.push_back(with_element_ast->subquery);
            with_element_ast->is_materialized = with_query_node ? with_query_node->isMaterialized() : with_union_node->isMaterialized();

            /// Like `aliases`, `ASTWithElement::key_columns` is not a child.
            if (with_union_node && with_union_node->hasRecursiveCTEKeyColumns())
            {
                auto key_columns_ast = make_intrusive<ASTExpressionList>();
                for (const auto & key_column_name : with_union_node->getRecursiveCTEKeyColumns())
                    key_columns_ast->children.push_back(make_intrusive<ASTIdentifier>(key_column_name));

                with_element_ast->key_columns = std::move(key_columns_ast);
            }

            /// The parser leaves `ASTWithElement::aliases` out of `children`, so match it here.
            const auto & cte_column_aliases = getColumnAliasesToRestore(with_node);
            if (!cte_column_aliases.empty())
            {
                auto cte_column_aliases_ast = make_intrusive<ASTExpressionList>();
                cte_column_aliases_ast->children.reserve(cte_column_aliases.size());
                for (const auto & cte_column_alias : cte_column_aliases)
                    cte_column_aliases_ast->children.push_back(make_intrusive<ASTIdentifier>(cte_column_alias));

                with_element_ast->aliases = std::move(cte_column_aliases_ast);
            }

            expression_list_ast->children.back() = std::move(with_element_ast);
        }

        select_query->setExpression(ASTSelectQuery::Expression::WITH, std::move(expression_list_ast));
    }

    auto projection_ast = getProjection().toAST(options);
    auto & projection_expression_list_ast = projection_ast->as<ASTExpressionList &>();
    size_t projection_expression_list_ast_children_size = projection_expression_list_ast.children.size();
    if (projection_expression_list_ast_children_size != getProjection().getNodes().size())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Query node invalid projection conversion to AST");

    if (!projection_columns.empty())
    {
        for (size_t i = 0; i < projection_expression_list_ast_children_size; ++i)
        {
            auto * ast_with_alias = dynamic_cast<ASTWithAlias *>(projection_expression_list_ast.children[i].get());

            if (ast_with_alias)
                ast_with_alias->setAlias(projection_columns[i].name);
        }
    }

    select_query->setExpression(ASTSelectQuery::Expression::SELECT, std::move(projection_ast));

    ASTPtr tables_in_select_query_ast = make_intrusive<ASTTablesInSelectQuery>();
    addTableExpressionOrJoinIntoTablesInSelectQuery(tables_in_select_query_ast, children[join_tree_child_index], options);
    select_query->setExpression(ASTSelectQuery::Expression::TABLES, std::move(tables_in_select_query_ast));

    if (getPrewhere())
        select_query->setExpression(ASTSelectQuery::Expression::PREWHERE, getPrewhere()->toAST(options));

    if (getWhere())
        select_query->setExpression(ASTSelectQuery::Expression::WHERE, getWhere()->toAST(options));

    if (!is_group_by_all && hasGroupBy())
    {
        auto keys_to_ast = [&options](const ListNode & keys)
        {
            auto keys_ast = make_intrusive<ASTExpressionList>();
            keys_ast->children.reserve(keys.getNodes().size());
            for (const auto & key : keys)
                keys_ast->children.push_back(groupByKeyToAST(key, options));
            return keys_ast;
        };

        ASTPtr group_by_ast;
        if (is_group_by_with_grouping_sets)
        {
            auto grouping_sets_ast = make_intrusive<ASTExpressionList>();
            grouping_sets_ast->children.reserve(getGroupBy().getNodes().size());
            for (const auto & grouping_set : getGroupBy())
                grouping_sets_ast->children.push_back(keys_to_ast(grouping_set->as<const ListNode &>()));
            group_by_ast = std::move(grouping_sets_ast);
        }
        else
            group_by_ast = keys_to_ast(getGroupBy());

        select_query->setExpression(ASTSelectQuery::Expression::GROUP_BY, std::move(group_by_ast));
    }

    if (hasHaving())
        select_query->setExpression(ASTSelectQuery::Expression::HAVING, getHaving()->toAST(options));

    if (hasWindow())
        select_query->setExpression(ASTSelectQuery::Expression::WINDOW, getWindow().toAST(options));

    if (hasQualify())
        select_query->setExpression(ASTSelectQuery::Expression::QUALIFY, getQualify()->toAST(options));

    if (hasOrderBy())
        select_query->setExpression(ASTSelectQuery::Expression::ORDER_BY, getOrderBy().toAST(options));

    if (hasInterpolate())
    {
        auto interpolate_ast = getInterpolate()->toAST(options);

        /// The projection above is written with the names given to the columns from outside, while an `INTERPOLATE` item
        /// refers to its column by the name it has in this query. Rename the items as well, so that the query is valid
        /// for whoever parses it again, e.g. a shard.
        /// Several projection columns can have the same name in this query, e.g. `SELECT x, x`, and an item interpolates
        /// all of them, while from outside they have distinct names. Such an item becomes one item per column.
        if (!projection_column_names_before_override.empty())
        {
            std::unordered_map<String, std::vector<String>> renamed_columns;
            bool has_renamed_columns = false;
            for (size_t i = 0; i < projection_columns.size(); ++i)
            {
                renamed_columns[projection_column_names_before_override[i]].push_back(projection_columns[i].name);
                has_renamed_columns |= projection_column_names_before_override[i] != projection_columns[i].name;
            }

            if (has_renamed_columns)
            {
                /// An alias declared in an item expression may have the name given to a column from outside, e.g. `y` in
                /// `INTERPOLATE (x AS x + (1 AS y))` with the column `x` named `y` from outside. Then the query would have
                /// two different expressions for this alias. Rename such an alias and its references to a fresh name.
                std::unordered_set<String> new_names;
                for (size_t i = 0; i < projection_columns.size(); ++i)
                    if (projection_column_names_before_override[i] != projection_columns[i].name)
                        new_names.insert(projection_columns[i].name);

                std::unordered_set<String> used_names;
                bool used_names_collected = false;
                for (const auto & interpolate_element_ast : interpolate_ast->children)
                {
                    auto & interpolate_element = interpolate_element_ast->as<ASTInterpolateElement &>();
                    std::unordered_set<String> aliases;
                    collectAliasDeclarations(interpolate_element.expr, aliases);
                    for (const auto & alias : aliases)
                    {
                        /// The interpolated column itself is referenced by its name in this query, it is renamed below.
                        if (!new_names.contains(alias) || alias == interpolate_element.column)
                            continue;

                        if (!used_names_collected)
                        {
                            collectShortIdentifierNames(select_query, used_names);
                            collectShortIdentifierNames(interpolate_ast, used_names);
                            for (size_t i = 0; i < projection_columns.size(); ++i)
                            {
                                used_names.insert(projection_column_names_before_override[i]);
                                used_names.insert(projection_columns[i].name);
                            }
                            used_names_collected = true;
                        }

                        String fresh_name;
                        for (size_t i = 1;; ++i)
                        {
                            fresh_name = alias + "_" + std::to_string(i);
                            if (!used_names.contains(fresh_name))
                                break;
                        }
                        used_names.insert(fresh_name);

                        renameShortIdentifier(interpolate_element.expr, alias, fresh_name);
                        renameAliasDeclarations(interpolate_element.expr, alias, fresh_name);
                    }
                }

                ASTs renamed_interpolate_elements;
                renamed_interpolate_elements.reserve(interpolate_ast->children.size());
                for (const auto & interpolate_element_ast : interpolate_ast->children)
                {
                    const auto & interpolate_element = interpolate_element_ast->as<const ASTInterpolateElement &>();
                    auto it = renamed_columns.find(interpolate_element.column);
                    if (it == renamed_columns.end())
                    {
                        renamed_interpolate_elements.push_back(interpolate_element_ast);
                        continue;
                    }

                    for (const auto & new_name : it->second)
                    {
                        auto renamed_element_ast = interpolate_element_ast->clone();
                        auto & renamed_element = renamed_element_ast->as<ASTInterpolateElement &>();
                        renameShortIdentifier(renamed_element.expr, interpolate_element.column, new_name);
                        renamed_element.column = new_name;
                        renamed_interpolate_elements.push_back(std::move(renamed_element_ast));
                    }
                }
                interpolate_ast->children = std::move(renamed_interpolate_elements);
            }
        }

        select_query->setExpression(ASTSelectQuery::Expression::INTERPOLATE, std::move(interpolate_ast));
    }

    if (hasLimitByLimit())
        select_query->setExpression(ASTSelectQuery::Expression::LIMIT_BY_LENGTH, getLimitByLimit()->toAST(options));

    if (hasLimitByOffset())
        select_query->setExpression(ASTSelectQuery::Expression::LIMIT_BY_OFFSET, getLimitByOffset()->toAST(options));

    if (hasLimitBy())
        select_query->setExpression(ASTSelectQuery::Expression::LIMIT_BY, getLimitBy().toAST(options));

    if (hasLimit())
        select_query->setExpression(ASTSelectQuery::Expression::LIMIT_LENGTH, getLimit()->toAST(options));

    if (hasLimitAfter())
        select_query->setExpression(ASTSelectQuery::Expression::LIMIT_AFTER, getLimitAfter()->toAST(options));

    if (hasLimitUntil())
        select_query->setExpression(ASTSelectQuery::Expression::LIMIT_UNTIL, getLimitUntil()->toAST(options));

    if (hasOffset())
        select_query->setExpression(ASTSelectQuery::Expression::LIMIT_OFFSET, getOffset()->toAST(options));


    if (hasSettingsChanges())
    {
        auto settings_query = make_intrusive<ASTSetQuery>();
        settings_query->changes = settings_changes;
        settings_query->default_settings = default_settings;
        settings_query->query_parameters = query_parameters;
        settings_query->is_standalone = false;
        select_query->setExpression(ASTSelectQuery::Expression::SETTINGS, std::move(settings_query));
    }

    auto result_select_query = make_intrusive<ASTSelectWithUnionQuery>();
    result_select_query->union_mode = SelectUnionMode::UNION_DEFAULT;

    auto list_of_selects = make_intrusive<ASTExpressionList>();
    list_of_selects->children.push_back(std::move(select_query));

    result_select_query->children.push_back(std::move(list_of_selects));
    result_select_query->list_of_selects = result_select_query->children.back();

    if (is_subquery)
    {
        auto subquery = make_intrusive<ASTSubquery>(std::move(result_select_query));
        if (options.set_subquery_cte_name)
            subquery->cte_name = cte_name;
        return subquery;
    }

    return result_select_query;
}

}
