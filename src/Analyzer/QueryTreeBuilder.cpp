#include <Interpreters/applyColumnsTransformer.h>
#include <Analyzer/QueryTreeBuilder.h>

#include <unordered_set>

#include <Common/FieldVisitorToString.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/SettingSource.h>
#include <Common/StringUtils.h>
#include <Common/quoteString.h>

#include <DataTypes/FieldToDataType.h>
#include <Parsers/ASTSelectWithUnionQuery.h>
#include <Parsers/ASTSelectIntersectExceptQuery.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTSelectQuery.h>
#include <Parsers/ASTTablesInSelectQuery.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTQueryParameter.h>
#include <Parsers/ASTAsterisk.h>
#include <Parsers/ASTQualifiedAsterisk.h>
#include <Parsers/ASTColumnsMatcher.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTSubquery.h>
#include <Parsers/ASTWithElement.h>
#include <Parsers/ASTColumnsTransformers.h>
#include <Parsers/ASTOrderByElement.h>
#include <Parsers/ASTInterpolateElement.h>
#include <Core/Streaming/CursorTree.h>

#include <Parsers/ASTSampleRatio.h>
#include <Parsers/ASTStreamSettings.h>
#include <Parsers/ASTWindowDefinition.h>
#include <Parsers/ASTSetQuery.h>
#include <Parsers/ExpressionElementParsers.h>
#include <Parsers/parseQuery.h>

#include <Analyzer/IdentifierNode.h>
#include <Analyzer/MatcherNode.h>
#include <Analyzer/ColumnTransformers.h>
#include <Analyzer/ConstantNode.h>
#include <Analyzer/FunctionNode.h>
#include <Analyzer/LambdaNode.h>
#include <Analyzer/SortNode.h>
#include <Analyzer/InterpolateNode.h>
#include <Analyzer/WindowNode.h>
#include <Analyzer/TableFunctionNode.h>
#include <Analyzer/QueryNode.h>
#include <Analyzer/ArrayJoinNode.h>
#include <Analyzer/JoinNode.h>
#include <Analyzer/UnionNode.h>
#include <Analyzer/UnionOfConstantsToValues.h>

#include <Core/Settings.h>

#include <Databases/IDatabase.h>

#include <Interpreters/Context.h>


namespace DB
{

namespace Setting
{
    extern const SettingsBool any_join_distinct_right_table_keys;
    extern const SettingsBool enable_case_insensitive_syntax;
    extern const SettingsJoinStrictness join_default_strictness;
    extern const SettingsBool enable_order_by_all;
    extern const SettingsBool use_variant_as_common_type;
    extern const SettingsString implicit_table_at_top_level;
    extern const SettingsUInt64 max_bytes_in_distinct;
    extern const SettingsUInt64 max_bytes_to_sort;
    extern const SettingsUInt64 max_query_size;
    extern const SettingsUInt64 max_rows_in_distinct;
    extern const SettingsUInt64 max_rows_to_group_by;
    extern const SettingsUInt64 max_rows_to_sort;
    extern const SettingsUInt64 max_parser_depth;
    extern const SettingsUInt64 max_parser_backtracks;
    extern const SettingsBool enable_keyed_recursive_cte;
}


namespace ErrorCodes
{
    extern const int UNSUPPORTED_METHOD;
    extern const int LOGICAL_ERROR;
    extern const int EXPECTED_ALL_OR_ANY;
    extern const int NOT_IMPLEMENTED;
    extern const int BAD_ARGUMENTS;
    extern const int UNKNOWN_QUERY_PARAMETER;
    extern const int SUPPORT_IS_DISABLED;
}

namespace
{

/// An `Identifier` query parameter that was never substituted: an empty name part, with the parameter as a child.
void throwIfQueryParameter(const ASTIdentifier & identifier)
{
    if (!identifier.isParam())
        return;

    const auto & parameter = static_cast<const IAST &>(identifier).children.front()->as<ASTQueryParameter &>();
    throw Exception(ErrorCodes::UNKNOWN_QUERY_PARAMETER, "Query parameter {} was not set", backQuote(parameter.name));
}

class QueryTreeBuilder
{
public:
    /// The part of the build state that depends on the position in the query.
    struct BuildState
    {
        /// Identifiers and aliases are lower-cased, see `enable_case_insensitive_syntax`.
        bool lower_case_identifiers = false;
    };

    QueryTreeNodePtr buildQueryTreeNode(ASTPtr query_, ContextPtr context_);

    [[nodiscard]] std::shared_ptr<TableFunctionNode> buildTableFunction(const ASTPtr & table_function, const ContextPtr & context, BuildState state) const;

    /// Marks the replaced chains of `UNION` of constants that are read in a stream for every row.
    /// It is called once everything is built, see `TableFunctionNode::isUnionOfConstantsReadRowPerStream`.
    void finishUnionsOfConstants() const;

private:

    /// Whether the context the query tree is built in, or the context of any query in it (with its `SETTINGS`),
    /// has a limit that is checked for every stream (see `hasLimitsPerStream`) or is the context of the query of a view,
    /// see `TableFunctionNode::isUnionOfConstantsReadRowPerStream`.
    mutable bool any_query_has_limits_per_stream = false;

    /// The table functions that replaced chains of `UNION` of constants in the query tree that is built.
    mutable VectorWithMemoryTracking<std::shared_ptr<TableFunctionNode>> union_of_constants_nodes;

    /// Notes the limits that are checked for every stream in a context that a query is built in or with.
    void noteLimitsPerStream(const ContextPtr & context) const;

    struct CommonTableExpressionData
    {
        std::string_view cte_name;
        bool is_materialized = false;
        /// The common table expression is in the list of `WITH RECURSIVE`.
        bool is_recursive = false;
        Names key_columns = {}; /// WITH RECURSIVE name USING KEY (a, b) AS (...)
    };

    [[nodiscard]] QueryTreeNodePtr buildSelectOrUnionExpression(
        const ASTPtr & select_or_union_query,
        bool is_subquery,
        const CommonTableExpressionData & cte_data,
        const ASTPtr & aliases,
        const ContextPtr & context,
        BuildState state) const;

    [[nodiscard]] QueryTreeNodePtr buildSelectWithUnionExpression(
        const ASTPtr & select_with_union_query,
        bool is_subquery,
        const CommonTableExpressionData & cte_data,
        const ASTPtr & aliases,
        const ContextPtr & context,
        BuildState state) const;

    [[nodiscard]] QueryTreeNodePtr buildSelectIntersectExceptQuery(
        const ASTPtr & select_intersect_except_query,
        bool is_subquery,
        const CommonTableExpressionData & cte_data,
        const ASTPtr & aliases,
        const ContextPtr & context,
        BuildState state,
        const ASTPtr & query_level_settings = nullptr) const;

    [[nodiscard]] QueryTreeNodePtr buildSelectExpression(
        const ASTPtr & select_query,
        bool is_subquery,
        const CommonTableExpressionData & cte_data,
        const ASTPtr & aliases,
        const ContextPtr & context,
        BuildState state) const;

    [[nodiscard]] QueryTreeNodePtr buildSortList(const ASTPtr & order_by_expression_list, const ContextPtr & context, BuildState state) const;

    [[nodiscard]] QueryTreeNodePtr buildInterpolateList(const ASTPtr & interpolate_expression_list, const ContextPtr & context, BuildState state) const;

    [[nodiscard]] QueryTreeNodePtr buildWindowList(const ASTPtr & window_definition_list, const ContextPtr & context, BuildState state) const;

    /// `is_recursive_with` is for the list of `WITH RECURSIVE`: its common table expressions can be recursive.
    [[nodiscard]] QueryTreeNodePtr buildExpressionList(const ASTPtr & expression_list, const ContextPtr & context, BuildState state, bool is_recursive_with = false) const;

    [[nodiscard]] QueryTreeNodePtr buildWithElement(const ASTWithElement & with_element, const ContextPtr & context, BuildState state, bool is_recursive) const;

    [[nodiscard]] QueryTreeNodePtr buildExpression(const ASTPtr & expression, const ContextPtr & context, BuildState state) const;

    [[nodiscard]] QueryTreeNodePtr buildWindow(const ASTPtr & window_definition, const ContextPtr & context, BuildState state) const;

    [[nodiscard]] QueryTreeNodePtr buildJoinTree(bool is_subquery, const ASTSelectQuery & select_query, const ContextPtr & context, BuildState state) const;

    [[nodiscard]] ColumnTransformersNodes buildColumnTransformers(const ASTPtr & matcher_expression, const ContextPtr & context, BuildState state) const;

    /// Column names from the alias list `name (col1, col2, ...)` of a CTE or table expression; duplicates are rejected.
    [[nodiscard]] static Names getColumnAliasNames(const ASTPtr & column_aliases, BuildState state);

    /// The state for the (sub)query of `context`: lower-casing was asked for and the setting is active there.
    [[nodiscard]] BuildState getQueryBuildState(const ContextPtr & context) const;

    [[nodiscard]] static Identifier lowerIdentifier(Identifier identifier, BuildState state);

    /// For an alias, a CTE, a window or a column name.
    [[nodiscard]] static String lowerName(const String & name, BuildState state);
};

QueryTreeBuilder::BuildState QueryTreeBuilder::getQueryBuildState(const ContextPtr & context) const
{
    return {.lower_case_identifiers = context->getSettingsRef()[Setting::enable_case_insensitive_syntax]};
}

Identifier QueryTreeBuilder::lowerIdentifier(Identifier identifier, BuildState state)
{
    if (state.lower_case_identifiers)
        identifier.toLowerASCII();
    return identifier;
}

String QueryTreeBuilder::lowerName(const String & name, BuildState state)
{
    if (name.empty() || !state.lower_case_identifiers)
        return name;
    return toLowerCopyASCII(name);
}

Names QueryTreeBuilder::getColumnAliasNames(const ASTPtr & column_aliases, BuildState state)
{
    const auto & column_aliases_list = column_aliases->as<const ASTExpressionList &>();

    Names result;
    result.reserve(column_aliases_list.children.size());

    NameSet unique_aliases;
    for (const auto & column_alias : column_aliases_list.children)
    {
        auto alias_name = lowerName(column_alias->as<const ASTIdentifier &>().name(), state);
        if (!unique_aliases.insert(alias_name).second)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Duplicate column alias '{}' in column alias list", alias_name);
        result.push_back(std::move(alias_name));
    }

    return result;
}

QueryTreeNodePtr QueryTreeBuilder::buildQueryTreeNode(ASTPtr query_, ContextPtr context_)
{
    auto query = query_->clone();
    QueryTreeNodePtr query_tree_node;
    auto state = getQueryBuildState(context_);

    if (query->as<ASTSelectWithUnionQuery>() ||
        query->as<ASTSelectIntersectExceptQuery>() ||
        query->as<ASTSelectQuery>())
        query_tree_node = buildSelectOrUnionExpression(query, false /*is_subquery*/, {} /*cte_name*/, nullptr /*aliases*/, context_, state);
    else if (query->as<ASTExpressionList>())
        query_tree_node = buildExpressionList(query, context_, state);
    else
        query_tree_node = buildExpression(query, context_, state);

    finishUnionsOfConstants();
    return query_tree_node;
}

/// The limits that are checked for every stream of data on its own: the limits on sorting, on the number of keys of
/// `GROUP BY` (every stream is aggregated in a hash table of its own) and on the size of the set of `DISTINCT`.
bool hasLimitsPerStream(const ContextPtr & context)
{
    const auto & settings = context->getSettingsRef();
    return settings[Setting::max_rows_to_sort] || settings[Setting::max_bytes_to_sort] || settings[Setting::max_rows_to_group_by]
        || settings[Setting::max_rows_in_distinct] || settings[Setting::max_bytes_in_distinct];
}

void QueryTreeBuilder::noteLimitsPerStream(const ContextPtr & context) const
{
    /// The query of a view is built by a builder of its own, when the view is read (see `StorageView::read`), in the
    /// context that reads it. The queries around the one that reads the view are not seen from there, and any of them
    /// can have such a limit that the context does not (it can be reset by the `SETTINGS` of a query between them).
    /// So the chains in the query of a view are read as if a limit was there.
    any_query_has_limits_per_stream = any_query_has_limits_per_stream || hasLimitsPerStream(context) || context->isViewInnerQuery();
}

void QueryTreeBuilder::finishUnionsOfConstants() const
{
    /// A limit of a query that is checked for every stream applies to the rows of a chain if the query reads them,
    /// directly or through other queries, and the chain may be read far from where it is written: a common table
    /// expression is built where it is defined, and every query that refers to it reads a copy of it. A limit anywhere
    /// in the query is enough for every chain of it to be read as its queries were.
    if (any_query_has_limits_per_stream)
        for (const auto & node : union_of_constants_nodes)
            node->setUnionOfConstantsReadRowPerStream();
    union_of_constants_nodes.clear();
}

QueryTreeNodePtr QueryTreeBuilder::buildSelectOrUnionExpression(
    const ASTPtr & select_or_union_query,
    bool is_subquery,
    const CommonTableExpressionData & cte_data,
    const ASTPtr & aliases,
    const ContextPtr & context,
    BuildState state) const
{
    QueryTreeNodePtr query_node;

    if (select_or_union_query->as<ASTSelectWithUnionQuery>())
        query_node = buildSelectWithUnionExpression(select_or_union_query, is_subquery, cte_data, aliases, context, state);
    else if (select_or_union_query->as<ASTSelectIntersectExceptQuery>())
        query_node = buildSelectIntersectExceptQuery(select_or_union_query, is_subquery, cte_data, aliases, context, state);
    else if (select_or_union_query->as<ASTSelectQuery>())
        query_node = buildSelectExpression(select_or_union_query, is_subquery, cte_data, aliases, context, state);
    else
        throw Exception(ErrorCodes::UNSUPPORTED_METHOD, "SELECT or UNION query {} is not supported",
                        select_or_union_query->formatForErrorMessage());

    return query_node;
}

bool settingValuesDiffer(const Settings & before, const Settings & after)
{
    for (const auto * settings : {&before, &after})
        for (const auto & change : settings->changes())
        {
            /// This setting decides whether a filter is pushed, not what a pushed filter computes.
            if (change.name == "allow_push_predicate_ast_for_distributed_subqueries")
                continue;
            Field before_value;
            Field after_value;
            if (!before.tryGet(change.name, before_value) || !after.tryGet(change.name, after_value) || before_value != after_value)
                return true;
        }
    return false;
}

/// Apply a (sub)query's own query-level `SETTINGS` clause to `updated_context` and append what was
/// applied to `settings_changes` / `default_settings` / `query_parameters`, so that it can be
/// persisted on the query tree node it belongs to (and therefore survive cloning and the conversion
/// back to AST for distributed execution). Applying and recording are kept together here because
/// both a `SELECT`'s clause and a `UNION`'s query-level clause must be handled identically.
void applyQueryLevelSettings(
    ASTSetQuery & set_query,
    ContextMutablePtr & updated_context,
    SettingsChanges & settings_changes,
    std::vector<String> & default_settings,
    NameToNameVector & query_parameters)
{
    const Settings settings_before = updated_context->getSettingsCopy();

    /// The parser accepts `SETTINGS name` without a value for any setting - it does not know the
    /// settings schema - so the shorthand has to be rejected here, against the schema, before
    /// `limit` and `offset` are dropped below. For a nested subquery this is the first place the
    /// inner `SETTINGS` clause is seen with the schema at hand, and the two are dropped without
    /// being read, so without this a valueless `SETTINGS limit` would be silently accepted.
    updated_context->getSettingsRef().checkShorthandChanges(set_query.changes);

    /// `limit` / `offset` settings are materialized earlier by wrapping the query - including
    /// subqueries that carry the setting in their own `SETTINGS` clause - as a derived table with an
    /// outer `LIMIT` / `OFFSET` (`applyQueryConstructionSettings` / `wrapNestedConstructionSettings`
    /// in `executeQuery` for directly executed queries; `wrapNestedConstructionSettings` again in
    /// `TableFunctionEval` for a generated query that bypasses `executeQuery`). By the time the query
    /// tree is built the settings are therefore already consumed; drop any that remain so they are not
    /// re-applied to this (sub)query's context - the query tree's `LIMIT` / `OFFSET` come from the SQL
    /// clauses.
    set_query.changes.removeSetting("limit");
    set_query.changes.removeSetting("offset");

    /// A nested `SETTINGS` clause (a subquery, a CTE, a view's inner query) is clamped to the session's
    /// settings constraints, as done for other settings crossing execution contexts
    /// (`getSQLSecurityOverriddenContext`, secondary queries, DDL replay): violating changes are dropped,
    /// out-of-bounds values are clamped, so a view whose inner clause violates the reader's constraints
    /// keeps working. A top-level clause still throws (`applySettingsFromQuery`). An unknown name or an
    /// uncastable value throws as for a top-level clause, on every server that executes the query. The
    /// node records the effective `changes`: the ones that survive, with their clamped values and the
    /// literals as written, so `toAST`, the tree hash, the `Planner` and the shards receiving the
    /// subquery see what was applied. The changes are clamped one at a time, so that each is clamped
    /// against the context as the preceding changes left it - the last-wins reading the clause has
    /// everywhere else.
    ///
    /// `SETTINGS x = DEFAULT` is parsed into `default_settings`, not `changes`. Those settings are reset
    /// in the subquery scope as well, so that the reset actually takes effect for the subquery (e.g. a
    /// table function such as `obfuscate` reading the effective setting). A reset is an assignment of
    /// the declared default, so it can violate the reader's constraints exactly like an explicit
    /// assignment - without clamping, an inner `SETTINGS max_threads = DEFAULT` would escape a
    /// `readonly`, `CONST` or `MIN` / `MAX` constraint that the same clause could not escape by writing
    /// the value out. The top-level path throws (`checkSettingsConstraintsForSettingsReset` in
    /// `InterpreterSetQuery`); here a forbidden reset is dropped, and a reset past a bound becomes an
    /// assignment of the clamped value. The node records the resets that are not refused, and a clamped one as the
    /// assignment it became.
    ///
    /// The sequence is shared with `ApplyWithSubqueryVisitor` and the query result cache check
    /// (`Context::applyNestedQuerySettingsClamped`).
    auto effective = updated_context->applyNestedQuerySettingsClamped(set_query.changes, set_query.default_settings);
    settings_changes.insert(settings_changes.end(), effective.changes.begin(), effective.changes.end());
    default_settings.insert(default_settings.end(), effective.default_settings.begin(), effective.default_settings.end());

    if (settingValuesDiffer(settings_before, updated_context->getSettingsRef()))
        updated_context->setSettingsDifferFromEnclosingScope(true);

    if (!set_query.query_parameters.empty())
    {
        query_parameters.insert(query_parameters.end(), set_query.query_parameters.begin(), set_query.query_parameters.end());
        updated_context->addQueryParameters(set_query.getQueryParametersMap());
    }

    /// The clause of a query inside the body of a `SQL SECURITY DEFINER` / `NONE` view must not turn parallel replicas back on.
    if (updated_context->isSQLSecurityOverriddenBody())
        updated_context->restrictParallelReplicasInSQLSecurityOverriddenBody();
}

QueryTreeNodePtr QueryTreeBuilder::buildSelectWithUnionExpression(
    const ASTPtr & select_with_union_query,
    bool is_subquery,
    const CommonTableExpressionData & cte_data,
    const ASTPtr & aliases,
    const ContextPtr & context,
    BuildState state) const
{
    auto & select_with_union_query_typed = select_with_union_query->as<ASTSelectWithUnionQuery &>();
    auto & select_lists = select_with_union_query_typed.list_of_selects->as<ASTExpressionList &>();

    noteLimitsPerStream(context);

    if (select_lists.children.size() == 1)
    {
        /// `SelectIntersectExceptQueryVisitor` leaves an `INTERSECT` / `EXCEPT` as the only child. The `SETTINGS` clause
        /// of the whole query (see below) then belongs to that set operation, e.g. for the query in the `body` argument
        /// of the `url` table function: `body(SELECT 1 EXCEPT (SELECT 2 UNION ALL SELECT 3) FORMAT CSV SETTINGS ...)`.
        if (select_with_union_query_typed.settings_ast && select_lists.children[0]->as<ASTSelectIntersectExceptQuery>())
            return buildSelectIntersectExceptQuery(
                select_lists.children[0], is_subquery, cte_data, aliases, context, state, select_with_union_query_typed.settings_ast);

        return buildSelectOrUnionExpression(select_lists.children[0], is_subquery, cte_data, aliases, context, state);
    }

    /// A `SETTINGS` clause of a UNION is query-level: it applies to the whole union, not to a single
    /// arm. The grammar gives it two shapes - `ASTQueryWithOutput::settings_ast` for the top-level
    /// query, and, for every other position (a subquery, a table function argument, a CTE), the last
    /// arm's own `SETTINGS` clause, which is where `ParserSelectQuery` leaves a trailing clause (possibly
    /// nested into `INTERSECT` / `EXCEPT`, see `ASTSelectIntersectExceptQuery::getTrailingSettings`). Both
    /// are applied to the union's context, and that context is the one every arm is built from, so a
    /// nested `(SELECT ... UNION ALL SELECT ... SETTINGS x = ...)` shapes ALL of its arms - the same
    /// contract `InterpreterSetQuery::applySettingsFromQuery` implements for a directly executed
    /// query. They are also persisted on the `UnionNode` so that the union keeps its settings through
    /// cloning and query-tree comparison (see `UnionNode::toASTImpl` for the AST direction).
    auto updated_context = Context::createCopy(context);
    SettingsChanges settings_changes;
    std::vector<String> default_settings;
    NameToNameVector query_parameters;

    auto apply_settings = [&](const ASTPtr & settings_ast)
    {
        if (auto * set_query = settings_ast ? settings_ast->as<ASTSetQuery>() : nullptr)
            applyQueryLevelSettings(*set_query, updated_context, settings_changes, default_settings, query_parameters);
    };

    apply_settings(select_with_union_query_typed.settings_ast);
    apply_settings(ASTSelectIntersectExceptQuery::getTrailingSettings(select_lists.children.back()));

    /// A long chain of queries that select only constants is replaced by one query from the `values` table function
    /// (see `tryBuildValuesFromUnionOfConstants`). It stays a `UNION` in the query tree, now of that one query,
    /// so everything that is done for a `UNION` and not for a query is done as before. A `UNION` in the list of
    /// `WITH RECURSIVE` is marked as a recursive common table expression by the caller, whether it refers to itself
    /// or not, and such a `UNION` is of the non-recursive query and the recursive ones: it is left as it is.
    /// So is a `UNION` of a common table expression with `USING KEY`. The names of the columns of the table function
    /// are the aliases of the literals as they are written, so the chain is left as it is if identifiers are lower-cased.
    const auto union_mode = select_with_union_query_typed.union_mode;
    std::optional<ValuesFromUnionOfConstants> values;
    if (!cte_data.is_recursive && cte_data.key_columns.empty() && !state.lower_case_identifiers
        && !getQueryBuildState(updated_context).lower_case_identifiers
        && (union_mode == SelectUnionMode::UNION_ALL || union_mode == SelectUnionMode::UNION_DISTINCT))
        values = tryBuildValuesFromUnionOfConstants(select_with_union_query_typed.list_of_selects, updated_context);

    /// A limit of any query that reads the rows of the chain applies to them, and some limits are checked for every stream
    /// on its own: whether to read a row per stream is decided once the whole query is built, see `finishUnionsOfConstants`.
    noteLimitsPerStream(updated_context);
    if (values)
        union_of_constants_nodes.push_back(std::static_pointer_cast<TableFunctionNode>(values->table_function));

    /// `UNION DISTINCT` has no place in the text of a query if there is only one query,
    /// so the one query is `SELECT DISTINCT`, and the mode is `UNION ALL`.
    auto union_node = std::make_shared<UnionNode>(
        std::move(updated_context),
        values ? SelectUnionMode::UNION_ALL : union_mode,
        std::move(settings_changes),
        std::move(default_settings),
        std::move(query_parameters));
    union_node->setIsSubquery(is_subquery);
    union_node->setIsCTE(!cte_data.cte_name.empty());
    union_node->setCTEName(lowerName(std::string(cte_data.cte_name), state));
    union_node->setIsMaterialized(cte_data.is_materialized);
    union_node->setIsRecursiveCTE(cte_data.is_recursive);
    union_node->setRecursiveCTEKeyColumns(cte_data.key_columns);
    union_node->setOriginalAST(select_with_union_query);

    auto union_context = union_node->getContext();

    if (values)
    {
        /// The trailing `SETTINGS` clause of the chain is the clause of its last query, and the one query
        /// carries it as the last query does: it is where `UnionNode::toASTImpl` writes it from.
        auto query_context = Context::createCopy(union_context);
        SettingsChanges query_settings_changes;
        std::vector<String> query_default_settings;
        NameToNameVector query_parameters_of_query;

        auto trailing_settings = ASTSelectIntersectExceptQuery::getTrailingSettings(select_lists.children.back());
        if (auto * set_query = trailing_settings ? trailing_settings->as<ASTSetQuery>() : nullptr)
            applyQueryLevelSettings(*set_query, query_context, query_settings_changes, query_default_settings, query_parameters_of_query);

        auto query_node = std::make_shared<QueryNode>(
            std::move(query_context), std::move(query_settings_changes), std::move(query_default_settings), std::move(query_parameters_of_query));

        query_node->setIsDistinct(union_mode == SelectUnionMode::UNION_DISTINCT);
        query_node->setOriginalAST(select_with_union_query);

        query_node->getJoinTreeNode() = std::move(values->table_function);
        query_node->getProjectionNode() = std::move(values->projection);

        if (aliases)
            query_node->setProjectionAliasesToOverride(getColumnAliasNames(aliases, state));

        union_node->getQueries().getNodes().push_back(std::move(query_node));
        return union_node;
    }

    size_t select_lists_children_size = select_lists.children.size();

    for (size_t i = 0; i < select_lists_children_size; ++i)
    {
        auto & select_list_node = select_lists.children[i];
        QueryTreeNodePtr query_node = buildSelectOrUnionExpression(select_list_node, false /*is_subquery*/, {} /*cte_name*/, aliases, union_context, state);
        union_node->getQueries().getNodes().push_back(std::move(query_node));
    }

    return union_node;
}

QueryTreeNodePtr QueryTreeBuilder::buildSelectIntersectExceptQuery(
    const ASTPtr & select_intersect_except_query,
    bool is_subquery,
    const CommonTableExpressionData & cte_data,
    const ASTPtr & aliases,
    const ContextPtr & context,
    BuildState state,
    const ASTPtr & query_level_settings) const
{
    auto & select_intersect_except_query_typed = select_intersect_except_query->as<ASTSelectIntersectExceptQuery &>();
    auto select_lists = select_intersect_except_query_typed.getListOfSelects();

    if (select_lists.size() == 1)
        return buildSelectExpression(select_lists[0], is_subquery, cte_data, aliases, context, state);

    SelectUnionMode union_mode = {};
    if (select_intersect_except_query_typed.final_operator == ASTSelectIntersectExceptQuery::Operator::INTERSECT_ALL)
        union_mode = SelectUnionMode::INTERSECT_ALL;
    else if (select_intersect_except_query_typed.final_operator == ASTSelectIntersectExceptQuery::Operator::INTERSECT_DISTINCT)
        union_mode = SelectUnionMode::INTERSECT_DISTINCT;
    else if (select_intersect_except_query_typed.final_operator == ASTSelectIntersectExceptQuery::Operator::EXCEPT_ALL)
        union_mode = SelectUnionMode::EXCEPT_ALL;
    else if (select_intersect_except_query_typed.final_operator == ASTSelectIntersectExceptQuery::Operator::EXCEPT_DISTINCT)
        union_mode = SelectUnionMode::EXCEPT_DISTINCT;
    else
        throw Exception(ErrorCodes::LOGICAL_ERROR, "UNION type is not initialized");

    /// Exactly as for a `UNION` (see `buildSelectWithUnionExpression`), a trailing `SETTINGS` clause
    /// of a nested `INTERSECT` / `EXCEPT` is query-level: `ParserSelectQuery` leaves it on the last
    /// operand's `ASTSelectQuery`, and it must shape the whole set operation. Apply it to the
    /// context every operand is built from and persist it on the `UnionNode` so that it survives
    /// cloning and query-tree comparison (the last operand's `QueryNode` keeps the clause for the
    /// AST round-trip, so `UnionNode::toASTImpl` must not write it back).
    noteLimitsPerStream(context);

    auto updated_context = Context::createCopy(context);
    SettingsChanges settings_changes;
    std::vector<String> default_settings;
    NameToNameVector query_parameters;

    if (auto * set_query = query_level_settings ? query_level_settings->as<ASTSetQuery>() : nullptr)
        applyQueryLevelSettings(*set_query, updated_context, settings_changes, default_settings, query_parameters);

    if (auto trailing_settings = ASTSelectIntersectExceptQuery::getTrailingSettings(select_lists.back()))
    {
        if (auto * set_query = trailing_settings->as<ASTSetQuery>())
            applyQueryLevelSettings(*set_query, updated_context, settings_changes, default_settings, query_parameters);
    }
    noteLimitsPerStream(updated_context);

    auto union_node = std::make_shared<UnionNode>(
        std::move(updated_context),
        union_mode,
        std::move(settings_changes),
        std::move(default_settings),
        std::move(query_parameters));
    union_node->setIsSubquery(is_subquery);
    union_node->setIsCTE(!cte_data.cte_name.empty());
    union_node->setCTEName(lowerName(std::string(cte_data.cte_name), state));
    union_node->setIsMaterialized(cte_data.is_materialized);
    union_node->setIsRecursiveCTE(cte_data.is_recursive);
    union_node->setRecursiveCTEKeyColumns(cte_data.key_columns);
    union_node->setOriginalAST(select_intersect_except_query);

    auto union_context = union_node->getContext();
    size_t select_lists_size = select_lists.size();

    for (size_t i = 0; i < select_lists_size; ++i)
    {
        auto & select_list_node = select_lists[i];
        QueryTreeNodePtr query_node = buildSelectOrUnionExpression(select_list_node, false /*is_subquery*/, {} /*cte_name*/, aliases, union_context, state);
        union_node->getQueries().getNodes().push_back(std::move(query_node));
    }

    return union_node;
}

QueryTreeNodePtr QueryTreeBuilder::buildSelectExpression(
    const ASTPtr & select_query,
    bool is_subquery,
    const CommonTableExpressionData & cte_data,
    const ASTPtr & aliases,
    const ContextPtr & context,
    BuildState outer_state) const
{
    const auto & select_query_typed = select_query->as<ASTSelectQuery &>();
    noteLimitsPerStream(context);

    auto updated_context = Context::createCopy(context);
    if (select_query_typed.is_view_inner_query)
        updated_context->setIsViewInnerQuery(true);
    auto select_settings = select_query_typed.settings();
    SettingsChanges settings_changes;
    std::vector<String> default_settings;
    NameToNameVector query_parameters;

    if (select_settings)
        applyQueryLevelSettings(
            select_settings->as<ASTSetQuery &>(), updated_context, settings_changes, default_settings, query_parameters);
    noteLimitsPerStream(updated_context);

    const auto enable_order_by_all = updated_context->getSettingsRef()[Setting::enable_order_by_all];

    auto current_query_tree = std::make_shared<QueryNode>(
        std::move(updated_context), std::move(settings_changes), std::move(default_settings), std::move(query_parameters));

    current_query_tree->setIsSubquery(is_subquery);
    current_query_tree->setIsCTE(!cte_data.cte_name.empty());
    current_query_tree->setCTEName(lowerName(std::string(cte_data.cte_name), outer_state));
    current_query_tree->setIsMaterialized(cte_data.is_materialized);
    current_query_tree->setIsRecursiveWith(select_query_typed.recursive_with);
    current_query_tree->setIsDistinct(select_query_typed.distinct);
    current_query_tree->setIsLimitWithTies(select_query_typed.limit_with_ties);
    current_query_tree->setIsGroupByWithTotals(select_query_typed.group_by_with_totals);
    current_query_tree->setIsGroupByWithCube(select_query_typed.group_by_with_cube);
    current_query_tree->setIsGroupByWithRollup(select_query_typed.group_by_with_rollup);
    current_query_tree->setIsGroupByWithGroupingSets(select_query_typed.group_by_with_grouping_sets);
    current_query_tree->setIsGroupByAll(select_query_typed.group_by_all);
    current_query_tree->setIsLimitByAll(select_query_typed.limit_by_all);
    current_query_tree->setIsShuffle(select_query_typed.shuffle);
    current_query_tree->setIsLimitAfterAll(select_query_typed.limit_after_all);
    /// order_by_all flag in AST is set w/o consideration of `enable_order_by_all` setting
    /// since SETTINGS section has not been parsed yet, - so, check the setting here
    bool order_by_all_enabled = select_query_typed.order_by_all && enable_order_by_all;
    if (order_by_all_enabled)
        current_query_tree->setIsOrderByAll(true);
    current_query_tree->setOriginalAST(select_query);

    auto current_context = current_query_tree->getContext();
    /// A `SETTINGS` clause of this (sub)query can change the setting.
    const auto state = getQueryBuildState(current_context);

    current_query_tree->getJoinTreeNode() = buildJoinTree(is_subquery, select_query_typed, current_context, state);

    auto select_with_list = select_query_typed.with();
    if (select_with_list)
    {
        current_query_tree->getWithNode() = buildExpressionList(select_with_list, current_context, state, select_query_typed.recursive_with);

        if (select_query_typed.recursive_with)
        {
            for (auto & with_node : current_query_tree->getWith().getNodes())
            {
                auto * with_union_node = with_node->as<UnionNode>();
                if (!with_union_node)
                    continue;

                with_union_node->setIsRecursiveCTE(true);
            }
        }
    }

    auto select_expression_list = select_query_typed.select();
    if (select_expression_list)
        current_query_tree->getProjectionNode() = buildExpressionList(select_expression_list, current_context, state);

    // Apply the override aliases to the projection nodes
    if (aliases)
        current_query_tree->setProjectionAliasesToOverride(getColumnAliasNames(aliases, outer_state));

    auto prewhere_expression = select_query_typed.prewhere();
    if (prewhere_expression)
        current_query_tree->getPrewhere() = buildExpression(prewhere_expression, current_context, state);

    auto where_expression = select_query_typed.where();
    if (where_expression)
        current_query_tree->getWhere() = buildExpression(where_expression, current_context, state);

    auto group_by_list = select_query_typed.groupBy();
    if (group_by_list)
    {
        auto & group_by_children = group_by_list->children;

        if (current_query_tree->isGroupByWithGroupingSets())
        {
            auto grouping_sets_list_node = std::make_shared<ListNode>();

            for (auto & grouping_sets_keys : group_by_children)
            {
                auto grouping_sets_keys_list_node = buildExpressionList(grouping_sets_keys, current_context, state);
                current_query_tree->getGroupBy().getNodes().emplace_back(std::move(grouping_sets_keys_list_node));
            }
        }
        else
        {
            current_query_tree->getGroupByNode() = buildExpressionList(group_by_list, current_context, state);
        }
    }

    auto having_expression = select_query_typed.having();
    if (having_expression)
        current_query_tree->getHaving() = buildExpression(having_expression, current_context, state);

    auto window_list = select_query_typed.window();
    if (window_list)
        current_query_tree->getWindowNode() = buildWindowList(window_list, current_context, state);

    auto qualify_expression = select_query_typed.qualify();
    if (qualify_expression)
        current_query_tree->getQualify() = buildExpression(qualify_expression, current_context, state);

    auto select_order_by_list = select_query_typed.orderBy();
    if (select_order_by_list)
    {
        if (order_by_all_enabled)
        {
            /// ORDER BY ALL is enabled. Create a placeholder SortNode with the correct direction.
            /// The actual expansion to all SELECT columns will happen in QueryAnalyzer::expandOrderByAll.
            auto * all_elem = select_order_by_list->children[0]->as<ASTOrderByElement>();

            auto sort_direction = all_elem->direction == 1 ? SortDirection::ASCENDING : SortDirection::DESCENDING;
            std::optional<SortDirection> nulls_sort_direction;
            if (all_elem->nulls_direction_was_explicitly_specified)
                nulls_sort_direction = all_elem->nulls_direction == 1 ? SortDirection::ASCENDING : SortDirection::DESCENDING;

            auto placeholder_expr = std::make_shared<ConstantNode>(Field{"__order_by_all_placeholder__"});
            auto sort_node = std::make_shared<SortNode>(std::move(placeholder_expr), sort_direction, nulls_sort_direction);

            auto list_node = std::make_shared<ListNode>();
            list_node->getNodes().push_back(std::move(sort_node));
            current_query_tree->getOrderByNode() = std::move(list_node);
        }
        else if (select_query_typed.order_by_all)
        {
            /// ORDER BY ALL was parsed but `enable_order_by_all` is disabled.
            /// Build an ORDER BY list with `all` as a column reference.
            auto * all_elem = select_order_by_list->children[0]->as<ASTOrderByElement>();

            auto order_by_list = make_intrusive<ASTExpressionList>();
            auto elem = make_intrusive<ASTOrderByElement>();
            elem->direction = all_elem->direction;
            elem->nulls_direction = all_elem->nulls_direction;
            elem->nulls_direction_was_explicitly_specified = all_elem->nulls_direction_was_explicitly_specified;
            elem->children.push_back(make_intrusive<ASTIdentifier>("all"));
            order_by_list->children.push_back(std::move(elem));

            current_query_tree->getOrderByNode() = buildSortList(order_by_list, current_context, state);
        }
        else
        {
            current_query_tree->getOrderByNode() = buildSortList(select_order_by_list, current_context, state);
        }
    }

    auto interpolate_list = select_query_typed.interpolate();
    if (interpolate_list)
        current_query_tree->getInterpolate() = buildInterpolateList(interpolate_list, current_context, state);

    auto select_limit_by_limit = select_query_typed.limitByLength();
    if (select_limit_by_limit)
        current_query_tree->getLimitByLimit() = buildExpression(select_limit_by_limit, current_context, state);

    auto select_limit_by_offset = select_query_typed.limitByOffset();
    if (select_limit_by_offset)
        current_query_tree->getLimitByOffset() = buildExpression(select_limit_by_offset, current_context, state);

    auto select_limit_by = select_query_typed.limitBy();
    if (select_limit_by)
        current_query_tree->getLimitByNode() = buildExpressionList(select_limit_by, current_context, state);

    auto select_limit_after = select_query_typed.limitAfter();
    if (select_limit_after)
        current_query_tree->getLimitAfter() = buildExpression(select_limit_after, current_context, state);

    auto select_limit_until = select_query_typed.limitUntil();
    if (select_limit_until)
        current_query_tree->getLimitUntil() = buildExpression(select_limit_until, current_context, state);

    /// Combine limit expression with limit and offset settings into final limit expression
    /// `LIMIT` / `OFFSET` come straight from the SQL clauses. The `limit` / `offset` settings are no
    /// longer folded in here — they are materialized as an outer query's `LIMIT` / `OFFSET` by the
    /// subquery-wrapping in `executeQuery` (`applyQueryConstructionSettings` for the top-level query,
    /// `wrapNestedConstructionSettings` for subqueries that carry the setting in their `SETTINGS`
    /// clause), so combining with the setting is left to the optimizer's limit push-down.
    if (auto select_limit = select_query_typed.limitLength())
        current_query_tree->getLimit() = buildExpression(select_limit, current_context, state);

    if (auto select_offset = select_query_typed.limitOffset())
        current_query_tree->getOffset() = buildExpression(select_offset, current_context, state);

    return current_query_tree;
}

QueryTreeNodePtr QueryTreeBuilder::buildSortList(const ASTPtr & order_by_expression_list, const ContextPtr & context, BuildState state) const
{
    auto list_node = std::make_shared<ListNode>();

    auto & expression_list_typed = order_by_expression_list->as<ASTExpressionList &>();
    list_node->getNodes().reserve(expression_list_typed.children.size());

    for (auto & expression : expression_list_typed.children)
    {
        const auto & order_by_element = expression->as<const ASTOrderByElement &>();

        auto sort_direction = order_by_element.direction == 1 ? SortDirection::ASCENDING : SortDirection::DESCENDING;
        std::optional<SortDirection> nulls_sort_direction;
        if (order_by_element.nulls_direction_was_explicitly_specified)
            nulls_sort_direction = order_by_element.nulls_direction == 1 ? SortDirection::ASCENDING : SortDirection::DESCENDING;

        std::shared_ptr<Collator> collator;
        if (order_by_element.getCollation())
            collator = std::make_shared<Collator>(order_by_element.getCollation()->as<ASTLiteral &>().value.safeGet<String>());

        const auto & sort_expression_ast = order_by_element.children.at(0);
        auto sort_expression = buildExpression(sort_expression_ast, context, state);
        auto sort_node = std::make_shared<SortNode>(std::move(sort_expression),
            sort_direction,
            nulls_sort_direction,
            std::move(collator),
            order_by_element.with_fill);

        if (order_by_element.getFillFrom())
            sort_node->getFillFrom() = buildExpression(order_by_element.getFillFrom(), context, state);
        if (order_by_element.getFillTo())
            sort_node->getFillTo() = buildExpression(order_by_element.getFillTo(), context, state);
        if (order_by_element.getFillStep())
            sort_node->getFillStep() = buildExpression(order_by_element.getFillStep(), context, state);
        if (order_by_element.getFillStaleness())
            sort_node->getFillStaleness() = buildExpression(order_by_element.getFillStaleness(), context, state);

        list_node->getNodes().push_back(std::move(sort_node));
    }

    return list_node;
}

QueryTreeNodePtr QueryTreeBuilder::buildInterpolateList(const ASTPtr & interpolate_expression_list, const ContextPtr & context, BuildState state) const
{
    auto list_node = std::make_shared<ListNode>();

    auto & expression_list_typed = interpolate_expression_list->as<ASTExpressionList &>();
    list_node->getNodes().reserve(expression_list_typed.children.size());

    for (auto & expression : expression_list_typed.children)
    {
        const auto & interpolate_element = expression->as<const ASTInterpolateElement &>();
        /// The target is a single identifier, which may contain dots when quoted (`a.b`), so it is not split into parts.
        auto expression_to_interpolate = std::make_shared<IdentifierNode>(lowerIdentifier(Identifier(std::vector<std::string>{interpolate_element.column}), state));
        auto interpolate_expression = buildExpression(interpolate_element.expr, context, state);
        auto interpolate_node = std::make_shared<InterpolateNode>(std::move(expression_to_interpolate), std::move(interpolate_expression));

        list_node->getNodes().push_back(std::move(interpolate_node));
    }

    return list_node;
}

QueryTreeNodePtr QueryTreeBuilder::buildWindowList(const ASTPtr & window_definition_list, const ContextPtr & context, BuildState state) const
{
    auto list_node = std::make_shared<ListNode>();

    auto & expression_list_typed = window_definition_list->as<ASTExpressionList &>();
    list_node->getNodes().reserve(expression_list_typed.children.size());

    for (auto & window_list_element : expression_list_typed.children)
    {
        const auto & window_list_element_typed = window_list_element->as<const ASTWindowListElement &>();

        auto window_node = buildWindow(window_list_element_typed.definition, context, state);
        window_node->setAlias(lowerName(window_list_element_typed.name, state));

        list_node->getNodes().push_back(std::move(window_node));
    }

    return list_node;
}

QueryTreeNodePtr QueryTreeBuilder::buildExpressionList(const ASTPtr & expression_list, const ContextPtr & context, BuildState state, bool is_recursive_with) const
{
    auto list_node = std::make_shared<ListNode>();

    auto & expression_list_typed = expression_list->as<ASTExpressionList &>();
    list_node->getNodes().reserve(expression_list_typed.children.size());

    for (auto & expression : expression_list_typed.children)
    {
        const auto * with_element = is_recursive_with ? expression->as<ASTWithElement>() : nullptr;
        auto expression_node = with_element ? buildWithElement(*with_element, context, state, /*is_recursive=*/ true) : buildExpression(expression, context, state);
        list_node->getNodes().push_back(std::move(expression_node));
    }

    return list_node;
}

QueryTreeNodePtr QueryTreeBuilder::buildWithElement(const ASTWithElement & with_element, const ContextPtr & context, BuildState state, bool is_recursive) const
{
    auto with_element_subquery = with_element.subquery->as<ASTSubquery &>().children.at(0);
    CommonTableExpressionData cte_data = {
        .cte_name = with_element.name,
        .is_materialized = with_element.is_materialized,
        .is_recursive = is_recursive,
        .key_columns = {},
    };

    if (with_element.key_columns)
    {
        if (!context->getSettingsRef()[Setting::enable_keyed_recursive_cte])
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                "Keyed recursive common table expressions (USING KEY) are experimental. "
                "Set enable_keyed_recursive_cte = 1 to enable them");

        for (const auto & key_column : with_element.key_columns->children)
            cte_data.key_columns.push_back(lowerName(key_column->as<ASTIdentifier &>().name(), state));
    }

    auto query_node = buildSelectWithUnionExpression(with_element_subquery, true /*is_subquery*/, cte_data /*cte_data*/, with_element.aliases /*aliases*/, context, state);

    if (!cte_data.key_columns.empty() && query_node->getNodeType() != QueryTreeNodeType::UNION)
        throw Exception(ErrorCodes::UNSUPPORTED_METHOD,
            "USING KEY is supported only for recursive UNION common table expressions");

    return query_node;
}

QueryTreeNodePtr QueryTreeBuilder::buildExpression(const ASTPtr & expression, const ContextPtr & context, BuildState state) const
{
    QueryTreeNodePtr result;

    if (const auto * ast_identifier = expression->as<ASTIdentifier>())
    {
        throwIfQueryParameter(*ast_identifier);
        auto identifier = lowerIdentifier(Identifier(ast_identifier->name_parts), state);
        result = std::make_shared<IdentifierNode>(std::move(identifier));
    }
    else if (const auto * table_identifier = expression->as<ASTTableIdentifier>())
    {
        throwIfQueryParameter(*table_identifier);
        auto identifier = lowerIdentifier(Identifier(table_identifier->name_parts), state);
        result = std::make_shared<IdentifierNode>(std::move(identifier));
    }
    else if (const auto * asterisk = expression->as<ASTAsterisk>())
    {
        auto column_transformers = buildColumnTransformers(asterisk->transformers, context, state);
        result = std::make_shared<MatcherNode>(std::move(column_transformers));
    }
    else if (const auto * qualified_asterisk = expression->as<ASTQualifiedAsterisk>())
    {
        auto & qualified_identifier = qualified_asterisk->qualifier->as<ASTIdentifier &>();
        throwIfQueryParameter(qualified_identifier);
        auto column_transformers = buildColumnTransformers(qualified_asterisk->transformers, context, state);
        result = std::make_shared<MatcherNode>(lowerIdentifier(Identifier(qualified_identifier.name_parts), state), std::move(column_transformers));
    }
    else if (const auto * ast_literal = expression->as<ASTLiteral>())
    {
        result = buildConstantNodeFromLiteral(ast_literal->value, context);
    }
    else if (const auto * function = expression->as<ASTFunction>())
    {
        if (function->isLambdaFunction() || isASTLambdaFunction(*function))
        {
            const auto & lambda_arguments_and_expression = function->arguments->as<ASTExpressionList &>().children;
            auto & lambda_arguments_tuple = lambda_arguments_and_expression.at(0)->as<ASTFunction &>();

            Names lambda_arguments;
            NameSet lambda_arguments_set;

            if (lambda_arguments_tuple.arguments)
            {
                const auto & lambda_arguments_list = lambda_arguments_tuple.arguments->as<ASTExpressionList &>().children;
                for (const auto & lambda_argument : lambda_arguments_list)
                {
                    const auto * lambda_argument_identifier = lambda_argument->as<ASTIdentifier>();

                    if (!lambda_argument_identifier)
                        throw Exception(ErrorCodes::BAD_ARGUMENTS,
                            "Lambda {} argument is not identifier",
                            function->formatForErrorMessage());

                    throwIfQueryParameter(*lambda_argument_identifier);

                    if (lambda_argument_identifier->name_parts.size() > 1)
                        throw Exception(ErrorCodes::BAD_ARGUMENTS,
                            "Lambda {} argument identifier must contain single part. Actual {}",
                            function->formatForErrorMessage(),
                            lambda_argument_identifier->full_name);

                    auto argument_name = lowerName(lambda_argument_identifier->name_parts[0], state);
                    auto [_, inserted] = lambda_arguments_set.insert(argument_name);
                    if (!inserted)
                        throw Exception(ErrorCodes::BAD_ARGUMENTS,
                            "Lambda {} multiple arguments with same name {}",
                            function->formatForErrorMessage(),
                            argument_name);

                    lambda_arguments.push_back(std::move(argument_name));
                }
            }

            auto lambda_arguments_node = std::make_shared<LambdaArgumentsNode>(std::move(lambda_arguments));

            const auto & lambda_expression = lambda_arguments_and_expression.at(1);
            auto lambda_expression_node = buildExpression(lambda_expression, context, state);

            result = std::make_shared<LambdaNode>(std::move(lambda_arguments_node), std::move(lambda_expression_node), function->isOperator());
        }
        else
        {
            auto function_node = std::make_shared<FunctionNode>(lowerName(function->name, state));
            function_node->setNullsAction(function->getNullsAction());
            function_node->markAsOperator(function->isOperator());

            if (function->parameters)
            {
                const auto & function_parameters_list = function->parameters->as<ASTExpressionList>()->children;
                for (const auto & argument : function_parameters_list)
                    function_node->getParameters().getNodes().push_back(buildExpression(argument, context, state));
            }

            if (function->arguments)
            {
                const auto & function_arguments_list = function->arguments->as<ASTExpressionList>()->children;
                for (const auto & argument : function_arguments_list)
                    function_node->getArguments().getNodes().push_back(buildExpression(argument, context, state));
            }

            if (function->isWindowFunction())
            {
                if (function->window_definition)
                    function_node->getWindowNode() = buildWindow(function->window_definition, context, state);
                else
                    function_node->getWindowNode() = std::make_shared<IdentifierNode>(lowerIdentifier(Identifier(function->window_name), state));
            }

            result = std::move(function_node);
        }
    }
    else if (const auto * subquery = expression->as<ASTSubquery>())
    {
        auto subquery_query = subquery->children[0];
        auto query_node = buildSelectWithUnionExpression(subquery_query, true /*is_subquery*/, {} /*cte_name*/, nullptr /*aliases*/, context, state);

        result = std::move(query_node);
    }
    else if (const auto * /*select_with_union_query*/ _ = expression->as<ASTSelectWithUnionQuery>())
    {
        auto query_node = buildSelectWithUnionExpression(expression, false /*is_subquery*/, {} /*cte_name*/, nullptr /*aliases*/, context, state);
        result = std::move(query_node);
    }
    else if (const auto * with_element = expression->as<ASTWithElement>())
    {
        result = buildWithElement(*with_element, context, state, /*is_recursive=*/ false);
    }
    else if (const auto * columns_regexp_matcher = expression->as<ASTColumnsRegexpMatcher>())
    {
        auto column_transformers = buildColumnTransformers(columns_regexp_matcher->transformers, context, state);
        result = std::make_shared<MatcherNode>(columns_regexp_matcher->getPattern(), std::move(column_transformers));
    }
    else if (const auto * columns_list_matcher = expression->as<ASTColumnsListMatcher>())
    {
        Identifiers column_list_identifiers;
        column_list_identifiers.reserve(columns_list_matcher->column_list->children.size());

        for (auto & column_list_child : columns_list_matcher->column_list->children)
        {
            auto & column_list_identifier = column_list_child->as<ASTIdentifier &>();
            throwIfQueryParameter(column_list_identifier);
            column_list_identifiers.emplace_back(lowerIdentifier(Identifier{column_list_identifier.name_parts}, state));
        }

        auto column_transformers = buildColumnTransformers(columns_list_matcher->transformers, context, state);
        result = std::make_shared<MatcherNode>(std::move(column_list_identifiers), std::move(column_transformers));
    }
    else if (const auto * qualified_columns_regexp_matcher = expression->as<ASTQualifiedColumnsRegexpMatcher>())
    {
        auto & qualified_identifier = qualified_columns_regexp_matcher->qualifier->as<ASTIdentifier &>();
        throwIfQueryParameter(qualified_identifier);
        auto column_transformers = buildColumnTransformers(qualified_columns_regexp_matcher->transformers, context, state);
        result = std::make_shared<MatcherNode>(lowerIdentifier(Identifier(qualified_identifier.name_parts), state), qualified_columns_regexp_matcher->getPattern(), std::move(column_transformers));
    }
    else if (const auto * qualified_columns_list_matcher = expression->as<ASTQualifiedColumnsListMatcher>())
    {
        auto & qualified_identifier = qualified_columns_list_matcher->qualifier->as<ASTIdentifier &>();
        throwIfQueryParameter(qualified_identifier);

        Identifiers column_list_identifiers;
        column_list_identifiers.reserve(qualified_columns_list_matcher->column_list->children.size());

        for (auto & column_list_child : qualified_columns_list_matcher->column_list->children)
        {
            auto & column_list_identifier = column_list_child->as<ASTIdentifier &>();
            throwIfQueryParameter(column_list_identifier);
            column_list_identifiers.emplace_back(lowerIdentifier(Identifier{column_list_identifier.name_parts}, state));
        }

        auto column_transformers = buildColumnTransformers(qualified_columns_list_matcher->transformers, context, state);
        result = std::make_shared<MatcherNode>(lowerIdentifier(Identifier(qualified_identifier.name_parts), state), std::move(column_list_identifiers), std::move(column_transformers));
    }
    else if (const auto * query_parameter = expression->as<ASTQueryParameter>())
    {
        throw Exception(ErrorCodes::UNKNOWN_QUERY_PARAMETER,
            "Query parameter {} was not set",
            backQuote(query_parameter->name));
    }
    else
    {
        throw Exception(ErrorCodes::UNSUPPORTED_METHOD,
            "Invalid expression. Expected identifier, literal, matcher, function, subquery. Actual {}",
            expression->formatForErrorMessage());
    }

    result->setAlias(lowerName(expression->tryGetAlias(), state));
    result->setOriginalAST(expression);
    result->setParenthesized(expression->isParenthesized());

    return result;
}

QueryTreeNodePtr QueryTreeBuilder::buildWindow(const ASTPtr & window_definition, const ContextPtr & context, BuildState state) const
{
    const auto & window_definition_typed = window_definition->as<const ASTWindowDefinition &>();
    WindowFrame window_frame;

    if (!window_definition_typed.frame_is_default)
    {
        window_frame.is_default = false;
        window_frame.type = window_definition_typed.frame_type;
        window_frame.begin_type = window_definition_typed.frame_begin_type;
        window_frame.begin_preceding = window_definition_typed.frame_begin_preceding;
        window_frame.end_type = window_definition_typed.frame_end_type;
        window_frame.end_preceding = window_definition_typed.frame_end_preceding;
    }

    auto window_node = std::make_shared<WindowNode>(window_frame);
    window_node->setParentWindowName(lowerName(window_definition_typed.parent_window_name, state));

    if (window_definition_typed.partition_by)
        window_node->getPartitionByNode() = buildExpressionList(window_definition_typed.partition_by, context, state);

    if (window_definition_typed.order_by)
        window_node->getOrderByNode() = buildSortList(window_definition_typed.order_by, context, state);

    if (window_definition_typed.frame_begin_offset)
        window_node->getFrameBeginOffsetNode() = buildExpression(window_definition_typed.frame_begin_offset, context, state);

    if (window_definition_typed.frame_end_offset)
        window_node->getFrameEndOffsetNode() = buildExpression(window_definition_typed.frame_end_offset, context, state);

    window_node->setOriginalAST(window_definition);

    return window_node;
}

std::shared_ptr<TableFunctionNode> QueryTreeBuilder::buildTableFunction(const ASTPtr & table_function, const ContextPtr & context, BuildState state) const
{
    auto & table_function_expression = table_function->as<ASTFunction &>();

    auto node = std::make_shared<TableFunctionNode>(table_function_expression.name);
    node->setIsCompoundName(table_function_expression.isCompoundName());

    if (table_function_expression.arguments)
    {
        const auto & function_arguments_list = table_function_expression.arguments->as<ASTExpressionList &>().children;
        for (const auto & argument : function_arguments_list)
        {
            if (!node->getSettingsChanges().empty())
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Table function '{}' has arguments after SETTINGS",
                    table_function_expression.formatForErrorMessage());

            if (argument->as<ASTSelectQuery>() || argument->as<ASTSelectWithUnionQuery>() || argument->as<ASTSelectIntersectExceptQuery>())
                node->getArguments().getNodes().push_back(buildSelectOrUnionExpression(argument, false /*is_subquery*/, {} /*cte_name*/, nullptr /*aliases*/, context, state));
            else if (const auto * ast_set = argument->as<ASTSetQuery>())
                node->setSettingsChanges(ast_set->changes);
            else
            {
                node->getArguments().getNodes().push_back(buildExpression(argument, context, state));
            }
        }
    }

    return node;
}

QueryTreeNodePtr QueryTreeBuilder::buildJoinTree(bool is_subquery, const ASTSelectQuery & select_query, const ContextPtr & context, BuildState state) const
{
    const auto & tables_in_select_query = select_query.tables();
    if (!tables_in_select_query)
    {
        /** If no table is specified in SELECT query,
          * if 'implicit_table_at_top_level' is set, we substitute it as a table,
          * otherwise, we substitute the system.one table: SELECT * FROM system.one;
          */
        if (!is_subquery)
        {
            const String & implicit_table = context->getSettingsRef()[Setting::implicit_table_at_top_level];
            if (!implicit_table.empty())
            {
                /// Parse the value as a (possibly back-quoted) compound identifier rather than splitting
                /// the raw string on every `.`. This lets a single name part contain a literal dot when
                /// it is back-quoted — e.g. `db`.`my.table` resolves to database `db`, table `my.table`,
                /// not the three parts `db`, `my`, `table`. A plain unquoted `db.table` parses to the
                /// same parts as before, so existing callers are unaffected.
                const auto & settings = context->getSettingsRef();
                ParserCompoundIdentifier parser;
                ASTPtr identifier_ast = parseQuery(
                    parser, implicit_table.data(), implicit_table.data() + implicit_table.size(),
                    "implicit_table_at_top_level setting",
                    settings[Setting::max_query_size], settings[Setting::max_parser_depth], settings[Setting::max_parser_backtracks]);
                return std::make_shared<IdentifierNode>(lowerIdentifier(Identifier(identifier_ast->as<ASTIdentifier &>().name_parts), state));
            }
        }

        return std::make_shared<IdentifierNode>(Identifier("system.one"));
    }

    auto & tables = tables_in_select_query->as<ASTTablesInSelectQuery &>();

    QueryTreeNodes table_expressions;

    for (const auto & table_element_untyped : tables.children)
    {
        const auto & table_element = table_element_untyped->as<ASTTablesInSelectQueryElement &>();

        if (table_element.table_expression)
        {
            auto & table_expression = table_element.table_expression->as<ASTTableExpression &>();
            std::optional<TableExpressionModifiers> table_expression_modifiers;

            if (table_expression.final || table_expression.sample_size || table_expression.stream_settings)
            {
                bool has_final = table_expression.final;
                std::optional<TableExpressionModifiers::Rational> sample_size_ratio;
                std::optional<TableExpressionModifiers::Rational> sample_offset_ratio;
                std::optional<StreamSettings> stream_settings;

                if (table_expression.sample_size)
                {
                    auto & ast_sample_size_ratio = table_expression.sample_size->as<ASTSampleRatio &>();
                    sample_size_ratio = ast_sample_size_ratio.ratio;

                    if (table_expression.sample_offset)
                    {
                        auto & ast_sample_offset_ratio = table_expression.sample_offset->as<ASTSampleRatio &>();
                        sample_offset_ratio = ast_sample_offset_ratio.ratio;
                    }
                }

                if (table_expression.stream_settings)
                {
                    const auto & ast_stream_settings = table_expression.stream_settings->as<ASTStreamSettings &>();
                    stream_settings = StreamSettings{};
                    stream_settings->subscribe_for_updates = ast_stream_settings.subscribe_for_updates;
                    stream_settings->unordered = ast_stream_settings.unordered;
                    stream_settings->tail = ast_stream_settings.tail;
                    stream_settings->cursor = ast_stream_settings.cursor;
                    stream_settings->time = ast_stream_settings.time;
                    stream_settings->window = ast_stream_settings.window;
                }

                table_expression_modifiers = TableExpressionModifiers(has_final, sample_size_ratio, sample_offset_ratio, std::move(stream_settings));
            }

            if (table_expression.database_and_table_name)
            {
                auto & table_identifier_typed = table_expression.database_and_table_name->as<ASTTableIdentifier &>();
                throwIfQueryParameter(table_identifier_typed);
                auto storage_identifier = lowerIdentifier(Identifier(table_identifier_typed.name_parts), state);
                QueryTreeNodePtr table_identifier_node;

                if (table_expression_modifiers)
                    table_identifier_node = std::make_shared<IdentifierNode>(storage_identifier, *table_expression_modifiers);
                else
                    table_identifier_node = std::make_shared<IdentifierNode>(storage_identifier);

                table_identifier_node->setAlias(lowerName(table_identifier_typed.tryGetAlias(), state));
                table_identifier_node->setOriginalAST(table_element.table_expression);

                table_expressions.push_back(std::move(table_identifier_node));
            }
            else if (table_expression.subquery)
            {
                auto & subquery_expression = table_expression.subquery->as<ASTSubquery &>();
                const auto & select_with_union_query = subquery_expression.children[0];

                /// Views store CTE references in FROM as subqueries with cte_name set (ApplyWithSubqueryVisitor).
                /// Propagate it so qualified `cte_name.column` identifiers still bind as they do from a WITH
                /// section, and so a copy of a recursive element binds its self-reference to itself, not by name.
                auto node = buildSelectWithUnionExpression(
                    select_with_union_query,
                    true /*is_subquery*/,
                    CommonTableExpressionData{
                        .cte_name = subquery_expression.cte_name,
                        .is_recursive = subquery_expression.recursive_with},
                    select_query.aliases(),
                    context,
                    state);
                node->setAlias(lowerName(subquery_expression.tryGetAlias(), state));
                node->setOriginalAST(select_with_union_query);

                /// Apply column aliases from AS alias(col1, col2, ...) syntax
                if (table_expression.column_aliases)
                {
                    Names column_alias_names = getColumnAliasNames(table_expression.column_aliases, state);

                    if (auto * query_node = node->as<QueryNode>())
                    {
                        query_node->setProjectionAliasesToOverride(std::move(column_alias_names));
                    }
                    else if (auto * union_node = node->as<UnionNode>())
                    {
                        /// for UNIONs, apply aliases to the first query in the union, projection column names come from the first query (see UnionNode::computeProjectionColumns)
                        /// we find the first QueryNode in case of nested UNIONs
                        const auto & queries = union_node->getQueries().getNodes();
                        QueryTreeNodePtr current = queries.empty() ? nullptr : queries[0];
                        while (current)
                        {
                            if (auto * inner_query = current->as<QueryNode>())
                            {
                                inner_query->setProjectionAliasesToOverride(std::move(column_alias_names));
                                break;
                            }
                            else if (auto * inner_union = current->as<UnionNode>())
                            {
                                const auto & inner_queries = inner_union->getQueries().getNodes();
                                current = inner_queries.empty() ? nullptr : inner_queries[0];
                            }
                            else
                            {
                                break;
                            }
                        }
                    }
                }

                if (table_expression_modifiers)
                {
                    throw Exception(ErrorCodes::UNSUPPORTED_METHOD,
                        "Table expression modifiers {} are not supported for subquery {}",
                        table_expression_modifiers->formatForErrorMessage(),
                        node->formatASTForErrorMessage());
                }

                table_expressions.push_back(std::move(node));
            }
            else if (table_expression.table_function)
            {
                auto node = buildTableFunction(table_expression.table_function, context, state);

                if (table_expression_modifiers)
                    node->setTableExpressionModifiers(*table_expression_modifiers);
                node->setAlias(lowerName(table_expression.table_function->tryGetAlias(), state));
                node->setOriginalAST(table_expression.table_function);

                table_expressions.push_back(std::move(node));
            }
            else
            {
                throw Exception(ErrorCodes::UNSUPPORTED_METHOD, "Unsupported table expression node {}",
                                table_element.table_expression->formatForErrorMessage());
            }
        }

        if (table_element.table_join)
        {
            const auto & table_join = table_element.table_join->as<ASTTableJoin &>();

            auto right_table_expression = std::move(table_expressions.back());
            table_expressions.pop_back();

            auto left_table_expression = std::move(table_expressions.back());
            table_expressions.pop_back();

            QueryTreeNodePtr join_expression;

            if (table_join.using_expression_list)
                join_expression = buildExpressionList(table_join.using_expression_list, context, state);
            else if (table_join.on_expression)
                join_expression = buildExpression(table_join.on_expression, context, state);

            const auto & settings = context->getSettingsRef();
            auto join_default_strictness = settings[Setting::join_default_strictness];
            auto any_join_distinct_right_table_keys = settings[Setting::any_join_distinct_right_table_keys];

            JoinStrictness result_join_strictness = table_join.strictness;
            JoinKind result_join_kind = table_join.kind;

            /// `LATERAL JOIN` supports only `ALL` semantics, so an unspecified strictness must not
            /// depend on `join_default_strictness` or `any_join_distinct_right_table_keys`.
            if (table_join.lateral && result_join_strictness == JoinStrictness::Unspecified
                && result_join_kind != JoinKind::Cross && result_join_kind != JoinKind::Comma)
                result_join_strictness = JoinStrictness::All;

            if (result_join_strictness == JoinStrictness::Unspecified && (result_join_kind != JoinKind::Cross && result_join_kind != JoinKind::Comma))
            {
                if (join_default_strictness == JoinStrictness::Any)
                    result_join_strictness = JoinStrictness::Any;
                else if (join_default_strictness == JoinStrictness::All)
                    result_join_strictness = JoinStrictness::All;
                else
                    throw Exception(ErrorCodes::EXPECTED_ALL_OR_ANY,
                        "Expected ANY or ALL in JOIN section, because setting (join_default_strictness) is empty");
            }

            if (any_join_distinct_right_table_keys)
            {
                if (result_join_strictness == JoinStrictness::Any && result_join_kind == JoinKind::Inner)
                {
                    result_join_strictness = JoinStrictness::Semi;
                    result_join_kind = JoinKind::Left;
                }

                if (result_join_strictness == JoinStrictness::Any)
                    result_join_strictness = JoinStrictness::RightAny;
            }
            else if (result_join_strictness == JoinStrictness::Any && result_join_kind == JoinKind::Full)
            {
                throw Exception(ErrorCodes::NOT_IMPLEMENTED, "ANY FULL JOINs are not implemented");
            }

            QueryTreeNodePtr join_node;
            if (result_join_kind == JoinKind::Cross || result_join_kind == JoinKind::Comma)
            {
                CrossJoinNode * cross_join = nullptr;
                if (auto * left_cross_join = left_table_expression->as<CrossJoinNode>())
                    cross_join = left_cross_join;
                else
                {
                    auto new_cross_join = std::make_shared<CrossJoinNode>(std::move(left_table_expression));
                    cross_join = new_cross_join.get();
                    left_table_expression = std::move(new_cross_join);
                }

                CrossJoinNode::JoinType join_type{result_join_kind == JoinKind::Comma, table_join.locality};

                if (auto * right_cross_join = right_table_expression->as<CrossJoinNode>())
                {
                    const auto & expr = right_cross_join->getTableExpressions();
                    cross_join->appendTable(expr.front(), join_type);

                    const auto & join_types = right_cross_join->getJoinTypes();
                    for (size_t i = 0; i < join_types.size(); ++i)
                        cross_join->appendTable(expr[i + 1], join_types[i]);
                }
                else
                    cross_join->appendTable(right_table_expression, join_type);

                join_node = std::move(left_table_expression);
            }
            else
            {
                join_node = std::make_shared<JoinNode>(std::move(left_table_expression),
                    std::move(right_table_expression),
                    std::move(join_expression),
                    table_join.locality,
                    result_join_strictness,
                    result_join_kind,
                    table_join.using_expression_list != nullptr);
                join_node->as<JoinNode &>().setNatural(table_join.is_natural);
                join_node->as<JoinNode &>().setLateral(table_join.lateral);
            }

            join_node->setOriginalAST(table_element.table_join);

            /** Original AST is not set because it will contain only join part and does
              * not include left table expression.
              */
            table_expressions.emplace_back(std::move(join_node));
        }

        if (table_element.array_join)
        {
            auto & array_join_expression = table_element.array_join->as<ASTArrayJoin &>();
            bool is_left_array_join = array_join_expression.kind == ASTArrayJoin::Kind::Left;

            auto last_table_expression = std::move(table_expressions.back());
            table_expressions.pop_back();

            auto array_join_expressions_list = buildExpressionList(array_join_expression.expression_list, context, state);
            auto array_join_node = std::make_shared<ArrayJoinNode>(std::move(last_table_expression), std::move(array_join_expressions_list), is_left_array_join);

            /** Original AST is not set because it will contain only array join part and does
              * not include left table expression.
              */
            table_expressions.push_back(std::move(array_join_node));
        }
    }

    if (table_expressions.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Query FROM section cannot be empty");

    if (table_expressions.size() > 1)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Query FROM section cannot have more than 1 root table expression");

    return table_expressions.back();
}


ColumnTransformersNodes QueryTreeBuilder::buildColumnTransformers(const ASTPtr & matcher_expression, const ContextPtr & context, BuildState state) const
{
    ColumnTransformersNodes column_transformers;

    if (!matcher_expression)
        return column_transformers;

    for (const auto & child : matcher_expression->children)
    {
        if (auto * apply_transformer = child->as<ASTColumnsApplyTransformer>())
        {
            if (apply_transformer->lambda)
            {
                auto lambda_query_tree_node = buildExpression(apply_transformer->lambda, context, state);
                column_transformers.emplace_back(std::make_shared<ApplyColumnTransformerNode>(std::move(lambda_query_tree_node), apply_transformer->column_name_prefix));
            }
            else
            {
                auto function_node = std::make_shared<FunctionNode>(lowerName(apply_transformer->func_name, state));
                if (apply_transformer->parameters)
                    function_node->getParametersNode() = buildExpressionList(apply_transformer->parameters, context, state);

                column_transformers.emplace_back(std::make_shared<ApplyColumnTransformerNode>(std::move(function_node), apply_transformer->column_name_prefix));
            }
        }
        else if (auto * except_transformer = child->as<ASTColumnsExceptTransformer>())
        {
            auto matcher = getColumnsExceptMatcher(*except_transformer);
            if (matcher)
            {
                column_transformers.emplace_back(std::make_shared<ExceptColumnTransformerNode>(std::move(matcher)));
            }
            else
            {
                Names except_column_names;
                except_column_names.reserve(except_transformer->children.size());

                for (auto & except_transformer_child : except_transformer->children)
                {
                    const auto & except_identifier = except_transformer_child->as<ASTIdentifier &>();
                    throwIfQueryParameter(except_identifier);
                    except_column_names.push_back(lowerName(except_identifier.full_name, state));
                }

                column_transformers.emplace_back(std::make_shared<ExceptColumnTransformerNode>(std::move(except_column_names), except_transformer->is_strict));
            }
        }
        else if (auto * replace_transformer = child->as<ASTColumnsReplaceTransformer>())
        {
            std::vector<ReplaceColumnTransformerNode::Replacement> replacements;
            replacements.reserve(replace_transformer->children.size());

            for (const auto & replace_transformer_child : replace_transformer->children)
            {
                auto & replacement = replace_transformer_child->as<ASTColumnsReplaceTransformer::Replacement &>();
                replacements.emplace_back(ReplaceColumnTransformerNode::Replacement{lowerName(replacement.name, state), buildExpression(replacement.children[0], context, state)});
            }

            column_transformers.emplace_back(std::make_shared<ReplaceColumnTransformerNode>(replacements, replace_transformer->is_strict));
        }
        else
        {
            throw Exception(ErrorCodes::UNSUPPORTED_METHOD, "Unsupported column matcher {}", child->formatForErrorMessage());
        }
    }

    return column_transformers;
}

}

QueryTreeNodePtr buildQueryTree(ASTPtr query, ContextPtr context)
{
    QueryTreeBuilder builder;
    return builder.buildQueryTreeNode(std::move(query), context);
}

std::shared_ptr<TableFunctionNode> buildTableFunctionQueryTree(ASTPtr query, ContextPtr context)
{
    QueryTreeBuilder builder;
    auto table_function = builder.buildTableFunction(query, context, {});
    builder.finishUnionsOfConstants();
    return table_function;
}

std::shared_ptr<ConstantNode> buildConstantNodeFromLiteral(const Field & literal, const ContextPtr & context)
{
    if (context->getSettingsRef()[Setting::use_variant_as_common_type])
        return std::make_shared<ConstantNode>(literal, applyVisitor(FieldToDataType<LeastSupertypeOnError::Variant>(), literal));

    return std::make_shared<ConstantNode>(literal);
}

}
