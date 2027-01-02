#pragma once

#include <array>
#include <functional>
#include <optional>
#include <unordered_set>

#include <boost/noncopyable.hpp>

#include <Interpreters/Context_fwd.h>
#include <Analyzer/HashUtils.h>
#include <Analyzer/IQueryTreeNode.h>

#include <Analyzer/Resolve/IdentifierLookup.h>
#include <Analyzer/Resolve/ScopeAliases.h>
#include <Analyzer/Resolve/TableExpressionData.h>
#include <Analyzer/Resolve/ExpressionsStack.h>

namespace DB
{

/** Projection names is name of query tree node that is used in projection part of query node.
  * Example: SELECT id FROM test_table;
  * `id` is projection name of column node
  *
  * Example: SELECT id AS id_alias FROM test_table;
  * `id_alias` is projection name of column node
  *
  * Calculation of projection names is done during expression nodes resolution. This is done this way
  * because after identifier node is resolved we lose information about identifier name. We could
  * potentially save this information in query tree node itself, but that would require to clone it in some cases.
  * Example: SELECT big_scalar_subquery AS a, a AS b, b AS c;
  * All 3 nodes in projection are the same big_scalar_subquery, but they have different projection names.
  * If we want to save it in query tree node, we have to clone subquery node that could lead to performance degradation.
  *
  * Possible solution is to separate query node metadata and query node content. So only node metadata could be cloned
  * if we want to change projection name. This solution does not seem to be easy for client of query tree because projection
  * name will be part of interface. If we potentially could hide projection names calculation in analyzer without introducing additional
  * changes in query tree structure that would be preferable.
  *
  * Currently each resolve method returns projection names array. Resolve method must compute projection names of node.
  * If node is resolved as list node this is case for `untuple` function or `matcher` result projection names array must contain projection names
  * for result nodes.
  * If node is not resolved as list node, projection names array contain single projection name for node.
  *
  * Rules for projection names:
  * 1. If node has alias. It is node projection name.
  * Except scenario where `untuple` function has alias. Example: SELECT untuple(expr) AS alias, alias.
  *
  * 2. For constant it is constant value string representation.
  *
  * 3. For identifier:
  * If identifier is resolved from JOIN TREE, we want to remove additional identifier qualifications.
  * Example: SELECT default.test_table.id FROM test_table.
  * Result projection name is `id`.
  *
  * Example: SELECT t1.id FROM test_table_1 AS t1, test_table_2 AS t2
  * In example both test_table_1, test_table_2 have `id` column.
  * In such case projection name is `t1.id` because if additional qualification is removed then column projection name `id` will be ambiguous.
  *
  * Example: SELECT default.test_table_1.id FROM test_table_1 AS t1, test_table_2 AS t2
  * In such case projection name is `test_table_1.id` because we remove unnecessary database qualification, but table name qualification cannot be removed
  * because otherwise column projection name `id` will be ambiguous.
  *
  * If identifier is not resolved from JOIN TREE. Identifier name is projection name.
  * Except scenario where `untuple` function resolved using identifier. Example: SELECT untuple(expr) AS alias, alias.
  * Example: SELECT sum(1, 1) AS value, value.
  * In such case both nodes have `value` projection names.
  *
  * Example: SELECT id AS value, value FROM test_table.
  * In such case both nodes have have `value` projection names.
  *
  * Special case is `untuple` function. If `untuple` function specified with alias, then result nodes will have alias.tuple_column_name projection names.
  * Example: SELECT cast(tuple(1), 'Tuple(id UInt64)') AS value, untuple(value) AS a;
  * Result projection names are `value`, `a.id`.
  *
  * If `untuple` function does not have alias then result nodes will have `tupleElement(untuple_expression_projection_name, 'tuple_column_name') projection names.
  *
  * Example: SELECT cast(tuple(1), 'Tuple(id UInt64)') AS value, untuple(value);
  * Result projection names are `value`, `tupleElement(value, 'id')`;
  *
  * 4. For function:
  * Projection name consists from function_name(parameters_projection_names)(arguments_projection_names).
  * Additionally if function is window function. Window node projection name is used with OVER clause.
  * Example: function_name (parameters_names)(argument_projection_names) OVER window_name;
  * Example: function_name (parameters_names)(argument_projection_names) OVER (PARTITION BY id ORDER BY id).
  * Example: function_name (parameters_names)(argument_projection_names) OVER (window_name ORDER BY id).
  *
  * 5. For lambda:
  * If it is standalone lambda that returns single expression, function projection name is used.
  * Example: WITH (x -> x + 1) AS lambda SELECT lambda(1).
  * Projection name is `lambda(1)`.
  *
  * If is it standalone lambda that returns list, projection names of list nodes are used.
  * Example: WITH (x -> *) AS lambda SELECT lambda(1) FROM test_table;
  * If test_table has two columns `id`, `value`. Then result projection names are `id`, `value`.
  *
  * If lambda is argument of function.
  * Then projection name consists from lambda(tuple(lambda_arguments)(lambda_body_projection_name));
  *
  * 6. For matcher:
  * Matched nodes projection names are used as matcher projection names.
  *
  * Matched nodes must be qualified if needed.
  * Example: SELECT * FROM test_table_1 AS t1, test_table_2 AS t2.
  * In example table test_table_1 and test_table_2 both have `id`, `value` columns.
  * Matched nodes after unqualified matcher resolve must be qualified to avoid ambiguous projection names.
  * Result projection names must be `t1.id`, `t1.value`, `t2.id`, `t2.value`.
  *
  * There are special cases
  * 1. For lambda inside APPLY matcher transformer:
  * Example: SELECT * APPLY x -> toString(x) FROM test_table.
  * In such case lambda argument projection name `x` will be replaced by matched node projection name.
  * If table has two columns `id` and `value`. Then result projection names are `toString(id)`, `toString(value)`;
  *
  * 2. For unqualified matcher when JOIN tree contains JOIN with USING.
  * Example: SELECT * FROM test_table_1 AS t1 INNER JOIN test_table_2 AS t2 USING(id);
  * Result projection names must be `id`, `t1.value`, `t2.value`.
  *
  * 7. For subquery:
  * For subquery projection name consists of `_subquery_` prefix and implementation specific unique number suffix.
  * Example: SELECT (SELECT 1), (SELECT 1 UNION DISTINCT SELECT 1);
  * Result projection name can be `_subquery_1`, `subquery_2`;
  *
  * 8. For table:
  * Table node can be used in expression context only as right argument of IN function. In that case identifier is used
  * as table node projection name.
  * Example: SELECT id IN test_table FROM test_table;
  * Result projection name is `in(id, test_table)`.
  */
using ProjectionName = String;
using ProjectionNames = std::vector<ProjectionName>;
constexpr auto PROJECTION_NAME_PLACEHOLDER = "__projection_name_placeholder";

/// Resolves the argument of a lambda with the index and returns it.
using ExpressionArgumentResolver = std::function<QueryTreeNodePtr(size_t argument_index)>;

struct IdentifierResolveScope
{
    /// Construct identifier resolve scope using scope node, and parent scope
    IdentifierResolveScope(QueryTreeNodePtr scope_node_, IdentifierResolveScope * parent_scope_);

    QueryTreeNodePtr scope_node;

    IdentifierResolveScope * parent_scope = nullptr;

    ContextPtr context;

    /// Identifier lookup to result
    std::unordered_map<IdentifierLookup, IdentifierResolveState, IdentifierLookupHash> identifier_in_lookup_process;

    /// Argument can be expression like constant, column, function or table expression
    std::unordered_map<std::string, QueryTreeNodePtr> expression_argument_name_to_node;

    /// Set when this lambda scope inlines a call: the projection names of the call's arguments.
    std::optional<ProjectionNames> inlined_call_arguments_projection_names;

    /// The inlined call is a SQL UDF call, or a SQL UDF call was inlined while resolving within this scope.
    bool inlines_sql_udf = false;

    /// `CREATE` does not substitute the SQL UDF calls under this scope, so stored definitions keep them: the scope is the body
    /// of a SQL UDF called by its name (`arrayMap(f, arr)`, `APPLY(f)`) or resolves an `APPLY` transformer.
    bool sql_udf_calls_not_substituted = false;

    /** Names from `expression_argument_name_to_node` that are temporarily invisible.
      * Set while an expression bound to an alias of an outer scope is resolved through this
      * lambda scope, so that a lambda argument does not capture an identifier of an expression
      * that is written outside of the lambda. See `tryResolveIdentifierFromAliases`.
      */
    std::unordered_set<std::string> hidden_expression_arguments;

    /** Resolves an argument of this lambda again, as it is before the aggregation.
      * Empty if the arguments do not depend on that.
      * See `QueryAnalyzer::tryResolveExpressionArgumentBeforeAggregation`.
      */
    ExpressionArgumentResolver resolve_expression_argument_before_aggregation;

    /// The results of `resolve_expression_argument_before_aggregation` by the names of the arguments.
    std::unordered_map<std::string, QueryTreeNodePtr> expression_argument_name_to_node_before_aggregation;

    ScopeAliases aliases;

    /// Store current scope aliases defined in WITH clause if `enable_scopes_for_with_statement` setting is disabled.
    ScopeAliases global_with_aliases;

    /// Alias names of this scope through which some identifier was actually resolved.
    /// Multiple expressions with the same alias are an error only if the alias is actually used:
    /// unused conflicting aliases are allowed, because aliases also give names to expressions
    /// without being referenced, e.g. to tuple elements in SELECT tuple(1 AS x), tuple(2 AS x)
    /// (see the setting enable_named_columns_in_function_tuple).
    /// The names are recorded only when alias resolution wins, not on tentative probes that
    /// fall back to another resolution path (e.g. SELECT tuple(a AS a) FROM t resolves a to
    /// the source column). This state is deliberately per scope and not inside ScopeAliases:
    /// the alias table is copied between scopes (see global_with_aliases), and a lookup in one
    /// scope must not make an alias of another scope look referenced.
    std::unordered_set<std::string> used_alias_names;

    /// Valid only during table ALIAS columns resolve.
    AnalysisTableExpressionData * table_expression_data_for_alias_resolution = nullptr;

    /// False inside stored SQL resolved in a scope of the reading query (`ALIAS` expressions): table names are read as written.
    bool allow_compound_table_identifier_qualification = true;

    /// `enable_case_insensitive_syntax` is on in the scope's context.
    [[nodiscard]] bool isCaseInsensitiveSyntaxEnabled() const;

    std::list<std::unordered_map<std::string, ColumnNodePtr> *> join_using_columns;

    /// CTE name to its definitions in declaration order (several only with `analyzer_compatibility_allow_cte_redefinition`)
    std::unordered_map<std::string, QueryTreeNodes> cte_name_to_query_node;

    /// Window name to window node
    std::unordered_map<std::string, QueryTreeNodePtr> window_name_to_window_node;

    /// Current scope expression in resolve process stack
    ExpressionsStack expressions_in_resolve_process_stack;

    /// Table expressions in resolve process
    std::unordered_set<const IQueryTreeNode *> table_expressions_in_resolve_process;

    /// Table expression node to data
    std::unordered_map<TableExpressionNodePtr, AnalysisTableExpressionData> table_expression_node_to_data;

    /// Table expression nodes that appear in the join tree of the corresponding query
    std::unordered_set<QueryTreeNodePtr> registered_table_expression_nodes;

    /** When `group_by_use_nulls` is enabled, maps every shape in which a GROUP BY key expression
      * can arrive at the lookup during expression resolution to the original key node.
      *
      * Keys are resolved before other clauses, so a key is stored in its original form. But other
      * expressions are resolved bottom-up, and by the time an expression equal to a GROUP BY key is
      * checked against this container, the subexpressions of it that are themselves GROUP BY keys
      * have already been converted to Nullable, and the types of all nodes above them have been
      * recomputed. So for each key the map also contains the key with every maximal proper sub-key
      * converted to Nullable (with ancestor types recomputed), and the key converted to Nullable itself.
      * This way the lookup uses exact comparison, including types.
      */
    QueryTreeNodePtrWithLocalHashIgnoreAliasesMap<QueryTreeNodePtr> nullable_group_by_keys;

    /// With `group_by_use_nulls`, the columns that `if`/`multiIf` GROUP BY keys may collapse to; used only for correlated references.
    QueryTreeNodePtrWithLocalHashIgnoreAliasesSet nullable_collapsed_group_by_key_columns;

    /** It's possible that after a JOIN, a column in the projection has a type different from the column in the source table.
      * (For example, after join_use_nulls or USING column cast to supertype)
      * However, the column in the projection still refers to the table as its source.
      * This map is used to revert these columns back to their original columns in the source table.
      */
    QueryTreeNodePtrWithLocalHashMap<QueryTreeNodePtr> join_columns_with_changed_types;

    /// Apply nullability to aggregation keys
    bool group_by_use_nulls = false;

    /** Not zero while an expression that is calculated before the aggregation is resolved in this scope:
      * the parameters and the arguments of an aggregate function, and the arguments of the `grouping` function,
      * which only identify GROUP BY keys and are compared with them in their original form by `GroupingFunctionsResolvePass`.
      *
      * With `group_by_use_nulls`, an expression equal to a GROUP BY key is Nullable everywhere except in such an expression.
      * See `BeforeAggregationGuard` and `isBeforeAggregation`.
      */
    size_t before_aggregation_depth = 0;

    /// Join retutns NULLs instead of default values
    bool join_use_nulls = false;
    bool allow_resolve_from_using = true;
    /// Points to the JOIN node whose ON expression is currently being resolved (where both sides should be accessible),
    /// or to the ARRAY JOIN node whose expressions are being resolved (where its input should be accessible).
    /// nullptr when not resolving any JOIN ON or ARRAY JOIN expression
    const IQueryTreeNode * resolving_join_on_expression = nullptr;

    /// JOINs count
    size_t joins_count = 0;

    /// JOIN USING count (joins whose keys can retype a matched column)
    size_t using_joins_count = 0;

    /// Subquery depth
    size_t subquery_depth = 0;

    /** Scope join tree node for expression.
      * Valid only during analysis construction for single expression.
      */
    TableExpressionNodePtr expression_join_tree_node;

    /// Node hash to mask id map
    std::shared_ptr<std::map<IQueryTreeNode::Hash, size_t>> projection_mask_map;

    [[nodiscard]] [[maybe_unused]] const IdentifierResolveScope * getNearestQueryScope() const;

    IdentifierResolveScope * getNearestQueryScope();

    /** Whether the expression that is resolved in this scope now is calculated before the aggregation of the nearest query.
      * A lambda has its own scope, so the aggregate function that the body of the lambda is an argument of
      * is resolved in one of the parent scopes.
      */
    [[nodiscard]] bool isBeforeAggregation() const;

    /** With `group_by_use_nulls`, an expression equal to a GROUP BY key is Nullable after the aggregation,
      * so the type of an expression depends on whether it is calculated before the aggregation or after it.
      * Returns true if the nearest query has such keys.
      */
    [[nodiscard]] bool hasNullableGroupByKeys() const;

    /// Whether the expression that is resolved in this scope now is calculated after the aggregation
    /// and can have another type before it.
    [[nodiscard]] bool canHaveOtherTypesBeforeAggregation() const;

    /// True while the `ASOF JOIN` expression of the nearest query is being resolved. Functions are not constant-folded there.
    [[nodiscard]] bool isResolvingAsofJoinExpression() const;

    AnalysisTableExpressionData & getTableExpressionDataOrThrow(const TableExpressionNodePtr & table_expression_node);

    [[nodiscard]] const AnalysisTableExpressionData & getTableExpressionDataOrThrow(const TableExpressionNodePtr & table_expression_node) const;

    void pushExpressionNode(const QueryTreeNodePtr & node);

    void popExpressionNode();

    /// Identifier resolution cache — prevents AST explosion by sharing resolved alias nodes.
    /// Policy is encapsulated in `findCachedIdentifier` and `tryCacheIdentifier`.
    void disableIdentifierCache() { identifier_resolve_cache_enabled = false; }
    void enableIdentifierCache() { if (!identifier_resolve_cache_force_disabled) identifier_resolve_cache_enabled = true; }
    void disableIdentifierCachePermanently() { identifier_resolve_cache_force_disabled = true; identifier_resolve_cache_enabled = false; }
    void clearIdentifierCache() { identifier_resolve_caches = {}; }

    std::optional<IdentifierResolveResult> findCachedIdentifier(
        const IdentifierLookup & lookup,
        const IdentifierResolveContext & resolve_context);

    void tryCacheIdentifier(
        const IdentifierLookup & lookup,
        const IdentifierResolveResult & result,
        const IdentifierResolveContext & resolve_context);

    /// Dump identifier resolve scope
    [[maybe_unused]] void dump(WriteBuffer & buffer) const;

    [[nodiscard]] [[maybe_unused]] String dump() const;

private:
    [[nodiscard]] bool canCacheIdentifier(
        const IdentifierLookup & lookup,
        const IdentifierResolveContext & resolve_context) const;

    /// Lambda arguments hidden in this scope and in its parent scopes, see `hidden_expression_arguments`.
    using HiddenExpressionArgumentsInScopes = std::vector<std::pair<const IdentifierResolveScope *, std::unordered_set<std::string>>>;
    [[nodiscard]] HiddenExpressionArgumentsInScopes getHiddenExpressionArgumentsInScopes() const;

    struct IdentifierResolveCacheEntry
    {
        IdentifierResolveResult result;

        /// A name resolves differently while a lambda argument is hidden, so the result is reused only under the same ones.
        HiddenExpressionArgumentsInScopes hidden_expression_arguments;

        /// Expressions that contain subqueries cannot be shared between use sites:
        /// later stages rewrite each subquery instance independently (`GLOBAL IN`
        /// external tables, `rewrite_in_to_join`, `createUniqueAliasesIfNecessary`),
        /// so every retrieval must return its own copy of the tree. Computed once at
        /// insertion to avoid walking the subtree on every hit.
        bool needs_clone_on_retrieval = false;
    };

    using IdentifierResolveCache = std::unordered_map<IdentifierLookup, IdentifierResolveCacheEntry, IdentifierLookupHash>;

    /** An identifier is resolved into the expression as it is where the identifier is used. With `group_by_use_nulls`,
      * an expression has one type after the aggregation and another type before it, so there is a cache for each of the two.
      */
    std::array<IdentifierResolveCache, 2> identifier_resolve_caches;

    /// The cache for the expression that is resolved in this scope now.
    [[nodiscard]] IdentifierResolveCache & getIdentifierResolveCache();

    bool identifier_resolve_cache_enabled = true;
    bool identifier_resolve_cache_force_disabled = false;
};

/// Marks the expressions that are resolved in the scope while the guard exists as calculated before the aggregation.
class BeforeAggregationGuard : private boost::noncopyable
{
public:
    explicit BeforeAggregationGuard(IdentifierResolveScope & scope_)
        : scope(scope_)
    {
        ++scope.before_aggregation_depth;
    }

    ~BeforeAggregationGuard()
    {
        --scope.before_aggregation_depth;
    }

private:
    IdentifierResolveScope & scope;
};

}
