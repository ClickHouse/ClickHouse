#pragma once

#include <functional>
#include <limits>
#include <optional>
#include <set>
#include <unordered_map>
#include <unordered_set>
#include <Analyzer/TableNode.h>
#include <Interpreters/Context_fwd.h>
#include <Analyzer/HashUtils.h>
#include <Analyzer/IQueryTreeNode.h>
#include <Analyzer/Resolve/IdentifierLookup.h>
#include <Analyzer/Resolve/IdentifierResolver.h>

#include <Core/Joins.h>
#include <Core/NamesAndTypes.h>

#include <Parsers/NullsAction.h>
#include <Functions/IFunction.h>
#include <base/sanitizer_defs.h>

namespace DB
{

struct GetColumnsOptions;
struct IdentifierResolveScope;
struct AnalysisTableExpressionData;
class QueryExpressionsAliasVisitor ;

class QueryNode;
class FunctionNode;
class ITableFunction;
class JoinNode;
class ColumnNode;
class MatcherNode;
class IdentifierNode;

using ProjectionName = String;
using ProjectionNames = std::vector<ProjectionName>;

struct Settings;

/** Query analyzer implementation overview. Please check documentation in QueryAnalysisPass.h first.
  * And additional documentation for each method, where special cases are described in detail.
  *
  * Each node in query must be resolved. For each query tree node resolved state is specific.
  *
  * For constant node no resolve process exists, it is resolved during construction.
  *
  * For table node no resolve process exists, it is resolved during construction.
  *
  * For function node to be resolved parameters and arguments must be resolved, function node must be initialized with concrete aggregate or
  * non aggregate function and with result type.
  *
  * For lambda node there can be 2 different cases.
  * 1. Standalone: WITH (x -> x + 1) AS lambda SELECT lambda(1); Such lambdas are inlined in query tree during query analysis pass.
  * 2. Function arguments: WITH (x -> x + 1) AS lambda SELECT arrayMap(lambda, [1, 2, 3]); For such lambda resolution must
  * set concrete lambda arguments (initially they are identifier nodes) and resolve lambda expression body.
  *
  * For query node resolve process must resolve all its inner nodes.
  *
  * For matcher node resolve process must replace it with matched nodes.
  *
  * For identifier node resolve process must replace it with concrete non identifier node. This part is most complex because
  * for identifier resolution scopes and identifier lookup context play important part.
  *
  * ClickHouse SQL support lexical scoping for identifier resolution. Scope can be defined by query node or by expression node.
  * Expression nodes that can define scope are lambdas and table ALIAS columns.
  *
  * Identifier lookup context can be expression, function, table.
  *
  * Examples: WITH (x -> x + 1) as func SELECT func() FROM func; During function `func` resolution identifier lookup is performed
  * in function context.
  *
  * If there are no information of identifier context rules are following:
  * 1. Try to resolve identifier in expression context.
  * 2. Try to resolve identifier in function context, if it is allowed. Example: SELECT func(arguments); Here func identifier cannot be resolved in function context
  * because query projection does not support that.
  * 3. Try to resolve identifier in table context, if it is allowed. Example: SELECT table; Here table identifier cannot be resolved in function context
  * because query projection does not support that.
  *
  * TODO: This does not supported properly before, because matchers could not be resolved from aliases.
  *
  * Identifiers are resolved with following rules:
  * Resolution starts with current scope.
  * 1. Try to resolve identifier from expression scope arguments. Lambda expression arguments are greatest priority.
  * 2. Try to resolve identifier from aliases.
  * 3. Try to resolve identifier from join tree if scope is query, or if there are registered table columns in scope.
  * Steps 2 and 3 can be changed using prefer_column_name_to_alias setting.
  * 4. If it is table lookup, try to resolve identifier from CTE.
  * If identifier could not be resolved in current scope, resolution must be continued in parent scopes.
  * 5. Try to resolve identifier from parent scopes.
  *
  * Additional rules about aliases and scopes.
  * 1. Parent scope cannot refer alias from child scope.
  * 2. Child scope can refer to alias in parent scope.
  *
  * Example: SELECT arrayMap(x -> x + 1 AS a, [1,2,3]), a; Identifier a is unknown in parent scope.
  * Example: SELECT a FROM (SELECT 1 as a); Here we do not refer to alias a from child query scope. But we query it projection result, similar to tables.
  * Example: WITH 1 as a SELECT (SELECT a) as b; Here in child scope identifier a is resolved using alias from parent scope.
  *
  * Additional rules about identifier binding.
  * Bind for identifier to entity means that identifier first part match some node during analysis.
  * If other parts of identifier cannot be resolved in that node, exception must be thrown.
  * A qualifier that matches a table expression is the exception: on a miss the lookup continues,
  * and the error message names that table expression if nothing else resolves.
  *
  * Example:
  * CREATE TABLE test_table (id UInt64, compound_value Tuple(value UInt64)) ENGINE=TinyLog;
  * SELECT compound_value.value, 1 AS compound_value FROM test_table;
  * Identifier first part compound_value bound to entity with alias compound_value, but nested identifier part cannot be resolved from entity,
  * lookup should not be continued, and exception must be thrown because if lookup continues that way identifier can be resolved from join tree.
  *
  * TODO: This was not supported properly before analyzer because nested identifier could not be resolved from alias.
  *
  * More complex example:
  * CREATE TABLE test_table (id UInt64, value UInt64) ENGINE=TinyLog;
  * WITH cast(('Value'), 'Tuple (value UInt64') AS value SELECT (SELECT value FROM test_table);
  * Identifier first part value bound to test_table column value, but nested identifier part cannot be resolved from it,
  * lookup should not be continued, and exception must be thrown because if lookup continues identifier can be resolved from parent scope.
  *
  * TODO: Update exception messages
  * TODO: Table identifiers with optional UUID.
  * TODO: Lookup functions arrayReduce(sum, [1, 2, 3]);
  * TODO: Support function identifier resolve from parent query scope, if lambda in parent scope does not capture any columns.
  */

class QueryAnalyzer
{
public:
    /// `identifier_typo_hint_columns_` restricts the `maybe you meant` suggestions for an unresolved
    /// identifier to these names. A caller that analyzes an expression over every column of a table
    /// but whose own subsequent check accepts only a part of them (@sa `KeyDescription::getKeyFromAST`)
    /// uses it so that the suggestion names a column the expression may actually use. Unset means
    /// every identifier visible in the scope is a candidate.
    ///
    /// `typo_correction_columns_` are additional candidates for the `maybe you meant` suggestions, for a
    /// caller that resolves an expression over a part of the columns it accepts (@sa `buildExpressionCoreDAG`).
    /// The list must outlive the analyzer.
    explicit QueryAnalyzer(
        bool only_analyze_,
        bool positional_arguments_already_resolved_ = false,
        StoragePtr replaced_storage_ = nullptr,
        bool view_source_in_subqueries_ = false,
        bool allow_compound_table_identifier_qualification_ = true,
        std::optional<Names> identifier_typo_hint_columns_ = {},
        const NamesAndTypesList * typo_correction_columns_ = nullptr);
    ~QueryAnalyzer();

    void resolve(QueryTreeNodePtr & node, const TableExpressionNodePtr & table_expression, ContextPtr context);

    void resolveConstantExpression(QueryTreeNodePtr & node, const TableExpressionNodePtr & table_expression, ContextPtr context);

    /// the aggregate function name the analyzer uses for a written name
    static std::string rewriteAggregateFunctionNameIfNeeded(
        const std::string & aggregate_function_name,
        NullsAction action,
        const DataTypes & argument_types,
        const Array & parameters,
        const ContextPtr & context);

    /// The projection columns that the positional arguments of a clause refer to, see `getProjectionNodesForPositionalArguments`.
    struct PositionalArgumentsReferences
    {
        /// All columns are referenced, as by `ALL` or by a negative or a zero position.
        bool all = false;
        /// The number of the first columns that contain all referenced ones.
        size_t required_columns = 0;
        /// The referenced positions, counted from 1. Not used if `all` is set.
        std::set<size_t> positions;

        void setAll()
        {
            all = true;
            required_columns = std::numeric_limits<size_t>::max();
            positions.clear();
        }

        bool operator==(const PositionalArgumentsReferences &) const = default;
    };

private:
    /// Utility functions

    IdentifierResolveScope & createIdentifierResolveScope(const QueryTreeNodePtr & scope_node, IdentifierResolveScope * parent_scope);

    void applyRootScopeRestrictions(const QueryTreeNodePtr & node, IdentifierResolveScope & scope) const;

    static ProjectionName calculateFunctionProjectionName(const QueryTreeNodePtr & function_node,
        const ProjectionNames & parameters_projection_names,
        const ProjectionNames & arguments_projection_names);

    static ProjectionName calculateInlinedCallProjectionName(const QueryTreeNodePtr & call_node,
        ProjectionNames arguments_projection_names,
        const IdentifierResolveScope & scope);

    static ProjectionName calculateWindowProjectionName(const QueryTreeNodePtr & window_node,
        const QueryTreeNodePtr & parent_window_node,
        const String & parent_window_name,
        const ProjectionNames & partition_by_projection_names,
        const ProjectionNames & order_by_projection_names,
        const ProjectionName & frame_begin_offset_projection_name,
        const ProjectionName & frame_end_offset_projection_name);

    static ProjectionName calculateSortColumnProjectionName(const QueryTreeNodePtr & sort_column_node,
        const ProjectionName & sort_expression_projection_name,
        const ProjectionName & fill_from_expression_projection_name,
        const ProjectionName & fill_to_expression_projection_name,
        const ProjectionName & fill_step_expression_projection_name,
        const ProjectionName & fill_staleness_expression_projection_name);

    QueryTreeNodePtr tryGetLambdaFromUserDefinedSQLFunctions(const ASTPtr & create_function_ast, ContextPtr context);

    void evaluateScalarSubqueryIfNeeded(QueryTreeNodePtr & query_tree_node, IdentifierResolveScope & scope, bool execute_for_exists = false);

    static void mergeWindowWithParentWindow(const QueryTreeNodePtr & window_node, const QueryTreeNodePtr & parent_window_node, IdentifierResolveScope & scope);

    bool copyNamedWindowSnapshots(const QueryTreeNodePtr & original_node, const QueryTreeNodePtr & cloned_node);

    [[nodiscard]] bool hasNamedWindowSnapshots() const { return !named_window_snapshots.empty() || !lambda_call_window_snapshots.empty(); }

    using NamedWindowSnapshotsByName = std::unordered_map<std::string, QueryTreeNodePtr>;

    void takeLambdaCallWindowSnapshots(const QueryTreeNodePtr & lambda_body, const std::shared_ptr<const NamedWindowSnapshotsByName> & snapshots);

    std::shared_ptr<const NamedWindowSnapshotsByName> getNamedWindowSnapshots(IdentifierResolveScope & scope);

    NO_SANITIZE_UNSIGNED_OVERFLOW
    void replaceNodesWithPositionalArguments(QueryTreeNodePtr & node_list, const QueryTreeNodes & projection_nodes, IdentifierResolveScope & scope);

    static void convertLimitOffsetExpression(QueryTreeNodePtr & expression_node, const String & expression_description, IdentifierResolveScope & scope);

    static void validateTableExpressionModifiers(const QueryTreeNodePtr & table_expression_node, IdentifierResolveScope & scope);

    void checkDuplicateTableNamesOrAliasForPasteJoin(const JoinNode & join_node, IdentifierResolveScope & scope) const;

    /// Returns the `cte_name_to_query_node` definition of `cte_name` that `tryResolveIdentifierFromCTE` picks from
    /// `scope` and its parents: the nearest one not being resolved. Only this node works as a self-reference guard.
    QueryTreeNodePtr findCTEDefinitionInScopes(const std::string & cte_name, IdentifierResolveScope & scope) const;

    /// `referenced_lambda_arguments`: arguments of the lambdas outside the sub-expression whose
    /// parameters it references. While it is non-empty, the sub-expression is not a valid GROUP BY key.
    struct MaxOrdinaryExpressionsResult
    {
        bool has_aggregate = false;
        std::unordered_set<const IQueryTreeNode *> referenced_lambda_arguments;
        UInt64 pushed_children = 0;
    };
    static MaxOrdinaryExpressionsResult recursivelyCollectMaxOrdinaryExpressions(QueryTreeNodePtr & node, QueryTreeNodes & into);

    static void expandGroupByAll(QueryNode & query_tree_node_typed);

    void expandOrderByAll(QueryNode & query_tree_node_typed, const QueryTreeNodes & projection_nodes, const Settings & settings);

    void expandLimitByAll(QueryNode & query_tree_node_typed, const QueryTreeNodes & projection_nodes);

    static std::optional<JoinTableSide> getColumnSideFromJoinTree(const QueryTreeNodePtr & resolved_identifier, const JoinNode & join_node);

    /// IN - related functions

    QueryTreeNodePtr makeNullSafeHas(QueryTreeNodePtr array_arg, QueryTreeNodePtr element_arg, IdentifierResolveScope & scope);

    ProjectionNames buildHasExpression(
        QueryTreeNodePtr & node,
        QueryTreeNodePtr array_arg,
        QueryTreeNodePtr element_arg,
        bool is_not_in,
        bool compare_nulls,
        const ProjectionNames & arguments_projection_names,
        const ProjectionNames & parameters_projection_names,
        IdentifierResolveScope & scope);

    QueryTreeNodePtr convertTupleToArray(
        const QueryTreeNodes & tuple_args,
        const QueryTreeNodePtr & in_first_argument,
        IdentifierResolveScope & scope,
        bool expand_single_tuple_value,
        bool compare_nulls);

    QueryTreeNodes getArrayElementsForInTupleArguments(
        const QueryTreeNodes & tuple_args,
        const QueryTreeNodePtr & in_first_argument,
        IdentifierResolveScope & scope,
        bool expand_single_tuple_value);

    QueryTreeNodePtr castNodeToType(const QueryTreeNodePtr & node, const DataTypePtr & target_type, IdentifierResolveScope & scope);

    /// Resolve identifier functions

    IdentifierResolveResult tryResolveIdentifierFromAliases(const IdentifierLookup & identifier_lookup,
        IdentifierResolveScope & scope,
        IdentifierResolveContext identifier_resolve_context);

    IdentifierResolveResult tryResolveIdentifierFromCTE(
        const IdentifierLookup & identifier_lookup,
        IdentifierResolveScope & scope);

    IdentifierResolveResult tryResolveIdentifierInParentScopes(const IdentifierLookup & identifier_lookup, IdentifierResolveScope & scope, IdentifierResolveContext identifier_resolve_context);

    IdentifierResolveResult tryResolveIdentifier(const IdentifierLookup & identifier_lookup,
        IdentifierResolveScope & scope,
        IdentifierResolveContext identifier_resolve_context = {});

    /// Resolve a function written without parentheses (`NOW`, `CURRENT_DATABASE`) as `resolveFunction` resolves its call.
    QueryTreeNodePtr resolveNiladicFunction(
        const std::string & function_name, const FunctionOverloadResolverPtr & function_resolver, const IdentifierResolveScope & scope);

    /// Resolve query tree nodes functions

    void qualifyColumnNodesWithProjectionNames(const QueryTreeNodes & column_nodes,
        const TableExpressionNodePtr & table_expression_node,
        const IdentifierResolveScope & scope);

    static GetColumnsOptions buildGetColumnsOptions(const MatcherNode & matcher_node, const ContextPtr & context);

    using QueryTreeNodesWithNames = std::vector<std::pair<QueryTreeNodePtr, std::string>>;

    QueryTreeNodesWithNames getMatchedColumnNodesWithNames(const QueryTreeNodePtr & matcher_node,
        const TableExpressionNodePtr & table_expression_node,
        const NamesAndTypes & matched_columns,
        IdentifierResolveScope & scope);

    void updateMatchedColumnsFromJoinUsing(QueryTreeNodesWithNames & result_matched_column_nodes_with_names, bool is_qualified_matcher, const Identifier & matched_qualified_identifier, IdentifierResolveScope & scope);

    QueryTreeNodesWithNames resolveQualifiedMatcher(QueryTreeNodePtr & matcher_node, IdentifierResolveScope & scope);

    QueryTreeNodesWithNames resolveUnqualifiedMatcher(QueryTreeNodePtr & matcher_node, IdentifierResolveScope & scope);

    /// A matched column before the column transformers replaced it.
    struct MatchedColumnBeforeTransformers
    {
        QueryTreeNodePtr node;
        /// The projection name of the matched column itself.
        String name;
        /// Whether the projection name of the transformed result depends on the name of the matched column.
        bool projection_name_derived_from_column = true;
    };

    static void validateMatchedColumnsFromJoinCanBeQualified(
        const QueryTreeNodePtr & matcher_node,
        const std::vector<MatchedColumnBeforeTransformers> & matched_columns,
        const ProjectionNames & matched_projection_names,
        const IdentifierResolveScope & scope);

    ProjectionNames resolveMatcher(QueryTreeNodePtr & matcher_node, IdentifierResolveScope & scope);

    bool isLambdaCall(const FunctionNode & function_node, IdentifierResolveScope & scope);

    QueryTreeNodePtr tryGetCalledLambdaBeforeResolution(const std::string & function_name, IdentifierResolveScope & scope);

    std::optional<bool> tryExtractConstantConditionBeforeResolution(const QueryTreeNodePtr & condition, IdentifierResolveScope & scope);

    bool lambdaBodyMayDependOnArgument(
        const QueryTreeNodePtr & node, const std::string & argument_name, IdentifierResolveScope & scope, const Names & bound_names);

    std::vector<bool> getArgumentsLiftedToLambdas(const FunctionNode & function_node, IdentifierResolveScope & scope);

    bool expandMatchersInsideProjectionExpression(QueryTreeNodePtr & node, IdentifierResolveScope & scope);

    bool expandMatchersInsideWindowDefinition(QueryTreeNodePtr & node, IdentifierResolveScope & scope, bool is_named_window_definition);

    bool expandProjectionMatchers(
        QueryNode & query_node,
        IdentifierResolveScope & scope,
        const std::function<bool(size_t, bool)> & defer_transformer_expressions_at_position = {});

    ProjectionName resolveWindow(QueryTreeNodePtr & window_node, IdentifierResolveScope & scope);

    ProjectionNames resolveLambda(const QueryTreeNodePtr & lambda_node,
        const QueryTreeNodePtr & lambda_node_to_resolve,
        const QueryTreeNodes & lambda_arguments,
        IdentifierResolveScope & scope);

    /// Count the nodes of a copy of a lambda and `created_nodes` new nodes against `max_expanded_ast_elements` of the whole query,
    /// and check the memory limit
    void countLambdaCopy(const QueryTreeNodePtr & node, IdentifierResolveScope & scope, size_t created_nodes = 0);

    ProjectionNames resolveFunction(QueryTreeNodePtr & function_node, IdentifierResolveScope & scope, bool allow_niladic_functions = true);

    ProjectionNames resolveExpressionNode(
        QueryTreeNodePtr & node,
        IdentifierResolveScope & scope,
        bool allow_lambda_expression,
        bool allow_table_expression,
        bool ignore_alias = false,
        bool allow_niladic_functions = true,
        bool is_top_level_projection = false);

    /// `resolved_sizes`, if not null, receives the number of the resolved nodes for each node of the list.
    ProjectionNames resolveExpressionNodeList(QueryTreeNodePtr & node_list, IdentifierResolveScope & scope, bool allow_lambda_expression, bool allow_table_expression, bool allow_niladic_functions = true, bool is_top_level_projection = false, std::vector<size_t> * resolved_sizes = nullptr);

    ProjectionNames resolveSortNodeList(QueryTreeNodePtr & sort_node_list, IdentifierResolveScope & scope);

    void validateSortingKeyType(const DataTypePtr & sorting_key_type, const IdentifierResolveScope & scope) const;

    std::optional<size_t> tryGetUntupleColumnsCountWithoutResolution(const FunctionNode & untuple_node, IdentifierResolveScope & scope);

    QueryTreeNodes getProjectionNodesForPositionalArguments(
        QueryNode & query_node_typed, IdentifierResolveScope & scope, const PositionalArgumentsReferences & references);

    void resolveGroupByNode(QueryNode & query_node_typed, IdentifierResolveScope & scope, bool validate_key_types);

    void validateGroupByKeyType(const DataTypePtr & group_by_key_type, const IdentifierResolveScope & scope) const;

    /// With `group_by_use_nulls`, replaces the GROUP BY keys converted to Nullable inside an expression that is
    /// an argument of an aggregate or `grouping` function, or a part of the argument, with the original keys.
    static void restoreNullableGroupByKeysInAggregateFunctionArgument(QueryTreeNodePtr & node, IdentifierResolveScope & scope);

    void resolveInterpolateColumnsNodeList(QueryTreeNodePtr & interpolate_node_list, IdentifierResolveScope & scope);

    void resolveWindowNodeList(QueryTreeNodePtr & window_node_list, IdentifierResolveScope & scope);

    NamesAndTypes resolveProjectionExpressionNodeList(QueryTreeNodePtr & projection_node_list, IdentifierResolveScope & scope);

    void initializeQueryJoinTreeNode(QueryTreeNodePtr & join_tree_node, IdentifierResolveScope & scope);

    void replaceTableStorageForParallelReplicasReadIfNeeded(const TableNodePtr & table_node, IdentifierResolveScope & scope);

    void restoreReplacedTableStoragesIfNeeded(const QueryTreeNodePtr & node);

    void initializeTableExpressionData(const TableExpressionNodePtr & table_expression_node, IdentifierResolveScope & scope);

    void resolveFirstArgumentOfTableFunctionWrapper(FunctionNode & wrapper_function, ITableFunction & table_function, IdentifierResolveScope & scope);

    void resolveTableFunction(QueryTreeNodePtr & table_function_node, IdentifierResolveScope & scope, QueryExpressionsAliasVisitor & expressions_visitor, bool nested_table_function);

    void resolveArrayJoin(QueryTreeNodePtr & array_join_node, IdentifierResolveScope & scope, QueryExpressionsAliasVisitor & expressions_visitor);

    void resolveCrossJoin(QueryTreeNodePtr & cross_join_node, IdentifierResolveScope & scope, QueryExpressionsAliasVisitor & expressions_visitor);

    void resolveJoin(QueryTreeNodePtr & join_node, IdentifierResolveScope & scope, QueryExpressionsAliasVisitor & expressions_visitor);

    void resolveQueryJoinTreeNode(QueryTreeNodePtr & join_tree_node, IdentifierResolveScope & scope, QueryExpressionsAliasVisitor & expressions_visitor);

    void inlineViewSubqueryIfNeeded(QueryTreeNodePtr & join_tree_node, IdentifierResolveScope & scope);

    void resolveQuery(const QueryTreeNodePtr & query_node, IdentifierResolveScope & scope);

    void resolveUnion(const QueryTreeNodePtr & union_node, IdentifierResolveScope & scope);

    /// Lambdas that are currently in resolve process.
    /// Keyed by the structural tree hash: a recursive reference to a lambda resolves to a fresh
    /// clone of the alias node (see tryResolveIdentifierFromAliases), so the guard must detect
    /// re-entry by structure, not by pointer identity -- otherwise genuine recursion would not be
    /// caught and would instead run until TOO_DEEP_RECURSION. To keep this cheap, resolveLambda
    /// computes the hash once per call (a single QueryTreeNodePtrWithHash reused for the
    /// contains/insert/erase) instead of recomputing the lambda body's full getTreeHash three times.
    QueryTreeNodePtrWithHashSet lambdas_in_resolve_process;

    /// CTEs that are currently in resolve process
    QueryTreeNodePtrWithHashSet ctes_in_resolve_process;

    /// Same as `ctes_in_resolve_process` but by identity: structural comparison cannot tell identical redefinitions apart.
    std::unordered_set<const IQueryTreeNode *> cte_definitions_in_resolve_process;

    /// Window definitions that are currently in resolve process
    std::unordered_set<IQueryTreeNode *> windows_in_resolve_process;

    /** The query whose projection matchers are expanded for the second time under `group_by_use_nulls`,
      * see `resolveQuery`. Its other clauses were already rewritten by the `REPLACE` transformers,
      * so `resolveMatcher` rewrites only the projection.
      */
    const IQueryTreeNode * query_with_replaced_clauses = nullptr;

    /** The queries whose projection is resolved after the other clauses under `group_by_use_nulls`, see `resolveQuery`.
      * Without the setting the projection is resolved first, so the `REPLACE` transformers of the matchers in
      * the other clauses do not affect it, and `resolveMatcher` does not rewrite it.
      */
    std::unordered_set<const IQueryTreeNode *> queries_with_deferred_projection;

    /** The projection items, and the function arguments inside them, that are already passed by `expandProjectionMatchers`.
      * Without `group_by_use_nulls` they are resolved by then, so the `REPLACE` transformers of the following matchers
      * do not affect them, and `resolveMatcher` does not rewrite them.
      */
    std::unordered_set<const IQueryTreeNode *> projection_nodes_before_matcher;

    /** The entries inserted into `projection_nodes_before_matcher`, in the order of insertion, so that a speculative
      * expansion can remove the entries it added without copying the whole set, see `markProjectionNodeBeforeMatcher`.
      */
    std::vector<const IQueryTreeNode *> projection_nodes_before_matcher_insertions;

    void markProjectionNodeBeforeMatcher(const IQueryTreeNode * node);

    /// Remember the names a matcher expanded in advance gave to its nodes, see `projection_names_of_expanded_matcher_nodes`.
    void recordProjectionNamesOfExpandedMatcherNodes(const QueryTreeNodes & matched_nodes, ProjectionNames & matched_names);

    void rollbackProjectionNodesBeforeMatcher(size_t insertions_size);

    /** The query whose projection matchers are expanded for the first time under `group_by_use_nulls`
      * while nothing depends on the expressions produced by their `APPLY` and `REPLACE` transformers, see `resolveQuery`.
      * It is set only for the projection items that no positional argument of GROUP BY may refer to, see `expandProjectionMatchers`.
      * The GROUP BY keys are not known yet, so `resolveMatcher` does not resolve these expressions: they are resolved
      * in the second expansion, against the Nullable keys. Only the `REPLACE` mappings are registered.
      */
    const IQueryTreeNode * query_with_deferred_transformer_expressions = nullptr;

    /** The queries whose expressions are resolved only to know their results, and whose matchers have already registered
      * their `REPLACE` mappings in the other clauses of these queries. `resolveMatcher` does not register them again for
      * these queries. The matchers of the subqueries inside such an expression register their mappings in their own
      * clauses as usual. See `resolveMatcher`.
      */
    std::vector<const IQueryTreeNode *> queries_with_suppressed_replace_mappings_registration;

    /** The definitions of the named windows, as of the time the window function referencing them is passed by `expandProjectionMatchers`.
      * The key is the window node of the function, see `expandMatchersInsideProjectionExpression` and `resolveWindow`.
      */
    std::unordered_map<QueryTreeNodePtr, QueryTreeNodePtr> named_window_snapshots;

    /** The definitions of all named windows, by name, as of the time a call of a lambda, as `f()` with `WITH (() -> count() OVER w) AS f`,
      * is passed by `expandProjectionMatchers`. The key is the function node of the call. The window functions in the body
      * of the lambda take these definitions when the call is resolved, see `takeLambdaCallWindowSnapshots`.
      */
    std::unordered_map<QueryTreeNodePtr, std::shared_ptr<const NamedWindowSnapshotsByName>> lambda_call_window_snapshots;

    /** The snapshots of all named windows of a query, shared by the calls that are passed while the definitions do not change,
      * see `getNamedWindowSnapshots`. Any change of the definitions increments `named_windows_generation`.
      */
    struct NamedWindowSnapshotsCache
    {
        QueryTreeNodePtr query_node;
        size_t generation = 0;
        std::shared_ptr<const NamedWindowSnapshotsByName> snapshots;
    };
    NamedWindowSnapshotsCache named_window_snapshots_cache;
    size_t named_windows_generation = 0;

    /** The results of the `APPLY` and `REPLACE` transformers of a matcher, resolved as the arguments of an aggregate function,
      * where the GROUP BY keys keep their types under `group_by_use_nulls`. The key is the result resolved in the usual way,
      * with the Nullable GROUP BY keys. In `SELECT * APPLY toInt64 APPLY (x -> tuple(sum(x), x))` the argument of `sum` is
      * `toInt64(number)` with the original `number`, and the second element of the tuple is `toInt64(number)` with the Nullable one.
      * See `resolveMatcher` and `resolveExpressionNode`.
      */
    std::unordered_map<QueryTreeNodePtr, QueryTreeNodePtr> transformer_results_before_aggregation;

    /** The results of the `APPLY` and `REPLACE` transformers of a matcher that cannot be resolved as the arguments
      * of an aggregate function, with the error. It is reported only if an aggregate function takes such a result.
      * See `transformer_results_before_aggregation`.
      */
    std::unordered_map<QueryTreeNodePtr, std::exception_ptr> transformer_results_failed_before_aggregation;

    /** The `REPLACE` transformer mappings of the matchers resolved between the first and the second expansion of
      * the projection matchers under `group_by_use_nulls` (in `WHERE`, `GROUP BY`, etc.), which rewrote the `WINDOW` clause.
      * The clause is restored to its state before the first expansion, so they are replayed on it, see `resolveQuery`.
      */
    std::unordered_map<const IQueryTreeNode *, std::vector<std::unordered_map<std::string, QueryTreeNodePtr>>> window_rewrites_to_replay;

    std::unordered_map<IQueryTreeNode *, QueryTreeNodePtr> cte_copy_to_original_map;

    struct ReplacedTableStorage
    {
        StoragePtr replacement;
        StoragePtr storage;
        StorageSnapshotPtr storage_snapshot;
        QueryTreeNodePtr query_node;
    };
    std::vector<ReplacedTableStorage> replaced_table_storages;

    [[nodiscard]] const ReplacedTableStorage * findReplacedTableStorage(const StoragePtr & replacement) const;

    /** The name of the view a table expression was inlined from, see `inlineViewSubqueryIfNeeded`.
      * An inlined view keeps behaving as a table expression with that name, exactly as it does without
      * inlining: `v.c` and `db.v.c` address it, `SELECT *` qualifies its columns with it when they need
      * qualification, it may repeat in a `FROM` section, an alias of its own does not take the name away,
      * and it needs no alias where a subquery does. The name is qualifier metadata, not an alias: a user
      * alias is unique in the `FROM` section, a table name is not.
      */
    std::unordered_map<const IQueryTreeNode *, StorageID> table_expression_to_inlined_view_name;

    const StorageID * getInlinedViewName(const IQueryTreeNode * table_expression_node) const
    {
        auto it = table_expression_to_inlined_view_name.find(table_expression_node);
        return it == table_expression_to_inlined_view_name.end() ? nullptr : &it->second;
    }

    /// Function name to user defined lambda map
    std::unordered_map<std::string, QueryTreeNodePtr> function_name_to_user_defined_lambda;

    /// Array join expressions counter
    size_t array_join_expressions_counter = 1;

    /// Subquery counter
    size_t subquery_counter = 1;

    /// Global expression node to projection name map
    std::unordered_map<QueryTreeNodePtr, ProjectionName> node_to_projection_name;

    /** The projection names of the nodes produced by the projection matchers expanded in advance under `group_by_use_nulls`,
      * as `p_c` for `COLUMNS('c') APPLY (x -> toString(x), 'p_')`. Resolving such a node again gives its natural name,
      * so `resolveProjectionExpressionNodeList` takes the name the matcher gave it, as without `group_by_use_nulls`.
      * See `expandProjectionMatchers`.
      */
    std::unordered_map<QueryTreeNodePtr, ProjectionName> projection_names_of_expanded_matcher_nodes;

    IdentifierResolver identifier_resolver; // (ctes_in_resolve_process, node_to_projection_name);

    /// Global resolve expression node to projection names map
    std::unordered_map<QueryTreeNodePtr, ProjectionNames> resolved_expressions;

    /// Global resolve expression node to tree size
    std::unordered_map<QueryTreeNodePtr, size_t> node_to_tree_size;

    /// The number of nodes in all the copies of lambdas made by the analysis, including the copies that were dropped
    size_t lambda_copies_tree_size = 0;

    /// Global scalar subquery to scalar value map
    std::unordered_map<QueryTreeNodePtrWithHash, Block> scalar_subquery_to_scalar_value_local;
    std::unordered_map<QueryTreeNodePtrWithHash, Block> scalar_subquery_to_scalar_value_global;
    std::unordered_map<QueryTreeNodePtrWithHash, Block> scalar_subquery_to_scalar_value_type_only;

    std::unordered_map<QueryTreeNodePtr, IdentifierResolveScope> node_to_scope_map;

    /// Deduplicates the built `FunctionBase` for non-deterministic functions (e.g. `randConstant`)
    /// by tree hash, so syntactically-identical calls fold to the same constant. For server constants
    /// the key also holds `Context::isDistributed` of the scope, because their bases capture it.
    /// See `resolveFunction`.
    std::map<std::pair<IQueryTreeNode::Hash, bool>, FunctionBasePtr> functions_cache;

    const bool only_analyze;

    /// @sa the constructor.
    const std::optional<Names> identifier_typo_hint_columns;

    /// @sa the constructor.
    const NamesAndTypesList * const typo_correction_columns;

    /// Not passed to the analyzers of inlined views and their row policies: those queries are not printed from a resolved tree.
    const bool positional_arguments_already_resolved;

    /// The view source that the interpreter swaps into the query tree after the analysis.
    const StoragePtr replaced_storage;
    /// See `SelectQueryOptions`. Not passed to the analyzers of inlined views: the inner query of a view reads the table itself.
    const bool view_source_in_subqueries;
    /// False for stored SQL: table names in it are read as written.
    const bool allow_compound_table_identifier_qualification;

    /// True while resolving a cloned AND/OR expression to infer its real result type and detect
    /// semantic carriers. Scalar subqueries are analyzed without execution, and the regular early
    /// short-circuit hook is disabled to avoid recursion.
    bool early_short_circuit_type_inference_in_process = false;

    /// Set during early short-circuit type inference when a scalar subquery needs runtime
    /// cardinality or value information. The optimization must then fall back to normal analysis.
    bool early_short_circuit_type_inference_failed = false;

    /// True while arguments of a table function are resolved. Table functions are resolved
    /// into storages even in only-analyze mode (the storage is required to infer the query
    /// header), so scalar subqueries in their arguments must be executed for real instead of
    /// being replaced with type-only placeholders. See evaluateScalarSubqueryIfNeeded.
    bool table_function_arguments_in_resolve_process = false;

    /// True while a parameterized view argument value is resolved: a scalar subquery there must
    /// fold to a literal, not a `__getScalar` reference. See `evaluateScalarSubqueryIfNeeded`.
    bool parameterized_view_arguments_in_resolve_process = false;

    /// The working table and the `<cte_name>_settled` table of each `USING KEY` recursive CTE whose
    /// recursive members are being resolved, with the name of the table. A scalar subquery or `EXISTS`
    /// is evaluated once during analysis, while these tables are still empty, so reading them there
    /// would silently fold a wrong constant instead of reading the state of each iteration.
    /// See `evaluateScalarSubqueryIfNeeded`.
    std::vector<std::pair<StoragePtr, String>> keyed_recursive_cte_tables_in_resolve_process;
};

}
