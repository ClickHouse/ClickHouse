#pragma once

#include <functional>
#include <optional>
#include <unordered_map>
#include <unordered_set>
#include <Analyzer/TableNode.h>
#include <Interpreters/Context_fwd.h>
#include <Analyzer/HashUtils.h>
#include <Analyzer/IQueryTreeNode.h>
#include <Analyzer/Resolve/IdentifierLookup.h>
#include <Analyzer/Resolve/IdentifierResolver.h>

#include <Common/VectorWithMemoryTracking.h>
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

/// Resolves the argument of a lambda with the index and returns it.
using ExpressionArgumentResolver = std::function<QueryTreeNodePtr(size_t argument_index)>;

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

    void expandOrderByAll(QueryNode & query_tree_node_typed, const Settings & settings);

    static void expandLimitByAll(QueryNode & query_tree_node_typed);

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

    static GetColumnsOptions buildGetColumnsOptions(QueryTreeNodePtr & matcher_node, const ContextPtr & context);

    using QueryTreeNodesWithNames = std::vector<std::pair<QueryTreeNodePtr, std::string>>;

    QueryTreeNodesWithNames getMatchedColumnNodesWithNames(const QueryTreeNodePtr & matcher_node,
        const TableExpressionNodePtr & table_expression_node,
        const NamesAndTypes & matched_columns,
        IdentifierResolveScope & scope);

    void updateMatchedColumnsFromJoinUsing(QueryTreeNodesWithNames & result_matched_column_nodes_with_names, bool is_qualified_matcher, const Identifier & matched_qualified_identifier, IdentifierResolveScope & scope);

    QueryTreeNodesWithNames resolveQualifiedMatcher(QueryTreeNodePtr & matcher_node, IdentifierResolveScope & scope);

    /// If `only_column_identifier` is set, a list-form `COLUMNS` matcher resolves only the identifier with this index.
    QueryTreeNodesWithNames resolveUnqualifiedMatcher(
        QueryTreeNodePtr & matcher_node, IdentifierResolveScope & scope, std::optional<size_t> only_column_identifier = {});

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

    ProjectionNames resolveColumnTransformer(
        const QueryTreeNodePtr & transformer,
        const String & column_name,
        QueryTreeNodePtr & node,
        IdentifierResolveScope & scope,
        ExpressionArgumentResolver resolve_node_before_aggregation = {},
        const QueryTreeNodePtr & lambda_expression_with_aliases = {});

    ProjectionNames resolveMatcher(QueryTreeNodePtr & matcher_node, IdentifierResolveScope & scope);

    ProjectionName resolveWindow(QueryTreeNodePtr & window_node, IdentifierResolveScope & scope);

    /// If `expression_with_aliases` is set, the aliases of the lambda are collected from it instead of the body.
    ProjectionNames resolveLambda(const QueryTreeNodePtr & lambda_node,
        const QueryTreeNodePtr & lambda_node_to_resolve,
        const QueryTreeNodes & lambda_arguments,
        IdentifierResolveScope & scope,
        const QueryTreeNodePtr & expression_with_aliases = {});

    /// Count the nodes of a copy of a lambda and `created_nodes` new nodes against `max_expanded_ast_elements` of the whole query,
    /// and check the memory limit
    void countLambdaCopy(const QueryTreeNodePtr & node, IdentifierResolveScope & scope, size_t created_nodes = 0);

    struct ArgumentsAsWritten;

    static std::shared_ptr<ArgumentsAsWritten> keepArgumentsAsWritten(const FunctionNode & function_node);

    void setExpressionArgumentResolver(
        IdentifierResolveScope & lambda_scope,
        const ExpressionArgumentResolver * resolve_argument_before_aggregation,
        const std::shared_ptr<ArgumentsAsWritten> & arguments_as_written,
        IdentifierResolveScope & scope,
        bool allow_niladic_functions);

    static void replaceArgumentsWithResolvedBeforeAggregation(
        FunctionNode & function_node, const ExpressionArgumentResolver & resolve_argument_before_aggregation);

    std::optional<ProjectionNames> tryResolveLogicalFunctionWithEarlyShortCircuit(
        QueryTreeNodePtr & node, const String & function_name, IdentifierResolveScope & scope, bool allow_niladic_functions);

    QueryTreeNodePtr tryResolveExpressionArgumentBeforeAggregation(
        const IdentifierLookup & identifier_lookup, IdentifierResolveScope & lambda_scope, const IdentifierResolveScope & scope_of_use);

    static void convertGroupByKeyToNullableAfterAggregation(QueryTreeNodePtr & node, IdentifierResolveScope & scope);

    void resolveColumnExpression(ColumnNode & column_node, IdentifierResolveScope & scope);

    /// `resolve_argument_before_aggregation` is for the arguments that are already resolved, as they are after the aggregation.
    ProjectionNames resolveFunction(
        QueryTreeNodePtr & function_node,
        IdentifierResolveScope & scope,
        bool allow_niladic_functions = true,
        const ExpressionArgumentResolver * resolve_argument_before_aggregation = nullptr);

    ProjectionNames resolveExpressionNode(
        QueryTreeNodePtr & node,
        IdentifierResolveScope & scope,
        bool allow_lambda_expression,
        bool allow_table_expression,
        bool ignore_alias = false,
        bool allow_niladic_functions = true,
        bool is_top_level_projection = false);

    /// `expanded_sizes` gets, for every node of the list, the number of nodes it is resolved into.
    /// `matched_columns` gets, for every node of the list, what `resolveMatcher` records if the node is a matcher, see `matched_column_of_matcher_nodes`.
    ProjectionNames resolveExpressionNodeList(
        QueryTreeNodePtr & node_list,
        IdentifierResolveScope & scope,
        bool allow_lambda_expression,
        bool allow_table_expression,
        bool allow_niladic_functions = true,
        bool is_top_level_projection = false,
        VectorWithMemoryTracking<size_t> * expanded_sizes = nullptr,
        VectorWithMemoryTracking<VectorWithMemoryTracking<size_t>> * matched_columns = nullptr);

    ProjectionNames resolveSortNodeList(QueryTreeNodePtr & sort_node_list, IdentifierResolveScope & scope);

    void validateSortingKeyType(const DataTypePtr & sorting_key_type, const IdentifierResolveScope & scope) const;

    void registerNullableGroupByKeys(const QueryTreeNodes & group_by_keys, IdentifierResolveScope & scope);

    void resolveGroupByNode(QueryNode & query_node_typed, IdentifierResolveScope & scope, bool validate_key_types);

    void validateGroupByKeyType(const DataTypePtr & group_by_key_type, const IdentifierResolveScope & scope) const;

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

    /** A matcher that is an argument of a lambda is resolved into several arguments of the lambda. With `group_by_use_nulls`,
      * an argument can be resolved again, as it is before the aggregation, see `tryResolveExpressionArgumentBeforeAggregation`.
      * Then only the matched column that the argument is made of is resolved: the other columns can be valid only after
      * the aggregation.
      *
      * If set, the next `resolveMatcher` records here, for every node the matcher is resolved into, the index of the matched
      * column that the node is made of.
      */
    VectorWithMemoryTracking<size_t> * matched_column_of_matcher_nodes = nullptr;
    /// What the next `resolveMatcher` resolves instead of all the matched columns.
    struct MatchedNodeToResolve
    {
        /// Only the nodes made of the matched column with this index are resolved.
        size_t column = 0;
        /// The column is resolved into `nodes_count` nodes, and only the one with this index among them is needed.
        size_t node = 0;
        size_t nodes_count = 0;
        /// Set by `resolveMatcher` if only the needed node is resolved, not all the nodes made of the column.
        bool only_needed_node_is_resolved = false;
    };

    /// If set, the next `resolveMatcher` resolves only what is described here.
    MatchedNodeToResolve * matched_node_to_resolve = nullptr;

    /// The transformer that makes only the needed node of a matched column, see `MatchedNodeToResolve`, or the transformer itself.
    /// If it is a lambda whose body is narrowed to the needed node, `lambda_expression_with_aliases` is set to its whole body,
    /// from which the aliases of the lambda are collected, see `resolveLambda`.
    QueryTreeNodePtr tryGetTransformerOfNeededNode(
        const QueryTreeNodePtr & transformer,
        const String & column_name,
        bool is_last_transformer,
        MatchedNodeToResolve * node_to_resolve,
        QueryTreeNodePtr & lambda_expression_with_aliases,
        IdentifierResolveScope & scope);

    /// Whether the function is replaced with the body of a lambda: of a lambda with this name in the scope,
    /// or of a SQL user defined function, as `resolveFunction` does.
    bool isLambdaCall(const FunctionNode & function_node, IdentifierResolveScope & scope);

    /// Whether the name is the name of a lambda in the scope (an alias or an argument of an enclosing lambda),
    /// or of a SQL user defined function.
    bool isLambdaName(const std::string & name, IdentifierResolveScope & scope);

    /** Whether the column transformer makes its result without its input, the matched column: `REPLACE`, which is applied
      * to the column, or `APPLY` of a lambda that does not use its argument. False if it is not known.
      */
    bool columnTransformerDiscardsColumn(const QueryTreeNodePtr & transformer, IdentifierResolveScope & scope);

    /** `untuple(tuple(e_1, ..., e_n))` is resolved into the nodes of `e_1`, ..., `e_n`. Returns the element `e_k` as it is written,
      * or nullptr if the expression is not such a call, or its nodes may not correspond to the elements one to one.
      */
    QueryTreeNodePtr tryGetUntupledElementAsWritten(
        const QueryTreeNodePtr & expression, size_t element_index, size_t expanded_size, IdentifierResolveScope & scope);

    /** `t.*`, where `t` is an alias of `tuple(e_1, ..., e_n)`, is resolved into the nodes of `e_1`, ..., `e_n`. Returns the element
      * `e_k` as it is written, or nullptr if the matcher is not such a matcher, or its nodes may not correspond to the elements one to one.
      */
    QueryTreeNodePtr tryGetQualifiedMatcherElementAsWritten(const MatcherNode & matcher_node, size_t element_index, IdentifierResolveScope & scope);

    /// Whether the expression as it is written is certainly resolved into exactly one node: it is not a matcher,
    /// `untuple`, a call of a lambda, or an alias of any of them.
    bool isResolvedIntoOneNode(const QueryTreeNodePtr & expression, IdentifierResolveScope & scope);

    /// Global expression node to projection name map
    std::unordered_map<QueryTreeNodePtr, ProjectionName> node_to_projection_name;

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
