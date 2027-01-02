#pragma once

#include <Core/Block_fwd.h>
#include <Core/SortDescription.h>

#include <Parsers/IAST_fwd.h>
#include <Parsers/SelectUnionMode.h>

#include <Interpreters/SelectQueryOptions.h>
#include <Interpreters/ActionsDAG.h>

#include <Analyzer/HashUtils.h>
#include <Analyzer/IQueryTreeNode.h>

#include <Processors/QueryPlan/QueryPlan.h>

#include <QueryPipeline/StreamLocalLimits.h>

#include <Planner/PlannerContext.h>
#include <Planner/PlannerCorrelatedSubqueries.h>

#include <Storages/SelectQueryInfo.h>

#include <Interpreters/WindowDescription.h>
#include <Common/VectorWithMemoryTracking.h>

namespace DB
{

class ColumnsDescription;
class UnionNode;

/// Dump query plan
String dumpQueryPlan(const QueryPlan & query_plan);

/// Dump query plan result pipeline
String dumpQueryPipeline(const QueryPlan & query_plan);

/// Build common header for UNION query.
/// The common types are the ones that the analyzer declared for `union_node`, or are computed from the headers without it.
Block buildCommonHeaderForUnion(
    const SharedHeaders & queries_headers,
    SelectUnionMode union_mode,
    bool use_variant_as_common_type,
    const UnionNode * union_node = nullptr);

/// Add converting to common header actions if needed for each plan
void addConvertingToCommonHeaderActionsIfNeeded(
    VectorWithMemoryTracking<std::unique_ptr<QueryPlan>> & query_plans,
    const Block & union_common_header,
    SharedHeaders & query_plans_headers,
    ContextPtr context);

/// Convert query node to ASTSelectQuery
ASTPtr queryNodeToSelectQuery(const QueryTreeNodePtr & query_node, bool set_subquery_cte_name = true);

/// Convert query node to ASTSelectQuery for distributed processing
ASTPtr queryNodeToDistributedSelectQuery(const QueryTreeNodePtr & query_node);

/// Build context for subquery execution
ContextPtr buildSubqueryContext(const ContextPtr & context);

/// Build limits for storage
StorageLimits buildStorageLimits(const Context & context, const SelectQueryOptions & options);

/** Convert query tree expression node into actions dag.
  * Inputs are not used for actions dag outputs.
  * Only root query tree expression node is used as actions dag output.
  */
std::pair<ActionsDAG, CorrelatedSubtrees> buildActionsDAGFromExpressionNode(
    const QueryTreeNodePtr & expression_node,
    const ColumnsWithTypeAndName & input_columns,
    const PlannerContextPtr & planner_context,
    const ColumnNodePtrWithLocalHashSet & correlated_columns_set,
    bool use_column_identifier_as_action_node_name = true);

/// Returns true if prefix sort description is prefix of full sort descriptor, false otherwise
bool sortDescriptionIsPrefix(const SortDescription & prefix, const SortDescription & full);

/// Returns true if query node JOIN TREE contains ARRAY JOIN node, false otherwise
bool queryHasArrayJoinInJoinTree(const QueryTreeNodePtr & query_node);

/// Returns true if any query tree children have WITH TOTALS, false otherwise.
bool queryTreeHasWithTotalsInAnySubqueryInJoinTree(const IQueryTreeNode * node);

/** Returns true if query node JOIN TREE contains QUERY node with WITH TOTALS, false otherwise.
  * Function is applied recursively to subqueries in JOIN TREE.
  */
bool queryHasWithTotalsInAnySubqueryInJoinTree(const QueryTreeNodePtr & query_node);

/// Returns `and` function node that has condition nodes as its arguments
QueryTreeNodePtr mergeConditionNodes(const QueryTreeNodes & condition_nodes, const ContextPtr & context);

/// Replace table expressions from query JOIN TREE with dummy tables
using ResultReplacementMap = std::unordered_map<QueryTreeNodePtr, QueryTreeNodePtr>;
QueryTreeNodePtr replaceTableExpressionsWithDummyTables(
    const QueryTreeNodePtr & query_node,
    const TableExpressionNodes & table_nodes,
    const ContextPtr & context,
    ResultReplacementMap * result_replacement_map = nullptr);

SelectQueryInfo buildSelectQueryInfo(const QueryTreeNodePtr & query_tree, const PlannerContextPtr & planner_context);

/// Names of `table_expression` columns referenced from `node`, with ALIAS columns under their own name:
/// their expressions are not entered, because a grant on the alias name is sufficient to use it.
NameSet collectReferencedColumnNames(const QueryTreeNodePtr & node, const QueryTreeNodePtr & table_expression);

/// Names of the columns and subcolumns of a table that the current user can read with `SELECT`, for a trivial query like
/// `SELECT count() FROM table`, which is allowed if at least one of them is readable. Besides the columns, it includes
/// subcolumns with a grant on their exact name, on the table itself or on a table of its `Alias` chain (`storage` may be
/// null). Each name is checked like a query that reads it, on the table and on every hop of the `Alias` chain.
NameSet getColumnsSelectableByTrivialQuery(
    const StoragePtr & storage,
    const StorageID & storage_id,
    const ColumnsDescription & columns,
    const ContextPtr & query_context);

/// Check if current user has privileges to SELECT columns from table
/// Throws an exception if access to any column from `column_names` is not granted
/// If `column_names` is empty, check access to any columns and return names of accessible columns
NameSet checkAccessRights(
    const StoragePtr & storage,
    const StorageID & storage_id,
    const StorageSnapshotPtr & storage_snapshot,
    const Names & column_names,
    const ContextPtr & query_context);

/// Build and resolve a filter against the table expression; `check_access_rights` checks column-level SELECT for the columns it reads.
/// `view_source_in_subqueries`: see `SelectQueryOptions`.
/// `allow_compound_table_identifier_qualification = false` is for stored filters such as row policies.
QueryTreeNodePtr buildFilterQueryTree(ASTPtr filter_expression,
        const TableExpressionNodePtr & table_expression,
        const ContextPtr & query_context,
        bool view_source_in_subqueries,
        bool check_access_rights = false,
        bool allow_compound_table_identifier_qualification = true);

/// Build filter for specific table_expression
/// `check_access_rights`: check column-level SELECT for the columns the filter reads (for user-supplied filters).
FilterDAGInfo buildFilterInfo(ASTPtr filter_expression,
        const TableExpressionNodePtr & table_expression,
        PlannerContextPtr & planner_context,
        NameSet table_expression_required_names_without_filter = {},
        bool check_access_rights = false);

FilterDAGInfo buildFilterInfo(QueryTreeNodePtr filter_query_tree,
        const TableExpressionNodePtr & table_expression,
        PlannerContextPtr & planner_context,
        NameSet table_expression_required_names_without_filter = {});

ASTPtr parseAdditionalResultFilter(const Settings & settings);

/// Whether the `LATERAL` subquery contains a function whose value may differ between two evaluations
/// within one query (`rand`, `generateUUIDv4`, `rowNumberInAllBlocks`, ...). Decorrelation evaluates the
/// subquery once per distinct value of the correlated columns, not once per outer row, so two outer rows
/// with the same correlated values would share one result. Unlike `containsNonDeterministicFunction`, this
/// uses `isDeterministicInScopeOfQuery`, so `now` and server constants such as `hostName` are accepted.
/// Table functions that generate random rows (`generateRandom`, `fuzzJSON`, `fuzzQuery`) count as well, and
/// so do tables with their engines (`GenerateRandom`, `FuzzQuery`, `FuzzJSON`) and script-backed reads
/// (the `executable` table function, `Executable` and `ExecutablePool` tables).
bool containsFunctionVolatileInScopeOfQuery(const QueryTreeNodePtr & node);

/// AST-level counterpart of `containsFunctionVolatileInScopeOfQuery`, for filters that are not part of the
/// query tree. A function that is not found in `FunctionFactory` is treated as volatile (fail-close).
bool astContainsFunctionVolatileInScopeOfQuery(const ASTPtr & ast, const ContextPtr & context);

/// Make the outputs of a filter DAG over `header` the columns of `header` in their order, followed by
/// `filter_node` unless it is itself one of them, so that `FilterStep` keeps the header as it is. A filter
/// DAG has inputs only for the columns its expression references, in first-use order, and `FilterStep`
/// puts the DAG outputs first and the untouched columns after them: `c > a` over [a, b, c] would give
/// [c, a, b]. A computed filter is renamed if a column of `header` has the same name. Sets
/// `filter_column_name` to the name of the filter column to pass to `FilterStep`.
/// Returns whether the filter column has to be removed after filtering.
bool makeFilterKeepHeader(ActionsDAG & dag, const Block & header, const ActionsDAG::Node * filter_node, String & filter_column_name);

using UsefulSets = std::unordered_set<FutureSetPtr>;
void appendSetsFromActionsDAG(const ActionsDAG & dag, UsefulSets & useful_sets);

ActionsDAG::NodeRawConstPtrs getConjunctsList(ActionsDAG::Node * predicate);

/// Remove query plan steps that don't affect the number of rows in the result.
/// Returns true if the query always returns at least 1 row.
/// `is_correlated` means the remaining plan is decorrelated rather than executed as is.
bool optimizePlanForExists(QueryPlan & query_plan, bool is_correlated);

/// Create ExpressionStep that projects only used columns
QueryPlanStepPtr projectOnlyUsedColumns(
    const SharedHeader & stream_header,
    const ColumnIdentifiers & used_column_identifiers);

}
