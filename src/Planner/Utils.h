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

/// Dump query plan
String dumpQueryPlan(const QueryPlan & query_plan);

/// Dump query plan result pipeline
String dumpQueryPipeline(const QueryPlan & query_plan);

/// Build common header for UNION query
Block buildCommonHeaderForUnion(const SharedHeaders & queries_headers, SelectUnionMode union_mode, bool use_variant_as_common_type);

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

/// A filter of `additional_table_filters` names tables, dictionaries and the current database relative to
/// `Context::getDatabaseOfAdditionalTableFilters`, which differs from the current database of `context` when a default
/// of a table reads other tables (`DEFAULT x IN table`) on behalf of a reader in another database. Return the context
/// to analyze such a filter with, with the database and the settings of the reader (`Context::getAdditionalTableFiltersScope`),
/// so that the filter means the same as for the reader, while the default itself is resolved in the database of its table
/// and with the settings of the storage.
ContextPtr getContextForAdditionalTableFilter(const ContextPtr & context);

/// Throw `NOT_IMPLEMENTED` if `context` has `additional_table_filters` that refer to a database other than its current
/// one (see `getContextForAdditionalTableFilter`): a remote server would interpret them relative to the wrong database.
void checkAdditionalTableFiltersCanBeSentToRemote(const ContextPtr & context);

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

/// Build a query plan for every set subquery in `subqueries` that is not ready and has none yet,
/// the same way `addBuildSubqueriesForSetsStepIfNeeded` does, so that a `CreatingSet` step or
/// `FutureSetFromSubquery::buildSetInplace` can fill it. The same ordering requirement as for
/// `buildPreparedSetsInplace` below applies.
void planPreparedSetSubqueries(const PreparedSets::Subqueries & subqueries, const ContextPtr & context);

/// Return the set subqueries registered in `planner_context` that `actions` refer to. `collectSets`
/// registers every set of the expression tree, including the ones the built actions do not use, for
/// example in a branch removed by constant folding. Like `addBuildSubqueriesForSetsStepIfNeeded`, only
/// the sets the actions use should be built, so that an unused set does not read its table.
PreparedSets::Subqueries getSubqueriesUsedByActions(const PlannerContextPtr & planner_context, const ActionsDAG & actions);

/// Whether `actions` refer to a set registered in `planner_context` that lives in a table (`ENGINE = Set`).
/// Such a set is ready, but evaluating the actions reads the table. A set in a branch removed by constant
/// folding is registered too, but is not used, so it does not count.
bool actionsUseSetsFromStorage(const PlannerContextPtr & planner_context, const ActionsDAG & actions);

/// Build and fill the deferred sets `subqueries`, normally the result of `getSubqueriesUsedByActions`.
///
/// Deferred sets - the right-hand side of an `IN` that is a subquery, a table or a table function -
/// are normally built by a `CreatingSet` step that the planner puts in front of the query plan. An
/// expression evaluated outside a query plan (a column `DEFAULT` applied to an insert block, for
/// example) has no such step, so its sets would stay unfilled and `IN` would report "Not-ready Set
/// is passed as the second argument". Run their subqueries right away instead.
///
/// Call this only once the actions over the expression are built. Planning a set subquery assigns
/// unique aliases to the table expressions it reads, and that table expression node is the very
/// `IN` right-hand side whose tree hash the set is keyed by, so a later `PlannerActionsVisitor`
/// lookup would compute a different key and fail with "No set is registered for key". The regular
/// planner path (`addBuildSubqueriesForSetsStepIfNeeded`) observes the same order.
void buildPreparedSetsInplace(const PreparedSets::Subqueries & subqueries, const ContextPtr & context);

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
