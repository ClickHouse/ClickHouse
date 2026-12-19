#pragma once
#include <Common/ListWithMemoryTracking.h>
#include <memory>

namespace DB
{

class ITableExpressionNode;
class QueryNode;
struct StorageID;
class TableNode;
class UnionNode;

class IQueryTreeNode;
using QueryTreeNodePtr = std::shared_ptr<IQueryTreeNode>;

struct SelectQueryOptions;

/// Find a query which can be executed with parallel replicas up to WithMergableStage.
/// Returned query will always contain some (>1) subqueries, possibly with joins.
const QueryNode * findQueryForParallelReplicas(const QueryTreeNodePtr & query_tree_node, const SelectQueryOptions & select_query_options);

/// Find a table from which we should read on follower replica. It's the left-most table within all JOINs and UNIONs.
/// It's either a table, or a table function that denotes the same source on every replica (`ITableFunction::getParallelReplicasReadID`).
const ITableExpressionNode * findTableForParallelReplicas(const QueryTreeNodePtr & query_tree_node, const SelectQueryOptions & select_query_options);

/// The table each replica is asked about before it joins the read (`RemoteQueryExecutor::main_table`).
///
/// This is the storage the expression resolved to, including for a table function that only references
/// another table. It is tempting to use the referenced table instead, since a hidden inner table is named
/// after a UUID the initiator assigned and a replica that assigned a different one cannot answer about it -
/// but the probe is also what applies `max_replica_delay_for_distributed_queries`, and only a
/// `ReplicatedMergeTree` reports a delay. Naming the outer `TimeSeries` table would make every replica
/// answer "not replicated", i.e. always up to date, and quietly drop the staleness check. Answering about a
/// table a replica may not have costs parallelism; skipping the check costs correctness.
StorageID getStorageIDForParallelReplicas(const ITableExpressionNode & table_expression_node);

class IStorage;
using StoragePtr = std::shared_ptr<IStorage>;
class Context;
using ContextPtr = std::shared_ptr<const Context>;

class TableFunctionNode;

/// Whether the query or any of its subqueries sets `additional_table_filters`.
bool queryTreeSetsAdditionalTableFilters(const IQueryTreeNode * query_tree_node);

/// Whether a read through this table function may be the coordinated read: it denotes the same source on
/// every replica (`ITableFunction::getParallelReplicasReadID`) and the query sent to the replicas sets no
/// `additional_table_filters`, which a replica would resolve against its own current database. The
/// storage it resolved to still has to be eligible on its own.
bool tableFunctionCanDriveParallelReplicasRead(const TableFunctionNode & table_function_node, bool query_sets_additional_table_filters);

/// Check whether a resolved storage is eligible for parallel replicas (MergeTree, replication, no FINAL).
bool isTableNodeEligibleForParallelReplicas(const TableNode & table_node, const StoragePtr & storage, const ContextPtr & context);

/// A table or table function that reads a table a non-APPEND refreshable materialized view replaces on every refresh, directly
/// (by the name recorded at resolution, since the refresh renames the replaced table) or behind an `Alias` or a materialized view.
bool isRefreshableMaterializedViewSwapTarget(const IQueryTreeNode & table_expression, const ContextPtr & context);

/// Same, resolving a View / MaterializedView storage to the table that would actually be read.
bool canUseTableForParallelReplicas(const TableNode & table_node, const ContextPtr & context);

/// Whether concatenating the results of the query run by each replica on its share of the rows gives the result
/// of the query: it does not aggregate, number, sort, deduplicate, limit or skip rows.
bool canRunQueryOnEachReplicaShare(const QueryNode & query_node);

/// Find a UNION node whose every child query reads from a table eligible for parallel replicas.
/// Used for views with UNION ALL where each branch reads from a separate MergeTree table.
const UnionNode * findTableUnionForParallelReplicas(const QueryTreeNodePtr & query_tree_node, const SelectQueryOptions & select_query_options);

/// Can parallel replicas read anything at all for this query, given these settings?
///
/// A conservative, plan-free approximation of the eligibility rules the planner applies: it walks the
/// query tree and never builds a query plan, so it is cheap enough to run before deciding to plan the
/// query a second time. It is meant to be used as a sound negative - `false` means the planner would
/// certainly not produce a read from the other replicas, while `true` only means it might.
///
/// `query_tree_node` must be the root of a query tree, that is a `QueryNode` or a `UnionNode`. The
/// negative is sound only for those: a bare table expression is reported ineligible whatever it reads.
bool canQueryPossiblyUseParallelReplicas(const QueryTreeNodePtr & query_tree_node, const ContextPtr & context);

struct JoinTreeQueryPlan;

class PlannerContext;
using PlannerContextPtr = std::shared_ptr<PlannerContext>;

struct StorageLimits;
using StorageLimitsList = ListWithMemoryTracking<StorageLimits>;

/// Execute QueryNode with parallel replicas up to WithMergableStage and return a plan.
/// This method does not check that QueryNode is valid. Ideally it should be a result of findParallelReplicasQuery.
JoinTreeQueryPlan buildQueryPlanForParallelReplicas(
    const QueryNode & query_node,
    const PlannerContextPtr & planner_context,
    std::shared_ptr<const StorageLimitsList> storage_limits);

}
