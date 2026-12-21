#pragma once

#include <Processors/QueryPlan/Optimizations/joinOrderCommon.h>
#include <Processors/QueryPlan/QueryPlan.h>

namespace DB
{

struct QueryPlanOptimizationSettings;

/// A join order given by the query parameter `_internal_join_order` instead of the search, so the order of a query can
/// be forced without a change of its text.
///
/// The value has one order per line (or separated by `;`) in the notation of the `Join` line of `EXPLAIN`, which can be
/// copied as it is: `{partsupp, supplier} ⋈ (part ⋈ (nation ⋈ region))`. A line of a bundle of `EXPLAIN cascades_choices = 3`
/// gives the orders in its `join_orders`. A join is left-associative and parentheses
/// group; any join symbol separates two operands, and the kind of each join comes from the query; an estimate in square
/// brackets after a name is ignored. Relations are named as `nameRelations` names them. An order applies to a graph when
/// a part of it has exactly the tables of the graph and keeps each relation of the graph together. The order fixes which
/// relations each join joins; the sides of each join are chosen as without an order. Two operands without a join
/// condition between them become a cross join, except in a graph with outer, semi or anti joins.
///
/// Returns null when no order applies; `JoinOrderPinsNotApplied` counts a graph whose tables an order names all the same.
/// Throws `BAD_ARGUMENTS` when an order applies but the query does not allow it: two relations with the same tables, a
/// join that the outer, semi or anti joins forbid (decided by the conflict detector of DPsub where the graph needs it), or
/// a join that leaves a condition unapplied.
DPJoinEntryPtr tryBuildPinnedJoinOrder(QueryGraph & query_graph);

/// Replaces the estimates of the relations of the graph with the ones in the `relations` of the query parameter
/// `_internal_cascades_statistics` (`StatisticsBundle.h`) with the same name and hash (`relationContentHashes`), so
/// the join order search and the decisions after it see the estimates of the service that exported them.
void applyImportedRelationStatistics(QueryGraph & query_graph, const VectorWithMemoryTracking<UInt64> & relation_hashes);

/// Names the relations of a join graph so that a join order can address each of them, the same in every planning of the
/// query: a relation without a name (a subquery without an alias) gets the tables that it reads, `{customer, date_dim}`,
/// or `R<n>` if it reads no table, and relations with the same name get their position among them, `{customer, date_dim}#2`.
void nameRelations(VectorWithMemoryTracking<RelationStats> & relation_stats, const VectorWithMemoryTracking<QueryPlan::Node *> & inputs);

/// For each relation, a hash of the content of the steps of its plan, the same in every planning of the query; they tell
/// the copies of a table or a subquery apart in a statistics bundle. Empty when no bundle is exported or imported.
VectorWithMemoryTracking<UInt64> relationContentHashes(
    const VectorWithMemoryTracking<QueryPlan::Node *> & inputs, const QueryPlanOptimizationSettings & optimization_settings);

}
