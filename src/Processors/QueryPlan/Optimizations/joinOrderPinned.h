#pragma once

#include <Processors/QueryPlan/Optimizations/joinOrderCommon.h>
#include <Processors/QueryPlan/QueryPlan.h>

namespace DB
{

/// A join order given by the query parameter `_internal_join_order` instead of the search, so the order of a query can
/// be forced without a change of its text.
///
/// The value has one order for each join graph to force, separated by `;` or a new line, in the notation of the
/// `Join` line of `EXPLAIN`: `R0 ⋈ (partsupp ⋈ part ⋈ (supplier ⋈ (nation ⋈ region)))`. A join is left-associative,
/// parentheses group, and the left operand is the left (probe) side. Any join symbol of `EXPLAIN` (`⋈`, `⟕`, `×`,
/// ...) separates the operands: the kind of each join comes from the query, not from the symbol. A relation is named
/// as in `EXPLAIN`, by its table name or `R<n>`; an estimate in square brackets after a name (`part[132000]`) is
/// ignored, so a line of `EXPLAIN` can be copied as it is. An order applies to the graph whose relations it names,
/// all of them, each once.
///
/// Returns null when the parameter has no order for this graph. Throws `BAD_ARGUMENTS` when the order cannot be built:
/// a graph whose relation names repeat, a graph that needs the conflict detector (some outer, semi or anti joins), a
/// or a join that the kinds of the query forbid in this order. Two operands without a join condition between them become
/// a cross join.
DPJoinEntryPtr tryBuildPinnedJoinOrder(QueryGraph & query_graph);

/// Replaces the estimates of the relations of the graph with the ones in the `relations` of the query parameter
/// `_internal_cascades_statistics` (`StatisticsBundle.h`) for a graph with the same relation names, so the join order
/// search and the decisions after it see the estimates of the service that exported them.
/// `relation_hashes` are `relationContentHash` of the relations: an estimate with a hash applies to the relation with
/// that hash, one without a hash to a relation of its name.
void applyImportedRelationStatistics(QueryGraph & query_graph, const VectorWithMemoryTracking<UInt64> & relation_hashes);

/// A hash of the content of the steps of the plan of a relation, the same in every planning of the query.
UInt64 relationContentHash(const QueryPlan::Node & node);

}
