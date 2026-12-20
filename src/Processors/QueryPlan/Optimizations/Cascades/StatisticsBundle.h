#pragma once

#include <Processors/QueryPlan/Optimizations/Cascades/Group.h>
#include <Processors/QueryPlan/Optimizations/Cascades/Statistics.h>
#include <Processors/QueryPlan/Optimizations/RelationStatistics.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <base/types.h>

namespace DB
{

class Memo;
class Fingerprints;
struct CostConfig;

/// A statistics bundle names each memo group by its content identity (`Fingerprints::ofGroup`), which depends on the
/// query, the settings and the table definitions, not on the data. Tables with the same definitions but without the
/// data give the same identities, so the statistics a service derived for its groups can replace the derived ones in
/// another planning of the same query: the planning then sees what the service saw.
///
/// `EXPLAIN cascades_choices = 3` writes one bundle for each plan of the query, one JSON object per line:
///   {"version": 1, "plan": "P1.3f2a", "node_count": 8, "cost_config": {...},
///    "groups": [{"id": "<16 hex digits>", "step": "Aggregating", "imported": false, "statistics": {...}}, ...]}
/// It also has `join_orders`, the order of every join that the join order search made (for `_internal_join_order`),
/// and `relations`, the estimates that the join order search used for the relations of these joins:
///   {"order": "<the join>", "name": "lineitem", "rows": 322218, "source": 1, ..., "columns": {...}}
/// The query parameter `_internal_cascades_statistics` takes
///   {"version": 1, "scope": "all", "groups": {"<id>": {<statistics>}, ...},
///    "relations": [{"graph": ["customer", "lineitem", "orders"], "name": "lineitem", <estimate>}, ...]}
/// where the scope `all` replaces the statistics of every listed group, and the scope `leaves` only those of the
/// groups whose statistics come from the storage (the reads), so that the derivation above them still runs. A relation
/// estimate replaces the one of the relation with this name in the join graph with these relation names, before the
/// join order search and the decisions that follow it (the sides of a join, runtime filters).
String formatStatisticsBundle(
    const Memo & memo, Fingerprints & fingerprints, const String & plan_label, size_t node_count, const CostConfig & cost_config,
    const UnorderedSetWithMemoryTracking<GroupId> & imported_groups);

struct ImportedRelation
{
    /// The sorted names of the relations of the join graph.
    VectorWithMemoryTracking<String> graph;
    /// `relationContentHash` of the relation, 0 when the bundle has none; it then applies by its name.
    UInt64 hash = 0;
    RelationStats stats;
};

struct ImportedStatistics
{
    bool only_leaves = false;
    UnorderedMapWithMemoryTracking<String, ExpressionStatistics> statistics_of_group;
    VectorWithMemoryTracking<ImportedRelation> relations;
};

/// Throws `BAD_ARGUMENTS` on a value that is not a bundle of the format above.
ImportedStatistics parseImportedStatistics(const String & json);

}
