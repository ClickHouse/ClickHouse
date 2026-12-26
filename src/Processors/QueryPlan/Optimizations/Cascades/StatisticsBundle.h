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
///   {"version": 1, "server_version": "...", "git_hash": "...", "plan": "P1.3f2a", "node_count": 8, "cost_config": {...},
///    "groups": [{"id": "<16 hex digits>", "step": "Aggregating", "imported": false, "statistics": {...}}, ...]}
/// It also has `join_orders`, the order of every join that the join order search made (for `_internal_join_order`),
/// and `relations`, the estimates that the join order search used for the relations of these joins:
///   {"order": "<the join>", "name": "lineitem", "rows": 322218, "source": 1, ..., "columns": {...}}
/// The query parameter `_internal_cascades_statistics` takes these lines as they are. The statistics of a group replace
/// the derived ones of the group with this identity, and a relation estimate replaces the one of the relation with this
/// name and `hash` (`relationContentHashes`), before the join order search and the decisions that follow it (the
/// sides of a join, runtime filters). `_internal_cascades_statistics_scope` limits the groups (`CascadesParams.h`).
String formatStatisticsBundle(
    const Memo & memo, Fingerprints & fingerprints, const String & plan_label, size_t node_count, const CostConfig & cost_config,
    const UnorderedSetWithMemoryTracking<GroupId> & imported_groups);

struct ImportedRelation
{
    /// From `relationContentHashes`: tells apart the copies of a table or a subquery with the same name.
    UInt64 hash = 0;
    RelationStats stats;
};

struct ImportedStatistics
{
    /// Only the groups whose statistics come from the storage take the imported statistics (`importsOnlyLeaves`).
    bool only_leaves = false;
    UnorderedMapWithMemoryTracking<String, ExpressionStatistics> statistics_of_group;
    VectorWithMemoryTracking<ImportedRelation> relations;
};

/// Parses the lines of a bundle of the format above; throws `BAD_ARGUMENTS` on other input.
ImportedStatistics parseImportedStatistics(const String & bundle);

/// Whether the value of `_internal_cascades_statistics_scope` is `leaves`; throws `BAD_ARGUMENTS` unless it is `all` or `leaves`.
bool importsOnlyLeaves(std::string_view scope);

}
