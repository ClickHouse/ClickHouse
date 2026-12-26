#pragma once

#include <Interpreters/Context_fwd.h>
#include <base/types.h>

namespace DB
{

/// Query-parameter names the distributed Cascades planner and its tests use. Kept in one place
/// so the planner, the executor and the hint parser cannot drift on the spelling.
namespace CascadesParams
{
    constexpr auto STAT_HINTS = "_internal_join_table_stat_hints";
    constexpr auto CLUSTER_NODE_COUNT = "_internal_cascades_cluster_node_count";
    constexpr auto TASK_LIMIT = "_internal_cascades_task_limit";
    constexpr auto COST_CONFIG = "_internal_cascades_cost_config";
    /// Pins of choices of the memo, written from the report of `EXPLAIN cascades_choices = 1` (see `PlanChoices.h`).
    constexpr auto CHOOSE = "_internal_cascades_choose";
    /// Statistics of memo groups to use instead of the derived ones, from `EXPLAIN cascades_choices = 3` (see
    /// `StatisticsBundle.h`).
    constexpr auto STATISTICS = "_internal_cascades_statistics";
    /// `all` (the default) uses the statistics of every group of the bundle, `leaves` only those of the groups whose
    /// statistics come from the storage, so that the derivation above them still runs. The estimates of the join
    /// relations are used with both.
    constexpr auto STATISTICS_SCOPE = "_internal_cascades_statistics_scope";
    /// Join orders to use instead of the searched ones, in the notation of the `Join` line of `EXPLAIN`, or the lines of
    /// a bundle (see `joinOrderPinned.h`).
    constexpr auto JOIN_ORDER = "_internal_join_order";
    /// The conditions to move to PREWHERE and their order, per table, instead of the choice of the PREWHERE optimizer
    /// (see `MergeTreeWhereOptimizer`); `EXPLAIN cascades_choices = 3` exports them.
    constexpr auto PREWHERE_ORDER = "_internal_prewhere_order";
}

/// Returns the value of `_internal_cascades_cluster_node_count`, or 0 if not set. Used by the
/// optimizer to determine cluster size and by the executor to cap the host list.
size_t getCascadesClusterNodeCountParam(ContextPtr context);

/// Task budget for the Cascades optimizer, overridable via `_internal_cascades_task_limit`
/// (0 or absent -> default_limit).
size_t getCascadesTaskLimitParam(ContextPtr context, size_t default_limit);

}
