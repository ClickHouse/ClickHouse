#pragma once

#include <Processors/QueryPlan/Optimizations/QueryPlanOptimizationSettings.h>
#include <Processors/QueryPlan/Optimizations/RelationStatistics.h>
#include <Processors/QueryPlan/QueryPlan.h>

#include <functional>

namespace DB::QueryPlanOptimizations
{

/// Apply a unary plan step to statistics already estimated for its input. Returns `std::nullopt`
/// when the step is not a supported unary statistics transformation.
std::optional<RelationStats> estimateUnaryStepStats(const IQueryPlanStep & step, RelationStats input_stats);

struct RelationStatsOptions
{
    /// The estimate is a hard row cap for a transported runtime filter's exact phase, so an unindexed
    /// plan-time filter yields no estimate instead of a statistics guess.
    bool for_runtime_filter_transport = false;
    /// The one of `QueryPlanOptimizationSettings`, by pointer to keep the options cheap to copy. If it is set, a read
    /// without an analysis of its own is never analyzed here: it is estimated from the analysis the single-node read it
    /// finds already has, or from that read's last `selectRangesToReadForEstimation`, and without either it has no
    /// estimate.
    const FindSingleNodeRead * find_single_node_read = nullptr;
    /// The output columns whose statistics are used, null for all of them. A `MergeTree` read loads the statistics only of
    /// these and of the columns of its conditions, which does not change the estimated rows. Other reads ignore it.
    const NameSet * required_columns = nullptr;
    /// Only `ColumnStats::avg_bytes` of `required_columns` is used, of a relation already estimated in this plan. A `MergeTree`
    /// read skips its condition columns and, under a throwing read limit, reuses that analysis; the estimated rows are meaningless.
    bool only_avg_bytes = false;
    /// If false, a read without an analysis of its own is not analyzed here either: its statistics come from the parts
    /// that partition pruning keeps.
    bool analyze_reads = true;
};

/// Estimate the number of rows and per-column statistics of the relation produced by the subtree
/// rooted at `node`, keyed by the subtree's output column names.
RelationStats estimateReadRowsCount(QueryPlan::Node & node, RelationStatsOptions options = {});

/// Whether an output column of the subtree rooted at a node holds the same value in every row: a constant, a deterministic
/// stateless function of constants, or a column passing one through unchanged. Not exhaustive.
/// Copies of the lookup share one cache, so the plan must not change while it is used.
using ConstantColumnLookup = std::function<bool(const QueryPlan::Node & node, const String & column_name)>;
ConstantColumnLookup makeConstantColumnLookup();

/// The `String` columns of `header`, whose `ColumnStats::avg_bytes` a hash join reads for its right side.
NameSet getStringColumnNames(const Block & header);

}
