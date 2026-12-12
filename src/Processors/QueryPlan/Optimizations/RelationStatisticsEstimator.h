#pragma once

#include <Processors/QueryPlan/Optimizations/QueryPlanOptimizationSettings.h>
#include <Processors/QueryPlan/Optimizations/RelationStatistics.h>
#include <Processors/QueryPlan/QueryPlan.h>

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
    /// these and of the columns of its conditions, and the estimated rows are the same. Other reads ignore it.
    const NameSet * required_columns = nullptr;
    /// Only `ColumnStats::avg_bytes` of `required_columns` is used, of a relation estimated before for the same plan. A `MergeTree`
    /// read then loads the statistics of these columns only, without those of its conditions, and under a throwing read limit
    /// takes the analysis of that estimate instead of analyzing again; the estimated rows are not meaningful.
    bool only_avg_bytes = false;
};

/// Estimate the number of rows and per-column statistics of the relation produced by the subtree
/// rooted at `node`, keyed by the subtree's output column names.
RelationStats estimateReadRowsCount(QueryPlan::Node & node, RelationStatsOptions options = {});

/// The `String` columns of `header`, whose `ColumnStats::avg_bytes` a hash join reads for its right side.
NameSet getStringColumnNames(const Block & header);

}
