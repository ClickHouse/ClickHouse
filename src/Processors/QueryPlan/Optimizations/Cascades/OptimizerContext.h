#pragma once

#include <Processors/QueryPlan/Optimizations/Cascades/Cost.h>
#include <Processors/QueryPlan/SortingStep.h>

#include <optional>

namespace DB
{

/// Per-query context the optimizer runs in: the cluster size, the cost model configuration
/// and the query settings the rules honor. Field defaults match the settings' defaults. Set once
/// before optimization starts; only the sort settings are captured later, while the memo is
/// built from the query plan.
struct OptimizerContext
{
    size_t cluster_node_count = 1;
    CostConfig cost_config;
    /// All tasks run in one process reading the same local storage, so a replicated read is
    /// consistent even on non-shared storage.
    bool distributed_plan_execute_locally = false;
    bool distributed_aggregation_memory_efficient = true;
    bool distributed_plan_force_shuffle_aggregation = false;
    bool distributed_plan_partial_aggregation_before_shuffle = true;
    bool cascades_aggregation_pushdown = true;
    /// Lets a join or an aggregation take its inputs divided by a partition key component of the tables,
    /// with no exchange.
    bool distributed_plan_use_partition_key_layout = true;
    /// Lets a join, an aggregation or a `DISTINCT` take its inputs divided by ranges of the first primary key
    /// columns of the tables, with no exchange.
    bool distributed_plan_use_primary_key_range_layout = false;
    bool cascades_distinct_aggregation_split = true;
    bool exact_rows_before_limit = false;
    /// Sort settings taken from the query (size limits, spill thresholds), used when
    /// SortingEnforcer builds a new sort so it matches the rest of the query's pipeline.
    std::optional<SortingStep::Settings> sort_settings;
};

}
