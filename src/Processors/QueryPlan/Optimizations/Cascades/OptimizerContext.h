#pragma once

#include <Processors/QueryPlan/Optimizations/Cascades/Cost.h>
#include <Processors/QueryPlan/SortingStep.h>

#include <optional>

namespace DB
{

struct QueryPlanOptimizationSettings;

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
    bool cascades_distinct_aggregation_split = true;
    bool exact_rows_before_limit = false;
    /// Sort settings taken from the query (size limits, spill thresholds), used when
    /// SortingEnforcer builds a new sort so it matches the rest of the query's pipeline.
    std::optional<SortingStep::Settings> sort_settings;
};

/// The plan's sort limits and spill thresholds, in the form a `SortingStep` takes them. Every value
/// `SortingStep::Settings(const Settings &)` reads must be mapped here, or a sort added during
/// optimization silently gets the field's default instead of the query's value.
SortingStep::Settings makeSortSettings(const QueryPlanOptimizationSettings & optimization_settings);

}
