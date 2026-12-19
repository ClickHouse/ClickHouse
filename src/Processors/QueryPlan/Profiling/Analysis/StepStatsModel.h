#pragma once

#include <cstddef>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <optional>
#include <string>
#include <unordered_map>
#include <vector>
#include <Processors/QueryPlan/Profiling/Metrics/StepAnalyzeInfo.h>
#include <base/types.h>

namespace DB
{

class IQueryPlanStep;

struct StepIOStats
{
    UInt64 input_rows = 0;
    UInt64 input_bytes = 0;
    UInt64 output_rows = 0;
    UInt64 output_bytes = 0;
};

struct StepGroupStats
{
    UInt64 sum_elapsed_ns = 0;

    UInt64 min_elapsed_ns = 0;
    UInt64 median_elapsed_ns = 0;
    UInt64 max_elapsed_ns = 0;

    UInt64 wall_clock_time_ns = 0;
    UInt64 total_num_processors = 0;
};

using StepGroupStatsByGroupId = UnorderedMapWithMemoryTracking<size_t, StepGroupStats>;

struct AnalyzedStage
{
    size_t group_id = 0;
    std::string name;
    UInt64 wall_clock_time_ns = 0;
    UInt64 total_num_processors = 0;
    double share_of_query_time = 0.0;
    double parallelism = 0.0;
    UInt64 max_parallelism = 0;
    MetricList inline_metrics;
    MetricList processor_distribution;
};

using AnalyzedStages = VectorWithMemoryTracking<AnalyzedStage>;

struct AnalyzedStepData
{
    StepAnalysisReport step_metric_groups;
    AnalyzedStages stage_reports;
    bool label_stages = false;
    /// A join reports its sides in the order of the children of its step, as `Left` and `Right`. Its
    /// algorithm builds from its right input and probes with its left one, which are those children in
    /// reverse order when this is set (`JoinStep::swap_streams`): the side reported as `Left` is then the
    /// one the join built.
    bool join_sides_swapped = false;
    /// For a join, the algorithm that ran (`IJoin::getAlgorithm`), as `HASH` or `GRACE_HASH`. Read after
    /// the query ran, because a join can switch to another algorithm while it runs.
    String join_algorithm;
};

struct StepTimeAndConcurrency
{
    UInt64 step_time_ns = 0;
    UInt64 branch_time_ns = 0;
    /// Empty when the corresponding time is zero: a step (or a subtree) that did no work has no concurrency.
    std::optional<double> step_concurrency;
    std::optional<double> branch_concurrency;
};

/// How the query execution time splits by what the threads were doing.
/// The three parts are disjoint and add up to the execution time.
struct ExecutionTimeBreakdown
{
    /// At least one thread ran a processor of a step of the plan. Equals the branch time of the root step.
    UInt64 in_steps_ns = 0;
    /// At least one thread ran a processor, but none of them belonged to a step of this plan:
    /// `Resize`, converting transforms, the sink, and steps of plans not reachable from this one.
    UInt64 outside_steps_ns = 0;
    /// No thread ran any processor: executor start-up and shutdown, scheduling gaps, waits.
    UInt64 idle_ns = 0;
};

}
