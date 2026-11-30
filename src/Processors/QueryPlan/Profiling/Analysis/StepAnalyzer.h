#pragma once

#include <functional>
#include <optional>
#include <span>
#include <Common/VectorWithMemoryTracking.h>
#include <Processors/QueryPlan/Profiling/Analysis/StepStatsModel.h>
#include <Processors/QueryPlan/Profiling/Metrics/StepAnalyzeInfo.h>
#include <base/types.h>

namespace DB
{

class IProcessor;
/// The processors that ran one step.
using StepProcessors = std::span<IProcessor * const>;


struct StepStatsContext;

/// Also known as step's stage of execution
/// Example: build stage for joins
///          probe stage for joins
struct StepGroup
{
    size_t id = 0;
    String name;
};

using StepReporter = std::function<StepAnalysisReport(StepProcessors)>;
using StepFinisher = std::function<AnalyzedStepData(const StepStatsContext &, StepAnalysisReport)>;
using JoinCardinalityReader = std::function<std::optional<UInt64>(const StepAnalysisReport &, UInt64)>;

/// Analyses one step. Built by the step while the plan is alive, run after the plan is gone, so
/// it holds everything it needs by value or by `shared_ptr` and never reaches back into the step.
///
/// It is run in three phases, because the branch cost of a join is accumulated from the reports of
/// the joins below it and so cannot be computed while those reports are still being gathered:
///   1. `reporter` on every step, giving each step's raw report;
///   2. the branch costs, over all of the join reports at once;
///   3. `finish` on every step, shaping its own report into `AnalyzedStepData`.
/// The stages are read before all of it, to gather the per-stage timings the context carries.
struct StepAnalyzer
{
    /// `IQueryPlanStep::getUniqID` of the step this analyses.
    String id;

    /// The steps below this one: its own children, then the roots of the child plans it holds.
    /// Filled by the walk, which is the only thing that knows the shape.
    /// KIRILL DELETE ME: do we actually need children for an analyzer?
    VectorWithMemoryTracking<String> children;

    /// Join reordering cluster id
    /// KIRILL DELETE ME: I am not sure -- should we keep the information about cluster here? It is something join specific
    UInt64 cluster_id = 0;
    /// A set's builder and its consumers share one spill scope, and the total is attributed to
    /// the builder when there is one.
    bool is_creating_set = false;

    VectorWithMemoryTracking<StepGroup> groups{{}};

    /// Collects raw report from a step
    StepReporter reporter;
    /// Transforms raw report into report with derived metrics
    StepFinisher finish;

    /// Set by joins only; its presence is what puts a step in the branch-cost phase.
    /// KIRILL DELETE ME: Also I don't quite like it -- it is something join specific, not general
    JoinCardinalityReader join_cardinality;

    /// What a pass across steps asks of a step.
    [[nodiscard]] bool isJoin() const { return join_cardinality != nullptr; }
    [[nodiscard]] bool isCreatingSet() const { return is_creating_set; }
};

}
