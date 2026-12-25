#pragma once

#include <Common/VectorWithMemoryTracking.h>

#include <memory>
#include <vector>
#include <Core/Joins.h>
#include <Processors/QueryPlan/JoinEstimation.h>
#include <Processors/QueryPlan/Profiling/Analysis/StepStatsAnalyzer.h>
#include <Processors/QueryPlan/Profiling/Analysis/StepStatsModel.h>

namespace DB
{

/// What shaping a join's report needs from the step, read out while the step is alive.
struct JoinAnalysisInputs
{
    /// The block nested loop join reports no per-stage metrics.
    bool is_block_nested_loop = false;

    JoinKind kind = JoinKind::Inner;
    JoinStrictness strictness = JoinStrictness::Unspecified;

    /// Set by `JoinStep` only: it is the only join step that has an estimation.
    bool has_estimation = false;
    JoinEstimation estimation;

    /// The input columns of the two sides, already shaped into metric groups.
    VectorWithMemoryTracking<MetricGroup> input_columns;
};

/// A report generator that knows some join specific information and builds the report
/// with metrics for printing in EXPLAIN ANALYZE
AnalyzedStepData analyzeJoinStep(const StepStatsContext & context, StepAnalysisReport report, const JoinAnalysisInputs & join_inputs);

/// Actual matched pairs, i.e. the output rows produced by real matches (excluding NULL-padded
/// rows of the preserved sides of an outer join)
std::optional<UInt64> joinMatchedOutputRows(
    const StepAnalysisReport & report, UInt64 output_rows, JoinKind kind, JoinStrictness strictness);

}
