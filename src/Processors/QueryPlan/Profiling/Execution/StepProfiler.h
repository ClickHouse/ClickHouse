#pragma once

#include <Processors/QueryPlan/Profiling/Analysis/PlanAnalysisSnapshot.h>
#include <Processors/QueryPlan/Profiling/Execution/StepWallClock.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Processors/QueryPlan/Profiling/Execution/WorkInterval.h>

#include <Common/Stopwatch.h>
#include <base/types.h>

#include <boost/container_hash/hash.hpp>

#include <atomic>
#include <memory>
#include <mutex>
#include <unordered_map>
#include <utility>

namespace DB
{


/// Keyed by the step's index: the clocks are read while the query runs and once it has finished,
/// and by then the plan the steps belonged to may be long gone. The processors carry the same
/// index, so they can find their clock without the step.
using PlanStepGroup = std::pair<UInt64, size_t>;
using StepWallClocks = UnorderedMapWithMemoryTracking<PlanStepGroup, std::unique_ptr<StepWallClock>, boost::hash<PlanStepGroup>>;

/// Everything the statistics of a query are produced from: the clocks the processors stamp while
/// it runs, and the analyzer each step handed out for shaping what they measured.
///
/// Both are read from a walk of the plan taken while it is alive, and both outlive it. The
/// pipeline holds this, so a step's timings and its analyzer stay reachable from the same place
/// for as long as the statistics can still be asked for.
class StepProfiler
{
public:
    StepProfiler(const PlanWalk & walk, bool collect_work_intervals_);

    [[nodiscard]] StepWallClock * findClockForStep(UInt64 step_id, size_t group) const;

    [[nodiscard]] const PlanAnalysisSnapshot & getPlanSnapshot() const { return plan_snapshot; }

    /// Stamped by the executor, so the duration is the execution alone: the pipeline is already
    /// built when it starts, and the result is sent after it ends.
    void markExecutionStarted();
    void markExecutionFinished();

    /// How long the query executed. Zero until the executor has finished.
    [[nodiscard]] UInt64 getExecutionTimeNs() const { return execution_time_ns.load(std::memory_order_acquire); }
    [[nodiscard]] UInt64 getExecutionStartNs() const { return execution_start_ns.load(std::memory_order_acquire); }

    [[nodiscard]] bool needCollectWorkIntervals() const;
    void addWorkIntervals(WorkIntervals intervals);
    WorkIntervalsPerThread extractWorkIntervals(UInt64 rebase_origin_ns);

    /// The work intervals are a diagnostic, and they must not fail the query that they measure. Their
    /// memory grows with the number of tasks the query runs, so it is capped at a share of the memory
    /// limit of the query, see `work_intervals_memory_limit`. When the cap or the memory limit is reached,
    /// the intervals are dropped: every thread stops recording them, and the statistics have no `Time`
    /// and `Concurrency` groups.

    /// Counts `bytes` more of the memory the threads hold for their intervals. False when that goes over
    /// the cap, or the intervals are already dropped: the caller must not grow its intervals then.
    [[nodiscard]] bool tryChargeWorkIntervalsMemory(size_t bytes);

    /// Stops the recording of the work intervals for good, and frees those handed over already.
    void dropWorkIntervals();

    [[nodiscard]] bool areWorkIntervalsDropped() const { return work_intervals_dropped.load(std::memory_order_relaxed); }

private:
    const bool collect_work_intervals;

    /// The cap on the memory of the work intervals of all threads, zero for none.
    const UInt64 work_intervals_memory_limit;
    std::atomic<UInt64> work_intervals_memory = 0;
    std::atomic<bool> work_intervals_dropped = false;

    /// Declared before `clocks`: the clocks are keyed by the stages the analyzers report.
    const PlanAnalysisSnapshot plan_snapshot;
    const StepWallClocks clocks;

    std::atomic<UInt64> execution_start_ns = 0;
    std::atomic<UInt64> execution_time_ns = 0;

    std::mutex mutex;
    WorkIntervalsPerThread intervals_per_thread;
};

using StepProfilerPtr = std::shared_ptr<StepProfiler>;

}
