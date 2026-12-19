#pragma once

#include <Processors/QueryPlan/Profiling/Analysis/PlanAnalysisSnapshot.h>
#include <Processors/QueryPlan/Profiling/Execution/ProcessorsElapsedTime.h>
#include <Processors/QueryPlan/Profiling/Execution/StepWallClock.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Processors/QueryPlan/Profiling/Execution/WorkInterval.h>
#include <Processors/IProcessor_fwd.h>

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

using ProcessorsElapsedTimes = UnorderedMapWithMemoryTracking<PlanStepGroup, ProcessorsElapsedTime, boost::hash<PlanStepGroup>>;

/// Everything the statistics of a query are produced from: the clocks the processors stamp while
/// it runs, and the analyzer each step handed out for shaping what they measured.
///
/// Both are read from a walk of the plan taken while it is alive, and both outlive it. The
/// pipeline holds this, so a step's timings and its analyzer stay reachable from the same place
/// for as long as the statistics can still be asked for.
class StepProfiler
{
public:
    StepProfiler(const PlanWalk & walk, bool collect_work_intervals_, bool time_stages_ = true);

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
    /// Whether the executor updates the wall clock of a stage, `findClockForStep`, and times each processor
    /// on every processor call. Without it, processors are timed only if something else needs it, such as
    /// `processors_profile_log`, and the time of each processor is 0 otherwise.
    [[nodiscard]] bool needTimeStages() const { return time_stages; }
    /// Called by the executor when it times each processor call, for whichever reason, so that the
    /// time of each processor is known to be measured rather than zero for lack of a clock.
    void markProcessorsTimed() { processors_timed.store(true, std::memory_order_relaxed); }
    [[nodiscard]] bool processorsTimed() const { return processors_timed.load(std::memory_order_relaxed); }
    void addWorkIntervals(WorkIntervals intervals);
    WorkIntervalsPerThread extractWorkIntervals(UInt64 rebase_origin_ns);

    void addProcessors(const Processors & processors);
    [[nodiscard]] ProcessorsElapsedTimes getProcessorsElapsedTimes() const;

private:
    const bool collect_work_intervals;
    const bool time_stages;
    std::atomic<bool> processors_timed{false};

    /// Declared before `clocks`: the clocks are keyed by the stages the analyzers report.
    const PlanAnalysisSnapshot plan_snapshot;
    const StepWallClocks clocks;

    std::atomic<UInt64> execution_start_ns = 0;
    std::atomic<UInt64> execution_time_ns = 0;

    mutable std::mutex mutex;
    WorkIntervalsPerThread intervals_per_thread;
    ProcessorsElapsedTimes processors_elapsed_times TSA_GUARDED_BY(mutex);
};

using StepProfilerPtr = std::shared_ptr<StepProfiler>;

}
