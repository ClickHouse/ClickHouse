#pragma once

#include <Processors/QueryPlan/Profiling/Analysis/PlanAnalysisSnapshot.h>
#include <Processors/QueryPlan/Profiling/Execution/ProcessorsElapsedTime.h>
#include <Processors/QueryPlan/Profiling/Execution/StepWallClock.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Processors/QueryPlan/Profiling/Execution/WorkInterval.h>
#include <Common/IReleasableMemory.h>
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

class ThreadGroup;

/// Keyed by the step's index: the clocks are read while the query runs and once it has finished,
/// and by then the plan the steps belonged to may be long gone. The processors carry the same
/// index, so they can find their clock without the step.
using PlanStepGroup = std::pair<UInt64, size_t>;
using StepWallClocks = UnorderedMapWithMemoryTracking<PlanStepGroup, std::unique_ptr<StepWallClock>, boost::hash<PlanStepGroup>>;

/// The work intervals of one executor thread. `StepProfiler` owns it, so that it can free the intervals of every thread,
/// from any thread, when the query is about to run out of memory.
struct WorkIntervalsSlot
{
    /// Held only for what does not allocate, so that `StepProfiler::releaseMemory`, which an allocation may call, can
    /// always take it.
    std::mutex mutex;
    WorkIntervals intervals;
    WorkIntervalsSlot * next = nullptr;
};

using ProcessorsElapsedTimes = UnorderedMapWithMemoryTracking<PlanStepGroup, ProcessorsElapsedTime, boost::hash<PlanStepGroup>>;

/// Everything the statistics of a query are produced from: the clocks the processors stamp while
/// it runs, and the analyzer each step handed out for shaping what they measured.
///
/// Both are read from a walk of the plan taken while it is alive, and both outlive it. The
/// pipeline holds this, so a step's timings and its analyzer stay reachable from the same place
/// for as long as the statistics can still be asked for.
class StepProfiler final : public IReleasableMemory
{
public:
    StepProfiler(const PlanWalk & walk, bool collect_work_intervals_);
    ~StepProfiler() override;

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

    /// The work intervals are a diagnostic, and they must not fail the query that they measure. Their memory grows with the
    /// number of tasks the query runs, and it is the query's, charged to its trackers like the rest. When an allocation of
    /// the query is about to exceed a memory limit, the tracker asks for it back first, see `releaseMemory`: the intervals
    /// are dropped, every thread stops recording them, and the statistics have no `Time` and `Concurrency` groups.

    /// A slot for the intervals of one executor thread. Null when the intervals are dropped.
    [[nodiscard]] WorkIntervalsSlot * addWorkIntervalsSlot();

    /// Appends to `slot`, to which only the calling thread appends. False when the intervals are dropped: the thread stops
    /// recording them then.
    [[nodiscard]] bool recordWorkInterval(WorkIntervalsSlot & slot, const WorkInterval & interval);

    /// The intervals of all threads, with their starts made relative to `rebase_origin_ns`. Empty when they are dropped.
    WorkIntervalsPerThread extractWorkIntervals(UInt64 rebase_origin_ns);

    /// Stops the recording of the work intervals for good, and frees those that the slots hold.
    void dropWorkIntervals() noexcept;

    [[nodiscard]] bool areWorkIntervalsDropped() const { return work_intervals_dropped.load(std::memory_order_relaxed); }

    /// Called by the memory tracker of the query, see the constructor.
    void releaseMemory() noexcept override { dropWorkIntervals(); }

    void addProcessors(const Processors & processors);
    [[nodiscard]] ProcessorsElapsedTimes getProcessorsElapsedTimes() const;

private:
    const bool collect_work_intervals;

    std::atomic<bool> work_intervals_dropped = false;

    /// A list that only grows while the profiler lives, so that a thread can walk it without a lock.
    std::atomic<WorkIntervalsSlot *> work_intervals_slots = nullptr;

    /// Serializes the frees of `dropWorkIntervals`. A thread that comes while another one frees the intervals waits for it,
    /// so that the memory tracker sees the memory back when it checks the limit again.
    std::mutex drop_mutex;

    /// The thread group whose memory tracker calls `releaseMemory`, see the constructor.
    std::weak_ptr<ThreadGroup> releasing_thread_group;

    /// Declared before `clocks`: the clocks are keyed by the stages the analyzers report.
    const PlanAnalysisSnapshot plan_snapshot;
    const StepWallClocks clocks;

    std::atomic<UInt64> execution_start_ns = 0;
    std::atomic<UInt64> execution_time_ns = 0;

    mutable std::mutex mutex;
    ProcessorsElapsedTimes processors_elapsed_times TSA_GUARDED_BY(mutex);
};

using StepProfilerPtr = std::shared_ptr<StepProfiler>;

}
