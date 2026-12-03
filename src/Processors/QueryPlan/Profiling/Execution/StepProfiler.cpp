#include <Processors/QueryPlan/Profiling/Execution/StepProfiler.h>
#include <Common/CurrentThread.h>
#include <Common/Exception.h>
#include <Common/MemoryTracker.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Processors/QueryPlan/IQueryPlanStep.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int MEMORY_LIMIT_EXCEEDED;
}

namespace
{

/// The work intervals may take a quarter of the memory limit of the query. Most of the limit has to
/// remain for the query itself: its memory is charged to the tracker in batches of `max_untracked_memory`
/// per thread, so the allocation that goes over the limit is the one that completes a batch, and it can be
/// one of the query's own. Catching a failed growth of the intervals alone does not keep the query alive
/// while they hold most of the limit.
constexpr UInt64 work_intervals_memory_limit_divisor = 4;

/// A quarter of the smallest hard limit among the trackers of the current thread, of its query and of its
/// user. The limit of the server is not counted: it is shared by everything the server does. Zero when
/// there is no limit.
UInt64 workIntervalsMemoryLimit()
{
    Int64 limit = 0;
    for (auto * tracker = CurrentThread::getMemoryTracker(); tracker && tracker->level != VariableContext::Global;
         tracker = tracker->getParent())
    {
        const Int64 hard_limit = tracker->getHardLimit();
        if (hard_limit > 0 && (limit == 0 || hard_limit < limit))
            limit = hard_limit;
    }

    return static_cast<UInt64>(limit) / work_intervals_memory_limit_divisor;
}

/// One clock per stage of every step the snapshot found.
StepWallClocks collectWallClocksForPlanSteps(const PlanAnalysisSnapshot & plan_snapshot)
{
    StepWallClocks clocks;

    for (const auto & [step_id, analyzer] : plan_snapshot.analyzers)
        for (const auto & group : analyzer.groups)
            clocks.try_emplace(std::make_pair(step_id, group.id), std::make_unique<StepWallClock>());

    return clocks;
}

}

StepProfiler::StepProfiler(const PlanWalk & walk, bool collect_work_intervals_)
    : collect_work_intervals(collect_work_intervals_)
    , work_intervals_memory_limit(collect_work_intervals ? workIntervalsMemoryLimit() : 0)
    , plan_snapshot(PlanAnalysisSnapshot::capture(walk))
    , clocks(collectWallClocksForPlanSteps(plan_snapshot))
{
}

StepWallClock * StepProfiler::findClockForStep(UInt64 step_id, size_t group) const
{
    auto it = clocks.find({step_id, group});
    return it != clocks.end() ? it->second.get() : nullptr;
}

void StepProfiler::markExecutionStarted()
{
    execution_start_ns.store(clock_gettime_ns(), std::memory_order_release);
}

void StepProfiler::markExecutionFinished()
{
    /// Zero until the executor starts, and a pipeline may be finalized without ever having run.
    const UInt64 started_at = execution_start_ns.load(std::memory_order_acquire);
    if (started_at == 0)
        return;

    execution_time_ns.store(clock_gettime_ns() - started_at, std::memory_order_release);
}

bool StepProfiler::needCollectWorkIntervals() const
{
    return collect_work_intervals;
}

void StepProfiler::addWorkIntervals(WorkIntervals intervals)
{
    if (intervals.empty())
        return;

    try
    {
        std::lock_guard lock(mutex);

        /// Checked under the lock, so that nothing is added after `dropWorkIntervals` has freed the rest.
        if (areWorkIntervalsDropped())
            return;

        intervals_per_thread.push_back(std::move(intervals));
    }
    catch (const Exception & e)
    {
        if (e.code() != ErrorCodes::MEMORY_LIMIT_EXCEEDED)
            throw;

        dropWorkIntervals();
    }
}

WorkIntervalsPerThread StepProfiler::extractWorkIntervals(UInt64 rebase_origin_ns)
{
    std::lock_guard lock(mutex);

    for (auto & thread_intervals : intervals_per_thread)
        for (auto & interval : thread_intervals)
            interval.start_of_interval_ns -= rebase_origin_ns;

    return std::move(intervals_per_thread);
}

bool StepProfiler::tryChargeWorkIntervalsMemory(size_t bytes)
{
    if (areWorkIntervalsDropped())
        return false;

    const UInt64 total = work_intervals_memory.fetch_add(bytes, std::memory_order_relaxed) + bytes;
    return work_intervals_memory_limit == 0 || total <= work_intervals_memory_limit;
}

void StepProfiler::dropWorkIntervals()
{
    work_intervals_dropped.store(true, std::memory_order_relaxed);

    /// Freed when it goes out of scope, outside of the lock.
    WorkIntervalsPerThread dropped;
    {
        std::lock_guard lock(mutex);
        dropped.swap(intervals_per_thread);
    }
}

}
