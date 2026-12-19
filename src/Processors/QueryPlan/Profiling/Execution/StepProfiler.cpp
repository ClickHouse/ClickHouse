#include <Processors/QueryPlan/Profiling/Execution/StepProfiler.h>
#include <Common/HashTable/Hash.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Processors/IProcessor.h>
#include <Processors/QueryPlan/IQueryPlanStep.h>
#include <Processors/QueryPlan/PlanStepIndex.h>

#include <algorithm>

namespace DB
{

namespace
{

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

StepProfiler::StepProfiler(const PlanWalk & walk, bool collect_work_intervals_, bool time_stages_)
    : collect_work_intervals(collect_work_intervals_)
    , time_stages(time_stages_)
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

    std::lock_guard lock(mutex);
    intervals_per_thread.push_back(std::move(intervals));
}

WorkIntervalsPerThread StepProfiler::extractWorkIntervals(UInt64 rebase_origin_ns)
{
    std::lock_guard lock(mutex);

    for (auto & thread_intervals : intervals_per_thread)
        for (auto & interval : thread_intervals)
            interval.start_of_interval_ns -= rebase_origin_ns;

    return std::move(intervals_per_thread);
}

void StepProfiler::addProcessors(const Processors & processors)
{
    std::lock_guard lock(mutex);

    for (const auto & processor : processors)
    {
        const UInt64 step_id = processor->getQueryPlanStepIndex();
        /// A processor that did work counts even if it was not timed; its time is 0 then.
        if (step_id == PlanStepIndex::NONE || processor->getNumExecutedJobs() == 0)
            continue;

        const UInt64 elapsed_ns = processor->getElapsedNs();

        auto & time = processors_elapsed_times[{step_id, processor->getQueryPlanStepGroup()}];
        if (time.sampled_times_ns.size() < ProcessorsElapsedTime::max_sampled_times)
            time.sampled_times_ns.push_back(elapsed_ns);
        else if (const UInt64 index = intHash64(time.num_processors) % (time.num_processors + 1); index < ProcessorsElapsedTime::max_sampled_times)
            time.sampled_times_ns[index] = elapsed_ns;

        time.min_ns = time.num_processors == 0 ? elapsed_ns : std::min(time.min_ns, elapsed_ns);
        time.max_ns = std::max(time.max_ns, elapsed_ns);
        time.sum_ns += elapsed_ns;
        ++time.num_processors;
    }
}

ProcessorsElapsedTimes StepProfiler::getProcessorsElapsedTimes() const
{
    std::lock_guard lock(mutex);
    return processors_elapsed_times;
}

}
