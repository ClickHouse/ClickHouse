#include <Processors/QueryPlan/Profiling/Execution/StepProfiler.h>
#include <Common/CurrentThread.h>
#include <Common/Exception.h>
#include <Common/MemoryTracker.h>
#include <Common/ThreadStatus.h>
#include <Common/HashTable/Hash.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Processors/IProcessor.h>
#include <Processors/QueryPlan/IQueryPlanStep.h>
#include <Processors/QueryPlan/PlanStepIndex.h>

#include <algorithm>

namespace DB
{

namespace ErrorCodes
{
    extern const int MEMORY_LIMIT_EXCEEDED;
}

namespace
{

/// The capacity that the work intervals of a thread start with. They double from there.
constexpr size_t initial_work_intervals_capacity = 1024;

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
    , plan_snapshot(PlanAnalysisSnapshot::capture(walk))
    , clocks(collectWallClocksForPlanSteps(plan_snapshot))
{
    /// The memory tracker of the query gives the work intervals back before an allocation of the query fails at a memory limit.
    /// The executor threads of the pipeline join the thread group of the thread that builds it, which may be nested in the group of
    /// the query, like the one of `EXPLAIN ANALYZE`. All the profilers of a query are added to the tracker of the outermost group
    /// that the memory is charged to, so that the query gives back the intervals of all of them, whichever thread hits the limit.
    if (collect_work_intervals)
    {
        if (auto thread_group = CurrentThread::getGroup())
        {
            for (auto parent = thread_group->getParent(); parent && thread_group->memory_tracker.getParent() == &parent->memory_tracker;
                 parent = thread_group->getParent())
                thread_group = parent;

            thread_group->memory_tracker.addReleasableMemory(*this);
            releasing_thread_group = thread_group;
        }
    }
}

StepProfiler::~StepProfiler()
{
    /// First: a release that has already started finishes before anything is destroyed.
    if (auto thread_group = releasing_thread_group.lock())
        thread_group->memory_tracker.removeReleasableMemory(*this);

    for (auto * slot = work_intervals_slots.load(std::memory_order_acquire); slot;)
    {
        std::unique_ptr<WorkIntervalsSlot> owned(slot);
        slot = owned->next;
    }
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

WorkIntervalsSlot * StepProfiler::addWorkIntervalsSlot()
{
    if (areWorkIntervalsDropped())
        return nullptr;

    std::unique_ptr<WorkIntervalsSlot> slot;
    try
    {
        slot = std::make_unique<WorkIntervalsSlot>();
    }
    catch (const Exception & e)
    {
        if (e.code() != ErrorCodes::MEMORY_LIMIT_EXCEEDED)
            throw;

        dropWorkIntervals();
        return nullptr;
    }

    slot->next = work_intervals_slots.load(std::memory_order_relaxed);
    while (!work_intervals_slots.compare_exchange_weak(slot->next, slot.get(), std::memory_order_release, std::memory_order_relaxed))
    {
    }

    return slot.release();
}

bool StepProfiler::recordWorkInterval(WorkIntervalsSlot & slot, const WorkInterval & interval)
{
    size_t capacity = 0;
    {
        std::lock_guard lock(slot.mutex);

        /// Checked under the lock: `dropWorkIntervals` sets the flag before it takes the lock to free the intervals.
        if (areWorkIntervalsDropped())
            return false;

        if (slot.intervals.size() < slot.intervals.capacity())
        {
            /// Within the capacity, so it does not allocate.
            slot.intervals.push_back(interval);
            return true;
        }

        capacity = slot.intervals.capacity();
    }

    /// Grown outside of the lock: the allocation may go over a memory limit, and the memory tracker then calls `releaseMemory`,
    /// which takes the lock. If the intervals do not fit even so, they are dropped: running out of memory for them must not fail
    /// the query.
    WorkIntervals grown;
    try
    {
        grown.reserve(std::max(2 * capacity, initial_work_intervals_capacity));
    }
    catch (const Exception & e)
    {
        if (e.code() != ErrorCodes::MEMORY_LIMIT_EXCEEDED)
            throw;

        dropWorkIntervals();
        return false;
    }

    {
        std::lock_guard lock(slot.mutex);

        if (areWorkIntervalsDropped())
            return false;

        /// Within the capacity of `grown`, so they do not allocate.
        grown.insert(grown.end(), slot.intervals.begin(), slot.intervals.end());
        grown.push_back(interval);
        slot.intervals.swap(grown);
    }

    /// The old intervals, now in `grown`, are freed outside of the lock.
    return true;
}

WorkIntervalsPerThread StepProfiler::extractWorkIntervals(UInt64 rebase_origin_ns)
{
    WorkIntervalsPerThread intervals_per_thread;

    try
    {
        for (auto * slot = work_intervals_slots.load(std::memory_order_acquire); slot; slot = slot->next)
        {
            WorkIntervals intervals;
            {
                std::lock_guard lock(slot->mutex);
                intervals.swap(slot->intervals);
            }

            if (intervals.empty())
                continue;

            for (auto & interval : intervals)
                interval.start_of_interval_ns -= rebase_origin_ns;

            /// Outside of the lock, as it allocates.
            intervals_per_thread.push_back(std::move(intervals));
        }
    }
    catch (const Exception & e)
    {
        if (e.code() != ErrorCodes::MEMORY_LIMIT_EXCEEDED)
            throw;

        dropWorkIntervals();
    }

    /// The memory tracker may have dropped the intervals while they were taken out of the slots, the rest of them with it.
    if (areWorkIntervalsDropped())
        return {};

    return intervals_per_thread;
}

void StepProfiler::dropWorkIntervals() noexcept
{
    std::lock_guard drop_lock(drop_mutex);

    work_intervals_dropped.store(true, std::memory_order_relaxed);

    for (auto * slot = work_intervals_slots.load(std::memory_order_acquire); slot; slot = slot->next)
    {
        WorkIntervals dropped;
        {
            std::lock_guard lock(slot->mutex);
            dropped.swap(slot->intervals);
        }
        /// Freed here, outside of the lock of the slot.
    }
}

void StepProfiler::addProcessors(const Processors & processors)
{
    std::lock_guard lock(mutex);

    for (const auto & processor : processors)
    {
        const UInt64 step_id = processor->getQueryPlanStepIndex();
        const UInt64 elapsed_ns = processor->getElapsedNs();
        if (step_id == PlanStepIndex::NONE || elapsed_ns == 0)
            continue;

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
