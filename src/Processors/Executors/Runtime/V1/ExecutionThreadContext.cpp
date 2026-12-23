#include <algorithm>
#include <ctime>
#include <Interpreters/OpenTelemetrySpanLog.h>
#include <Processors/Executors/Runtime/V1/ExecutionThreadContext.h>
#include <Interpreters/ProcessList.h>
#include <Processors/IProcessor.h>
#include <Processors/ISpillable.h>
#include <Common/Scheduler/CurrentCPULease.h>
#include <Processors/QueryPlan/Profiling/Execution/StepProfiler.h>
#include <Processors/QueryPlan/Profiling/Execution/StepWallClock.h>
#include <QueryPipeline/ReadProgressCallback.h>
#include <base/types.h>
#include <base/defines.h>
#include <base/scope_guard.h>
#include <Common/Logger.h>
#include <Common/CurrentThread.h>
#include <Common/MemoryTracker.h>
#include <Common/ProfileEvents.h>
#include <Common/ThreadStatus.h>
#include <Common/Stopwatch.h>
#include <Common/Scheduler/MemoryReservation.h>
#include <Common/formatReadable.h>
#include <Common/logger_useful.h>

namespace ProfileEvents
{
    extern const Event MemoryReservationSpilledBytes;
    extern const Event MemoryReservationSpillingMicroseconds;
    extern const Event MemoryReservationSpillHeadroomBytes;
    extern const Event MemoryReservationSpillPeakGrowthBytes;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int TOO_MANY_ROWS_OR_BYTES;
    extern const int QUOTA_EXCEEDED;
    extern const int QUERY_WAS_CANCELLED;
    extern const int QUERY_WAS_CANCELLED_BY_CLIENT;
}

namespace Runtime::V1
{

ExecutionThreadContext::ExecutionThreadContext(size_t thread_number_, bool profile_processors_, bool trace_processors_,
    ReadProgressCallback * callback, StepProfiler * step_profiler_, QueryStatus * process_list_element_)
    : read_progress_callback(callback)
    , process_list_element(process_list_element_)
    , step_profiler(step_profiler_)
    , thread_number(thread_number_)
    , profile_processors(profile_processors_)
    , trace_processors(trace_processors_)
    , collect_work_intervals(step_profiler && step_profiler->needCollectWorkIntervals())
{
    if (collect_work_intervals)
        work_intervals.reserve(1024ul);
}

void ExecutionThreadContext::wait(std::atomic_bool & finished)
{
    std::unique_lock lock(mutex);

    /// Avoid excessive CPU lease parking
    if (finished || wake_flag)
    {
        wake_flag = false;
        return;
    }

    /// Park the CPU lease while sleeping, without holding the mutex
    lock.unlock();
    CPULeaseParkGuard park_guard;
    lock.lock();

    condvar.wait(lock, [&]
    {
        return finished || wake_flag;
    });

    wake_flag = false;

    /// Do not hold mutex during unparking
    lock.unlock();
}

void ExecutionThreadContext::wakeUp()
{
    std::lock_guard guard(mutex);
    wake_flag = true;
    condvar.notify_one();
}

static bool checkCanAddAdditionalInfoToException(const DB::Exception & exception)
{
    /// Don't add additional info to limits and quota exceptions, and in case of kill query (to pass tests).
    return exception.code() != ErrorCodes::TOO_MANY_ROWS_OR_BYTES
           && exception.code() != ErrorCodes::QUOTA_EXCEEDED
           && exception.code() != ErrorCodes::QUERY_WAS_CANCELLED
           && exception.code() != ErrorCodes::QUERY_WAS_CANCELLED_BY_CLIENT;
}

namespace
{

/// The memory that a spill needs on top of what it releases: the peak growth of the memory of this thread over the
/// spill. The thread's own tracker sees every allocation of the spill, also when an operator switches the parent
/// tracker, and none of the other threads of the query.
class SpillPeakMeasurement
{
public:
    SpillPeakMeasurement()
        : tracker(CurrentThread::getMemoryTracker())
    {
        if (!tracker)
            return;
        CurrentThread::flushUntrackedMemory();
        start_amount = tracker->get();
        lifetime_peak = tracker->startPeakMeasurement();
    }

    ~SpillPeakMeasurement()
    {
        if (tracker)
            tracker->finishPeakMeasurement(lifetime_peak);
    }

    Int64 finish()
    {
        if (!tracker)
            return 0;
        CurrentThread::flushUntrackedMemory();
        const Int64 growth = tracker->finishPeakMeasurement(lifetime_peak) - start_amount;
        tracker = nullptr;
        return std::max<Int64>(growth, 0);
    }

private:
    MemoryTracker * tracker = nullptr;
    Int64 start_amount = 0;
    Int64 lifetime_peak = 0;
};

}

static void executeJob(IProcessor & processor, ReadProgressCallback * read_progress_callback,
    QueryStatus * process_list_element, ISpillable * spill_target)
{
    try
    {
        auto components = processor.getSpillables();
        MemoryReservation * reservation = !components.empty() && process_list_element ? process_list_element->getMemoryReservation() : nullptr;
        for (auto * spillable : components)
        {
            if (spill_target && spillable != spill_target)
                continue;
            if (reservation)
            {
                const auto spillable_bytes = reservation->updateReclaimable(spillable);
                if (auto spill_request = reservation->takeSpillRequest(spillable, spillable_bytes, spill_target ? &processor : nullptr))
                {
                    SCOPE_EXIT({ if (spill_request) reservation->cancelSpill(spillable, spill_request); });
                    auto * memory_tracker = process_list_element->getMemoryTracker();
                    const auto & logger = getLogger("Scheduler");

                    /// Round up the spill target, but cancel or settle only the original scheduler claim.
                    const auto spill_bytes = std::max(spill_request, reservation->getMinBytesToSpill());
                    LOG_TRACE(logger, "Spilling {}, of {} (tracked {}, claimed {})",
                        formatReadableSizeWithBinarySuffix(spill_bytes),
                        formatReadableSizeWithBinarySuffix(spillable_bytes),
                        formatReadableSizeWithBinarySuffix(memory_tracker->get()),
                        formatReadableSizeWithBinarySuffix(spill_request));

                    const Int64 headroom = spillable->getMemoryStats().need_reserved_memory_bytes;
                    Stopwatch watch;
                    size_t spilled = 0;
                    Int64 peak_growth = 0;
                    {
                        SpillPeakMeasurement measurement;
                        spilled = spillable->spill(spill_bytes);
                        peak_growth = measurement.finish();
                    }
                    reservation->syncWithMemoryTracker(memory_tracker);
                    const auto new_spillable_memory_bytes = reservation->finishSpill(spillable, std::exchange(spill_request, 0));

                    LOG_TRACE(logger, "Spilled {}, remaining {}, tracked {} (took {} ms)",
                        formatReadableSizeWithBinarySuffix(spilled),
                        formatReadableSizeWithBinarySuffix(new_spillable_memory_bytes),
                        formatReadableSizeWithBinarySuffix(memory_tracker->get()),
                        watch.elapsedMilliseconds());
                    LOG_TRACE(logger, "Spill headroom of {}: reported {}, peak growth {}, spilled {}",
                        processor.getName(), headroom, peak_growth, spilled);
                    ProfileEvents::increment(ProfileEvents::MemoryReservationSpilledBytes, spilled);
                    ProfileEvents::increment(ProfileEvents::MemoryReservationSpillingMicroseconds, watch.elapsedMicroseconds());
                    ProfileEvents::increment(ProfileEvents::MemoryReservationSpillHeadroomBytes, headroom);
                    ProfileEvents::increment(ProfileEvents::MemoryReservationSpillPeakGrowthBytes, peak_growth);
                }
            }
        }

        if (!spill_target)
            processor.work();

        if (reservation)
        {
            for (auto * spillable : components)
                reservation->updateReclaimable(spillable);
        }

        if (spill_target)
            return;

        if (read_progress_callback)
        {
            if (auto read_progress = processor.getReadProgress())
            {
                if (read_progress->counters.total_rows_approx)
                    read_progress_callback->addTotalRowsApprox(read_progress->counters.total_rows_approx);

                if (read_progress->counters.total_bytes)
                    read_progress_callback->addTotalBytes(read_progress->counters.total_bytes);

                if (!read_progress_callback->onProgress(read_progress->counters.read_rows, read_progress->counters.read_bytes, read_progress->limits))
                    processor.cancel();
            }
        }
    }
    catch (Exception & exception)
    {
        /// The same exception can be rethrown by several threads, so it must not be modified in
        /// place: copy it before adding anything. The copy slices the exception to `Exception`, so
        /// rethrow the original when there is nothing to add - the callers which recognize an
        /// exception of their own by its type, such as `StorageURLSource::generate`, then still can.
        if (!checkCanAddAdditionalInfoToException(exception))
            throw;

        Exception annotated = exception; /// NOLINT
        annotated.addMessage("While executing " + processor.getName());
        throw annotated; /// NOLINT
    }
}

bool ExecutionThreadContext::executeTask(ISpillable * spill_target)
{
    IProcessor * processor = node->processor();

    std::unique_ptr<OpenTelemetry::SpanHolder> span;

    if (trace_processors)
    {
        span = std::make_unique<OpenTelemetry::SpanHolder>(processor->getUniqID());
        span->addAttribute("thread_number", thread_number);
    }

    std::optional<Stopwatch> execution_time_watch;

    const size_t group = processor->getQueryPlanStepGroup();

    /// Some processors are pipeline "plumbing" (resize, converting, output format, etc.)
    /// and are not attributed to any query plan step, so there is no clock for them.
    const auto * step = processor->getQueryPlanStep();

    StepWallClock * clock = nullptr;
    if (step_profiler && step)
    {
        auto & cached_clock = processor->query_plan_step_wall_clock_ptr;
        if (!cached_clock)
            cached_clock = step_profiler->findClockForStep(processor->getQueryPlanStepIndex(), group);

        clock = cached_clock;
        if (clock)
            clock->onEnter();
    }

#ifndef NDEBUG
    execution_time_watch.emplace();
#else
    if (profile_processors || step_profiler)
        execution_time_watch.emplace();
#endif

    bool success = true;
    try
    {
        executeJob(*processor, read_progress_callback, process_list_element, spill_target);
        if (!spill_target)
            ++processor->num_executed_jobs;
    }
    catch (...)
    {
        setException(std::current_exception());
        success = false;
    }

    UInt64 elapsed_ns = 0;

    if (profile_processors || step_profiler)
    {
        elapsed_ns = execution_time_watch->elapsedNanoseconds();
        processor->elapsed_ns += elapsed_ns;
        if (trace_processors)
            span->addAttribute("execution_time_ms", elapsed_ns / 1'000'000U);
    }

    if (clock)
        clock->onLeave();

    if (collect_work_intervals)
        work_intervals.emplace_back(execution_time_watch->getStart(), elapsed_ns, processor->getQueryPlanStepIndex());

#ifndef NDEBUG
    execution_time_ns += execution_time_watch->elapsed();
    if (trace_processors)
        span->addAttribute("execution_time_ns", execution_time_watch->elapsed());
#endif
    return success;
}

void ExecutionThreadContext::setException(std::exception_ptr exception_)
{
    if (!exception)
        exception = std::move(exception_);
}

std::exception_ptr ExecutionThreadContext::getException()
{
    return exception;
}

void ExecutionThreadContext::flushWorkIntervals()
{
    if (step_profiler)
        step_profiler->addWorkIntervals(std::move(work_intervals));
}

}

}
