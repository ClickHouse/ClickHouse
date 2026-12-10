#include <Processors/Executors/Runtime/V2/Pipeline/ProcessorsProfiler.h>
#include <Processors/ProcessorsProfileLogInfo.h>
#include <Processors/QueryPlan/Profiling/Execution/StepProfiler.h>
#include <Interpreters/ProcessList.h>
#include <Interpreters/ProcessorsProfileLog.h>
#include <Common/Exception.h>
#include <Common/Wyrd/Facade/Clock.h>

#include <utility>

namespace DB
{

namespace Runtime::V2
{

namespace
{

bool isWorkProfiled(const ExecutionOptions & options)
{
    return options.profile_processors || options.trace_processors || options.step_profiler;
}

void writeProfileLog(const ExecutionOptions & options, const Processors & processors, std::exception_ptr exception)
{
    VectorWithMemoryTracking<ProcessorsProfileLogInfo> profiles;
    profiles.reserve(processors.size());
    for (const auto & processor : processors)
        profiles.push_back(processor->getProcessorsProfileLogInfo());

    const auto context = options.process_list_element->getContext();
    if (exception)
        logProcessorProfile(context, profiles, getExceptionErrorCode(exception), getExceptionMessage(exception, /*with_stacktrace=*/ false));
    else
        logProcessorProfile(context, profiles);
}

}

ProcessorsProfiler::ProcessorsProfiler(const ExecutionOptions & options_, size_t threads_)
    : options(options_)
    , collect_work_intervals(options.step_profiler && options.step_profiler->needCollectWorkIntervals())
    , threads(threads_)
{
}

void ProcessorsProfiler::startExecution()
{
    if (options.step_profiler)
        options.step_profiler->markExecutionStarted();
}

void ProcessorsProfiler::finishExecution(const Processors & left, std::exception_ptr exception) noexcept
{
    try
    {
        if (options.step_profiler && !exception)
        {
            options.step_profiler->markExecutionFinished();
            options.step_profiler->addProcessors(left);

            for (auto & state : threads)
                options.step_profiler->addWorkIntervals(std::exchange(state.intervals, {}));
        }

        if (options.profile_processors)
        {
            writeProfileLog(options, left, exception);
            logProcessorsPipeline(options.process_list_element->getContext(), left);
        }
    }
    catch (...)
    {
        tryLogCurrentException("ProcessorsProfiler", "Cannot write the profiles of processors");
    }
}

void ProcessorsProfiler::startTask(size_t thread, IProcessor & processor)
{
    if (!isWorkProfiled(options))
        return;

    auto & state = threads[thread];

    if (options.trace_processors)
    {
        state.span = std::make_unique<OpenTelemetry::SpanHolder>(processor.getUniqID());
        state.span->addAttribute("thread_number", thread);
    }

    if (options.step_profiler && processor.getQueryPlanStep())
    {
        auto & cached_clock = processor.query_plan_step_wall_clock_ptr;
        if (!cached_clock)
            cached_clock = options.step_profiler->findClockForStep(processor.getQueryPlanStepIndex(), processor.getQueryPlanStepGroup());

        state.clock = cached_clock;
        if (state.clock)
            state.clock->onEnter();
    }

    state.task_started_ns = Wyrd::monotonicNanoseconds();
}

void ProcessorsProfiler::finishTask(size_t thread, IProcessor & processor)
{
    if (!isWorkProfiled(options))
        return;

    auto & state = threads[thread];

    const UInt64 elapsed_ns = Wyrd::monotonicNanoseconds() - state.task_started_ns;
    processor.elapsed_ns += elapsed_ns;
    if (state.span)
        state.span->addAttribute("execution_time_ms", elapsed_ns / 1000U);
    if (collect_work_intervals)
        state.intervals.emplace_back(state.task_started_ns, elapsed_ns, processor.getQueryPlanStepIndex());

    if (state.clock)
        state.clock->onLeave();

    state.clock = nullptr;
    state.span.reset();
    state.task_started_ns = 0;
}

void ProcessorsProfiler::recordInputWait(IProcessor & processor, bool was_waiting, bool is_waiting) const
{
    if (!options.profile_processors)
        return;

    if (!was_waiting && is_waiting)
        processor.input_wait_watch.restart();
    else if (was_waiting && !is_waiting)
        processor.input_wait_elapsed_ns += processor.input_wait_watch.elapsedNanoseconds();
}

void ProcessorsProfiler::recordOutputWait(IProcessor & processor, bool was_waiting, bool is_waiting) const
{
    if (!options.profile_processors)
        return;

    if (!was_waiting && is_waiting)
        processor.output_wait_watch.restart();
    else if (was_waiting && !is_waiting)
        processor.output_wait_elapsed_ns += processor.output_wait_watch.elapsedNanoseconds();
}

void ProcessorsProfiler::reportRemoved(const Processors & group)
{
    if (options.profile_processors)
        writeProfileLog(options, group, nullptr);

    if (options.step_profiler)
        options.step_profiler->addProcessors(group);
}

}

}
