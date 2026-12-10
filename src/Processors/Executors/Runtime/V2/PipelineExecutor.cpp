#include <Processors/Executors/Runtime/V2/PipelineExecutor.h>
#include <Processors/Executors/Runtime/V2/ExecutionOptions.h>
#include <IO/WriteBufferFromString.h>
#include <Interpreters/ProcessList.h>
#include <QueryPipeline/ReadProgressCallback.h>
#include <QueryPipeline/printPipeline.h>
#include <Common/Exception.h>
#include <Common/OpenTelemetryTraceContext.h>
#include <Common/Scheduler/CurrentCPULease.h>
#include <Common/Scheduler/MemoryReservation.h>
#include <Common/Wyrd/Facade/Invariants.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace Runtime::V2
{

namespace
{

bool checkTimeLimit(const ExecutionOptions & options)
{
    return !options.process_list_element || options.process_list_element->checkTimeLimit();
}

void syncMemoryReservation(const ExecutionOptions & options)
{
    if (options.memory_reservation && options.memory_tracker)
        options.memory_reservation->syncWithMemoryTracker(options.memory_tracker);
}

}

PipelineExecutor::PipelineExecutor(std::shared_ptr<Processors> processors_, QueryStatusPtr elem)
    : processors(std::move(processors_))
    , process_list_element(std::move(elem))
    , options(makeExecutionOptions(process_list_element))
{
    Wyrd::setName(mutex, "executor.mutex");
    if (process_list_element)
        process_list_element->addPipelineExecutor(this);
}

PipelineExecutor::~PipelineExecutor()
{
    if (spiller)
        spiller->finish();

    if (process_list_element)
        process_list_element->removePipelineExecutor(this);
}

void PipelineExecutor::start(size_t num_threads, bool concurrency_control)
{
    std::lock_guard lock(mutex);

    try
    {
        profiler.emplace(options, num_threads);
        spiller.emplace(options, *processors);
        pipeline.emplace(processors);
        pool.emplace(*pipeline, *profiler, *spiller, options, num_threads, concurrency_control);
    }
    catch (Exception & exception)
    {
        if (exception.code() == ErrorCodes::LOGICAL_ERROR)
        {
            WriteBufferFromOwnString buf;
            printPipeline(*processors, buf);
            buf.finalize();
            exception.addMessage("Query pipeline:\n" + buf.str());
        }
        throw;
    }

    if (cancel_before_start)
        pipeline->cancel(*cancel_before_start);

    if (pipeline->cancelled())
        pool->stop();
}

void PipelineExecutor::finish()
{
    is_finished = true;

    const auto exception = pool->getException();
    spiller->finish();
    profiler->finish(*processors, exception);
    if (exception)
        std::rethrow_exception(exception);

    if (!checkTimeLimit(options))
        cancel(IProcessor::CancelReason::CancelledByTimeout);

    switch (pipeline->cancelReason())
    {
        case IProcessor::CancelReason::NotCancelled:
        case IProcessor::CancelReason::PartialResult:
            if (!pipeline->allProcessorsFinished())
                Wyrd::abort("Pipeline stuck. Current state:\n{}", pipeline->dump());
            break;
        case IProcessor::CancelReason::CancelledByTimeout:
            break;
        case IProcessor::CancelReason::Unknown:
        case IProcessor::CancelReason::CancelledByUser:
        case IProcessor::CancelReason::Exception:
            pool->finish();
            return;
    }

    for (const auto & processor : *processors)
        reportReadProgress(options, *processor);

    syncMemoryReservation(options);
    pipeline->finish();
    pool->finish();
}

void PipelineExecutor::execute(size_t num_threads, bool concurrency_control)
{
    if (!checkTimeLimit(options))
        cancel(IProcessor::CancelReason::CancelledByTimeout);

    num_threads = std::max<size_t>(num_threads, 1);
    if (num_threads == 1 && getCurrentCPUSlot())
        concurrency_control = false;

    OpenTelemetry::SpanHolder span("PipelineExecutor::execute()");
    span.addAttribute("clickhouse.thread_num", num_threads);

    start(num_threads, concurrency_control);
    pool->run();
    pool->join();
    span.addAttribute(pool->getException());
    finish();
}

bool PipelineExecutor::executeUntil(std::atomic_bool * yield_flag)
{
    if (is_finished)
        return false;

    if (!pool)
        start(1, /*concurrency_control=*/ !getCurrentCPUSlot());

    if (pool->runUntil(yield_flag))
        return true;

    pool->join();
    finish();
    return false;
}

void PipelineExecutor::cancel(IProcessor::CancelReason reason)
{
    std::lock_guard lock(mutex);

    if (!pool)
    {
        if (!cancel_before_start || *cancel_before_start == IProcessor::CancelReason::PartialResult)
            cancel_before_start = reason;
        return;
    }

    pipeline->cancel(reason);
    pool->stop();
}

void PipelineExecutor::cancelReading()
{
    std::lock_guard lock(mutex);

    if (!pool)
    {
        if (!cancel_before_start)
            cancel_before_start = IProcessor::CancelReason::PartialResult;
        return;
    }

    pipeline->cancel(IProcessor::CancelReason::PartialResult);
}

void PipelineExecutor::setReadProgressCallback(ReadProgressCallbackPtr callback)
{
    options.read_progress_callback = std::move(callback);
}

void PipelineExecutor::setStepProfiler(StepProfilerPtr step_profiler)
{
    options.step_profiler = std::move(step_profiler);
}

void PipelineExecutor::setExceptionCallback(std::function<void()> callback)
{
    options.exception_callback = std::move(callback);
}

PoolMetrics PipelineExecutor::getMetrics() const
{
    Wyrd::verify(pool.has_value(), "The metrics of the executor are available only after it has run");
    return pool->getMetrics();
}

}

}
