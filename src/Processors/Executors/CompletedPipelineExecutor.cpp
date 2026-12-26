#include <Processors/Executors/CompletedPipelineExecutor.h>
#include <Processors/Executors/Runtime/createExecutor.h>
#include <QueryPipeline/QueryPipeline.h>
#include <QueryPipeline/ReadProgressCallback.h>
#include <Poco/Event.h>
#include <Common/setThreadName.h>
#include <Common/Scheduler/CurrentCPULease.h>
#include <Common/ThreadPool.h>
#include <Common/scope_guard_safe.h>
#include <Common/CurrentThread.h>
#include <Common/ThreadGroupSwitcher.h>
#include <Common/timespanFromSeconds.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

struct CompletedPipelineExecutor::Data
{
    ExecutorPtr executor;
    std::exception_ptr exception;
    std::atomic_bool is_finished = false;
    std::atomic_bool has_exception = false;
    ThreadFromGlobalPool thread;
    Poco::Event finish_event;

    ~Data()
    {
        if (thread.joinable())
            thread.join();
    }
};

static void threadFunction(CompletedPipelineExecutor::Data & data, size_t num_threads, bool concurrency_control)
{
    try
    {
        data.executor->execute(num_threads, concurrency_control);
    }
    catch (...)
    {
        data.exception = std::current_exception();
        data.has_exception = true;
    }

    data.is_finished = true;
    data.finish_event.set();
}

CompletedPipelineExecutor::CompletedPipelineExecutor(QueryPipeline & pipeline_) : pipeline(pipeline_)
{
    if (!pipeline.completed())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Pipeline for CompletedPipelineExecutor must be completed");
}

void CompletedPipelineExecutor::setCancelCallback(std::function<bool()> is_cancelled, size_t interactive_timeout_ms_)
{
    is_cancelled_callback = is_cancelled;
    interactive_timeout_ms = interactive_timeout_ms_;
}

void CompletedPipelineExecutor::initialize()
{
    if (data)
        return;

    data = std::make_unique<Data>();
    data->executor = createExecutor(pipeline.processors, pipeline.process_list_element);
    data->executor->setReadProgressCallback(pipeline.getReadProgressCallback());
    data->executor->setStepProfiler(pipeline.getStepProfiler());
}

void CompletedPipelineExecutor::execute()
{
    initialize();

    if (interactive_timeout_ms)
    {
        /// Avoid passing this to lambda, copy ptr to data instead.
        /// Destructor of unique_ptr copy raw ptr into local variable first, only then calls object destructor.
        auto func = [
            data_ptr = data.get(),
            num_threads = pipeline.getNumThreads(),
            concurrency_control = pipeline.getConcurrencyControl()]
        {
            threadFunction(*data_ptr, num_threads, concurrency_control);
        };

        data->thread = ThreadFromGlobalPool(attachedJob(ThreadName::COMPLETED_PIPELINE_EXECUTOR, std::move(func)));

        /// The pipeline takes CPU slots of its own, so this thread gives its slot back while it waits.
        CPULeaseParkGuard cpu_park;

        while (!data->is_finished)
        {
            if (data->finish_event.tryWait(toPocoMilliseconds(interactive_timeout_ms)))
                break;

            if (is_cancelled_callback())
                data->executor->cancel(IProcessor::CancelReason::CancelledByUser);
        }

        if (data->has_exception)
            std::rethrow_exception(data->exception);
    }
    else
    {
        data->executor->execute(pipeline.getNumThreads(), pipeline.getConcurrencyControl());
        data->is_finished = true;
    }
}

void CompletedPipelineExecutor::cancel()
{
    /// Cancel execution if it wasn't finished.
    if (data && !data->is_finished && data->executor)
        data->executor->cancel(IProcessor::CancelReason::CancelledByUser);
}

CompletedPipelineExecutor::~CompletedPipelineExecutor()
{
    try
    {
        cancel();
    }
    catch (...)
    {
        tryLogCurrentException("CompletedPipelineExecutor");
    }
}

}
