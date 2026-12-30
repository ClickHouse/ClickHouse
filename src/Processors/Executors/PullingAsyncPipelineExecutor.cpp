#include <Processors/Executors/PullingAsyncPipelineExecutor.h>
#include <Processors/Executors/Runtime/createExecutor.h>
#include <Processors/Formats/LazyOutputFormat.h>
#include <Processors/Transforms/AggregatingTransform.h>
#include <Processors/Sources/NullSource.h>
#include <QueryPipeline/QueryPipeline.h>
#include <QueryPipeline/ReadProgressCallback.h>
#include <Interpreters/ProcessList.h>
#include <Common/CurrentThread.h>
#include <Common/setThreadName.h>
#include <Common/ThreadGroupSwitcher.h>
#include <Common/ThreadPool.h>
#include <Common/FailPoint.h>
#include <Common/Scheduler/CurrentCPULease.h>
#include <base/sleep.h>

namespace DB
{

namespace FailPoints
{
    extern const char pulling_async_pipeline_executor_delay_first_pull[];
}

namespace
{

/// Unused when `fiu_do_on` is a stub, i.e. without `libfiu` (as in the Windows build).
[[maybe_unused]] constexpr std::string_view pulling_async_pipeline_executor_delay_first_pull_query_id_prefix
    = "pulling_async_pipeline_executor_delay_first_pull_";

}

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int QUERY_WAS_CANCELLED_BY_CLIENT;
}

struct PullingAsyncPipelineExecutor::Data
{
    ExecutorPtr executor;
    std::exception_ptr exception;
    LazyOutputFormat * lazy_format = nullptr;
    std::atomic_bool is_finished = false;
    std::atomic_bool has_exception = false;
    ThreadFromGlobalPool thread;

    ~Data()
    {
        if (thread.joinable())
            thread.join();
    }

    void rethrowExceptionIfHas()
    {
        if (has_exception)
        {
            has_exception = false;
            std::rethrow_exception(exception);
        }
    }
};

PullingAsyncPipelineExecutor::PullingAsyncPipelineExecutor(QueryPipeline & pipeline_, bool buffer_small_chunks) : pipeline(pipeline_)
{
    if (!pipeline.pulling())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Pipeline for PullingAsyncPipelineExecutor must be pulling");

    lazy_format = std::make_shared<LazyOutputFormat>(pipeline.output->getSharedHeader(), buffer_small_chunks);
    pipeline.complete(lazy_format);
}

PullingAsyncPipelineExecutor::~PullingAsyncPipelineExecutor()
{
    try
    {
        cancel();
    }
    catch (...)
    {
        /// Client-initiated cancellation is not a server error.
        if (getCurrentExceptionCode() != ErrorCodes::QUERY_WAS_CANCELLED_BY_CLIENT)
            tryLogCurrentException("PullingAsyncPipelineExecutor");
    }
}

const Block & PullingAsyncPipelineExecutor::getHeader() const
{
    return lazy_format->getPort(IOutputFormat::PortKind::Main).getHeader();
}

static void threadFunction(PullingAsyncPipelineExecutor::Data & data, size_t num_threads, bool concurrency_control)
{
    try
    {
        data.executor->execute(num_threads, concurrency_control);
    }
    catch (...)
    {
        data.exception = std::current_exception();
        data.has_exception = true;

        /// Finish lazy format in case of exception. Otherwise thread.join() may hung.
        data.lazy_format->finalize();
    }

    data.is_finished = true;
}


void PullingAsyncPipelineExecutor::setCancelCallback(std::function<bool()> callback, uint64_t interactive_timeout_ms_)
{
    cancel_callback = std::move(callback);
    interactive_timeout_ms = interactive_timeout_ms_;
}

void PullingAsyncPipelineExecutor::setExceptionCallback(std::function<void()> callback)
{
    exception_callback = std::move(callback);
}

bool PullingAsyncPipelineExecutor::pull(Chunk & chunk, uint64_t milliseconds)
{
    if (!data)
    {
        data = std::make_unique<Data>();
        data->executor = createExecutor(pipeline.processors, pipeline.process_list_element);
        data->executor->setReadProgressCallback(pipeline.getReadProgressCallback());
        data->executor->setStepProfiler(pipeline.getStepProfiler());
        data->executor->setExceptionCallback(exception_callback);
        data->lazy_format = lazy_format.get();

        auto func = [&]()
        {
            threadFunction(*data, pipeline.getNumThreads(), pipeline.getConcurrencyControl());
        };

        data->thread = ThreadFromGlobalPool(attachedJob(ThreadName::PULLING_ASYNC_EXECUTOR, std::move(func)));

        /// Simulates a consumer that is slow to pull the first chunks, so that the time limit is exceeded while
        /// the result is already sitting in the lazy format. Only a query whose id starts with the prefix is
        /// delayed, so that the failpoint does not affect the queries of concurrently running tests.
        fiu_do_on(FailPoints::pulling_async_pipeline_executor_delay_first_pull,
        {
            if (CurrentThread::getQueryId().starts_with(pulling_async_pipeline_executor_delay_first_pull_query_id_prefix))
                sleepForMilliseconds(2000);
        });
    }

    /// If many chunks can wait, those produced before an exception are returned first. `has_exception` is set after the last
    /// chunk is in the queue, so it is checked before the queue.
    auto rethrow_exception_if_has = [&](bool has_chunk)
    {
        if (data->has_exception && !(lazy_format->buffersSmallChunks() && (has_chunk || lazy_format->hasQueuedChunks())))
            data->rethrowExceptionIfHas();
    };

    rethrow_exception_if_has(false);

    /// Throws when the time limit is exceeded with `timeout_overflow_mode = 'throw'`. With 'break' the partial result
    /// is returned as a success: the execution is cancelled with `CancelledByTimeout`, so the pipeline finishes on
    /// its own, the chunks that are already in the lazy format are pulled as usual, and the format is finalized by
    /// the executor - only then is the end of the data reported.
    if (pipeline.process_list_element && !pipeline.process_list_element->checkTimeLimitSoft())
    {
        data->executor->cancel(IProcessor::CancelReason::CancelledByTimeout);
        pipeline.process_list_element->checkTimeLimit();
    }

    const bool execution_finished = lazy_format ? lazy_format->isFinished() : data->is_finished.load();
    if (execution_finished)
    {
        /// If lazy format is finished, we don't cancel pipeline but wait for main thread to be finished.
        data->is_finished = true;
        /// Wait thread and rethrow exception if any.
        cancel();
        return false;
    }

    /// When a cancel callback is set and no explicit timeout was requested, use the interactive timeout
    /// to periodically poll the callback (e.g. to check for Cancel packets during scalar subquery execution).
    uint64_t effective_timeout = milliseconds;
    if (cancel_callback && milliseconds == 0)
        effective_timeout = interactive_timeout_ms;

    chunk = lazy_format->getChunk(effective_timeout);

    if (cancel_callback)
        cancel_callback();

    rethrow_exception_if_has(static_cast<bool>(chunk));
    return true;
}

bool PullingAsyncPipelineExecutor::pull(Block & block, uint64_t milliseconds)
{
    Chunk chunk;

    if (!pull(chunk, milliseconds))
        return false;

    if (!chunk)
    {
        /// In case if timeout exceeded.
        block.clear();
        return true;
    }

    const size_t num_rows = chunk.getNumRows();
    block = lazy_format->getPort(IOutputFormat::PortKind::Main).getHeader().cloneWithColumns(chunk.detachColumns());

    /// A block takes its number of rows from its columns, so without them it has to be told.
    if (block.columns() == 0)
        block.setRowsWithoutColumns(num_rows);

    if (auto agg_info = chunk.getChunkInfos().get<AggregatedChunkInfo>())
    {
         block.info.bucket_num = agg_info->bucket_num;
         block.info.is_overflows = agg_info->is_overflows;
         block.info.out_of_order_buckets = agg_info->out_of_order_buckets;
    }

    return true;
}

void PullingAsyncPipelineExecutor::cancel()
{
    if (!data)
        return;

    /// Cancel execution if it wasn't finished.
    cancelWithExceptionHandling([&]()
    {
        if (!data->is_finished && data->executor)
            data->executor->cancel(IProcessor::CancelReason::CancelledByUser);
    });

    /// The result is abandoned: a pipeline broken off by a time limit keeps the chunks queued in the lazy format
    /// for the consumer and may be waiting for a free slot in its queue, so the queue is cleared and closed here,
    /// otherwise the join below would wait for a pull that never comes.
    if (lazy_format)
        lazy_format->discardQueuedChunks();

    /// The following code is needed to rethrow exception from PipelineExecutor.
    /// It could have been thrown from pull(), but we will not likely call it again.

    /// Join thread here to wait for possible exception.
    if (data->thread.joinable())
    {
        CPULeaseParkGuard park;
        data->thread.join();
    }

    /// Rethrow exception to not swallow it in destructor.
    data->rethrowExceptionIfHas();
}

void PullingAsyncPipelineExecutor::cancelReading()
{
    if (!data)
        return;

    /// Stop reading from source if pipeline wasn't finished.
    cancelWithExceptionHandling([&]()
    {
        if (!data->is_finished && data->executor)
            data->executor->cancelReading();
    });
}

void PullingAsyncPipelineExecutor::cancelWithExceptionHandling(CancelFunc && cancel_func)
{
    try
    {
        cancel_func();
    }
    catch (...)
    {
        /// Store exception only of during query execution there was no
        /// exception, since only one exception can be re-thrown.
        if (!data->has_exception)
        {
            data->exception = std::current_exception();
            data->has_exception = true;
        }
    }
}

Chunk PullingAsyncPipelineExecutor::getTotals()
{
    return lazy_format->getTotals();
}

Chunk PullingAsyncPipelineExecutor::getExtremes()
{
    return lazy_format->getExtremes();
}

Block PullingAsyncPipelineExecutor::getTotalsBlock()
{
    auto totals = getTotals();

    if (totals.empty())
        return {};

    const auto & header = lazy_format->getPort(IOutputFormat::PortKind::Totals).getHeader();
    return header.cloneWithColumns(totals.detachColumns());
}

Block PullingAsyncPipelineExecutor::getExtremesBlock()
{
    auto extremes = getExtremes();

    if (extremes.empty())
        return {};

    const auto & header = lazy_format->getPort(IOutputFormat::PortKind::Extremes).getHeader();
    return header.cloneWithColumns(extremes.detachColumns());
}

ProfileInfo & PullingAsyncPipelineExecutor::getProfileInfo()
{
    return lazy_format->getProfileInfo();
}

}
