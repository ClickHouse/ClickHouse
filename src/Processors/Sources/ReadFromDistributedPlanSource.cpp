#include <Processors/Sources/ReadFromDistributedPlanSource.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <QueryPipeline/DistributedPlanExecutor.h>
#include <Interpreters/Context.h>
#include <Interpreters/ProcessList.h>
#include <Processors/Chunk.h>
#include <Common/CurrentThread.h>
#include <Common/Exception.h>
#include <base/scope_guard.h>

#if defined(OS_LINUX) || defined(OS_DARWIN)
#include <Common/Epoll.h>
#endif

namespace DB
{

namespace ErrorCodes
{
    extern const int TIMEOUT_EXCEEDED;
}

void ReadFromDistributedPlanSource::cleanupLocked()
{
    if (cleaned_up)
        return;
    /// Mark cleaned up before the call so a throwing cleanup is not retried.
    cleaned_up = true;
    /// The cleanup records the outcomes of the tasks it cancels; afterwards this source reports the
    /// failure, if any, and the result reader reports one it records later.
    SCOPE_EXIT(cancellation->markExecutionFinished());
    if (distributed_query_executor)
        distributed_query_executor->stop();
}

std::optional<Chunk> ReadFromDistributedPlanSource::tryGenerate()
{
    std::lock_guard lock(executor_mutex);

    /// Cancelled (via onCancel or by the result reader) or already finished - stop without
    /// launching/continuing work.
    if (cleaned_up || cancellation->isCancelled())
    {
        cleanupLocked();
        /// A failing task cancels the query too. Report its exception instead of reporting end of
        /// data, which would turn the failure into a silently truncated result.
        cancellation->rethrowIfFailed();
        return std::nullopt;
    }

    try
    {
        if (!started)
        {
            started = true;
            distributed_query_executor = createDistributedQueryExecutor(
                unique_query_id, distributed_query_plan, task_to_host_map, CurrentThread::tryGetQueryContext(), cancellation, cancellation->getWakeup(),
                [progress = task_progress, wakeup = cancellation->getWakeup()](const Progress & value)
                {
                    if (!value.read_rows && !value.read_bytes && !value.total_rows_to_read && !value.total_bytes_to_read)
                        return;
                    progress->incrementPiecewiseAtomically(value);
                    /// Wake the source to report it at once, not at the end of its poll interval.
                    notifyStageWakeup(wakeup);
                });
            distributed_query_executor->start();
        }

#if defined(OS_LINUX) || defined(OS_DARWIN)
        /// `prepare` waits for the stages in the async queue, so do not block an execution thread here.
        const UInt64 stage_poll_timeout_ms = 0;
#else
        const UInt64 stage_poll_timeout_ms = 100;
#endif
        if (distributed_query_executor->execute(stage_poll_timeout_ms))
        {
            cleanupLocked();
            /// The result reader may have lost its connection meanwhile and recorded that here.
            cancellation->rethrowIfFailed();
            return std::nullopt;
        }
    }
    catch (...)
    {
        /// Record the failure before the cleanup cancels the exchanges, so their consumers
        /// rethrow this root cause.
        cancellation->recordCurrentException();
        cleanupLocked();
        /// The cleanup may have recorded the root cause of the exception caught here, e.g. the task
        /// failure behind a closed connection, so report the recorded failure.
        cancellation->rethrowIfFailed();
        throw;
    }

#if defined(OS_LINUX) || defined(OS_DARWIN)
    waiting_for_stages = true;
#endif

    return Chunk();
}

std::optional<ISource::ReadProgress> ReadFromDistributedPlanSource::getReadProgress()
{
    /// The cleanup gets the last progress of the tasks, and a cancellation can run it on another thread, so a cancelled
    /// query reports its progress only once the cleanup is done.
    if (cancellation->isCancelled())
    {
        std::lock_guard lock(executor_mutex);
        cleanupLocked();
    }

    const Progress value = task_progress->fetchAndResetPiecewiseAtomically();
    if (value.total_rows_to_read)
        addTotalRowsApprox(value.total_rows_to_read);
    if (value.total_bytes_to_read)
        addTotalBytes(value.total_bytes_to_read);
    if (value.read_rows || value.read_bytes)
        progress(value.read_rows, value.read_bytes);
    return ISource::getReadProgress();
}

void ReadFromDistributedPlanSource::onPipelineFinished()
{
    /// The pipeline can finish without this source reaching `cleanupLocked`: it stops reading once the result is complete,
    /// e.g. with `result_overflow_mode = 'break'`. End the spans now, before the `query` span. Not the cleanup: it can wait
    /// for the tasks to be torn down, and this runs before the output format writes its end.
    std::lock_guard lock(executor_mutex);
    if (distributed_query_executor)
        distributed_query_executor->finishSpans();
}

IProcessor::Status ReadFromDistributedPlanSource::prepare()
{
    auto status = ISource::prepare();

#if defined(OS_LINUX) || defined(OS_DARWIN)
    /// `Ready` means `work` would be called next, but the stages are still running and there is
    /// nothing for it to do until the poll interval elapses. Give the execution thread back.
    if (status == Status::Ready && waiting_for_stages)
        return Status::Async;
#endif

    return status;
}

#if defined(OS_LINUX) || defined(OS_DARWIN)
std::tuple<int, uint32_t, Int64> ReadFromDistributedPlanSource::scheduleForEvent()
{
    /// Wake on the executor's notification, and fall back to the interval so a state change that
    /// does not notify still gets noticed.
    return {cancellation->getWakeup()->fd(), EPOLLIN | EPOLLERR, stage_poll_interval_ms};
}

void ReadFromDistributedPlanSource::onAsyncJobReady()
{
    /// Drains nothing when the interval fired instead of a notification; the fd is non-blocking.
    cancellation->getWakeup()->drain();
    waiting_for_stages = false;
}
#endif

void ReadFromDistributedPlanSource::onCancel() noexcept
{
    /// Signal first (lock-free) so an in-flight start()/execute() returns promptly, then tear down
    /// under the lock. Without active cleanup, cancellation is only seen on the next tryGenerate,
    /// which may never come once the pipeline is cancelled.
    cancellation->cancel();
    try
    {
        /// Stopped by `max_execution_time`: record the timeout, ranked like `tryGenerate` records it, so it replaces only a
        /// lower-ranked failure recorded before. Not a kill's exception (`KILL QUERY`, the client's Cancel): a cancellation.
        if (query_status)
            query_status->checkTimeLimit();
    }
    catch (...)
    {
        if (getCurrentExceptionCode() == ErrorCodes::TIMEOUT_EXCEEDED)
            cancellation->recordCurrentException();
    }
    try
    {
        /// Wake exchange waiters before taking the lock: the lock holder itself may be blocked
        /// on an exchange or on a stage whose tasks are, and would never release it otherwise.
        cancelDistributedQueryInMemoryExchanges(unique_query_id, cancellation->getFailure());
        std::lock_guard lock(executor_mutex);
        cleanupLocked();
    }
    catch (...)
    {
        tryLogCurrentException(__PRETTY_FUNCTION__);
    }
}

}
