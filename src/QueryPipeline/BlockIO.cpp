#include <QueryPipeline/BlockIO.h>
#include <Common/CurrentThread.h>
#include <Common/FailPoint.h>
#include <Common/LockMemoryExceptionInThread.h>
#include <Interpreters/ProcessList.h>

#include <string_view>

namespace DB
{

namespace FailPoints
{
extern const char completed_pipeline_pause_before_teardown[];
}

namespace
{

constexpr std::string_view completed_pipeline_pause_before_teardown_query_id_prefix
    = "completed_pipeline_pause_failpoint_";

}

void BlockIO::resetPipeline(bool cancel)
{
    if (cancel)
        pipeline.cancel();
    pipeline.reset();
}

void BlockIO::reset()
{
    /** process_list_entries should be destroyed after in, after out and after pipeline,
      *  since in, out and pipeline contain pointer to objects inside process_list_entry (query-level MemoryTracker for example),
      *  which could be used before destroying of in and out.
      *
      *  However, QueryStatus inside process_list_entry holds shared pointers to streams for some reason.
      *  Streams must be destroyed before storage locks, storages and contexts inside pipeline,
      *  so releaseQueryStreams() is required.
      */
    /// TODO simplify it all

    /// Reset the pipeline before releasing workload resources: pipeline threads hold raw pointers
    /// to `MemoryReservation` (see `WorkloadResources` in `PipelineExecutor`), so the reservation
    /// must outlive them.
    resetPipeline(/*cancel=*/false);
    releaseWorkloadResources();
    process_list_entries.clear();

    /// TODO Do we need also reset callbacks? In which order?
}

BlockIO & BlockIO::operator= (BlockIO && rhs) /// NOLINT(hicpp-noexcept-move,performance-noexcept-move-constructor)
{
    if (this == &rhs)
        return *this;

    /// Explicitly reset fields, so everything is destructed in right order
    reset();

    process_list_entries    = std::move(rhs.process_list_entries);
    pipeline                = std::move(rhs.pipeline);
    insert_query            = std::move(rhs.insert_query);

    finalize_query_pipeline = std::move(rhs.finalize_query_pipeline);
    finish_callbacks        = std::move(rhs.finish_callbacks);
    exception_callbacks     = std::move(rhs.exception_callbacks);
    cancel_callbacks        = std::move(rhs.cancel_callbacks);
    rollback_callbacks      = std::move(rhs.rollback_callbacks);

    null_format             = rhs.null_format;
    dispatched              = rhs.dispatched;
    requires_synchronous_insert = rhs.requires_synchronous_insert;
    query_scope             = std::move(rhs.query_scope);
    result_progress_reported = rhs.result_progress_reported;

    return *this;
}

BlockIO::~BlockIO()
{
    /// The teardown allocates, and an exception must not leave a destructor.
    LockMemoryExceptionInThread lock_memory_tracker(VariableContext::Global);
    reset();
}

void BlockIO::onFinish(std::chrono::system_clock::time_point finish_time)
{
    /// Release the query slot as early as possible: until it is released the query keeps occupying a
    /// concurrency slot even though the client already considers the query finished, which can needlessly
    /// block the next query. This is safe while the pipeline is still running because pipeline threads do
    /// not touch the query slot.
    /// The memory reservation is different: pipeline threads hold raw pointers to it (see `WorkloadResources`
    /// in `PipelineExecutor`) and read it until the pipeline is finalized below, so releasing it here would
    /// be a data race. It is released a bit later instead — the extra hold is brief and harmless.
    releaseQuerySlot();

    /// The teardown below releases the table locks the interpreter moved into the pipeline's
    /// resources, and a patch sink's lightweight update lock: after it, neither is held.
    if (pipeline.completed() && FailPointInjection::hasAnyFailPointBeenRegistered()
        && CurrentThread::getQueryId().starts_with(completed_pipeline_pause_before_teardown_query_id_prefix))
        FailPointInjection::pauseFailPoint(FailPoints::completed_pipeline_pause_before_teardown);

    if (finalize_query_pipeline)
    {
        QueryPipelineFinalizedInfo query_pipeline_finalized_info = finalize_query_pipeline(std::move(pipeline));
        query_pipeline_finalized_info.result_progress_reported = result_progress_reported;
        for (const auto & callback : finish_callbacks)
            callback(query_pipeline_finalized_info, finish_time);
    }
    else
        resetPipeline(/*cancel=*/false);

    /// Safe now: the pipeline (and its threads) have been finalized and joined.
    releaseMemoryReservation();
}

void BlockIO::onException(bool log_as_error)
{
    setAllDataSent();

    for (const auto & callback : exception_callbacks)
        callback(log_as_error, pipeline);

    /// Stop the pipeline before releasing workload resources: pipeline threads hold raw
    /// pointers to `MemoryReservation` and call `syncWithMemoryTracker` between processors.
    resetPipeline(/*cancel=*/true);
    releaseWorkloadResources();

    for (const auto & callback : rollback_callbacks)
        callback();
}

void BlockIO::onCancelOrConnectionLoss()
{
    /// Stop the pipeline before releasing workload resources: pipeline threads hold raw
    /// pointers to `MemoryReservation` and call `syncWithMemoryTracker` between processors.
    resetPipeline(/*cancel=*/true);
    releaseWorkloadResources();

    /// After the pipeline has been stopped, so that its threads have flushed their counters.
    for (const auto & callback : cancel_callbacks)
        callback();

    for (const auto & callback : rollback_callbacks)
        callback();
}

void BlockIO::setAllDataSent() const
{
    /// The following queries does not have process_list_entry:
    /// - SHOW PROCESSLIST
    for (const auto & entry : process_list_entries)
    {
        if (entry)
            entry->getQueryStatus()->setAllDataSent();
    }
}

void BlockIO::releaseWorkloadResources() const
{
    /// If the query executed an external query, we need to release all query slots
    for (const auto & entry : process_list_entries)
    {
        if (entry)
            entry->getQueryStatus()->releaseWorkloadResources();
    }
}

void BlockIO::releaseQuerySlot() const
{
    for (const auto & entry : process_list_entries)
    {
        if (entry)
            entry->getQueryStatus()->releaseQuerySlot();
    }
}

void BlockIO::releaseMemoryReservation() const
{
    for (const auto & entry : process_list_entries)
    {
        if (entry)
            entry->getQueryStatus()->releaseMemoryReservation();
    }
}

}
