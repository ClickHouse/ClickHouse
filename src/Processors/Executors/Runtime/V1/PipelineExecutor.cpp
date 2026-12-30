#include <memory>
#include <IO/WriteBufferFromString.h>
#include <Common/Scheduler/CostUnit.h>
#include <Common/Scheduler/MemoryReservation.h>
#include <Common/ISlotControl.h>
#include <Common/ThreadPool.h>
#include <Common/CurrentThread.h>
#include <Common/CurrentMetrics.h>
#include <Common/ConcurrencyControl.h>
#include <Common/FiberLocal.h>
#include <Common/Scheduler/CurrentCPULease.h>
#include <Common/Stopwatch.h>
#include <Common/setThreadName.h>
#include <Common/ThreadGroupSwitcher.h>
#include <Common/ThreadStatus.h>
#include <Common/logger_useful.h>
#include <Processors/Executors/Runtime/V1/ExecutionThreadContext.h>
#include <Processors/Executors/Runtime/V1/PipelineExecutor.h>
#include <Processors/QueryPlan/Profiling/Execution/StepProfiler.h>
#include <Processors/Executors/Runtime/V1/ExecutingGraph.h>
#include <QueryPipeline/printPipeline.h>
#include <QueryPipeline/ReadProgressCallback.h>
#include <Processors/ISource.h>
#include <Interpreters/ProcessList.h>
#include <Interpreters/Context.h>
#include <Interpreters/ProcessorsProfileLog.h>
#include <Interpreters/allocateCPUSlots.h>
#include <Common/scope_guard_safe.h>
#include <Common/Exception.h>
#include <Common/OpenTelemetryTraceContext.h>
#include <Core/Settings.h>


namespace CurrentMetrics
{
    extern const Metric QueryPipelineExecutorThreads;
    extern const Metric QueryPipelineExecutorThreadsActive;
    extern const Metric QueryPipelineExecutorThreadsScheduled;
}

namespace DB
{
namespace Setting
{
    extern const SettingsBool log_processors_profiles;
    extern const SettingsBool opentelemetry_trace_processors;
    extern const SettingsSeconds max_execution_time;
}

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace Runtime::V1
{

namespace
{

/// The number of CPU slots of pipeline executors that the current execution context runs on: the slot of the executor whose step
/// the context executes, and the slots of the outer executors if that executor was started from a processor of another one.
/// A slot of any kind counts: a lease of the workload scheduler, a slot of `ConcurrencyControl`,
/// and a slot granted without concurrency control.
/// Private to a stackful coroutine, which can be resumed or unwound on another thread.
constinit FiberLocal<size_t, FiberLocalSlot::EXECUTOR_CPU_SLOTS> executor_cpu_slots_of_current_context;

/// Whether the current thread already runs on a CPU slot, so a single-threaded executor started on it runs on that slot
/// instead of taking a slot of its own. Otherwise every nested executor would be one more allocation of
/// `ConcurrencyControl`: a source that reads each file with its own executor (`file`, `url`, object storages, data lakes)
/// would count as many times as it has streams in `ConcurrencyControl::getFairShare`, and the queries started
/// during such a read would be planned with a single thread.
bool currentThreadRunsOnCPUSlot()
{
    return executor_cpu_slots_of_current_context > 0 || getCurrentCPUSlot();
}

}

// Class helping a thread to deal with acquired workload resources
struct WorkloadResources
{
    // CPU slots lease
    ISlotLease * lease;
    UInt64 last_renew_ns = 0;

    // Memory reservation
    MemoryReservation * reservation;
    MemoryTracker * tracker;

    // The previously published CPU lease, restored on destruction
    ISlotLease * prev_cpu_lease = nullptr;
    bool publishes_lease = false; // moved to the new instance by the move constructor

    // Whether this instance is counted in `executor_cpu_slots_of_current_context`
    bool holds_cpu_slot = false; // moved to the new instance by the move constructor

    WorkloadResources(IAcquiredSlot * cpu_slot, const QueryStatusPtr & status)
        : lease(dynamic_cast<ISlotLease*>(cpu_slot))
        , reservation(status ? status->getMemoryReservation() : nullptr)
        , tracker(status ? status->getMemoryTracker() : nullptr)
    {
        if (cpu_slot)
        {
            executor_cpu_slots_of_current_context = executor_cpu_slots_of_current_context + 1;
            holds_cpu_slot = true;
        }

        if (lease)
        {
            lease->startConsumption();
            last_renew_ns = clock_gettime_ns();
        }

        // Publish own lease. Without one, a nested executor runs on the lease of the outer executor's thread (if any),
        // which stays published, so a non-CPU wait in the nested pipeline parks it.
        prev_cpu_lease = getCurrentCPUSlot();
        if (lease)
        {
            setCurrentCPUSlot(lease);
            publishes_lease = true;
        }
    }

    WorkloadResources(WorkloadResources && other) noexcept
        : lease(other.lease)
        , last_renew_ns(other.last_renew_ns)
        , reservation(other.reservation)
        , tracker(other.tracker)
        , prev_cpu_lease(other.prev_cpu_lease)
        , publishes_lease(other.publishes_lease)
        , holds_cpu_slot(other.holds_cpu_slot)
    {
        other.publishes_lease = false; // the moved-to instance now owns the publication
        other.holds_cpu_slot = false;
    }

    ~WorkloadResources()
    {
        if (publishes_lease)
            setCurrentCPUSlot(prev_cpu_lease);
        if (holds_cpu_slot)
        {
            chassert(executor_cpu_slots_of_current_context > 0);
            executor_cpu_slots_of_current_context = executor_cpu_slots_of_current_context - 1;
        }
    }

    bool isCPULeaseRenewNeeded()
    {
        if (!lease)
            return false;
        UInt64 now_ns = clock_gettime_ns();
        if (now_ns - last_renew_ns < 1000000) // 1 ms: do not renew too often
            return false;
        last_renew_ns = now_ns;
        return true;
    }

    [[nodiscard]] bool renewCPULease() const
    {
        chassert(lease);
        return lease->renew();
    }

    [[nodiscard]] size_t getCPULeaseSlotId() const
    {
        chassert(lease);
        return lease->slot_id;
    }

    [[nodiscard]] bool isMemorySyncNeeded() const
    {
        return reservation && tracker;
    }

    void syncMemory() const
    {
        reservation->syncWithMemoryTracker(tracker);
    }
};


PipelineExecutor::PipelineExecutor(std::shared_ptr<Processors> processors, QueryStatusPtr elem)
    : process_list_element(std::move(elem))
{

    if (process_list_element)
    {
        profile_processors = process_list_element->getContext()->getSettingsRef()[Setting::log_processors_profiles]
            && process_list_element->getContext()->getProcessorsProfileLog();
        trace_processors = process_list_element->getContext()->getSettingsRef()[Setting::opentelemetry_trace_processors];
    }
    try
    {
        graph = std::make_unique<ExecutingGraph>(
            processors, profile_processors, process_list_element ? process_list_element->getMemoryReservation() : nullptr);
    }
    catch (Exception & exception)
    {
        /// A logical error here means the pipeline was built incorrectly: append a dump of it.
        if (exception.code() == ErrorCodes::LOGICAL_ERROR)
        {
            WriteBufferFromOwnString buf;
            printPipeline(*processors, buf);
            buf.finalize();
            exception.addMessage("Query pipeline:\n" + buf.str());
        }

        throw;
    }
    if (process_list_element)
    {
        // Add the pipeline to the QueryStatus at the end to avoid issues if other things throw
        // as that would leave the executor "linked"
        process_list_element->addPipelineExecutor(this);
    }
}

PipelineExecutor::~PipelineExecutor()
{
    detachSpillables();
    if (process_list_element)
        process_list_element->removePipelineExecutor(this);
}

void PipelineExecutor::detachSpillables()
{
    if (auto * reservation = process_list_element ? process_list_element->getMemoryReservation() : nullptr)
        reservation->removeSpillListener(tasks);
    graph->detachSpillables();
}

void PipelineExecutor::cancel(IProcessor::CancelReason reason)
{
    if (reason == IProcessor::CancelReason::NotCancelled)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Pipeline executor cannot be cancelled without a reason");

    /// The first reason wins.
    auto expected = IProcessor::CancelReason::NotCancelled;
    cancel_reason.compare_exchange_strong(expected, reason);
    finish();
    graph->cancel(reason);
}

void PipelineExecutor::accountReadProgressOfCancelledQuery()
{
    const auto reason = cancel_reason.load();
    if (reason == IProcessor::CancelReason::NotCancelled || !read_progress_callback)
        return;

    /// A source can report progress while it is being cancelled. For example, `RemoteSource` reports the
    /// progress that `RemoteQueryExecutor` deferred while a retry of the query was still possible. Scheduling
    /// was stopped before the processors were cancelled, so no job of that source picks this progress up,
    /// and `finalizeExecution` does not get to its sweep for a cancelled or failed query. Without this, the
    /// rows and bytes read by the remote servers would be missing from `system.query_log` and from the quota.
    ///
    /// The query can be cancelled from another thread, which may still be cancelling the processors.
    /// Cancelling them again is a no-op for the ones already cancelled, and it waits for that thread,
    /// so everything the sources report on cancellation is visible below.
    graph->cancel(reason);

    for (const auto & processor : graph->getProcessors())
    {
        if (auto read_progress = processor->getReadProgress())
        {
            if (read_progress->counters.total_rows_approx)
                read_progress_callback->addTotalRowsApprox(read_progress->counters.total_rows_approx);

            if (read_progress->counters.total_bytes)
                read_progress_callback->addTotalBytes(read_progress->counters.total_bytes);

            if (read_progress->counters.read_rows || read_progress->counters.read_bytes)
                read_progress_callback->accountProgressOfCancelledQuery(read_progress->counters.read_rows, read_progress->counters.read_bytes);
        }
    }
}

void PipelineExecutor::cancelWithException(std::exception_ptr cause)
{
    /// Recorded before the callback, which can make the other threads throw because of the cancellation.
    std::call_once(cancel_exception_once, [&]
    {
        cancel_exception = std::move(cause);
        if (exception_callback)
            exception_callback();
    });
    cancel(IProcessor::CancelReason::Exception);
}

void PipelineExecutor::logProcessorsProfile(Int32 exception_code, const String & exception)
{
    if (!profile_processors)
        return;

    const auto & processors = graph->getProcessors();

    VectorWithMemoryTracking<ProcessorsProfileLogInfo> profiles;
    profiles.reserve(processors.size());
    for (const auto & processor : processors)
        profiles.push_back(processor->getProcessorsProfileLogInfo());

    const auto context = process_list_element->getContext();
    logProcessorProfile(context, profiles, exception_code, exception);
    logProcessorsPipeline(context, processors);
}

void PipelineExecutor::logAndRethrowException()
{
    tasks.logLogicalErrors(log);
    if (cancel_exception)
        std::rethrow_exception(cancel_exception);
}

void PipelineExecutor::cancelReading()
{
    if (!cancelled_reading)
    {
        cancelled_reading = true;
        graph->cancel(IProcessor::CancelReason::PartialResult);
    }
}

void PipelineExecutor::finish()
{
    tasks.finish();
}

void PipelineExecutor::execute(size_t num_threads, bool concurrency_control)
{
    /// `QueryStatus` may release its reservation before this executor is destroyed.
    SCOPE_EXIT({ detachSpillables(); });
    /// All the threads have finished by now, whether the execution returns or throws.
    SCOPE_EXIT_SAFE({ accountReadProgressOfCancelledQuery(); });
    if (process_list_element && !process_list_element->checkTimeLimit())
        cancel(IProcessor::CancelReason::CancelledByTimeout);

    num_threads = std::max<size_t>(num_threads, 1);

    /// The only thread is the calling one: it runs on the CPU slot that it already has, as in `executeUntil`.
    if (num_threads == 1 && currentThreadRunsOnCPUSlot())
        concurrency_control = false;

    OpenTelemetry::SpanHolder span("PipelineExecutor::execute()");
    span.addAttribute("clickhouse.thread_num", num_threads);

    try
    {
        executeImpl(num_threads, concurrency_control);
        logAndRethrowException();
        finalizeExecution();
    }
    catch (...)
    {
        span.addAttribute(DB::ExecutionStatus::fromCurrentException());
        finalizeExecution(std::current_exception());
        throw;
    }
}

bool PipelineExecutor::executeUntil(std::atomic_bool * yield_flag)
{
    if (is_execution_finalized)
        return false;

    const auto uncaught_exceptions = std::uncaught_exceptions();
    SCOPE_EXIT({
        if (tasks.isFinished() || std::uncaught_exceptions() > uncaught_exceptions)
            detachSpillables();
    });
    SCOPE_EXIT_SAFE({
        if (tasks.isFinished() || std::uncaught_exceptions() > uncaught_exceptions)
            accountReadProgressOfCancelledQuery();
    });

    try
    {
        if (!is_execution_initialized)
        {
            /// In a processor of an outer executor, the thread already runs on a CPU slot, and so does every step here.
            /// A slot of its own would be a second slot for the same thread: it could wait for the slot that it holds,
            /// and it would be one more allocation in the fair share of the concurrency control.
            initializeExecution(1, /*concurrency_control=*/ !currentThreadRunsOnCPUSlot());

            // Acquire slot until we are done
            single_thread_cpu_slot = cpu_slots->acquire();
            tasks.upscale(single_thread_cpu_slot->slot_id);
            chassert(single_thread_cpu_slot && "Unable to allocate cpu slot for the first thread, but we just allocated at least one slot");

            if (yield_flag && *yield_flag)
                return true;
        }

        executeStepImpl(0, WorkloadResources(single_thread_cpu_slot.get(), process_list_element), yield_flag);

        if (!tasks.isFinished())
            return true;

        /// Execution can be stopped because of exception. Check and rethrow if any.
        logAndRethrowException();
        finalizeExecution();
    }
    catch (...)
    {
        finalizeExecution(std::current_exception());
        throw;
    }

    return false;
}

void PipelineExecutor::setReadProgressCallback(ReadProgressCallbackPtr callback)
{
    read_progress_callback = std::move(callback);
}

void PipelineExecutor::setStepProfiler(StepProfilerPtr step_profiler_)
{
    step_profiler = std::move(step_profiler_);
}

void PipelineExecutor::setExceptionCallback(std::function<void()> callback)
{
    exception_callback = std::move(callback);
}

ISlotLease * PipelineExecutor::getCPULease() const
{
    return dynamic_cast<ISlotLease *>(single_thread_cpu_slot.get());
}

void PipelineExecutor::finalizeExecution(std::exception_ptr exception)
{
    is_execution_finalized = true;

    if (exception)
    {
        logProcessorsProfile(getExceptionErrorCode(exception), getExceptionMessage(exception, /*with_stacktrace=*/ false));
        return;
    }

    /// Stamped before the epilogue the output formats write in `onPipelineFinished` below, which is
    /// not part of the execution.
    if (step_profiler)
    {
        step_profiler->markExecutionFinished();
        step_profiler->addProcessors(graph->getProcessors());
    }

    /// The output formats write their epilogue in `onPipelineFinished` below, and for some of them (`Parquet`,
    /// `ORC`, the parallel formatting) that is a substantial amount of work with its own memory, which used
    /// to be done by the executor threads. It stays within the resource accounting of the query: the CPU slots
    /// are released only after the hooks have run, on every exit path.
    SCOPE_EXIT({
        single_thread_cpu_slot.reset();
        tasks.freeCPU();
        /// No thread spawns anymore: the pool is waited for, or there is no pool.
        cpu_slots.reset();
    });

    for (size_t thread_num = 0; thread_num < tasks.getNumThreads(); ++thread_num)
        tasks.getThreadContext(thread_num).flushWorkIntervals();

    /// Loaded before the check of the time limit: a query that is killed sets its own state before it cancels the
    /// executor, so a reason seen here was already seen by the check.
    const auto reason = cancel_reason.load();

    if (process_list_element)
        process_list_element->checkTimeLimit();

    if (reason != IProcessor::CancelReason::NotCancelled && reason != IProcessor::CancelReason::CancelledByTimeout)
    {
        logProcessorsProfile(/*exception_code=*/ 0, /*exception=*/ {});
        return;
    }

    /// `checkTimeLimit` above has not thrown, so with `timeout_overflow_mode = 'break'` the partial result
    /// is returned to the client as a success, and the pipeline has to be finalized as usual - in particular,
    /// the output format has to write its epilogue, otherwise the response would be truncated. The only
    /// difference is that the processors were stopped in the middle of the execution, so not all of them are
    /// finished, and the "pipeline stuck" check does not apply.
    const bool stopped_in_the_middle = reason == IProcessor::CancelReason::CancelledByTimeout;

    if (!stopped_in_the_middle && !graph->isAllFinished())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Pipeline stuck. Current state:\n{}\n{}", graph->dump(), tasks.dump());

    for (const auto & processor : graph->getProcessors())
    {
        /// Some executors might have reported progress as part of their finish() call
        /// For example, when reading from parallel replicas the coordinator will cancel the queries as soon as it
        /// enough data (on LIMIT), but as the progress report is asynchronous it might not be reported until the
        /// connection is cancelled and all packets drained
        /// To cover these cases we check if there is any pending progress in the processors to report
        if (read_progress_callback)
        {
            if (auto read_progress = processor->getReadProgress())
            {
                if (read_progress->counters.total_rows_approx)
                    read_progress_callback->addTotalRowsApprox(read_progress->counters.total_rows_approx);

                if (read_progress->counters.total_bytes)
                    read_progress_callback->addTotalBytes(read_progress->counters.total_bytes);

                /// We are finalizing the execution, so no need to call onProgress if there is nothing to report
                if (read_progress->counters.read_rows || read_progress->counters.read_bytes)
                    read_progress_callback->onProgress(read_progress->counters.read_rows, read_progress->counters.read_bytes, read_progress->limits);
            }
        }
    }

    /// Everything that can still fail the query is checked before the output formats write their epilogue:
    /// once a format has committed its footer, a late exception could not be reported through the format
    /// any more (it is already finalized), and the client would get a complete-looking successful response
    /// for a failed query. The memory reservation is synced with the memory tracker one last time here, as
    /// the executor threads do after every processor, so that `MEMORY_RESERVATION_KILLED` is still reported
    /// as a failure; the time limit was checked above. The allocations of the epilogues themselves are still
    /// limited by the memory tracker of the query, which throws from within the format, before it is marked
    /// as finalized.
    WorkloadResources resources(nullptr, process_list_element);
    if (resources.isMemorySyncNeeded())
        resources.syncMemory();

    /// The whole progress of the query is known at this point, so the output formats can write their epilogue.
    for (const auto & processor : graph->getProcessors())
        processor->onPipelineFinished();

    /// A query killed while the output formats wrote their epilogue may have got an incomplete result (the parallel
    /// formatting drops the rows it has not written yet when it is cancelled), so it must not be reported as a success.
    if (process_list_element)
        process_list_element->throwIfKilled();

    logProcessorsProfile(/*exception_code=*/ 0, /*exception=*/ {});
}

void PipelineExecutor::executeSingleThread(size_t thread_num, WorkloadResources && resources)
{
    executeStepImpl(thread_num, std::move(resources));

#ifndef NDEBUG
    auto & context = tasks.getThreadContext(thread_num);
    LOG_TEST(log,
              "Thread finished. Total time: {} sec. Execution time: {} sec. Processing time: {} sec. Wait time: {} sec.",
              static_cast<double>(context.total_time_ns) / 1e9,
              static_cast<double>(context.execution_time_ns) / 1e9,
              static_cast<double>(context.processing_time_ns) / 1e9,
              static_cast<double>(context.wait_time_ns) / 1e9);
#endif
}

void PipelineExecutor::executeStepImpl(size_t thread_num, WorkloadResources && resources_, std::atomic_bool * yield_flag)
{
#ifndef NDEBUG
    Stopwatch total_time_watch;
#endif

    WorkloadResources resources(std::move(resources_));

    auto & context = tasks.getThreadContext(thread_num);

    /// A pipeline outside of the process list (e.g. of a merge or a mutation) stops when its thread group is cancelled,
    /// but not one nested in a query of the process list (e.g. of a `Buffer` flush): a `KILL` of the query does not cancel it.
    bool check_thread_group_cancellation = false;
    if (!process_list_element)
    {
        auto query_context = CurrentThread::tryGetQueryContext();
        check_thread_group_cancellation = !query_context || !query_context->getProcessListElementSafe();
    }

    /// Kept between the executed tasks, so that memory is not allocated after executing every task.
    Queue queue;
    Queue async_queue;
    ExecutingGraph::UpdateNodeBuffers update_node_buffers;

    while (!tasks.isFinished())
    {
        if (resources.reservation && tasks.takeSpillNotification())
        {
            Queue spill_queue;
            graph->scheduleSpills(spill_queue, thread_num);
            tasks.pushSpillTasks(spill_queue, thread_num);
        }

        /// A locally assigned task bypasses the queue, but still checks spill notifications above.
        if (!tasks.isFinished() && !context.hasTask())
            tasks.tryGetTask(context);

        if (!tasks.isFinished() && context.hasTask())
        {
            /// This thread owns the node while its task is executed, so nothing else changes the spill target.
            auto * spill_target = resources.reservation ? context.getTask()->spill_target : nullptr;
            if (!context.executeTask(spill_target))
                cancelWithException(context.getException());

            if (tasks.isFinished())
                break;

            if (process_list_element && !process_list_element->checkTimeLimitSoft())
            {
                cancel(IProcessor::CancelReason::CancelledByTimeout);
                break;
            }

            if (check_thread_group_cancellation)
            {
                try
                {
                    CurrentThread::checkIfNotCancelled();
                }
                catch (...)
                {
                    context.setException(std::current_exception());
                    cancelWithException(std::current_exception());
                    break;
                }
            }

#ifndef NDEBUG
            Stopwatch processing_time_watch;
#endif

            /// Try to execute neighbour processor.
            {
                /// The queues are emptied by `pushTasks`, unless it was not called or stopped because the execution is finished.
                while (!queue.empty())
                    queue.pop();
                while (!async_queue.empty())
                    async_queue.pop();

                /// Prepare processor after execution.
                bool updated = false;
                try
                {
                    updated = graph->updateNode(*context.getTask(), queue, async_queue, update_node_buffers, thread_num)
                        == ExecutingGraph::UpdateNodeStatus::Done;
                }
                catch (...)
                {
                    context.setException(std::current_exception());
                    cancelWithException(std::current_exception());
                }

                /// Release the buffers of `updateNode` now if they have grown too large,
                /// because this thread may wait for the next task for a long time.
                update_node_buffers.reset();

                /// The queues are drained by `pushTasks` but keep their capacity; release it if they have grown too large.
                bool release_queues = queue.size() + async_queue.size() > ExecutingGraph::UpdateNodeBuffers::max_kept_capacity;

                /// Push other tasks to global queue.
                if (updated)
                {
                    try
                    {
                        tasks.pushTasks(queue, async_queue, context);
                    }
                    catch (...)
                    {
                        cancelWithException(std::current_exception());
                        throw;
                    }
                }
                else
                {
                    /// The execution is being cancelled, maybe by a thread that has not finished the tasks yet. The task
                    /// has been prepared again, so it must not be executed again unless the graph schedules it.
                    context.setTask(nullptr);
                }

                if (release_queues)
                {
                    queue = Queue();
                    async_queue = Queue();
                }
            }

#ifndef NDEBUG
            context.processing_time_ns += processing_time_watch.elapsed();
#endif


            /// Upscaling: threads requested by `pushTasks` wait in `tasks` until their CPU slots are granted,
            /// so a slot granted later (e.g. released by another query) still gets a thread.
            if (pool && tasks.hasThreadsToSpawn())
            {
                try
                {
                    spawnThreads({});
                }
                catch (...)
                {
                    /// spawnThreads can throw an exception, for example CANNOT_SCHEDULE_TASK or RESOURCE_ACCESS_DENIED.
                    /// We should cancel execution properly before rethrow.
                    cancelWithException(std::current_exception());
                    throw;
                }
            }

            /// Preemption and downscaling.
            if (resources.isCPULeaseRenewNeeded())
            {
                try
                {
                    // Preemption point. Renewal could block execution due to CPU overload.
                    // It may trigger callbacks to tasks.preempt() and tasks.resume()
                    if (!resources.renewCPULease())
                    {
                        tasks.downscale(resources.getCPULeaseSlotId());
                        /// The slot may be granted again later: start a thread for it then.
                        tasks.requestThreads(1);
                        break; // Downscaling. Unable to renew the lease - thread should stop (but could be rerun later).
                    }
                }
                catch (...)
                {
                    /// renewCPULease() can throw an exception, for example RESOURCE_ACCESS_DENIED.
                    /// We should cancel execution properly before rethrow.
                    cancelWithException(std::current_exception());
                    throw;
                }
            }

            /// Memory reservation management
            if (resources.isMemorySyncNeeded())
            {
                try
                {
                    resources.syncMemory();
                }
                catch (...)
                {
                    /// syncMemory() can throw an exception, for example MEMORY_RESERVATION_KILLED.
                    /// We should cancel execution properly before rethrow.
                    cancelWithException(std::current_exception());
                    throw;
                }
            }

            /// We have executed single processor. Check if we need to yield execution.
            if (yield_flag && *yield_flag)
                break;
        }
    }

#ifndef NDEBUG
    context.total_time_ns += total_time_watch.elapsed();
    context.wait_time_ns = context.total_time_ns - context.execution_time_ns - context.processing_time_ns;
#endif
}

/// Properly allocate CPU slots or lease for the thread pool
SlotAllocationPtr PipelineExecutor::allocateCPU(size_t num_threads, bool concurrency_control, bool lazy_allocation)
{
    if (concurrency_control)
    {
        return allocateCPUSlots(num_threads, lazy_allocation, /*blocking=*/ true,
            {
                .on_preempt = [this](size_t slot_id) { tasks.preempt(slot_id); },
                .on_resume = [this](size_t slot_id) { tasks.resume(slot_id); },
            });
    }

    /// If concurrency control is not used we should not even count threads as competing.
    /// To avoid counting them in ConcurrencyControl, we create dummy slot allocation.
    return std::make_shared<GrantedAllocation>(num_threads);
}

void PipelineExecutor::initializeExecution(size_t num_threads, bool concurrency_control)
{
    is_execution_initialized = true;

    if (step_profiler)
        step_profiler->markExecutionStarted();

    /// Read the flag ONCE. A config reload mid-initialization would otherwise split a
    /// single query between lazy and eager strategies (e.g. allocate lazy with max=1 but
    /// then start from the full `setMax` target, stranding subsequent setMax as a no-op).
    const bool lazy_allocation = ConcurrencyControl::instance().getLazyAllocation();

    cpu_slots = allocateCPU(num_threads, concurrency_control, lazy_allocation);

    Queue queue;
    Queue async_queue;
    graph->initializeExecution(queue, async_queue, num_threads, process_list_element ? process_list_element->getContext() : nullptr, step_profiler.get());

    /// use_threads should reflect number of thread spawned and can grow with tasks.upscale(...).
    /// Starting from 1 instead of 0 is to tackle the single thread scenario, where no upscale() will
    /// be invoked but actually 1 thread used.

    tasks.init(num_threads, 1, cpu_slots, profile_processors, trace_processors,
        read_progress_callback.get(), step_profiler.get(), process_list_element.get());
    const size_t initial_parallel = tasks.fill(queue, async_queue);
    if (auto * reservation = process_list_element ? process_list_element->getMemoryReservation() : nullptr)
        reservation->addSpillListener(tasks);

    /// For multi-source pipelines (e.g. UNION ALL of N subqueries) this prevents the pipeline from being
    /// stuck single-threaded if the master's first task happens not to push more work.
    tasks.initDesiredThreads(lazy_allocation, initial_parallel);

    /// The eager path spawns a thread for every granted slot, as many as the pipeline width allows.
    tasks.requestThreads(lazy_allocation ? std::max<size_t>(initial_parallel, 1) : num_threads);

    /// A thread runs one job until the execution ends or it is downscaled, so no thread is kept for reuse.
    if (num_threads > 1)
        pool = std::make_unique<ThreadPool>(
            CurrentMetrics::QueryPipelineExecutorThreads,
            CurrentMetrics::QueryPipelineExecutorThreadsActive,
            CurrentMetrics::QueryPipelineExecutorThreadsScheduled,
            num_threads,
            /*max_free_threads=*/ 0,
            /*queue_size=*/ num_threads);
}

void PipelineExecutor::spawnThreads(AcquiredSlotPtr slot)
{
    while (true)
    {
        if (!slot)
            slot = cpu_slots->tryAcquire();
        if (!slot)
            return;

        size_t thread_num = slot->slot_id;

        /// Count of threads in use should be updated for proper finish() condition.
        /// `upscale` returns the remaining headroom for spawning. Even when >0 we spawn
        /// one thread per iteration and re-enter `upscale` after the next `tryAcquire`.
        const size_t remaining_capacity = tasks.upscale(thread_num);

        /// Start new thread
        pool->scheduleOrThrowOnError(attachedJob(ThreadName::QUERY_ASYNC_EXECUTOR, [this, thread_num, my_slot = std::move(slot)]
        {
            try
            {
                executeSingleThread(thread_num, WorkloadResources(my_slot.get(), process_list_element));
            }
            catch (...)
            {
                /// In case of exception from executor itself, stop other threads.
                tasks.getThreadContext(thread_num).setException(std::current_exception());
                cancelWithException(std::current_exception());
            }
        }));

        slot.reset(); // To make tidy build happy (bugprone-use-after-move)

        if (remaining_capacity == 0)
            return;
    }
}

void PipelineExecutor::executeImpl(size_t num_threads, bool concurrency_control)
{
    initializeExecution(num_threads, concurrency_control);

    try
    {
        if (num_threads > 1)
        {
            // Start at least one thread on the first CPU slot
            spawnThreads(cpu_slots->acquire());
            tasks.processAsyncTasks();
            pool->wait();
        }
        else
        {
            auto slot = cpu_slots->acquire();
            tasks.upscale(slot->slot_id);
            executeSingleThread(slot->slot_id, WorkloadResources(slot.get(), process_list_element));
        }
    }
    catch (...)
    {
        tryLogCurrentException(__PRETTY_FUNCTION__);

        cancelWithException(std::current_exception());
        if (pool)
            pool->wait();

        std::rethrow_exception(cancel_exception);
    }
}

}

}
