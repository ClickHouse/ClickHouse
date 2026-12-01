#include <Server/StatelessWorker/StatelessTaskExecutor.h>
#include <QueryPipeline/DistributedPlanExecutor.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Interpreters/Context.h>
#include <Interpreters/ProcessList.h>
#include <Interpreters/ClientInfo.h>
#include <Parsers/ASTSelectQuery.h>
#include <Disks/DiskObjectStorage/ObjectStorages/ObjectStorageFactory.h>
#include <Core/Block.h>
#include <Common/Exception.h>
#include <Common/OpenTelemetryTraceContext.h>
#include <Common/FailPoint.h>
#include <Common/SipHash.h>
#include <Common/QueryScope.h>
#include <Common/Stopwatch.h>
#include <Common/logger_useful.h>
#include <base/sleep.h>
#include <Common/CurrentThread.h>
#include <Common/getNumberOfCPUCoresToUse.h>
#include <Core/Settings.h>
#include <Core/SettingsEnums.h>
#include <Columns/IColumn.h>
#include <exception>
#include <mutex>

namespace CurrentMetrics
{
    extern const Metric StatelessWorkerThreads;
    extern const Metric StatelessWorkerThreadsActive;
    extern const Metric StatelessWorkerThreadsScheduled;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int FAULT_INJECTED;
    extern const int QUERY_WAS_CANCELLED;
}

namespace FailPoints
{
    extern const char distributed_plan_delay_root_cause_report[];
    extern const char distributed_plan_delay_failed_task_release[];
    extern const char stateless_worker_fail_after_registering_task[];
    extern const char stateless_worker_pause_task_cancel[];
}

namespace Setting
{
    extern const SettingsLogsLevel send_logs_level;
    extern const SettingsString send_logs_source_regexp;
    extern const SettingsUInt64 distributed_plan_max_buffered_log_rows;
    extern const SettingsMaxThreads max_threads;
}

/// TODO: move
std::pair<ObjectStoragePtr, String> getObjectStorageForTemporaryFiles(const String & unique_temp_file_path, ContextPtr context);

namespace
{

/// The in-flight exception as the initiator reports it. Not `what()`: for a Poco exception that is
/// only the exception's name.
StatelessTaskExecutor::TaskFailure currentTaskFailure()
{
    return {
        getCurrentExceptionCode(),
        getCurrentExceptionMessage(/*with_stacktrace=*/ false, /*check_embedded_stacktrace=*/ false, /*with_extra_info=*/ false, /*with_version=*/ false)};
}

}

void StatelessTaskExecutor::FailureSlot::set(TaskFailure failure_)
{
    std::lock_guard lock(mutex);
    failure = std::move(failure_);
}

std::optional<StatelessTaskExecutor::TaskFailure> StatelessTaskExecutor::FailureSlot::get() const
{
    std::lock_guard lock(mutex);
    return failure;
}

void StatelessTaskExecutor::TaskCancellation::cancel()
{
    std::shared_ptr<QueryStatus> running_query;
    {
        std::lock_guard lock(mutex);
        cancelled = true;
        running_query = query.lock();
    }
    /// Cancels as `KILL QUERY` does: the running executor stops at once.
    if (running_query)
    {
        FailPointInjection::pauseFailPoint(FailPoints::stateless_worker_pause_task_cancel);
        running_query->cancelQuery(CancelReason::CANCELLED_BY_USER);
    }
}

bool StatelessTaskExecutor::TaskCancellation::setQuery(std::weak_ptr<QueryStatus> query_)
{
    std::lock_guard lock(mutex);
    query = std::move(query_);
    return !cancelled;
}

void StatelessTaskExecutor::StatusChanges::notify()
{
    /// Taking the mutex orders the change before a waiter's check of it.
    {
        std::lock_guard lock(mutex);
    }
    changed.notify_all();
}

void StatelessTaskExecutor::LogsQueueSlot::set(InternalTextLogsQueuePtr logs_queue_)
{
    std::lock_guard lock(mutex);
    logs_queue = std::move(logs_queue_);
}

InternalTextLogsQueuePtr StatelessTaskExecutor::LogsQueueSlot::get() const
{
    std::lock_guard lock(mutex);
    return logs_queue;
}

StatelessTaskExecutor::StatelessTaskExecutor(size_t max_queries_)
    : max_queries(max_queries_)
    , thread_pool(
        CurrentMetrics::StatelessWorkerThreads,
        CurrentMetrics::StatelessWorkerThreadsActive,
        CurrentMetrics::StatelessWorkerThreadsScheduled,
        GlobalThreadPool::instance().getMaxThreads(), /*max_free_threads=*/ 0, /*queue_size=*/ 0)
{
}

StatelessTaskExecutor::~StatelessTaskExecutor()
{
    /// The task jobs use the members declared after `thread_pool` when they end.
    thread_pool.wait();
}

struct StatelessTaskExecutor::TaskSetup
{
    ContextMutablePtr query_context;
    ObjectStoragePtr object_storage;
    String object_storage_path;
    InternalTextLogsQueuePtr logs_queue;
    LogsLevel client_logs_level = LogsLevel::none;
};

StatelessTaskExecutor::TaskSetup StatelessTaskExecutor::setupTask(const String & unique_task_id, const DistributedQueryTaskDescription & task_description, const String & unique_temp_file_path, const TaskCollectors & collectors, const OpenTelemetry::TracingContext & trace_context)
{
    ContextPtr global_context = Context::getGlobalContextInstance();
    ContextMutablePtr query_context = Context::createCopy(global_context);
    query_context->makeQueryContext();
    {
        /// Start from the context's client info rather than a default-constructed one:
        /// `makeQueryContext` filled the zero client version with this server's own version,
        /// and a fragment can still read a `Distributed` table, in which case
        /// `RemoteQueryExecutor` refuses to forward an unknown (zero) initiator version.
        ClientInfo client_info = query_context->getClientInfo();
        client_info.current_query_id = unique_task_id;
        client_info.query_kind = ClientInfo::QueryKind::SECONDARY_QUERY;
        client_info.distributed_depth = 1;
        client_info.initial_query_id = task_description.initial_query_id;
        client_info.client_trace_context = trace_context;
        query_context->setClientInfo(client_info);
    }

    /// Apply the initiator's settings so the worker honors query limits and execution-affecting
    /// settings. Limits (e.g. max_rows_to_read, max_rows_in_join) are enforced per task, so each
    /// fragment stays under the limit but the whole query may exceed it by up to the bucket count.
    /// Force make_distributed_plan off: the worker runs an already-split local fragment.
    query_context->applySettingsChanges(task_description.settings_changes);
    query_context->setSetting("make_distributed_plan", false);
    query_context->setSetting("enable_cascades_optimizer", false);

    /// The initiator sends `max_threads` only as the user's cap, which may still exceed this worker's cores.
    if (const UInt64 worker_cores = getNumberOfCPUCoresToUse(); query_context->getSettingsRef()[Setting::max_threads] > worker_cores)
        query_context->setSetting("max_threads", worker_cores);

    TaskSetup setup;
    std::tie(setup.object_storage, setup.object_storage_path) = getObjectStorageForTemporaryFiles(unique_temp_file_path, query_context);

    /// Collect logs only when the coordinator asked for them and `send_logs_level` is not `none`.
    setup.client_logs_level = query_context->getSettingsRef()[Setting::send_logs_level];
    if (collectors.logs && setup.client_logs_level != LogsLevel::none)
    {
        /// Bound the buffer so a stalled or slow status poll cannot grow it without limit; 0 means
        /// unbounded (the default capacity is never reached in practice).
        const UInt64 max_buffered_log_rows = query_context->getSettingsRef()[Setting::distributed_plan_max_buffered_log_rows];
        setup.logs_queue = max_buffered_log_rows != 0
            ? std::make_shared<InternalTextLogsQueue>(max_buffered_log_rows)
            : std::make_shared<InternalTextLogsQueue>(); /// default capacity: effectively unbounded
        setup.logs_queue->max_priority = Poco::Logger::parseLevel(query_context->getSettingsRef()[Setting::send_logs_level].toString());
        setup.logs_queue->setSourceRegexp(query_context->getSettingsRef()[Setting::send_logs_source_regexp]);
    }
    setup.query_context = std::move(query_context);
    return setup;
}

StatelessTaskExecutor::Result StatelessTaskExecutor::startTask(const String & unique_task_id, DistributedQueryTaskDescription task_description, const String & unique_temp_file_path, const TaskCollectors & collectors)
{
    auto task_promise = std::make_shared<std::promise<std::optional<TaskFailure>>>();
    auto task_state = std::make_shared<TaskState>();
    task_state->completion_future = task_promise->get_future();
    task_state->collectors = collectors;

    {
        std::lock_guard lock(tasks_mutex);
        if (!tryRegisterTaskLocked(unique_task_id, task_state))
            return Result::Ok;
    }

    scheduleTask(unique_task_id, std::move(task_state), std::move(task_promise), std::move(task_description), unique_temp_file_path, OpenTelemetry::CurrentContext());
    return Result::Ok;
}

bool StatelessTaskExecutor::startTasks(const String & unique_query_id, DistributedQueryTaskBatch batch, const String & unique_temp_file_path, const TaskCollectors & collectors)
{
    const OpenTelemetry::TracingContext & trace_context = OpenTelemetry::CurrentContext();
    size_t task_count = 0;
    for (const auto & stage : batch.stages)
        task_count += stage.tasks.size();
    LOG_DEBUG(getLogger("StatelessTaskExecutor"), "Starting a batch of {} tasks of {}", task_count, unique_query_id);

    for (auto & stage : batch.stages)
    {
        for (auto & [task, stream_sources] : stage.tasks)
        {
            DistributedQueryTaskDescription task_description;
            task_description.initial_query_id = batch.initial_query_id;
            task_description.serialized_query_plan = stage.serialized_query_plan;
            task_description.exchanges = batch.exchanges;
            task_description.settings_changes = batch.settings_changes;
            task_description.serialization_version = batch.serialization_version;
            task_description.exchange_stream_sources = std::move(stream_sources);
            task_description.task = std::move(task);
            const String unique_task_id = makeUniqueTaskId(unique_query_id, task_description.task.task_id);

            auto task_promise = std::make_shared<std::promise<std::optional<TaskFailure>>>();
            auto task_state = std::make_shared<TaskState>();
            task_state->completion_future = task_promise->get_future();
            task_state->collectors = collectors;
            task_state->unique_query_id = unique_query_id;

            {
                std::lock_guard lock(tasks_mutex);
                if (cancelled_queries.contains(unique_query_id))
                {
                    LOG_DEBUG(getLogger("StatelessTaskExecutor"), "Ignoring task {}: its query was cancelled", unique_task_id);
                    continue;
                }
                auto controller = query_controllers.find(unique_query_id);
                /// A query without a controller has no task here, so refusing it leaves nothing behind.
                if (controller == query_controllers.end() && query_controllers.size() >= max_queries)
                {
                    LOG_INFO(getLogger("StatelessTaskExecutor"), "Refusing the tasks of {}: {} queries run already", unique_query_id, max_queries);
                    return false;
                }
                if (!tryRegisterTaskLocked(unique_task_id, task_state))
                    continue;
                try
                {
                    if (controller == query_controllers.end())
                    {
                        controller = query_controllers.emplace(unique_query_id, std::make_shared<WorkerQueryController>(unique_query_id)).first;
                        LOG_DEBUG(getLogger("StatelessTaskExecutor"), "Created the query controller of {}", unique_query_id);
                    }
                    controller->second->addTask(unique_task_id);
                    fiu_do_on(FailPoints::stateless_worker_fail_after_registering_task,
                    {
                        throw Exception(ErrorCodes::FAULT_INJECTED, "Injected failure after registering task {}", unique_task_id);
                    });
                }
                catch (...)
                {
                    /// Otherwise the task stays registered with a broken promise, which its status polls rethrow.
                    eraseTaskLocked(unique_task_id);
                    throw;
                }
            }

            scheduleTask(unique_task_id, std::move(task_state), std::move(task_promise), std::move(task_description), unique_temp_file_path, trace_context);
        }
    }
    return true;
}

void StatelessTaskExecutor::scheduleTask(const String & unique_task_id, TaskStatePtr task_state, TaskPromisePtr task_promise,
    DistributedQueryTaskDescription task_description_, const String & unique_temp_file_path, OpenTelemetry::TracingContext trace_context_)
{
    auto update_progress = [task_progress = task_state->progress](const Progress & progress)
    {
        task_progress->incrementPiecewiseAtomically(progress);
    };

    /// The coordinator learns the cause without waiting until the task frees its resources.
    auto report_failure = [failure_slot = task_state->failure]
    {
        auto failure = currentTaskFailure();
        fiu_do_on(FailPoints::distributed_plan_delay_root_cause_report,
        {
            if (!DistributedQueryCancellation::isConsequence(failure.code))
                sleepForMilliseconds(1000);
        });
        failure_slot->set(std::move(failure));
    };

    auto task_function = [this, unique_task_id, task_description = std::move(task_description_), distributed_query_id = unique_temp_file_path,
        collectors = task_state->collectors, trace_context = std::move(trace_context_), logs_queue_slot = task_state->logs_queue,
        cancellation = task_state->cancellation, changes = status_changes, task_promise, update_progress, report_failure] mutable
    {
        /// The promise must be fulfilled strictly after the last log line of this task:
        /// `getStatus` treats a ready future as a terminal state
        std::optional<TaskFailure> task_failure;
        try
        {
            /// Set up on the task's thread, so the dispatch reply does not wait for it.
            auto [query_context, object_storage, object_storage_path, logs_queue, client_logs_level]
                = setupTask(unique_task_id, task_description, distributed_query_id, collectors, trace_context);
            logs_queue_slot->set(logs_queue);

            auto query_scope = QueryScope::create(query_context);

            if (logs_queue)
                CurrentThread::attachInternalTextLogsQueue(logs_queue, client_logs_level);
            try
            {
                Stopwatch start_watch(CLOCK_MONOTONIC);
                ASTSelectQuery ast_stub; /// FIXME: this is only used to populate query_kind
                auto query_plan_hash = sipHash64(*task_description.serialized_query_plan);
                /// Process-list insertion can throw (query limit); keep it inside the try.
                auto process_list_entry = query_context->getProcessList().insert(task_description.task.task_id, query_plan_hash, &ast_stub, query_context, start_watch.getStart(), false);
                query_context->setProcessListElement(process_list_entry->getQueryStatus());
                if (!cancellation->setQuery(process_list_entry->getQueryStatus()))
                    throw Exception(ErrorCodes::QUERY_WAS_CANCELLED, "Task {} was cancelled before it started", task_description.task.task_id);

                /// A dispatched task is by definition not the initiator's in-process execution, so its
                /// exchanges use the streaming/persisted transports rather than in-memory queues.
                doExecuteTask(task_description, object_storage, object_storage_path, distributed_query_id, query_context,
                    /*execute_locally=*/false, /*is_cancelled=*/ {}, update_progress, report_failure);
            }
            catch (...)
            {
                /// Log while still attached to the thread group, so the failure summary reaches
                /// the client's log stream along with the exception context the query machinery
                /// already logged from inside doExecuteTask.
                tryLogCurrentException(getLogger("StatelessTaskExecutor"),
                    fmt::format("Task {} failed", task_description.task.task_id));

                task_failure = currentTaskFailure();
                /// Models a task that frees its resources long after its exchange connections close.
                if (!DistributedQueryCancellation::isConsequence(task_failure->code))
                    fiu_do_on(FailPoints::distributed_plan_delay_failed_task_release, { sleepForMilliseconds(5000); });
            }
        }
        catch (...)
        {
            tryLogCurrentException(__PRETTY_FUNCTION__);
            task_failure = currentTaskFailure();
        }
        task_promise->set_value(task_failure);
        changes->notify();
        onTaskEnded(unique_task_id);
    };

    try
    {
        thread_pool.scheduleOrThrow(std::move(task_function));
    }
    catch (...)
    {
        /// The pool refused the task (e.g. saturated or shutting down). Drop the
        /// half-published entry so `get_status` doesn't report "running" forever
        /// for a task no thread is executing, and complete the promise with the
        /// scheduling exception so future waiters fail fast.
        task_promise->set_value(currentTaskFailure());
        std::lock_guard lock(tasks_mutex);
        eraseTaskLocked(unique_task_id);
        throw;
    }
}

namespace
{

/// Drains the queue. `begin_offset` is the number of lines handed to earlier replies; unset when logs are not collected.
std::optional<TaskLogsPayload> drainLogs(const InternalTextLogsQueuePtr & logs_queue, StatelessTaskExecutor::ForwardedLogsCounter & forwarded_logs)
{
    if (!logs_queue)
        return std::nullopt;

    std::lock_guard lock(forwarded_logs.mutex);
    const auto logs = logs_queue->drainAll();
    MutableColumns columns = InternalTextLogsQueue::getSampleColumns();
    for (const auto & log_line : logs)
    {
        for (std::size_t col_id{0}; col_id < columns.size(); ++col_id)
        {
            const auto & col = log_line[col_id];
            columns[col_id]->insertRangeFrom(*col, 0, col->size());
        }
    }

    TaskLogsPayload result;
    result.rows = InternalTextLogsQueue::getSampleBlock();
    result.rows.setColumns(std::move(columns));

    result.begin_offset = forwarded_logs.count;
    forwarded_logs.count += result.rows.rows();
    result.dropped_total = logs_queue->dropped_logs.load(std::memory_order_relaxed);
    return result;
}

}

StatelessTaskExecutor::TaskStatus StatelessTaskExecutor::currentStatus(
    const TaskState & task_state, const std::shared_future<std::optional<TaskFailure>> & completion_future)
{
    /// The task sets its promise after its last log line, so a ready future seen first means every line is drained.
    const bool ended = !completion_future.valid() || completion_future.wait_for(std::chrono::seconds(0)) == std::future_status::ready;
    auto logs = drainLogs(task_state.logs_queue->get(), *task_state.forwarded_logs);
    Progress progress_delta = task_state.progress->fetchAndResetPiecewiseAtomically();

    if (!ended)
    {
        if (auto failure = task_state.failure->get())
            return TaskStatus{Result::TaskFailing, failure->message, std::move(progress_delta), failure->code, std::move(logs), task_state.collectors};
        return TaskStatus{Result::TaskRunnig, "", std::move(progress_delta), 0, std::move(logs), task_state.collectors};
    }

    const auto & failure = completion_future.get();
    if (!failure)
        return TaskStatus{Result::TaskFinished, "", std::move(progress_delta), 0, std::move(logs), task_state.collectors};
    return TaskStatus{Result::TaskFailed, failure->message, std::move(progress_delta), failure->code, std::move(logs), task_state.collectors};
}

StatelessTaskExecutor::TaskStatus StatelessTaskExecutor::getStatus(const String & task_id, UInt64 wait_milliseconds)
{
    TaskStatePtr task_state;
    std::shared_future<std::optional<TaskFailure>> completion_future;
    {
        std::lock_guard lock(tasks_mutex);
        auto it = tasks.find(task_id);
        if (it == tasks.end())
            return TaskStatus{Result::UnknownTaskId, "", {}, 0, std::nullopt, {}};
        task_state = it->second;
        completion_future = task_state->completion_future;
    }

    if (completion_future.valid())
        completion_future.wait_for(std::chrono::milliseconds(wait_milliseconds));
    return currentStatus(*task_state, completion_future);
}

std::vector<StatelessTaskExecutor::TaskStatus> StatelessTaskExecutor::getStatuses(const Strings & task_ids, UInt64 wait_milliseconds)
{
    struct Polled
    {
        TaskStatePtr state;
        std::shared_future<std::optional<TaskFailure>> completion_future;
    };
    std::vector<Polled> polled(task_ids.size());
    {
        std::lock_guard lock(tasks_mutex);
        for (size_t i = 0; i < task_ids.size(); ++i)
        {
            if (auto it = tasks.find(task_ids[i]); it != tasks.end())
            {
                polled[i].state = it->second;
                polled[i].completion_future = it->second->completion_future;
            }
        }
    }
    /// As `getStatus`, a task that ends or is unknown ends the wait; a failing task is reported when the wait ends.
    auto changed = [&polled]
    {
        for (const auto & task : polled)
        {
            if (!task.state || !task.completion_future.valid()
                || task.completion_future.wait_for(std::chrono::seconds(0)) == std::future_status::ready)
                return true;
        }
        return false;
    };
    {
        std::unique_lock lock(status_changes->mutex);
        status_changes->changed.wait_for(lock, std::chrono::milliseconds(wait_milliseconds), changed);
    }

    std::vector<TaskStatus> statuses;
    statuses.reserve(polled.size());
    for (const auto & task : polled)
    {
        if (task.state)
            statuses.push_back(currentStatus(*task.state, task.completion_future));
        else
            statuses.push_back(TaskStatus{Result::UnknownTaskId, "", {}, 0, std::nullopt, {}});
    }
    return statuses;
}

StatelessTaskExecutor::Result StatelessTaskExecutor::cancelTask(const String & task_id)
{
    std::shared_ptr<TaskCancellation> cancellation;
    {
        std::lock_guard lock(tasks_mutex);
        auto it = tasks.find(task_id);
        if (it == tasks.end())
        {
            if (cancelled_before_start.insert(task_id).second)
            {
                LOG_DEBUG(getLogger("StatelessTaskExecutor"), "Remembering cancelled unknown task {}, so a late start is ignored", task_id);
                cancelled_before_start_order.push_back(task_id);
                if (cancelled_before_start_order.size() > MAX_CANCELLED_BEFORE_START)
                {
                    cancelled_before_start.erase(cancelled_before_start_order.front());
                    cancelled_before_start_order.pop_front();
                }
            }
            return Result::UnknownTaskId;
        }
        cancellation = it->second->cancellation;
    }
    /// Outside the lock: cancelling the task's query runs its processors' `onCancel`, which can block.
    cancellation->cancel();

    return Result::Ok;
}

void StatelessTaskExecutor::cancelQuery(const String & unique_query_id)
{
    std::vector<std::shared_ptr<TaskCancellation>> cancellations;
    {
        std::lock_guard lock(tasks_mutex);
        if (cancelled_queries.insert(unique_query_id).second)
        {
            cancelled_queries_order.push_back(unique_query_id);
            if (cancelled_queries_order.size() > MAX_CANCELLED_QUERIES)
            {
                cancelled_queries.erase(cancelled_queries_order.front());
                cancelled_queries_order.pop_front();
            }
        }
        if (auto controller = query_controllers.find(unique_query_id); controller != query_controllers.end())
            for (const auto & unique_task_id : controller->second->getTaskIds())
                cancellations.push_back(tasks.at(unique_task_id)->cancellation);
    }
    LOG_DEBUG(getLogger("StatelessTaskExecutor"), "Cancelling the {} tasks of {}", cancellations.size(), unique_query_id);
    /// Outside the lock, as in `cancelTask`.
    for (const auto & cancellation : cancellations)
        cancellation->cancel();
}

StatelessTaskExecutor::Result StatelessTaskExecutor::forgetTask(const String & task_id)
{
    std::lock_guard lock(tasks_mutex);
    return forgetTaskLocked(task_id);
}

StatelessTaskExecutor::Result StatelessTaskExecutor::forgetTaskLocked(const String & task_id)
{
    auto it = tasks.find(task_id);
    if (it == tasks.end())
        return Result::UnknownTaskId;
    /// A running task stays registered until it ends, so it is never orphaned and keeps its query's slot until then.
    if (it->second->completion_future.wait_for(std::chrono::seconds(0)) != std::future_status::ready)
    {
        it->second->forget_when_ended = true;
        LOG_DEBUG(getLogger("StatelessTaskExecutor"), "Task {} is forgotten while running, so it is dropped when it ends", task_id);
        return Result::Ok;
    }
    eraseTaskLocked(task_id);
    return Result::Ok;
}

void StatelessTaskExecutor::onTaskEnded(const String & unique_task_id) noexcept
{
    try
    {
        std::lock_guard lock(tasks_mutex);
        if (auto it = tasks.find(unique_task_id); it != tasks.end() && it->second->forget_when_ended)
            eraseTaskLocked(unique_task_id);
    }
    catch (...)
    {
        tryLogCurrentException(__PRETTY_FUNCTION__);
    }
}

void StatelessTaskExecutor::forgetQuery(const String & unique_query_id)
{
    std::lock_guard lock(tasks_mutex);
    auto controller = query_controllers.find(unique_query_id);
    if (controller == query_controllers.end())
        return;
    /// Copied: forgetting the query's last ended task drops the controller.
    const auto task_ids = controller->second->getTaskIds();
    for (const auto & task_id : task_ids)
        forgetTaskLocked(task_id);
}

bool StatelessTaskExecutor::tryRegisterTaskLocked(const String & unique_task_id, const TaskStatePtr & task_state)
{
    /// A start comes once, so its id is dropped here.
    if (cancelled_before_start.erase(unique_task_id))
    {
        LOG_DEBUG(getLogger("StatelessTaskExecutor"), "Ignoring the start of task {}: it was cancelled before the start arrived", unique_task_id);
        return false;
    }
    /// A repeated start is ignored: a second run would be orphaned from `cancel` and `forget`.
    if (!tasks.try_emplace(unique_task_id, task_state).second)
    {
        LOG_WARNING(getLogger("StatelessTaskExecutor"), "Ignoring duplicate start for already running task {}", unique_task_id);
        return false;
    }
    return true;
}

bool StatelessTaskExecutor::eraseTaskLocked(const String & unique_task_id)
{
    auto it = tasks.find(unique_task_id);
    if (it == tasks.end())
        return false;

    const String & unique_query_id = it->second->unique_query_id;
    if (!unique_query_id.empty())
    {
        auto controller = query_controllers.find(unique_query_id);
        if (controller != query_controllers.end() && controller->second->removeTask(unique_task_id))
        {
            LOG_DEBUG(getLogger("StatelessTaskExecutor"), "Dropped the query controller of {}", unique_query_id);
            query_controllers.erase(controller);
        }
    }
    tasks.erase(it);
    return true;
}

void StatelessTaskExecutor::shutdown()
{
    std::lock_guard lock(tasks_mutex);
    for (auto & [task_id, task_state] : tasks)
        task_state->cancellation->cancel();

    for (auto & [task_id, task_state] : tasks)
        task_state->completion_future.wait();
}

}
