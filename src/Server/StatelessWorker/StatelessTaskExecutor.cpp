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
#include <Core/UUID.h>
#include <Common/OpenTelemetryTraceContext.h>
#include <Common/FailPoint.h>
#include <Common/SipHash.h>
#include <Common/QueryScope.h>
#include <Common/Stopwatch.h>
#include <Common/logger_useful.h>
#include <Common/setThreadName.h>
#include <base/sleep.h>
#include <Common/CurrentThread.h>
#include <Common/getNumberOfCPUCoresToUse.h>
#include <Core/Settings.h>
#include <Core/SettingsEnums.h>
#include <Columns/IColumn.h>
#include <exception>
#include <iterator>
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
    extern const int BAD_ARGUMENTS;
    extern const int FAULT_INJECTED;
    extern const int QUERY_WAS_CANCELLED;
}

namespace FailPoints
{
    extern const char distributed_plan_delay_root_cause_report[];
    extern const char distributed_plan_delay_failed_task_release[];
    extern const char stateless_worker_fail_after_registering_task[];
    extern const char stateless_worker_pause_task_cancel[];
    extern const char stateless_worker_expire_queries[];
    extern const char stateless_worker_task_schedule_fault[];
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

/// The shortest wait between two runs of `expireQueries`.
constexpr auto MIN_EXPIRY_CHECK_INTERVAL = std::chrono::milliseconds(500);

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
    expiry_thread.emplace([this]
    {
        setThreadName(ThreadName::STATELESS_WORKER_QUERY_EXPIRY);
        std::unique_lock lock(expiry_mutex);
        while (!expiry_stopped)
        {
            if (!next_expiry_check)
            {
                expiry_wakeup.wait(lock);
                continue;
            }
            if (const auto due = *next_expiry_check; std::chrono::steady_clock::now() < due)
            {
                expiry_wakeup.wait_until(lock, due);
                continue;
            }
            /// Reset before the run, so a check `scheduleExpiryCheck` asks for meanwhile is kept below.
            next_expiry_check.reset();
            lock.unlock();
            std::optional<std::chrono::steady_clock::time_point> next;
            try
            {
                next = expireQueries();
            }
            catch (...)
            {
                tryLogCurrentException(getLogger("StatelessTaskExecutor"), "Expiring queries");
                next = std::chrono::steady_clock::now() + MIN_EXPIRY_CHECK_INTERVAL;
            }
            lock.lock();
            if (next && (!next_expiry_check || *next < *next_expiry_check))
                next_expiry_check = next;
        }
    });
}

StatelessTaskExecutor::~StatelessTaskExecutor()
{
    {
        std::lock_guard lock(expiry_mutex);
        expiry_stopped = true;
    }
    expiry_wakeup.notify_all();
    if (expiry_thread && expiry_thread->joinable())
        expiry_thread->join();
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

std::optional<String> StatelessTaskExecutor::openQuery(const String & unique_query_id, UInt64 lease_ms)
{
    if (lease_ms < MIN_QUERY_LEASE_MS || lease_ms > MAX_QUERY_LEASE_MS)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The lease of query {} must be between {} and {} ms, got {}", unique_query_id,
            MIN_QUERY_LEASE_MS, MAX_QUERY_LEASE_MS, lease_ms);
    String token = toString(UUIDHelpers::generateV4());
    std::chrono::steady_clock::time_point expires_at;
    {
        std::lock_guard lock(tasks_mutex);
        /// A refused query has no controller here, so refusing it leaves nothing behind.
        if (query_controllers.size() >= max_queries)
        {
            LOG_INFO(getLogger("StatelessTaskExecutor"), "Refusing to open query {}: {} queries are open already", unique_query_id, max_queries);
            return std::nullopt;
        }
        expires_at = query_controllers.emplace(token, std::make_shared<WorkerQueryController>(unique_query_id, lease_ms))
            .first->second->getExpiresAt();
    }
    LOG_DEBUG(getLogger("StatelessTaskExecutor"), "Opened query {} under token {} with a lease of {} ms", unique_query_id, token, lease_ms);
    scheduleExpiryCheck(expires_at);
    return token;
}

WorkerQueryController * StatelessTaskExecutor::findQueryLocked(const String & unique_query_id, const String & token)
{
    auto it = query_controllers.find(token);
    if (it == query_controllers.end() || it->second->isReleased() || it->second->getUniqueQueryId() != unique_query_id)
        return nullptr;
    return it->second.get();
}

StatelessTaskExecutor::StartResult StatelessTaskExecutor::startTasks(const String & unique_query_id, const String & token,
    DistributedQueryTaskBatch batch, const String & unique_temp_file_path, const TaskCollectors & collectors)
{
    const OpenTelemetry::TracingContext & trace_context = OpenTelemetry::CurrentContext();

    struct PreparedTask
    {
        String unique_task_id;
        TaskStatePtr state;
        TaskPromisePtr promise;
        DistributedQueryTaskDescription description;
    };
    VectorWithMemoryTracking<PreparedTask> prepared;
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
            String unique_task_id = makeUniqueTaskId(unique_query_id, task_description.task.task_id);

            auto task_promise = std::make_shared<std::promise<std::optional<TaskFailure>>>();
            auto task_state = std::make_shared<TaskState>();
            task_state->completion_future = task_promise->get_future();
            task_state->collectors = collectors;
            task_state->token = token;
            prepared.push_back({std::move(unique_task_id), std::move(task_state), std::move(task_promise), std::move(task_description)});
        }
    }
    LOG_DEBUG(getLogger("StatelessTaskExecutor"), "Starting a batch of {} tasks of {}", prepared.size(), unique_query_id);

    VectorWithMemoryTracking<PreparedTask *> to_start;
    to_start.reserve(prepared.size());
    {
        std::lock_guard lock(tasks_mutex);
        /// The token is checked and the whole batch registered under one lock, so the batch is registered before `cancelQuery`
        /// closes the token, and cancelled by it, or refused as a whole.
        auto * query = findQueryLocked(unique_query_id, token);
        if (!query || !query->acceptsTasks(std::chrono::steady_clock::now()))
        {
            LOG_INFO(getLogger("StatelessTaskExecutor"), "Refusing {} of the {} tasks of {}: the query is not open under token {}",
                prepared.size(), prepared.size(), unique_query_id, token);
            return StartResult::QueryNotOpen;
        }
        PreparedTask * registering = nullptr;
        try
        {
            for (auto & task : prepared)
            {
                if (!query->addTask(task.unique_task_id))
                {
                    LOG_WARNING(getLogger("StatelessTaskExecutor"), "Ignoring a repeated start of task {}", task.unique_task_id);
                    continue;
                }
                registering = &task;
                task.state->query_wakeup = query->getWakeup();
                if (!tryRegisterTaskLocked(task.unique_task_id, task.state))
                {
                    query->removeTask(task.unique_task_id);
                    registering = nullptr;
                    continue;
                }
                fiu_do_on(FailPoints::stateless_worker_fail_after_registering_task,
                {
                    throw Exception(ErrorCodes::FAULT_INJECTED, "Injected failure after registering task {}", task.unique_task_id);
                });
                to_start.push_back(&task);
                registering = nullptr;
            }
        }
        catch (...)
        {
            /// Nothing of the batch stays registered, so a failed request means that none of its tasks runs.
            auto unregister = [&](const PreparedTask & task) TSA_NO_THREAD_SAFETY_ANALYSIS
            {
                eraseTaskLocked(task.unique_task_id);
                query->removeTask(task.unique_task_id);
            };
            if (registering)
                unregister(*registering);
            for (const auto * task : to_start)
                unregister(*task);
            throw;
        }
        query->renew();
    }

    for (auto * task : to_start)
        scheduleTask(task->unique_task_id, std::move(task->state), std::move(task->promise), std::move(task->description),
            unique_temp_file_path, trace_context);
    return StartResult::Started;
}

void StatelessTaskExecutor::scheduleTask(const String & unique_task_id, TaskStatePtr task_state, TaskPromisePtr task_promise,
    DistributedQueryTaskDescription task_description_, const String & unique_temp_file_path, OpenTelemetry::TracingContext trace_context_)
{
    try
    {
        auto update_progress = [task_progress = task_state->progress](const Progress & progress)
        {
            task_progress->incrementPiecewiseAtomically(progress);
        };

        /// The coordinator learns the cause without waiting until the task frees its resources.
        auto report_failure = [failure_slot = task_state->failure, query_wakeup = task_state->query_wakeup]
        {
            auto failure = currentTaskFailure();
            fiu_do_on(FailPoints::distributed_plan_delay_root_cause_report,
            {
                if (!DistributedQueryCancellation::isConsequence(failure.code))
                    sleepForMilliseconds(1000);
            });
            failure_slot->set(std::move(failure));
            query_wakeup->notify();
        };

        auto task_function = [this, unique_task_id, task_description = std::move(task_description_), distributed_query_id = unique_temp_file_path,
            collectors = task_state->collectors, trace_context = std::move(trace_context_), logs_queue_slot = task_state->logs_queue,
            cancellation = task_state->cancellation, query_wakeup = task_state->query_wakeup, task_promise, update_progress, report_failure] mutable
        {
            /// The promise must be fulfilled strictly after the last log line of this task:
            /// `getStatuses` treats a ready future as a terminal state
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
            query_wakeup->notify();
            onTaskEnded(unique_task_id);
        };

        fiu_do_on(FailPoints::stateless_worker_task_schedule_fault,
        {
            throw Exception(ErrorCodes::FAULT_INJECTED, "Injected failure to schedule task {}", unique_task_id);
        });
        thread_pool.scheduleOrThrow(std::move(task_function));
    }
    catch (...)
    {
        /// The task stays registered and ends as failed, so its status poll reports the cause as for any other failure.
        tryLogCurrentException(getLogger("StatelessTaskExecutor"), fmt::format("Cannot start task {}", unique_task_id));
        task_promise->set_value(currentTaskFailure());
        task_state->query_wakeup->notify();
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
            return TaskStatus{Result::TaskFailing, failure->message, std::move(progress_delta), failure->code, std::move(logs)};
        return TaskStatus{Result::TaskRunnig, "", std::move(progress_delta), 0, std::move(logs)};
    }

    const auto & failure = completion_future.get();
    if (!failure)
        return TaskStatus{Result::TaskFinished, "", std::move(progress_delta), 0, std::move(logs)};
    return TaskStatus{Result::TaskFailed, failure->message, std::move(progress_delta), failure->code, std::move(logs)};
}

bool StatelessTaskExecutor::hasUrgentNewsLocked(const WorkerQueryController & query)
{
    for (const auto & task_id : query.getTaskIds())
    {
        auto it = tasks.find(task_id);
        if (it == tasks.end())
            continue;
        const auto & task_state = *it->second;
        if (task_state.completion_future.wait_for(std::chrono::seconds(0)) == std::future_status::ready
            || (!task_state.failure_reported && task_state.failure->get()))
            return true;
    }
    return false;
}

StatelessTaskExecutor::QueryStatuses StatelessTaskExecutor::getStatuses(const String & unique_query_id, const String & token,
    UInt64 wait_milliseconds, const Strings & acknowledged)
{
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(wait_milliseconds);
    WorkerQueryWakeupPtr wakeup;
    UInt64 seen_version = 0;
    bool reply_now = false;
    {
        std::lock_guard lock(tasks_mutex);
        auto * query = findQueryLocked(unique_query_id, token);
        if (!query || query->expired(std::chrono::steady_clock::now()))
            return {.query_known = false, .tasks = {}};
        query->renew();
        size_t erased = 0;
        for (const auto & task_id : acknowledged)
        {
            if (!query->getTaskIds().contains(task_id))
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Task {} acknowledged under token {} is not a task of query {}", task_id, token, unique_query_id);
            auto it = tasks.find(task_id);
            /// Erased by an earlier request whose reply was lost.
            if (it == tasks.end())
                continue;
            if (it->second->completion_future.wait_for(std::chrono::seconds(0)) != std::future_status::ready)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Task {} is acknowledged before it has ended", task_id);
            eraseTaskLocked(task_id);
            ++erased;
        }
        if (erased != 0)
            LOG_TRACE(getLogger("StatelessTaskExecutor"), "Erased {} acknowledged tasks of query {} under token {}", erased, unique_query_id, token);
        wakeup = query->getWakeup();
        /// Read under the lock before the check, so a change after the check wakes the wait below.
        seen_version = wakeup->getVersion();
        reply_now = hasUrgentNewsLocked(*query);
    }

    if (!reply_now)
        wakeup->waitUntil(seen_version, deadline);

    struct Polled
    {
        String task_id;
        TaskStatePtr state;
        std::shared_future<std::optional<TaskFailure>> completion_future;
    };
    VectorWithMemoryTracking<Polled> polled;
    {
        std::lock_guard lock(tasks_mutex);
        auto * query = findQueryLocked(unique_query_id, token);
        if (!query)
            return {.query_known = false, .tasks = {}};
        for (const auto & task_id : query->getTaskIds())
            if (auto it = tasks.find(task_id); it != tasks.end())
                polled.push_back({task_id, it->second, it->second->completion_future});
    }

    QueryStatuses result;
    VectorWithMemoryTracking<TaskStatusEntry> running;
    for (auto & task : polled)
    {
        auto status = currentStatus(*task.state, task.completion_future);
        if (status.result == Result::TaskFinished || status.result == Result::TaskFailed)
        {
            result.tasks.push_back({std::move(task.task_id), std::move(status)});
            continue;
        }
        /// An ended task is news until it is acknowledged, a failing one until it ends, so a lost reply does not lose its failure,
        /// and a running one when it has new progress or log lines.
        bool news = !status.progress.empty() || (status.logs && status.logs->rows.rows() != 0);
        if (status.result == Result::TaskFailing)
        {
            task.state->failure_reported = true;
            news = true;
        }
        if (news)
            running.push_back({std::move(task.task_id), std::move(status)});
    }
    std::move(running.begin(), running.end(), std::back_inserter(result.tasks));
    return result;
}

std::vector<std::shared_ptr<StatelessTaskExecutor::TaskCancellation>> StatelessTaskExecutor::closeQueryLocked(WorkerQueryController & query)
{
    query.close();
    std::vector<std::shared_ptr<TaskCancellation>> cancellations;
    for (const auto & unique_task_id : query.getTaskIds())
        if (auto it = tasks.find(unique_task_id); it != tasks.end())
            cancellations.push_back(it->second->cancellation);
    return cancellations;
}

void StatelessTaskExecutor::cancelQuery(const String & unique_query_id, const String & token)
{
    std::vector<std::shared_ptr<TaskCancellation>> cancellations;
    {
        std::lock_guard lock(tasks_mutex);
        auto * query = findQueryLocked(unique_query_id, token);
        if (!query)
        {
            LOG_DEBUG(getLogger("StatelessTaskExecutor"), "Cancelling query {}: token {} is unknown", unique_query_id, token);
            return;
        }
        cancellations = closeQueryLocked(*query);
    }
    LOG_DEBUG(getLogger("StatelessTaskExecutor"), "Cancelled the {} tasks of query {} under token {}", cancellations.size(), unique_query_id, token);
    /// Outside the lock: cancelling a task's query runs its processors' `onCancel`, which can block.
    for (const auto & cancellation : cancellations)
        cancellation->cancel();
}

std::vector<std::shared_ptr<StatelessTaskExecutor::TaskCancellation>> StatelessTaskExecutor::releaseQueryLocked(
    const String & token, WorkerQueryController & query)
{
    auto cancellations = closeQueryLocked(query);
    query.release();
    /// Copied: forgetting the query's last task drops the controller.
    const auto task_ids = query.getTaskIds();
    for (const auto & task_id : task_ids)
        forgetTaskLocked(task_id);
    dropQueryIfDoneLocked(token);
    return cancellations;
}

void StatelessTaskExecutor::dropQueryIfDoneLocked(const String & token)
{
    auto it = query_controllers.find(token);
    if (it == query_controllers.end() || !it->second->isReleased())
        return;
    for (const auto & task_id : it->second->getTaskIds())
        if (tasks.contains(task_id))
            return;
    LOG_DEBUG(getLogger("StatelessTaskExecutor"), "Dropped the query controller of {} under token {}", it->second->getUniqueQueryId(), token);
    query_controllers.erase(it);
}

void StatelessTaskExecutor::cleanupQuery(const String & unique_query_id, const String & token)
{
    std::vector<std::shared_ptr<TaskCancellation>> cancellations;
    {
        std::lock_guard lock(tasks_mutex);
        auto * query = findQueryLocked(unique_query_id, token);
        if (!query)
        {
            LOG_DEBUG(getLogger("StatelessTaskExecutor"), "Cleaning up query {}: token {} is unknown", unique_query_id, token);
            return;
        }
        size_t ended = 0;
        size_t running = 0;
        for (const auto & task_id : query->getTaskIds())
        {
            auto it = tasks.find(task_id);
            if (it == tasks.end())
                continue;
            if (it->second->completion_future.wait_for(std::chrono::seconds(0)) == std::future_status::ready)
                ++ended;
            else
                ++running;
        }
        LOG_DEBUG(getLogger("StatelessTaskExecutor"), "Cleaned up query {} under token {}: {} ended tasks dropped, {} tasks still running",
            unique_query_id, token, ended, running);
        cancellations = releaseQueryLocked(token, *query);
    }
    /// Outside the lock, as in `cancelQuery`.
    for (const auto & cancellation : cancellations)
        cancellation->cancel();
}

std::optional<std::chrono::steady_clock::time_point> StatelessTaskExecutor::expireQueries()
{
    const auto now = std::chrono::steady_clock::now();
    bool expire_all = false;
    fiu_do_on(FailPoints::stateless_worker_expire_queries, { expire_all = true; });

    std::optional<std::chrono::steady_clock::time_point> next_check;
    auto check_at = [&](std::chrono::steady_clock::time_point at)
    {
        at = std::max(at, now + MIN_EXPIRY_CHECK_INTERVAL);
        if (!next_check || at < *next_check)
            next_check = at;
    };

    std::vector<std::shared_ptr<TaskCancellation>> cancellations;
    {
        std::lock_guard lock(tasks_mutex);
        std::vector<String> tokens;
        for (const auto & [token, query] : query_controllers)
        {
            /// A released controller is dropped by the end of its last task.
            if (query->isReleased())
                continue;
            if (expire_all || query->expired(now))
                tokens.push_back(token);
            else
                check_at(query->getExpiresAt());
        }
        for (const auto & token : tokens)
        {
            auto & query = *query_controllers.at(token);
            if (query.isOpen())
            {
                auto cancelled = closeQueryLocked(query);
                LOG_WARNING(getLogger("StatelessTaskExecutor"), "Query {} under token {} expired: it was not renewed for {} ms, {} tasks cancelled",
                    query.getUniqueQueryId(), token, query.getLeaseMs(), cancelled.size());
                cancellations.insert(cancellations.end(), cancelled.begin(), cancelled.end());
                check_at(now);
                continue;
            }
            /// Closed by an earlier round, or by `cancel_query`, which comes with most of the lease left, as the coordinator renews
            /// every third of it: either way the final statuses of its tasks could be collected meanwhile.
            LOG_DEBUG(getLogger("StatelessTaskExecutor"), "Dropped expired query {} under token {}", query.getUniqueQueryId(), token);
            auto released = releaseQueryLocked(token, query);
            cancellations.insert(cancellations.end(), released.begin(), released.end());
        }
    }
    /// Outside the lock, as in `cancelQuery`.
    for (const auto & cancellation : cancellations)
        cancellation->cancel();
    return next_check;
}

void StatelessTaskExecutor::scheduleExpiryCheck(std::chrono::steady_clock::time_point at)
{
    std::lock_guard lock(expiry_mutex);
    if (next_expiry_check && *next_expiry_check <= at)
        return;
    next_expiry_check = at;
    expiry_wakeup.notify_all();
}

void StatelessTaskExecutor::forgetTaskLocked(const String & task_id)
{
    auto it = tasks.find(task_id);
    if (it == tasks.end())
        return;
    /// A running task stays registered until it ends, so it is never orphaned and keeps its query's slot until then.
    if (it->second->completion_future.wait_for(std::chrono::seconds(0)) != std::future_status::ready)
    {
        it->second->forget_when_ended = true;
        LOG_DEBUG(getLogger("StatelessTaskExecutor"), "Task {} is forgotten while running, so it is dropped when it ends", task_id);
        return;
    }
    eraseTaskLocked(task_id);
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

bool StatelessTaskExecutor::tryRegisterTaskLocked(const String & unique_task_id, const TaskStatePtr & task_state)
{
    /// A repeated start is ignored: a second run would be orphaned from the cancellation and the status poll.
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

    const String token = it->second->token;
    tasks.erase(it);
    dropQueryIfDoneLocked(token);
    return true;
}

void StatelessTaskExecutor::shutdown()
{
    {
        std::lock_guard lock(expiry_mutex);
        expiry_stopped = true;
    }
    expiry_wakeup.notify_all();
    if (expiry_thread && expiry_thread->joinable())
        expiry_thread->join();

    std::lock_guard lock(tasks_mutex);
    for (auto & [task_id, task_state] : tasks)
        task_state->cancellation->cancel();

    for (auto & [task_id, task_state] : tasks)
        task_state->completion_future.wait();
}

}
