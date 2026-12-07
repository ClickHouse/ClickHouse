#include <QueryPipeline/RemoteTaskTracker.h>

#include <Server/StatelessWorker/StatelessWorkerClient.h>
#include <Interpreters/Context.h>
#include <Interpreters/ProcessList.h>
#include <Common/CurrentMetrics.h>
#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/ProfileEvents.h>
#include <Common/ThreadGroupSwitcher.h>
#include <Common/logger_useful.h>
#include <Common/setThreadName.h>
#include <Poco/Exception.h>
#include <Poco/Message.h>

#include <algorithm>
#include <chrono>

namespace CurrentMetrics
{
    extern const Metric TaskTrackerThreads;
    extern const Metric TaskTrackerThreadsActive;
    extern const Metric TaskTrackerThreadsScheduled;
}

namespace ProfileEvents
{
    extern const Event DistributedPlanQueryCancelRequests;
    extern const Event DistributedPlanQueryCleanupRequests;
    extern const Event DistributedPlanQueryRenewRequests;
    extern const Event DistributedPlanTaskStatusRequests;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int FAULT_INJECTED;
    extern const int INCORRECT_DATA;
    extern const int LOGICAL_ERROR;
    extern const int RECEIVED_ERROR_FROM_REMOTE_IO_SERVER;
}

namespace FailPoints
{
    extern const char distributed_plan_status_poll_pause_before_snapshot[];
    extern const char distributed_plan_status_poll_snapshot_fault[];
    extern const char distributed_plan_cancel_query_lost[];
}

RemoteTaskTracker::RemoteTaskTracker(size_t workers, String unique_query_id_, ContextPtr context_, DistributedQueryCancellationPtr cancellation_, StageWakeupPtr stage_wakeup_, LoggerPtr logger_)
    : workers_count(workers)
    , unique_query_id(std::move(unique_query_id_))
    , context(std::move(context_))
    , query_status(context->getProcessListElement())
    , cancellation(std::move(cancellation_))
    , stage_wakeup(std::move(stage_wakeup_))
    , thread_pool(CurrentMetrics::TaskTrackerThreads, CurrentMetrics::TaskTrackerThreadsActive, CurrentMetrics::TaskTrackerThreadsScheduled,
        workers, workers, /*queue_size=*/ 0)
    , logger(std::move(logger_))
{
}

RemoteTaskTracker::~RemoteTaskTracker()
{
    /// wait() joins the status-check threads (needed: it runs while logger/lock/context are
    /// still alive), but it can rethrow a stored worker exception, which must not escape a
    /// destructor.
    try
    {
        thread_pool.wait();
    }
    catch (...)
    {
        tryLogCurrentException(__PRETTY_FUNCTION__);
    }
}

void RemoteTaskTracker::registerTask(const String & stage_name, RunningTaskInfo task_info)
{
    auto task_name = task_info.task_id;
    std::lock_guard g(lock);
    registered_tasks.try_emplace(task_name, RegisteredTask{stage_name, std::move(task_info), /*sent=*/ false, std::nullopt});

    if (!all_stages.contains(stage_name))
        all_stages[stage_name] = std::make_shared<StageInfo>(stage_name);
    all_stages[stage_name]->started_tasks++;
}

void RemoteTaskTracker::startPolling(const String & stage_name, const String & task_name)
{
    String endpoint_uri;
    {
        std::lock_guard g(lock);
        if (cancel_started)
            return;
        auto task_it = registered_tasks.find(task_name);
        if (task_it == registered_tasks.end())
            return;
        const auto & task_info = task_it->second.info;
        auto & worker = polled_workers[task_info.endpoint_uri];
        worker.tasks.push_back({stage_name, task_info});
        if (worker.polling)
            return;
        worker.polling = true;
        endpoint_uri = task_info.endpoint_uri;
    }

    try
    {
        /// `this`: the destructor joins `thread_pool` before the members are destroyed.
        thread_pool.scheduleOrThrow([this, endpoint_uri]
        {
            ThreadGroupSwitcher switcher(thread_group, ThreadName::DISTRIBUTED_QUERY_TASK);
            pollWorker(endpoint_uri);
        });
    }
    catch (...)
    {
        stopPolling(endpoint_uri);
        recordFailure(std::current_exception());
    }
}

bool RemoteTaskTracker::waitForStage(const String & stage_name, std::optional<UInt64> timeout_ms)
{
    LOG_TRACE(logger, "Waiting for stage {} to finish", stage_name);
    renewIdleWorkers();

    std::shared_future<void> finished;
    {
        std::lock_guard g(lock);

        auto & stage = all_stages.at(stage_name);

        /// Is already finished?
        if (stage->started_tasks == stage->finished_tasks)
            return true;

        /// Create a future that will be signaled by the last finishing task of this stage
        if (!stage_results.contains(stage_name))
            stage_results[stage_name] = stage->promise.get_future();

        finished = stage_results.at(stage_name);
    }

    bool stage_finished = false;
    if (timeout_ms.has_value())
    {
        stage_finished = (finished.wait_for(std::chrono::milliseconds(timeout_ms.value())) == std::future_status::ready);
    }
    else
    {
        /// Poll with timeout instead of blocking indefinitely, so that
        /// checkCancelled can detect worker failures stored in first_exception.
        while (finished.wait_for(std::chrono::milliseconds(100)) != std::future_status::ready)
            checkCancelled();
        stage_finished = true;
    }
    checkCancelled();
    return stage_finished;
}

std::optional<String> RemoteTaskTracker::addOpenedWorker(const String & endpoint_uri, const String & token, UInt64 lease_ms)
{
    std::lock_guard g(lock);
    if (cancel_started)
        return std::nullopt;
    auto [it, _] = opened_workers.try_emplace(endpoint_uri,
        OpenedWorker{.token = token, .lease_ms = lease_ms, .renewed_at = std::chrono::steady_clock::now()});
    return it->second.token;
}

bool RemoteTaskTracker::cancelStarted()
{
    std::lock_guard g(lock);
    return cancel_started;
}

String RemoteTaskTracker::workerToken(const String & endpoint_uri)
{
    std::lock_guard g(lock);
    auto it = opened_workers.find(endpoint_uri);
    return it == opened_workers.end() ? String{} : it->second.token;
}

void RemoteTaskTracker::markRenewed(const String & endpoint_uri)
{
    std::lock_guard g(lock);
    if (auto it = opened_workers.find(endpoint_uri); it != opened_workers.end())
        it->second.renewed_at = std::chrono::steady_clock::now();
}

/// TODO AI made this decision: idle workers are renewed from `waitForStage`, after a third of their lease without a request.
void RemoteTaskTracker::renewIdleWorkers()
{
    VectorWithMemoryTracking<std::pair<String, String>> to_renew;
    {
        std::lock_guard g(lock);
        if (cancel_started)
            return;
        const auto now = std::chrono::steady_clock::now();
        for (const auto & [endpoint_uri, worker] : opened_workers)
        {
            if (worker.lease_ms != 0 && now - worker.renewed_at >= std::chrono::milliseconds(worker.lease_ms / 3))
                to_renew.emplace_back(endpoint_uri, worker.token);
        }
    }
    for (const auto & [endpoint_uri, token] : to_renew)
    {
        ProfileEvents::increment(ProfileEvents::DistributedPlanQueryRenewRequests);
        bool known = true;
        try
        {
            known = renewQuery(endpoint_uri, unique_query_id, token, context);
            markRenewed(endpoint_uri);
        }
        catch (...)
        {
            /// The status polls and the next renewal tell whether the worker is gone.
            tryLogCurrentException(logger, fmt::format("Renewing query {} on {}", unique_query_id, endpoint_uri), LogsLevel::warning);
        }
        if (!known)
            recordFailure(std::make_exception_ptr(Exception(ErrorCodes::RECEIVED_ERROR_FROM_REMOTE_IO_SERVER,
                "The stateless worker {} does not know query {} any more: it restarted, or the query expired", endpoint_uri, unique_query_id)));
    }
}

bool RemoteTaskTracker::markSent(const Strings & task_ids)
{
    std::lock_guard g(lock);
    if (cancel_started)
        return false;
    for (const auto & task_id : task_ids)
    {
        auto it = registered_tasks.find(task_id);
        if (it == registered_tasks.end())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Sending task {}, which was never registered", task_id);
        it->second.sent = true;
    }
    return true;
}

void RemoteTaskTracker::cancel()
{
    ThreadPool teardown_pool(CurrentMetrics::TaskTrackerThreads, CurrentMetrics::TaskTrackerThreadsActive, CurrentMetrics::TaskTrackerThreadsScheduled,
        workers_count, /*max_free_threads=*/ 0, /*queue_size=*/ 0);
    MapWithMemoryTracking<String, VectorWithMemoryTracking<RunningTaskInfo>> unfinished_tasks_by_worker;
    MapWithMemoryTracking<String, String> worker_tokens;
    {
        std::lock_guard g(lock);
        if (cancel_started)
            return;
        /// Copied before `cancel_started` is set; when the copy throws, nothing is torn down, and the workers expire the query.
        /// Every worker the query was opened on gets an entry, also when all its tasks have ended.
        for (const auto & [endpoint_uri, worker] : opened_workers)
        {
            worker_tokens.emplace(endpoint_uri, worker.token);
            unfinished_tasks_by_worker[endpoint_uri];
        }
        /// A sent task's worker was opened before the task was marked sent.
        for (const auto & [_, task] : registered_tasks)
        {
            if (task.sent && !task.hasEnded())
                unfinished_tasks_by_worker[task.info.endpoint_uri].push_back(task.info);
        }
        cancel_started = true;
        for (auto & [_, worker] : polled_workers)
            worker.tasks.clear();
    }

    /// Models `cancel_query` requests that do not reach the workers: only the cleanup stops their tasks.
    fiu_do_on(FailPoints::distributed_plan_cancel_query_lost,
    {
        for (auto & worker_tasks : unfinished_tasks_by_worker)
            worker_tasks.second.clear();
    });

    for (auto & [endpoint_uri, unfinished] : unfinished_tasks_by_worker)
    {
        try
        {
            teardown_pool.scheduleOrThrow([this, endpoint_uri, token = worker_tokens.at(endpoint_uri), worker_tasks = std::move(unfinished)] mutable
            {
                ThreadGroupSwitcher switcher(thread_group, ThreadName::DISTRIBUTED_QUERY_TASK);
                tearDownWorker(endpoint_uri, token, std::move(worker_tasks));
            });
        }
        catch (...)
        {
            tryLogCurrentException(__PRETTY_FUNCTION__, fmt::format("Cannot tear down the tasks on {}: they are not cancelled or forgotten", endpoint_uri));
        }
    }
    teardown_pool.wait();
}

void RemoteTaskTracker::recordTaskFailureOnce(const RunningTaskInfo & task, const DistributedQueryTaskStatus & task_status)
{
    {
        std::lock_guard g(lock);
        if (tasks_with_recorded_failure.contains(task.task_id))
            return;
    }
    const int code = task_status.error_code != 0 ? task_status.error_code : ErrorCodes::RECEIVED_ERROR_FROM_REMOTE_IO_SERVER;
    recordFailure(std::make_exception_ptr(Exception(code, "Task {} did not finish successfully (status: {}): {}",
        task.task_id, task_status.status, task_status.error_message)));
    /// Mark only after the record, otherwise a concurrent poll could skip the task before its failure is recorded.
    std::lock_guard g(lock);
    tasks_with_recorded_failure.insert(task.task_id);
}

void RemoteTaskTracker::recordFailure(std::exception_ptr exception)
{
    /// A consequence is expected while the query stops; only a root cause is worth an error entry.
    const bool is_consequence = DistributedQueryCancellation::isConsequence(getExceptionErrorCode(exception));
    if (is_consequence)
        LOG_TRACE(logger, "Task ended with a failure that another one caused: {}", getExceptionMessage(exception, /*with_stacktrace=*/ false));
    else
        tryLogException(exception, __PRETTY_FUNCTION__);
    /// The teardown waits a bounded time for each task's outcome; a root cause reported later
    /// is recorded, but the query has been reported already.
    if (!cancellation->recordException(exception) && !is_consequence)
        LOG_WARNING(logger, "The failure arrived after the query reported another one, the client did not see it");
}

void RemoteTaskTracker::checkCancelled()
{
    if (query_status)
        query_status->checkTimeLimit();

    cancellation->throwIfCancelled();
}

void RemoteTaskTracker::pushInitiatorLogLine(const String & query_id, const String & text)
{
    static const String source = "DistributedQueryPlanExecutor";
    if (initiator_logs_queue && initiator_logs_queue->isNeeded(Poco::Message::PRIO_WARNING, source))
        initiator_logs_queue->pushMessage(Poco::Message::PRIO_WARNING, source, query_id, text);
}

void RemoteTaskTracker::handleWorkerLogs(const RunningTaskInfo & task, DistributedQueryTaskStatus & task_status)
{
    if (!initiator_logs_queue || !task_status.logs)
        return;

    auto & logs = *task_status.logs;
    const UInt64 num_rows = logs.rows.rows();

    if (num_rows != 0)
        initiator_logs_queue->pushBlock(std::move(logs.rows));

    UInt64 lost_in_transit = 0;
    UInt64 newly_dropped = 0;
    {
        std::lock_guard g(lock);

        if (cancel_started)
            return;

        auto & cursor = worker_log_cursors[task.task_id];

        if (logs.begin_offset >= cursor.expected_offset)
        {
            lost_in_transit = logs.begin_offset - cursor.expected_offset;
            cursor.expected_offset = logs.begin_offset + num_rows;
        }

        if (logs.dropped_total > cursor.dropped_reported)
        {
            newly_dropped = logs.dropped_total - cursor.dropped_reported;
            cursor.dropped_reported = logs.dropped_total;
        }
    }

    if (lost_in_transit != 0)
        pushInitiatorLogLine(task.task_id, fmt::format(
            "{} worker log line(s) from {} were lost in transit (status poll retry)",
            lost_in_transit, task.endpoint_uri));

    if (newly_dropped != 0)
        pushInitiatorLogLine(task.task_id, fmt::format(
            "{} worker log line(s) were dropped on {} because the forwarding buffer was full",
            newly_dropped, task.endpoint_uri));
}

void RemoteTaskTracker::pollWorker(const String & endpoint_uri)
{
    while (true)
    {
        try
        {
            FailPointInjection::pauseFailPoint(FailPoints::distributed_plan_status_poll_pause_before_snapshot);
            VectorWithMemoryTracking<PolledTask> tasks;
            {
                std::lock_guard g(lock);
                auto & worker = polled_workers[endpoint_uri];
                if (cancel_started || worker.tasks.empty())
                {
                    worker.polling = false;
                    return;
                }
                fiu_do_on(FailPoints::distributed_plan_status_poll_snapshot_fault,
                {
                    throw Exception(ErrorCodes::FAULT_INJECTED, "Injected failure while copying the tasks to poll on {}", endpoint_uri);
                });
                tasks = worker.tasks;
            }

            checkCancelled();
            Strings task_ids;
            for (const auto & task : tasks)
                task_ids.push_back(task.info.task_id);
            ProfileEvents::increment(ProfileEvents::DistributedPlanTaskStatusRequests);
            auto statuses = getTaskStatuses(endpoint_uri, task_ids, /*wait_for_ms=*/ 300, context, unique_query_id, workerToken(endpoint_uri));
            markRenewed(endpoint_uri);

            for (size_t i = 0; i < tasks.size(); ++i)
                applyTaskUpdate(tasks[i].info.task_id, std::move(statuses[i].status));
        }
        catch (...)
        {
            stopPolling(endpoint_uri);
            recordFailure(std::current_exception());
            return;
        }
    }
}

bool RemoteTaskTracker::applyTaskUpdate(const String & unique_task_id, DistributedQueryTaskStatus update)
{
    RegisteredTask registered;
    {
        std::lock_guard g(lock);
        auto it = registered_tasks.find(unique_task_id);
        if (it == registered_tasks.end())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Got a status of task {}, which was never registered", unique_task_id);
        registered = it->second;
    }
    const auto & task = registered.info;

    handleWorkerLogs(task, update);

    auto progress_callback = context->getProgressCallback();
    if (progress_callback)
        progress_callback(update.progress);

    const auto status = parseWorkerTaskStatus(update.status);
    const bool finished = status == WorkerTaskStatus::Finished;
    if (!finished && status != WorkerTaskStatus::Running)
        recordTaskFailureOnce(task, update);

    const bool ended = isStatusEnded(status);
    /// After its failure is recorded and before the stage's waiter wakes, so a teardown that follows does not wait for an ended
    /// task. An ended task is no longer polled; it is forgotten when the query ends, so the query keeps its slot on the worker
    /// between waves.
    {
        std::lock_guard g(lock);
        registered_tasks.at(unique_task_id).status = status;
        if (ended)
            std::erase_if(polled_workers[task.endpoint_uri].tasks, [&task](const PolledTask & polled) { return polled.info.task_id == task.task_id; });
    }

    if (!ended)
        return false;

    if (finished)
        setTaskFinished(registered.stage_name);
    return true;
}

void RemoteTaskTracker::stopPolling(const String & endpoint_uri)
{
    std::lock_guard g(lock);
    polled_workers[endpoint_uri].polling = false;
}

void RemoteTaskTracker::tearDownWorker(const String & endpoint_uri, const String & token, VectorWithMemoryTracking<RunningTaskInfo> tasks) noexcept
{
    if (!tasks.empty())
    {
        try
        {
            ProfileEvents::increment(ProfileEvents::DistributedPlanQueryCancelRequests);
            cancelQuery(endpoint_uri, unique_query_id, token, context);
        }
        catch (...)
        {
            tryLogCurrentException(__PRETTY_FUNCTION__, fmt::format("cancelQuery on {}", endpoint_uri));
        }
    }

    try
    {
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(TEARDOWN_WAIT_MS);
        while (!tasks.empty())
        {
            const auto left_ms = std::chrono::duration_cast<std::chrono::milliseconds>(deadline - std::chrono::steady_clock::now()).count();
            if (left_ms <= 0)
                break;
            Strings unfinished_ids;
            for (const auto & task : tasks)
                unfinished_ids.push_back(task.task_id);
            ProfileEvents::increment(ProfileEvents::DistributedPlanTaskStatusRequests);
            auto statuses = getTaskStatuses(endpoint_uri, unfinished_ids, static_cast<UInt32>(std::min<Int64>(left_ms, 300)), context,
                unique_query_id, token, /*for_cleanup=*/ true);

            VectorWithMemoryTracking<RunningTaskInfo> running;
            for (size_t i = 0; i < tasks.size(); ++i)
            {
                auto & task_status = statuses[i].status;
                /// A task cancelled early still delivers its logs here.
                handleWorkerLogs(tasks[i], task_status);
                const auto status = parseWorkerTaskStatus(task_status.status);
                if (isStatusEnded(status))
                {
                    /// Its failure can be the teardown's root cause: the initiator often sees only an effect of it first.
                    if (status != WorkerTaskStatus::Finished && status != WorkerTaskStatus::UnknownTask)
                        recordTaskFailureOnce(tasks[i], task_status);
                    continue;
                }
                /// Freeing the resources of a failing task can take longer than this wait.
                if (status == WorkerTaskStatus::Failing)
                    recordTaskFailureOnce(tasks[i], task_status);
                running.push_back(std::move(tasks[i]));
            }
            tasks = std::move(running);
        }
    }
    catch (const Poco::TimeoutException &)
    {
        /// A cleanup poll has a short receive timeout, so a slow worker is expected to exceed it.
        tryLogCurrentException(__PRETTY_FUNCTION__, fmt::format("Waiting for the tasks on {} to end", endpoint_uri), LogsLevel::warning);
    }
    catch (...)
    {
        tryLogCurrentException(__PRETTY_FUNCTION__, fmt::format("Waiting for the tasks on {} to end", endpoint_uri));
    }

    for (const auto & task : tasks)
        LOG_WARNING(logger, "Task {} on {} did not reach a terminal state after cancellation; the worker drops it when it ends",
            task.task_id, endpoint_uri);
    tryCleanupQuery(endpoint_uri, token);
}

void RemoteTaskTracker::tryCleanupQuery(const String & endpoint_uri, const String & token) noexcept
{
    try
    {
        ProfileEvents::increment(ProfileEvents::DistributedPlanQueryCleanupRequests);
        cleanupQuery(endpoint_uri, unique_query_id, token, context);
    }
    catch (...)
    {
        tryLogCurrentException(__PRETTY_FUNCTION__, fmt::format("cleanupQuery on {}", endpoint_uri));
    }
}

RemoteTaskTracker::WorkerTaskStatus RemoteTaskTracker::parseWorkerTaskStatus(const String & status)
{
    if (status == "Running")
        return WorkerTaskStatus::Running;
    if (status == "Failing")
        return WorkerTaskStatus::Failing;
    if (status == "Finished")
        return WorkerTaskStatus::Finished;
    if (status == "Cancelled")
        return WorkerTaskStatus::Cancelled;
    if (status == "Failed")
        return WorkerTaskStatus::Failed;
    if (status == "Unknown task")
        return WorkerTaskStatus::UnknownTask;
    if (status == "Query lost")
        return WorkerTaskStatus::QueryLost;
    throw Exception(ErrorCodes::INCORRECT_DATA, "Unknown status '{}' of a task from a stateless worker", status);
}

bool RemoteTaskTracker::isStatusEnded(WorkerTaskStatus status)
{
    switch (status)
    {
        case WorkerTaskStatus::Running:
        case WorkerTaskStatus::Failing:
            return false;
        case WorkerTaskStatus::Finished:
        case WorkerTaskStatus::Cancelled:
        case WorkerTaskStatus::Failed:
        case WorkerTaskStatus::UnknownTask:
        case WorkerTaskStatus::QueryLost:
            return true;
    }
    UNREACHABLE();
}

void RemoteTaskTracker::setTaskFinished(const String & stage_name)
{
    std::lock_guard g(lock);
    auto & stage = all_stages[stage_name];
    stage->finished_tasks++;

    /// Signal completion at most once: a status-poll race can make the counts match again
    /// after the stage finished, and setting the promise twice throws.
    if (stage->finished_tasks == stage->started_tasks && stage_results.contains(stage_name) && !stage->promise_signaled)
    {
        stage->promise_signaled = true;
        stage->promise.set_value();
        /// `waitForStage` waits on this promise, so tell the waiter its answer changed.
        notifyStageWakeup(stage_wakeup);
    }
}

}
