#include <QueryPipeline/RemoteTaskTracker.h>

#include <Server/StatelessWorker/StatelessWorkerClient.h>
#include <Interpreters/Context.h>
#include <Interpreters/ProcessList.h>
#include <Common/CurrentMetrics.h>
#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/ProfileEvents.h>
#include <Common/ThreadGroupSwitcher.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/logger_useful.h>
#include <Common/setThreadName.h>
#include <Poco/Exception.h>
#include <Poco/Message.h>

#include <algorithm>
#include <chrono>
#include <ranges>
#include <utility>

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
    extern const char distributed_plan_status_poll_pause_before_request[];
    extern const char distributed_plan_status_poll_fault_before_request[];
    extern const char distributed_plan_cancel_query_lost[];
}

RemoteTaskTracker::RemoteTaskTracker(String unique_query_id_, size_t workers, ContextPtr context_,
    DistributedQueryCancellationPtr cancellation_, StageWakeupPtr stage_wakeup_, LoggerPtr logger_)
    : workers_count(std::max<size_t>(workers, 1))
    , unique_query_id(std::move(unique_query_id_))
    , context(std::move(context_))
    , query_status(context->getProcessListElement())
    , cancellation(std::move(cancellation_))
    , stage_wakeup(std::move(stage_wakeup_))
    , thread_pool(CurrentMetrics::TaskTrackerThreads, CurrentMetrics::TaskTrackerThreadsActive, CurrentMetrics::TaskTrackerThreadsScheduled,
        workers_count, /*max_free_threads=*/ 0, /*queue_size=*/ workers_count)
    , logger(std::move(logger_))
{
}

RemoteTaskTracker::~RemoteTaskTracker()
{
    {
        std::lock_guard g(lock);
        stopping = true;
    }
    state_changed.notify_all();
    /// wait() joins the poll threads (needed: they run while logger/lock/context are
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
    registered_tasks.try_emplace(task_name, RegisteredTask{.stage_name = stage_name, .info = std::move(task_info), .dispatch = Dispatch::Queued, .status = {}});

    if (!all_stages.contains(stage_name))
        all_stages[stage_name] = std::make_shared<StageInfo>(stage_name);
    all_stages[stage_name]->started_tasks++;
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
        it->second.dispatch = Dispatch::Sent;
    }
    return true;
}

void RemoteTaskTracker::markAccepted(const Strings & task_ids)
{
    {
        std::lock_guard g(lock);
        for (const auto & task_id : task_ids)
            registered_tasks.at(task_id).dispatch = Dispatch::Accepted;
    }
    /// The teardown can be waiting already: the batch was registered before the query was closed, so its tasks are cancelled and end.
    state_changed.notify_all();
}

std::optional<String> RemoteTaskTracker::addOpenedWorker(const String & endpoint_uri, const String & token, UInt64 lease_ms)
{
    {
        std::lock_guard g(lock);
        if (cancel_started)
            return std::nullopt;
        auto [it, inserted] = opened_workers.try_emplace(endpoint_uri, OpenedWorker{.token = token, .lease_ms = lease_ms, .polling = true});
        if (!inserted)
            return it->second.token;
    }

    try
    {
        /// `this`: the destructor joins `thread_pool` before the members are destroyed.
        thread_pool.scheduleOrThrow([this, endpoint_uri, token, lease_ms]
        {
            ThreadGroupSwitcher switcher(thread_group, ThreadName::DISTRIBUTED_QUERY_TASK);
            try
            {
                pollWorker(endpoint_uri, token, lease_ms);
            }
            catch (...)
            {
                /// recordFailure logs and stores the exception. Ok.
                recordFailure(std::current_exception());
            }
            stopPolling(endpoint_uri);
        });
    }
    catch (...)
    {
        stopPolling(endpoint_uri);
        throw;
    }
    return token;
}

bool RemoteTaskTracker::cancelStarted()
{
    std::lock_guard g(lock);
    return cancel_started;
}

bool RemoteTaskTracker::waitForStage(const String & stage_name, std::optional<UInt64> timeout_ms)
{
    LOG_TRACE(logger, "Waiting for stage {} to finish", stage_name);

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

void RemoteTaskTracker::cancel()
{
    MapWithMemoryTracking<String, String> worker_tokens;
    UnorderedSetWithMemoryTracking<String> workers_to_cancel;
    {
        std::lock_guard g(lock);
        if (cancel_started)
            return;
        /// Copied before `cancel_started` is set; when the copy throws, nothing is torn down, and the workers expire the query.
        for (const auto & [endpoint_uri, worker] : opened_workers)
            worker_tokens.emplace(endpoint_uri, worker.token);
        for (const auto & [_, task] : registered_tasks)
        {
            if (task.dispatch != Dispatch::Queued && !task.hasEnded())
                workers_to_cancel.insert(task.info.endpoint_uri);
        }
        cancel_started = true;
    }

    /// Models `cancel_query` requests that do not reach the workers: only the cleanup stops their tasks.
    fiu_do_on(FailPoints::distributed_plan_cancel_query_lost, { workers_to_cancel.clear(); });

    /// Sends a request to each of `endpoints` in parallel, so a worker that does not answer does not hold up the others.
    auto send_to_workers = [&](const auto & endpoints, const auto & send)
    {
        ThreadPool teardown_pool(CurrentMetrics::TaskTrackerThreads, CurrentMetrics::TaskTrackerThreadsActive,
            CurrentMetrics::TaskTrackerThreadsScheduled, workers_count, /*max_free_threads=*/ 0, /*queue_size=*/ 0);
        for (const String & endpoint_uri : endpoints)
        {
            try
            {
                teardown_pool.scheduleOrThrow([this, endpoint_uri, token = worker_tokens.at(endpoint_uri), &send]
                {
                    ThreadGroupSwitcher switcher(thread_group, ThreadName::DISTRIBUTED_QUERY_TASK);
                    try
                    {
                        send(endpoint_uri, token);
                    }
                    catch (...)
                    {
                        tryLogCurrentException(logger, fmt::format("Tearing down query {} on {}", unique_query_id, endpoint_uri));
                    }
                });
            }
            catch (...)
            {
                tryLogCurrentException(logger, fmt::format("Cannot tear down query {} on {}", unique_query_id, endpoint_uri));
            }
        }
        teardown_pool.wait();
    };

    send_to_workers(workers_to_cancel, [this](const String & endpoint_uri, const String & token)
    {
        LOG_TRACE(logger, "Cancelling query {} on {}", unique_query_id, endpoint_uri);
        ProfileEvents::increment(ProfileEvents::DistributedPlanQueryCancelRequests);
        cancelQuery(endpoint_uri, unique_query_id, token, context);
    });

    /// The final statuses carry the root-cause failure and the last worker logs; the polls apply them.
    auto is_unfinished = [&](const RegisteredTask & task) TSA_NO_THREAD_SAFETY_ANALYSIS
    {
        if (task.dispatch != Dispatch::Accepted || task.hasEnded() || !workers_to_cancel.contains(task.info.endpoint_uri))
            return false;
        auto worker = opened_workers.find(task.info.endpoint_uri);
        return worker != opened_workers.end() && worker->second.polling;
    };
    {
        std::unique_lock g(lock);
        state_changed.wait_for(g, std::chrono::milliseconds(TEARDOWN_WAIT_MS), [&]() TSA_NO_THREAD_SAFETY_ANALYSIS
        {
            return std::none_of(registered_tasks.begin(), registered_tasks.end(), [&](const auto & task) { return is_unfinished(task.second); });
        });
    }
    VectorWithMemoryTracking<RunningTaskInfo> unfinished;
    {
        std::lock_guard g(lock);
        for (const auto & [_, task] : registered_tasks)
            if (is_unfinished(task))
                unfinished.push_back(task.info);
        for (const auto & endpoint_uri : worker_tokens | std::views::keys)
            opened_workers.at(endpoint_uri).cleaned_up = true;
    }
    state_changed.notify_all();
    for (const auto & task : unfinished)
        LOG_WARNING(logger, "Task {} on {} did not reach a terminal state after cancellation; the worker drops it when it ends",
            task.task_id, task.endpoint_uri);

    send_to_workers(worker_tokens | std::views::keys, [this](const String & endpoint_uri, const String & token)
    {
        ProfileEvents::increment(ProfileEvents::DistributedPlanQueryCleanupRequests);
        cleanupQuery(endpoint_uri, unique_query_id, token, context);
    });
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
            "{} worker log line(s) from {} were lost in transit (a status reply was lost)",
            lost_in_transit, task.endpoint_uri));

    if (newly_dropped != 0)
        pushInitiatorLogLine(task.task_id, fmt::format(
            "{} worker log line(s) were dropped on {} because the forwarding buffer was full",
            newly_dropped, task.endpoint_uri));
}

bool RemoteTaskTracker::pollingStopped(const String & endpoint_uri)
{
    std::lock_guard g(lock);
    return stopping || opened_workers.at(endpoint_uri).cleaned_up;
}

void RemoteTaskTracker::stopPolling(const String & endpoint_uri)
{
    {
        std::lock_guard g(lock);
        opened_workers.at(endpoint_uri).polling = false;
    }
    state_changed.notify_all();
}

void RemoteTaskTracker::pollWorker(const String & endpoint_uri, const String & token, UInt64 lease_ms)
{
    /// The poll renews the lease, so it returns at least three times per lease.
    const UInt64 wait_ms = std::min(MAX_POLL_WAIT_MS, lease_ms / 3);
    Strings acknowledged;
    auto replied_at = std::chrono::steady_clock::now();
    bool failure_logged = false;
    while (!pollingStopped(endpoint_uri))
    {
        FailPointInjection::pauseFailPoint(FailPoints::distributed_plan_status_poll_pause_before_request);
        fiu_do_on(FailPoints::distributed_plan_status_poll_fault_before_request,
        {
            throw Exception(ErrorCodes::FAULT_INJECTED, "Injected failure of the status poll of query {} on {} before its request",
                unique_query_id, endpoint_uri);
        });
        DistributedQueryTaskStatuses reply;
        try
        {
            ProfileEvents::increment(ProfileEvents::DistributedPlanTaskStatusRequests);
            reply = getTaskStatuses(endpoint_uri, unique_query_id, token, wait_ms, wait_ms + POLL_REPLY_MARGIN_MS, acknowledged, context);
        }
        catch (...)
        {
            if (pollingStopped(endpoint_uri))
                return;
            const auto silent_ms = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - replied_at).count();
            if (static_cast<UInt64>(silent_ms) >= lease_ms)
            {
                LOG_WARNING(logger, "The stateless worker {} has not answered the status polls of query {} for {} ms", endpoint_uri,
                    unique_query_id, silent_ms);
                throw;
            }
            /// The acknowledgements are sent again: the worker ignores those it already erased.
            /// Not a warning: the poll runs in the query's thread group, so a warning would reach the client.
            if (!std::exchange(failure_logged, true))
                tryLogCurrentException(logger, fmt::format("Polling query {} on {}, retrying", unique_query_id, endpoint_uri), LogsLevel::information);
            std::unique_lock g(lock);
            state_changed.wait_for(g, std::chrono::milliseconds(POLL_RETRY_PAUSE_MS), [&]() TSA_NO_THREAD_SAFETY_ANALYSIS
            {
                return stopping || opened_workers.at(endpoint_uri).cleaned_up;
            });
            continue;
        }

        replied_at = std::chrono::steady_clock::now();
        failure_logged = false;
        acknowledged.clear();
        if (!reply.query_known)
        {
            if (!cancelStarted())
                throw Exception(ErrorCodes::RECEIVED_ERROR_FROM_REMOTE_IO_SERVER,
                    "The stateless worker {} does not know query {} any more: it restarted, or the query expired", endpoint_uri, unique_query_id);
            return;
        }
        for (auto & entry : reply.entries)
        {
            if (applyTaskUpdate(entry.task_id, std::move(entry.status)))
                acknowledged.push_back(std::move(entry.task_id));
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
        /// The worker sends an ended task until a request acknowledges it, so a lost acknowledgement brings it again.
        if (it->second.hasEnded())
            return true;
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

    {
        std::lock_guard g(lock);
        registered_tasks.at(unique_task_id).status = status;
    }
    if (!isStatusEnded(status))
        return false;

    LOG_TRACE(logger, "Task {} on {} ended: {}", unique_task_id, task.endpoint_uri, update.status);
    state_changed.notify_all();
    if (finished)
        setTaskFinished(registered.stage_name);
    return true;
}

RemoteTaskTracker::WorkerTaskStatus RemoteTaskTracker::parseWorkerTaskStatus(const String & status)
{
    if (status == "Running")
        return WorkerTaskStatus::Running;
    if (status == "Failing")
        return WorkerTaskStatus::Failing;
    if (status == "Finished")
        return WorkerTaskStatus::Finished;
    if (status == "Failed")
        return WorkerTaskStatus::Failed;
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
        case WorkerTaskStatus::Failed:
            return true;
    }
    UNREACHABLE();
}

void RemoteTaskTracker::setTaskFinished(const String & stage_name)
{
    std::lock_guard g(lock);
    auto & stage = all_stages[stage_name];
    stage->finished_tasks++;

    if (stage->finished_tasks == stage->started_tasks && stage_results.contains(stage_name) && !stage->promise_signaled)
    {
        stage->promise_signaled = true;
        stage->promise.set_value();
        /// `waitForStage` waits on this promise, so tell the waiter its answer changed.
        notifyStageWakeup(stage_wakeup);
    }
}

}
