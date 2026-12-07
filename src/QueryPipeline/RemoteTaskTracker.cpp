#include <QueryPipeline/RemoteTaskTracker.h>

#include <Server/StatelessWorker/StatelessWorkerClient.h>
#include <Interpreters/Context.h>
#include <Interpreters/ProcessList.h>
#include <Common/CurrentMetrics.h>
#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/ProfileEvents.h>
#include <Common/logger_useful.h>
#include <Poco/Exception.h>
#include <Poco/Message.h>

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
}

namespace DB
{

namespace ErrorCodes
{
    extern const int RECEIVED_ERROR_FROM_REMOTE_IO_SERVER;
    extern const int CANNOT_SCHEDULE_TASK;
    extern const int LOGICAL_ERROR;
}

namespace FailPoints
{
    extern const char distributed_plan_status_check_reenqueue_fault[];
}

RemoteTaskTracker::RemoteTaskTracker(String unique_query_id_, Int64 max_in_flight_requests_, ContextPtr context_,
    DistributedQueryCancellationPtr cancellation_, StageWakeupPtr stage_wakeup_, LoggerPtr logger_)
    : unique_query_id(std::move(unique_query_id_))
    , context(std::move(context_))
    , query_status(context->getProcessListElement())
    , max_in_flight_requests(max_in_flight_requests_)
    , cancellation(std::move(cancellation_))
    , stage_wakeup(std::move(stage_wakeup_))
    , thread_pool(CurrentMetrics::TaskTrackerThreads, CurrentMetrics::TaskTrackerThreadsActive, CurrentMetrics::TaskTrackerThreadsScheduled,
        max_in_flight_requests, max_in_flight_requests, 2 * max_in_flight_requests)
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
    registered_tasks.try_emplace(task_name, RegisteredTask{stage_name, task_info});
    stage_tasks[stage_name][task_name] = std::move(task_info);

    if (!all_stages.contains(stage_name))
        all_stages[stage_name] = std::make_shared<StageInfo>(stage_name);
    all_stages[stage_name]->started_tasks++;
}

void RemoteTaskTracker::startPolling(const String & stage_name, const String & task_name)
{
    {
        std::lock_guard g(lock);
        if (cancel_started)
            return;
    }
    addTaskToCheckQueue(stage_name, task_name);
    enqueueGetStatus();
}

bool RemoteTaskTracker::addOpenedWorker(const String & endpoint_uri, const String & token)
{
    std::lock_guard g(lock);
    if (cancel_started)
        return false;
    worker_tokens[endpoint_uri] = token;
    return true;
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
    VectorWithMemoryTracking<RunningTaskInfo> tasks_to_cancel;
    MapWithMemoryTracking<String, String> opened_workers;
    {
        std::lock_guard g(lock);
        if (cancel_started)
            return;
        /// Copied before `cancel_started` is set, so a failed allocation leaves the teardown to a later call.
        for (const auto & [endpoint_uri, token] : worker_tokens)
            opened_workers.emplace(endpoint_uri, token);
        for (const auto & [stage_name, started_tasks] : stage_tasks)
        {
            for (const auto & [task_name, task_info] : started_tasks)
            {
                /// A task of a worker the query was not opened on never reached it.
                if (opened_workers.contains(task_info.endpoint_uri))
                    tasks_to_cancel.push_back(task_info);
            }
        }
        cancel_started = true;
        for (auto & [_, started_tasks] : stage_tasks)
            started_tasks.clear();
        /// Clear queues so that `enqueueGetStatus` doesn't pick up
        /// stale task names after `stage_tasks` has been emptied.
        stages_to_check.clear();
        for (auto & [_, stage] : all_stages)
            stage->tasks_to_check.clear();
    }

    UnorderedSetWithMemoryTracking<String> workers_to_cancel;
    for (const auto & task : tasks_to_cancel)
        workers_to_cancel.insert(task.endpoint_uri);
    for (const auto & endpoint_uri : workers_to_cancel)
    {
        LOG_TRACE(logger, "Cancelling query {} on {}", unique_query_id, endpoint_uri);
        try
        {
            ProfileEvents::increment(ProfileEvents::DistributedPlanQueryCancelRequests);
            cancelQuery(endpoint_uri, unique_query_id, opened_workers.at(endpoint_uri), context);
        }
        catch (...)
        {
            tryLogCurrentException(__PRETTY_FUNCTION__, fmt::format("cancelQuery on {}", endpoint_uri));
        }
    }

    /// The final statuses carry the root-cause failure and the last worker logs.
    for (auto & task : tasks_to_cancel)
    {
        if (auto terminal_status = waitForTaskTerminal(task))
        {
            /// Its failure can be the root cause of the teardown: the initiator often sees an
            /// effect first, e.g. the result reader's socket closing.
            if (terminal_status->status != "Finished" && terminal_status->status != "Unknown task")
                recordTaskFailureOnce(task, *terminal_status);
        }
        else
            LOG_WARNING(logger, "Task {} on {} did not reach a terminal state after cancellation; "
                "leaving it for the worker to reclaim", task.task_id, task.endpoint_uri);
    }

    for (const auto & [endpoint_uri, token] : opened_workers)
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

void RemoteTaskTracker::checkStatusFunc(const String & stage_name, const RunningTaskInfo & task)
{
    checkCancelled();

    UInt32 wait_milliseconds = 300;

    auto task_status = getTaskStatus(task.endpoint_uri, task.task_id, wait_milliseconds, context);
    if (!applyTaskUpdate(task.task_id, std::move(task_status)))
    {
        /// Add the task back to the end of the queue
        addTaskToCheckQueue(stage_name, task.task_id);
        return;
    }

    /// Release worker-side bookkeeping for it (TaskState/progress/future). Best-effort. Only
    /// after recording the failure: a forgotten task answers the teardown's poll with
    /// "Unknown task", which carries none.
    tryForgetTask(task);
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

    const bool finished = update.status == "Finished";
    if (!finished && update.status != "Running")
        recordTaskFailureOnce(task, update);

    if (!isTerminalTaskStatus(update.status))
        return false;

    if (finished)
        setTaskFinished(registered.stage_name, task.task_id);
    return true;
}

void RemoteTaskTracker::tryForgetTask(const RunningTaskInfo & task) noexcept
{
    try
    {
        forgetTask(task.endpoint_uri, task.task_id, context);
    }
    catch (...)
    {
        tryLogCurrentException(__PRETTY_FUNCTION__, fmt::format("forgetTask {} on {}", task.task_id, task.endpoint_uri));
    }
}

bool RemoteTaskTracker::isTerminalTaskStatus(const String & status)
{
    return status != "Running" && status != "Failing";
}

std::optional<DistributedQueryTaskStatus> RemoteTaskTracker::waitForTaskTerminal(const RunningTaskInfo & task) noexcept
{
    constexpr UInt32 poll_wait_ms = 300;
    constexpr size_t max_polls = 10;
    for (size_t poll = 0; poll < max_polls; ++poll)
    {
        try
        {
            auto task_status = getTaskStatus(task.endpoint_uri, task.task_id, poll_wait_ms, context, /*for_cleanup*/ true);

            /// A task cancelled early (e.g. LIMIT satisfied) still delivers its logs
            /// through the cleanup polls.
            handleWorkerLogs(task, task_status);

            if (isTerminalTaskStatus(task_status.status))
                return task_status;
            /// Freeing the resources of a failing task can take longer than this wait.
            if (task_status.status == "Failing")
                recordTaskFailureOnce(task, task_status);
        }
        catch (const Poco::TimeoutException &)
        {
            /// A cleanup poll has a short receive timeout, so a slow worker is expected to exceed it.
            tryLogCurrentException(__PRETTY_FUNCTION__, fmt::format("waitForTaskTerminal {} on {}", task.task_id, task.endpoint_uri), LogsLevel::warning);
            return std::nullopt;
        }
        catch (...)
        {
            tryLogCurrentException(__PRETTY_FUNCTION__, fmt::format("waitForTaskTerminal {} on {}", task.task_id, task.endpoint_uri));
            return std::nullopt;
        }
    }
    return std::nullopt;
}

void RemoteTaskTracker::addTaskToCheckQueue(const String & stage_name, const String & task_name)
{
    std::lock_guard g(lock);
    StageInfoPtr stage;
    stage = all_stages[stage_name];
    stage->tasks_to_check.push_back(task_name);

    /// If this stage didn't have any tasks to check before we added this task then the stage is not it the queue for checking,
    /// so we add it to the queue.
    if (stage->tasks_to_check.size() == 1)
        stages_to_check.push_back(stage);
}

void RemoteTaskTracker::setTaskFinished(const String & stage_name, const String & task_name)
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

    stage_tasks[stage_name].erase(task_name); // TODO: really need to erase?
}

std::optional<std::pair<String, String>> RemoteTaskTracker::getNextTaskToCheck()
{
    if (stages_to_check.empty())
        return {};

    auto stage = stages_to_check.front();
    stages_to_check.pop_front();

    if (stage->tasks_to_check.empty())    /// TODO: should not happen, but let's be safe
        return {};

    auto task = stage->tasks_to_check.front();
    stage->tasks_to_check.pop_front();

    /// If there are more tasks to check in the stage then put the stage back to the end of the queue
    if (!stage->tasks_to_check.empty())
        stages_to_check.push_back(stage);

    return std::make_pair(stage->name, task);
}

void RemoteTaskTracker::enqueueGetStatus()
{
    std::lock_guard g(lock);

    if (in_flight_request_count >= max_in_flight_requests)
        return;

    /// Choose next task to check
    auto task = getNextTaskToCheck();
    if (!task)
        return;

    /// Look up task metadata; skip if absent (task was cancelled/removed).
    auto stage_it = stage_tasks.find(task->first);
    if (stage_it == stage_tasks.end())
        return;
    auto task_it = stage_it->second.find(task->second);
    if (task_it == stage_it->second.end())
        return;
    auto task_info = task_it->second;

    thread_pool.scheduleOrThrow([this, task, task_info]()
        {
            try
            {
                checkStatusFunc(task->first, task_info);
            }
            catch (...)
            {
                /// recordFailure logs and stores the exception. Ok.
                recordFailure(std::current_exception());
            }
            /// Decrement the in-flight counter before scheduling the next check so
            /// the next `enqueueGetStatus` is not gated by an already-finished slot.
            /// Otherwise, when the counter sits at the limit, every re-enqueue
            /// inside `checkStatusFunc` sees a full pipeline, all in-flight checks
            /// then decrement to zero, and no further check is ever scheduled.
            --in_flight_request_count;
            /// The re-enqueue must not escape the worker lambda: scheduleOrThrow can throw
            /// (CANNOT_SCHEDULE_TASK on shutdown, MEMORY_LIMIT_EXCEEDED), and an escaping
            /// exception is rethrown by thread_pool.wait() in ~TaskTracker.
            try
            {
                fiu_do_on(FailPoints::distributed_plan_status_check_reenqueue_fault,
                {
                    throw Exception(ErrorCodes::CANNOT_SCHEDULE_TASK, "Injected re-enqueue fault");
                });
                enqueueGetStatus();
            }
            catch (...)
            {
                /// recordFailure logs and stores the exception. Ok.
                recordFailure(std::current_exception());
            }
        });
    ++in_flight_request_count;
}

}
