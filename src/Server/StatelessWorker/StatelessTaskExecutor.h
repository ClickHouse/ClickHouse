#pragma once
#include <QueryPipeline/DistributedPlanExecutor.h>
#include <Server/StatelessWorker/StatelessWorkerProtocol.h>
#include <IO/Progress.h>
#include <Common/ThreadPool.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/OpenTelemetryTracingContext.h>
#include <Interpreters/InternalTextLogsQueue.h>
#include <base/types.h>
#include <base/defines.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <future>
#include <memory>
#include <mutex>
#include <optional>
#include <unordered_map>
#include <unordered_set>

namespace DB
{


class StatelessTaskExecutor
{
public:
    /// A query not renewed within `query_lease_ms_` is cancelled and dropped; 0: queries do not expire.
    StatelessTaskExecutor(size_t max_threads, size_t max_free_threads, size_t queue_size, UInt64 query_lease_ms_);
    virtual ~StatelessTaskExecutor();

    enum Result
    {
        Ok = 0,
        UnknownTaskId = 1,
        TaskRunnig = 2,
        TaskFinished = 3,
        TaskCancelled = 4,
        TaskFailed = 5,
        /// The task has failed and still frees its resources, e.g. removes its spilled data.
        TaskFailing = 6,
    };

    struct TaskStatus
    {
        Result result;
        String message;
        Progress progress;
        /// Error code of a failed or failing task, 0 otherwise.
        int error_code = 0;
        /// Log lines drained on this poll together with the loss counters; set only when the task
        /// collects logs (see `setupTask`).
        std::optional<TaskLogsPayload> logs;
        /// What the coordinator asked to collect at `start_tasks`; empty for an unknown task id.
        TaskCollectors collectors;
    };

    /// The error a task ended with.
    struct TaskFailure
    {
        int code = 0;
        String message;
    };

    /// Draining the queue and advancing the counter happen under one lock, so concurrent polls (a retried
    /// request overlapping the original one) get offsets in the same order as the lines they drained.
    struct ForwardedLogsCounter
    {
        std::mutex mutex;
        UInt64 count TSA_GUARDED_BY(mutex) = 0;
    };

    struct OpenedQuery
    {
        String token;
        /// 0: the query does not expire.
        UInt64 lease_ms = 0;
    };

    /// Opens the query `unique_query_id` on this worker and returns the token its tasks start under: a new one on every call, so a
    /// retried open leaves the earlier entry unused until it expires.
    OpenedQuery openQuery(const String & unique_query_id);

    /// Extends the lease of the query open under `token`; false when the worker does not know the token: it restarted, or the
    /// query expired or was cleaned up.
    bool renewQuery(const String & unique_query_id, const String & token);

    enum class StartResult
    {
        Started,
        /// The token is unknown or closed, so nothing was started.
        QueryNotOpen,
    };

    /// Starts the tasks of a `start_tasks` batch of the query open under `token`, skipping those already started under it. A
    /// task that cannot be scheduled fails the call; the tasks scheduled before it keep running.
    StartResult startTasks(const String & unique_query_id, const String & token, DistributedQueryTaskBatch batch,
        const String & unique_temp_file_path, const TaskCollectors & collectors);
    TaskStatus getStatus(const String & task_id, UInt64 wait_milliseconds);

    struct TaskStatusEntry
    {
        String task_id;
        TaskStatus status;
    };

    struct QueryStatuses
    {
        /// False when the token is unknown, released or expired: the worker restarted, or the query was cleaned up or expired.
        bool query_known = true;
        /// The tasks with news since the last reply, ended ones first.
        VectorWithMemoryTracking<TaskStatusEntry> tasks;
    };

    /// Renews the query, erases its `acknowledged` tasks, which must have ended, and returns its tasks with news; waits up to
    /// `wait_milliseconds` for a task to end or fail or for the query to close, unless one has ended or failed unreported already.
    QueryStatuses getStatuses(const String & unique_query_id, const String & token, UInt64 wait_milliseconds, const Strings & acknowledged);
    /// Closes the token to new starts and cancels its tasks; an unknown token is ignored.
    void cancelQuery(const String & unique_query_id, const String & token);
    /// Closes the token, cancels its tasks still running and drops it once they have ended; an unknown token is ignored.
    void cleanupQuery(const String & unique_query_id, const String & token);
    Result forgetTask(const String & task_id);

    void shutdown();

private:
    static void executeTask();

    /// The failure of a task, known as soon as the task fails and before it frees its resources.
    class FailureSlot
    {
    public:
        void set(TaskFailure failure_);
        std::optional<TaskFailure> get() const;

    private:
        mutable std::mutex mutex;
        std::optional<TaskFailure> failure TSA_GUARDED_BY(mutex);
    };

    /// Not guarded by `tasks_mutex`: the task sets it, and `shutdown` holds that mutex while it waits for the tasks.
    class LogsQueueSlot
    {
    public:
        void set(InternalTextLogsQueuePtr logs_queue_);
        InternalTextLogsQueuePtr get() const;

    private:
        mutable std::mutex mutex;
        InternalTextLogsQueuePtr logs_queue TSA_GUARDED_BY(mutex);
    };

    using TaskPromisePtr = std::shared_ptr<std::promise<std::optional<TaskFailure>>>;

    /// Wakes the status poll of a query: its tasks notify it when they fail or end, and so does the closing of the query.
    class QueryWakeup
    {
    public:
        void notify();
        [[nodiscard]] UInt64 getVersion();
        /// Waits until a `notify` after `seen_version` was read, or until `deadline`.
        void waitUntil(UInt64 seen_version, std::chrono::steady_clock::time_point deadline);

    private:
        std::mutex mutex;
        std::condition_variable changed;
        UInt64 version TSA_GUARDED_BY(mutex) = 0;
    };

    using QueryWakeupPtr = std::shared_ptr<QueryWakeup>;

    struct TaskState
    {
        /// Fulfilled when the task ends: with nothing on success, with the failure otherwise.
        std::shared_future<std::optional<TaskFailure>> completion_future;
        std::shared_ptr<FailureSlot> failure = std::make_shared<FailureSlot>();
        std::shared_ptr<std::atomic<bool>> cancelled = std::make_shared<std::atomic<bool>>(false);
        std::shared_ptr<Progress> progress = std::make_shared<Progress>();
        /// What the coordinator asked to collect for this task; decides which payloads a status reply carries.
        TaskCollectors collectors;
        /// Filled by the task's setup only when logs are collected; drained by `getStatus`.
        std::shared_ptr<LogsQueueSlot> logs_queue = std::make_shared<LogsQueueSlot>();
        /// Lines handed to status replies so far.
        std::shared_ptr<ForwardedLogsCounter> forwarded_logs = std::make_shared<ForwardedLogsCounter>();
        /// The wake-up of the task's query.
        QueryWakeupPtr query_wakeup;
        /// A status reply has carried the task's failure.
        std::atomic<bool> failure_reported = false;
    };

    using TaskStatePtr = std::shared_ptr<TaskState>;

    /// The query context and the rest of what a task needs besides its description.
    struct TaskSetup;

    static TaskSetup setupTask(const String & unique_task_id, const DistributedQueryTaskDescription & task_description,
        const String & unique_temp_file_path, const TaskCollectors & collectors, const OpenTelemetry::TracingContext & trace_context);

    /// Adds a task to `tasks`; false, and nothing added, for a task already started.
    bool tryRegisterTaskLocked(const String & unique_task_id, const TaskStatePtr & task_state) TSA_REQUIRES(tasks_mutex);
    /// Removes a task from `tasks`; false for an unknown one.
    bool eraseTaskLocked(const String & unique_task_id) TSA_REQUIRES(tasks_mutex);

    /// Schedules a registered task in `thread_pool`; `trace_context_` is the dispatch request's.
    void scheduleTask(const String & unique_task_id, TaskStatePtr task_state, TaskPromisePtr task_promise,
        DistributedQueryTaskDescription task_description_, const String & unique_temp_file_path, OpenTelemetry::TracingContext trace_context_);

    ThreadPool thread_pool;

    /// A query open on this worker under one token. Only `openQuery` creates one, so a start under an unknown token is refused
    /// however late it arrives.
    struct QueryEntry
    {
        String unique_query_id;
        bool open = true;
        /// Cleaned up by the coordinator: unknown to requests, and dropped once its tasks have ended.
        bool released = false;
        /// Renewed by every request under the token while it is open.
        std::chrono::steady_clock::time_point expires_at = std::chrono::steady_clock::time_point::max();
        UInt64 lease_ms = 0;
        /// Every task started under the token, kept until the cleanup, so a repeated start is ignored also once the task is erased.
        UnorderedSetWithMemoryTracking<String> task_ids;
        QueryWakeupPtr wakeup = std::make_shared<QueryWakeup>();
    };

    /// The entry of `token` if it belongs to `unique_query_id` and is not released, nullptr otherwise.
    QueryEntry * findQueryLocked(const String & unique_query_id, const String & token) TSA_REQUIRES(tasks_mutex);

    static void renewLocked(QueryEntry & query);

    /// Closes the query to new starts and cancels its tasks: what `cancelQuery` and an expiry do. Returns the tasks cancelled.
    size_t closeQueryLocked(QueryEntry & query) TSA_REQUIRES(tasks_mutex);

    /// Whether a status poll of the query replies at once: one of its tasks has ended, or has failed and the failure is not reported.
    bool hasUrgentNewsLocked(const QueryEntry & query) TSA_REQUIRES(tasks_mutex);

    struct DroppedTasks
    {
        size_t ended = 0;
        /// Still running, so not dropped.
        size_t running = 0;
    };

    /// Drops the ended tasks of the query.
    DroppedTasks dropEndedTasksLocked(const QueryEntry & query) TSA_REQUIRES(tasks_mutex);

    /// Cancels the queries whose lease expired, and drops the expired and the released ones whose tasks have all ended. Returns when
    /// to look again, at least 500 ms later: at the earliest lease deadline, sooner while a dropped query waits for its tasks;
    /// nothing when no query can expire.
    std::optional<std::chrono::steady_clock::time_point> expireQueries();

    /// Moves the next run of `expireQueries` to `at` if that is earlier, and wakes the expiry thread.
    void scheduleExpiryCheck(std::chrono::steady_clock::time_point at);

    const UInt64 query_lease_ms;

    std::unordered_map<String, TaskStatePtr> tasks TSA_GUARDED_BY(tasks_mutex);
    /// By token.
    UnorderedMapWithMemoryTracking<String, QueryEntry> queries TSA_GUARDED_BY(tasks_mutex);
    std::mutex tasks_mutex;

    std::mutex expiry_mutex;
    std::condition_variable expiry_wakeup;
    /// Guarded by `expiry_mutex`.
    bool expiry_stopped = false;
    /// When `expireQueries` runs next; nothing while no query can expire. Guarded by `expiry_mutex`.
    std::optional<std::chrono::steady_clock::time_point> next_expiry_check;
    /// Runs `expireQueries` when `next_expiry_check` is due; joined by `shutdown`.
    std::optional<ThreadFromGlobalPool> expiry_thread;
};

}
