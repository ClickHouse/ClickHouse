#pragma once
#include <QueryPipeline/DistributedPlanExecutor.h>
#include <Server/StatelessWorker/StatelessWorkerProtocol.h>
#include <IO/Progress.h>
#include <Common/CurrentMetrics.h>
#include <Common/ThreadPool.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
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

namespace CurrentMetrics
{
    extern const Metric StatelessWorkerOpenQueries;
}

namespace DB
{

class QueryStatus;

class StatelessTaskExecutor
{
public:
    explicit StatelessTaskExecutor(size_t max_queries_);
    virtual ~StatelessTaskExecutor();

    enum Result
    {
        TaskRunnig = 2,
        TaskFinished = 3,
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

    /// Opens the query `unique_query_id` on this worker and returns the token its tasks start under: a new one on every call, so a
    /// retried open leaves the earlier entry unused until it expires. A query not renewed for `lease_ms` is cancelled and dropped.
    /// Nullopt when `max_queries` queries are open here already.
    std::optional<String> openQuery(const String & unique_query_id, UInt64 lease_ms);

    enum class StartResult
    {
        Started,
        /// The token is unknown or closed, so nothing was started.
        QueryNotOpen,
    };

    /// Registers the tasks of a `start_tasks` batch of the query open under `token` all together, skipping those already started
    /// under it, then starts them; a task that cannot start ends as failed. `QueryNotOpen`: none of the batch is registered.
    StartResult startTasks(const String & unique_query_id, const String & token, DistributedQueryTaskBatch batch,
        const TaskCollectors & collectors);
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
    /// Closes the token, cancels its tasks still running and drops it once they have ended, which frees its `max_queries` slot; an
    /// unknown token is ignored.
    void cleanupQuery(const String & unique_query_id, const String & token);

    void shutdown();

private:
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

    /// Cancels a task: the flag covers the time before the task's process-list entry exists, the entry's query the rest.
    class TaskCancellation
    {
    public:
        void cancel();
        /// Publishes the running task's query; false when the task was cancelled before, so it must not run.
        bool setQuery(std::weak_ptr<QueryStatus> query_);

    private:
        std::mutex mutex;
        bool cancelled TSA_GUARDED_BY(mutex) = false;
        std::weak_ptr<QueryStatus> query TSA_GUARDED_BY(mutex);
    };

    using TaskCancellationPtr = std::shared_ptr<TaskCancellation>;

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
        TaskCancellationPtr cancellation = std::make_shared<TaskCancellation>();
        std::shared_ptr<Progress> progress = std::make_shared<Progress>();
        /// What the coordinator asked to collect for this task.
        TaskCollectors collectors;
        /// Filled by the task's setup only when logs are collected; drained by `getStatuses`.
        std::shared_ptr<LogsQueueSlot> logs_queue = std::make_shared<LogsQueueSlot>();
        /// Lines handed to status replies so far.
        std::shared_ptr<ForwardedLogsCounter> forwarded_logs = std::make_shared<ForwardedLogsCounter>();
        /// The wake-up of the task's query.
        QueryWakeupPtr query_wakeup;
        /// A status reply has carried the task's failure, so a poll no longer replies at once for it.
        std::atomic<bool> failure_reported = false;
    };

    using TaskStatePtr = std::shared_ptr<TaskState>;

    /// The query context and the rest of what a task needs besides its description.
    struct TaskSetup;

    static TaskSetup setupTask(const String & unique_task_id, const DistributedQueryTaskDescription & task_description,
        const String & unique_query_id, const TaskCollectors & collectors, const OpenTelemetry::TracingContext & trace_context);

    /// Schedules a registered task in `thread_pool`; a task that cannot be scheduled ends as failed. `trace_context_` is the
    /// dispatch request's.
    void scheduleTask(const String & unique_task_id, TaskStatePtr task_state, TaskPromisePtr task_promise,
        DistributedQueryTaskDescription task_description_, const String & unique_query_id, OpenTelemetry::TracingContext trace_context_);

    /// The most queries open on this worker at once.
    const size_t max_queries;
    /// One thread per task up to the global pool's size, so a task never queues behind a running one.
    ThreadPool thread_pool;

    /// A query open on this worker under one token. Only `openQuery` creates one, so a start under an unknown token is refused
    /// however late it arrives.
    struct QueryEntry
    {
        String unique_query_id;
        bool open = true;
        /// Cleaned up by the coordinator or expired: unknown to requests, and dropped once its tasks have ended.
        bool released = false;
        /// Renewed by every request under the token.
        std::chrono::steady_clock::time_point expires_at;
        UInt64 lease_ms = 0;
        /// Every task started under the token. An erased task stays as null, so a repeated start is ignored.
        UnorderedMapWithMemoryTracking<String, TaskStatePtr> tasks;
        QueryWakeupPtr wakeup = std::make_shared<QueryWakeup>();
        CurrentMetrics::Increment metric_increment{CurrentMetrics::StatelessWorkerOpenQueries};
    };

    /// The entry of `token` if it belongs to `unique_query_id` and is not released, nullptr otherwise.
    QueryEntry * findQueryLocked(const String & unique_query_id, const String & token) TSA_REQUIRES(tasks_mutex);

    static void renewLocked(QueryEntry & query);

    /// Closes the query to new starts and appends the cancellations of its tasks to `cancellations`, which the caller reserves for
    /// them, so nothing throws once the query is closed.
    void closeQueryLocked(QueryEntry & query, VectorWithMemoryTracking<TaskCancellationPtr> & cancellations) TSA_REQUIRES(tasks_mutex);

    /// Whether a status poll of the query replies at once: one of its tasks has ended, or has failed and the failure is not reported.
    bool hasUrgentNewsLocked(const QueryEntry & query) TSA_REQUIRES(tasks_mutex);

    struct DroppedTasks
    {
        size_t ended = 0;
        /// Still running, so not dropped.
        size_t running = 0;
    };

    /// Drops the ended tasks of the query.
    DroppedTasks dropEndedTasksLocked(QueryEntry & query) TSA_REQUIRES(tasks_mutex);

    /// Cancels and releases the queries whose lease expired, and drops the released ones whose tasks have all ended. Returns when
    /// to look again, at least 500 ms later: at the earliest lease deadline, sooner while a released query waits for its tasks;
    /// nothing when no query can expire.
    std::optional<std::chrono::steady_clock::time_point> expireQueries();

    /// Moves the next run of `expireQueries` to `at` if that is earlier, and wakes the expiry thread.
    void scheduleExpiryCheck(std::chrono::steady_clock::time_point at);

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
