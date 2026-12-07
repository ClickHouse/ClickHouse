#pragma once

#include <QueryPipeline/DistributedPlanExecutor.h>
#include <Server/StatelessWorker/StatelessWorkerProtocol.h>
#include <Interpreters/Context_fwd.h>
#include <Interpreters/InternalTextLogsQueue.h>
#include <Common/CurrentThread.h>
#include <Common/DequeWithMemoryTracking.h>
#include <Common/Logger.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/ThreadPool.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <base/defines.h>
#include <base/types.h>

#include <atomic>
#include <chrono>
#include <exception>
#include <future>
#include <memory>
#include <mutex>
#include <optional>

namespace DB
{

/// Tracks the statuses of running tasks in parallel, collects progress counters.
class RemoteTaskTracker
{
public:
    struct RunningTaskInfo
    {
        String endpoint_uri;
        String task_id;
    };

    RemoteTaskTracker(String unique_query_id_, Int64 max_in_flight_requests_, ContextPtr context_, DistributedQueryCancellationPtr cancellation_,
        StageWakeupPtr stage_wakeup_, LoggerPtr logger_);
    ~RemoteTaskTracker();

    /// Whether forwarded worker logs have somewhere to go: the initiator's `send_logs_level` queue.
    bool receivesWorkerLogs() const { return initiator_logs_queue != nullptr; }

    /// Tracks a task whose start is still to be sent: `waitForStage` counts it and `cancel` cancels it, nothing polls it.
    /// Never runs after `cancel`: `start` and `cleanup` both hold the source's `executor_mutex`.
    void registerTask(const String & stage_name, RunningTaskInfo task_info);

    /// Polls a registered task once its worker has replied to the start: before that the worker answers `Unknown task`.
    void startPolling(const String & stage_name, const String & task_name);

    /// Records that the query is open under `token` on the worker with a lease of `lease_ms` (0: it does not expire), and returns
    /// the token its tasks start under there: the first one recorded for the endpoint, which several worker indices can share.
    /// Nothing once `cancel` started. The caller cleans up `token` itself when it is not returned.
    [[nodiscard]] std::optional<String> addOpenedWorker(const String & endpoint_uri, const String & token, UInt64 lease_ms);

    [[nodiscard]] bool cancelStarted();

    /// Wait for all tasks of the stage to finish
    bool waitForStage(const String & stage_name, std::optional<UInt64> timeout_ms);

    /// Tears the query down on its workers, once: `cancel_query` to each worker with tasks still tracked (they leave
    /// `stage_tasks` here), a bounded wait for their final statuses, then `cleanup_query` to every worker the query was opened on.
    /// Collects them under the lock and sends the requests without it, so that the `checkStatusFunc` threads can exit. It can
    /// run on the killed query's own thread, so its requests skip the query cancellation check.
    void cancel();

    /// Applies a status of the task: forwards its progress and logs, records its failure, and counts it finished, which wakes
    /// its stage's waiter. Returns whether the task has ended.
    bool applyTaskUpdate(const String & unique_task_id, DistributedQueryTaskStatus update);

private:
    /// Record a task's failed status under the worker's error code, so the client sees it and the
    /// record can rank it. A status other than `Failed` or `Failing` carries no code and gets the
    /// generic remote error code, which ranks below a known root cause. A failing task reports its
    /// failure on every poll until it ends, but it is recorded once.
    void recordTaskFailureOnce(const RunningTaskInfo & task, const DistributedQueryTaskStatus & task_status);

    /// Log the exception, record it as the query's failure, and request cancellation. The status
    /// check threads call it from their catch blocks, so a failure there surfaces through
    /// `checkCancelled` instead of escaping the thread and terminating the server.
    void recordFailure(std::exception_ptr exception);

    void checkCancelled();

    /// Status-check threads are not attached to the query, so a plain `LOG_WARNING` would not reach the client.
    void pushInitiatorLogLine(const String & query_id, const String & text);

    /// Forwards the batch and warns about lines lost to a retried poll (a gap before `begin_offset`) and
    /// about lines dropped on the worker. After `cancel`, polls of one task can overlap, so only rows are forwarded.
    void handleWorkerLogs(const RunningTaskInfo & task, DistributedQueryTaskStatus & task_status);

    /// Thread function to check one task: polls its worker and applies the status. If the task has not ended, adds it back
    /// to the queue for checking.
    void checkStatusFunc(const String & stage_name, const RunningTaskInfo & task);

    void tryForgetTask(const RunningTaskInfo & task) noexcept;

    /// The token the query is open under on the worker, empty if it was not opened there.
    String workerToken(const String & endpoint_uri);

    /// A request under the token reached the worker, which renewed the query's lease.
    void markRenewed(const String & endpoint_uri);

    /// Renews the query on each worker not heard from for a third of its lease: a worker with no running task gets no status
    /// polls. Fails the query when a worker no longer knows it.
    void renewIdleWorkers();

    /// The task has ended on the worker. A `Failing` task has not: it still frees its resources.
    static bool isTerminalTaskStatus(const String & status);

    /// Polls the worker until the task reaches a terminal state or a bounded time budget elapses.
    /// Returns the terminal status when the task is known to be terminal (or already gone from the
    /// worker), nothing on timeout or a status-request error.
    std::optional<DistributedQueryTaskStatus> waitForTaskTerminal(const RunningTaskInfo & task) noexcept;

    void addTaskToCheckQueue(const String & stage_name, const String & task_name);

    void setTaskFinished(const String & stage_name, const String & task_name);

    /// Picks the next task from the queue.
    /// The queue contains stages and within each stage there is a queue of unfinished tasks.
    /// This allows to pick tasks from all stages and thus track progress of all stages in parallel.
    std::optional<std::pair<String, String>> getNextTaskToCheck() TSA_REQUIRES(lock);

    void enqueueGetStatus();

    struct StageInfo
    {
        const String name;
        /// Queue of the tasks from this stage that are not finished and are not being checked at the moment
        DequeWithMemoryTracking<String> tasks_to_check;
        Int64 started_tasks = 0;
        Int64 finished_tasks = 0;
        std::promise<void> promise;
        bool promise_signaled = false;
    };

    using StageInfoPtr = std::shared_ptr<StageInfo>;

    const String unique_query_id;
    ContextPtr context;
    QueryStatusPtr query_status;

    const Int64 max_in_flight_requests;

    std::mutex lock;
    UnorderedMapWithMemoryTracking<String, StageInfoPtr> all_stages TSA_GUARDED_BY(lock);
    UnorderedMapWithMemoryTracking<String, MapWithMemoryTracking<String, RunningTaskInfo>> stage_tasks TSA_GUARDED_BY(lock);
    struct RegisteredTask
    {
        String stage_name;
        RunningTaskInfo info;
    };
    /// Every registered task by its unique id, kept until the query ends, so `applyTaskUpdate` finds a task that already left
    /// `stage_tasks`.
    UnorderedMapWithMemoryTracking<String, RegisteredTask> registered_tasks TSA_GUARDED_BY(lock);
    struct OpenedWorker
    {
        String token;
        UInt64 lease_ms = 0;
        std::chrono::steady_clock::time_point renewed_at;
    };
    /// The workers the query is open on, by endpoint.
    UnorderedMapWithMemoryTracking<String, OpenedWorker> opened_workers TSA_GUARDED_BY(lock);
    /// Per task: where the next batch should start and how many worker drops were already reported.
    /// Kept after the task ends, so a late poll reads as "nothing new".
    struct WorkerLogCursor
    {
        UInt64 expected_offset = 0;
        UInt64 dropped_reported = 0;
    };
    UnorderedMapWithMemoryTracking<String, WorkerLogCursor> worker_log_cursors TSA_GUARDED_BY(lock);
    /// Set by `cancel`: status polls of one task may overlap from then on, see `handleWorkerLogs`.
    bool cancel_started TSA_GUARDED_BY(lock) = false;
    /// Tasks whose failure is recorded, see `recordTaskFailureOnce`.
    UnorderedSetWithMemoryTracking<String> tasks_with_recorded_failure TSA_GUARDED_BY(lock);
    std::atomic<Int64> in_flight_request_count = 0;
    /// Queue of stages that have unfinished tasks to be checked
    DequeWithMemoryTracking<StageInfoPtr> stages_to_check TSA_GUARDED_BY(lock);
    UnorderedMapWithMemoryTracking<String, std::shared_future<void>> stage_results TSA_GUARDED_BY(lock);
    DistributedQueryCancellationPtr cancellation;
    StageWakeupPtr stage_wakeup;
    ThreadPool thread_pool;
    LoggerPtr logger;

    /// Initiator logs queue captured at construction so it is tied to the main query's thread
    InternalTextLogsQueuePtr initiator_logs_queue = CurrentThread::getInternalTextLogsQueue();
};

}
