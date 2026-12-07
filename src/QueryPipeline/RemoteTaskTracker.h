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
#include <Common/VectorWithMemoryTracking.h>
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

    /// One status poller per worker runs at a time.
    RemoteTaskTracker(size_t workers, String unique_query_id_, ContextPtr context_, DistributedQueryCancellationPtr cancellation_,
        StageWakeupPtr stage_wakeup_, LoggerPtr logger_);

    ~RemoteTaskTracker();

    /// Whether forwarded worker logs have somewhere to go: the initiator's `send_logs_level` queue.
    bool receivesWorkerLogs() const { return initiator_logs_queue != nullptr; }

    /// Tracks a task whose start is still to be sent: `waitForStage` counts it and `cancel` cancels it, nothing polls it.
    /// Never runs after `cancel`: `start` and `cleanup` both hold the source's `executor_mutex`.
    void registerTask(const String & stage_name, RunningTaskInfo task_info);

    /// Polls a registered task once its worker has replied to the start: before that the worker answers `Unknown task`.
    void startPolling(const String & stage_name, const String & task_name);

    /// Wait for all tasks of the stage to finish
    bool waitForStage(const String & stage_name, std::optional<UInt64> timeout_ms);

    /// Marks the tasks of a batch as sent; false, and nothing marked, once `cancel` has started, so the batch is not sent.
    bool markSent(const Strings & task_ids);

    /// Records that the query is open under `token` on the worker with a lease of `lease_ms` (0: it does not expire), and returns
    /// the token its tasks start under there: the first one recorded for the endpoint, which several worker indices can share.
    /// Nothing once `cancel` started. The caller cleans up `token` itself when it is not returned.
    [[nodiscard]] std::optional<String> addOpenedWorker(const String & endpoint_uri, const String & token, UInt64 lease_ms);

    [[nodiscard]] bool cancelStarted();

    /// Throws when the query is cancelled or over its time limit.
    void checkCancelled();

    /// Tears down the query on its workers when it ends, once: a task never sent is dropped, the query is cancelled where sent
    /// tasks have not ended and they are waited for, and every worker the query was opened on cleans it up. Each worker is torn
    /// down in parallel and without the lock, so that the pollers can exit. It can run on the killed query's own thread, so its
    /// requests skip the query cancellation check.
    void cancel();

    /// Applies a status of the task: forwards its progress and logs, records its failure, keeps the status for `cancel`, stops
    /// polling an ended task, and counts it finished, which wakes its stage's waiter. Returns whether the task has ended.
    bool applyTaskUpdate(const String & unique_task_id, DistributedQueryTaskStatus update);

private:
    /// A task's status as its worker reports it.
    enum class WorkerTaskStatus : uint8_t
    {
        Running,
        Failing,
        Finished,
        Cancelled,
        Failed,
        UnknownTask,
        /// The worker no longer knows the query: it restarted, or the query expired there.
        QueryLost,
    };

    /// Throws on a status this coordinator does not know.
    static WorkerTaskStatus parseWorkerTaskStatus(const String & status);

    /// The task has ended on the worker. A `Failing` task has not: it still frees its resources.
    static bool isStatusEnded(WorkerTaskStatus status);

    /// Record a task's failed status under the worker's error code, so the client sees it and the
    /// record can rank it. A status other than `Failed` or `Failing` carries no code and gets the
    /// generic remote error code, which ranks below a known root cause. A failing task reports its
    /// failure on every poll until it ends, but it is recorded once.
    void recordTaskFailureOnce(const RunningTaskInfo & task, const DistributedQueryTaskStatus & task_status);

    /// Log the exception, record it as the query's failure, and request cancellation. The status
    /// check threads call it from their catch blocks, so a failure there surfaces through
    /// `checkCancelled` instead of escaping the thread and terminating the server.
    void recordFailure(std::exception_ptr exception);

    /// Pushes a warning to the client under the task's id.
    void pushInitiatorLogLine(const String & query_id, const String & text);

    /// Forwards the batch and warns about lines lost to a retried poll (a gap before `begin_offset`) and
    /// about lines dropped on the worker. After `cancel`, polls of one task can overlap, so only rows are forwarded.
    void handleWorkerLogs(const RunningTaskInfo & task, DistributedQueryTaskStatus & task_status);

    /// Polls the unfinished tasks of one worker together until none is left; a later start on the worker starts it again.
    void pollWorker(const String & endpoint_uri);

    void stopPolling(const String & endpoint_uri);

    /// Cancels the query on one worker if it has unfinished `tasks`, waits a bounded time for them to end, since their last
    /// statuses carry their failures and their last logs, and cleans the query up there: the worker drops a task that is still
    /// running when it ends.
    void tearDownWorker(const String & endpoint_uri, const String & token, VectorWithMemoryTracking<RunningTaskInfo> tasks) noexcept;

    /// How long the teardown waits for the tasks of one worker to end, for their last statuses.
    static constexpr Int64 TEARDOWN_WAIT_MS = 3000;

    void tryCleanupQuery(const String & endpoint_uri, const String & token) noexcept;

    /// The token the query is open under on the worker, empty if it was not opened there.
    String workerToken(const String & endpoint_uri);

    /// A request under the token reached the worker, which renewed the query's lease.
    void markRenewed(const String & endpoint_uri);

    /// Renews the query on each worker not heard from for a third of its lease: a worker with no running task gets no status
    /// polls. Fails the query when a worker no longer knows it.
    void renewIdleWorkers();

    void setTaskFinished(const String & stage_name);

    struct StageInfo
    {
        const String name;
        Int64 started_tasks = 0;
        Int64 finished_tasks = 0;
        std::promise<void> promise;
        bool promise_signaled = false;
    };

    using StageInfoPtr = std::shared_ptr<StageInfo>;

    const size_t workers_count;
    const String unique_query_id;
    ContextPtr context;
    QueryStatusPtr query_status;

    std::mutex lock;
    UnorderedMapWithMemoryTracking<String, StageInfoPtr> all_stages TSA_GUARDED_BY(lock);
    struct RegisteredTask
    {
        String stage_name;
        RunningTaskInfo info;
        /// Its batch was handed to the worker client, so the task can be on the worker.
        bool sent = false;
        /// The last status its worker reported, none before the first.
        std::optional<WorkerTaskStatus> status;

        /// `cancel` does not wait for an ended task, it only forgets it.
        [[nodiscard]] bool hasEnded() const { return status && isStatusEnded(*status); }
    };
    /// Every registered task by its unique id, kept until the query ends.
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
    struct PolledTask
    {
        String stage_name;
        RunningTaskInfo info;
    };
    /// The unfinished tasks of a worker that its poller asks about, and whether the poller runs.
    struct PolledWorker
    {
        VectorWithMemoryTracking<PolledTask> tasks;
        bool polling = false;
    };
    UnorderedMapWithMemoryTracking<String, PolledWorker> polled_workers TSA_GUARDED_BY(lock);
    UnorderedMapWithMemoryTracking<String, std::shared_future<void>> stage_results TSA_GUARDED_BY(lock);
    DistributedQueryCancellationPtr cancellation;
    StageWakeupPtr stage_wakeup;
    ThreadPool thread_pool;
    LoggerPtr logger;

    /// Initiator logs queue captured at construction so it is tied to the main query's thread
    InternalTextLogsQueuePtr initiator_logs_queue = CurrentThread::getInternalTextLogsQueue();
    /// The query's, so the requests of the pollers and the teardown count in its profile events.
    ThreadGroupPtr thread_group = CurrentThread::getGroup();
};

}
