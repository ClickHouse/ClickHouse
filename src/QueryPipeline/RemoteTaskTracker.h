#pragma once

#include <QueryPipeline/DistributedPlanExecutor.h>
#include <Server/StatelessWorker/StatelessWorkerProtocol.h>
#include <Interpreters/Context_fwd.h>
#include <Interpreters/InternalTextLogsQueue.h>
#include <Common/CurrentThread.h>
#include <Common/Logger.h>
#include <Common/ThreadPool.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <base/defines.h>
#include <base/types.h>

#include <chrono>
#include <condition_variable>
#include <exception>
#include <future>
#include <memory>
#include <mutex>
#include <optional>

namespace DB
{

/// Tracks the tasks of a query on its stateless workers with one status poll per worker, which also keeps the query alive there.
class RemoteTaskTracker
{
public:
    struct RunningTaskInfo
    {
        String endpoint_uri;
        String task_id;
    };

    /// One poll thread for each of the query's `workers`; the query is open on them with a lease of `query_lease_ms_`.
    RemoteTaskTracker(String unique_query_id_, size_t workers, UInt64 query_lease_ms_, ContextPtr context_,
        DistributedQueryCancellationPtr cancellation_, StageWakeupPtr stage_wakeup_, LoggerPtr logger_);
    /// Ends the polls of workers the query was not cleaned up on.
    ~RemoteTaskTracker();

    /// Whether forwarded worker logs have somewhere to go: the initiator's `send_logs_level` queue.
    bool receivesWorkerLogs() const { return initiator_logs_queue != nullptr; }

    /// Tracks a task whose start is still to be sent: `waitForStage` counts it and `cancel` cancels it.
    /// Never runs after `cancel`: `start` and `cleanup` both hold the source's `executor_mutex`.
    void registerTask(const String & stage_name, RunningTaskInfo task_info);

    /// Marks the tasks of a batch as sent; false, and nothing marked, once `cancel` has started, so the batch is not sent.
    bool markSent(const Strings & task_ids);

    /// Marks the tasks of a batch the worker accepted, so the teardown waits for their final statuses.
    void markAccepted(const Strings & task_ids);

    /// Records that the query is open under `token` on the worker, starts polling the worker, and returns the token its tasks
    /// start under there: the endpoint's first one. Nothing once `cancel` started; the caller cleans up a token not returned.
    [[nodiscard]] std::optional<String> addOpenedWorker(const String & endpoint_uri, const String & token);

    [[nodiscard]] bool cancelStarted();

    /// Throws when the query is cancelled or over its time limit.
    void checkCancelled();

    /// Wait for all tasks of the stage to finish
    bool waitForStage(const String & stage_name, std::optional<UInt64> timeout_ms);

    /// Tears the query down on its workers, once: `cancel_query` to each worker with sent tasks that have not ended, a wait of at
    /// most `TEARDOWN_WAIT_MS` for the polls to get the final statuses of the accepted ones, then the end of the polls and
    /// `cleanup_query` to every worker the query was opened on. The requests go to the workers in parallel.
    void cancel();

    /// Applies a status of the task: forwards its progress and logs, records its failure, and counts it finished, which wakes
    /// its stage's waiter. A final status is applied once. Returns whether the task has ended.
    bool applyTaskUpdate(const String & unique_task_id, DistributedQueryTaskStatus update);

private:
    /// A task's status as its worker reports it.
    enum class WorkerTaskStatus : uint8_t
    {
        Running,
        Failing,
        Finished,
        Failed,
    };

    /// Throws on a status this coordinator does not know.
    static WorkerTaskStatus parseWorkerTaskStatus(const String & status);

    /// The task has ended on the worker. A `Failing` task has not: it still frees its resources.
    static bool isStatusEnded(WorkerTaskStatus status);

    /// Records a failed or failing status under the worker's error code, so the client sees it and the record can rank it. A
    /// failing task reports its failure on every poll until it ends, but it is recorded once.
    void recordTaskFailureOnce(const RunningTaskInfo & task, const DistributedQueryTaskStatus & task_status);

    /// Logs the exception, records it as the query's failure and requests cancellation, so `checkCancelled` throws it.
    void recordFailure(std::exception_ptr exception);

    /// Pushes a warning to the client under the task's id.
    void pushInitiatorLogLine(const String & query_id, const String & text);

    /// Forwards the batch and warns about lines lost to a lost reply (a gap before `begin_offset`) and about lines dropped on
    /// the worker.
    void handleWorkerLogs(const RunningTaskInfo & task, DistributedQueryTaskStatus & task_status);

    /// Polls the worker with `get_statuses` until the query is cleaned up there or the tracker is destroyed. Each request
    /// acknowledges the ended tasks of the previous reply. A failed request is sent again; no reply for a lease fails the query.
    void pollWorker(const String & endpoint_uri, const String & token);

    bool pollingStopped();

    void stopPolling(const String & endpoint_uri);

    void setTaskFinished(const String & stage_name);

    /// The longest time a worker holds a status poll.
    static constexpr UInt64 MAX_POLL_WAIT_MS = 1000;
    /// How long a poll's reply may take beyond its wait.
    static constexpr UInt64 POLL_REPLY_MARGIN_MS = 5000;
    static constexpr UInt64 POLL_RETRY_PAUSE_MS = 100;
    /// How long the teardown waits for the final statuses of the tasks it cancelled.
    static constexpr UInt64 TEARDOWN_WAIT_MS = 3000;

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
    const UInt64 query_lease_ms;
    ContextPtr context;
    QueryStatusPtr query_status;

    std::mutex lock;
    UnorderedMapWithMemoryTracking<String, StageInfoPtr> all_stages TSA_GUARDED_BY(lock);
    /// Where the batch of a task is: queued, handed to the worker client, so the task can be on the worker, or accepted by the
    /// worker, so its status poll reports the task.
    enum class Dispatch : uint8_t
    {
        Queued,
        Sent,
        Accepted,
    };

    struct RegisteredTask
    {
        String stage_name;
        RunningTaskInfo info;
        Dispatch dispatch = Dispatch::Queued;
        /// The last status its worker reported, none before the first.
        std::optional<WorkerTaskStatus> status;

        [[nodiscard]] bool hasEnded() const { return status && isStatusEnded(*status); }
    };
    /// Every registered task by its unique id, kept until the query ends.
    UnorderedMapWithMemoryTracking<String, RegisteredTask> registered_tasks TSA_GUARDED_BY(lock);
    struct OpenedWorker
    {
        String token;
        bool polling = false;
    };
    /// The workers the query is open on, by endpoint.
    UnorderedMapWithMemoryTracking<String, OpenedWorker> opened_workers TSA_GUARDED_BY(lock);
    /// Per task: where the next batch should start and how many worker drops were already reported.
    struct WorkerLogCursor
    {
        UInt64 expected_offset = 0;
        UInt64 dropped_reported = 0;
    };
    UnorderedMapWithMemoryTracking<String, WorkerLogCursor> worker_log_cursors TSA_GUARDED_BY(lock);
    bool cancel_started TSA_GUARDED_BY(lock) = false;
    /// Set by `cancel` after its wait, or by the destructor: the polls end.
    bool polls_stopped TSA_GUARDED_BY(lock) = false;
    /// Notified when a task ends, a poll ends or polling stops; the teardown's wait and a poll's pause before a retry wait on it.
    std::condition_variable state_changed;
    /// Tasks whose failure is recorded, see `recordTaskFailureOnce`.
    UnorderedSetWithMemoryTracking<String> tasks_with_recorded_failure TSA_GUARDED_BY(lock);
    UnorderedMapWithMemoryTracking<String, std::shared_future<void>> stage_results TSA_GUARDED_BY(lock);
    DistributedQueryCancellationPtr cancellation;
    StageWakeupPtr stage_wakeup;
    ThreadPool thread_pool;
    LoggerPtr logger;

    /// Initiator logs queue captured at construction so it is tied to the main query's thread
    InternalTextLogsQueuePtr initiator_logs_queue = CurrentThread::getInternalTextLogsQueue();
    /// The query's, so the requests of the polls count in its profile events.
    ThreadGroupPtr thread_group = CurrentThread::getGroup();
};

}
