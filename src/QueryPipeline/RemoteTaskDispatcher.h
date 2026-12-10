#pragma once

#include <QueryPipeline/DistributedPlanExecutor.h>
#include <QueryPipeline/RemoteTaskTracker.h>
#include <Common/DequeWithMemoryTracking.h>
#include <Common/Logger.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/SetWithMemoryTracking.h>
#include <Common/SettingsChanges.h>
#include <Common/ThreadPool.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Interpreters/Context_fwd.h>
#include <base/defines.h>
#include <base/types.h>

#include <memory>
#include <mutex>
#include <optional>

namespace DB
{

/// Sends the tasks of a distributed query to its stateless workers in `start_tasks` batches and tracks them there.
class RemoteTaskDispatcher
{
public:
    /// The tasks of one stage, with the stage's plan, grouped by their worker.
    using StagePerWorker = MapWithMemoryTracking<WorkerIndex, DistributedQueryTaskBatch::Stage>;

    /// `workers` are the query's workers, in the order of `WorkerIndex`; the other fields are the same in every batch.
    RemoteTaskDispatcher(const UUID & unique_query_id_, const VectorWithMemoryTracking<WorkerAddress> & workers,
        String initial_query_id_, ExchangeDescriptions exchanges_, SettingsChanges settings_changes_,
        ContextPtr context_, DistributedQueryCancellationPtr cancellation_, StageWakeupPtr stage_wakeup_, LoggerPtr logger_);

    /// Opens the query on `workers` in parallel and waits for them; throws the first failure, for example a refusal, or when the
    /// query is cancelled meanwhile.
    void openWorkers(const SetWithMemoryTracking<WorkerIndex> & workers);

    /// Queues the tasks of one stage; `flush` sends them.
    void enqueueStage(StagePerWorker stage);
    /// Hands the queued batches to the senders and returns without waiting for a worker's reply.
    void flush();
    bool waitForStage(const String & stage_name, std::optional<UInt64> timeout_ms);
    /// Cancels the query's tasks on their workers and cleans the query up there.
    void cleanup();

private:
    /// The batches of one worker, sent by one sender at a time, so the worker gets them in order.
    struct WorkerSendQueue
    {
        std::mutex mutex;
        DequeWithMemoryTracking<DistributedQueryTaskBatch> batches TSA_GUARDED_BY(mutex);
        /// A sender job drains the queue: only the flush that sets it starts one, and the job clears it when it finds the queue
        /// empty, so every batch has a sender and the next one goes only after the worker scheduled the previous one. The worker
        /// then starts its stages in the walk's order, consumers before their streaming producers.
        bool send_in_flight TSA_GUARDED_BY(mutex) = false;
        /// The token the query is open under on the worker; set by `openOnWorker`.
        std::optional<String> token TSA_GUARDED_BY(mutex);
    };

    /// Appends each worker's part of the stage to that worker's last queued batch, or one batch per task when batching is off.
    void appendStagesToBatches(StagePerWorker stage);

    /// A new queued batch of `worker`, with the query's fields.
    DistributedQueryTaskBatch & addBatch(WorkerIndex worker);

    /// Tracks the tasks of `batches` before they are sent, so the teardown cancels a task whose start is in flight.
    void registerQueuedTasks(WorkerIndex worker, const VectorWithMemoryTracking<DistributedQueryTaskBatch> & batches);

    /// Pops the next batch of `queue` or returns nullopt when none is available
    /// Clears the flag to enable new thread to send tasks over the same worker queue
    std::optional<DistributedQueryTaskBatch> takeNextBatch(WorkerSendQueue & queue);

    /// Sends the batches of one worker in order until its queue is empty, under the token `openWorkers` got there.
    void sendQueuedBatches(WorkerIndex worker, const std::shared_ptr<WorkerSendQueue> & queue);

    /// The token the query is open under on `worker`, opening it on the first call; nullopt once the teardown started.
    std::optional<String> openOnWorker(WorkerIndex worker, WorkerSendQueue & queue);

    /// Clears the queue and lets the next flush start a sender.
    static void stopSending(WorkerSendQueue & queue);

    const UUID unique_query_id;
    const String initial_query_id;
    const ExchangeDescriptions exchanges;
    const SettingsChanges settings_changes;
    ContextPtr context;
    DistributedQueryCancellationPtr cancellation;
    LoggerPtr logger;
    /// The stateless worker endpoint of each worker, by `WorkerIndex`.
    VectorWithMemoryTracking<String> worker_endpoint_uris;
    RemoteTaskTracker running_tasks;
    const bool batch_dispatch;
    const std::optional<UInt64> stages_per_flush;
    /// How long a worker keeps the query without a request from the coordinator.
    const UInt64 query_lease_ms;
    /// Stages queued since `enqueueStage` last flushed; query thread only.
    size_t stages_since_flush = 0;
    /// The batches `enqueueStage` built and `flush` has not handed over yet; query thread only.
    UnorderedMapWithMemoryTracking<WorkerIndex, VectorWithMemoryTracking<DistributedQueryTaskBatch>> queued_batches;
    /// The send queue of each worker that got batches; query thread only, a sender job holds its own queue.
    UnorderedMapWithMemoryTracking<WorkerIndex, std::shared_ptr<WorkerSendQueue>> send_queues;
    /// Sends the batches, so the query thread never waits for a worker; set in the constructor. Declared last, so its jobs are
    /// joined before the other members are destroyed.
    std::optional<ThreadPool> task_senders;
};

}
