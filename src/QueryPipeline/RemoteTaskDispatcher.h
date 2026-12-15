#pragma once

#include <QueryPipeline/DistributedPlanExecutor.h>
#include <QueryPipeline/RemoteTaskTracker.h>
#include <Common/DequeWithMemoryTracking.h>
#include <Common/Logger.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/SetWithMemoryTracking.h>
#include <Common/SettingsChanges.h>
#include <Common/ThreadPool.h>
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
    RemoteTaskDispatcher(const UUID & unique_query_id_, const VectorWithMemoryTracking<WorkerAddress> & worker_addresses,
        String initial_query_id_, ExchangeDescriptions exchanges_, SettingsChanges settings_changes_,
        ContextPtr context_, DistributedQueryCancellationPtr cancellation_, StageWakeupPtr stage_wakeup_, LoggerPtr logger_);

    /// Opens the query on `worker_indexes` in parallel and waits for them; throws the first failure, for example a refusal, or when
    /// the query is cancelled meanwhile.
    void openWorkers(const SetWithMemoryTracking<WorkerIndex> & worker_indexes);

    /// Appends each worker's part of the stage to that worker's queued batch; `flush` sends the batches.
    void enqueueStage(StagePerWorker stage);
    /// Hands the queued batches to the senders and returns without waiting for a worker's reply.
    void flush();
    bool waitForStage(const String & stage_name, std::optional<UInt64> timeout_ms);
    /// Cancels the query's tasks on their workers and cleans the query up there.
    void cleanup();

private:
    struct Worker
    {
        explicit Worker(String endpoint_uri_) : endpoint_uri(std::move(endpoint_uri_)) {}

        const String endpoint_uri;
        /// The batch `enqueueStage` built and `flush` has not handed over yet; query thread only.
        std::optional<DistributedQueryTaskBatch> queued_batch;

        std::mutex mutex;
        /// The batches handed over and not sent yet.
        DequeWithMemoryTracking<DistributedQueryTaskBatch> batches TSA_GUARDED_BY(mutex);
        /// Set while a sender job drains `batches`, cleared by the job when it finds them empty: one sender at a time, so the
        /// worker starts its stages in the walk's order, consumers before their streaming producers.
        bool send_in_flight TSA_GUARDED_BY(mutex) = false;
        /// The token the query is open under on the worker; set by `openOnWorker`.
        std::optional<String> token TSA_GUARDED_BY(mutex);
    };

    /// Tracks the tasks of `batch` before it is sent, so the teardown cancels a task whose start is in flight.
    void registerQueuedTasks(const Worker & worker, const DistributedQueryTaskBatch & batch);

    /// Pops the next batch of `worker`; nullopt, with the batches cleared for the next flush's sender, when there is none or the
    /// query is cancelled.
    std::optional<DistributedQueryTaskBatch> takeNextBatch(Worker & worker);

    /// Sends the batches of one worker in order until there are none, under the token `openWorkers` got there.
    void sendQueuedBatches(Worker & worker);

    /// The token the query is open under on `worker`, opening it on the first call; nullopt when the teardown started before
    /// the open.
    std::optional<String> openOnWorker(Worker & worker);

    /// Clears the batches and lets the next flush start a sender.
    static void stopSending(Worker & worker);

    const String unique_query_id;
    const String initial_query_id;
    const ExchangeDescriptions exchanges;
    const SettingsChanges settings_changes;
    ContextPtr context;
    DistributedQueryCancellationPtr cancellation;
    LoggerPtr logger;
    /// How long a worker keeps the query without a request from the coordinator.
    const UInt64 query_lease_ms;
    RemoteTaskTracker running_tasks;
    /// By `WorkerIndex`.
    VectorWithMemoryTracking<std::unique_ptr<Worker>> workers;
    /// Sends the batches, so the query thread never waits for a worker. Declared last, so its jobs are joined before the other
    /// members are destroyed.
    ThreadPool task_senders;
};

}
