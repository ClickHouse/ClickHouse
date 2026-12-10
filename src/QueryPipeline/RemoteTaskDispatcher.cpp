#include <QueryPipeline/RemoteTaskDispatcher.h>

#include <Server/StatelessWorker/StatelessWorkerClient.h>
#include <Interpreters/Context.h>
#include <IO/WriteHelpers.h>
#include <Core/Settings.h>
#include <Common/CurrentMetrics.h>
#include <Common/CurrentThread.h>
#include <Common/Exception.h>
#include <Common/ProfileEvents.h>
#include <Common/ThreadGroupSwitcher.h>
#include <Common/logger_useful.h>
#include <Common/setThreadName.h>
#include <IO/HTTPCommon.h>

#include <algorithm>
#include <condition_variable>
#include <utility>

namespace CurrentMetrics
{
    extern const Metric DistributedPlanTaskDispatchThreads;
    extern const Metric DistributedPlanTaskDispatchThreadsActive;
    extern const Metric DistributedPlanTaskDispatchThreadsScheduled;
}

namespace ProfileEvents
{
    extern const Event DistributedPlanRemoteTasks;
    extern const Event DistributedPlanTaskBatches;
    extern const Event DistributedPlanRemoteTasksSent;
    extern const Event DistributedPlanQueryOpenRequests;
    extern const Event DistributedPlanQueryCleanupRequests;
}

namespace DB
{

namespace Setting
{
    extern const SettingsUInt64 distributed_plan_task_dispatch_threads;
    extern const SettingsBool distributed_plan_task_dispatch_batching;
    extern const SettingsUInt64 distributed_plan_task_dispatch_stages_per_flush;
    extern const SettingsUInt64 distributed_plan_worker_query_lease_ms;
}

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

namespace
{

std::optional<UInt64> stagesPerFlush(const ContextPtr & query_context)
{
    if (const UInt64 stages = query_context->getSettingsRef()[Setting::distributed_plan_task_dispatch_stages_per_flush])
        return stages;
    return std::nullopt;
}

}

RemoteTaskDispatcher::RemoteTaskDispatcher(const UUID & unique_query_id_, const VectorWithMemoryTracking<WorkerAddress> & workers,
    String initial_query_id_, ExchangeDescriptions exchanges_, SettingsChanges settings_changes_,
    ContextPtr context_, DistributedQueryCancellationPtr cancellation_, StageWakeupPtr stage_wakeup_, LoggerPtr logger_)
    : unique_query_id(unique_query_id_)
    , initial_query_id(std::move(initial_query_id_))
    , exchanges(std::move(exchanges_))
    , settings_changes(std::move(settings_changes_))
    , context(std::move(context_))
    , cancellation(std::move(cancellation_))
    , logger(std::move(logger_))
    , running_tasks(toString(unique_query_id), workers.size(), context, cancellation, std::move(stage_wakeup_), logger)
    , batch_dispatch(context->getSettingsRef()[Setting::distributed_plan_task_dispatch_batching])
    , stages_per_flush(stagesPerFlush(context))
    , query_lease_ms(context->getSettingsRef()[Setting::distributed_plan_worker_query_lease_ms])
{
    if (query_lease_ms == 0)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Setting `distributed_plan_worker_query_lease_ms` must be positive");

    for (const auto & worker : workers)
        worker_endpoint_uris.push_back(makeStatelessWorkerEndpointUri(worker.host, worker.stateless_worker_port, context));

    /// One sender per worker at a time, so more threads than workers would stay idle.
    const size_t worker_count = std::max<size_t>(workers.size(), 1);
    const UInt64 dispatch_threads = context->getSettingsRef()[Setting::distributed_plan_task_dispatch_threads];
    const size_t sender_threads = dispatch_threads == 0 ? worker_count : std::min<size_t>(dispatch_threads, worker_count);
    /// No free threads: the batches usually go out at the start, and an idle sender would hold a global pool thread until the query ends.
    task_senders.emplace(CurrentMetrics::DistributedPlanTaskDispatchThreads, CurrentMetrics::DistributedPlanTaskDispatchThreadsActive,
        CurrentMetrics::DistributedPlanTaskDispatchThreadsScheduled, sender_threads, /*max_free_threads=*/ 0, /*queue_size=*/ 0);
}

void RemoteTaskDispatcher::enqueueStage(StagePerWorker stage)
{
    appendStagesToBatches(std::move(stage));

    if (stages_per_flush && ++stages_since_flush >= *stages_per_flush)
    {
        stages_since_flush = 0;
        flush();
    }
}

void RemoteTaskDispatcher::appendStagesToBatches(StagePerWorker stage)
{
    for (auto & [worker, worker_stage] : stage)
    {
        if (batch_dispatch)
        {
            auto & batches = queued_batches[worker];
            auto & batch = batches.empty() ? addBatch(worker) : batches.back();
            batch.stages.push_back(std::move(worker_stage));
            continue;
        }

        for (auto & task : worker_stage.tasks)
        {
            auto & batch_stage = addBatch(worker).stages.emplace_back();
            batch_stage.name = worker_stage.name;
            batch_stage.serialized_query_plan = worker_stage.serialized_query_plan;
            batch_stage.tasks.push_back(std::move(task));
        }
    }
}

DistributedQueryTaskBatch & RemoteTaskDispatcher::addBatch(WorkerIndex worker)
{
    auto & batch = queued_batches[worker].emplace_back();
    batch.initial_query_id = initial_query_id;
    batch.exchanges = exchanges;
    batch.settings_changes = settings_changes;
    return batch;
}

void RemoteTaskDispatcher::registerQueuedTasks(WorkerIndex worker, const VectorWithMemoryTracking<DistributedQueryTaskBatch> & batches)
{
    for (const auto & batch : batches)
    {
        for (const auto & batch_stage : batch.stages)
        {
            for (const auto & batch_task : batch_stage.tasks)
            {
                RemoteTaskTracker::RunningTaskInfo task_info{worker_endpoint_uris[worker], makeUniqueTaskId(unique_query_id, batch_task.task.task_id)};
                LOG_DEBUG(logger, "Queueing task {} for {}", task_info.task_id, task_info.endpoint_uri);
                running_tasks.registerTask(batch_stage.name, std::move(task_info));
                ProfileEvents::increment(ProfileEvents::DistributedPlanRemoteTasks);
            }
        }
    }
}

void RemoteTaskDispatcher::flush()
{
    for (auto & [worker, batches] : queued_batches)
    {
        registerQueuedTasks(worker, batches);

        auto & queue = send_queues[worker];
        if (!queue)
            queue = std::make_shared<WorkerSendQueue>();
        bool start_sender = false;
        {
            std::lock_guard lock(queue->mutex);
            for (auto & batch : batches)
                queue->batches.push_back(std::move(batch));
            start_sender = !std::exchange(queue->send_in_flight, true);
        }

        if (!start_sender)
            continue;

        try
        {
            task_senders->scheduleOrThrow(
                [this, worker, queue, query_cancellation = cancellation, task_logger = logger, thread_group = CurrentThread::getGroup()]
                {
                    ThreadGroupSwitcher switcher(thread_group, ThreadName::DISTRIBUTED_QUERY_TASK);
                    try
                    {
                        sendQueuedBatches(worker, queue);
                    }
                    catch (...)
                    {
                        tryLogCurrentException(task_logger, fmt::format("Cannot send a batch of tasks to {}", worker_endpoint_uris[worker]));
                        query_cancellation->recordCurrentException();
                    }
                });
        }
        catch (...)
        {
            /// The tasks are tracked, so the teardown cancels them on their worker.
            {
                std::lock_guard lock(queue->mutex);
                queue->batches.clear();
                queue->send_in_flight = false;
            }
            cancellation->recordCurrentException();
            throw;
        }
    }
    queued_batches.clear();
}

std::optional<DistributedQueryTaskBatch> RemoteTaskDispatcher::takeNextBatch(WorkerSendQueue & queue)
{
    std::lock_guard lock(queue.mutex);
    /// A cancelled query needs no more tasks; the teardown cancels the tracked ones on their worker.
    if (queue.batches.empty() || cancellation->isCancelled())
    {
        queue.batches.clear();
        queue.send_in_flight = false;
        return std::nullopt;
    }
    auto batch = std::move(queue.batches.front());
    queue.batches.pop_front();
    return batch;
}

void RemoteTaskDispatcher::stopSending(WorkerSendQueue & queue)
{
    std::lock_guard lock(queue.mutex);
    queue.batches.clear();
    queue.send_in_flight = false;
}

/// TODO AI made this decision: the opens run on the senders and the wait checks the cancellation every 100 ms, since the caller
/// holds `executor_mutex`, which `onCancel` takes: a worker that does not answer must not hold up `KILL QUERY`.
void RemoteTaskDispatcher::openWorkers(const SetWithMemoryTracking<WorkerIndex> & workers)
{
    struct PendingOpens
    {
        std::mutex mutex;
        std::condition_variable all_done;
        size_t left = 0;
        std::exception_ptr first_failure;
    };
    auto pending = std::make_shared<PendingOpens>();
    for (const auto worker : workers)
    {
        auto & queue = send_queues[worker];
        if (!queue)
            queue = std::make_shared<WorkerSendQueue>();
        {
            std::lock_guard lock(pending->mutex);
            ++pending->left;
        }
        task_senders->scheduleOrThrow([this, worker, queue, pending, thread_group = CurrentThread::getGroup()]
        {
            ThreadGroupSwitcher switcher(thread_group, ThreadName::DISTRIBUTED_QUERY_TASK);
            std::exception_ptr failure;
            try
            {
                openOnWorker(worker, *queue);
            }
            catch (...)
            {
                failure = std::current_exception();
            }
            std::lock_guard lock(pending->mutex);
            if (failure && !pending->first_failure)
                pending->first_failure = failure;
            if (--pending->left == 0)
                pending->all_done.notify_all();
        });
    }

    std::unique_lock lock(pending->mutex);
    while (!pending->all_done.wait_for(lock, std::chrono::milliseconds(100), [&] { return pending->left == 0; }))
    {
        lock.unlock();
        try
        {
            running_tasks.checkCancelled();
        }
        catch (...)
        {
            LOG_DEBUG(logger, "Stopped waiting for the query to open on its workers: {}", getCurrentExceptionMessage(false));
            throw;
        }
        lock.lock();
    }
    if (pending->first_failure)
        std::rethrow_exception(pending->first_failure);
}

std::optional<String> RemoteTaskDispatcher::openOnWorker(WorkerIndex worker, WorkerSendQueue & queue)
{
    {
        std::lock_guard lock(queue.mutex);
        if (queue.token)
            return queue.token;
    }
    const String & endpoint_uri = worker_endpoint_uris[worker];
    const String unique_query_id_string = toString(unique_query_id);
    ProfileEvents::increment(ProfileEvents::DistributedPlanQueryOpenRequests);
    const auto opened_token = openQuery(endpoint_uri, unique_query_id_string, query_lease_ms, context);
    auto token = running_tasks.addOpenedWorker(endpoint_uri, opened_token, query_lease_ms);
    if (token != opened_token)
    {
        /// The teardown has already taken its list of workers, or another worker index with the same endpoint opened the query
        /// there first, so this token is released here.
        try
        {
            ProfileEvents::increment(ProfileEvents::DistributedPlanQueryCleanupRequests);
            cleanupQuery(endpoint_uri, unique_query_id_string, opened_token, context);
        }
        catch (...)
        {
            tryLogCurrentException(logger, fmt::format("cleanupQuery on {}", endpoint_uri));
        }
    }
    if (!token)
        return std::nullopt;
    std::lock_guard lock(queue.mutex);
    queue.token = token;
    return queue.token;
}

void RemoteTaskDispatcher::sendQueuedBatches(const WorkerIndex worker, const std::shared_ptr<WorkerSendQueue> & queue)
{
    TaskCollectors collectors;
    collectors.logs = running_tasks.receivesWorkerLogs();
    const String unique_query_id_string = toString(unique_query_id);
    try
    {
        while (auto batch = takeNextBatch(*queue))
        {
            const auto token = openOnWorker(worker, *queue);
            Strings task_ids;
            for (const auto & batch_stage : batch->stages)
                for (const auto & batch_task : batch_stage.tasks)
                    task_ids.push_back(makeUniqueTaskId(unique_query_id, batch_task.task.task_id));
            if (!token || !running_tasks.markSent(task_ids))
            {
                stopSending(*queue);
                return;
            }
            LOG_DEBUG(logger, "Sending a batch of {} tasks of {} stages to {}", task_ids.size(), batch->stages.size(), worker_endpoint_uris[worker]);
            try
            {
                sendTaskBatch(worker_endpoint_uris[worker], unique_query_id_string, *token, *batch, unique_query_id_string, collectors, context);
            }
            catch (const HTTPException & e)
            {
                /// The teardown closed the query on the worker while the batch was on the wire, and the worker refused it.
                if (e.getHTTPStatus() == Poco::Net::HTTPResponse::HTTP_CONFLICT && running_tasks.cancelStarted())
                {
                    LOG_DEBUG(logger, "{} refused a batch of a query that is torn down", worker_endpoint_uris[worker]);
                    stopSending(*queue);
                    return;
                }
                throw;
            }
            ProfileEvents::increment(ProfileEvents::DistributedPlanTaskBatches);
            ProfileEvents::increment(ProfileEvents::DistributedPlanRemoteTasksSent, task_ids.size());
            running_tasks.markAccepted(task_ids);
        }
    }
    catch (...)
    {
        stopSending(*queue);
        throw;
    }
}

bool RemoteTaskDispatcher::waitForStage(const String & stage_name, std::optional<UInt64> timeout_ms)
{
    return running_tasks.waitForStage(stage_name, timeout_ms);
}

void RemoteTaskDispatcher::cleanup()
{
    running_tasks.cancel();
}

}
