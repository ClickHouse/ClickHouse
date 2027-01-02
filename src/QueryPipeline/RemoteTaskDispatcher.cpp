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
#include <base/scope_guard.h>

#include <algorithm>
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
    extern const SettingsUInt64 distributed_plan_worker_query_lease_ms;
    extern const SettingsBool use_query_condition_cache;
    extern const SettingsBool allow_experimental_analyzer;
}

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

namespace
{

UInt64 getQueryLeaseMs(const ContextPtr & context)
{
    const UInt64 lease_ms = context->getSettingsRef()[Setting::distributed_plan_worker_query_lease_ms];
    if (lease_ms < MIN_QUERY_LEASE_MS || lease_ms > MAX_QUERY_LEASE_MS)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Setting `distributed_plan_worker_query_lease_ms` must be between {} and {}, got {}",
            MIN_QUERY_LEASE_MS, MAX_QUERY_LEASE_MS, lease_ms);
    return lease_ms;
}

}

RemoteTaskDispatcher::RemoteTaskDispatcher(const UUID & unique_query_id_, const VectorWithMemoryTracking<WorkerAddress> & worker_addresses,
    String initial_query_id_, ExchangeDescriptions exchanges_, SettingsChanges settings_changes_, UInt64 formats_version,
    ContextPtr context_, DistributedQueryCancellationPtr cancellation_, StageWakeupPtr stage_wakeup_, LoggerPtr logger_,
    DistributedPlanStageProgressPtr stage_progress)
    : unique_query_id(toString(unique_query_id_))
    , initial_query_id(std::move(initial_query_id_))
    , exchanges(std::move(exchanges_))
    , settings_changes(std::move(settings_changes_))
    , query_secrets(CurrentThread::getQuerySecrets())
    , context(std::move(context_))
    , cancellation(std::move(cancellation_))
    , logger(std::move(logger_))
    , query_lease_ms(getQueryLeaseMs(context))
    , running_tasks(unique_query_id, initial_query_id, worker_addresses.size(), query_lease_ms, formats_version, context, cancellation,
        std::move(stage_wakeup_), logger, std::move(stage_progress))
    /// One sender per worker, so all workers get their batches at the same time. No free threads: the batches usually go out at
    /// the start, and an idle sender would hold a global pool thread until the query ends.
    , task_senders(CurrentMetrics::DistributedPlanTaskDispatchThreads, CurrentMetrics::DistributedPlanTaskDispatchThreadsActive,
        CurrentMetrics::DistributedPlanTaskDispatchThreadsScheduled, std::max<size_t>(worker_addresses.size(), 1), /*max_free_threads=*/ 0,
        /*queue_size=*/ 0)
{
    workers.reserve(worker_addresses.size());
    for (const auto & address : worker_addresses)
        workers.push_back(std::make_unique<Worker>(
            makeStatelessWorkerEndpointUri(address.host, address.stateless_worker_port, formats_version, context)));
}

void RemoteTaskDispatcher::enqueueStage(StagePerWorker stage)
{
    for (auto & [worker_index, worker_stage] : stage)
    {
        auto & batch = workers.at(worker_index)->queued_batch;
        if (!batch)
        {
            batch.emplace();
            batch->initial_query_id = initial_query_id;
            batch->exchanges = exchanges;
            batch->settings_changes = settings_changes;
            batch->query_secrets = query_secrets;
        }
        batch->stages.push_back(std::move(worker_stage));
    }
}

void RemoteTaskDispatcher::registerQueuedTasks(const Worker & worker, const DistributedQueryTaskBatch & batch)
{
    for (const auto & batch_stage : batch.stages)
    {
        for (const auto & batch_task : batch_stage.tasks)
        {
            RemoteTaskTracker::RunningTaskInfo task_info{worker.endpoint_uri, makeUniqueTaskId(unique_query_id, batch_task.task.task_id)};
            LOG_DEBUG(logger, "Queueing task {} for {}", task_info.task_id, task_info.endpoint_uri);
            running_tasks.registerTask(batch_stage.name, std::move(task_info));
            ProfileEvents::increment(ProfileEvents::DistributedPlanRemoteTasks);
        }
    }
}

void RemoteTaskDispatcher::flush()
{
    for (auto & worker_ptr : workers)
    {
        auto & worker = *worker_ptr;
        if (!worker.queued_batch)
            continue;
        registerQueuedTasks(worker, *worker.queued_batch);

        bool start_sender = false;
        {
            std::lock_guard lock(worker.mutex);
            worker.batches.push_back(std::move(*worker.queued_batch));
            start_sender = !std::exchange(worker.send_in_flight, true);
        }
        worker.queued_batch.reset();

        if (!start_sender)
            continue;

        try
        {
            task_senders.scheduleOrThrow([this, &worker, thread_group = CurrentThread::getGroup()]
            {
                ThreadGroupSwitcher switcher(thread_group, ThreadName::DISTRIBUTED_QUERY_TASK);
                try
                {
                    sendQueuedBatches(worker);
                }
                catch (...)
                {
                    stopSending(worker);
                    tryLogCurrentException(logger, fmt::format("Cannot send a batch of tasks to {}", worker.endpoint_uri));
                    cancellation->recordCurrentException();
                }
            });
        }
        catch (...)
        {
            stopSending(worker);
            cancellation->recordCurrentException();
            throw;
        }
    }
}

std::optional<DistributedQueryTaskBatch> RemoteTaskDispatcher::takeNextBatch(Worker & worker)
{
    std::lock_guard lock(worker.mutex);
    /// A cancelled query needs no more tasks; the teardown cancels the tracked ones on their worker.
    if (worker.batches.empty() || cancellation->isCancelled())
    {
        worker.batches.clear();
        worker.send_in_flight = false;
        return std::nullopt;
    }
    auto batch = std::move(worker.batches.front());
    worker.batches.pop_front();
    return batch;
}

void RemoteTaskDispatcher::stopSending(Worker & worker)
{
    std::lock_guard lock(worker.mutex);
    worker.batches.clear();
    worker.send_in_flight = false;
}

std::optional<String> RemoteTaskDispatcher::openOnWorker(Worker & worker)
{
    {
        std::lock_guard lock(worker.mutex);
        if (worker.token)
            return worker.token;
    }
    const String & endpoint_uri = worker.endpoint_uri;
    ProfileEvents::increment(ProfileEvents::DistributedPlanQueryOpenRequests);
    const auto opened_token = openQuery(endpoint_uri, unique_query_id, query_lease_ms, context);
    auto token = running_tasks.addOpenedWorker(endpoint_uri, opened_token);
    if (token != opened_token)
    {
        /// The teardown has already taken its list of workers, or the sender of another index of the same endpoint opened the
        /// query there first, so this token is released here.
        try
        {
            ProfileEvents::increment(ProfileEvents::DistributedPlanQueryCleanupRequests);
            cleanupQuery(endpoint_uri, unique_query_id, opened_token, context);
        }
        catch (...)
        {
            tryLogCurrentException(logger, fmt::format("cleanupQuery on {}", endpoint_uri));
        }
    }
    if (!token)
        return std::nullopt;
    std::lock_guard lock(worker.mutex);
    worker.token = token;
    return worker.token;
}

void RemoteTaskDispatcher::sendQueuedBatches(Worker & worker)
{
    TaskCollectors collectors;
    collectors.logs = running_tasks.receivesWorkerLogs();
    const auto & settings = context->getSettingsRef();
    collectors.query_condition_cache = settings[Setting::use_query_condition_cache] && settings[Setting::allow_experimental_analyzer];
    collectors.query_log = running_tasks.receivesWorkerQueryLog();
    while (auto batch = takeNextBatch(worker))
    {
        const auto token = openOnWorker(worker);
        if (!token || !running_tasks.beginSend())
        {
            stopSending(worker);
            return;
        }
        /// Ends after `markStarted` below, so the teardown waits for the tasks without a gap.
        SCOPE_EXIT(running_tasks.endSend());
        size_t task_count = 0;
        for (const auto & batch_stage : batch->stages)
            task_count += batch_stage.tasks.size();
        LOG_DEBUG(logger, "Sending a batch of {} tasks of {} stages to {}", task_count, batch->stages.size(), worker.endpoint_uri);
        try
        {
            sendTaskBatch(worker.endpoint_uri, unique_query_id, *token, *batch, collectors, context);
        }
        catch (const HTTPException & e)
        {
            /// The teardown closed the query on the worker while the batch was on the wire, and the worker refused it.
            if (e.getHTTPStatus() == Poco::Net::HTTPResponse::HTTP_CONFLICT && running_tasks.cancelStarted())
            {
                LOG_DEBUG(logger, "{} refused a batch of a query that is torn down", worker.endpoint_uri);
                stopSending(worker);
                return;
            }
            throw;
        }
        ProfileEvents::increment(ProfileEvents::DistributedPlanTaskBatches);
        ProfileEvents::increment(ProfileEvents::DistributedPlanRemoteTasksSent, task_count);
        for (const auto & batch_stage : batch->stages)
            for (const auto & batch_task : batch_stage.tasks)
                running_tasks.markStarted(makeUniqueTaskId(unique_query_id, batch_task.task.task_id));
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
