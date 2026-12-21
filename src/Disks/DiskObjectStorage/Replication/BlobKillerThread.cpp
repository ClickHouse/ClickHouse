#include <Disks/DiskObjectStorage/Replication/BlobKillerThread.h>
#include <Disks/DiskObjectStorage/MetadataStorages/IMetadataStorage.h>
#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>
#include <Disks/DiskObjectStorage/Replication/ClusterConfiguration.h>
#include <Disks/DiskObjectStorage/Replication/ObjectStorageRouter.h>

#include <Interpreters/Context.h>

#include <IO/S3NoSlowDownRetryScope.h>

#include <Core/BackgroundSchedulePool.h>

#include <Common/DelayWithJitter.h>
#include <Common/Exception.h>
#include <Common/Logger.h>
#include <Common/logger_useful.h>
#include <Common/ProfileEvents.h>

#include <algorithm>
#include <cmath>
#include <utility>
#include <vector>
#include <ranges>

#include "config.h"

#if USE_AWS_S3
#include <IO/S3Common.h>
#endif

namespace ProfileEvents
{
    extern const Event BlobKillerThreadRuns;
    extern const Event BlobKillerThreadLockedBlobs;
    extern const Event BlobKillerThreadLockedSingleBlobs;
    extern const Event BlobKillerThreadLockedBatchedBlobs;
    extern const Event BlobKillerThreadRemoveTasks;
    extern const Event BlobKillerThreadRemovedBlobs;
    extern const Event BlobKillerThreadRecordedBlobs;
    extern const Event BlobKillerThreadRecordedSingleBlobs;
    extern const Event BlobKillerThreadRecordedBatchedBlobs;
    extern const Event BlobKillerThreadLockBlobsErrors;
    extern const Event BlobKillerThreadRemoveBlobsErrors;
    extern const Event BlobKillerThreadRecordBlobsErrors;
    extern const Event BlobKillerThreadSlowDownTasks;
    extern const Event BlobKillerThreadSlowDownRounds;
    extern const Event BlobKillerThreadReducedLoadRounds;
}

namespace CurrentMetrics
{
    extern const Metric BlobKillerThreads;
    extern const Metric BlobKillerThreadsActive;
    extern const Metric BlobKillerThreadsScheduled;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int INVALID_CONFIG_PARAMETER;
}

struct BlobKillerRemovalResult
{
    StoredObjects removed;
    bool slow_down = false;
};

struct BlobKillerEffectiveParams
{
    int64_t metadata_request_batch = 0;
    int64_t blobs_in_task = 0;
    int64_t threads_count = 0;
};

class BlobKillerBackoff
{
public:
    BlobKillerEffectiveParams getRoundEffectiveParams(
        int64_t dead_queue_estimate,
        BlobKillerEffectiveParams min,
        BlobKillerEffectiveParams base,
        BlobKillerEffectiveParams max);

    void finishRound(bool slow_down);

private:
    enum class Mode
    {
        FullSpeed,
        SlowedDown,
        Recovering,
    };

    Mode mode = Mode::FullSpeed;
    BlobKillerEffectiveParams last;
};

namespace
{

constexpr int64_t DEFAULT_RESCHEDULE_INTERVAL_SEC = 1;
constexpr int64_t DEFAULT_METADATA_REQUEST_SIZE = 1600;
constexpr int64_t DEFAULT_MAX_METADATA_REQUEST_SIZE = 64000;
constexpr int64_t DEFAULT_THREADS_COUNT = 16;
constexpr int64_t DEFAULT_MAX_THREADS_COUNT = 64;
constexpr int64_t DEFAULT_BLOBS_IN_TASK = 100;
constexpr int64_t DEFAULT_MAX_BLOBS_IN_TASK = 1000;
constexpr int64_t BLOBS_IN_TASK_HARDWARE_LIMIT = 1000; /// S3 API prevents deletion if the value exceeds this limit
constexpr int64_t DEFAULT_MIN_BLOBS_IN_TASK = 100;

BlobKillerEffectiveParams calculateBlobKillerEffectiveParams(int64_t dead_queue_estimate, BlobKillerEffectiveParams base, BlobKillerEffectiveParams max)
{
    if (dead_queue_estimate <= base.metadata_request_batch || base.metadata_request_batch == max.metadata_request_batch)
        return base;

    const int64_t batch = std::clamp(dead_queue_estimate, base.metadata_request_batch, max.metadata_request_batch);
    const double scale = static_cast<double>(batch - base.metadata_request_batch) / static_cast<double>(max.metadata_request_batch - base.metadata_request_batch);

    const int64_t threads = std::clamp(static_cast<int64_t>(std::ceil(static_cast<double>(base.threads_count) + scale * static_cast<double>(max.threads_count - base.threads_count))), base.threads_count, max.threads_count);
    const int64_t blobs = std::clamp((batch + threads - 1) / threads, base.blobs_in_task, max.blobs_in_task);

    return {batch, blobs, threads};
}

/// One cleanup round takes blobs at two granularities: whole batches and single blobs.
struct RemovalWork
{
    IMetadataStorage::BlobsToRemove blobs;
    IMetadataStorage::BatchesToRemove batches;
};

RemovalWork findBlobsToRemove(
    size_t request_batch,
    const ClusterConfigurationPtr & cluster,
    const MetadataStoragePtr & metadata_storage,
    const LoggerPtr & log) noexcept
{
    try
    {
        RemovalWork work;
        work.batches = metadata_storage->getBatchesToRemove(cluster, request_batch);
        size_t batched_blobs = 0;
        for (const auto & batch : work.batches)
            batched_blobs += batch.blobs.size();
        /// A zero request means no limit, see `BlobKillerThread::shutdown`.
        if (request_batch == 0)
            work.blobs = metadata_storage->getBlobsToRemove(cluster, 0);
        else if (batched_blobs < request_batch)
            work.blobs = metadata_storage->getBlobsToRemove(cluster, request_batch - batched_blobs);
        ProfileEvents::increment(ProfileEvents::BlobKillerThreadLockedBlobs, work.blobs.size() + batched_blobs);
        ProfileEvents::increment(ProfileEvents::BlobKillerThreadLockedSingleBlobs, work.blobs.size());
        ProfileEvents::increment(ProfileEvents::BlobKillerThreadLockedBatchedBlobs, batched_blobs);
        return work;
    }
    catch (...)
    {
        tryLogCurrentException(log);
        ProfileEvents::increment(ProfileEvents::BlobKillerThreadLockBlobsErrors);
        return {};
    }
}

std::vector<std::pair<Location, StoredObjects>> sliceIntoRemoveTasks(
    const IMetadataStorage::BlobsToRemove & blobs_to_remove,
    size_t blobs_in_task) noexcept
{
    std::vector<std::pair<Location, StoredObjects>> tasks;

    std::unordered_map<Location, StoredObjects> incomplete_tasks;
    for (const auto & [blob, locations_cleanup_list] : blobs_to_remove)
    {
        for (const auto & location : locations_cleanup_list)
        {
            auto & incomplete_task_blobs = incomplete_tasks[location];
            incomplete_task_blobs.push_back(blob);

            if (incomplete_task_blobs.size() >= blobs_in_task)
                tasks.emplace_back(location, std::exchange(incomplete_task_blobs, {}));
        }
    }

    for (auto & [location, blobs] : incomplete_tasks)
        if (!blobs.empty())
            tasks.emplace_back(location, std::move(blobs));

    return tasks;
}

BlobKillerRemovalResult removeBlobsBatch(
    const Location & location,
    const StoredObjects & remove_batch,
    const ObjectStorageRouterPtr & object_storages,
    const LoggerPtr & log) noexcept
{
    BlobKillerRemovalResult result;
    try
    {
        LOG_TRACE(log, "Removing {} blobs from '{}' location", remove_batch.size(), location);

        S3NoSlowDownRetryScope no_slow_down_retry_scope;
        object_storages->takePointingTo(location)->removeObjectsIfExist(remove_batch, &result.removed);
    }
#if USE_AWS_S3
    catch (const S3Exception & e)
    {
        tryLogCurrentException(log);
        ProfileEvents::increment(ProfileEvents::BlobKillerThreadRemoveBlobsErrors);
        result.slow_down = isSlowDownError(e.getS3ErrorCode());
        if (result.slow_down)
            ProfileEvents::increment(ProfileEvents::BlobKillerThreadSlowDownTasks);
    }
#endif
    catch (...)
    {
        tryLogCurrentException(log);
        ProfileEvents::increment(ProfileEvents::BlobKillerThreadRemoveBlobsErrors);
    }

    ProfileEvents::increment(ProfileEvents::BlobKillerThreadRemovedBlobs, result.removed.size());
    return result;
}

std::vector<std::shared_ptr<ThreadPoolCallbackRunnerLocal<BlobKillerRemovalResult>::Task>> scheduleRemovalTasks(
    ThreadPoolCallbackRunnerLocal<BlobKillerRemovalResult> & remove_tasks_runner,
    const std::vector<std::pair<Location, StoredObjects>> & batches_to_remove,
    const ObjectStorageRouterPtr & object_storages,
    const LoggerPtr & log) noexcept
{
    std::vector<std::shared_ptr<ThreadPoolCallbackRunnerLocal<BlobKillerRemovalResult>::Task>> running_removals;

    try
    {
        running_removals.reserve(batches_to_remove.size());
        for (const auto & [location, remove_batch] : batches_to_remove)
            running_removals.push_back(remove_tasks_runner.enqueueAndGiveOwnership([&location, &remove_batch, &object_storages, &log]()
            {
                return removeBlobsBatch(location, remove_batch, object_storages, log);
            }));
    }
    catch (...)
    {
        tryLogCurrentException(log);
    }

    return running_removals;
}

void recordRemoval(
    const StoredObjects & removed_blobs,
    const IMetadataStorage::BatchesToRemove & removed_batches,
    const MetadataStoragePtr & metadata_storage,
    const LoggerPtr & log) noexcept
{
    try
    {
        const int64_t recorded_single_blobs = metadata_storage->recordAsRemoved(removed_blobs);
        const int64_t recorded_batched_blobs = metadata_storage->recordBatchesAsRemoved(removed_batches);
        ProfileEvents::increment(ProfileEvents::BlobKillerThreadRecordedBlobs, recorded_single_blobs + recorded_batched_blobs);
        ProfileEvents::increment(ProfileEvents::BlobKillerThreadRecordedSingleBlobs, recorded_single_blobs);
        ProfileEvents::increment(ProfileEvents::BlobKillerThreadRecordedBatchedBlobs, recorded_batched_blobs);
    }
    catch (...)
    {
        tryLogCurrentException(log);
        ProfileEvents::increment(ProfileEvents::BlobKillerThreadRecordBlobsErrors);
    }
}

/// Returns the locations that still hold each blob after the removal attempt.
IMetadataStorage::BlobsToRemove removeFromObjectStorages(
    IMetadataStorage::BlobsToRemove blobs_to_remove,
    size_t blobs_in_task,
    ThreadPoolCallbackRunnerLocal<BlobKillerRemovalResult> & remove_tasks_runner,
    const ObjectStorageRouterPtr & object_storages,
    const LoggerPtr & log,
    bool & slow_down) noexcept
{
    auto tasks = sliceIntoRemoveTasks(blobs_to_remove, blobs_in_task);
    ProfileEvents::increment(ProfileEvents::BlobKillerThreadRemoveTasks, tasks.size());
    LOG_TRACE(log, "Distributed removal of {} blobs into {} tasks", blobs_to_remove.size(), tasks.size());

    auto removals = scheduleRemovalTasks(remove_tasks_runner, tasks, object_storages, log);
    ThreadPoolCallbackRunnerLocal<BlobKillerRemovalResult>::waitForAllToFinish(removals);

    for (auto [removal, task] : std::views::zip(removals, tasks))
    {
        const auto & location = task.first;
        const auto & removal_result = removal->future.get();
        for (const auto & removed_blob : removal_result.removed)
            blobs_to_remove[removed_blob].erase(location);
        slow_down |= removal_result.slow_down;
    }

    return blobs_to_remove;
}

int64_t removeBlobs(
    RemovalWork work,
    size_t blobs_in_task,
    ThreadPoolCallbackRunnerLocal<BlobKillerRemovalResult> & remove_tasks_runner,
    const MetadataStoragePtr & metadata_storage,
    const ObjectStorageRouterPtr & object_storages,
    const LoggerPtr & log,
    bool & slow_down) noexcept
{
    /// Tasks are sliced per location over all blobs, so batched blobs and single blobs are removed together.
    IMetadataStorage::BlobsToRemove all_blobs = work.blobs;
    for (const auto & batch : work.batches)
        all_blobs.insert_range(batch.blobs);

    if (all_blobs.empty())
        return 0;

    const auto remaining_locations = removeFromObjectStorages(std::move(all_blobs), blobs_in_task, remove_tasks_runner, object_storages, log, slow_down);
    auto is_removed = [&](const StoredObject & blob) { return remaining_locations.at(blob).empty(); };

    /// Only blobs removed from all locations are recorded. A partially removed batch keeps its lease and is retried whole.
    StoredObjects removed_blobs;
    for (const auto & blob : work.blobs | std::views::keys)
        if (is_removed(blob))
            removed_blobs.push_back(blob);

    IMetadataStorage::BatchesToRemove removed_batches;
    for (auto & batch : work.batches)
        if (std::ranges::all_of(batch.blobs | std::views::keys, is_removed))
            removed_batches.push_back(std::move(batch));

    recordRemoval(removed_blobs, removed_batches, metadata_storage, log);

    int64_t removed_count = std::ssize(removed_blobs);
    for (const auto & batch : removed_batches)
        removed_count += std::ssize(batch.blobs);
    return removed_count;
}

int64_t executeBlobsCleanup(
    size_t max_to_remove,
    size_t blobs_in_task,
    ThreadPoolCallbackRunnerLocal<BlobKillerRemovalResult> & remove_tasks_runner,
    const ClusterConfigurationPtr & cluster,
    const MetadataStoragePtr & metadata,
    const ObjectStorageRouterPtr & object_storages,
    const LoggerPtr & log,
    bool & slow_down) noexcept
{
    ProfileEvents::increment(ProfileEvents::BlobKillerThreadRuns);
    auto work = findBlobsToRemove(max_to_remove, cluster, metadata, log);
    return removeBlobs(std::move(work), blobs_in_task, remove_tasks_runner, metadata, object_storages, log, slow_down);
}

}

BlobKillerThread::BlobKillerThread(
    std::string disk_name_,
    ContextPtr context,
    ClusterConfigurationPtr cluster_,
    MetadataStoragePtr metadata_storage_,
    ObjectStorageRouterPtr object_storages_,
    std::shared_ptr<BlobKillerThread> wrapped_blob_killer_)
    : disk_name(std::move(disk_name_))
    , cluster(std::move(cluster_))
    , metadata_storage(std::move(metadata_storage_))
    , object_storages(std::move(object_storages_))
    , wrapped_blob_killer(std::move(wrapped_blob_killer_))
    , log(getLogger(fmt::format("{}::BlobKillerThread", disk_name)))
    , backoff(std::make_unique<BlobKillerBackoff>())
    , remove_tasks_pool(CurrentMetrics::BlobKillerThreads, CurrentMetrics::BlobKillerThreadsActive, CurrentMetrics::BlobKillerThreadsScheduled, 0, 0, 0)
    , remove_tasks_runner(remove_tasks_pool, ThreadName::BLOB_KILLER_TASK)
{
    task = context->getSchedulePool()->createTask(StorageID::createEmpty(), log->name(), [this]() { run(); });
    task->deactivate();

    /// Scheduling does nothing while the task is deactivated, so the callback is harmless before `startup`
    /// and after `shutdown`. It only wakes up a task that stopped polling: while the task is polling, a round
    /// is either running or pending (delayed by `reschedule_interval_sec`), and that round will see the queued
    /// blobs, so ordinary asynchronous removals are still batched.
    metadata_storage->setDeadBlobsQueuedCallback([this]() { wakeUpIfPollingStopped(); });
}

BlobKillerThread::~BlobKillerThread()
{
    metadata_storage->setDeadBlobsQueuedCallback({});
    task->deactivate();
}

void BlobKillerThread::wakeUpIfPollingStopped()
{
    std::lock_guard guard(polling_mutex);
    if (!polling_stopped)
        return;

    polling_stopped = false;
    task->schedule();
}

BlobKillerEffectiveParams BlobKillerBackoff::getRoundEffectiveParams(
    int64_t dead_queue_estimate,
    BlobKillerEffectiveParams min,
    BlobKillerEffectiveParams base,
    BlobKillerEffectiveParams max)
{
    auto params = calculateBlobKillerEffectiveParams(dead_queue_estimate, base, max);
    auto limit = last;
    switch (mode)
    {
        case Mode::SlowedDown:
            if (limit.threads_count > 1)
                limit.threads_count /= 2;
            else
                limit.blobs_in_task = std::max(limit.blobs_in_task / 2, min.blobs_in_task);
            mode = Mode::Recovering;
            break;
        case Mode::Recovering:
            if (last.blobs_in_task < params.blobs_in_task)
                limit.blobs_in_task *= 2;
            else if (last.threads_count < params.threads_count)
                limit.threads_count *= 2;
            else
                mode = Mode::FullSpeed;
            break;
        case Mode::FullSpeed:
            break;
    }

    if (mode != Mode::FullSpeed)
    {
        params.threads_count = std::min(params.threads_count, limit.threads_count);
        params.blobs_in_task = std::min(params.blobs_in_task, limit.blobs_in_task);
        params.metadata_request_batch = std::min(params.metadata_request_batch, params.threads_count * params.blobs_in_task);

        ProfileEvents::increment(ProfileEvents::BlobKillerThreadReducedLoadRounds);
    }

    last = params;
    return params;
}

void BlobKillerBackoff::finishRound(bool slow_down)
{
    if (!slow_down)
        return;

    ProfileEvents::increment(ProfileEvents::BlobKillerThreadSlowDownRounds);
    mode = Mode::SlowedDown;
}

void BlobKillerThread::run()
{
    auto component_guard = Coordination::setCurrentComponent("BlobKillerThread::run");
    LOG_TEST(log, "Starting cleanup");

    {
        /// The round is running, so the blobs queued from now on are seen either by it or by the next round,
        /// which is scheduled at its end.
        std::lock_guard guard(polling_mutex);
        polling_stopped = false;
    }

    const int64_t dead_queue_estimate = metadata_storage->getDeadBlobsQueueEstimate();
    const auto params = backoff->getRoundEffectiveParams(
        dead_queue_estimate,
        /*min=*/{
            .blobs_in_task = min_blobs_in_task
        },
        /*base=*/{
            .metadata_request_batch = metadata_request_batch,
            .blobs_in_task = blobs_in_task,
            .threads_count = threads_count
        },
        /*max=*/{
            .metadata_request_batch = max_metadata_request_batch,
            .blobs_in_task = max_blobs_in_task,
            .threads_count = max_threads_count
        });

    LOG_TEST(log, "Dead blobs queue estimate: {}, cleanup round parameters: batch {}, blobs in task {}, threads {}",
        dead_queue_estimate, params.metadata_request_batch, params.blobs_in_task, params.threads_count);

    remove_tasks_pool.setMaxThreads(params.threads_count);
    bool slow_down = false;
    const int64_t removed_blobs = executeBlobsCleanup(params.metadata_request_batch, params.blobs_in_task, remove_tasks_runner, cluster, metadata_storage, object_storages, log, slow_down);
    finished_rounds.fetch_add(1);
    finished_rounds.notify_all();

    backoff->finishRound(slow_down && adaptive_slowdown);

    {
        /// The queue is drained and nothing new can be queued, e.g. a cache layer over a `plain` disk that was
        /// reloaded as read-only. The task stays active: the metadata storage wakes it up when it queues blobs.
        /// The check is done under the mutex: the metadata storage queues blobs before it calls the callback,
        /// so a commit either makes the check answer `true` or wakes up the task after it stopped polling.
        std::lock_guard guard(polling_mutex);
        if (!metadata_storage->hasDeadBlobsQueue())
        {
            polling_stopped = true;
            LOG_TEST(log, "Nothing more to clean up, not rescheduling");
            return;
        }
    }

    if (slow_down || removed_blobs == 0 || removed_blobs < static_cast<int64_t>(0.9 * static_cast<double>(params.metadata_request_batch)))
    {
        const int64_t interval = reschedule_interval_sec.load();
        const int64_t schedule_after_ms = DelayWithJitter(interval * 1000).getDelayWithJitter(-500, 500);
        task->scheduleAfter(schedule_after_ms);
        LOG_TEST(log, "Scheduled after: {} ms", schedule_after_ms);
    }
    else
    {
        task->schedule();
        LOG_TRACE(log, "Removed {} blobs it is more than 90% of requested size - rescheduling imediately", removed_blobs);
    }
}

void BlobKillerThread::startup()
{
    started = true;

    if (enabled)
        activateTask();
}

void BlobKillerThread::activateTask()
{
    /// The task is activated even when there is nothing to do, so that `trigger` and the metadata storage
    /// can schedule it later. It is only scheduled when the metadata storage may have dead blobs.
    task->activate();

    std::lock_guard guard(polling_mutex);
    if (metadata_storage->hasDeadBlobsQueue())
    {
        LOG_INFO(log, "Execution started");
        polling_stopped = false;
        task->schedule();
    }
    else
    {
        LOG_INFO(log, "Execution is not needed: the metadata storage does not defer blob removal");
        polling_stopped = true;
    }
}

void BlobKillerThread::shutdown()
{
    auto component_guard = Coordination::setCurrentComponent("BlobKillerThread::shutdown");
    LOG_INFO(log, "Shutting down Blob Killer thread");

    task->deactivate();

    if (!metadata_storage->hasDeadBlobsQueue())
        return;

    /// We need to execute it here explicitly because some blobs may be in the metadata storage queue.
    bool slow_down = false;
    executeBlobsCleanup(/*max_to_remove=*/0, blobs_in_task, remove_tasks_runner, cluster, metadata_storage, object_storages, log, slow_down);
}

int64_t BlobKillerThread::trigger()
{
    if (!started || !enabled)
        throw Exception(ErrorCodes::INVALID_CONFIG_PARAMETER, "Blobs cleanup was not enabled for disk {}", disk_name);

    int64_t current_round = finished_rounds.load();
    int64_t expected_round = current_round + 1;

    task->schedule();

    return expected_round;
}

void BlobKillerThread::waitRound(int64_t expected_round)
{
    int64_t current_round = finished_rounds.load();
    while (current_round < expected_round)
    {
        finished_rounds.wait(current_round);
        current_round = finished_rounds.load();
    }
}

void BlobKillerThread::triggerAndWait()
{
    /// There is nothing to wait for in such a storage.
    /// The wrapped storage of a cache layer may still have dead blobs of its own, so wait for it anyway.
    if (!metadata_storage->hasDeadBlobsQueue())
    {
        if (wrapped_blob_killer)
            wrapped_blob_killer->triggerAndWait();
        return;
    }

    int64_t expected_round = trigger();

    if (wrapped_blob_killer)
        wrapped_blob_killer->triggerAndWait();

    waitRound(expected_round);
}

void BlobKillerThread::applyNewSettings(const Poco::Util::AbstractConfiguration & config, const std::string & config_prefix)
{
    enabled = config.getBool(config_prefix + ".enabled", true);
    reschedule_interval_sec = std::max<int64_t>(config.getUInt64(config_prefix + ".interval_sec", DEFAULT_RESCHEDULE_INTERVAL_SEC), 1);
    metadata_request_batch = std::max<int64_t>(config.getUInt64(config_prefix + ".metadata_request_size", DEFAULT_METADATA_REQUEST_SIZE), 1);
    max_metadata_request_batch = std::max<int64_t>(config.getUInt64(config_prefix + ".max_metadata_request_size", DEFAULT_MAX_METADATA_REQUEST_SIZE), metadata_request_batch);
    blobs_in_task = std::clamp<int64_t>(config.getUInt64(config_prefix + ".blobs_in_task", DEFAULT_BLOBS_IN_TASK), 1, BLOBS_IN_TASK_HARDWARE_LIMIT);
    max_blobs_in_task = std::clamp<int64_t>(config.getUInt64(config_prefix + ".max_blobs_in_task", DEFAULT_MAX_BLOBS_IN_TASK), blobs_in_task, BLOBS_IN_TASK_HARDWARE_LIMIT);
    threads_count = std::max<int64_t>(config.getUInt64(config_prefix + ".threads_count", DEFAULT_THREADS_COUNT), 1);
    max_threads_count = std::max<int64_t>(config.getUInt64(config_prefix + ".max_threads_count", DEFAULT_MAX_THREADS_COUNT), threads_count);
    min_blobs_in_task = std::clamp<int64_t>(config.getUInt64(config_prefix + ".min_blobs_in_task", DEFAULT_MIN_BLOBS_IN_TASK), 1, blobs_in_task);
    adaptive_slowdown = config.getBool(config_prefix + ".adaptive_slowdown", true);
    remove_tasks_pool.setMaxThreads(threads_count);

    LOG_INFO(log, "Applying new settings: Enabled: {}, Started: {}", enabled.load(), started.load());

    if (enabled && started)
        activateTask();
    else
        task->deactivate();
}

}
