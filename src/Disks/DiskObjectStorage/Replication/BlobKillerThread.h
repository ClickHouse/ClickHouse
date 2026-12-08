#pragma once

#include <Disks/DiskObjectStorage/MetadataStorages/IMetadataStorage.h>
#include <Disks/DiskObjectStorage/Replication/ClusterConfiguration.h>
#include <Disks/DiskObjectStorage/Replication/ObjectStorageRouter.h>

#include <Core/BackgroundSchedulePoolTaskHolder.h>

#include <Common/threadPoolCallbackRunner.h>

#include <base/defines.h>

#include <mutex>

namespace DB
{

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

class BlobKillerParamsController
{
public:
    /// `params` is what the queue size allows for the round, see `calculateBlobKillerEffectiveParams`.
    BlobKillerEffectiveParams getRoundEffectiveParams(BlobKillerEffectiveParams params, int64_t min_blobs_in_task);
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

class BlobKillerThread
{
    void run();

    int64_t trigger();
    void waitRound(int64_t expected_round);
    void activateTask();
    void wakeUpIfPollingStopped();

public:
    BlobKillerThread(
        std::string disk_name,
        ContextPtr context,
        ClusterConfigurationPtr cluster_,
        MetadataStoragePtr metadata_storage_,
        ObjectStorageRouterPtr object_storages_,
        std::shared_ptr<BlobKillerThread> wrapped_blob_killer_);

    ~BlobKillerThread();

    void startup();
    void shutdown();
    void triggerAndWait();
    void applyNewSettings(const Poco::Util::AbstractConfiguration & config, const std::string & config_prefix);

private:
    const std::string disk_name;
    const ClusterConfigurationPtr cluster;
    const MetadataStoragePtr metadata_storage;
    const ObjectStorageRouterPtr object_storages;
    const std::shared_ptr<BlobKillerThread> wrapped_blob_killer;
    const LoggerPtr log;

    BackgroundSchedulePoolTaskHolder task;

    /// Whether the task stopped rescheduling itself because the metadata storage could not queue dead blobs.
    /// Only then the metadata storage wakes it up when it queues blobs, see `wakeUpIfPollingStopped`.
    std::mutex polling_mutex;
    bool polling_stopped TSA_GUARDED_BY(polling_mutex) = false;

    /// Runtime statistics
    std::atomic<bool> started{false};
    std::atomic<bool> enabled{true};
    std::atomic<int64_t> finished_rounds{0};

    /// Runtime parameters
    std::atomic<int64_t> reschedule_interval_sec{0};
    std::atomic<int64_t> metadata_request_batch{0};
    std::atomic<int64_t> max_metadata_request_batch{0};
    std::atomic<int64_t> blobs_in_task{0};
    std::atomic<int64_t> max_blobs_in_task{0};
    std::atomic<int64_t> threads_count{0};
    std::atomic<int64_t> max_threads_count{0};
    std::atomic<int64_t> min_blobs_in_task{0};
    std::atomic<bool> adaptive_slowdown{true};
    /// Used by `run` only.
    BlobKillerParamsController params_controller;

    /// Workers pool
    ThreadPool remove_tasks_pool;
    ThreadPoolCallbackRunnerLocal<BlobKillerRemovalResult> remove_tasks_runner;
};

using BlobKillerThreadPtr = std::shared_ptr<BlobKillerThread>;

}
