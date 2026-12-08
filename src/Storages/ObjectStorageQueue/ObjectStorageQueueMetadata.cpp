#include <base/pathToString.h>
#include <IO/Operators.h>
#include <IO/ReadBufferFromString.h>
#include <Common/SipHash.h>
#include <Common/Stopwatch.h>
#include <Core/BackgroundSchedulePool.h>
#include <Core/Settings.h>
#include <IO/ReadHelpers.h>
#include <Interpreters/Context.h>
#include <Storages/ObjectStorageQueue/ObjectStorageQueueMetadata.h>
#include <Storages/ObjectStorageQueue/ObjectStorageQueueSettings.h>
#include <Storages/ObjectStorageQueue/ObjectStorageQueueIFileMetadata.h>
#include <Storages/ObjectStorageQueue/ObjectStorageQueueOrderedFileMetadata.h>
#include <Storages/ObjectStorageQueue/ObjectStorageQueueUnorderedFileMetadata.h>
#include <Storages/ObjectStorageQueue/ObjectStorageQueueExclusiveFileMetadata.h>
#include <Storages/ObjectStorageQueue/ObjectStorageQueueTableMetadata.h>
#include <Storages/ObjectStorageQueue/ObjectStorageQueueFilenameParser.h>
#include <Storages/StorageSnapshot.h>
#include <base/sleep.h>
#include <Common/CurrentThread.h>
#include <Common/DimensionalMetrics.h>
#include <Common/ThreadPool.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/ZooKeeper/ZooKeeperWithFaultInjection.h>
#include <Common/ZooKeeper/ZooKeeperRetries.h>
#include <Common/randomSeed.h>
#include <Common/DNSResolver.h>
#include <Interpreters/DDLTask.h>
#include <shared_mutex>
#include <Core/ServerUUID.h>
#include <Core/UUID.h>
#include <Poco/JSON/Object.h>
#include <Poco/JSON/Parser.h>
#include <Poco/JSON/Stringifier.h>


namespace ProfileEvents
{
    extern const Event ObjectStorageQueueCleanupMaxSetSizeOrTTLMicroseconds;
};

namespace CurrentMetrics
{
    extern const Metric ObjectStorageQueueRegisteredServers;
    extern const Metric ObjectStorageQueueMetadataCacheSizeBytes;
    extern const Metric ObjectStorageQueueMetadataCacheSizeElements;
};

namespace DimensionalMetrics
{
    extern MetricFamily & ObjectStorageQueueNewestSeenTimestamp;
    extern MetricFamily & ObjectStorageQueueNewestCommittedTimestamp;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int ABORTED;
    extern const int LOGICAL_ERROR;
    extern const int BAD_ARGUMENTS;
    extern const int METADATA_MISMATCH;
    extern const int REPLICA_ALREADY_EXISTS;
    extern const int SUPPORT_IS_DISABLED;
    extern const int TIMEOUT_EXCEEDED;
}

namespace Setting
{
    extern const SettingsBool cloud_mode;
    extern const SettingsBool s3queue_migrate_old_metadata_to_buckets;
    extern const SettingsFloat s3queue_keeper_fault_injection_probability;
    extern const SettingsUInt64 keeper_max_retries;
    extern const SettingsUInt64 keeper_retry_initial_backoff_ms;
    extern const SettingsUInt64 keeper_retry_max_backoff_ms;
}

namespace ObjectStorageQueueSetting
{
    extern const ObjectStorageQueueSettingsObjectStorageQueueMode mode;
}

namespace
{
    UInt64 getCurrentTime()
    {
        return std::chrono::duration_cast<std::chrono::seconds>(std::chrono::system_clock::now().time_since_epoch()).count();
    }

    size_t generateRescheduleInterval(size_t min, size_t max)
    {
        /// Use more or less random interval for unordered mode cleanup task.
        /// So that distributed processing cleanup tasks would not schedule cleanup at the same time.
        pcg64 rng(randomSeed());
        size_t interval = min + rng() % (max - min + 1);
        LOG_TEST(getLogger("ObjectStorageQueueMetadata"), "Reschedule interval: {}", interval);
        return interval;
    }

    bool isUnordered(ObjectStorageQueueMode mode)
    {
        return mode == ObjectStorageQueueMode::UNORDERED;
    }

    bool isExclusive(ObjectStorageQueueMode mode)
    {
        return mode == ObjectStorageQueueMode::EXCLUSIVE;
    }

    UInt128 getMetadataCacheKey(const std::string & path)
    {
        SipHash hash;
        hash.update(path);
        return hash.get128();
    }

    /// Data of a lock or of a lock owner in keeper is a JSON object. Locks written by
    /// old versions have fewer fields, and a node can also hold something unexpected.
    Poco::JSON::Object::Ptr tryParseNodeData(const std::string & data)
    {
        if (data.empty() || data.front() != '{')
            return nullptr;
        try
        {
            Poco::JSON::Parser parser;
            return parser.parse(data).extract<Poco::JSON::Object::Ptr>();
        }
        catch (const Poco::Exception &)
        {
            return nullptr;
        }
    }

    /// Empty for a lock without an owner.
    std::string getLockOwnerIDFromLock(const std::string & lock_data)
    {
        auto json = tryParseNodeData(lock_data);
        return json ? json->optValue<std::string>("owner_id", "") : "";
    }

    /// Zero if the owner did not declare a timeout.
    UInt64 getTimeoutSecondsFromLockOwner(const std::string & owner_data)
    {
        auto json = tryParseNodeData(owner_data);
        return json ? json->optValue<UInt64>("timeout_seconds", 0) : 0;
    }
}

ObjectStorageQueueMetadata::ObjectStorageQueueMetadata(
    ObjectStorageType storage_type_,
    const std::string & zookeeper_name_,
    const std::string & zookeeper_path_,
    const ObjectStorageQueueTableMetadata & table_metadata_,
    size_t cleanup_interval_min_ms_,
    size_t cleanup_interval_max_ms_,
    bool use_persistent_processing_nodes_,
    size_t persistent_processing_nodes_ttl_seconds_,
    size_t lock_owner_timeout_seconds_,
    size_t processing_state_cache_ttl_seconds_,
    size_t keeper_multiread_batch_size_,
    size_t metadata_cache_size_bytes_,
    size_t metadata_cache_size_elements_)
    : table_metadata(table_metadata_)
    , storage_type(storage_type_)
    , mode(table_metadata.getMode())
    , bucketing_mode(table_metadata.getBucketingMode())
    , partitioning_mode(table_metadata.getPartitioningMode())
    , zookeeper_name(zookeeper_name_)
    , zookeeper_path(zookeeper_path_)
    , keeper_multiread_batch_size(keeper_multiread_batch_size_)
    /// Exclusive mode does not store locks in keeper.
    , lock_owner_timeout_seconds(isExclusive(mode) || !use_persistent_processing_nodes_ ? 0 : lock_owner_timeout_seconds_)
    , cleanup_processed_files(isUnordered(mode) && table_metadata.hasTrackedFilesLimit())
    , cleanup_failed_files(!isExclusive(mode) && table_metadata.hasTrackedFilesLimit())
    , cleanup_processing_files(
        !isExclusive(mode)
        && use_persistent_processing_nodes_
        && (persistent_processing_nodes_ttl_seconds_ || lock_owner_timeout_seconds_))
    , cleanup_interval_min_ms(cleanup_interval_min_ms_)
    , cleanup_interval_max_ms(cleanup_interval_max_ms_)
    , use_persistent_processing_nodes(use_persistent_processing_nodes_)
    , persistent_processing_node_ttl_seconds(persistent_processing_nodes_ttl_seconds_)
    , processing_state_cache_ttl_seconds(processing_state_cache_ttl_seconds_)
    , buckets_num(table_metadata_.getBucketsNum())
    , log(getLogger(fmt::format(
        "StorageObjectStorageQueue({}{})",
        zookeeper_name_ == zkutil::DEFAULT_ZOOKEEPER_NAME ? "" : zookeeper_name_ + ":",
        zookeeper_path_)))
    , local_file_statuses(
        CurrentMetrics::ObjectStorageQueueMetadataCacheSizeBytes,
        CurrentMetrics::ObjectStorageQueueMetadataCacheSizeElements,
        metadata_cache_size_bytes_,
        metadata_cache_size_elements_)
{
    // Initialize regex-based parser if configured
    if (partitioning_mode == ObjectStorageQueuePartitioningMode::REGEX)
    {
        LOG_DEBUG(log, "Initializing regex-based filename parser - partition_regex: '{}', partition_component: '{}'",
                 table_metadata.partition_regex, table_metadata.partition_component);

        filename_parser = std::make_unique<ObjectStorageQueueFilenameParser>(
            table_metadata.partition_regex,
            table_metadata.partition_component);

        if (!filename_parser->isValid())
        {
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Failed to initialize filename parser: {}",
                filename_parser->getError());
        }

        LOG_DEBUG(log, "Successfully initialized regex-based filename parser for partitioning");
    }

    LOG_TRACE(
        log, "Mode: {}, buckets: {}, processing threads: {}, metadata_cache_size_bytes: {},"
        "metadata_cache_size_elements: {}, result buckets num: {}, use persistent processing nodes: {}, "
        "cleanup processing files: {}, cleanup processed files: {}, cleanup failed files: {}",
        table_metadata.mode, table_metadata.buckets.load(),
        table_metadata.processing_threads_num.load(), metadata_cache_size_bytes_,
        metadata_cache_size_elements_, buckets_num,
        use_persistent_processing_nodes.load(), cleanup_processing_files, cleanup_processed_files, cleanup_failed_files);
}

ObjectStorageQueueMetadata::~ObjectStorageQueueMetadata()
{
    shutdown();
}

ZooKeeperWithFaultInjection::Ptr ObjectStorageQueueMetadata::getZooKeeper(LoggerPtr log, const String & zookeeper_name)
{
    return addFaultInjection(Context::getGlobalContextInstance()->getDefaultOrAuxiliaryZooKeeper(zookeeper_name), log);
}

ZooKeeperWithFaultInjection::Ptr ObjectStorageQueueMetadata::addFaultInjection(const zkutil::ZooKeeper::Ptr & session, LoggerPtr log)
{
    auto context = Context::getGlobalContextInstance();
    if (context->getSettingsRef()[Setting::s3queue_keeper_fault_injection_probability] != 0.0f)
    {
        return ZooKeeperWithFaultInjection::createInstance(
            static_cast<double>(context->getSettingsRef()[Setting::s3queue_keeper_fault_injection_probability]),
            /* seed */0,
            session,
            "S3Queue",
            log);
    }
    return std::make_shared<ZooKeeperWithFaultInjection>(session);
}

ZooKeeperWithFaultInjection::Ptr ObjectStorageQueueMetadata::getCleanupZooKeeper(const zkutil::ZooKeeper::Ptr & cleanup_session) const
{
    /// Not a keeper error, so that it is not retried: a new session does not hold the cleanup lock.
    if (cleanup_session->expired())
        throw Exception(ErrorCodes::ABORTED, "Keeper session which holds the cleanup lock expired, cleanup is stopped");
    return addFaultInjection(cleanup_session, log);
}

ZooKeeperRetriesControl ObjectStorageQueueMetadata::getKeeperRetriesControl(LoggerPtr log)
{
    auto context = Context::getGlobalContextInstance();
    const auto & settings = context->getSettingsRef();
    return ZooKeeperRetriesControl{
        "S3Queue",
        log,
        ZooKeeperRetriesInfo{
            settings[Setting::keeper_max_retries],
            settings[Setting::keeper_retry_initial_backoff_ms],
            settings[Setting::keeper_retry_max_backoff_ms],
            context->getProcessListElement()}};
}

void ObjectStorageQueueMetadata::startup()
{
    if (startup_called.exchange(true))
         return;

    if (!cleanup_task
        && (cleanup_processed_files || cleanup_failed_files || cleanup_processing_files))
    {
        cleanup_task = Context::getGlobalContextInstance()->getSchedulePool()->createTask(
            StorageID::createEmpty(), "ObjectStorageQueueCleanupFunc",
            [this] { cleanupThreadFunc(); });

        cleanup_task->activate();
        cleanup_task->scheduleAfter(
            generateRescheduleInterval(
                cleanup_interval_min_ms, cleanup_interval_max_ms));
    }
    if (!lock_owner_heartbeat_task && lock_owner_timeout_seconds)
    {
        lock_owner_heartbeat_task = Context::getGlobalContextInstance()->getSchedulePool()->createTask(
            StorageID::createEmpty(), "ObjectStorageQueueLockOwnerHeartbeat",
            [this] { lockOwnerHeartbeatFunc(); });

        lock_owner_heartbeat_task->activate();
        lock_owner_heartbeat_task->scheduleAfter(getLockOwnerHeartbeatIntervalMS());
    }
    /// Only `unordered` mode uses the active-server hash ring.
    if (mode == ObjectStorageQueueMode::UNORDERED && !update_registry_thread)
        update_registry_thread = std::make_unique<ThreadFromGlobalPool>([this](){ updateRegistryFunc(); });
}

void ObjectStorageQueueMetadata::shutdown()
{
    shutdown_called = true;
    if (cleanup_task)
        cleanup_task->deactivate();
    if (lock_owner_heartbeat_task)
        lock_owner_heartbeat_task->deactivate();
    if (update_registry_thread && update_registry_thread->joinable())
        update_registry_thread->join();

    /// By this time the tables released the locks they held, so the owner is not needed.
    /// If the node stays because of an error, cleanup removes it after the timeout.
    std::string owner_id;
    {
        std::lock_guard lock(lock_owner_mutex);
        owner_id = std::exchange(lock_owner_id, {});
    }
    if (!owner_id.empty())
    {
        try
        {
            getZooKeeper()->tryRemove(getLockOwnerPath(owner_id));
        }
        catch (...)
        {
            tryLogCurrentException(log);
        }
    }
}

std::string ObjectStorageQueueMetadata::getLockOwnerPath(const std::string & lock_owner_id_) const
{
    if (lock_owner_id_.empty())
        return {};
    return zkutil::joinZooKeeperPath(zookeeper_path, "owners", lock_owner_id_);
}

size_t ObjectStorageQueueMetadata::getLockOwnerHeartbeatIntervalMS() const
{
    return std::max<size_t>(1, lock_owner_timeout_seconds / 4) * 1000;
}

size_t ObjectStorageQueueMetadata::getLockOwnerHeartbeatMaxGapMS() const
{
    /// Two intervals: leaves time for keeper retries and for a late start of the task.
    return 2 * getLockOwnerHeartbeatIntervalMS();
}

void ObjectStorageQueueMetadata::onLockOwnerHeartbeat(bool success)
{
    std::lock_guard lock(lock_owner_heartbeat_mutex);
    if (!success)
    {
        lock_owner_heartbeat_ok_since_ms = 0;
        return;
    }

    const UInt64 now_ms = clock_gettime_ns(CLOCK_MONOTONIC) / 1'000'000;
    /// A long gap could hide a keeper outage, so start to count again.
    if (!lock_owner_heartbeat_ok_since_ms || now_ms - lock_owner_heartbeat_ok_last_ms > getLockOwnerHeartbeatMaxGapMS())
        lock_owner_heartbeat_ok_since_ms = now_ms;
    lock_owner_heartbeat_ok_last_ms = now_ms;
}

bool ObjectStorageQueueMetadata::canRemoveSilentLockOwner(size_t owner_timeout_seconds) const
{
    /// The heartbeats of this server are too rare to judge an owner with a smaller timeout.
    if (!lock_owner_timeout_seconds || lock_owner_timeout_seconds > owner_timeout_seconds)
        return false;

    std::lock_guard lock(lock_owner_heartbeat_mutex);
    if (!lock_owner_heartbeat_ok_since_ms)
        return false;

    const UInt64 now_ms = clock_gettime_ns(CLOCK_MONOTONIC) / 1'000'000;
    return now_ms - lock_owner_heartbeat_ok_last_ms <= getLockOwnerHeartbeatMaxGapMS()
        && now_ms - lock_owner_heartbeat_ok_since_ms >= owner_timeout_seconds * 1000;
}

std::string ObjectStorageQueueMetadata::getLockOwnerData() const
{
    /// The timeout is stored in the node, so that cleanup on any server uses
    /// the timeout of the owner and not its own setting.
    Poco::JSON::Object json;
    json.set("hostname", DNSResolver::instance().getHostName());
    json.set("server_uuid", toString(ServerUUID::get()));
    json.set("timeout_seconds", static_cast<UInt64>(lock_owner_timeout_seconds));

    std::ostringstream oss; // STYLE_CHECK_ALLOW_STD_STRING_STREAM
    oss.exceptions(std::ios::failbit);
    Poco::JSON::Stringifier::stringify(json, oss);
    return oss.str();
}

ObjectStorageQueueLockOwner ObjectStorageQueueMetadata::getLockOwner()
{
    if (!lock_owner_timeout_seconds)
        return {};

    std::lock_guard lock(lock_owner_mutex);
    if (lock_owner_id.empty())
        registerLockOwner();
    return {.id = lock_owner_id, .path = getLockOwnerPath(lock_owner_id), .generation = lock_owner_generation};
}

void ObjectStorageQueueMetadata::registerLockOwner()
{
    const auto owners_path = zkutil::joinZooKeeperPath(zookeeper_path, "owners");
    /// The id is never used again, so a removed owner can never come back.
    const auto owner_id = toString(UUIDHelpers::generateV4());
    const auto owner_path = zkutil::joinZooKeeperPath(owners_path, owner_id);
    const auto owner_data = getLockOwnerData();

    Coordination::Error code = {};
    getKeeperRetriesControl(log).retryLoop([&]
    {
        auto zk_client = getZooKeeper();
        /// Ancestors are not created on purpose: the queue path does not exist
        /// if the table was dropped, and it must not appear again.
        code = zk_client->tryCreate(owners_path, "", zkutil::CreateMode::Persistent);
        if (code != Coordination::Error::ZOK && code != Coordination::Error::ZNODEEXISTS)
            return;
        code = zk_client->tryCreate(owner_path, owner_data, zkutil::CreateMode::Persistent);
    });

    /// ZNODEEXISTS: a retry after the node was created, but the response was lost.
    if (code != Coordination::Error::ZOK && code != Coordination::Error::ZNODEEXISTS)
        throw zkutil::KeeperException::fromPath(code, owner_path);

    lock_owner_id = owner_id;
    LOG_INFO(log, "Registered lock owner {} with timeout {} seconds", owner_id, lock_owner_timeout_seconds);
}

bool ObjectStorageQueueMetadata::updateLockOwner()
{
    std::string owner_id;
    {
        std::lock_guard lock(lock_owner_mutex);
        owner_id = lock_owner_id;
    }
    if (owner_id.empty())
        return false;

    const auto owner_path = getLockOwnerPath(owner_id);
    const auto owner_data = getLockOwnerData();

    Coordination::Error code = {};
    getKeeperRetriesControl(log).retryLoop([&]
    {
        code = getZooKeeper()->trySet(owner_path, owner_data);
    });

    if (code == Coordination::Error::ZOK)
        return true;

    if (code != Coordination::Error::ZNONODE)
        throw zkutil::KeeperException::fromPath(code, owner_path);

    /// Cleanup removed the node, because it was not updated in time. Cleanup also
    /// releases all the locks which point to it, so everything which this process
    /// holds is lost. The next lock is taken under a new owner.
    {
        std::lock_guard lock(lock_owner_mutex);
        if (lock_owner_id != owner_id)
            return false;
        lock_owner_id.clear();
        /// Keep only the `Processed` statuses, they are final. Every other status can belong to
        /// a lost lock or to a file which is being taken right now, so a new owner must not share it.
        using FileStatus = ObjectStorageQueueIFileMetadata::FileStatus;
        std::function<bool(const UInt128 &, const std::shared_ptr<FileStatus> &)> is_not_final = [](const auto &, const auto & status)
        {
            return status->state.load() != FileStatus::State::Processed;
        };
        local_file_statuses.remove(is_not_final);
        /// Under the mutex, so that a new owner is always seen together with the new generation.
        ++lock_owner_generation;
    }

    LOG_WARNING(
        log, "Lock owner {} was removed as dead, because it was not updated for more than {} seconds. "
        "All the locks held by this server are lost and will be taken again",
        owner_id, lock_owner_timeout_seconds);
    return false;
}

void ObjectStorageQueueMetadata::lockOwnerHeartbeatFunc()
{
    if (shutdown_called)
        return;

    auto component_guard = Coordination::setCurrentComponent("ObjectStorageQueueMetadata::lockOwnerHeartbeatFunc");
    try
    {
        /// Without an owner node there is nothing to update, but cleanup
        /// still has to know that this server can reach keeper.
        if (!updateLockOwner())
            getKeeperRetriesControl(log).retryLoop([&] { getZooKeeper()->exists(zookeeper_path); });
        onLockOwnerHeartbeat(/* success */true);
    }
    catch (...)
    {
        onLockOwnerHeartbeat(/* success */false);
        LOG_ERROR(log, "Failed to update lock owner in keeper: {}", getCurrentExceptionMessage(true));
    }

    if (shutdown_called)
        return;

    lock_owner_heartbeat_task->scheduleAfter(getLockOwnerHeartbeatIntervalMS());
}

ObjectStorageQueueMetadata::FileMetadataPtr ObjectStorageQueueMetadata::getFileMetadata(
    const std::string & path,
    ObjectStorageQueueOrderedFileMetadata::BucketInfoPtr bucket_info,
    const ObjectStorageQueueLockOwner & lock_owner)
{
    chassert(metadata_ref_count);
    auto [file_status, _] = local_file_statuses.getOrSet(
        getMetadataCacheKey(path), [&]()
        {
            return std::make_shared<ObjectStorageQueueIFileMetadata::FileStatus>(path);
        });
    switch (mode)
    {
        case ObjectStorageQueueMode::ORDERED:
            return std::make_shared<ObjectStorageQueueOrderedFileMetadata>(
                zookeeper_path,
                path,
                file_status,
                bucket_info,
                buckets_num,
                table_metadata.loading_retries,
                *metadata_ref_count,
                use_persistent_processing_nodes,
                lock_owner,
                processing_state_cache_ttl_seconds,
                zookeeper_name,
                bucketing_mode,
                partitioning_mode,
                filename_parser.get(),
                log);
        case ObjectStorageQueueMode::UNORDERED:
            return std::make_shared<ObjectStorageQueueUnorderedFileMetadata>(
                zookeeper_path,
                path,
                file_status,
                table_metadata.loading_retries,
                *metadata_ref_count,
                use_persistent_processing_nodes,
                lock_owner,
                processing_state_cache_ttl_seconds,
                zookeeper_name,
                log);
        case ObjectStorageQueueMode::EXCLUSIVE:
            return std::make_shared<ObjectStorageQueueExclusiveFileMetadata>(
                path,
                file_status,
                table_metadata.loading_retries,
                *metadata_ref_count,
                *this,
                processing_state_cache_ttl_seconds,
                zookeeper_name,
                log);
    }
}

bool ObjectStorageQueueMetadata::tryAcquireExclusiveProcessing(const std::string & path)
{
    std::lock_guard lock(exclusive_processing_paths_mutex);
    return exclusive_processing_paths.insert(getMetadataCacheKey(path)).second;
}

void ObjectStorageQueueMetadata::releaseExclusiveProcessing(const std::string & path)
{
    std::lock_guard lock(exclusive_processing_paths_mutex);
    exclusive_processing_paths.erase(getMetadataCacheKey(path));
}

bool ObjectStorageQueueMetadata::useBucketsForProcessing() const
{
    return mode == ObjectStorageQueueMode::ORDERED && (buckets_num > 1);
}

ObjectStorageQueueMetadata::Bucket ObjectStorageQueueMetadata::getBucketForPath(const std::string & path) const
{
    return getBucketForPath(path, buckets_num, bucketing_mode, partitioning_mode, filename_parser.get());
}

ObjectStorageQueueMetadata::Bucket ObjectStorageQueueMetadata::getBucketForPath(
    const std::string & path,
    size_t buckets_num,
    ObjectStorageQueueBucketingMode bucketing_mode,
    ObjectStorageQueuePartitioningMode partitioning_mode,
    const ObjectStorageQueueFilenameParser * parser)
{
    return ObjectStorageQueueOrderedFileMetadata::getBucketForPath(path, buckets_num, bucketing_mode, partitioning_mode, parser);
}

std::optional<std::string> ObjectStorageQueueMetadata::getStartAfterForListing() const
{
    /// Returning std::nullopt is a best-effort fallback: listing proceeds from the prefix and remains correct.
    /// StartAfter is only safe for non-partitioned ordered S3 queues.
    /// With partitioned processing there is no single global last-processed key
    /// that can be used here without risking skipped files.
    if (storage_type != ObjectStorageType::S3
        || mode != ObjectStorageQueueMode::ORDERED
        || partitioning_mode != ObjectStorageQueuePartitioningMode::NONE)
        return std::nullopt;

    const size_t buckets = std::max<size_t>(getBucketsNum(), 1);
    const auto last_processed_paths = ObjectStorageQueueOrderedFileMetadata::getLastProcessedPaths(
        zookeeper_path, buckets, partitioning_mode, zookeeper_name, log);

    /// Resume listing only when every bucket has already advanced at least once.
    /// Then we can safely use the minimum processed key across buckets.
    if (last_processed_paths.size() != buckets)
        return std::nullopt;

    std::optional<std::string> min_path;

    /// One Keeper multi-read for all buckets to avoid O(buckets) round-trips.
    for (const auto & last : last_processed_paths)
    {
        chassert(!last.empty());

        /// Use the smallest processed key across buckets to avoid skipping unprocessed files.
        if (!min_path || last < *min_path)
            min_path = last;
    }

    return min_path;
}

ObjectStorageQueueOrderedFileMetadata::BucketHolderPtr
ObjectStorageQueueMetadata::tryAcquireBucket(const Bucket & bucket, const ObjectStorageQueueLockOwner & lock_owner)
{
    return ObjectStorageQueueOrderedFileMetadata::tryAcquireBucket(
        zookeeper_path, bucket, lock_owner, use_persistent_processing_nodes, persistent_processing_node_ttl_seconds, zookeeper_name, log);
}

void ObjectStorageQueueMetadata::alterSettings(const SettingsChanges & changes, const ContextPtr & context)
{
    bool is_initial_query = !context->isDDLOrOnClusterInternal() ||
                            (context->getZooKeeperMetadataTransaction() && context->getZooKeeperMetadataTransaction()->isInitialQuery());

    const auto alter_settings_lock_path = zkutil::joinZooKeeperPath(zookeeper_path, "alter_settings_lock");
    zkutil::EphemeralNodeHolder::Ptr alter_settings_lock;
    auto zookeeper = getZooKeeper();

    if (is_initial_query)
    {
        /// We will retry taking alter_settings_lock for the duration of 5 seconds.
        /// Do we need to add a setting for this?
        const size_t num_tries = 100;
        for (size_t i = 0; i < num_tries; ++i)
        {
            alter_settings_lock = zkutil::EphemeralNodeHolder::tryCreate(alter_settings_lock_path, *zookeeper->getKeeper(), toString(getCurrentTime()));

            if (alter_settings_lock)
                break;

            if (i == num_tries - 1)
                throw Exception(ErrorCodes::TIMEOUT_EXCEEDED, "Failed to take alter setting lock after 5 seconds");

            sleepForMilliseconds(50);
        }
    }

    Coordination::Stat stat;
    auto metadata_str = zookeeper->get(zkutil::joinZooKeeperPath(zookeeper_path, "metadata"), &stat);
    auto metadata_from_zk = ObjectStorageQueueTableMetadata::parse(metadata_str);
    auto new_table_metadata{metadata_from_zk};

    for (const auto & change : changes)
    {
        if (change.name == "metadata_cache_size_bytes")
        {
            const auto value = change.value.safeGet<UInt64>();
            LOG_INFO(log, "Setting new metadata cache size to {}", value);
            local_file_statuses.setMaxSizeInBytes(value);
            continue;
        }

        if (change.name == "metadata_cache_size_elements")
        {
            const auto value = change.value.safeGet<UInt64>();
            LOG_INFO(log, "Setting new metadata cache elements to {}", value);
            local_file_statuses.setMaxCount(value);
            continue;
        }

        if (!ObjectStorageQueueTableMetadata::isStoredInKeeper(change.name))
            continue;

        if (change.name == "processing_threads_num")
        {
            const auto value = change.value.safeGet<UInt64>();
            if (new_table_metadata.processing_threads_num == value)
            {
                LOG_TRACE(log, "Setting `processing_threads_num` already equals {}. "
                        "Will do nothing", value);
                continue;
            }
            new_table_metadata.processing_threads_num = value;
        }
        else if (change.name == "loading_retries")
        {
            const auto value = change.value.safeGet<UInt64>();
            if (new_table_metadata.loading_retries == value)
            {
                LOG_TRACE(log, "Setting `loading_retries` already equals {}. "
                        "Will do nothing", value);
                continue;
            }
            new_table_metadata.loading_retries = value;
        }
        else if (change.name == "after_processing")
        {
            const auto value = ObjectStorageQueueTableMetadata::actionFromString(change.value.safeGet<String>());
            if (new_table_metadata.after_processing == value)
            {
                LOG_TRACE(log, "Setting `after_processing` already equals {}. "
                        "Will do nothing", value);
                continue;
            }
            new_table_metadata.after_processing = value;
        }
        else if (change.name == "tracked_files_limit")
        {
            const auto value = change.value.safeGet<UInt64>();
            if (new_table_metadata.tracked_files_limit == value)
            {
                LOG_TRACE(log, "Setting `tracked_files_limit` already equals {}. "
                        "Will do nothing", value);
                continue;
            }
            new_table_metadata.tracked_files_limit = value;
        }
        else if (change.name == "tracked_file_ttl_sec")
        {
            const auto value = change.value.safeGet<UInt64>();
            if (new_table_metadata.tracked_files_ttl_sec == value)
            {
                LOG_TRACE(log, "Setting `tracked_file_ttl_sec` already equals {}. "
                        "Will do nothing", value);
                continue;
            }
            new_table_metadata.tracked_files_ttl_sec = value;
        }
        else if (change.name == "buckets")
        {
            if (mode != ObjectStorageQueueMode::ORDERED)
            {
                throw Exception(
                    ErrorCodes::SUPPORT_IS_DISABLED,
                    "Changing `buckets` setting is allowed only for Ordered mode");
            }

            if (!context->getSettingsRef()[Setting::s3queue_migrate_old_metadata_to_buckets])
            {
                throw Exception(
                    ErrorCodes::SUPPORT_IS_DISABLED,
                    "Changing `buckets` setting is allowed only for migration of old metadata structure. "
                    "To allow migration set s3queue_migrate_old_metadata_to_buckets = 1");
            }

            const auto value = change.value.safeGet<UInt64>();
            if (table_metadata.buckets == value)
            {
                LOG_TRACE(log, "Setting `buckets` already equals {}. Will do nothing", value);
                new_table_metadata.buckets = value;
                continue;
            }
            if (buckets_num > 1)
            {
                throw Exception(
                    ErrorCodes::SUPPORT_IS_DISABLED,
                    "It is not allowed to modify `buckets` setting when the table already uses {} buckets "
                    "(`buckets` is {}, `processing_threads_num` is {})",
                    buckets_num, table_metadata.buckets.load(), table_metadata.processing_threads_num.load());
            }
            migrateToBucketsInKeeper(value);
            new_table_metadata.buckets = value;
        }
        else
        {
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Setting `{}` is not changeable", change.name);
        }
    }

    const auto new_metadata_str = new_table_metadata.toString();
    LOG_TRACE(log, "New metadata: {}", new_metadata_str);

    const auto table_metadata_path = zkutil::joinZooKeeperPath(zookeeper_path, "metadata");
    /// Here we intentionally do not add zk retries,
    /// because we modify metadata under ephemeral metadata lock,
    /// so we do not want to retry if it expires.
    if (is_initial_query)
        zookeeper->set(table_metadata_path, new_metadata_str, stat.version);

    NameSet changed_names;
    for (const auto & change : changes)
        changed_names.insert(change.name);
    table_metadata.syncChangeableSettings(new_table_metadata, changed_names);
}

void ObjectStorageQueueMetadata::migrateToBucketsInKeeper(size_t value)
{
    chassert(table_metadata.buckets == 0 || table_metadata.buckets == 1);
    chassert(buckets_num == 1, "Buckets: " + toString(buckets_num));
    LOG_TRACE(log, "Changing buckets value from {} to {}", table_metadata.buckets.load(), value);

    ObjectStorageQueueTableMetadata new_table_metadata(table_metadata);
    new_table_metadata.buckets = value;

    ObjectStorageQueueOrderedFileMetadata::migrateToBuckets(
        zookeeper_path,
        new_table_metadata.getBucketsNum(),
        /* prev_value */table_metadata.buckets,
        zookeeper_name);
    table_metadata.buckets = value;
    buckets_num = table_metadata.getBucketsNum();
}

ObjectStorageQueueTableMetadata ObjectStorageQueueMetadata::syncWithKeeper(
    const String & zookeeper_name,
    const std::string & zookeeper_path,
    const ObjectStorageQueueSettings & settings,
    const ColumnsDescription & columns,
    const std::string & format,
    const ContextPtr & context,
    const ObjectStorageQueueTableMetadata::Source & source,
    bool strict,
    LoggerPtr log)
{
    ObjectStorageQueueTableMetadata table_metadata(settings, columns, format, source);

    std::vector<std::string> metadata_paths;
    size_t buckets_num = 0;
    if (settings[ObjectStorageQueueSetting::mode] == ObjectStorageQueueMode::ORDERED)
    {
        buckets_num = table_metadata.getBucketsNum();
        if (buckets_num == 0)
            throw Exception(
                ErrorCodes::LOGICAL_ERROR,
                "Cannot have zero values of `processing_threads_num` and `buckets`");

        LOG_TRACE(log, "Local buckets num: {}", buckets_num);

        metadata_paths = ObjectStorageQueueOrderedFileMetadata::getMetadataPaths(buckets_num);
    }
    else if (settings[ObjectStorageQueueSetting::mode] == ObjectStorageQueueMode::EXCLUSIVE)
    {
        metadata_paths = ObjectStorageQueueExclusiveFileMetadata::getMetadataPaths();
    }
    else
    {
        metadata_paths = ObjectStorageQueueUnorderedFileMetadata::getMetadataPaths();
    }

    auto zk_retries = getKeeperRetriesControl(log);
    const auto table_metadata_path = zkutil::joinZooKeeperPath(zookeeper_path, "metadata");
    bool warned = false;

    zk_retries.retryLoop([&] { getZooKeeper(log, zookeeper_name)->createAncestors(zookeeper_path); });

    for (size_t i = 0; i < 1000; ++i)
    {
        Coordination::Requests requests;
        Coordination::Responses responses;
        std::optional<Coordination::Error> code;
        zk_retries.resetFailures();
        zk_retries.retryLoop([&]
        {
            auto zk_client = getZooKeeper(log, zookeeper_name);
            std::optional<ObjectStorageQueueTableMetadata> metadata_from_zk;
            Coordination::Stat stat;
            if (zk_client->exists(table_metadata_path))
            {
                const auto metadata_str = zk_client->get(table_metadata_path, &stat);
                LOG_TRACE(log, "Metadata in keeper: {}", metadata_str);
                metadata_from_zk.emplace(ObjectStorageQueueTableMetadata::parse(metadata_str));
            }
            if (metadata_from_zk.has_value())
            {
                table_metadata.adjustFromKeeper(metadata_from_zk.value());
                /// A named collection can change without an `ALTER` of the table, so its source is always checked.
                if (!strict && !source.from_named_collection && !metadata_from_zk->source_hash.empty()
                    && table_metadata.source_hash != metadata_from_zk->source_hash)
                {
                    LOG_WARNING(log, "The source of this table differs from the source of the queue");
                    table_metadata.source_hash = metadata_from_zk->source_hash;
                }
                table_metadata.checkEquals(metadata_from_zk.value());
                if (metadata_from_zk->source_hash.empty())
                {
                    if (strict)
                        throw Exception(
                            ErrorCodes::METADATA_MISMATCH,
                            "Existing table metadata in ZooKeeper has no source, as an older version wrote it. "
                            "Attach the main table (following the same `keeper_path`) of this queue on an upgraded server, or use another `keeper_path`");

                    if (!table_metadata.source_hash.empty())
                    {
                        metadata_from_zk->source_hash = table_metadata.source_hash;
                        code = zk_client->trySet(table_metadata_path, metadata_from_zk->toString(), stat.version);
                    }
                }
                return;
            }

            const auto & settings_ref = context->getSettingsRef();
            if (!warned && settings_ref[Setting::cloud_mode]
                && table_metadata.getMode() == ObjectStorageQueueMode::ORDERED
                && table_metadata.buckets <= 1 && table_metadata.processing_threads_num <= 1)
            {
                const auto message = PreformattedMessage::create("Ordered mode in cloud without "
                    "either `buckets`>1 or `processing_threads_num`>1 (works as `buckets` if it's not specified) "
                    "will not work properly. Please specify them in the CREATE query. See documentation for more details.");

                if (!strict)
                {
                    LOG_WARNING(log, message);
                    warned = true;
                }
                else
                {
                    throw Exception(message, ErrorCodes::BAD_ARGUMENTS);
                }
            }

            requests.emplace_back(zkutil::makeCreateRequest(zookeeper_path, "", zkutil::CreateMode::Persistent));
            requests.emplace_back(zkutil::makeCreateRequest(
                                    table_metadata_path, table_metadata.toString(), zkutil::CreateMode::Persistent));

            for (const auto & path : metadata_paths)
            {
                const auto zk_path = zkutil::joinZooKeeperPath(zookeeper_path, path);
                requests.emplace_back(zkutil::makeCreateRequest(zk_path, "", zkutil::CreateMode::Persistent));
            }

            if (!table_metadata.last_processed_path.empty())
            {
                std::atomic<size_t> noop = 0;

                /// Create parser for regex partitioning mode.
                /// Parser is needed to correctly compute partition keys and bucket assignments.
                std::unique_ptr<ObjectStorageQueueFilenameParser> parser;
                if (table_metadata.getPartitioningMode() == ObjectStorageQueuePartitioningMode::REGEX)
                {
                    parser = std::make_unique<ObjectStorageQueueFilenameParser>(
                        table_metadata.partition_regex,
                        table_metadata.partition_component);
                }

                ObjectStorageQueueOrderedFileMetadata(
                    zookeeper_path,
                    table_metadata.last_processed_path,
                    std::make_shared<ObjectStorageQueueIFileMetadata::FileStatus>(table_metadata.last_processed_path),
                    /* bucket_info */nullptr,
                    buckets_num,
                    table_metadata.loading_retries,
                    noop,
                    /* use_persistent_processing_nodes */false, /// Processing nodes will not be created.
                    /* lock_owner */{},
                    noop,
                    zookeeper_name,
                    table_metadata.getBucketingMode(),
                    table_metadata.getPartitioningMode(),
                    parser.get(),
                    log).prepareProcessedAtStartRequests(requests);
            }

            code = zk_client->tryMulti(requests, responses);
        });
        if (code.has_value())
        {
            if (*code == Coordination::Error::ZNODEEXISTS)
            {
                auto exception = zkutil::KeeperMultiException(*code, requests, responses);

                LOG_INFO(log, "Got code `{}` for path: {}. "
                        "It looks like the table {} was created by another server at the same moment, "
                        "will retry",
                        *code, exception.getPathForFirstFailedOp(), zookeeper_path);
                continue;
            }
            /// Keeper was changed after the metadata was read, for example by another server, so start again.
            if (*code == Coordination::Error::ZBADVERSION || *code == Coordination::Error::ZNONODE)
                continue;
            if (*code != Coordination::Error::ZOK)
                zkutil::KeeperMultiException::check(*code, requests, responses);
        }

        return table_metadata;
    }

    throw Exception(
        ErrorCodes::REPLICA_ALREADY_EXISTS,
        "Cannot create table, because it is created concurrently every time or because "
        "of wrong zookeeper path or because of logical error");
}

namespace
{
    struct Info
    {
        std::string hostname;
        std::string table_id;
        std::string server_uuid;

        size_t version = 1;

        bool operator ==(const Info & other) const
        {
            return hostname == other.hostname && table_id == other.table_id
                && (version == 0 || other.version == 0 || server_uuid == other.server_uuid);
        }

        static Info create(const StorageID & storage_id)
        {
            Info self;
            self.hostname = DNSResolver::instance().getHostName();
            self.table_id = storage_id.hasUUID() ? toString(storage_id.uuid) : storage_id.getFullTableName();
            self.server_uuid = toString(ServerUUID::get());
            return self;
        }

        [[nodiscard]] UInt128 hash() const
        {
            SipHash hash;
            hash.update(hostname);
            hash.update(table_id);
            hash.update(server_uuid);
            return hash.get128();
        }

        [[nodiscard]] std::string serialize() const
        {
            WriteBufferFromOwnString buf;
            buf << version << "\n";
            buf << hostname << "\n";
            buf << table_id << "\n";
            if (version >= 1)
                buf << server_uuid << "\n";
            return buf.str();
        }

        static Info deserialize(std::string_view str)
        {
            ReadBufferFromString buf(str);
            Info info;
            buf >> info.version >> "\n";
            buf >> info.hostname >> "\n";
            buf >> info.table_id >> "\n";
            if (info.version >= 1)
                buf >> info.server_uuid >> "\n";
            return info;
        }
    };
}

void ObjectStorageQueueMetadata::updateNewestSeenTimestamp(time_t timestamp, const StorageID & storage_id)
{
    std::lock_guard lock(pipeline_lag_watermarks_mutex);
    auto & watermarks = pipeline_lag_watermarks[storage_id.getFullTableName()];
    if (timestamp > watermarks.newest_seen)
    {
        watermarks.newest_seen = timestamp;
        DimensionalMetrics::set(
            DimensionalMetrics::ObjectStorageQueueNewestSeenTimestamp,
            {storage_id.getDatabaseName(), storage_id.getTableName()},
            static_cast<double>(timestamp));
    }
}

void ObjectStorageQueueMetadata::updateNewestCommittedTimestamp(time_t timestamp, const StorageID & storage_id)
{
    std::lock_guard lock(pipeline_lag_watermarks_mutex);
    auto & watermarks = pipeline_lag_watermarks[storage_id.getFullTableName()];
    if (timestamp > watermarks.newest_committed)
    {
        watermarks.newest_committed = timestamp;
        DimensionalMetrics::set(
            DimensionalMetrics::ObjectStorageQueueNewestCommittedTimestamp,
            {storage_id.getDatabaseName(), storage_id.getTableName()},
            static_cast<double>(timestamp));
    }
}

void ObjectStorageQueueMetadata::removePipelineLagMetrics(const StorageID & storage_id)
{
    /// Under the same mutex as the updates, so that a concurrent update either is removed here or
    /// starts from an empty watermark and sets the gauge again.
    std::lock_guard lock(pipeline_lag_watermarks_mutex);
    pipeline_lag_watermarks.erase(storage_id.getFullTableName());
    DimensionalMetrics::remove(
        DimensionalMetrics::ObjectStorageQueueNewestSeenTimestamp, {storage_id.getDatabaseName(), storage_id.getTableName()});
    DimensionalMetrics::remove(
        DimensionalMetrics::ObjectStorageQueueNewestCommittedTimestamp, {storage_id.getDatabaseName(), storage_id.getTableName()});
}

void ObjectStorageQueueMetadata::registerActive(const StorageID & storage_id)
{
    const auto id = getProcessorID(storage_id);
    const auto table_path = zkutil::joinZooKeeperPath(zookeeper_path, "registry", id);
    const auto self = Info::create(storage_id);

    Coordination::Error code = {};
    getKeeperRetriesControl(log).retryLoop([&]
    {
        code = getZooKeeper()->tryCreate(
            table_path,
            self.serialize(),
            zkutil::CreateMode::Ephemeral);
    });

    if (code != Coordination::Error::ZOK
        && code != Coordination::Error::ZNODEEXISTS)
        throw zkutil::KeeperException(code);

    LOG_TRACE(log, "Added {} to active registry ({})", self.table_id, id);
}

void ObjectStorageQueueMetadata::registerNonActive(const StorageID & storage_id, bool & created_new_metadata)
{
    const auto registry_path = zkutil::joinZooKeeperPath(zookeeper_path, "registry");
    const auto self = Info::create(storage_id);
    const auto drop_lock_path = zkutil::joinZooKeeperPath(zookeeper_path, "drop");

    auto zk_retries = getKeeperRetriesControl(log);

    Coordination::Error code = {};
    const size_t max_tries = 1000;
    for (size_t i = 0; i < max_tries; ++i)
    {
        Coordination::Stat stat;
        std::string registry_str;

        Coordination::Requests requests;
        Coordination::Responses responses;

        zk_retries.resetFailures();
        zk_retries.retryLoop([&]
        {
            auto zk_client = getZooKeeper();
            bool registry_exists = zk_client->tryGet(registry_path, registry_str, &stat);
            if (registry_exists)
            {
                std::vector<std::string_view> registered;
                splitInto<','>(registered, registry_str);

                if (zk_retries.isRetry() && registered.size() == 1 && (Info::deserialize(registered[0]) == self))
                {
                    LOG_TRACE(log, "Table {} is already registered after retry", self.table_id);
                    created_new_metadata = true;
                    code = Coordination::Error::ZOK;
                    return;
                }

                created_new_metadata = false;

                for (auto elem : registered)
                {
                    if (elem.empty())
                        continue;

                    auto info = Info::deserialize(elem);
                    if (info == self)
                    {
                        LOG_TRACE(log, "Table {} is already registered ({})", self.table_id, registered.size());
                        code = Coordination::Error::ZOK;
                        return;
                    }
                }

                auto new_registry_str = registry_str + "," + self.serialize();
                requests.push_back(zkutil::makeSetRequest(registry_path, new_registry_str, stat.version));
            }
            else
            {
                created_new_metadata = true;

                requests.push_back(zkutil::makeCreateRequest(
                    registry_path,
                    self.serialize(),
                    zkutil::CreateMode::Persistent));

                if (!zk_client->isFeatureEnabled(DB::KeeperFeatureFlag::REMOVE_RECURSIVE))
                    zkutil::addCheckNotExistsRequest(requests, *getZooKeeper(), drop_lock_path);
            }

            code = zk_client->tryMulti(requests, responses);
        });
        if (code == Coordination::Error::ZOK)
        {
            LOG_TRACE(log, "Added {} to registry", self.table_id);
            return;
        }

        if ((code == Coordination::Error::ZBADVERSION
            || code == Coordination::Error::ZNODEEXISTS
            || code == Coordination::Error::ZNONODE
            || code == Coordination::Error::ZSESSIONEXPIRED) && (i < max_tries - 1))
        {
            continue;
        }

        zkutil::KeeperMultiException::check(code, requests, responses);
    }
    throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot register in keeper. Last error: {}", code);
}

Strings ObjectStorageQueueMetadata::getRegistered(bool active)
{
    const auto registry_path = zkutil::joinZooKeeperPath(zookeeper_path, "registry");
    auto zk_retries = getKeeperRetriesControl(log);
    Strings registered;
    if (active)
    {
        Coordination::Error code = {};
        zk_retries.retryLoop([&] { code = getZooKeeper()->tryGetChildren(registry_path, registered); });
        if (code != Coordination::Error::ZOK && code != Coordination::Error::ZNONODE)
            throw zkutil::KeeperException(code);
    }
    else
    {
        std::string registry_str;
        zk_retries.retryLoop([&] { getZooKeeper()->tryGet(registry_path, registry_str); });
        if (!registry_str.empty())
            splitInto<','>(registered, registry_str);
    }
    return registered;
}

void ObjectStorageQueueMetadata::unregisterActive(const StorageID & storage_id)
{
    const auto registry_path = zkutil::joinZooKeeperPath(zookeeper_path, "registry");
    const auto table_path = zkutil::joinZooKeeperPath(registry_path, getProcessorID(storage_id));

    Coordination::Error code = {};
    getKeeperRetriesControl(log).retryLoop([&] { code = getZooKeeper()->tryRemove(table_path); });

    if (code == Coordination::Error::ZOK)
    {
        LOG_TRACE(
            log, "Table '{}' has been removed from the active registry "
            "(table path: {})",
            storage_id.getNameForLogs(), table_path);
    }
    else
    {
        LOG_DEBUG(
            log,
            "Cannot remove table '{}' from the active registry, reason: {} "
            "(table path: {})",
            storage_id.getNameForLogs(),
            Coordination::errorMessage(code),
            table_path);
    }
}

void ObjectStorageQueueMetadata::unregisterNonActive(const StorageID & storage_id, bool remove_metadata_if_no_registered)
{
    const auto registry_path = zkutil::joinZooKeeperPath(zookeeper_path, "registry");
    const auto drop_lock_path = zkutil::joinZooKeeperPath(zookeeper_path, "drop");
    const auto self = Info::create(storage_id);

    Coordination::Error code = Coordination::Error::ZOK;

    bool is_retry = false;
    bool allow_remove_recursive = true;
    for (size_t i = 0; i < 1000; ++i)
    {
        Coordination::Requests requests;
        Coordination::Responses responses;
        size_t count = 0;

        bool supports_remove_recursive = true;
        /// Here we intentionally do not use zk retries,
        /// because we have try-catch and retry this block of code as a whole.
        ZooKeeperWithFaultInjection::Ptr zk_client;

        try
        {
            zk_client = getZooKeeper();
            supports_remove_recursive = allow_remove_recursive && zk_client->isFeatureEnabled(DB::KeeperFeatureFlag::REMOVE_RECURSIVE);

            Coordination::Stat stat;
            std::string registry_str;
            bool node_exists = zk_client->tryGet(registry_path, registry_str, &stat);
            if (!node_exists)
            {
                if (is_retry)
                {
                    LOG_TRACE(log, "Table is unregistered after retry");
                }
                else
                {
                    LOG_WARNING(log, "Cannot unregister: registry does not exist");
                    chassert(false);
                }
                return;
            }

            std::vector<std::string_view> registered;
            splitInto<','>(registered, registry_str);

            bool found = false;
            std::string new_registry_str;
            for (const auto & elem : registered)
            {
                if (elem.empty())
                    continue;

                auto info = Info::deserialize(elem);
                if (info == self)
                    found = true;
                else
                {
                    if (!new_registry_str.empty())
                        new_registry_str += ",";
                    new_registry_str += elem;
                    count += 1;
                }
            }

            if (!found)
            {
                if (is_retry)
                {
                    LOG_TRACE(log, "Table is unregistered after retry");
                    return;
                }
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot unregister: table '{}' is not registered", self.table_id);
            }

            LOG_TRACE(log, "Registered count: {}, remove metadata: {}", count, remove_metadata_if_no_registered);

            if (remove_metadata_if_no_registered && count == 0)
            {
                LOG_TRACE(log, "Removing all metadata in keeper by path: {}", zookeeper_path);
                if (supports_remove_recursive)
                {
                    requests.push_back(zkutil::makeCheckRequest(registry_path, stat.version));
                    requests.push_back(zkutil::makeRemoveRecursiveRequest(*zk_client, zookeeper_path, /*remove_nodes_limit=*/10000));
                }
                else
                {
                    requests.push_back(zkutil::makeCheckRequest(registry_path, stat.version));
                    requests.push_back(zkutil::makeCreateRequest(drop_lock_path, "", zkutil::CreateMode::Ephemeral));
                }
                code = zk_client->tryMulti(requests, responses);
            }
            else
            {
                code = zk_client->trySet(registry_path, new_registry_str, stat.version);
            }
        }
        catch (const zkutil::KeeperMultiException & e)
        {
            if (Coordination::isHardwareError(e.code))
            {
                LOG_TEST(log, "Lost connection to zookeeper, will retry");
                is_retry = true;
                continue;
            }
            throw;
        }
        catch (const zkutil::KeeperException & e)
        {
            if (Coordination::isHardwareError(e.code))
            {
                LOG_TEST(log, "Lost connection to zookeeper, will retry");
                is_retry = true;
                continue;
            }
            throw;
        }

        if (code == Coordination::Error::ZOK)
        {
            LOG_TRACE(log, "Table '{}' has been removed from the registry", self.table_id);

            if (!supports_remove_recursive && remove_metadata_if_no_registered && count == 0)
            {
                /// Take a drop lock and do recursive remove as a separate request.
                /// In case of unsupported "remove_recursive" feature, it will
                /// do getChildren and remove them one by one.
                auto drop_lock = zkutil::EphemeralNodeHolder::existing(drop_lock_path, *zk_client->getKeeper());
                try
                {
                    zk_client->removeRecursive(zookeeper_path);
                }
                catch (const zkutil::KeeperMultiException & e)
                {
                    if (Coordination::isHardwareError(e.code))
                    {
                        LOG_TEST(log, "Lost connection to zookeeper, will retry");
                        is_retry = true;
                        continue;
                    }
                    throw;
                }
                catch (const zkutil::KeeperException & e)
                {
                    if (Coordination::isHardwareError(e.code))
                    {
                        LOG_TEST(log, "Lost connection to zookeeper, will retry");
                        is_retry = true;
                        continue;
                    }
                    throw;
                }
            }
            return;
        }

        if (!responses.empty() && supports_remove_recursive && code == Coordination::Error::ZNOTEMPTY) /// potentiall we reached RemoveRecursive node limit, let's try without it
        {
            allow_remove_recursive = false;
            is_retry = true;
            continue;
        }

        if (Coordination::isHardwareError(code)
            || code == Coordination::Error::ZBADVERSION)
        {
            is_retry = true;
            continue;
        }

        if (!responses.empty())
        {
            zkutil::KeeperMultiException::check(code, requests, responses);
        }
        throw zkutil::KeeperException(code);
    }

    if (Coordination::isHardwareError(code))
        throw zkutil::KeeperException(code);
    else
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot unregister in keeper. Last error: {}", code);
}

class ObjectStorageQueueMetadata::ServersHashRing
{
public:
    ServersHashRing(size_t total_nodes_, LoggerPtr log_) : total_nodes(total_nodes_), log(log_) {}

    void rebuild(const NameSet & servers)
    {
        virtual_nodes.clear();
        if (servers.empty())
            return;

        size_t virtual_nodes_num = std::max<size_t>(1, total_nodes / servers.size());
        for (const auto & server : servers)
        {
            for (size_t i = 0; i < virtual_nodes_num; ++i)
                virtual_nodes.emplace(hash(server + DB::toString(i)), server);

            LOG_TRACE(log, "Adding node {}, virtual_nodes: {}", server, virtual_nodes_num);
        }
        nodes_num = servers.size();
    }

    [[nodiscard]] std::string chooseServer(const UInt128 & hash) const
    {
        if (virtual_nodes.empty())
            return {};
        auto it = virtual_nodes.lower_bound(hash);
        if (it == virtual_nodes.end())
            it = virtual_nodes.begin();
        return it->second;
    }

    [[nodiscard]] size_t size() const { return nodes_num; }

    template<typename... Args>
    static UInt128 hash(Args... args)
    {
        auto hash = SipHash();
        (hash.update(args), ...);
        return hash.get128();
    }

private:
    const size_t total_nodes;
    LoggerPtr log;
    std::map<UInt128, std::string> virtual_nodes;
    size_t nodes_num{};
};

std::string ObjectStorageQueueMetadata::getProcessorID(const StorageID & storage_id)
{
    return toString(Info::create(storage_id).hash());
}

void ObjectStorageQueueMetadata::filterOutForProcessor(Strings & paths, const StorageID & storage_id) const
{
    std::shared_lock lock(active_servers_mutex);
    if (active_servers.empty() || !active_servers_hash_ring)
        return;

    const auto self = getProcessorID(storage_id);
    Strings result;
    for (auto & path : paths)
    {
        const auto chosen = active_servers_hash_ring->chooseServer(ServersHashRing::hash(path));
        if (chosen == self)
            result.emplace_back(std::move(path));
        else
            LOG_TEST(log, "Will skip file {}: it should be processed by {} (self {})", path, chosen, self);
    }
    paths = std::move(result);
}

void ObjectStorageQueueMetadata::updateRegistryFunc()
{
    auto component_guard = Coordination::setCurrentComponent("ObjectStorageQueueMetadata::updateRegistry");

    try
    {
        Coordination::EventPtr wait_event = std::make_shared<Poco::Event>();
        while (!shutdown_called.load())
        {
            try
            {
                updateRegistry(getRegistered(/* active */true));
            }
            catch (const Coordination::Exception & e)
            {
                if (Coordination::isHardwareError(e.code))
                {
                    LOG_INFO(
                        log, "Lost ZooKeeper connection, will try to connect again: {}",
                        DB::getCurrentExceptionMessage(true));

                    sleepForSeconds(1);
                }
                else
                {
                    DB::tryLogCurrentException(log);
                    chassert(false);
                }
                continue;
            }
            catch (...)
            {
                DB::tryLogCurrentException(log);
                chassert(false);
            }

            if (shutdown_called.load())
                break;

            wait_event->tryWait(1000);
        }
    }
    catch (...)
    {
        DB::tryLogCurrentException(log);
        chassert(false);
    }
}

void ObjectStorageQueueMetadata::updateRegistry(const DB::Strings & registered_)
{
    NameSet registered_set(registered_.begin(), registered_.end());
    if (registered_set == active_servers)
        return;

    std::unique_lock lock(active_servers_mutex);

    CurrentMetrics::sub(CurrentMetrics::ObjectStorageQueueRegisteredServers, active_servers.size());

    active_servers = registered_set;

    CurrentMetrics::add(CurrentMetrics::ObjectStorageQueueRegisteredServers, active_servers.size());

    if (!active_servers_hash_ring)
        active_servers_hash_ring = std::make_shared<ServersHashRing>(1000, log); /// TODO: Add a setting.

    active_servers_hash_ring->rebuild(active_servers);
}

void ObjectStorageQueueMetadata::cleanupThreadFunc()
{
    /// A background task is responsible for maintaining
    /// table_metadata.tracked_files_limit and max_set_age settings for `unordered` processing mode.

    if (shutdown_called)
        return;

    auto component_guard = Coordination::setCurrentComponent("ObjectStorageQueueMetadata::cleanupThreadFunc");
    try
    {
        cleanupThreadFuncImpl();
    }
    catch (...)
    {
        LOG_ERROR(log, "Failed to cleanup nodes in zookeeper: {}", getCurrentExceptionMessage(true));
    }

    if (shutdown_called)
        return;

    cleanup_task->scheduleAfter(
        generateRescheduleInterval(
            cleanup_interval_min_ms, cleanup_interval_max_ms));
}

void ObjectStorageQueueMetadata::cleanupThreadFuncImpl()
{
    auto timer = DB::CurrentThread::getProfileEvents().timer(ProfileEvents::ObjectStorageQueueCleanupMaxSetSizeOrTTLMicroseconds);

    const auto zookeeper_cleanup_lock_path = zkutil::joinZooKeeperPath(zookeeper_path, "cleanup_lock");
    const auto cleanup_session = Context::getGlobalContextInstance()->getDefaultOrAuxiliaryZooKeeper(zookeeper_name);

    /// Create a lock so that with distributed processing
    /// multiple nodes do not execute cleanup in parallel.
    auto ephemeral_node = zkutil::EphemeralNodeHolder::tryCreate(
        zookeeper_cleanup_lock_path, *cleanup_session, toString(getCurrentTime()));

    if (!ephemeral_node)
    {
        LOG_TEST(log, "Cleanup is already being executed by another node");
        return;
    }

    if (cleanup_processing_files)
        cleanupPersistentProcessingNodes(zookeeper_cleanup_lock_path, cleanup_session);

    if (table_metadata.hasTrackedFilesLimit())
    {
        if (cleanup_processed_files)
            cleanupTrackedNodes(zkutil::joinZooKeeperPath(zookeeper_path, "processed"), "processed");

        if (cleanup_failed_files)
            cleanupTrackedNodes(zkutil::joinZooKeeperPath(zookeeper_path, "failed"), "failed");
    }

    LOG_TRACE(log, "Node limits check finished");
}

void ObjectStorageQueueMetadata::cleanupTrackedNodes(
    const std::string & nodes_path,
    std::string_view description)
{
    LOG_TEST(log, "Checking {} nodes for tracking limits", description);

    Strings nodes;
    Coordination::Error code = {};
    auto zk_retries = getKeeperRetriesControl(log);
    zk_retries.retryLoop([&]
    {
        code = getZooKeeper()->tryGetChildren(nodes_path, nodes);
    });
    if (code != Coordination::Error::ZOK)
    {
        if (code == Coordination::Error::ZNONODE)
        {
            LOG_TEST(log, "Path {} does not exist", nodes_path);
        }
        else
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected error: {}", magic_enum::enum_name(code));
    }

    if (nodes.empty())
    {
        LOG_TEST(log, "There are no {} nodes at path {}", description, nodes_path);
        return;
    }

    const bool check_nodes_limit = table_metadata.tracked_files_limit > 0;
    const bool check_nodes_ttl = table_metadata.tracked_files_ttl_sec > 0;
    chassert(check_nodes_limit || check_nodes_ttl);

    const bool nodes_limit_exceeded = nodes.size() > table_metadata.tracked_files_limit;
    if ((!nodes_limit_exceeded || !check_nodes_limit) && !check_nodes_ttl)
    {
        LOG_TEST(log, "No limit exceeded (nodes: {}/{})", nodes.size(), table_metadata.tracked_files_limit.load());
        return;
    }

    LOG_TRACE(log, "Will check limits for {} {} nodes", nodes.size(), description);

    struct Node
    {
        std::string zk_path;
        ObjectStorageQueueIFileMetadata::NodeMetadata metadata;
    };
    auto node_cmp = [](const Node & a, const Node & b)
    {
        return std::tie(a.metadata.last_processed_timestamp, a.metadata.file_path)
            < std::tie(b.metadata.last_processed_timestamp, b.metadata.file_path);
    };

    /// Ordered in ascending order of timestamps.
    std::set<Node, decltype(node_cmp)> sorted_nodes(node_cmp);

    std::vector<std::string> paths;
    auto get_paths = [&]
    {
        LOG_TEST(log, "Fetching info for {} paths", paths.size());

        zkutil::ZooKeeper::MultiTryGetResponse response;
        zk_retries.resetFailures();
        zk_retries.retryLoop([&]
        {
            response = getZooKeeper()->tryGet(paths);
        });

        for (size_t i = 0; i < response.size(); ++i)
        {
            if (response[i].error == Coordination::Error::ZNONODE)
            {
                LOG_ERROR(log, "Failed to fetch node metadata {}", paths[i]);
                continue;
            }

            chassert(response[i].error == Coordination::Error::ZOK);
            sorted_nodes.emplace(paths[i], ObjectStorageQueueIFileMetadata::NodeMetadata::fromString(response[i].data));
            LOG_TEST(log, "Fetched metadata for node {}", paths[i]);
        }
        paths.clear();
    };

    for (const auto & node : nodes)
    {
        paths.push_back(zkutil::joinZooKeeperPath(nodes_path, node));
        if (paths.size() == keeper_multiread_batch_size)
            get_paths();
    }

    if (!paths.empty())
        get_paths();

    auto get_nodes_str = [&]()
    {
        WriteBufferFromOwnString wb;
        for (const auto & [node, metadata] : sorted_nodes)
            wb << fmt::format("Node: {}, path: {}, timestamp: {};\n", node, metadata.file_path, metadata.last_processed_timestamp);
        return wb.str();
    };

    LOG_TEST(
        log, "Checking node limits (max size: {}, max age: {}) for {}",
        table_metadata.tracked_files_limit.load(),
        table_metadata.tracked_files_ttl_sec.load(),
        get_nodes_str());

    static constexpr size_t keeper_multi_batch_size = 100;
    Coordination::Requests remove_requests;
    Coordination::Responses remove_responses;
    remove_requests.reserve(keeper_multi_batch_size);
    remove_responses.reserve(keeper_multi_batch_size);

    size_t nodes_to_remove = check_nodes_limit && nodes_limit_exceeded
        ? nodes.size() - table_metadata.tracked_files_limit
        : 0;

    const auto remove_nodes = [&](bool node_limit)
    {
        zk_retries.retryLoop([&]
        {
            code = getZooKeeper()->tryMulti(remove_requests, remove_responses);
        });

        if (code == Coordination::Error::ZOK)
        {
            if (node_limit)
                nodes_to_remove -= remove_requests.size();
        }
        else
        {
            for (size_t i = 0; i < remove_requests.size(); ++i)
            {
                if (remove_responses[i]->error == Coordination::Error::ZOK)
                {
                    if (node_limit)
                        --nodes_to_remove;
                }
                else if (remove_responses[i]->error == Coordination::Error::ZRUNTIMEINCONSISTENCY)
                {
                    /// requests with ZRUNTIMEINCONSISTENCY were not processed because the multi request was aborted before
                    /// so we try removing it again without multi requests
                    zk_retries.resetFailures();
                    zk_retries.retryLoop([&]
                    {
                        code = getZooKeeper()->tryRemove(remove_requests[i]->getPath());
                    });
                    if (code == Coordination::Error::ZOK)
                    {
                        if (node_limit)
                            --nodes_to_remove;
                    }
                    else
                    {
                        LOG_ERROR(log, "Failed to remove a node `{}` (code: {})", remove_requests[i]->getPath(), code);
                    }
                }
                else
                {
                    LOG_ERROR(log, "Failed to remove a node `{}` (code: {})", remove_requests[i]->getPath(), remove_responses[i]->error);
                }
            }
        }

        remove_requests.clear();
    };

    for (const auto & node : sorted_nodes)
    {
        if (nodes_to_remove)
        {
            LOG_TRACE(log, "Removing node at path {} ({}) because max files limit is reached",
                     node.metadata.file_path, node.zk_path);

            local_file_statuses.remove(getMetadataCacheKey(node.metadata.file_path));
            remove_requests.push_back(zkutil::makeRemoveRequest(node.zk_path, -1));
            /// we either reach max multi batch size OR we already added maximum amount of nodes we want to delete based on the node limit
            if (remove_requests.size() == keeper_multi_batch_size || remove_requests.size() == nodes_to_remove)
                remove_nodes(/*node_limit=*/true);
        }
        else if (check_nodes_ttl)
        {
            UInt64 node_age = getCurrentTime() - node.metadata.last_processed_timestamp;
            if (node_age >= table_metadata.tracked_files_ttl_sec)
            {
                LOG_TRACE(log, "Removing node at path {} ({}) because file ttl is reached",
                        node.metadata.file_path, node.zk_path);

                local_file_statuses.remove(getMetadataCacheKey(node.metadata.file_path));
                remove_requests.push_back(zkutil::makeRemoveRequest(node.zk_path, -1));
                if (remove_requests.size() == keeper_multi_batch_size)
                    remove_nodes(/*node_limit=*/false);
            }
            else if (!nodes_to_remove)
            {
                /// Nodes limit satisfied.
                /// Nodes ttl satisfied as well as if current node is under tll, then all remaining as well
                /// (because we are iterating in timestamp ascending order).
                break;
            }
        }
        else
        {
            /// Nodes limit and ttl are satisfied.
            break;
        }
    }

    if (!remove_requests.empty())
        remove_nodes(/*node_limit=*/false);
}

void ObjectStorageQueueMetadata::updateSettings(const SettingsChanges & changes)
{
    for (const auto & change : changes)
    {
        if (change.name == "cleanup_interval_min_ms")
            cleanup_interval_min_ms = change.value.safeGet<UInt64>();
        if (change.name == "cleanup_interval_max_ms")
            cleanup_interval_max_ms = change.value.safeGet<UInt64>();
        if (change.name == "use_persistent_processing_nodes")
            use_persistent_processing_nodes = change.value.safeGet<bool>();
        if (change.name == "persistent_processing_node_ttl_seconds")
            persistent_processing_node_ttl_seconds = change.value.safeGet<UInt64>();
        if (change.name == "processing_state_cache_ttl_seconds")
            processing_state_cache_ttl_seconds = change.value.safeGet<UInt64>();
    }
}

NameSet ObjectStorageQueueMetadata::cleanupLockOwners(Int64 keeper_time_ms, const zkutil::ZooKeeper::Ptr & cleanup_session)
{
    auto zk_retries = getKeeperRetriesControl(log);
    const auto owners_path = zkutil::joinZooKeeperPath(zookeeper_path, "owners");

    Strings owner_ids;
    Coordination::Error code = {};
    zk_retries.retryLoop([&]
    {
        code = getCleanupZooKeeper(cleanup_session)->tryGetChildren(owners_path, owner_ids);
    });
    if (code == Coordination::Error::ZNONODE)
        return {};
    if (code != Coordination::Error::ZOK)
        throw zkutil::KeeperException::fromPath(code, owners_path);

    /// Zero means that batching is disabled.
    const size_t batch_size = keeper_multiread_batch_size ? keeper_multiread_batch_size : owner_ids.size();

    NameSet alive_owners;
    for (size_t batch_begin = 0; batch_begin < owner_ids.size(); batch_begin += batch_size)
    {
        const size_t batch_end = std::min(owner_ids.size(), batch_begin + batch_size);
        Strings owner_paths;
        for (size_t i = batch_begin; i < batch_end; ++i)
            owner_paths.push_back(zkutil::joinZooKeeperPath(owners_path, owner_ids[i]));

        zkutil::ZooKeeper::MultiTryGetResponse responses;
        zk_retries.resetFailures();
        zk_retries.retryLoop([&]
        {
            responses = getCleanupZooKeeper(cleanup_session)->tryGet(owner_paths);
        });

        for (size_t i = 0; i < responses.size(); ++i)
        {
            const auto & owner_id = owner_ids[batch_begin + i];
            const auto & owner_path = owner_paths[i];
            const auto & response = responses[i];

            if (response.error == Coordination::Error::ZNONODE)
                continue;
            if (response.error != Coordination::Error::ZOK)
                throw zkutil::KeeperException::fromPath(response.error, owner_path);

            /// An owner is judged by the timeout which it declared itself,
            /// so that servers with different settings agree.
            const auto timeout_seconds = getTimeoutSecondsFromLockOwner(response.data);
            const bool is_silent = timeout_seconds
                && response.stat.mtime + static_cast<Int64>(timeout_seconds) * 1000 < keeper_time_ms;
            if (!is_silent)
            {
                alive_owners.insert(owner_id);
                continue;
            }

            if (!canRemoveSilentLockOwner(timeout_seconds))
            {
                LOG_TRACE(
                    log, "Keeping silent lock owner {}: this server did not reach keeper for its whole timeout yet ({} seconds)",
                    owner_id, timeout_seconds);
                alive_owners.insert(owner_id);
                continue;
            }

            /// The version check keeps an owner which updated its node after it was read.
            zk_retries.resetFailures();
            zk_retries.retryLoop([&]
            {
                code = getCleanupZooKeeper(cleanup_session)->tryRemove(owner_path, response.stat.version);
            });

            if (code == Coordination::Error::ZBADVERSION)
            {
                alive_owners.insert(owner_id);
            }
            else if (code == Coordination::Error::ZOK || code == Coordination::Error::ZNONODE)
            {
                LOG_INFO(
                    log, "Removed lock owner {} as dead: it was not updated for {} seconds (timeout: {} seconds, owner: {})",
                    owner_id, (keeper_time_ms - response.stat.mtime) / 1000, timeout_seconds, response.data);
            }
            else
                throw zkutil::KeeperException::fromPath(code, owner_path);
        }
    }
    return alive_owners;
}

void ObjectStorageQueueMetadata::cleanupPersistentProcessingNodes(
    const std::string & cleanup_lock_path,
    const zkutil::ZooKeeper::Ptr & cleanup_session)
{
    auto zk_retries = getKeeperRetriesControl(log);
    const auto zookeeper_persistent_processing_path = zkutil::joinZooKeeperPath(zookeeper_path, "processing");

    /// Owners are checked before the locks are read. Once an owner is removed, it can
    /// no longer release its locks itself, so a lock which is read after that and
    /// points to a missing owner can be removed only here.
    ///
    /// The current time is taken from keeper, to compare it with the modification
    /// time of an owner node without depending on the local clock: the cleanup lock
    /// was created by keeper a moment ago.
    std::optional<NameSet> alive_lock_owners;
    {
        Coordination::Stat cleanup_lock_stat;
        bool cleanup_lock_exists = false;
        zk_retries.retryLoop([&]
        {
            cleanup_lock_exists = getCleanupZooKeeper(cleanup_session)->exists(cleanup_lock_path, &cleanup_lock_stat);
        });
        if (cleanup_lock_exists)
            alive_lock_owners = cleanupLockOwners(cleanup_lock_stat.ctime, cleanup_session);
    }

    Strings persistent_processing_nodes;

    Coordination::Error code = {};
    zk_retries.resetFailures();
    zk_retries.retryLoop([&]
    {
        code = getCleanupZooKeeper(cleanup_session)->tryGetChildren(zookeeper_persistent_processing_path, persistent_processing_nodes);
    });
    if (code != Coordination::Error::ZOK)
    {
        if (code == Coordination::Error::ZNONODE)
        {
            LOG_TEST(log, "Path {} does not exist", zookeeper_persistent_processing_path);
            return;
        }
        else
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected error: {}", magic_enum::enum_name(code));
    }

    Strings bucket_lock_paths;
    if (useBucketsForProcessing())
    {
        const auto buckets_path = zkutil::joinZooKeeperPath(zookeeper_path, "buckets");
        for (size_t i = 0; i < getBucketsNum(); ++i)
        {
            bucket_lock_paths.push_back(zkutil::joinZooKeeperPath(buckets_path, toString(i), "lock"));
        }
    }

    auto current_time = getCurrentTime();
    struct NodeToRemove
    {
        String path;
        int32_t version;
        /// Set if the node is removed because its owner is dead.
        String dead_lock_owner_id;
    };
    std::vector<NodeToRemove> nodes_to_remove;
    Strings get_batch;
    auto get_paths = [&]
    {
        zkutil::ZooKeeper::MultiTryGetResponse response;
        zk_retries.resetFailures();
        zk_retries.retryLoop([&]
        {
            response = getCleanupZooKeeper(cleanup_session)->tryGet(get_batch);
        });

        for (size_t i = 0; i < response.size(); ++i)
        {
            if (response[i].error == Coordination::Error::ZNONODE)
            {
                LOG_TEST(log, "Failed to fetch node metadata {}", get_batch[i]);
                continue;
            }

            /// A lock of a dead owner is released at once, no matter how old the lock is.
            const auto owner_id_of_lock = getLockOwnerIDFromLock(response[i].data);
            if (!owner_id_of_lock.empty() && alive_lock_owners && !alive_lock_owners->contains(owner_id_of_lock))
            {
                nodes_to_remove.push_back({get_batch[i], response[i].stat.version, owner_id_of_lock});
                continue;
            }

            /// The TTL applies to every other lock: one without an owner (written by an old
            /// version) and one whose owner is alive. It is changeable at runtime, zero disables it.
            const size_t ttl_seconds = persistent_processing_node_ttl_seconds.load();
            LOG_TEST(
                log, "Node: {}, mtime: {}, ttl sec: {}, current time: {}",
                get_batch[i], response[i].stat.mtime, ttl_seconds, current_time);

            if (ttl_seconds && response[i].stat.mtime / 1000 + ttl_seconds < current_time)
                nodes_to_remove.push_back({get_batch[i], response[i].stat.version, {}});
        }
        get_batch.clear();
    };

    for (const auto & node : persistent_processing_nodes)
    {
        get_batch.push_back(zkutil::joinZooKeeperPath(zookeeper_persistent_processing_path, node));
        if (get_batch.size() == keeper_multiread_batch_size)
            get_paths();
    }
    for (const auto & node : bucket_lock_paths)
    {
        get_batch.push_back(node);
        if (get_batch.size() == keeper_multiread_batch_size)
            get_paths();
    }

    if (!get_batch.empty())
        get_paths();

    if (nodes_to_remove.empty())
    {
        if (!persistent_processing_nodes.empty())
            LOG_TRACE(log, "No persistent processing nodes to remove, "
                     "total persistent processing nodes: {}", persistent_processing_nodes.size());
        return;
    }

    /// Locks are removed with one attempt and without fault injection: a retry is not safe
    /// even on the same session, because the lock can be taken again with the same version.
    const auto removal_client = std::make_shared<ZooKeeperWithFaultInjection>(cleanup_session);

    size_t removed = 0;
    for (const auto & node_to_remove : nodes_to_remove)
    {
        const auto & node = node_to_remove.path;
        const bool has_dead_owner = !node_to_remove.dead_lock_owner_id.empty();

        LOG_TRACE(log, "Removing stale processing node: {}", node);

        if (!has_dead_owner)
        {
            code = removal_client->tryRemove(node, node_to_remove.version);
        }
        else
        {
            /// The owner could register after the owners were listed and before
            /// the lock was read, so make sure that it does not exist.
            Coordination::Requests requests;
            zkutil::addCheckNotExistsRequest(requests, *removal_client, getLockOwnerPath(node_to_remove.dead_lock_owner_id));
            requests.push_back(zkutil::makeRemoveRequest(node, node_to_remove.version));
            Coordination::Responses responses;
            code = removal_client->tryMulti(requests, responses);
        }

        if (code == Coordination::Error::ZOK)
        {
            ++removed;
            if (has_dead_owner)
                LOG_INFO(log, "Released lock {} of dead lock owner {}", node, node_to_remove.dead_lock_owner_id);
        }
        else if (code == Coordination::Error::ZNONODE || code == Coordination::Error::ZBADVERSION)
            LOG_TRACE(log, "Processing node {} was already removed or recreated, skipping", node);
        else if (code == Coordination::Error::ZNODEEXISTS && has_dead_owner)
            LOG_TRACE(log, "Lock owner {} exists, keeping its lock {}", node_to_remove.dead_lock_owner_id, node);
        else
            throw zkutil::KeeperException::fromPath(code, node);
    }

    LOG_DEBUG(log, "Removed {}/{} stale processing nodes", removed, nodes_to_remove.size());
}

}
