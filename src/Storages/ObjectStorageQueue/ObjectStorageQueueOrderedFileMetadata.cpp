#include <base/pathToString.h>
#include <Storages/ObjectStorageQueue/ObjectStorageQueueOrderedFileMetadata.h>
#include <Storages/ObjectStorageQueue/ObjectStorageQueueMetadata.h>
#include <Storages/VirtualColumnUtils.h>
#include <Common/ZooKeeper/ZooKeeperWithFaultInjection.h>
#include <Common/SipHash.h>
#include <Common/ProfileEvents.h>
#include <Common/logger_useful.h>
#include <Interpreters/Context.h>
#include <IO/ReadHelpers.h>
#include <base/arithmeticOverflow.h>
#include <Poco/JSON/Parser.h>
#include <algorithm>
#include <numeric>
#include <set>

#include <boost/algorithm/string/replace.hpp>
#include <fmt/ranges.h>

namespace ProfileEvents
{
    extern const Event ObjectStorageQueueBucketLockLostOwnership;
    extern const Event ObjectStorageQueueBucketLockRefreshes;
}

namespace DB
{
namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int METADATA_MISMATCH;
    extern const int SUPPORT_IS_DISABLED;
    extern const int UNEXPECTED_ZOOKEEPER_ERROR;
}

namespace
{
    std::string getProcessedPathWithBucket(const std::string & zk_path, size_t bucket)
    {
        return zkutil::joinZooKeeperPath(zk_path, "buckets", toString(bucket), "processed");
    }

    std::string getProcessedPathWithoutBucket(const std::string & zk_path)
    {
        return zkutil::joinZooKeeperPath(zk_path, "processed");
    }

    bool useBucketsForProcessing(size_t buckets_num)
    {
        return buckets_num > 1;
    }

    /// Normalize hive part to use as node in zookeeper path
    /// `date=2025-01-01/city=New_Orlean` changes to `date=2025-01-01_city=New__Orlean`
    void normalizeHivePart(std::string & hive_part)
    {
        boost::replace_all(hive_part, "_", "__");
        boost::replace_all(hive_part, "/", "_");
    }

    /// Helper for HIVE mode: return hive part of path
    /// For path `/table/path/date=2026-01-01/city=New_Orlean/data.parquet` returns `date=2026-01-01/city=New_Orlean`
    std::string getHivePart(const std::string & file_path)
    {
        std::string hive_part(VirtualColumnUtils::findHivePartitioningInPath(file_path));
        normalizeHivePart(hive_part);
        return hive_part;
    }

    /// Utility function to extract partition key from file path
    std::string getPartitionKey(
        const std::string & file_path,
        ObjectStorageQueuePartitioningMode partitioning_mode,
        const ObjectStorageQueueFilenameParser * parser)
    {
        switch (partitioning_mode)
        {
            case ObjectStorageQueuePartitioningMode::HIVE:
                return getHivePart(file_path);
            case ObjectStorageQueuePartitioningMode::REGEX: {
                if (parser && parser->isValid())
                {
                    if (auto partition_key = parser->parse(file_path))
                        return *partition_key;
                }
                return "";
            }
            case ObjectStorageQueuePartitioningMode::NONE:
                return "";
        }
    }

    bool hasPartitioningMode(const ObjectStorageQueuePartitioningMode partitioning_mode)
    {
        return partitioning_mode != ObjectStorageQueuePartitioningMode::NONE;
    }

    ObjectStorageQueueOrderedFileMetadata::Bucket getBucketForPathImpl(
        const std::string & path,
        size_t buckets_num,
        ObjectStorageQueueBucketingMode bucketing_mode,
        ObjectStorageQueuePartitioningMode partitioning_mode,
        const ObjectStorageQueueFilenameParser * parser)
    {
        if (!buckets_num)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Buckets number cannot be zero");

        /// Use partition key for bucketing when bucketing_mode is PARTITION
        /// This ensures files from the same partition always go to the same bucket
        if (bucketing_mode == ObjectStorageQueueBucketingMode::PARTITION)
        {
            auto partition_key = getPartitionKey(path, partitioning_mode, parser);
            return sipHash64(partition_key) % buckets_num;
        }

        /// Default hash the full file path
        return sipHash64(path) % buckets_num;
    }

    /// Returns `zk_path/processed` or `zk_path/buckets/<N>/processed`.
    /// Requires `partitioning_mode` and `parser` because when `bucketing_mode == PARTITION`
    /// the bucket index is derived from the partition key rather than the full file path.
    std::string getProcessedBucketPath(
        const std::string & zk_path,
        const std::string & path,
        size_t buckets_num,
        ObjectStorageQueueBucketingMode bucketing_mode,
        ObjectStorageQueuePartitioningMode partitioning_mode,
        const ObjectStorageQueueFilenameParser * parser)
    {
        if (useBucketsForProcessing(buckets_num))
            return getProcessedPathWithBucket(zk_path, getBucketForPathImpl(path, buckets_num, bucketing_mode, partitioning_mode, parser));
        return getProcessedPathWithoutBucket(zk_path);
    }

    /// Returns the full processed pointer path for a file:
    /// `getProcessedBucketPath(...)` in non-partitioned mode, or
    /// `getProcessedBucketPath(...) / <partition_key>` in HIVE/REGEX mode.
    std::string getProcessedPath(
        const std::string & zk_path,
        const std::string & path,
        size_t buckets_num,
        ObjectStorageQueueBucketingMode bucketing_mode,
        ObjectStorageQueuePartitioningMode partitioning_mode,
        const ObjectStorageQueueFilenameParser * parser)
    {
        auto bucket_path = getProcessedBucketPath(zk_path, path, buckets_num, bucketing_mode, partitioning_mode, parser);
        if (hasPartitioningMode(partitioning_mode))
            return zkutil::joinZooKeeperPath(bucket_path, getPartitionKey(path, partitioning_mode, parser));
        return bucket_path;
    }

}

std::string ObjectStorageQueueOrderedFileMetadata::BucketInfo::toString() const
{
    WriteBufferFromOwnString wb;
    wb << "bucket " << bucket << ", ";
    wb << "processor info " << processor_info;
    return wb.str();
}

std::vector<std::string> ObjectStorageQueueOrderedFileMetadata::getLastProcessedPaths(
    const std::string & zk_path_,
    size_t buckets_num_,
    ObjectStorageQueuePartitioningMode partitioning_mode_,
    const std::string & zookeeper_name_,
    LoggerPtr log_)
{
    if (partitioning_mode_ != ObjectStorageQueuePartitioningMode::NONE)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Getting StartAfter does not support partitioning mode {}", magic_enum::enum_name(partitioning_mode_));

    std::vector<std::string> processed_node_paths;
    if (DB::useBucketsForProcessing(buckets_num_))
    {
        processed_node_paths.reserve(buckets_num_);
        for (size_t bucket = 0; bucket < buckets_num_; ++bucket)
            processed_node_paths.push_back(getProcessedPathWithBucket(zk_path_, bucket));
    }
    else
    {
        processed_node_paths.push_back(getProcessedPathWithoutBucket(zk_path_));
    }

    zkutil::ZooKeeper::MultiTryGetResponse responses;
    auto zk_retry = ObjectStorageQueueMetadata::getKeeperRetriesControl(log_);
    zk_retry.retryLoop([&]
    {
        responses = ObjectStorageQueueMetadata::getZooKeeper(log_, zookeeper_name_)->tryGet(processed_node_paths);
    });

    if (responses.size() != processed_node_paths.size())
    {
        throw Exception(ErrorCodes::UNEXPECTED_ZOOKEEPER_ERROR,
            "Unexpected size of Keeper response, expected {}, got {}",
            processed_node_paths.size(), responses.size());
    }

    std::vector<std::string> result;
    result.reserve(processed_node_paths.size());

    for (size_t i = 0; i < responses.size(); ++i)
    {
        if (responses[i].error == Coordination::Error::ZNONODE || responses[i].data.empty())
            continue;

        if (responses[i].error != Coordination::Error::ZOK)
            throw zkutil::KeeperException::fromPath(responses[i].error, processed_node_paths[i]);

        auto metadata = NodeMetadata::fromString(responses[i].data);
        if (!metadata.file_path.empty())
            result.emplace_back(std::move(metadata.file_path));
    }

    return result;
}

ObjectStorageQueueOrderedFileMetadata::BucketHolder::BucketHolder(
    const Bucket & bucket_,
    const std::string & bucket_lock_path_,
    const std::string & processor_info_,
    const std::atomic<size_t> & persistent_processing_node_ttl_seconds_,
    LoggerPtr log_,
    const std::string & zookeeper_name_)
    : bucket_info(std::make_shared<BucketInfo>(BucketInfo{
        .bucket = bucket_,
        .bucket_lock_path = bucket_lock_path_,
        .processor_info = processor_info_,
        .zookeeper_name = zookeeper_name_ }))
    , persistent_processing_node_ttl_seconds(persistent_processing_node_ttl_seconds_)
    , log(log_)
{
#ifdef DEBUG_OR_SANITIZER_BUILD
    ObjectStorageQueueMetadata::getKeeperRetriesControl(log).retryLoop([&]
    {
        chassert(checkBucketOwnership(ObjectStorageQueueMetadata::getZooKeeper(log, bucket_info->zookeeper_name)));
    });
#endif
}

bool ObjectStorageQueueOrderedFileMetadata::BucketHolder::checkBucketOwnership(std::shared_ptr<ZooKeeperWithFaultInjection> zk_client)
{
    auto processor_info = getProcessorInfo(zk_client);
    if (!processor_info.has_value())
        return false;

    LOG_TEST(
        log, "Bucket lock node {} has owner: {}, current owner: {}",
        bucket_info->bucket_lock_path, processor_info.value(), bucket_info->processor_info);

    return processor_info.value() == bucket_info->processor_info;
}

std::optional<std::string> ObjectStorageQueueOrderedFileMetadata::BucketHolder::getProcessorInfo(std::shared_ptr<ZooKeeperWithFaultInjection> zk_client)
{
    std::string data;
    /// No retries, because they must be done on a higher level.
    if (zk_client->tryGet(bucket_info->bucket_lock_path, data))
        return data;
    return std::nullopt;
}

void ObjectStorageQueueOrderedFileMetadata::BucketHolder::refresh()
{
    /// Released holders are removed from the iterator's bucket_holders,
    /// so refresh is not expected to be called on a released holder.
    chassert(!released);
    if (released)
        return;

    bool ownership_lost = false;
    std::optional<std::string> current_owner;
    auto zk_retry = ObjectStorageQueueMetadata::getKeeperRetriesControl(log);
    zk_retry.retryLoop([&]
    {
        auto zk_client = ObjectStorageQueueMetadata::getZooKeeper(log, bucket_info->zookeeper_name);

        Coordination::Stat stat;
        std::string data;
        if (!zk_client->tryGet(bucket_info->bucket_lock_path, data, &stat) || data != bucket_info->processor_info)
        {
            ownership_lost = true;
            if (!data.empty())
                current_owner = data;
            return;
        }

        /// Rewrite the same data to update mtime of the lock node.
        /// Version check protects from updating a lock re-created by another server.
        Coordination::Stat set_stat;
        auto code = zk_client->trySet(bucket_info->bucket_lock_path, data, stat.version, &set_stat);
        if (code == Coordination::Error::ZOK)
        {
            bucket_lock_version = set_stat.version;
            return;
        }
        if (code == Coordination::Error::ZBADVERSION || code == Coordination::Error::ZNONODE)
            ownership_lost = true;
        else
            throw zkutil::KeeperException::fromPath(code, bucket_info->bucket_lock_path);
    });

    if (ownership_lost)
    {
        /// Must never happen: the lock was removed as abandoned by the TTL cleanup and possibly
        /// acquired by another server (`persistent_processing_node_ttl_seconds` too small, or a
        /// bug), which can cause duplicates. released is set to not remove someone else's lock.
        released = true;
        ProfileEvents::increment(ProfileEvents::ObjectStorageQueueBucketLockLostOwnership);
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Lost ownership of bucket lock {} (processor: {}, current owner: {})",
            bucket_info->bucket_lock_path, bucket_info->processor_info, current_owner.value_or("none"));
    }

    ProfileEvents::increment(ProfileEvents::ObjectStorageQueueBucketLockRefreshes);
    LOG_TEST(log, "Refreshed bucket lock {}", bucket_info->bucket_lock_path);
    age_watch.restart();
}

void ObjectStorageQueueOrderedFileMetadata::BucketHolder::release()
{
    if (released)
        return;

    released = true;

    LOG_TEST(log, "Releasing bucket {}", bucket_info->bucket);

    Coordination::Error code = {};
    bool ownership_lost = false;
    auto zk_retry = ObjectStorageQueueMetadata::getKeeperRetriesControl(log);
    zk_retry.retryLoop([&]
    {
        auto zk_client = ObjectStorageQueueMetadata::getZooKeeper(log, bucket_info->zookeeper_name);

        if (zk_retry.isRetry() && !checkBucketOwnership(zk_client))
        {
            /// We could have failed "after operation": the node was removed without
            /// confirmation and could be re-created by another server since then.
            LOG_TEST(log, "Will not remove bucket lock node, ownership changed");
            code = Coordination::Error::ZOK;
            return;
        }
        /// A lock not refreshed for longer than the TTL could have been removed by the
        /// cleanup and re-created by another server colliding on the version (e.g. both
        /// at the creation version 0), so the version check alone cannot prove ownership.
        const size_t ttl_seconds = persistent_processing_node_ttl_seconds.load();
        if (ttl_seconds
            && age_watch.elapsedSeconds() >= static_cast<double>(ttl_seconds)
            && !checkBucketOwnership(zk_client))
        {
            ownership_lost = true;
            return;
        }
        /// The version check below protects from removing a lock re-created by
        /// another server; on the first attempt also assert ownership in debug builds.
        chassert(zk_retry.isRetry() || checkBucketOwnership(zk_client));
        code = zk_client->tryRemove(bucket_info->bucket_lock_path, bucket_lock_version);
        if (code == Coordination::Error::ZBADVERSION)
        {
            /// The version is stale if a refresh succeeded without confirmation.
            /// Re-read to distinguish that from a lock re-created by another server.
            Coordination::Stat stat;
            std::string data;
            if (zk_client->tryGet(bucket_info->bucket_lock_path, data, &stat)
                && data == bucket_info->processor_info)
            {
                bucket_lock_version = stat.version;
                code = zk_client->tryRemove(bucket_info->bucket_lock_path, bucket_lock_version);
            }
        }
    });

    if (!ownership_lost && code == Coordination::Error::ZOK)
    {
        LOG_TEST(log, "Released bucket {}", bucket_info->bucket);
        return;
    }
    else if (!ownership_lost && zk_retry.isRetry() && code == Coordination::Error::ZNONODE)
    {
        LOG_TEST(log, "Released bucket {} (has zk session loss)", bucket_info->bucket);
        return;
    }
    else if (ownership_lost || code == Coordination::Error::ZNONODE || code == Coordination::Error::ZBADVERSION)
    {
        ProfileEvents::increment(ProfileEvents::ObjectStorageQueueBucketLockLostOwnership);
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Lost ownership of bucket lock {} detected during release (processor: {}, error: {})",
            bucket_info->bucket_lock_path, bucket_info->processor_info,
            ownership_lost ? "ownership check failed" : Coordination::errorMessage(code));
    }

    throw zkutil::KeeperException::fromPath(code, bucket_info->bucket_lock_path);
}

ObjectStorageQueueOrderedFileMetadata::BucketHolder::~BucketHolder()
{
    if (!released)
        LOG_TEST(log, "Releasing bucket ({}) holder in destructor", bucket_info->bucket);

    auto component_guard = Coordination::setCurrentComponent("ObjectStorageQueueOrderedFileMetadata::~BucketHolder");
    try
    {
        release();
    }
    catch (...)
    {
        tryLogCurrentException(__PRETTY_FUNCTION__);
    }
}

ObjectStorageQueueOrderedFileMetadata::ObjectStorageQueueOrderedFileMetadata(
    const std::string & zk_path_,
    const std::string & path_,
    FileStatusPtr file_status_,
    BucketInfoPtr bucket_info_,
    size_t buckets_num_,
    size_t max_loading_retries_,
    std::atomic<size_t> & metadata_ref_count_,
    bool use_persistent_processing_nodes_,
    const std::atomic<size_t> & processing_state_cache_ttl_seconds_,
    const std::string & zookeeper_name_,
    ObjectStorageQueueBucketingMode bucketing_mode_,
    ObjectStorageQueuePartitioningMode partitioning_mode_,
    const ObjectStorageQueueFilenameParser * parser_,
    LoggerPtr log_)
    : ObjectStorageQueueIFileMetadata(
        path_,
        zookeeper_name_,
        /* processing_node_path */zkutil::joinZooKeeperPath(zk_path_, "processing", getNodeName(path_)),
        /* processed_node_path */getProcessedPath(zk_path_, path_, buckets_num_, bucketing_mode_, partitioning_mode_, parser_),
        /* failed_node_path */zkutil::joinZooKeeperPath(zk_path_, "failed", getNodeName(path_)),
        file_status_,
        max_loading_retries_,
        metadata_ref_count_,
        use_persistent_processing_nodes_,
        processing_state_cache_ttl_seconds_,
        log_)
    , buckets_num(buckets_num_)
    , zk_path(zk_path_)
    , bucket_info(bucket_info_)
    , partitioning_mode(partitioning_mode_)
    , parser(parser_)
    , processed_bucket_path(getProcessedBucketPath(zk_path_, path_, buckets_num_, bucketing_mode_, partitioning_mode_, parser_))
{
    chassert(hasPartitioningMode(partitioning_mode) || processed_bucket_path == processed_node_path);

    LOG_TEST(log, "Path: {}, node_name: {}, max_loading_retries: {}, "
             "processed_path: {}, processing_path: {}, failed_path: {}, partitioning_mode: {}",
             path, node_name, max_loading_retries,
             processed_node_path, processing_node_path, failed_node_path, magic_enum::enum_name(partitioning_mode));
}

bool ObjectStorageQueueOrderedFileMetadata::useBucketsForProcessing() const
{
    return DB::useBucketsForProcessing(buckets_num);
}

ObjectStorageQueueIFileMetadata::PathState ObjectStorageQueueOrderedFileMetadata::getPathState(
    std::string & failure_message) const
{
    auto state = getProcessingStateFromKeeper(/*check_failed=*/true, log);
    if (state.is_failed)
    {
        failure_message = state.failure_message;
        return PathState::Failed;
    }
    if (state.is_processed)
        return PathState::Processed;
    return PathState::Unknown;
}

std::vector<std::string> ObjectStorageQueueOrderedFileMetadata::getMetadataPaths(size_t buckets_num)
{
    if (DB::useBucketsForProcessing(buckets_num))
    {
        std::vector<std::string> paths{"buckets", "failed", "processing", "persistent_processing"};
        for (size_t i = 0; i < buckets_num; ++i)
            paths.push_back("buckets/" + toString(i));
        return paths;
    }
    /// We do not return "processed" node here,
    /// because we do not want it to be created in advance.
    return {"failed", "processing", "persistent_processing"};
}

bool ObjectStorageQueueOrderedFileMetadata::getMaxProcessedNode(
    NodeMetadata & result,
    Coordination::Stat * stat,
    const std::string & processed_node_path_,
    LoggerPtr log_,
    const std::string & zookeeper_name_)
{
    std::string data;
    bool processed_node_exists = false;
    ObjectStorageQueueMetadata::getKeeperRetriesControl(log_).retryLoop([&]
    {
        processed_node_exists = ObjectStorageQueueMetadata::getZooKeeper(log_, zookeeper_name_)->tryGet(processed_node_path_, data, stat);
    });
    if (processed_node_exists)
    {
        if (!data.empty())
            result = NodeMetadata::fromString(data);
        return true;
    }
    return false;
}

ObjectStorageQueueOrderedFileMetadata::ProcessingStateFromKeeper
ObjectStorageQueueOrderedFileMetadata::getProcessingStateFromKeeper(
    bool check_failed,
    LoggerPtr log_) const
{
    /// Pass processed_node_path as the partition child only when it differs from processed_bucket_path,
    /// i.e. when partitioning is active and the partition key is non-empty (REGEX may produce no key).
    return getProcessingStateFromKeeper(
        processed_bucket_path,
        path,
        processed_node_path != processed_bucket_path
            ? std::optional<std::string>(processed_node_path)
            : std::nullopt,
        check_failed ? std::optional<std::string>(failed_node_path) : std::nullopt,
        log_,
        zookeeper_name);
}

ObjectStorageQueueOrderedFileMetadata::ProcessingStateFromKeeper
ObjectStorageQueueOrderedFileMetadata::getProcessingStateFromKeeper(
    const std::string & processed_bucket_path,
    const std::string & file_path,
    std::optional<std::string> partition_node_path,
    std::optional<std::string> failed_node_path_,
    LoggerPtr log_,
    const std::string & zookeeper_name_)
{
    /// Bucket-level processed pointer: `prefix/processed` or `prefix/buckets/<bucket_id>/processed`.
    std::vector<std::string> paths = {processed_bucket_path};

    /// Failed path has format `prefix/failed/{node_id}`
    if (failed_node_path_.has_value())
        paths.push_back(*failed_node_path_);

    size_t partition_index = paths.size();

    /// Partition child node path: `processed_bucket_path/<partition_key>`
    if (partition_node_path.has_value())
        paths.push_back(*partition_node_path);

    zkutil::ZooKeeper::MultiTryGetResponse responses;
    auto zk_retry = ObjectStorageQueueMetadata::getKeeperRetriesControl(log_);
    zk_retry.retryLoop([&]
    {
        responses = ObjectStorageQueueMetadata::getZooKeeper(log_, zookeeper_name_)->tryGet(paths);
    });

    auto check_code = [](auto code, auto path)
    {
        if (!(code == Coordination::Error::ZOK || code == Coordination::Error::ZNONODE))
            throw zkutil::KeeperException::fromPath(code, path);
    };

    if (responses.size() != paths.size())
    {
        throw Exception(ErrorCodes::UNEXPECTED_ZOOKEEPER_ERROR,
            "Unexpected size of Keeper response, expected {}, got {}",
            paths.size(), responses.size());
    }

    for (size_t i = 0; i < responses.size(); ++i)
        check_code(responses[i].error, paths[i]);

    bool is_failed = failed_node_path_.has_value() ? responses[1].error == Coordination::Error::ZOK : false;

    if (responses[0].data.empty())
    {
        ProcessingStateFromKeeper state(is_failed);
        if (is_failed && !responses[1].data.empty())
            state.failure_message = NodeMetadata::fromString(responses[1].data).last_exception;
        return state;
    }

    NodeMetadata result = NodeMetadata::fromString(responses[0].data);
    std::string last_processed_path;
    if (partition_node_path.has_value())
        last_processed_path = responses[partition_index].data;
    else
        last_processed_path = result.file_path;

    ProcessingStateFromKeeper state(file_path, last_processed_path, is_failed);
    state.processed_bucket_version = responses[0].stat.version;
    if (is_failed && !responses[1].data.empty())
        state.failure_message = NodeMetadata::fromString(responses[1].data).last_exception;
    return state;
}


ObjectStorageQueueOrderedFileMetadata::ProcessingStateFromKeeper::ProcessingStateFromKeeper(
    const std::string & path,
    const std::string & last_processed_path_,
    bool is_failed_)
    : last_processed_path(last_processed_path_)
    , is_failed(is_failed_)
    , is_processed(path.empty() || last_processed_path_.empty() ? false : path <= last_processed_path_)
{
}

bool ObjectStorageQueueOrderedFileMetadata::getMaxProcessedFilesByPartition(
    std::unordered_map<std::string, std::string> & last_processed_path_per_partition,
    const std::string & processed_node_path_,
    LoggerPtr log_,
    const std::string & zookeeper_name_)
{
    Strings partitions;
    Coordination::Error code = {};
    auto zk_retry = ObjectStorageQueueMetadata::getKeeperRetriesControl(log_);
    zk_retry.retryLoop([&]
    {
        code = ObjectStorageQueueMetadata::getZooKeeper(log_, zookeeper_name_)->tryGetChildren(processed_node_path_, partitions);
    });

    if (code == Coordination::Error::ZNONODE)
        return false;
    else if (code != Coordination::Error::ZOK)
        throw zkutil::KeeperException::fromPath(code, processed_node_path_);

    Strings partition_processed_paths;
    for (const auto & partition : partitions)
        partition_processed_paths.push_back(zkutil::joinZooKeeperPath(processed_node_path_, partition));

    zkutil::ZooKeeper::MultiTryGetResponse responses;

    zk_retry.resetFailures();
    zk_retry.retryLoop([&]
    {
        responses = ObjectStorageQueueMetadata::getZooKeeper(log_, zookeeper_name_)->tryGet(partition_processed_paths);
    });

    if (responses.size() != partitions.size())
    {
        throw Exception(
            ErrorCodes::UNEXPECTED_ZOOKEEPER_ERROR,
            "Unexpected size of Keeper response, expected {}, got {}",
            partitions.size(), responses.size());
    }

    for (size_t i = 0; i < partitions.size(); ++i)
    {
        if (responses[i].error == Coordination::Error::ZOK)
        {
            last_processed_path_per_partition[partitions[i]] = responses[i].data;
        }
        else if (responses[i].error != Coordination::Error::ZNONODE)
            throw zkutil::KeeperException::fromPath(responses[i].error, partition_processed_paths[i]);
    }
    return true;
}

ObjectStorageQueueOrderedFileMetadata::Bucket
ObjectStorageQueueOrderedFileMetadata::getBucketForPath(
    const std::string & path_,
    size_t buckets_num,
    ObjectStorageQueueBucketingMode bucketing_mode,
    ObjectStorageQueuePartitioningMode partitioning_mode,
    const ObjectStorageQueueFilenameParser * parser)
{
    return getBucketForPathImpl(path_, buckets_num, bucketing_mode, partitioning_mode, parser);
}

ObjectStorageQueueOrderedFileMetadata::BucketHolderPtr ObjectStorageQueueOrderedFileMetadata::tryAcquireBucket(
    const std::string & zk_path,
    const Bucket & bucket,
    bool /*use_persistent_processing_nodes_*/,
    const std::atomic<size_t> & persistent_processing_node_ttl_seconds_,
    const std::string & zookeeper_name_,
    LoggerPtr log_)
{
    auto zk_retry = ObjectStorageQueueMetadata::getKeeperRetriesControl(log_);
    const auto bucket_path = zkutil::joinZooKeeperPath(zk_path, "buckets", toString(bucket));

#ifdef DEBUG_OR_SANITIZER_BUILD
    bool bucket_exists = false;
    zk_retry.retryLoop([&]
    {
        bucket_exists = ObjectStorageQueueMetadata::getZooKeeper(log_, zookeeper_name_)->exists(bucket_path);
    });
    chassert(bucket_exists);
#endif

    const auto bucket_lock_path = zkutil::joinZooKeeperPath(bucket_path, "lock");
    const auto processor_info = getProcessorInfo(generateProcessingID());

    Coordination::Error code = {};
    zk_retry.resetFailures();
    zk_retry.retryLoop([&]
    {
        auto zk_client = ObjectStorageQueueMetadata::getZooKeeper(log_, zookeeper_name_);
        std::string data;
        /// If it is a retry, we could have failed after actually successfully executing the request.
        /// So here we check if we succeeded by checking `processor_info` of the processing node.
        if (zk_retry.isRetry() && zk_client->tryGet(bucket_lock_path, data))
        {
            chassert(!data.empty());
            if (data == processor_info)
            {
                LOG_TRACE(log_, "Considering operation as succeeded");
                code = Coordination::Error::ZOK;
                return;
            }
        }
        code = zk_client->tryCreate(bucket_lock_path, processor_info, zkutil::CreateMode::Persistent);
    });

    if (code == Coordination::Error::ZOK)
    {
        LOG_TEST(log_, "Processor {} acquired bucket {} for processing", processor_info, bucket);

        return std::make_shared<BucketHolder>(
            bucket,
            bucket_lock_path,
            processor_info,
            persistent_processing_node_ttl_seconds_,
            log_,
            zookeeper_name_);
    }

    if (code == Coordination::Error::ZNODEEXISTS)
        return nullptr;

    throw Exception(ErrorCodes::LOGICAL_ERROR, "Failed to set file processing, error: {}", code);
}

std::pair<bool, ObjectStorageQueueIFileMetadata::FileStatus::State> ObjectStorageQueueOrderedFileMetadata::setProcessingImpl()
{
    auto zk_client = ObjectStorageQueueMetadata::getZooKeeper(log, zookeeper_name);
    auto zk_retry = ObjectStorageQueueMetadata::getKeeperRetriesControl(log);

    processor_info = getProcessorInfo(generateProcessingID());

    const size_t max_num_tries = 100;
    Coordination::Error code = {};
    std::string failed_path;
    for (size_t i = 0; i < max_num_tries; ++i)
    {
        auto state = getProcessingStateFromKeeper(/* check_failed */true, log);

        if (state.is_failed)
        {
            LOG_TEST(log, "File {} is Failed, path {}", path, failed_node_path);
            return {false, FileStatus::State::Failed};
        }

        LOG_TEST(log, "Current max processed file is: {}. Processed node path is: {}",
                 state.last_processed_path.has_value() ? *state.last_processed_path : "",
                 processed_node_path);

        if (state.is_processed)
            return {false, FileStatus::State::Processed};

        Coordination::Requests requests;

        /// 1. check failed node does not exist
        /// 2. create processing node
        /// 3. check max processed path is still the same

        const auto failed_path_doesnt_exist_idx = 0;
        zkutil::addCheckNotExistsRequest(requests, *zk_client, failed_node_path);

        const auto create_processing_path_idx = requests.size();
        requests.push_back(
            zkutil::makeCreateRequest(
                processing_node_path,
                processor_info,
                use_persistent_processing_nodes ? zkutil::CreateMode::Persistent : zkutil::CreateMode::Ephemeral));

        const auto check_max_processed_path_begin = requests.size();
        if (state.processed_bucket_version.has_value())
            requests.push_back(zkutil::makeCheckRequest(processed_bucket_path, *state.processed_bucket_version));
        else
            zkutil::addCheckNotExistsRequest(requests, *zk_client, processed_bucket_path);
        const auto check_max_processed_path_end = requests.size();

        Coordination::Responses responses;
        zk_retry.resetFailures();
        zk_retry.retryLoop([&]
        {
            auto zk = ObjectStorageQueueMetadata::getZooKeeper(log, zookeeper_name);
            /// If it is a retry, we could have failed after actually successfully executing the request.
            /// So here we check if we succeeded by checking `processor_info` of the processing node.
            if (zk_retry.isRetry())
            {
                std::string data;
                if (zk->tryGet(processing_node_path, data))
                {
                    chassert(!data.empty());
                    if (data == processor_info)
                    {
                        LOG_TRACE(log, "Considering operation as succeeded");
                        code = Coordination::Error::ZOK;
                        chassert(!zk->tryGet(failed_node_path, data));
                        return;
                    }
                }
            }
            code = zk->tryMulti(requests, responses);
        });

        if (code == Coordination::Error::ZOK)
            return {true, FileStatus::State::None};

        auto has_request_failed = [&](size_t request_index) { return responses[request_index]->error != Coordination::Error::ZOK; };

        auto failed_idx = zkutil::getFailedOpIndex(code, responses);
        failed_path = requests[failed_idx]->getPath();
        LOG_DEBUG(log, "Code: {}, failed idx: {}, failed path: {}", code, failed_idx, failed_path);

        if (has_request_failed(failed_path_doesnt_exist_idx))
            return {false, FileStatus::State::Failed};

        if (has_request_failed(create_processing_path_idx))
            return {false, FileStatus::State::Processing};

        if (failed_idx >= check_max_processed_path_begin && failed_idx < check_max_processed_path_end)
        {
            LOG_TEST(log, "Version of max processed file changed: {}. Will retry for file `{}`", code, path);
            continue;
        }

        /// most likely the processing node id path node was removed or created so let's try again
        LOG_DEBUG(
            log, "Retrying setProcessing because processing node id path is "
            "unexpectedly missing or was not created (error code: {})", code);
    }

    LOG_WARNING(
        log, "Failed to set file processing within {} retries, last error {} for path {}",
        max_num_tries, code, failed_path);

    chassert(false); /// Catch in CI.
    return {false, FileStatus::State::None};
}

void ObjectStorageQueueOrderedFileMetadata::prepareProcessedAtStartRequests(Coordination::Requests & requests)
{
    if (useBucketsForProcessing())
    {
        for (size_t i = 0; i < buckets_num; ++i)
        {
            auto path = getProcessedPathWithBucket(zk_path, i);
            doPrepareProcessedRequests(requests, path, /* ignore_if_exists */true);
        }
    }
    else
    {
        doPrepareProcessedRequests(requests, processed_bucket_path, /* ignore_if_exists */true);
    }
}

void ObjectStorageQueueOrderedFileMetadata::doPrepareProcessedRequests(
    Coordination::Requests & requests,
    const std::string & processed_node_path_,
    bool ignore_if_exists,
    LastProcessedFileInfoMapPtr created_nodes)
{
    auto state = getProcessingStateFromKeeper(/* check_failed */false, log);

    if (state.last_processed_path.has_value())
    {
        if (state.is_processed)
        {
            LOG_TRACE(
                log, "File {} is already processed, current max processed file: {}",
                path, *state.last_processed_path);

            if (ignore_if_exists)
                return;

            throw Exception(
                ErrorCodes::LOGICAL_ERROR,
                "File ({}) is already processed, while expected it not to be (path: {})",
                path, processed_node_path_);
        }

        LOG_TEST(
            log, "Current max processed file is: {}. Path {} hasn't been processed yet",
            state.last_processed_path.value(), path);
    }

    Coordination::RequestPtr request;
    if (state.processed_bucket_version.has_value())
        request = zkutil::makeSetRequest(processed_node_path_, node_metadata.toString(), *state.processed_bucket_version);
    else
        request = zkutil::makeCreateRequest(processed_node_path_, node_metadata.toString(), zkutil::CreateMode::Persistent);

    if (created_nodes)
    {
        if (auto it = created_nodes->find(processed_node_path_); it != created_nodes->end())
        {
            if (it->second.file_path < path)
            {
                /// Node was added in requests before, which is possible if processing_threads_num > 1
                LOG_TEST(
                    log, "Path {} was already created in this request pack, overridden with {}",
                    processed_node_path_, path);

                it->second.file_path = path;
                requests[it->second.index] = std::move(request);
            }
        }
        else
        {
            created_nodes->emplace(
                processed_node_path_,
                LastProcessedFileInfo({/* last_processed_path */path, /* request_index */requests.size()}));

            LOG_TEST(
                log, "Adding {} request for path {} (processed_node_path: {})",
                state.last_processed_path.has_value() ? "SET" : "CREATE",
                path, processed_node_path_);

            requests.push_back(std::move(request));
        }
    }
    else
    {
        LOG_TEST(
            log, "Adding {} request for path {} (processed_node_path: {})",
            state.last_processed_path.has_value() ? "SET" : "CREATE",
            path, processed_node_path_);

        requests.push_back(std::move(request));
    }

    if (created_processing_node)
        requests.push_back(zkutil::makeRemoveRequest(processing_node_path, -1));
}

void ObjectStorageQueueOrderedFileMetadata::prepareProcessedRequestsImpl(
    Coordination::Requests & requests,
    LastProcessedFileInfoMapPtr created_nodes)
{
    chassert(created_processing_node);
    doPrepareProcessedRequests(requests, processed_bucket_path, /* ignore_if_exists */false, created_nodes);
}

void ObjectStorageQueueOrderedFileMetadata::preparePartitionProcessedMap(PartitionLastProcessedFileInfoMap & last_processed_file_per_partition)
{
    if (!hasPartitioningMode(partitioning_mode))
        return;

    /// In REGEX mode the regex might not match; skip partition tracking in that case.
    const auto partition_key = getPartitionKey(path, partitioning_mode, parser);
    if (partition_key.empty())
    {
        LOG_TEST(log, "Partition key is empty for '{}', skipping per-partition tracking", path);
        return;
    }
    /// processed_node_path already contains the partition suffix (= processed_bucket_path / partition_key).
    const auto & partition_processed_path = processed_node_path;

    if (auto it = last_processed_file_per_partition.find(partition_processed_path);
        it != last_processed_file_per_partition.end())
    {
        auto & last_processed_path = it->second.file_path;
        if (last_processed_path < node_metadata.file_path)
            last_processed_path = node_metadata.file_path;
    }
    else
    {
        auto zk_retry = ObjectStorageQueueMetadata::getKeeperRetriesControl(log);
        zk_retry.retryLoop([&]
        {
            bool processed_path_exists = ObjectStorageQueueMetadata::getZooKeeper(log, zookeeper_name)->exists(partition_processed_path);
            last_processed_file_per_partition.emplace(
                partition_processed_path,
                PartitionLastProcessedFileInfo({
                    processed_path_exists,
                    /* last_processed_path */node_metadata.file_path}));
        });
    }
}

void ObjectStorageQueueOrderedFileMetadata::migrateToBuckets(
    const std::string & zk_path,
    size_t value,
    size_t prev_value,
    const std::string & zookeeper_name_)
{
    const auto log = getLogger("ObjectStorageQueueOrderedFileMetadata");
    auto zk_client = ObjectStorageQueueMetadata::getZooKeeper(log, zookeeper_name_);
    const size_t retries = 1000;
    Coordination::Error code = Coordination::Error::ZOK;

    Coordination::Requests requests;
    Coordination::Responses responses;

    chassert(prev_value == 0 || prev_value == 1);

    if (!DB::useBucketsForProcessing(value))
    {
        LOG_TRACE(log, "New number of buckets is {}, keeping the metadata structure without buckets", value);
        return;
    }

    const std::string buckets_path = zkutil::joinZooKeeperPath(zk_path, "buckets");
    const std::string table_metadata_path = zkutil::joinZooKeeperPath(zk_path, "metadata");

    for (size_t try_num = 0; try_num <= retries; ++try_num)
    {
        requests.clear();

        /// The table metadata gets the new number of buckets only after a migration. Before it, bucket 0 may hold
        /// the pointer of the whole queue, put there by older versions for `buckets = 1`.
        Coordination::Stat table_metadata_stat;
        const auto table_metadata = ObjectStorageQueueTableMetadata::parse(zk_client->get(table_metadata_path, &table_metadata_stat));
        const bool use_legacy_bucket_0 = prev_value == 1 && !DB::useBucketsForProcessing(table_metadata.getBucketsNum());

        std::vector<std::string> missing_bucket_paths;
        if (!zk_client->exists(buckets_path))
            missing_bucket_paths.push_back(buckets_path);
        for (size_t i = 0; i < value; ++i)
        {
            const std::string bucket_path = zkutil::joinZooKeeperPath(buckets_path, toString(i));
            if (!zk_client->exists(bucket_path))
                missing_bucket_paths.push_back(bucket_path);
        }

        std::vector<std::string> candidate_paths{getProcessedPathWithoutBucket(zk_path)};
        if (use_legacy_bucket_0)
            candidate_paths.push_back(getProcessedPathWithBucket(zk_path, 0));

        /// Every file up to the greatest pointer is processed.
        std::vector<std::string> old_processed_paths;
        NodeMetadata processed_node;
        for (const auto & path : candidate_paths)
        {
            NodeMetadata node;
            Coordination::Stat stat;
            if (!ObjectStorageQueueOrderedFileMetadata::getMaxProcessedNode(node, &stat, path, log, zookeeper_name_))
                continue;

            requests.push_back(zkutil::makeRemoveRequest(path, stat.version));
            if (old_processed_paths.empty() || processed_node.file_path < node.file_path)
                processed_node = node;
            old_processed_paths.push_back(path);
        }

        if (old_processed_paths.empty())
        {
            for (const auto & path : missing_bucket_paths)
                zk_client->createIfNotExists(path, "");
            LOG_TRACE(log, "Processed node does not exist at paths {}", fmt::join(candidate_paths, ", "));
            return;
        }

        for (const auto & path : missing_bucket_paths)
            requests.push_back(zkutil::makeCreateRequest(path, "", zkutil::CreateMode::Persistent));

        for (size_t i = 0; i < value; ++i)
        {
            requests.push_back(zkutil::makeCreateRequest(
                                getProcessedPathWithBucket(zk_path, /* bucket */i),
                                processed_node.toString(),
                                zkutil::CreateMode::Persistent));
        }
        requests.push_back(zkutil::makeCheckRequest(table_metadata_path, table_metadata_stat.version));

        responses.clear();
        code = zk_client->tryMulti(requests, responses);
        if (code == Coordination::Error::ZOK)
        {
            LOG_TRACE(log,
                      "Successfully migrated metadata from {} to {} buckets",
                      fmt::join(old_processed_paths, ", "), value);
            return;
        }

        if (Coordination::isHardwareError(code))
        {
            if (try_num < retries)
            {
                LOG_TRACE(log, "Keeper session expired while updating buckets in keeper, will retry");
                zk_client = ObjectStorageQueueMetadata::getZooKeeper(log, zookeeper_name_);
                continue;
            }
            else
                throw zkutil::KeeperMultiException(code, requests, responses);
        }

        const auto failed_idx = zkutil::getFailedOpIndex(code, responses);
        if (failed_idx < old_processed_paths.size())
        {
            if (code == Coordination::Error::ZNONODE)
            {
                LOG_TRACE(log,
                          "Old processed node no longer exists, "
                          "metadata must have been migrated concurrently by another replica, will recheck");
                continue;
            }

            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                            "Cannot change old metadata structure, "
                            "because someone is modifying it concurrently");
        }

        if (code == Coordination::Error::ZNODEEXISTS
            && failed_idx < old_processed_paths.size() + missing_bucket_paths.size())
        {
            LOG_TRACE(log, "Bucket node {} was created concurrently by another replica, will recheck",
                      requests[failed_idx]->getPath());
            continue;
        }

        if (failed_idx == requests.size() - 1)
        {
            LOG_TRACE(log, "Table metadata was changed concurrently, will recheck");
            continue;
        }

        if (code == Coordination::Error::ZNODEEXISTS)
        {
            LOG_TRACE(log,
                      "Bucket node already exists, "
                      "metadata must have been migrated concurrently by another replica");
            return;
        }

        throw Exception(ErrorCodes::LOGICAL_ERROR,
                        "Unexpected error: {} (failed request id: {}, path: {})",
                        code, failed_idx, requests[failed_idx]->getPath());
    }

    throw zkutil::KeeperMultiException(code, requests, responses);
}

bool ObjectStorageQueueOrderedFileMetadata::migrateFromProcessingIds(
    const std::shared_ptr<ZooKeeperWithFaultInjection> & zk_client,
    const std::string & zk_path,
    size_t buckets_num,
    const std::string & table_metadata_str,
    int32_t table_metadata_version,
    std::optional<size_t> shards_num_from_definition,
    bool strict,
    const std::string & zookeeper_name_,
    LoggerPtr log_)
{
    const bool use_buckets = DB::useBucketsForProcessing(buckets_num);
    if (use_buckets && zk_client->exists(zkutil::joinZooKeeperPath(zk_path, "buckets")))
        return true;

    /// `processed` holds the pointer of the whole queue, or nothing and the pointers of the processing ids as children.
    const std::string processed_path = getProcessedPathWithoutBucket(zk_path);
    std::string processed_data;
    Coordination::Stat processed_stat;
    const bool processed_exists = zk_client->tryGet(processed_path, processed_data, &processed_stat);
    if (!use_buckets && (!processed_exists || !processed_data.empty()))
        return true;

    Strings children;
    zk_client->tryGetChildren(processed_path, children);

    std::vector<UInt64> ids;
    std::vector<std::string> id_paths;
    for (const auto & child : children)
    {
        UInt64 id = 0;
        if (tryParse(id, child) && toString(id) == child)
        {
            ids.push_back(id);
            id_paths.push_back(zkutil::joinZooKeeperPath(processed_path, child));
        }
    }

    if (ids.empty())
    {
        /// One pointer of the whole queue, the same for every bucket.
        if (!processed_data.empty())
        {
            migrateToBuckets(zk_path, buckets_num, /* prev_value */ 0, zookeeper_name_);
            return true;
        }
        /// Nothing is processed yet. With buckets the bucket nodes are created and the empty `processed` stays: a
        /// server of a version before 24.6 creates the pointers of its processing ids in it. With one bucket see below.
    }

    Coordination::Requests requests;
    requests.push_back(zkutil::makeCheckRequest(zkutil::joinZooKeeperPath(zk_path, "metadata"), table_metadata_version));
    if (use_buckets)
    {
        for (const auto & path : getMetadataPaths(buckets_num))
        {
            const auto node_path = zkutil::joinZooKeeperPath(zk_path, path);
            /// `buckets` does not exist, so neither do its children.
            if (path.starts_with("buckets") || !zk_client->exists(node_path))
                requests.push_back(zkutil::makeCreateRequest(node_path, "", zkutil::CreateMode::Persistent));
        }
    }

    size_t ids_num = 0;
    size_t pointers_num = 0;
    if (!ids.empty())
    {
        /// There are `s3queue_total_shards_num * s3queue_processing_threads_num` ids. A `processed/<id>` is created
        /// only when the id processes a file, so the count is known only from what those versions stored: the metadata
        /// they wrote (every later version writes `buckets` and drops `s3queue_total_shards_num`), else the table they
        /// created (they refused a table with another count than the metadata).
        Poco::JSON::Parser parser;
        const auto json = parser.parse(table_metadata_str).extract<Poco::JSON::Object::Ptr>();
        std::optional<size_t> shards_num_from_keeper;
        if (!json->has("buckets") && json->has("s3queue_total_shards_num"))
            shards_num_from_keeper = json->getValue<UInt64>("s3queue_total_shards_num");

        const std::optional<size_t> shards_num = shards_num_from_keeper ? shards_num_from_keeper : shards_num_from_definition;
        if (!shards_num || common::mulOverflow(*shards_num, buckets_num, ids_num) || ids_num <= *std::ranges::max_element(ids))
        {
            auto message = PreformattedMessage::create(
                "Cannot migrate the Keeper state of the Ordered queue at {}, which a version before 24.6 kept per processing id "
                "in `processed/<id>`, because the number of processing ids is unknown. Attach the table that a version before 24.6 "
                "created on this `keeper_path`, or create the queue on a new `keeper_path` with `last_processed_path`",
                zk_path);
            if (strict)
                throw Exception(std::move(message), ErrorCodes::METADATA_MISMATCH);
            LOG_ERROR(log_, message);
            return true;
        }

        auto id_nodes = zk_client->tryGet(id_paths);

        /// A file of id `i` belongs to bucket `i % buckets_num`, so the files a bucket has processed are those up to the
        /// smallest pointer of its `shards_num` ids, and none if one of its ids has processed nothing.
        std::vector<size_t> pointers_in_bucket(buckets_num, 0);
        std::vector<std::optional<size_t>> min_in_bucket(buckets_num);
        std::vector<std::string> min_path_in_bucket(buckets_num);
        for (size_t i = 0; i < ids.size(); ++i)
        {
            const auto & node = id_nodes[i];
            if (node.error != Coordination::Error::ZOK && node.error != Coordination::Error::ZNONODE)
                throw zkutil::KeeperException::fromPath(node.error, id_paths[i]);
            if (node.error == Coordination::Error::ZNONODE || node.data.empty())
                continue;

            const size_t bucket = ids[i] % buckets_num;
            auto file_path = NodeMetadata::fromString(node.data).file_path;
            ++pointers_in_bucket[bucket];
            if (!min_in_bucket[bucket] || file_path < min_path_in_bucket[bucket])
            {
                min_in_bucket[bucket] = i;
                min_path_in_bucket[bucket] = std::move(file_path);
            }
        }

        for (size_t bucket = 0; bucket < buckets_num; ++bucket)
        {
            if (pointers_in_bucket[bucket] != *shards_num)
                continue;
            const auto & pointer = id_nodes[*min_in_bucket[bucket]].data;
            if (use_buckets)
                requests.push_back(zkutil::makeCreateRequest(
                    getProcessedPathWithBucket(zk_path, bucket), pointer, zkutil::CreateMode::Persistent));
            else
                requests.push_back(zkutil::makeSetRequest(processed_path, pointer, processed_stat.version));
            ++pointers_num;
        }
    }

    /// An existing empty `processed` is read as no pointer, so no file can be set processing; an empty `file_path` is
    /// "nothing processed".
    if (!use_buckets && pointers_num == 0)
        requests.push_back(zkutil::makeSetRequest(processed_path, NodeMetadata{}.toString(), processed_stat.version));

    Coordination::Responses responses;
    const auto code = zk_client->tryMulti(requests, responses);
    if (code == Coordination::Error::ZNODEEXISTS || code == Coordination::Error::ZBADVERSION)
        return false;
    zkutil::KeeperMultiException::check(code, requests, responses);

    LOG_INFO(log_, "Migrated the pointers of {} processing ids to {} buckets, {} of the buckets got a pointer",
             ids_num, buckets_num, pointers_num);
    return true;
}

void ObjectStorageQueueOrderedFileMetadata::filterOutProcessedAndFailed(
    std::vector<std::string> & paths,
    const std::string & zk_path_,
    size_t buckets_num,
    const std::string & zookeeper_name_,
    ObjectStorageQueueBucketingMode bucketing_mode,
    ObjectStorageQueuePartitioningMode partitioning_mode,
    const ObjectStorageQueueFilenameParser * parser,
    LoggerPtr log_)
{
    if (paths.empty())
        return;

    const bool use_buckets_for_processing = buckets_num > 1;
    buckets_num = std::max<size_t>(buckets_num, 1);

    /// Read watermarks only for buckets represented in this listing. Keep reads separate
    /// per bucket so their size does not grow with the number of relevant buckets.
    std::vector<Bucket> file_buckets;
    std::set<Bucket> relevant_buckets;
    if (use_buckets_for_processing)
    {
        file_buckets.reserve(paths.size());
        for (const auto & path : paths)
        {
            const Bucket bucket = getBucketForPathImpl(path, buckets_num, bucketing_mode, partitioning_mode, parser);
            file_buckets.push_back(bucket);
            relevant_buckets.insert(bucket);
        }
    }
    else
    {
        /// Without buckets all files belong to bucket 0.
        file_buckets.assign(paths.size(), 0);
        relevant_buckets.insert(0);
    }

    /// When partitioning is not used, consider PartitionKey an empty string.
    using PartitionKey = std::string;
    std::map<Bucket, std::unordered_map<PartitionKey, std::string>> last_processed_file_map;

    for (const auto bucket : relevant_buckets)
    {
        auto processed_node_path = use_buckets_for_processing
            ? getProcessedPathWithBucket(zk_path_, bucket)
            : getProcessedPathWithoutBucket(zk_path_);

        if (hasPartitioningMode(partitioning_mode))
        {
            std::unordered_map<PartitionKey, std::string> max_processed_files;
            if (getMaxProcessedFilesByPartition(max_processed_files, processed_node_path, log_, zookeeper_name_))
                last_processed_file_map[bucket] = std::move(max_processed_files);
        }
        else
        {
            auto state = getProcessingStateFromKeeper(
                processed_node_path,
                /* file_path */"",
                std::nullopt,
                std::nullopt,
                log_,
                zookeeper_name_);
            if (state.last_processed_path.has_value())
                last_processed_file_map[bucket][""] = *state.last_processed_path;
        }
    }

    std::vector<std::string> failed_paths;
    std::vector<size_t> check_paths_indexes;
    for (size_t i = 0; i < paths.size(); ++i)
    {
        const auto & path = paths[i];
        const auto bucket = file_buckets[i];
        if (!last_processed_file_map.empty())
        {
            if (hasPartitioningMode(partitioning_mode))
            {
                auto partition_key = getPartitionKey(path, partitioning_mode, parser);
                auto max_processed_file = last_processed_file_map[bucket].find(partition_key);
                if (max_processed_file != last_processed_file_map[bucket].end()
                    && path <= max_processed_file->second)
                {
                    LOG_TEST(log_, "Skipping file {}: Processed", path);
                    continue;
                }
            }
            else
            {
                if (path <= last_processed_file_map[bucket][""])
                {
                    LOG_TEST(log_, "Skipping file {}: Processed", path);
                    continue;
                }
            }
        }
        failed_paths.push_back(zkutil::joinZooKeeperPath(zk_path_, "failed", getNodeName(path)));
        check_paths_indexes.push_back(i);
    }

    std::vector<std::string> result;
    if (failed_paths.empty())
    {
        paths.clear();
        return; /// All files are already processed.
    }

    auto check_code = [&](auto code, const std::string & path)
    {
        if (!(code == Coordination::Error::ZOK || code == Coordination::Error::ZNONODE))
            throw zkutil::KeeperException::fromPath(code, path);
    };

    zkutil::ZooKeeper::MultiTryGetResponse responses;
    ObjectStorageQueueMetadata::getKeeperRetriesControl(log_).retryLoop([&]
    {
        responses = ObjectStorageQueueMetadata::getZooKeeper(log_, zookeeper_name_)->tryGet(failed_paths);
    });
    for (size_t i = 0; i < responses.size(); ++i)
    {
        const auto filename = std::move(paths[check_paths_indexes[i]]);
        check_code(responses[i].error, filename);
        if (responses[i].error == Coordination::Error::ZNONODE)
        {
            result.push_back(filename);
        }
        else
        {
            LOG_TEST(log_, "Skipping file {}: Failed", filename);
        }

    }
    paths = std::move(result);
}

}
