#include "config.h"
#include <base/sleep.h>
#include <Common/CurrentThread.h>

#include <Common/Exception.h>
#include <Common/ErrorCodes.h>
#include <Common/ProfileEvents.h>
#include <Common/DimensionalMetrics.h>
#include <Common/FailPoint.h>
#include <Common/CurrentMetrics.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/logger_useful.h>
#include <Common/parseGlobs.h>
#include <IO/IReadBufferMetadataProvider.h>
#include <IO/EmptyReadBuffer.h>
#include <Common/ZooKeeper/ZooKeeperWithFaultInjection.h>
#include <Core/ServerSettings.h>
#include <Core/Settings.h>
#include <Formats/FormatParserSharedResources.h>
#include <Interpreters/ExpressionActions.h>
#include <Interpreters/Context.h>
#include <Interpreters/InsertDeduplication.h>
#include <Storages/ObjectStorageQueue/ObjectStorageQueueMetadata.h>
#include <Storages/ObjectStorageQueue/ObjectStorageQueueSource.h>
#include <Storages/ObjectStorageQueue/StorageObjectStorageQueue.h>
#include <Storages/ObjectStorageQueue/ObjectStorageQueueUnorderedFileMetadata.h>
#include <Storages/ObjectStorageQueue/ObjectStorageQueueOrderedFileMetadata.h>
#include <Storages/ObjectStorageQueue/ObjectStorageQueueExclusiveFileMetadata.h>
#include <Storages/IStreamingStorage.h>
#include <Storages/VirtualColumnUtils.h>
#include <Storages/HivePartitioningUtils.h>
#include <Disks/DiskObjectStorage/ObjectStorages/ObjectStorageIterator.h>
#if USE_AWS_S3
#include <Disks/DiskObjectStorage/ObjectStorages/S3/S3ObjectStorage.h>
#endif
#include <Processors/Executors/PullingPipelineExecutor.h>


namespace ProfileEvents
{
    extern const Event ObjectStorageQueuePullMicroseconds;
    extern const Event ObjectStorageQueueFailedToBatchSetProcessing;
    extern const Event ObjectStorageQueueTrySetProcessingSucceeded;
    extern const Event ObjectStorageQueueListedFiles;
    extern const Event ObjectStorageQueueFilteredFiles;
    extern const Event ObjectStorageQueueReadFiles;
    extern const Event ObjectStorageQueueReadRows;
    extern const Event ObjectStorageQueueReadBytes;
    extern const Event ObjectStorageQueueExceptionsDuringRead;
    extern const Event ObjectStorageQueueExceptionsDuringInsert;
    extern const Event ObjectStorageQueueCancelledFiles;
    extern const Event ObjectStorageQueueRemoveObjectFailures;
}

namespace DimensionalMetrics
{
    extern MetricFamily & ObjectStorageQueueFailures;
    extern MetricFamily & ObjectStorageQueuePermanentlyFailedFiles;
    extern MetricFamily & ObjectStorageQueueProcessedFiles;
}

namespace DB
{
namespace Setting
{
    extern const SettingsMaxThreads max_parsing_threads;
    extern const SettingsUInt64 keeper_max_retries;
}

namespace ObjectStorageQueueSetting
{
    extern const ObjectStorageQueueSettingsObjectStorageQueueAction after_processing;
    extern const ObjectStorageQueueSettingsUInt64 max_processed_bytes_before_commit;
    extern const ObjectStorageQueueSettingsUInt64 max_processed_files_before_commit;
    extern const ObjectStorageQueueSettingsUInt64 max_processed_rows_before_commit;
    extern const ObjectStorageQueueSettingsUInt64 max_processing_time_sec_before_commit;
}

namespace FailPoints
{
    extern const char object_storage_queue_fail_in_the_middle_of_file[];
    extern const char object_storage_queue_fail_commit_after_success[];
    extern const char object_storage_queue_cancel_in_generate[];
    extern const char object_storage_queue_sleep_in_generate[];
    extern const char object_storage_queue_pause_after_listing[];
    extern const char object_storage_queue_fail_tags_fetch[];
    extern const char object_storage_queue_pause_before_tags_fetch[];
    extern const char object_storage_queue_pause_after_tags_fetch[];
    extern const char object_storage_queue_fail_selected_version_lookup[];
}

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int FILE_DOESNT_EXIST;
    extern const int QUERY_WAS_CANCELLED;
    extern const int BAD_ARGUMENTS;
    extern const int CANNOT_COMPILE_REGEXP;
    extern const int UNKNOWN_EXCEPTION;
    extern const int TOO_MANY_PARTS;
    extern const int TABLE_IS_READ_ONLY;
    extern const int TABLE_IS_BEING_RESTARTED;
    extern const int INCORRECT_DATA;
    extern const int OBJECT_STORAGE_QUEUE_POST_PROCESSING_FAILED;
    extern const int FILE_CHANGED_DURING_READ;
    extern const int AZURE_OBJECT_CHANGED_DURING_READ;
    extern const int S3_OBJECT_CHANGED_DURING_READ;
}

bool afterProcessingNeedsIngestedGeneration(ObjectStorageType storage_type, ObjectStorageQueueAction after_processing)
{
    switch (storage_type)
    {
        /// The copy of a `MOVE` (`If-Match` on the copy source) and the `DELETE` (`If-Match` on the
        /// delete) are both pinned to the ingested generation, on Azure and on S3 alike.
        case ObjectStorageType::Azure:
        case ObjectStorageType::S3:
            return after_processing == ObjectStorageQueueAction::MOVE || after_processing == ObjectStorageQueueAction::DELETE;
        default:
            return false;
    }
}

bool useIngestedGenerationOfTheListedObject(RelativePathWithMetadata & object_info)
{
    /// Use only the generation from the listing: a later `HEAD` could name a replacement generation and the queued one would be skipped.
    /// Without a listed generation the caller fails the file closed.
    if (!object_info.metadata || object_info.metadata->etag.empty())
        return false;

    /// The read must serve the listed generation regardless of `s3_validate_etag_on_read`, because `MOVE` or `DELETE` then acts on it.
    object_info.require_read_pinned_to_generation = true;
    return true;
}

/// A pinned read fails with one of these codes when the object is rewritten: a race, not a bad file.
static bool isGenerationChangedCode(int code)
{
    return code == ErrorCodes::FILE_CHANGED_DURING_READ
        || code == ErrorCodes::AZURE_OBJECT_CHANGED_DURING_READ
        || code == ErrorCodes::S3_OBJECT_CHANGED_DURING_READ;
}

ObjectStorageQueueSource::ObjectStorageQueueObjectInfo::ObjectStorageQueueObjectInfo(
    const ObjectInfo & object_info, ObjectStorageQueueMetadata::FileMetadataPtr file_metadata_)
    /// Copies the whole carrier, so that everything the iterator learned about the object - its
    /// generation and the requirement to pin the read to it - reaches `createReadBuffer`.
    : ObjectInfo(object_info.relative_path_with_metadata)
    , file_metadata(file_metadata_)
{
    /// The path the queue tracks the file by is the rendered one (an archive renders it out of the
    /// carrier's own `relative_path`), as it was before the whole carrier was copied.
    relative_path_with_metadata.relative_path = object_info.getPath();
}

ObjectStorageQueueSource::FileIterator::FileIterator(
    std::shared_ptr<ObjectStorageQueueMetadata> metadata_,
    ObjectStoragePtr object_storage_,
    StorageObjectStorageConfigurationPtr configuration_,
    const StorageID & storage_id_,
    size_t list_objects_batch_size_,
    const ActionsDAG::Node * predicate_,
    const NamesAndTypesList & virtual_columns_,
    const NamesAndTypesList & hive_partition_columns_to_read_from_file_path_,
    ContextPtr context_,
    LoggerPtr logger_,
    bool enable_hash_ring_filtering_,
    bool file_deletion_on_processed_enabled_,
    std::atomic<bool> & shutdown_called_)
    : WithContext(context_)
    , metadata(metadata_)
    , object_storage(object_storage_)
    , configuration(configuration_)
    , virtual_columns(virtual_columns_)
    , hive_partition_columns_to_read_from_file_path(hive_partition_columns_to_read_from_file_path_)
    , file_deletion_on_processed_enabled(file_deletion_on_processed_enabled_)
    , mode(metadata->getTableMetadata().getMode())
    , enable_hash_ring_filtering(enable_hash_ring_filtering_)
    , storage_id(storage_id_)
    , use_buckets_for_processing(metadata->useBucketsForProcessing())
    , buckets_num(use_buckets_for_processing ? metadata->getBucketsNum() : 0)
    , shutdown_called(shutdown_called_)
    , log(logger_)
{
    if (configuration->isNamespaceWithGlobs())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Expression can not have wildcards inside namespace name");

    const auto & reading_path = configuration->getPathForRead();

    if (!reading_path.hasGlobs())
    {
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Using glob iterator with path without globs is not allowed (used path: {})",
            reading_path.path);
    }

    const auto globbed_key = reading_path.path;
    const auto start_after = metadata->getStartAfterForListing();
    object_storage_iterator = object_storage->iterate(
        reading_path.cutGlobs(configuration->supportsPartialPathPrefix()),
        list_objects_batch_size_,
        /*with_tags=*/ false,
        start_after);

    matcher = std::make_unique<re2::RE2>(makeRegexpPatternFromGlobs(globbed_key));
    if (!matcher->ok())
    {
        throw Exception(
            ErrorCodes::CANNOT_COMPILE_REGEXP,
            "Cannot compile regex from glob ({}): {}",
            globbed_key, matcher->error());
    }

    recursive = globbed_key == "/**";
    if (auto filter_dag = VirtualColumnUtils::createPathAndFileFilterDAG(predicate_, virtual_columns, context_))
    {
        VirtualColumnUtils::buildSetsForDAG(*filter_dag, context_);
        filter_expr = std::make_shared<ExpressionActions>(std::move(*filter_dag), ExpressionActionsSettings(context_));
    }

    if (use_buckets_for_processing)
    {
        if (!buckets_num)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Buckets number cannot be zero");

        for (size_t i = 0; i < buckets_num; ++i)
            keys_cache_per_bucket.emplace(i, std::make_unique<BucketInfo>());
    }
}

ObjectStorageQueueSource::FileIterator::~FileIterator()
{
    /// Remove the processing nodes of the cached files before the buckets are released.
    /// Otherwise the next owner of a bucket could see such a file as processing and skip it.
    std::lock_guard lock(mutex);
    keys_cache_per_bucket.clear();
}

bool ObjectStorageQueueSource::FileIterator::isFinished()
{
    if (iterator_invalidated)
        return true;

    std::lock_guard lock(mutex);
    LOG_TEST(log, "Iterator finished: {}, objects to retry: {}", iterator_finished.load(), objects_to_retry.size());
    return iterator_finished
        && std::all_of(keys_cache_per_bucket.begin(), keys_cache_per_bucket.end(), [](const auto & v) { return v.second->keys.empty(); })
        && objects_to_retry.empty();
}

size_t ObjectStorageQueueSource::FileIterator::estimatedKeysCount()
{
    std::lock_guard lock(next_mutex);
    /// Copied from StorageObjectStorageSource::estimateKeysCount().
    if (object_infos.empty() && !is_finished && object_storage_iterator->isValid())
        return std::numeric_limits<size_t>::max();
    else
        return object_infos.size();
}

std::pair<ObjectInfoPtr, ObjectStorageQueueSource::FileMetadataPtr>
ObjectStorageQueueSource::FileIterator::next()
{
    std::lock_guard lock(next_mutex);

    bool current_batch_processed = object_infos.empty() || index >= object_infos.size();
    if (is_finished && current_batch_processed)
    {
        LOG_TEST(log, "is_finished: {}, index: {}, object_infos.size(): {}",
                 is_finished, index, object_infos.size());
        return {};
    }

    auto zk_retry = ObjectStorageQueueMetadata::getKeeperRetriesControl(log);
    if (current_batch_processed)
    {
        file_metadatas.clear();
        Stopwatch get_object_watch;
        ObjectInfos new_batch;

        while (new_batch.empty())
        {
            auto result = object_storage_iterator->getCurrentBatchAndScheduleNext();
            if (!result.has_value())
            {
                is_finished = true;
                return {};
            }

            LOG_TEST(log, "Received batch of size: {}", result->size());

            std::transform(
                result->begin(),
                result->end(),
                std::back_inserter(new_batch),
                [&](const std::shared_ptr<RelativePathWithMetadata> & object) { return std::make_shared<ObjectInfo>(*object); });
            ProfileEvents::increment(ProfileEvents::ObjectStorageQueueListedFiles, new_batch.size());

            for (auto it = new_batch.begin(); it != new_batch.end();)
            {
                if (!recursive && !re2::RE2::FullMatch((*it)->getPath(), *matcher))
                    it = new_batch.erase(it);
                else
                    ++it;
            }

            if (filter_expr)
            {
                std::vector<String> paths;
                paths.reserve(new_batch.size());
                for (const auto & object_info : new_batch)
                    paths.push_back(Source::getUniqueStoragePathIdentifier(*configuration, *object_info, false));

                /// Hive partition columns were not being used in ObjectStorageQueue before the refactoring from (virtual -> physical).
                /// So we are keeping it the way it is for now
                VirtualColumnUtils::filterByPathOrFile(
                    new_batch, paths, filter_expr, virtual_columns, hive_partition_columns_to_read_from_file_path, getContext());

                LOG_TEST(log, "Filtered files: {} -> {} by path or filename", paths.size(), new_batch.size());
            }

            size_t previous_size = new_batch.size();

            /// Filter out files which we know we would not need to process.
            filterProcessableFiles(new_batch);

            if (!new_batch.empty())
                FailPointInjection::pauseFailPoint(FailPoints::object_storage_queue_pause_after_listing);

            LOG_TEST(log, "Filtered processed and failed files: {} -> {}", previous_size, new_batch.size());

            /// Update the "seen" watermark only from files this table will actually process:
            /// updating it before filterProcessableFiles() would also count objects already
            /// resolved (processed/failed, e.g. kept around by after_processing=KEEP) and, in
            /// hash-ring mode, objects owned by a different consumer - neither of which this
            /// table will ever commit, which would otherwise make the lag estimate a false
            /// positive (e.g. right after a restart, before anything has been committed yet).
            for (const auto & object_info : new_batch)
            {
                auto object_metadata = object_info->getObjectMetadata();
                if (object_metadata && object_metadata->is_last_modified_known)
                    metadata->updateNewestSeenTimestamp(object_metadata->last_modified.epochTime(), storage_id);
            }

            if (!new_batch.empty()
                && enable_hash_ring_filtering
                && mode == ObjectStorageQueueMode::UNORDERED)
            {
                file_metadatas.resize(new_batch.size());

                std::vector<ObjectStorageQueueIFileMetadata::SetProcessingResponseIndexes> result_indexes;
                result_indexes.resize(new_batch.size());

                Coordination::Requests requests;
                size_t num_successful_objects = 0;
                Strings processing_paths;
                String processor_info;
                const auto processing_id = ObjectStorageQueueIFileMetadata::generateProcessingID();
                for (size_t i = 0; i < new_batch.size(); ++i)
                {
                    file_metadatas[i] = metadata->getFileMetadata(
                        new_batch[i]->getPath(),
                        /* bucket_info */ {}); /// No buckets for Unordered mode.

                    auto set_processing_result = file_metadatas[i]->prepareSetProcessingRequests(requests, processing_id);
                    if (set_processing_result.has_value())
                    {
                        result_indexes[i] = set_processing_result.value();
                        ++num_successful_objects;
                        processing_paths.push_back(file_metadatas[i]->getProcessingPath());

                        const auto & current_processor_info = file_metadatas[i]->getProcessorInfo();
                        if (processor_info.empty())
                            processor_info = current_processor_info;

                        chassert(processor_info == current_processor_info,
                                 fmt::format("{} != {}", processor_info, current_processor_info));
                    }
                    else
                    {
                        new_batch[i] = nullptr;
                        file_metadatas[i] = nullptr;
                    }
                }

                Coordination::Responses responses;
                Coordination::Error code = {};
                auto set_processing_batch = [&]
                {
                    auto zk_client = metadata->getZooKeeper();
                    if (zk_retry.isRetry())
                    {
                        LOG_TEST(log, "Retrying set processing requests batch ({})", processing_paths.size());

                        bool failed = false;
                        bool is_multi_read_enabled = zk_client->isFeatureEnabled(DB::KeeperFeatureFlag::MULTI_READ);
                        if (is_multi_read_enabled)
                        {
                            auto processing_paths_responses = metadata->getZooKeeper()->tryGet(processing_paths);
                            for (size_t i = 0; i < processing_paths_responses.size(); ++i)
                            {
                                LOG_TEST(log, "Path {} has processor: {}, current processor: {}",
                                         processing_paths[i], processing_paths_responses[i].data, processor_info);

                                if (processing_paths_responses[i].data != processor_info)
                                {
                                    failed = true;
                                    break;
                                }
                            }
                        }
                        else
                        {
                            auto processing_paths_responses = zk_client->tryGet(processing_paths);
                            for (size_t i = 0; i < processing_paths_responses.size(); ++i)
                            {
                                const auto & response = processing_paths_responses[i];
                                if (response.error == Coordination::Error::ZNONODE)
                                {
                                    LOG_TEST(log, "Path {} does not exist", processing_paths[i]);
                                    failed = true;
                                    break;
                                }
                                if (response.error == Coordination::Error::ZOK)
                                {
                                    LOG_TEST(log, "Having {}, current processor: {}", response.data, processor_info);
                                    if (response.data != processor_info)
                                    {
                                        failed = true;
                                        break;
                                    }
                                }
                                else
                                {
                                    LOG_WARNING(log, "Unexpected error: {}, path: {}", response.error, processing_paths[i]);
                                    chassert(false);
                                    failed = true;
                                    break;
                                }
                            }
                        }

                        if (!failed)
                        {
                            LOG_TEST(log, "Operation succeeded");
                            code = Coordination::Error::ZOK;
                            return;
                        }
                    }
                    code = zk_client->tryMulti(requests, responses);
                };

                try
                {
                    zk_retry.retryLoop(set_processing_batch);
                }
                catch (const zkutil::KeeperException & e)
                {
                    /// Retries were exhausted on a hardware error: the exception escapes the
                    /// retry loop before `code` is set, so the `else` branch below (which
                    /// records this metric for non-throwing failures) is never reached.
                    DimensionalMetrics::add(
                        DimensionalMetrics::ObjectStorageQueueFailures,
                        {storage_id.getDatabaseName(), storage_id.getTableName(), "set_processing", String(magic_enum::enum_name(e.code))});
                    throw;
                }

                if (code == Coordination::Error::ZOK)
                {
                    ProfileEvents::increment(ProfileEvents::ObjectStorageQueueTrySetProcessingSucceeded, num_successful_objects);

                    LOG_TEST(log, "Successfully set {} files as processing", new_batch.size());

                    for (size_t i = 0; i < new_batch.size(); ++i)
                    {
                        if (!new_batch[i])
                            continue;

                        file_metadatas[i]->afterSetProcessing(/* success */true, std::nullopt);
                    }
                }
                else
                {
                    ProfileEvents::increment(ProfileEvents::ObjectStorageQueueFailedToBatchSetProcessing);
                    DimensionalMetrics::add(
                        DimensionalMetrics::ObjectStorageQueueFailures,
                        {storage_id.getDatabaseName(), storage_id.getTableName(), "set_processing", String(magic_enum::enum_name(code))});

                    auto failed_idx = zkutil::getFailedOpIndex(code, responses);

                    LOG_TRACE(log, "Failed to set files as processing in one request: {} ({})",
                              code, requests[failed_idx]->getPath());

                    file_metadatas.clear();
                }

                if (num_successful_objects != new_batch.size())
                {
                    /// file_metadatas is empty when the keeper tryMulti above failed and
                    /// cleared it (see the chassert below); only compact it when populated.
                    const bool compact_file_metadatas = !file_metadatas.empty();
                    size_t batch_i = 0;
                    for (size_t i = 0; i < num_successful_objects; ++i, ++batch_i)
                    {
                        while (batch_i < new_batch.size() && !new_batch[batch_i])
                            ++batch_i;

                        if (batch_i == new_batch.size())
                        {
                            throw Exception(
                                ErrorCodes::LOGICAL_ERROR,
                                "Mismatch num_successful_objects ({}) is less than the number of valid objects",
                                num_successful_objects);
                        }

                        new_batch[i] = new_batch[batch_i];
                        if (compact_file_metadatas)
                            file_metadatas[i] = file_metadatas[batch_i];
                    }
                    new_batch.resize(num_successful_objects);
                    if (compact_file_metadatas)
                        file_metadatas.resize(num_successful_objects);
                }

                chassert(file_metadatas.empty() || new_batch.size() == file_metadatas.size());
            }

            if (!new_batch.empty())
            {
                UInt64 get_object_time_ms = get_object_watch.elapsedMilliseconds();
                for (const auto & file_metadata : file_metadatas)
                    file_metadata->getFileStatus()->setGetObjectTime(get_object_time_ms);
            }
        }

        index = 0;
        object_infos = std::move(new_batch);

        ProfileEvents::increment(ProfileEvents::ObjectStorageQueueFilteredFiles, object_infos.size());
    }

    if (index >= object_infos.size())
    {
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Index out of bound for blob metadata. Index: {}, size: {}",
            index, object_infos.size());
    }

    auto result = std::make_pair(
        object_infos[index],
        file_metadatas.empty() ? nullptr : file_metadatas[index]);

    if (result.second && result.first->getPath() != result.second->getPath())
    {
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Mismatch {} and {}", result.first->getPath(), result.second->getPath());
    }

    ++index;
    return result;
}

void ObjectStorageQueueSource::FileIterator::filterProcessableFiles(ObjectInfos & objects)
{
    std::vector<std::string> paths;
    paths.reserve(objects.size());
    for (const auto & object : objects)
        paths.push_back(object->getPath());

    if (enable_hash_ring_filtering && mode == ObjectStorageQueueMode::UNORDERED)
        metadata->filterOutForProcessor(paths, storage_id);

    const auto & zookeeper_name = metadata->getZooKeeperName();
    if (mode == ObjectStorageQueueMode::UNORDERED)
        ObjectStorageQueueUnorderedFileMetadata::filterOutProcessedAndFailed(paths, metadata->getPath(), zookeeper_name, log);
    else if (mode == ObjectStorageQueueMode::EXCLUSIVE)
        ObjectStorageQueueExclusiveFileMetadata::filterOutProcessedAndFailed(paths, metadata->getPath(), zookeeper_name, log);
    else
        ObjectStorageQueueOrderedFileMetadata::filterOutProcessedAndFailed(
            paths,
            metadata->getPath(),
            metadata->getBucketsNum(),
            zookeeper_name,
            metadata->getBucketingMode(),
            metadata->getPartitioningMode(),
            metadata->getFilenameParser(),
            log);

    std::unordered_set<std::string> paths_set;
    std::ranges::move(paths, std::inserter(paths_set, paths_set.end()));

    ObjectInfos result;
    result.reserve(paths_set.size());
    for (auto & object : objects)
    {
        if (paths_set.contains(object->getPath()))
            result.push_back(std::move(object));
    }
    objects = std::move(result);
}

ObjectInfoPtr ObjectStorageQueueSource::FileIterator::next(size_t processor)
{
    while (!shutdown_called)
    {
        FileMetadataPtr file_metadata;
        ObjectInfoPtr object_info;
        ObjectStorageQueueOrderedFileMetadata::BucketInfoPtr bucket_info;

        chassert(
            use_buckets_for_processing == metadata->useBucketsForProcessing(),
            fmt::format("Current buckets: {}, expected: {}", metadata->getBucketsNum(), buckets_num));

        if (use_buckets_for_processing)
        {
            refreshExpiringBucketLocks();

            std::lock_guard lock(mutex);

            if (iterator_invalidated)
            {
                LOG_WARNING(log, "The file iterator is invalidated, stopping it");
                return {};
            }
            auto result = getNextKeyFromAcquiredBucket(processor);
            object_info = result.object_info;
            file_metadata = result.file_metadata;
            bucket_info = result.bucket_info;
        }
        else
        {
            std::lock_guard lock(mutex);
            if (iterator_invalidated)
                return {};

            if (objects_to_retry.empty())
            {
                std::tie(object_info, file_metadata) = next();
                if (!object_info)
                    iterator_finished = true;
            }
            else
            {
                std::tie(object_info, file_metadata) = objects_to_retry.front();
                objects_to_retry.pop_front();
            }
        }

        if (!object_info)
        {
            LOG_TEST(log, "No object left");
            return {};
        }

        if (shutdown_called)
        {
            LOG_DEBUG(log, "Shutdown was called, stopping file iterator");
            return {};
        }

        if (!file_metadata)
        {
            file_metadata = metadata->getFileMetadata(object_info->getPath(), bucket_info);
            try
            {
                if (!file_metadata->trySetProcessing())
                    continue;
            }
            catch (const zkutil::KeeperException & e)
            {
                /// A plain `false` return from trySetProcessing() is a normal outcome (someone
                /// else already claimed/resolved this file); this catches a genuine Keeper
                /// communication failure escaping after retries are exhausted. Covers both the
                /// default (non-hash-ring-batched) claim path and Ordered mode's bucketed path,
                /// which both funnel through this same call when a bucket has no cached file
                /// metadata yet (see bucket_info.keys.emplace_back(object_info, nullptr) above).
                DimensionalMetrics::add(
                    DimensionalMetrics::ObjectStorageQueueFailures,
                    {storage_id.getDatabaseName(), storage_id.getTableName(), "set_processing", String(magic_enum::enum_name(e.code))});
                throw;
            }
        }

        if (file_deletion_on_processed_enabled && !object_storage->exists(StoredObject(object_info->getPath())))
        {
            /// Imagine the following case:
            /// Replica A processed fileA and deletes it afterwards.
            /// Replica B has a list request batch (by default list batch is 1000 elements)
            /// and this batch was collected from object storage before replica A processed fileA.
            /// fileA could be somewhere in the middle of this batch of replica B
            /// and replica A processed it before replica B reached fileA in this batch.
            /// All would be alright, unless user has tracked_files_size_limit or tracked_files_ttl_limit
            /// which could expire before replica B reached fileA in this list batch.
            /// It would mean that replica B listed this file while it no longer
            /// exists in object storage at the moment it wants to process it, but
            /// because of tracked_files_size(ttl)_limit expiration - we no longer
            /// have information in keeper that the file was actually processed before,
            /// so replica B would successfully set itself as processor of this file in keeper
            /// and face "The specified key does not exist" after that.
            ///
            /// This existence check here is enough,
            /// only because we do applyActionAfterProcessing BEFORE setting file as processed
            /// and because at this exact place we already successfully set file as processing,
            /// e.g. file deletion and marking file as processed in keeper already took place.
            ///
            /// Note: this all applies only for Unordered mode.
            LOG_TRACE(log, "Ignoring {} because of the race with list & delete", object_info->getPath());

            file_metadata->resetProcessing();
            continue;
        }

#if USE_AWS_S3
        /// The listing describes the latest version, so a version selected by the URL takes its size and `ETag` from a `HEAD`.
        if (object_storage->getType() == ObjectStorageType::S3)
        {
            const auto & s3_storage = assert_cast<const S3ObjectStorage &>(*object_storage);
            const auto & selected_version_id = s3_storage.getURI().version_id;
            if (!selected_version_id.empty())
            {
                std::optional<ObjectMetadata> selected;
                try
                {
                    fiu_do_on(FailPoints::object_storage_queue_fail_selected_version_lookup, {
                        throw Exception(
                            ErrorCodes::UNKNOWN_EXCEPTION,
                            "Failpoint-triggered failure of the lookup of the selected version of {}", object_info->getPath());
                    });
                    selected = s3_storage.tryGetObjectVersionMetadata(object_info->getPath(), selected_version_id, /*with_tags=*/false);
                }
                catch (...)
                {
                    /// The file is claimed, but not returned yet, so no source can account the failure of the lookup.
                    /// Release the claim, so that the file is taken again later with its retry budget intact.
                    tryLogCurrentException(log, fmt::format(
                        "Failed to get the metadata of the version {} of {}, will release the file",
                        selected_version_id, object_info->getPath()));
                    try
                    {
                        /// The exclusive mode keeps its claim only in memory and has no keeper nodes to remove.
                        if (mode == ObjectStorageQueueMode::EXCLUSIVE)
                        {
                            Coordination::Requests requests;
                            file_metadata->prepareResetProcessingRequests(requests);
                            file_metadata->finalizeResetProcessing();
                        }
                        else
                            file_metadata->resetProcessing();
                    }
                    catch (...)
                    {
                        tryLogCurrentException(log, fmt::format("Failed to release the processing of {}", object_info->getPath()));
                    }
                    /// Ordered mode must list this key again before later keys move the pointer past it.
                    if (mode == ObjectStorageQueueMode::ORDERED)
                        iterator_invalidated = true;
                    throw;
                }
                if (selected)
                    object_info->relative_path_with_metadata.metadata = std::move(selected);
            }
        }
#endif

        /// `MOVE` and `DELETE` act on the ingested generation, so the read is pinned to the listed one before it is opened.
        /// A file without a listed generation, or not pinned for its batch's action, is still returned and failed by the source.
        if (afterProcessingNeedsIngestedGeneration(object_storage->getType(), metadata->getTableMetadata().after_processing.load()))
            useIngestedGenerationOfTheListedObject(object_info->relative_path_with_metadata);

        return std::make_shared<ObjectStorageQueueObjectInfo>(*object_info, std::move(file_metadata));
    }
    return {};
}

void ObjectStorageQueueSource::FileIterator::returnForRetry(ObjectInfoPtr object_info, FileMetadataPtr file_metadata)
{
    chassert(object_info);
    chassert(
        use_buckets_for_processing == metadata->useBucketsForProcessing(),
        fmt::format("Current buckets: {}, expected: {}", metadata->getBucketsNum(), buckets_num));

    if (use_buckets_for_processing)
    {
        const auto bucket = ObjectStorageQueueMetadata::getBucketForPath(
            object_info->getPath(),
            buckets_num,
            metadata->getBucketingMode(),
            metadata->getPartitioningMode(),
            metadata->getFilenameParser());
        std::lock_guard lock(mutex);
        keys_cache_per_bucket.at(bucket)->keys.emplace_front(object_info, file_metadata);
    }
    else
    {
        std::lock_guard lock(mutex);
        objects_to_retry.emplace_back(object_info, file_metadata);
    }
}

void ObjectStorageQueueSource::FileIterator::refreshExpiringBucketLocks()
{
    const size_t ttl_seconds = metadata->getPersistentProcessingNodeTTLSeconds();
    if (!ttl_seconds)
        return;

    std::lock_guard lock(mutex);

    /// Already invalidated (possibly by another thread), nothing to refresh.
    /// Checked under the mutex to never hit the released holder of the lost lock.
    if (iterator_invalidated)
        return;
    for (auto & [processor, holders] : bucket_holders)
    {
        for (auto & holder : *holders)
        {
            if (holder->getAgeSeconds() >= static_cast<double>(ttl_seconds) / 4)
            {
                try
                {
                    holder->refresh();
                }
                catch (...)
                {
                    iterator_invalidated = true;
                    throw;
                }
            }
        }
    }
}

void ObjectStorageQueueSource::FileIterator::releaseFinishedBuckets(const std::vector<size_t> & processors)
{
    std::lock_guard lock(mutex);
    for (const size_t processor : processors)
    {
        auto holders_it = bucket_holders.find(processor);
        if (holders_it == bucket_holders.end())
            continue;
        auto & holders = holders_it->second;
        std::string buckets_str;
        size_t released_holders = 0;
        for (auto it = holders->begin(); it != holders->end();)
        {
            const auto & holder = *it;
            const auto bucket = holder->getBucketInfo()->bucket;
            /// Only the last holder in the list of holders can be non-finished.
            if (std::next(it) == holders->end())
            {
                if (!holder->isFinished())
                {
                    /// Do not release non-finished bucket holder. We will continue processing it.
                    LOG_TEST(log, "Bucket {} is not finished yet, will not release it", bucket);
                    break;
                }
            }
            else
                chassert(holder->isFinished());

            /// Release bucket lock.
            try
            {
                holder->release();
            }
            catch (...)
            {
                iterator_invalidated = true;
                throw;
            }
            ++released_holders;

            /// Reset bucket processor in cached state.
            auto cached_info = keys_cache_per_bucket.find(bucket);
            if (cached_info != keys_cache_per_bucket.end())
                cached_info->second->processor.reset();

            if (!buckets_str.empty())
                buckets_str += ", ";
            buckets_str += toString(bucket);

            it = holders->erase(it);
        }
        LOG_TRACE(log, "Released {} bucket holders for processor {} "
                  "(released buckets: {}, remaining holders: {}, remaining bucket: {})",
                  released_holders, processor, buckets_str,
                  holders->size(), holders->empty() ? "" : toString(holders->front()->getBucketInfo()->bucket));
    }
}

ObjectStorageQueueSource::BucketHolderPtr ObjectStorageQueueSource::FileIterator::tryAcquireBucket(
    size_t bucket,
    BucketInfo & bucket_info,
    BucketHolders & acquired_buckets,
    size_t processor) const
{
    if (bucket_info.processor.has_value())
    {
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Bucket already has a processor: {} (attempted processor: {})",
            bucket_info.processor.value(), processor);
    }

    auto holder = metadata->tryAcquireBucket(bucket);
    if (!holder)
    {
        LOG_TEST(log, "Bucket {} is already locked for processing (keys: {})", bucket, bucket_info.keys.size());
        return nullptr;
    }

    acquired_buckets.push_back(holder);
    bucket_info.processor = processor;

    LOG_TRACE(log, "Processor {} acquired bucket: {} (keys: {})", processor, bucket, bucket_info.keys.size());
    return holder;
}

std::string ObjectStorageQueueSource::FileIterator::bucketHoldersToString() const
{
    std::string processors_infos;
    for (const auto & [processor, bucket_holder] : bucket_holders)
    {
        if (!processors_infos.empty())
            processors_infos += ", ";

        processors_infos += fmt::format("processor {} -> {} buckets ", processor, bucket_holder->size());
        if (!bucket_holder->empty())
        {
            processors_infos += "(";
            for (const auto & bucket : *bucket_holder)
                processors_infos += toString(bucket->getBucket()) + " ";
            processors_infos += ")";
        }
    }
    return processors_infos;
}

ObjectStorageQueueSource::FileIterator::NextKeyFromBucket
ObjectStorageQueueSource::FileIterator::getNextKeyFromAcquiredBucket(size_t processor)
{
    std::shared_ptr<BucketHolders> acquired_buckets = [this, processor]() TSA_REQUIRES(mutex)
    {
        auto it = bucket_holders.find(processor);
        if (it == bucket_holders.end())
            it = bucket_holders.emplace(processor, std::make_shared<BucketHolders>()).first;
        return it->second;
    }();

    BucketHolderPtr current_bucket_holder = acquired_buckets->empty() || acquired_buckets->back()->isFinished()
        ? nullptr
        : acquired_buckets->back();

#ifdef DEBUG_OR_SANITIZER_BUILD
    if (current_bucket_holder)
    {
        ObjectStorageQueueMetadata::getKeeperRetriesControl(log).retryLoop([&]
        {
            auto zk_client = metadata->getZooKeeper();
            chassert(current_bucket_holder->checkBucketOwnership(zk_client));
        });
    }
#endif

    LOG_TEST(
        log, "Current processor: {}, acquired bucket: {}",
        processor, current_bucket_holder ? toString(current_bucket_holder->getBucket()) : "None");

    while (!shutdown_called)
    {
        /// Each processing thread gets next path
        /// and checks if corresponding bucket is already acquired by someone.
        /// In case it is already acquired, they put the key into keys_cache_per_bucket,
        /// so that the thread who acquired the bucket will be able to see
        /// those keys without the need to list s3 directory once again.
        if (current_bucket_holder)
        {
            const auto bucket = current_bucket_holder->getBucket();
            auto it = keys_cache_per_bucket.find(bucket);
            if (it != keys_cache_per_bucket.end())
            {
                /// `bucket_keys` -- keys we iterated so far and which were not taken for processing.
                /// `bucket_processor` -- processor id of the thread which has acquired the bucket.
                auto & [bucket_keys, bucket_processor] = *it->second;

                /// Check correctness just in case.
                if (!bucket_processor.has_value())
                {
                    LOG_TRACE(log, "Set processor {} for bucket {}", processor, bucket);
                    bucket_processor = processor;
                }
                else if (bucket_processor.value() != processor)
                {
                    std::optional<std::string> processor_info;
                    ObjectStorageQueueMetadata::getKeeperRetriesControl(log).retryLoop([&]
                    {
                        auto zk_client = metadata->getZooKeeper();
                        processor_info = current_bucket_holder->getProcessorInfo(zk_client);
                    });
                    throw Exception(
                        ErrorCodes::LOGICAL_ERROR,
                        "Expected current processor {} to be equal to {} for bucket {} "
                        "(current bucket: {}, owner: {}, bucket holders: {})",
                        processor,
                        bucket_processor.has_value() ? toString(bucket_processor.value()) : "None",
                        bucket,
                        current_bucket_holder->getBucketInfo()->toString(),
                        processor_info.value_or("None"), bucketHoldersToString());
                }

                if (!bucket_keys.empty())
                {
                    /// Take the key from the front, the order is important.
                    auto [object_info, file_metadata] = bucket_keys.front();
                    bucket_keys.pop_front();

                    LOG_TEST(log, "Current bucket: {}, will process file: {}", bucket, object_info->getFileName());

                    return {object_info, file_metadata, current_bucket_holder->getBucketInfo()};
                }
            }

            if (iterator_finished)
            {
                /// Bucket is fully processed, but we will release it later
                /// - once we write and commit files via commit() method.
                current_bucket_holder->setFinished();
                current_bucket_holder = nullptr;
            }
        }

        /// If processing thread has already acquired some bucket
        /// and while listing object storage directory gets a key which is in a different bucket,
        /// it puts the key into keys_cache_per_bucket to allow others to process it,
        /// because one processing thread can acquire only one bucket at a time.
        /// Once a thread is finished with its acquired bucket, it checks keys_cache_per_bucket
        /// to see if there are keys from buckets not acquired by anyone.
        if (!current_bucket_holder)
        {
            LOG_TEST(log, "Checking caches keys: {}", keys_cache_per_bucket.size());

            for (auto it = keys_cache_per_bucket.begin(); it != keys_cache_per_bucket.end();)
            {
                auto & [bucket, bucket_info] = *it;

                LOG_TEST(log, "Bucket: {}, cached keys: {}, processor: {}",
                         bucket, bucket_info->keys.size(),
                         bucket_info->processor.has_value() ? toString(bucket_info->processor.value()) : "None");

                if (bucket_info->processor.has_value())
                {
                    LOG_TEST(log, "Bucket {} is already locked for processing by {} (keys: {})",
                             bucket, bucket_info->processor.value(), bucket_info->keys.size());
                    ++it;
                    continue;
                }

                if (bucket_info->keys.empty())
                {
                    ++it;
                    continue;
                }

                current_bucket_holder = tryAcquireBucket(bucket, *bucket_info, *acquired_buckets, processor);
                if (!current_bucket_holder)
                {
                    LOG_TEST(log, "Bucket {} is already locked for processing (keys: {})",
                             bucket, bucket_info->keys.size());
                    ++it;
                    continue;
                }

                /// Take the key from the front, the order is important.
                auto [object_info, file_metadata] = bucket_info->keys.front();
                bucket_info->keys.pop_front();

                return {object_info, file_metadata, current_bucket_holder->getBucketInfo()};
            }
        }

        if (iterator_finished)
        {
            LOG_TEST(log, "Reached the end of file iterator and nothing left in keys cache");
            return {};
        }

        while (true)
        {
            auto [object_info, file_metadata] = next();
            if (!object_info)
                break;

            chassert(!file_metadata);

            const auto bucket = ObjectStorageQueueMetadata::getBucketForPath(
                object_info->getPath(),
                buckets_num,
                metadata->getBucketingMode(),
                metadata->getPartitioningMode(),
                metadata->getFilenameParser());
            auto bucket_it = keys_cache_per_bucket.find(bucket);
            if (bucket_it == keys_cache_per_bucket.end())
            {
                throw Exception(
                    ErrorCodes::LOGICAL_ERROR,
                    "Bucket {} not found in keys cache (buckets keys cache size: {}, expected buckets: {})",
                    bucket, keys_cache_per_bucket.size(), metadata->getBucketsNum());
            }
            BucketInfo & bucket_info = *bucket_it->second;

            LOG_TEST(log, "Found next file: {}, bucket: {}, current bucket: {}, cached_keys: {}",
                     object_info->getFileName(),
                     bucket,
                     current_bucket_holder ? toString(current_bucket_holder->getBucket()) : "None",
                     bucket_info.keys.size());

            if (current_bucket_holder)
            {
                if (current_bucket_holder->getBucket() != bucket)
                {
                    /// Acquired bucket differs from object's bucket,
                    /// put it into bucket's cache and continue.
                    bucket_info.keys.emplace_back(object_info, nullptr);
                    continue;
                }
                /// Bucket is already acquired, process the file.
                return {object_info, nullptr, current_bucket_holder->getBucketInfo()};
            }

            if (bucket_info.processor.has_value())
            {
                //LOG_TEST(
                //    log, "Will not process, should be processed by processor {}, current processor {}",
                //    bucket_info.processor.value(), processor);

                /// Bucket is already locked for processing by another thread.
                bucket_info.keys.emplace_back(object_info, nullptr);
                continue;
            }

            current_bucket_holder = tryAcquireBucket(bucket, bucket_info, *acquired_buckets, processor);
            if (current_bucket_holder)
            {
                if (!bucket_info.keys.empty())
                {
                    /// We have to maintain ordering between keys,
                    /// so if some keys are already in cache - start with them.
                    bucket_info.keys.emplace_back(object_info, nullptr);
                    std::tie(object_info, file_metadata) = bucket_info.keys.front();
                    bucket_info.keys.pop_front();
                }
                return {object_info, file_metadata, current_bucket_holder->getBucketInfo()};
            }

            //LOG_TEST(
            //    log, "Will not process, failed to acquire bucket {}, current processor {}",
            //    bucket, processor);

            /// Bucket is already locked for processing by another thread.
            bucket_info.keys.emplace_back(object_info, nullptr);
        }

        LOG_TEST(log, "Reached the end of file iterator");
        iterator_finished = true;

        if (keys_cache_per_bucket.end() == std::find_if(
                keys_cache_per_bucket.begin(),
                keys_cache_per_bucket.end(),
                [](const auto & v) { return !v.second->keys.empty(); }))
        {
            break;
        }
    }
    return {};
}

ObjectStorageQueueSource::ObjectStorageQueueSource(
    String name_,
    size_t processor_id_,
    std::shared_ptr<FileIterator> file_iterator_,
    StorageObjectStorageConfigurationPtr configuration_,
    ObjectStoragePtr object_storage_,
    ProcessingProgressPtr progress_,
    const ReadFromFormatInfo & read_from_format_info_,
    const std::optional<FormatSettings> & format_settings_,
    FormatParserSharedResourcesPtr parser_shared_resources_,
    const CommitSettings & commit_settings_,
    const AfterProcessingSettings & after_processing_settings_,
    ObjectStorageQueueAction after_processing_,
    std::shared_ptr<ObjectStorageQueueMetadata> files_metadata_,
    ContextPtr context_,
    size_t max_block_size_,
    const std::atomic<bool> & shutdown_called_,
    const std::atomic<bool> & table_is_being_dropped_,
    std::shared_ptr<ObjectStorageQueueLog> system_queue_log_,
    const StorageID & storage_id_,
    LoggerPtr log_,
    bool commit_once_processed_,
    bool is_direct_select_,
    bool is_deduplication_v2_,
    IStreamingStorage & streaming_storage_)
    : ISource(std::make_shared<const Block>(read_from_format_info_.source_header))
    , WithContext(context_)
    , name(std::move(name_))
    , processor_id(processor_id_)
    , file_iterator(file_iterator_)
    , configuration(configuration_)
    , object_storage(object_storage_)
    , progress(progress_)
    , read_from_format_info(read_from_format_info_)
    , format_settings(format_settings_)
    , parser_shared_resources(std::move(parser_shared_resources_))
    , commit_settings(commit_settings_)
    , after_processing_settings(after_processing_settings_)
    , after_processing(after_processing_)
    , files_metadata(files_metadata_)
    , max_block_size(max_block_size_)
    , mode(files_metadata->getTableMetadata().getMode())
    , shutdown_called(shutdown_called_)
    , table_is_being_dropped(table_is_being_dropped_)
    , system_queue_log(system_queue_log_)
    , storage_id(storage_id_)
    , commit_once_processed(commit_once_processed_)
    , is_direct_select(is_direct_select_)
    , streaming_storage(streaming_storage_)
    , cancel_epoch(streaming_storage_.currentCancelEpoch())
    , is_deduplication_v2(is_deduplication_v2_)
    , log(log_)
{
    if (commit_once_processed)
        transaction_start_time = std::chrono::system_clock::to_time_t(std::chrono::system_clock::now());
}

String ObjectStorageQueueSource::getName() const
{
    return name;
}

Chunk ObjectStorageQueueSource::generate()
{
    auto component_guard = Coordination::setCurrentComponent("ObjectStorageQueueSource::generate");
    Chunk chunk;
    try
    {
        chunk = generateImpl();
    }
    catch (...)
    {
        if (commit_once_processed)
            commit(false, getCurrentExceptionMessage(true), getCurrentExceptionCode());

        throw;
    }

    if (!chunk && commit_once_processed)
    {
        try
        {
            commit(true);
        }
        catch (...)
        {
            LOG_ERROR(log, "Failed to commit data: {}", getCurrentExceptionMessage(false));
            throw;
        }
    }

    return chunk;
}

void ObjectStorageQueueSource::onFinish() { parser_shared_resources->finishStream(); }

namespace
{

/// Remembers the object which `createReader` took from the iterator last,
/// to set it as failed if the reader was not created.
struct LastObjectIterator : public IObjectIterator
{
    explicit LastObjectIterator(std::shared_ptr<IObjectIterator> iterator_) : iterator(std::move(iterator_)) {}

    ObjectInfoPtr next(size_t processor) override
    {
        last_object = nullptr;
        last_object = iterator->next(processor);
        return last_object;
    }

    size_t estimatedKeysCount() override { return iterator->estimatedKeysCount(); }

    std::shared_ptr<IObjectIterator> iterator;
    ObjectInfoPtr last_object;
};

}

Chunk ObjectStorageQueueSource::generateImpl()
{
    /// The tags of the version that is consumed. A version selected by the URL has its own tags, which S3 returns only
    /// when the `versionId` is passed, while the key alone gives the tags of the latest version. A key without the
    /// selected version keeps the listed metadata of its latest version (only `One` consumes it). A version already
    /// claimed (by `One`) is consumed whatever is uploaded later, so its tags are requested by its `versionId` as well.
    /// Otherwise the tags are of the generation reported by `HeadObject`, which is checked against the read afterwards.
    /// Other object storages report no generation that the read could be checked against.
    auto fetch_tags_of_consumed_version = [&](const String & path, [[maybe_unused]] const ObjectMetadata & object_metadata) -> ObjectAttributes
    {
#if USE_AWS_S3
        if (object_storage->getType() == ObjectStorageType::S3)
        {
            const auto & s3_storage = assert_cast<const S3ObjectStorage &>(*object_storage);
            const auto & selected_version_id = s3_storage.getURI().version_id;
            String consumed_version_id;
            if (!selected_version_id.empty() && object_metadata.version_id == selected_version_id)
                consumed_version_id = selected_version_id;
            else if (selected_version_id.empty())
                consumed_version_id = processed_files.back().version_id;

            if (!consumed_version_id.empty())
            {
                auto consumed = s3_storage.tryGetObjectVersionMetadata(path, consumed_version_id, /*with_tags=*/true);
                if (!consumed)
                    throw Exception(
                        ErrorCodes::FILE_DOESNT_EXIST,
                        "The version {} of the object {} does not exist, cannot get its tags", consumed_version_id, path);
                tags_generation = TagsGeneration{.etag = consumed->etag, .version_id = consumed->version_id};
                return std::move(consumed->tags);
            }

            auto current = s3_storage.getObjectMetadata(path, /*with_tags=*/true);
            tags_generation = TagsGeneration{.etag = current.etag, .version_id = current.version_id};
            return std::move(current.tags);
        }
#endif
        return object_storage->getObjectMetadata(path, /*with_tags=*/true).tags;
    };

    /// Returns an error if the `_tags` attached to the rows of the file describe another generation than the one read.
    auto check_tags_generation = [&](const String & read_etag, const String & read_version_id) -> std::optional<String>
    {
        if (!tags_generation)
            return std::nullopt;
        const bool both_versions_known = !tags_generation->version_id.empty() && !read_version_id.empty();
        const bool mismatch = both_versions_known
            ? tags_generation->version_id != read_version_id
            : !tags_generation->etag.empty() && !read_etag.empty() && tags_generation->etag != read_etag;
        if (!mismatch)
            return std::nullopt;
        return fmt::format(
            "The object {} was rewritten while it was read: its tags are of the generation with `ETag` {} and version '{}', "
            "but the generation with `ETag` {} and version '{}' was read",
            processed_files.back().metadata->getPath(), tags_generation->etag, tags_generation->version_id, read_etag, read_version_id);
    };

    /// The generation reported by the responses the read buffer has got so far, if it reports any.
    auto get_read_generation = [&]() -> std::optional<TagsGeneration>
    {
        const auto * provider = dynamic_cast<const IReadBufferMetadataProvider *>(reader.readBuffer());
        if (!provider)
            return std::nullopt;
        auto etag = provider->getMetadata("etag");
        if (!etag.has_value())
            return std::nullopt;
        TagsGeneration generation{.etag = etag->safeGet<String>(), .version_id = {}};
        if (auto version_id = provider->getMetadata("version_id"); version_id.has_value())
            generation.version_id = version_id->safeGet<String>();
        return generation;
    };

#if USE_AWS_S3
    /// Claims the current S3 version of the file with a `HEAD`; returns an error if it was rewritten or removed.
    auto claim_current_version = [&](const String & path) -> std::optional<String>
    {
        const auto * s3_storage_ptr = dynamic_cast<const S3ObjectStorage *>(object_storage.get());
        if (!s3_storage_ptr)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Object storage of type S3 is not an `S3ObjectStorage`");
        const auto & s3_storage = *s3_storage_ptr;
        /// A version selected by the URL is immutable and is the one consumed. Its `ETag` differs from the listed
        /// one, which describes the latest version.
        const auto selected_version_id = s3_storage.getURI().version_id;
        const auto current = s3_storage.tryGetObjectVersionMetadata(path, selected_version_id, /*with_tags=*/false);
        if (!current || (selected_version_id.empty() && current->etag != processed_files.back().etag))
            return fmt::format(
                "The object {} was rewritten or removed after it was listed (listed `ETag`: {}, current `ETag`: {})",
                path, processed_files.back().etag, current ? current->etag : "none");
        processed_files.back().etag = current->etag;
        processed_files.back().version_id = current->version_id;
        return std::nullopt;
    };
#endif

    auto reserve_file = [&]
    {
        if (!commit_settings.max_processed_files_before_commit
            || progress->processed_files.fetch_add(1) < commit_settings.max_processed_files_before_commit)
            return true;

        LOG_DEBUG(log, "Number of max processed files before commit reached "
                "(rows: {}, bytes: {}, files: {}, time: {:.3f})",
                progress->processed_rows.load(), progress->processed_bytes.load(),
                progress->processed_files.load(), progress->elapsed_time.elapsedSeconds());

        --progress->processed_files;
        return false;
    };

    /// A failed file keeps its place in the batch, so the batch can be full after it.
    auto is_batch_full = [&]
    {
        return (commit_settings.max_processed_files_before_commit
                && progress->processed_files >= commit_settings.max_processed_files_before_commit)
            || (commit_settings.max_processing_time_sec_before_commit
                && progress->elapsed_time.elapsedSeconds() >= static_cast<double>(commit_settings.max_processing_time_sec_before_commit));
    };

    /// In ordered mode without buckets a claimed file must be committed by this INSERT.
    const bool reserve_before_claim = mode == ObjectStorageQueueMode::ORDERED && !file_iterator->useBucketsForProcessing();

    while (true)
    {
        if (is_direct_select && streaming_storage.isConsumeCancelRequested(cancel_epoch))
            throw Exception(ErrorCodes::QUERY_WAS_CANCELLED, "Consumption aborted by SYSTEM STOP or SYSTEM CANCEL");

        if (isCancelled())
        {
            if (reader)
                reader.cancel();

            /// Are there any started, but not finished files?
            if (processed_files.empty() || processed_files.back().state != FileState::Processing)
            {
                LOG_DEBUG(
                    log, "Reader was cancelled "
                    "(processed files: {}, last processed file state: {})",
                    processed_files.size(),
                    processed_files.empty() ? "None" : magic_enum::enum_name(processed_files.back().state));
                /// No unfinished files, just stop processing.
                break;
            }

            auto started_file = processed_files.back().metadata;
            /// Something must have been already read.
            chassert(started_file->getFileStatus()->processed_rows > 0);
            /// Mark file as Cancelled, such files will not be set as Failed.
            processed_files.back().state = FileState::Cancelled;
            /// Throw exception to avoid inserting half processed file to destination table.
            throw Exception(
                ErrorCodes::QUERY_WAS_CANCELLED,
                "Processing was cancelled (having unfinished file: {})", started_file->getPath());
        }

        if (shutdown_called)
        {
            LOG_TEST(log, "Shutdown was called"); /// test_drop_table depends on this log message

            /// Are there any started, but not finished files?
            if (processed_files.empty() || processed_files.back().state != FileState::Processing)
            {
                LOG_DEBUG(
                    log, "Shutdown was called "
                    "(processed files: {}, last processed file state: {})",
                    processed_files.size(),
                    processed_files.empty() ? "None" : magic_enum::enum_name(processed_files.back().state));
                /// No unfinished files, just stop processing.
                break;
            }

            auto started_file = processed_files.back().metadata;
            /// Aborting re-reads the file from offset 0 on next start, duplicating
            /// any rows already inserted. Only safe when dedup will drop those rows,
            /// or when the table is being dropped (no retry).
            if (table_is_being_dropped || is_deduplication_v2)
            {
                chassert(started_file->getFileStatus()->processed_rows > 0);
                processed_files.back().state = FileState::Cancelled;
                throw Exception(
                    ErrorCodes::QUERY_WAS_CANCELLED,
                    "{} (having unfinished file: {})",
                    table_is_being_dropped ? "Table is being dropped" : "Shutdown was called",
                    started_file->getPath());
            }

            LOG_DEBUG(log, "Shutdown called, but file {} is partially processed ({} rows). "
                     "Will process the file fully and then shutdown (dedup off).",
                     started_file->getPath(), started_file->getFileStatus()->processed_rows.load());
        }

        FileMetadataPtr file_metadata;
        if (reader)
        {
            chassert(processed_files.back().state == FileState::Processing, toString(processed_files.back().state));
            chassert(
                processed_files.back().metadata->getPath() == reader.getObjectInfo()->getPath(),
                fmt::format("Mismatch {} vs {}", processed_files.back().metadata->getPath(),
                            reader.getObjectInfo()->getPath()));

            file_metadata = processed_files.back().metadata;
        }
        else
        {
            if (shutdown_called)
            {
                LOG_DEBUG(
                    log, "Shutdown was called "
                    "(processed files: {}, last processed file state: {})",
                    processed_files.size(),
                    processed_files.empty() ? "None" : magic_enum::enum_name(processed_files.back().state));
                /// Stop processing.
                break;
            }

            if (reserve_before_claim && !reserve_file())
                break;

            const auto context = getContext();
            const auto last_object_iterator = std::make_shared<LastObjectIterator>(file_iterator);
            try
            {
                reader = StorageObjectStorageSource::createReader(
                    processor_id,
                    storage_id,
                    /* query_condition_cache_table_id */ UUIDHelpers::Nil,
                    last_object_iterator,
                    configuration,
                    object_storage,
                    read_from_format_info,
                    format_settings,
                    context,
                    nullptr,
                    log,
                    max_block_size,
                    parser_shared_resources,
                    nullptr,
                    /* need_only_count */ false);
            }
            catch (...)
            {
                /// The iterator could already take a file out of the listing, and it is not in `processed_files`.
                failed_without_file = true;

                /// A cancelled read is not a failure of the file.
                const auto * failed_object = dynamic_cast<const ObjectStorageQueueObjectInfo *>(last_object_iterator->last_object.get());
                const auto code = getCurrentExceptionCode();
                if (!failed_object || code == ErrorCodes::QUERY_WAS_CANCELLED)
                    throw;

                /// `createReader` took the file from the iterator, but failed to open it.
                const auto message = getCurrentExceptionMessage(true);
                if (isGenerationChangedCode(code))
                {
                    /// The object was rewritten before the first read finished. Register the claimed file like a failed read,
                    /// so that it is reset and read again, and never counted as processed.
                    LOG_DEBUG(log, "The generation of {} changed while its reader was created: {}. Will reset the file",
                        failed_object->getPath(), message);
                }
                else
                {
                    LOG_ERROR(log, "Got an error while opening file {}: {}. Will set the file as failed", failed_object->getPath(), message);
                }

                /// The file takes a place in the batch, the same as a file which was opened.
                if (!reserve_before_claim && !reserve_file())
                {
                    file_iterator->returnForRetry(last_object_iterator->last_object, failed_object->file_metadata);
                    failed_without_file = false;
                    break;
                }

                /// Set the file as failed, the same as a file with a read error.
                processed_files.emplace_back(failed_object->file_metadata);
                processed_files.back().state = FileState::ErrorOnRead;
                processed_files.back().exception_during_read = message;
                processed_files.back().exception_during_read_code = code;
                ++progress->acquired_files;
                failed_without_file = false;

                /// The same as for a read error: stop in ordered mode, to preserve the order.
                if (mode == ObjectStorageQueueMode::ORDERED)
                    return {};

                reader = {};
                if (is_batch_full())
                    break;

                continue;
            }

            if (!reader)
            {
                if (reserve_before_claim && commit_settings.max_processed_files_before_commit)
                    --progress->processed_files;

                LOG_TEST(log, "No reader");
                break;
            }

            const auto * object_info = dynamic_cast<const ObjectStorageQueueObjectInfo *>(reader.getObjectInfo().get());
            file_metadata = object_info->file_metadata;

            if (!reserve_before_claim && !reserve_file())
            {
                file_iterator->returnForRetry(reader.getObjectInfo(), file_metadata);
                break;
            }

            LOG_TEST(log, "Will process file: {}", file_metadata->getPath());

            processed_files.emplace_back(file_metadata);
            tags_generation.reset();
            ++progress->acquired_files;

            if (auto object_metadata = reader.getObjectInfo()->getObjectMetadata(); object_metadata)
            {
                if (object_metadata->is_last_modified_known)
                    processed_files.back().last_modified = object_metadata->last_modified.epochTime();

                /// Remember which generation of the object is being read, for the post-processing.
                processed_files.back().bytes_size = object_metadata->size_bytes;
                processed_files.back().etag = object_metadata->etag;
                processed_files.back().version_id = object_metadata->version_id;
            }

            /// A read the iterator did not pin, because `after_processing` was altered meanwhile, is reset for a later batch.
            if (afterProcessingNeedsIngestedGeneration(object_storage->getType(), after_processing)
                && !processed_files.back().etag.empty()
                && !reader.getObjectInfo()->relative_path_with_metadata.require_read_pinned_to_generation)
            {
                const auto message = fmt::format(
                    "The read of {} was not pinned to its generation, as `after_processing` was altered while the batch was running",
                    file_metadata->getPath());
                LOG_DEBUG(log, "{}. Will reset the file", message);

                processed_files.back().state = FileState::ErrorOnRead;
                processed_files.back().exception_during_read = message;
                processed_files.back().exception_during_read_code = ErrorCodes::FILE_CHANGED_DURING_READ;

                if (mode == ObjectStorageQueueMode::ORDERED)
                    return {};

                reader = {};
                progress->processed_files -= 1;
                continue;
            }

            /// Fail closed: if `after_processing` needs the ingested generation but the listing carried no `ETag`,
            /// fail the file like a failed read so it is never committed as processed.
            if (afterProcessingNeedsIngestedGeneration(object_storage->getType(), after_processing)
                && processed_files.back().etag.empty())
            {
                const auto message = fmt::format(
                    "The generation (`ETag`) of the object {} is not reported by the listing of the endpoint, "
                    "while `after_processing = '{}'` has to act on exactly the generation that was ingested. "
                    "The file is not read",
                    file_metadata->getPath(), ObjectStorageQueueTableMetadata::actionToString(after_processing));
                LOG_ERROR(log, "{}. Will set the file as failed", message);

                processed_files.back().state = FileState::ErrorOnRead;
                processed_files.back().exception_during_read = message;
                processed_files.back().exception_during_read_code = ErrorCodes::INCORRECT_DATA;

                if (mode == ObjectStorageQueueMode::ORDERED)
                {
                    /// Stop processing and commit what is already processed,
                    /// because we must preserve order.
                    return {};
                }

                /// Continue processing. This failed file will be committed along with processed files.
                reader = {};
                progress->processed_files -= 1;
                continue;
            }

#if USE_AWS_S3
            /// `One` does not read the object, so claim its version before the row is emitted and reset the file on a change.
            if (object_storage->getType() == ObjectStorageType::S3
                && afterProcessingNeedsIngestedGeneration(object_storage->getType(), after_processing)
                && dynamic_cast<const EmptyReadBuffer *>(reader.readBuffer()))
            {
                if (auto message = claim_current_version(file_metadata->getPath()))
                {
                    LOG_DEBUG(log, "{}. Will reset the file", *message);
                    processed_files.back().state = FileState::ErrorOnRead;
                    processed_files.back().exception_during_read = *message;
                    processed_files.back().exception_during_read_code = ErrorCodes::S3_OBJECT_CHANGED_DURING_READ;

                    if (mode == ObjectStorageQueueMode::ORDERED)
                        return {};

                    reader = {};
                    progress->processed_files -= 1;
                    continue;
                }
            }
#endif

            /// Tags are not fetched during listing (it lists with with_tags = false), so populate
            /// them on demand here, once per file, only when _tags is requested. Must run after
            /// emplace_back so a fetch failure fails the already-claimed file through the normal
            /// commit accounting instead of leaving it orphaned.
            if (read_from_format_info.requested_virtual_columns.contains("_tags"))
            {
                if (const auto & object_info_for_tags = reader.getObjectInfo())
                {
                    auto metadata_with_tags = object_info_for_tags->getObjectMetadata();
                    if (metadata_with_tags && metadata_with_tags->tags.empty())
                    {
                        try
                        {
                            fiu_do_on(FailPoints::object_storage_queue_fail_tags_fetch, {
                                throw Exception(
                                    ErrorCodes::UNKNOWN_EXCEPTION,
                                    "Failpoint-triggered tag fetch failure for file: {}", file_metadata->getPath());
                            });

                            FailPointInjection::pauseFailPoint(FailPoints::object_storage_queue_pause_before_tags_fetch);

                            metadata_with_tags->tags = fetch_tags_of_consumed_version(object_info_for_tags->getPath(), *metadata_with_tags);
                            object_info_for_tags->setObjectMetadata(*metadata_with_tags);

                            FailPointInjection::pauseFailPoint(FailPoints::object_storage_queue_pause_after_tags_fetch);
                        }
                        catch (...)
                        {
                            /// This file's rows were never pulled, so this is a read-path
                            /// failure, not an insert failure: tag it the same way the
                            /// pull-error handler below does, so prepareCommitRequests later
                            /// labels it "read" instead of "insert". Rethrow immediately -
                            /// only the label changes, not how this failure is handled.
                            processed_files.back().state = FileState::ErrorOnRead;
                            processed_files.back().exception_during_read = getCurrentExceptionMessage(true);
                            processed_files.back().exception_during_read_code = getCurrentExceptionCode();
                            throw;
                        }
                    }
                }
            }
        }

        chassert(file_metadata);
        auto file_status = file_metadata->getFileStatus();
        const auto & path = file_metadata->getPath();

        LOG_TEST(log, "Processing file: {}", path);

        /// Simulates a mid-file cancellation (KILL QUERY, server shutdown
        /// reaching the executor). Must throw outside the inner try-catch so
        /// the exception reaches `generate()` rather than being converted to
        /// `FileState::ErrorOnRead` by the pull-error handler below.
        if (file_status->processed_rows > 0)
        {
            fiu_do_on(FailPoints::object_storage_queue_cancel_in_generate, {
                processed_files.back().state = FileState::Cancelled;
                throw Exception(
                    ErrorCodes::QUERY_WAS_CANCELLED,
                    "Failpoint-triggered cancellation (having unfinished file: {})", path);
            });

            /// Park `generateImpl` here long enough for a concurrent server shutdown
            /// to set `shutdown_called`, so the next loop iteration enters the
            /// shutdown-handling branch above with the current file in `Processing`
            /// state. Used by the dedup-off regression test.
            fiu_do_on(FailPoints::object_storage_queue_sleep_in_generate, {
                sleepForSeconds(5);
            });
        }

        Chunk chunk;
        bool result = false;

        try
        {
            if (file_status->processed_rows > 0)
            {
                fiu_do_on(FailPoints::object_storage_queue_fail_in_the_middle_of_file, {
                    throw Exception(
                        ErrorCodes::UNKNOWN_EXCEPTION,
                        "Failed to read file. Processed rows: {}", file_status->processed_rows.load());
                });
            }

            auto timer = DB::CurrentThread::getProfileEvents().timer(ProfileEvents::ObjectStorageQueuePullMicroseconds);

            result = reader.pull(chunk);
        }
        catch (...)
        {
            const auto message = getCurrentExceptionMessage(true);
            LOG_ERROR(
                log,
                "Got an error while pulling chunk: {}. Will set file {} as failed (processed rows: {})",
                message, path, file_status->processed_rows.load());

            processed_files.back().state = FileState::ErrorOnRead;
            processed_files.back().exception_during_read = message;
            processed_files.back().exception_during_read_code = getCurrentExceptionCode();

             if (file_status->processed_rows > 0)
             {
                 /// Fail the whole insert.
                 throw;
             }

            if (mode == ObjectStorageQueueMode::ORDERED)
            {
                /// Stop processing and commit what is already processed.
                /// because we must preserve order.
                return {};
            }
            else
            {
                /// Continue processing, unless the batch is full.
                /// This failed file will be committed along with processed files.
                reader = {};
                if (is_batch_full())
                    break;

                continue;
            }
        }

        if (result)
        {
            /// The tags were fetched before the read reported its generation. Check them against the generation of the
            /// rows before the rows escape: a rewrite in between attaches the tags of another generation to them.
            /// The read has got a response by now, as it produced rows. A read that reports no generation (`One` reads
            /// no bytes) consumed the generation recorded for the file: the claimed one, or else the listed one.
            if (tags_generation)
            {
                auto read_generation = get_read_generation();
                if (!read_generation)
                    read_generation = TagsGeneration{.etag = processed_files.back().etag, .version_id = processed_files.back().version_id};
                auto message = check_tags_generation(read_generation->etag, read_generation->version_id);
                if (message)
                {
                    processed_files.back().state = FileState::ErrorOnRead;
                    processed_files.back().exception_during_read = *message;
                    processed_files.back().exception_during_read_code = ErrorCodes::S3_OBJECT_CHANGED_DURING_READ;

                    /// Earlier rows of the file are already in the insert, so fail the whole insert.
                    if (file_status->processed_rows > 0)
                        throw Exception(ErrorCodes::S3_OBJECT_CHANGED_DURING_READ, "{}", *message);

                    LOG_DEBUG(log, "{}. Will reset the file", *message);
                    if (mode == ObjectStorageQueueMode::ORDERED)
                        return {};

                    reader = {};
                    progress->processed_files -= 1;
                    continue;
                }
            }

            const auto & object_metadata = reader.getObjectInfo()->getObjectMetadata();
            const auto row_offset = file_status->processed_rows.load();

            std::string dedup_token;
            if (is_deduplication_v2)
            {
                /// Etag is quoted for some reason.
                std::string etag = object_metadata->etag;
                if (etag.size() > 2 && etag.front() == '\"' && etag.back() == '\"')
                    etag = etag.substr(1, etag.size() - 2);

                /// Create unique token per chunk: etag + row offset
                dedup_token = fmt::format("{}:{}", etag, row_offset);

                auto deduplication_info = DeduplicationInfo::create(/*async_insert*/true);
                deduplication_info->setUserToken(dedup_token, chunk.getNumRows());
                chunk.getChunkInfos().add(std::move(deduplication_info));
            }

            LOG_TEST(log, "Read {} rows from file {} (file offset: {}, deduplication token for chunk: {})",
                     chunk.getNumRows(), path, row_offset, dedup_token);

            file_status->processed_rows += chunk.getNumRows();
            progress->processed_rows += chunk.getNumRows();
            progress->processed_bytes += chunk.bytes();

            ProfileEvents::increment(ProfileEvents::ObjectStorageQueueReadRows, chunk.getNumRows());
            ProfileEvents::increment(ProfileEvents::ObjectStorageQueueReadBytes, chunk.bytes());

            if (!read_from_format_info.hive_partition_columns_to_read_from_file_path.empty())
            {
                HivePartitioningUtils::addPartitionColumnsToChunk(
                    chunk,
                    read_from_format_info.hive_partition_columns_to_read_from_file_path,
                    path,
                    format_settings,
                    getContext());
            }

            VirtualColumnUtils::addRequestedFileLikeStorageVirtualsToChunk(
                chunk,
                read_from_format_info.requested_virtual_columns,
                {
                    .path = path,
                    .storage_id = storage_id,
                    .size = object_metadata->size_bytes,
                    .last_modified = object_metadata->last_modified,
                    .etag = &(object_metadata->etag),
                    .tags = &(object_metadata->tags),
                },
                getContext(),
                format_settings);

            return chunk;
        }

        ProfileEvents::increment(ProfileEvents::ObjectStorageQueueReadFiles);

        LOG_DEBUG(log,
                 "Processed file {}. Total processed files: {}, processed rows: {}, processed bytes: {}",
                 path, progress->processed_files.load(), progress->processed_rows.load(), progress->processed_bytes.load());

        [[maybe_unused]] bool read_got_response = false;
        if (auto * read_buf = reader.readBuffer())
        {
            if (const auto * provider = dynamic_cast<const IReadBufferMetadataProvider *>(read_buf))
            {
                /// The read is pinned by ETag, not by version: this may be a same-byte re-upload of the listed version.
                /// Post-processing then acts on it and leaves the listed version at the key.
                if (auto val = provider->getMetadata("version_id"); val.has_value())
                    processed_files.back().version_id = val->safeGet<String>();
                /// The `ETag` must describe the same version. It differs from the listed one when the URL selects an older
                /// version with an explicit `versionId`: the listing describes the latest version, the read the selected one.
                /// An unpinned read is not validated against the listed `ETag`, so without this post-processing would compare
                /// the selected version with the listed `ETag` and never succeed.
                if (auto val = provider->getMetadata("etag"); val.has_value())
                {
                    processed_files.back().etag = val->safeGet<String>();
                    read_got_response = true;
                }
            }
        }

#if USE_AWS_S3
        /// A read that got no response (an empty object) never learns the S3 version it consumed; `One` was claimed above.
        /// Claim the current version with a `HEAD`, or post-processing would act on the whole key.
        if (object_storage->getType() == ObjectStorageType::S3
            && afterProcessingNeedsIngestedGeneration(object_storage->getType(), after_processing)
            && !read_got_response && processed_files.back().version_id.empty()
            && !dynamic_cast<const EmptyReadBuffer *>(reader.readBuffer()))
        {
            if (auto message = claim_current_version(path))
            {
                processed_files.back().state = FileState::ErrorOnRead;
                processed_files.back().exception_during_read = *message;
                processed_files.back().exception_during_read_code = ErrorCodes::S3_OBJECT_CHANGED_DURING_READ;

                /// The rows of the file are already in the insert, so fail the whole insert.
                if (file_status->processed_rows > 0)
                    throw Exception(ErrorCodes::S3_OBJECT_CHANGED_DURING_READ, "{}", *message);

                LOG_DEBUG(log, "{}. Will reset the file", *message);
                if (mode == ObjectStorageQueueMode::ORDERED)
                    return {};

                reader = {};
                progress->processed_files -= 1;
                continue;
            }
        }
#endif

        /// Each chunk was checked before it was returned; this covers a file without rows and a response of the read
        /// received after its last chunk.
        if (auto message = check_tags_generation(processed_files.back().etag, processed_files.back().version_id))
        {
            processed_files.back().state = FileState::ErrorOnRead;
            processed_files.back().exception_during_read = *message;
            processed_files.back().exception_during_read_code = ErrorCodes::S3_OBJECT_CHANGED_DURING_READ;

            /// The rows of the file are already in the insert, so fail the whole insert.
            if (file_status->processed_rows > 0)
                throw Exception(ErrorCodes::S3_OBJECT_CHANGED_DURING_READ, "{}", *message);

            LOG_DEBUG(log, "{}. Will reset the file", *message);
            if (mode == ObjectStorageQueueMode::ORDERED)
                return {};

            reader = {};
            progress->processed_files -= 1;
            continue;
        }

        processed_files.back().state = FileState::Processed;
        file_status->setProcessingEndTime();
        file_status = nullptr;
        reader = {};

        if (commit_settings.max_processed_files_before_commit
            && progress->processed_files >= commit_settings.max_processed_files_before_commit)
        {
            LOG_DEBUG(log, "Number of max processed files before commit reached "
                      "(rows: {}, bytes: {}, files: {}, time: {:.3f})",
                      progress->processed_rows.load(), progress->processed_bytes.load(), progress->processed_files.load(), progress->elapsed_time.elapsedSeconds());
            break;
        }

        if (commit_settings.max_processed_rows_before_commit
            && progress->processed_rows >= commit_settings.max_processed_rows_before_commit)
        {
            LOG_DEBUG(log, "Number of max processed rows before commit reached "
                      "(rows: {}, bytes: {}, files: {}, time: {:.3f})",
                      progress->processed_rows.load(), progress->processed_bytes.load(), progress->processed_files.load(), progress->elapsed_time.elapsedSeconds());
            break;
        }

        if (commit_settings.max_processed_bytes_before_commit
            && progress->processed_bytes >= commit_settings.max_processed_bytes_before_commit)
        {
            LOG_DEBUG(log, "Number of max processed bytes before commit reached "
                      "(rows: {}, bytes: {}, files: {}, time: {:.3f})",
                      progress->processed_rows.load(), progress->processed_bytes.load(), progress->processed_files.load(), progress->elapsed_time.elapsedSeconds());
            break;
        }

        if (commit_settings.max_processing_time_sec_before_commit
            && progress->elapsed_time.elapsedSeconds() >= static_cast<double>(commit_settings.max_processing_time_sec_before_commit))
        {
            LOG_DEBUG(log, "Max processing time before commit reached "
                      "(rows: {}, bytes: {}, files: {}, time: {:.3f})",
                      progress->processed_rows.load(), progress->processed_bytes.load(), progress->processed_files.load(), progress->elapsed_time.elapsedSeconds());
            break;
        }

    }

    return {};
}

void ObjectStorageQueueSource::prepareCommitRequests(
    Coordination::Requests & requests,
    bool insert_succeeded,
    StoredObjects & successful_files,
    PartitionLastProcessedFileInfoMap & file_map,
    LastProcessedFileInfoMapPtr created_nodes,
    const std::string & exception_message,
    int error_code,
    const std::map<size_t, String> & reread_paths_per_bucket)
{
    if (processed_files.empty())
        return;

    LOG_TEST(
        log,
        "Having {} files to set as {}",
        processed_files.size(),
        insert_succeeded ? "Processed" : "Failed");

    const bool is_ordered_mode = mode == ObjectStorageQueueMode::ORDERED;
    const bool use_buckets_for_processing = file_iterator->useBucketsForProcessing();
    const bool has_partitioning = files_metadata->getPartitioningMode() != ObjectStorageQueuePartitioningMode::NONE;
    std::map<size_t, size_t> last_processed_file_idx_per_bucket;
    /// A key above a file that is read again must not move the pointer past it, so it is committed like a non-last key.
    auto is_above_reread_path = [&](const FileMetadataPtr & file_metadata)
    {
        const auto bucket = use_buckets_for_processing ? file_metadata->getBucket() : 0;
        const auto it = reread_paths_per_bucket.find(bucket);
        return it != reread_paths_per_bucket.end() && file_metadata->getPath() > it->second;
    };

    /// For Ordered mode collect a map: bucket_id -> max_processed_path.
    /// If no buckets are used, we still do this for Ordered mode,
    /// just consider there will be only one bucket with id 0.
    if (insert_succeeded && is_ordered_mode)
    {
        for (size_t i = 0; i < processed_files.size(); ++i)
        {
            const auto & file_metadata = processed_files[i].metadata;
            const auto & file_path = file_metadata->getPath();
            const auto bucket = use_buckets_for_processing ? file_metadata->getBucket() : 0;

            if (processed_files[i].state != FileState::Processed || is_above_reread_path(file_metadata))
                continue;

            auto [it, inserted] = last_processed_file_idx_per_bucket.emplace(bucket, i);
            if (!inserted
                && file_path > processed_files[it->second].metadata->getPath())
            {
                it->second = i;
            }
        }
    }

    /// We do not want to reduce retry count on certain errors,
    /// because their incidence does not depend on the user.
    /// `QUERY_WAS_CANCELLED` is included because cancellation (shutdown,
    /// `KILL QUERY`) is never the file's fault — a file should not burn a
    /// retry just because the server happened to be restarting, and the
    /// processing node should be reset rather than transitioned to `Failed`.
    const bool reduce_retry_count = !(error_code == ErrorCodes::TOO_MANY_PARTS
                                      || error_code == ErrorCodes::TABLE_IS_BEING_RESTARTED
                                      || error_code == ErrorCodes::TABLE_IS_READ_ONLY
                                      || error_code == ErrorCodes::QUERY_WAS_CANCELLED);

    /// Count successfully processed files in a failed batch.
    /// If the batch had multiple files, don't reduce retry counts:
    /// the failure may have been caused by just one bad file.
    /// The batch will be halved on the next iteration until the bad file is alone.
    size_t processed_count = 0;
    if (!insert_succeeded && reduce_retry_count)
    {
        for (const auto & processed_file : processed_files)
            if (processed_file.state == FileState::Processed)
                ++processed_count;
    }

    for (size_t i = 0; i < processed_files.size(); ++i)
    {
        const auto & [file_state, file_metadata, exception_during_read, exception_during_read_code, last_modified_, bytes_size, etag, version_id] = processed_files[i];
        switch (file_state)
        {
            case FileState::Processed:
            {
                chassert(exception_during_read.empty());
                if (insert_succeeded)
                {
                    if (is_ordered_mode)
                    {
                        /// For Ordered mode we need to commit as Processed
                        /// only one max_processed_file per each bucket,
                        /// for all other files we only remove Processing nodes.
                        const auto bucket = use_buckets_for_processing ? file_metadata->getBucket() : 0;
                        const auto last_it = last_processed_file_idx_per_bucket.find(bucket);
                        if (last_it != last_processed_file_idx_per_bucket.end() && last_it->second == i)
                        {
                            file_metadata->prepareProcessedRequests(requests, created_nodes);
                        }
                        else
                        {
                            file_metadata->prepareResetProcessingRequests(requests);
                        }
                        if (has_partitioning && !is_above_reread_path(file_metadata))
                            file_metadata->preparePartitionProcessedMap(file_map);
                    }
                    else
                    {
                        file_metadata->prepareProcessedRequests(requests);
                    }
                    /// The post-processing acts on the generation that was ingested, not on
                    /// whatever the path holds by then.
                    StoredObject ingested_generation(file_metadata->getPath(), /* local_path */ "", bytes_size);
                    ingested_generation.etag = etag;
                    ingested_generation.version_id = version_id;
                    successful_files.push_back(std::move(ingested_generation));
                }
                else
                {
                    ProfileEvents::increment(ProfileEvents::ObjectStorageQueueExceptionsDuringInsert);
                    DimensionalMetrics::add(
                        DimensionalMetrics::ObjectStorageQueueFailures,
                        {storage_id.getDatabaseName(), storage_id.getTableName(), "insert", String(ErrorCodes::getName(error_code))});

                    file_metadata->prepareFailedRequests(
                        requests,
                        exception_message,
                        reduce_retry_count && processed_count <= 1);
                }
                break;
            }
            case FileState::Cancelled: [[fallthrough]];
            case FileState::Processing:
            {
                chassert(exception_during_read.empty());
                if (insert_succeeded)
                {
                    throw Exception(
                        ErrorCodes::LOGICAL_ERROR,
                        "Unexpected state {} of file {} while insert succeeded",
                        file_state, file_metadata->getPath());
                }

                if (file_state == FileState::Cancelled)
                    ProfileEvents::increment(ProfileEvents::ObjectStorageQueueCancelledFiles);
                else
                    ProfileEvents::increment(ProfileEvents::ObjectStorageQueueExceptionsDuringInsert);

                if (file_state != FileState::Cancelled)
                    DimensionalMetrics::add(
                        DimensionalMetrics::ObjectStorageQueueFailures,
                        {storage_id.getDatabaseName(), storage_id.getTableName(), "insert", String(ErrorCodes::getName(error_code))});

                file_metadata->prepareFailedRequests(
                    requests,
                    exception_message,
                    reduce_retry_count && processed_count <= 1);
                break;
            }
            case FileState::ErrorOnRead:
            {
                ProfileEvents::increment(ProfileEvents::ObjectStorageQueueExceptionsDuringRead);
                DimensionalMetrics::add(
                    DimensionalMetrics::ObjectStorageQueueFailures,
                    {storage_id.getDatabaseName(), storage_id.getTableName(), "read", String(ErrorCodes::getName(exception_during_read_code))});

                chassert(!exception_during_read.empty());
                const bool reread = isRereadAfterRewrite(processed_files[i]);
                /// Ordered mode must read the new generation before later keys move the pointer past it.
                if (is_ordered_mode && reread)
                    file_iterator->invalidate();
                file_metadata->prepareFailedRequests(requests, exception_during_read, /* reduce_retry_count */ !reread);
                break;
            }
        }
    }
}

bool ObjectStorageQueueSource::isRereadAfterRewrite(const ProcessedFile & file)
{
    if (file.state != FileState::ErrorOnRead)
        return false;
    /// A pinned read fails with `*_OBJECT_CHANGED_DURING_READ` when the object is rewritten: a race, not a bad file,
    /// so reset the processing without charging the retry budget (else the path becomes `failed`).
    const bool the_generation_was_rewritten = isGenerationChangedCode(file.exception_during_read_code);
    /// Resetting replays the path from offset 0 and duplicates rows already emitted (`deduplication_v2` tokens name the new
    /// generation), so a file that emitted rows keeps the ordinary failure handling.
    const bool a_replay_would_duplicate_rows = file.metadata->getFileStatus()->processed_rows > 0;
    return the_generation_was_rewritten && !a_replay_would_duplicate_rows;
}

void ObjectStorageQueueSource::collectRereadPaths(std::map<size_t, String> & reread_paths_per_bucket) const
{
    const bool use_buckets_for_processing = file_iterator->useBucketsForProcessing();
    for (const auto & file : processed_files)
    {
        if (!isRereadAfterRewrite(file))
            continue;
        const auto bucket = use_buckets_for_processing ? file.metadata->getBucket() : 0;
        auto [it, inserted] = reread_paths_per_bucket.emplace(bucket, file.metadata->getPath());
        if (!inserted && file.metadata->getPath() < it->second)
            it->second = file.metadata->getPath();
    }
}

void ObjectStorageQueueSource::preparePartitionProcessedRequests(
    Coordination::Requests & requests,
    const PartitionLastProcessedFileInfoMap & last_processed_file_per_partition)
{
    for (const auto & [partition_processed_path, last_processed_file_info] : last_processed_file_per_partition)
    {
        if (last_processed_file_info.exists)
        {
            requests.push_back(zkutil::makeSetRequest(
                partition_processed_path, last_processed_file_info.file_path, -1));
        }
        else
        {
            requests.push_back(zkutil::makeCreateRequest(
                partition_processed_path, last_processed_file_info.file_path, zkutil::CreateMode::Persistent));
        }
    }
}

bool ObjectStorageQueueSource::hasFilesForRetry(bool insert_succeeded) const
{
    if (failed_without_file)
        return true;

    return std::ranges::any_of(processed_files, [&](const auto & file)
    {
        if (insert_succeeded && file.state == FileState::Processed)
            return false;
        return !file.metadata->wasPermanentlyFailed();
    });
}

void ObjectStorageQueueSource::setUncertainCommit()
{
    for (auto & file : processed_files)
        file.metadata->setUncertainCommit();
}

void ObjectStorageQueueSource::releaseAfterChangedGeneration(const std::string & exception_message)
{
    /// Other modes release the batch by removing its processing nodes; here only the local claims exist.
    Coordination::Requests requests;
    for (auto & file : processed_files)
    {
        if (file.state == FileState::Processed)
        {
            /// The inserted files go back to the queue without using a retry, as in the other modes.
            file.metadata->prepareFailedRequests(requests, exception_message, /* reduce_retry_count */ false);
            file.metadata->finalizeResetProcessing();
        }
        else if (file.state == FileState::ErrorOnRead)
        {
            /// Their failure was already prepared by `prepareCommitRequests`.
            if (file.metadata->wasProcessingResetWithoutFailure())
                file.metadata->finalizeResetProcessing();
            else
                file.metadata->finalizeFailed(file.exception_during_read);
        }
    }
    chassert(requests.empty());
}

void ObjectStorageQueueSource::finalizeCommit(
    bool insert_succeeded,
    UInt64 commit_id,
    time_t commit_time,
    time_t transaction_start_time_,
    const std::string & exception_message,
    const UnorderedSetWithMemoryTracking<String> & post_processing_failed_paths)
{
    if (processed_files.empty())
        return;

    bool respect_post_processing_failed_paths = mode == ObjectStorageQueueMode::EXCLUSIVE;

    /// Files finalized as processed by this call, for the per-table metric.
    size_t finalized_processed_files = 0;

    std::exception_ptr finalize_exception;
    for (const auto & [file_state, file_metadata, exception_during_read, exception_during_read_code_, last_modified, bytes_size_, etag_, version_id_] : processed_files)
    {
        try
        {
            bool processed = false;

            switch (file_state)
            {
                case FileState::Processed:
                {
                    if (insert_succeeded)
                    {
                        if (respect_post_processing_failed_paths && post_processing_failed_paths.contains(file_metadata->getPath()))
                        {
                            /// The rows were inserted, but the after_processing action failed for
                            /// this object, so do not record it as processed.
                            file_metadata->finalizeFailed("The after_processing action did not complete");
                        }
                        else
                        {
                            file_metadata->finalizeProcessed();

                            ++finalized_processed_files;

                            if (last_modified)
                                files_metadata->updateNewestCommittedTimestamp(last_modified, storage_id);

                            processed = true;
                        }
                    }
                    else if (file_metadata->wasProcessingResetWithoutFailure())
                    {
                        /// The file was just reset for retry (processing node removed),
                        /// not actually marked as failed. This happens when reduce_retry_count
                        /// is false (e.g. due to TOO_MANY_PARTS, or when batch halving is used
                        /// to isolate a bad file).
                        file_metadata->finalizeResetProcessing();
                    }
                    else
                    {
                        file_metadata->finalizeFailed(exception_message);
                    }

                    if (file_metadata->wasPermanentlyFailed())
                        DimensionalMetrics::add(
                            DimensionalMetrics::ObjectStorageQueuePermanentlyFailedFiles,
                            {storage_id.getDatabaseName(), storage_id.getTableName()});

                    break;
                }
                case FileState::Cancelled: [[fallthrough]];
                case FileState::Processing:
                {
                    if (insert_succeeded)
                    {
                        throw Exception(
                            ErrorCodes::LOGICAL_ERROR,
                            "Unexpected state {} of file {} while insert succeeded",
                            file_state, file_metadata->getPath());
                    }

                    if (file_metadata->wasProcessingResetWithoutFailure())
                        file_metadata->finalizeResetProcessing();
                    else
                        file_metadata->finalizeFailed(exception_message);

                    if (file_metadata->wasPermanentlyFailed())
                        DimensionalMetrics::add(
                            DimensionalMetrics::ObjectStorageQueuePermanentlyFailedFiles,
                            {storage_id.getDatabaseName(), storage_id.getTableName()});

                    break;
                }
                case FileState::ErrorOnRead:
                {
                    chassert(!exception_during_read.empty());
                    /// A rewritten generation only released the processing node (see `prepareCommitRequests`); the new one is read later.
                    if (file_metadata->wasProcessingResetWithoutFailure())
                        file_metadata->finalizeResetProcessing();
                    else
                        file_metadata->finalizeFailed(exception_during_read);

                    if (file_metadata->wasPermanentlyFailed())
                        DimensionalMetrics::add(
                            DimensionalMetrics::ObjectStorageQueuePermanentlyFailedFiles,
                            {storage_id.getDatabaseName(), storage_id.getTableName()});

                    break;
                }
            }

            /// Files that were reset for retry (processing node removed without creating
            /// a Failed node) are not a real outcome — they will be picked up again on
            /// the next iteration. Skip the log entry so they do not show up as Failed
            /// in `system.s3queue_log`. They will be logged on their next attempt with
            /// the actual outcome (Processed, or genuinely Failed).
            /// A read whose pinned generation was rewritten is also reset for retry, regardless of the insert state.
            if (file_metadata->wasProcessingResetWithoutFailure())
                continue;

            appendLogElement(
                file_metadata,
                processed,
                commit_id,
                commit_time,
                transaction_start_time_);
        }
        catch (...)
        {
            tryLogCurrentException(log);
            if (!finalize_exception)
                finalize_exception = std::current_exception();
        }
    }

    if (finalized_processed_files)
        DimensionalMetrics::add(
            DimensionalMetrics::ObjectStorageQueueProcessedFiles,
            {storage_id.getDatabaseName(), storage_id.getTableName()},
            static_cast<DimensionalMetrics::Value>(finalized_processed_files));

    if (finalize_exception)
        std::rethrow_exception(finalize_exception);
}

void ObjectStorageQueueSource::commit(bool insert_succeeded, const std::string & exception_message, int error_code)
{
    /// This method is only used for SELECT query, not for streaming to materialized views.
    /// Which is defined by passing a flag commit_once_processed.

    Coordination::Requests requests;
    StoredObjects successful_objects;
    PartitionLastProcessedFileInfoMap last_processed_file_per_partition;
    /// In ordered mode a file of this source that is read again bounds which key may move the pointer.
    /// No other source of the query shares its bucket, see `ReadFromObjectStorageQueue::initializePipeline`.
    std::map<size_t, String> reread_paths_per_bucket;
    if (mode == ObjectStorageQueueMode::ORDERED)
        collectRereadPaths(reread_paths_per_bucket);
    // `created_nodes` is nullptr here, because it is required only in mutithread case,
    // when `requests` is filled with several `prepareCommitRequests` calls.
    prepareCommitRequests(
        requests,
        insert_succeeded,
        successful_objects,
        last_processed_file_per_partition,
        /* created_nodes */ nullptr,
        exception_message,
        error_code,
        reread_paths_per_bucket);
    preparePartitionProcessedRequests(requests, last_processed_file_per_partition);

    if (mode != ObjectStorageQueueMode::EXCLUSIVE && requests.empty() && successful_objects.empty())
        return;

    /// As in `StorageObjectStorageQueue::commit`: `FILE_CHANGED_DURING_READ` from post-processing means neither processed nor failed.
    UnorderedSetWithMemoryTracking<String> post_processing_failed_paths;

    if (!successful_objects.empty())
    {
        if (after_processing != ObjectStorageQueueAction::KEEP)
        {
            auto postProcessor = ObjectStorageQueuePostProcessor(
                getContext(),
                configuration->getType(),
                object_storage,
                storage_id,
                after_processing,
                after_processing_settings,
                files_metadata->getKeeperIdentity());
            try
            {
                postProcessor.process(successful_objects, post_processing_failed_paths);
            }
            catch (...)
            {
                if (mode == ObjectStorageQueueMode::EXCLUSIVE && ObjectStorageQueuePostProcessor::isChangedGeneration(getCurrentExceptionCode()))
                    releaseAfterChangedGeneration(getCurrentExceptionMessage(false));
                /// Ordered mode must read the new generation before later keys move the pointer past it.
                if (mode == ObjectStorageQueueMode::ORDERED && ObjectStorageQueuePostProcessor::isChangedGeneration(getCurrentExceptionCode()))
                    file_iterator->invalidate();
                throw;
            }

            if (mode == ObjectStorageQueueMode::EXCLUSIVE && !post_processing_failed_paths.empty())
            {
                ProfileEvents::increment(ProfileEvents::ObjectStorageQueueRemoveObjectFailures, post_processing_failed_paths.size());

                const auto commit_id = StorageObjectStorageQueue::generateCommitID();
                const auto commit_time = std::chrono::system_clock::to_time_t(std::chrono::system_clock::now());

                finalizeCommit(
                    insert_succeeded, commit_id, commit_time, transaction_start_time, exception_message, post_processing_failed_paths);

                throw Exception(
                    ErrorCodes::OBJECT_STORAGE_QUEUE_POST_PROCESSING_FAILED,
                    "The after_processing action did not complete for {} object(s): {}",
                    post_processing_failed_paths.size(), post_processing_failed_paths);
            }
        }
    }

    if (mode != ObjectStorageQueueMode::EXCLUSIVE)
    {
        auto zk_client = files_metadata->getZooKeeper();
        Coordination::Responses responses;

        auto zk_retry = ObjectStorageQueueMetadata::getKeeperRetriesControl(log);
        const auto & settings = getContext()->getSettingsRef();
        Coordination::Error code = {};
        size_t try_num = 0;
        try
        {
            zk_retry.retryLoop([&]
            {
                if (zk_retry.isRetry())
                {
                    LOG_TRACE(
                        log, "Failed to commit processed files at try {}/{}, will retry",
                        try_num, toString(settings[Setting::keeper_max_retries].value));
                }
                ++try_num;
                code = zk_client->tryMulti(requests, responses);
                fiu_do_on(FailPoints::object_storage_queue_fail_commit_after_success, {
                    if (code == Coordination::Error::ZOK)
                        throw zkutil::KeeperException::fromMessage(
                            Coordination::Error::ZCONNECTIONLOSS,
                            "Simulated connection loss after successful commit");
                });
            });
        }
        catch (const zkutil::KeeperException & e)
        {
            /// See the analogous catch in StorageObjectStorageQueue::commit(): this covers
            /// retries exhausted on a hardware error, which previously went uncounted entirely.
            DimensionalMetrics::add(
                DimensionalMetrics::ObjectStorageQueueFailures,
                {storage_id.getDatabaseName(), storage_id.getTableName(), "commit", String(magic_enum::enum_name(e.code))});

            /// A tryMulti attempt may have succeeded in Keeper before the connection dropped -
            /// the commit outcome is unknown, so destructors must check ownership before
            /// removing processing nodes (see the analogous handling in
            /// StorageObjectStorageQueue::commit()).
            setUncertainCommit();
            throw;
        }

        if (code != Coordination::Error::ZOK)
        {
            /// See the analogous comment in StorageObjectStorageQueue::commit(): prefer a stored
            /// transport error from an earlier retried attempt over this "failed after operation"
            /// replay code, if there is one.
            const auto reported_code = zk_retry.getLastKeeperErrorCode() != Coordination::Error::ZOK
                ? zk_retry.getLastKeeperErrorCode()
                : code;
            DimensionalMetrics::add(
                DimensionalMetrics::ObjectStorageQueueFailures,
                {storage_id.getDatabaseName(), storage_id.getTableName(), "commit", String(magic_enum::enum_name(reported_code))});
            if (try_num > 1)
                setUncertainCommit();
            throw zkutil::KeeperMultiException(code, requests, responses);
        }
    }

    const auto commit_id = StorageObjectStorageQueue::generateCommitID();
    const auto commit_time = std::chrono::system_clock::to_time_t(std::chrono::system_clock::now());

    finalizeCommit(insert_succeeded, commit_id, commit_time, transaction_start_time, exception_message);
    LOG_DEBUG(log, "Successfully committed {} requests", requests.size());
}

void ObjectStorageQueueSource::appendLogElement(
    const ObjectStorageQueueMetadata::FileMetadataPtr & file_metadata_,
    bool processed,
    UInt64 commit_id,
    time_t commit_time,
    time_t transaction_start_time_)
{
    if (!system_queue_log)
        return;

    const auto & file_path = file_metadata_->getPath();
    const auto & file_status = *file_metadata_->getFileStatus();

    system_queue_log->add([&](ObjectStorageQueueLogElement & element)
    {
        element = ObjectStorageQueueLogElement
        {
            .event_time = std::chrono::system_clock::to_time_t(std::chrono::system_clock::now()),
            .database = storage_id.database_name,
            .table = storage_id.table_name,
            .uuid = toString(storage_id.uuid),
            .file_name = file_path,
            .rows_processed = file_status.processed_rows,
            .status = processed ? ObjectStorageQueueLogElement::ObjectStorageQueueStatus::Processed : ObjectStorageQueueLogElement::ObjectStorageQueueStatus::Failed,
            .processing_start_time = file_status.processing_start_time,
            .processing_end_time = file_status.processing_end_time,
            .exception = file_status.getException(),
            .commit_id = commit_id,
            .commit_time = commit_time,
            .transaction_start_time = transaction_start_time_,
            .get_object_time_ms = file_status.get_object_time_ms,
        };
    });
}

}
