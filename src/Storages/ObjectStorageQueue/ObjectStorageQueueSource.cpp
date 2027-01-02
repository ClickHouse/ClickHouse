#include "config.h"
#include <base/sleep.h>
#include <Common/CurrentThread.h>

#include <Common/Exception.h>
#include <Common/ErrorCodes.h>
#include <Common/ProfileEvents.h>
#include <Common/DimensionalMetrics.h>
#include <Common/FailPoint.h>
#include <Common/LockMemoryExceptionInThread.h>
#include <Common/CurrentMetrics.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/logger_useful.h>
#include <Common/parseGlobs.h>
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
    extern const char object_storage_queue_fail_tags_fetch[];
    extern const char object_storage_queue_pause_after_blocked_files_replay_cap[];
    extern const char object_storage_queue_fail_bucket_acquisition[];
    extern const char object_storage_queue_fail_recheck_batch_extraction[];
    extern const char object_storage_queue_fail_ordering_barrier_hand_off[];
}

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int QUERY_WAS_CANCELLED;
    extern const int BAD_ARGUMENTS;
    extern const int CANNOT_COMPILE_REGEXP;
    extern const int UNKNOWN_EXCEPTION;
    extern const int TOO_MANY_PARTS;
    extern const int TABLE_IS_READ_ONLY;
    extern const int TABLE_IS_BEING_RESTARTED;
    extern const int OBJECT_STORAGE_QUEUE_POST_PROCESSING_FAILED;
    extern const int FAULT_INJECTED;
}

namespace
{

/// Adds a value to the entry of `domain` in a per-domain map, the readers of which rely on every
/// entry being nonempty (e.g. they dereference `begin` of a set). A new entry is filled before it
/// is published, so if an allocation throws, the map is left unchanged instead of holding an
/// empty entry which another thread could observe after the lock is released by the unwinding.
template <typename Map, typename Insert>
void insertIntoDomainEntry(Map & map, const typename Map::key_type & domain, Insert && insert)
{
    if (const auto it = map.find(domain); it != map.end())
    {
        insert(it->second);
        return;
    }

    typename Map::mapped_type entry;
    insert(entry);
    map.emplace(domain, std::move(entry));
}

/// Whether the entry of `domain` in a per-domain map of ordered paths has a path smaller than `path`.
template <typename Map>
bool hasSmallerPathInDomain(const Map & map, const typename Map::key_type & domain, const std::string & path)
{
    const auto it = map.find(domain);
    return it != map.end() && !it->second.empty() && *it->second.begin() < path;
}

}

ObjectStorageQueueSource::ObjectStorageQueueObjectInfo::ObjectStorageQueueObjectInfo(
    const ObjectInfo & object_info, ObjectStorageQueueMetadata::FileMetadataPtr file_metadata_)
    : ObjectInfo(RelativePathWithMetadata{object_info.getPath(), object_info.getObjectMetadata()})
    , file_metadata(file_metadata_)
{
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
    if (!iterator_invalidated)
    {
        std::lock_guard lock(mutex);
        LOG_TEST(log, "Iterator finished: {}, objects to retry: {}", iterator_finished.load(), objects_to_retry.size());
        if (!iterator_finished
            || !std::all_of(keys_cache_per_bucket.begin(), keys_cache_per_bucket.end(), [](const auto & v) { return v.second->keys.empty(); })
            || !objects_to_retry.empty())
            return false;
    }

    /// Ordered mode: a file handed out by this iterator can still turn out to be foreign-held.
    /// The streaming task replaces a finished iterator, and the replacement does not know about
    /// such a file: it could commit a later file of the domain and advance the `processed` pointer
    /// past it. Wait for the outcomes, after which `inheritForeignProcessingRechecks` keeps
    /// a foreign-held file as a blocker of its domain in the replacement.
    waitAllSetProcessingResolved();
    return true;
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
            std::vector<std::string> taken_replays;
            /// Files skipped earlier because of a fresh foreign `processing` observation are
            /// rechecked at the first batch boundary after the observation expires, without
            /// waiting for the rest of the listing pass (it can take much longer than the TTL).
            /// A batch of rechecks is followed by a listing batch, so that the listing keeps
            /// progressing even if the rechecks keep becoming due.
            const bool rechecks_first = listing_exhausted || !std::exchange(last_batch_was_recheck, false);
            if (rechecks_first)
                new_batch = takeDueForeignProcessingRechecks(taken_replays);

            std::optional<RelativePathsWithMetadata> result;
            if (new_batch.empty() && !listing_exhausted)
            {
                result = object_storage_iterator->getCurrentBatchAndScheduleNext();
                if (!result.has_value())
                {
                    listing_exhausted = true;
                    if (!rechecks_first)
                        new_batch = takeDueForeignProcessingRechecks(taken_replays);
                }
            }

            if (!result.has_value())
            {
                if (new_batch.empty())
                {
                    is_finished = true;
                    return {};
                }

                last_batch_was_recheck = true;
                LOG_TEST(log, "Rechecking {} files whose foreign `processing` observation expired", new_batch.size());
            }
            else
            {

                LOG_TEST(log, "Received batch of size: {}", result->size());

                std::transform(
                    result->begin(),
                    result->end(),
                    std::back_inserter(new_batch),
                    [&](const std::shared_ptr<RelativePathWithMetadata> & object) { return std::make_shared<ObjectInfo>(*object); });
                ProfileEvents::increment(ProfileEvents::ObjectStorageQueueListedFiles, new_batch.size());

                /// A file taken over from the previous iterator is listed again by this pass:
                /// drop any pending recheck of it (the inherited copy, or the one queued again
                /// after the inherited copy was rechecked), the listed one goes through the
                /// regular filtering.
                if (!inherited_foreign_processing_rechecks.empty())
                {
                    /// Everything which can throw (path copies, ordering domains) is computed first,
                    /// the iterator state is mutated only afterwards by non-throwing operations:
                    /// the iterator is retained across polling cycles, so a half-compacted queue
                    /// (with moved-from entries) would be dereferenced by the next cycle.
                    std::unordered_set<std::string> relisted;
                    for (const auto & object_info : new_batch)
                    {
                        auto path = object_info->getPath();
                        if (inherited_foreign_processing_rechecks.contains(path))
                            relisted.insert(std::move(path));
                    }
                    if (!relisted.empty())
                    {
                        std::vector<char> remove(foreign_processing_files_to_recheck.size(), false);
                        std::vector<std::pair<OrderingDomain, std::string>> replays_to_forget;
                        for (size_t i = 0; i < foreign_processing_files_to_recheck.size(); ++i)
                        {
                            const auto & pending = foreign_processing_files_to_recheck[i];
                            auto path = pending.object->getPath();
                            if (!relisted.contains(path))
                                continue;
                            remove[i] = true;
                            /// The inherited recheck could have become a replay in the meantime:
                            /// its ordering barrier goes away with it.
                            if (pending.is_replay)
                            {
                                auto domain = getOrderingDomain(path);
                                replays_to_forget.emplace_back(std::move(domain), std::move(path));
                            }
                        }

                        /// Nothing below throws.
                        for (const auto & path : relisted)
                            inherited_foreign_processing_rechecks.erase(path);
                        for (const auto & [domain, path] : replays_to_forget)
                            forgetPendingReplay(domain, path);

                        size_t kept = 0;
                        for (size_t i = 0; i < foreign_processing_files_to_recheck.size(); ++i)
                        {
                            if (remove[i])
                                continue;
                            if (kept != i)
                                foreign_processing_files_to_recheck[kept] = std::move(foreign_processing_files_to_recheck[i]);
                            ++kept;
                        }
                        foreign_processing_files_to_recheck.erase(
                            foreign_processing_files_to_recheck.begin() + kept, foreign_processing_files_to_recheck.end());
                    }
                }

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
            }

            size_t previous_size = new_batch.size();

            /// Filter out files which we know we would not need to process.
            try
            {
                filterProcessableFiles(new_batch);

                /// The taken replays which did not survive the filtering are not handed out,
                /// so they are not ordering barriers any more (if a replay was queued again or
                /// retained behind a blocker, that keeps its domain ordered instead).
                if (!taken_replays.empty())
                {
                    std::unordered_multiset<std::string> survived;
                    for (const auto & object_info : new_batch)
                        survived.insert(object_info->getPath());
                    for (const auto & path : taken_replays)
                    {
                        if (const auto it = survived.find(path); it != survived.end())
                            survived.erase(it);
                        else
                            forgetInFlightReplay(path);
                    }
                }

                LOG_TEST(log, "Filtered processed and failed files: {} -> {}", previous_size, new_batch.size());

                /// Update the "seen" watermark only from files this table will actually process:
                /// updating it before filterProcessableFiles() would also count objects already
                /// resolved (processed/failed, e.g. kept around by after_processing=KEEP) and, in
                /// hash-ring mode, objects owned by a different consumer - neither of which this
                /// table will ever commit, which would otherwise make the lag estimate a false
                /// positive (e.g. right after a restart, before anything has been committed yet).
                /// It stays inside this guard: `getObjectMetadata` copies the metadata, so it can
                /// throw after a taken replay survived the filtering, but before the batch which
                /// holds the replay is published in `object_infos`. In ordered mode nothing else
                /// can throw between this point and the publication: there is no hash ring
                /// filtering, and `file_metadatas` is empty.
                for (const auto & object_info : new_batch)
                {
                    auto object_metadata = object_info->getObjectMetadata();
                    if (object_metadata && object_metadata->is_last_modified_known)
                        metadata->updateNewestSeenTimestamp(object_metadata->last_modified.epochTime(), storage_id);
                }
            }
            catch (...)
            {
                /// Ordered mode: the files of the batch are neither handed out nor queued any more,
                /// and a taken replay stays in `in_flight_replays_per_domain`, deferring the later
                /// files of its domain forever. Continuing would also let the later files of the
                /// listing be committed past the lost ones. Stop this iterator instead: the next
                /// one does not inherit anything from it, and its fresh listing pass lists the lost
                /// files again in order.
                if (mode == ObjectStorageQueueMode::ORDERED)
                    iterator_invalidated = true;
                throw;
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
                        /// Declined because of a fresh foreign `processing` observation:
                        /// recheck the file when the observation expires.
                        const auto status = file_metadatas[i]->getFileStatus();
                        if (status->state.load() == ObjectStorageQueueIFileMetadata::FileStatus::State::Processing
                            && status->isProcessingObservedInKeeper())
                            queueForeignProcessingRecheck(new_batch[i], status);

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

    using FileStatus = ObjectStorageQueueIFileMetadata::FileStatus;

    /// A fresh cached observation of a foreign `processing` node is trusted:
    /// skip the file without including it into the keeper requests below,
    /// and recheck it when the observation expires.
    std::unordered_map<std::string, ObjectStorageQueueIFileMetadata::FileStatusPtr> skipped_foreign_processing;
    std::erase_if(paths, [&](const std::string & path) TSA_REQUIRES(next_mutex)
    {
        auto status = metadata->tryGetFileStatus(path);
        if (!status || !status->isProcessingObservedInKeeperTrusted(metadata->getProcessingStateCacheTTLSeconds()))
            return false;

        LOG_TEST(log, "Skipping file {}: Processing by another processor", path);
        skipped_foreign_processing.emplace(path, std::move(status));
        recordForeignHeldFile(path);
        return true;
    });

    /// Ordered mode: while a smaller file of the same ordering domain is held by a foreign
    /// `processing` node, later files are held until the blocker is resolved — committing one
    /// would advance the `processed` pointer past the held file and lose it forever.
    std::unordered_set<std::string> blocked_by_foreign_held_file;
    /// Ordered mode: a smaller file of the same ordering domain is pending a replay, so this
    /// file must not be handed out before it either. It is replayed together with it, in path order.
    std::unordered_set<std::string> behind_pending_replay;
    if (mode == ObjectStorageQueueMode::ORDERED)
    {
        std::erase_if(paths, [&](const std::string & path) TSA_REQUIRES(next_mutex)
        {
            if (isBlockedByForeignHeldFile(path))
            {
                LOG_TEST(log, "Skipping file {}: a smaller file of its ordering domain is processed by another processor", path);
                blocked_by_foreign_held_file.insert(path);
                return true;
            }

            if (isBehindPendingReplay(path))
            {
                LOG_TEST(log, "Deferring file {}: a smaller file of its ordering domain is pending a replay", path);
                behind_pending_replay.insert(path);
                return true;
            }

            return false;
        });
    }

    std::unordered_map<std::string, ObjectStorageQueueIFileMetadata::FileTerminalState> terminal_states;

    /// A trusted observation of a foreign `processing` node only saves the attempt to take the
    /// file: it must not hide a terminal node. The owner can commit or fail the file and remove
    /// its `processing` node at any moment, and the terminal state has to resolve the cached
    /// `Processing` state (and, in ordered mode, unblock the later files of its ordering domain)
    /// right away rather than when the observation expires. So the skipped files take part in
    /// the check of terminal nodes below, and only those which are not terminal are skipped.
    for (const auto & [path, _] : skipped_foreign_processing)
        paths.push_back(path);

    /// The cache records which exist before the read of terminal nodes. A terminal state read
    /// from keeper is written back only into the same record: tracking cleanup can remove the
    /// record together with its terminal node after the read, and a record created afterwards
    /// (e.g. by another table sharing the keeper path) must not receive the stale observation,
    /// otherwise it would reject every subsequent attempt to take the file although keeper has
    /// no node for it anymore.
    std::unordered_map<std::string, ObjectStorageQueueIFileMetadata::FileStatusPtr> statuses_before_terminal_read;
    for (const auto & path : paths)
        if (auto status = metadata->tryGetFileStatus(path))
            statuses_before_terminal_read.emplace(path, std::move(status));

    const auto & zookeeper_name = metadata->getZooKeeperName();
    if (mode == ObjectStorageQueueMode::UNORDERED)
        ObjectStorageQueueUnorderedFileMetadata::filterOutProcessedAndFailed(
            paths, metadata->getPath(), zookeeper_name, terminal_states, log);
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
            /// Only a cached record needs its state reconciled with a `failed` node:
            /// the terminal states of the other files are not used below.
            [&](const std::string & path) { return statuses_before_terminal_read.contains(path); },
            terminal_states,
            log);

    if (!skipped_foreign_processing.empty())
    {
        std::unordered_set<std::string> not_terminal;
        for (const auto & path : paths)
            if (skipped_foreign_processing.contains(path))
                not_terminal.insert(path);

        /// A skipped file found terminal is resolved below, together with the others: it needs no recheck.
        std::erase_if(skipped_foreign_processing, [&](const auto & entry) { return !not_terminal.contains(entry.first); });
        std::erase_if(paths, [&](const std::string & path) { return not_terminal.contains(path); });
    }

    for (auto & object : objects)
    {
        if (blocked_by_foreign_held_file.contains(object->getPath()))
            rememberBlockedFile(std::move(object));
        else if (behind_pending_replay.contains(object->getPath()))
            deferBehindReplay(std::move(object));
    }

    /// The states found terminal in keeper are terminal for the file status cache
    /// (`system.s3queue_metadata_cache`) as well: without this a file committed by another
    /// processor could stay cached as `Processing` until cache eviction.
    for (const auto & [path, terminal_state] : terminal_states)
    {
        /// A terminal state resolves the file: it no longer blocks its ordering domain.
        resolveForeignHeldFile(path);

        const auto status_it = statuses_before_terminal_read.find(path);
        if (status_it == statuses_before_terminal_read.end())
            continue;

        /// The record was removed from the cache (and maybe replaced by a new one) after the read:
        /// the observation belongs to the previous generation of the file, so it is not applied.
        const auto & status = status_it->second;
        if (metadata->tryGetFileStatus(path) != status)
            continue;

        /// `trySetProcessing` updates the same shared record under `processing_lock`, so the
        /// read-check-write below is serialized with it: otherwise a concurrent loser of the
        /// race for the `processing` node could interleave with this write-back.
        std::lock_guard processing_lock(status->processing_lock);

        const auto cached_state = status->state.load();

        /// The cached record already has this terminal state: it describes a local attempt
        /// (e.g. `rows_processed` of a file processed by this server), so keep it.
        /// A cached `Failed` may describe an earlier retriable local attempt, so it is kept
        /// only when its retry count matches the terminal `failed` node payload.
        if (cached_state == terminal_state.state
            && (terminal_state.state != FileStatus::State::Failed
                || status->retries.load() == terminal_state.retries))
            continue;

        /// A locally owned `Processing` state is updated by its owner on commit.
        if (cached_state == FileStatus::State::Processing && !status->isProcessingObservedInKeeper())
            continue;

        status->onTerminalStateObservedInKeeper(terminal_state.state, terminal_state.exception, terminal_state.retries);
    }

    std::unordered_set<std::string> paths_set;
    std::ranges::move(paths, std::inserter(paths_set, paths_set.end()));

    ObjectInfos result;
    result.reserve(paths_set.size());
    for (auto & object : objects)
    {
        if (!object)
            continue;

        if (paths_set.contains(object->getPath()))
        {
            result.push_back(std::move(object));
        }
        else if (const auto skipped = skipped_foreign_processing.find(object->getPath()); skipped != skipped_foreign_processing.end())
        {
            queueForeignProcessingRecheck(std::move(object), skipped->second);
        }
    }
    objects = std::move(result);
}

void ObjectStorageQueueSource::FileIterator::queueForeignProcessingRecheck(
    ObjectInfoPtr object, const ObjectStorageQueueIFileMetadata::FileStatusPtr & status)
{
    /// The rest of the pass is blocked anyway: the next listing pass lists the file again.
    if (ordering_barriers_overflowed)
        return;

    chassert(foreign_processing_files_to_recheck.size() >= pending_replays_count);
    if (foreign_processing_files_to_recheck.size() - pending_replays_count >= max_foreign_processing_rechecks)
    {
        if (!std::exchange(foreign_processing_rechecks_capped, true))
            LOG_TRACE(
                log,
                "Not retaining more than {} rechecks of files processed by another processor, "
                "the rest of them is rechecked when the next listing pass lists them again",
                max_foreign_processing_rechecks);
        return;
    }

    const time_t observed_time = status ? status->processing_observed_in_keeper_time.load() : 0;
    foreign_processing_files_to_recheck.push_back({std::move(object), observed_time});
}

ObjectInfos ObjectStorageQueueSource::FileIterator::takeDueForeignProcessingRechecks(std::vector<std::string> & taken_replays)
{
    if (foreign_processing_files_to_recheck.empty())
        return {};

    const size_t ttl_sec = metadata->getProcessingStateCacheTTLSeconds();
    const time_t current_time = std::time(nullptr);

    std::vector<char> is_due(foreign_processing_files_to_recheck.size());
    for (size_t i = 0; i < foreign_processing_files_to_recheck.size(); ++i)
        is_due[i] = current_time >= getRecheckDeadline(foreign_processing_files_to_recheck[i], ttl_sec);

    /// Ordered mode: a file which is not due yet still blocks the larger files of its ordering
    /// domain - committing one of them would advance the `processed` pointer past it.
    std::map<OrderingDomain, std::string> smallest_not_due_per_domain;
    if (mode == ObjectStorageQueueMode::ORDERED)
    {
        for (size_t i = 0; i < foreign_processing_files_to_recheck.size(); ++i)
        {
            if (is_due[i])
                continue;
            const auto & path = foreign_processing_files_to_recheck[i].object->getPath();
            auto [it, inserted] = smallest_not_due_per_domain.try_emplace(getOrderingDomain(path), path);
            if (!inserted && path < it->second)
                it->second = path;
        }
    }

    /// The extraction is transactional. Everything which can throw (e.g. on a memory limit) is done
    /// first, without modifying the state of the iterator: the iterator can be retained after an
    /// exception, and a queue with a moved-out entry or partially transferred replay bookkeeping
    /// would then be consulted again. After that, the transfer itself only moves objects into
    /// reserved space and splices already allocated nodes, so it cannot fail in the middle.
    const size_t pending_count = foreign_processing_files_to_recheck.size();
    std::vector<char> is_taken(pending_count);
    /// The taken files in the order in which they are handed out, as pairs of a path and an index
    /// in the queue. The paths are copied here because `ObjectInfo::getPath` returns a copy, and
    /// comparing the paths in the transfer phase could allocate.
    std::vector<std::pair<std::string, size_t>> taken_order;
    /// The replays among the taken files, grouped the same way as `in_flight_replays_per_domain`.
    std::map<OrderingDomain, std::multiset<std::string>> taken_replays_per_domain;
    std::vector<std::string> new_taken_replays;
    for (size_t i = 0; i < pending_count; ++i)
    {
        const auto & pending = foreign_processing_files_to_recheck[i];
        const auto & path = pending.object->getPath();
        bool take = is_due[i];
        if (take && !smallest_not_due_per_domain.empty())
        {
            const auto is_before_not_due = [&](const OrderingDomain & domain)
            {
                const auto it = smallest_not_due_per_domain.find(domain);
                return it == smallest_not_due_per_domain.end() || path < it->second;
            };
            /// A file of a partition is also ordered behind the files without a partition key, see `OrderingDomain`.
            const auto domain = getOrderingDomain(path);
            const auto shared_domain = getSharedPointerDomain(domain);
            take = is_before_not_due(domain) && (!shared_domain || is_before_not_due(*shared_domain));
        }
        if (!take)
            continue;

        is_taken[i] = true;
        taken_order.emplace_back(path, i);
        if (pending.is_replay)
        {
            taken_replays_per_domain[getOrderingDomain(path)].insert(path);
            new_taken_replays.push_back(path);
        }
    }

    const size_t taken_count = taken_order.size();
    if (!taken_count)
        return {};

    /// Ordered mode: hand out the files in path order. The queue is not ordered (e.g. files
    /// unblocked by a resolved blocker are appended behind other pending rechecks), and a
    /// larger file handed out first could commit and advance the `processed` pointer past
    /// a smaller file of its domain before the smaller one is claimed.
    if (mode == ObjectStorageQueueMode::ORDERED)
        std::ranges::sort(taken_order);

    ObjectInfos due;
    due.reserve(taken_count);
    taken_replays.reserve(taken_replays.size() + new_taken_replays.size());

    fiu_do_on(FailPoints::object_storage_queue_fail_recheck_batch_extraction,
    {
        throw Exception(
            ErrorCodes::FAULT_INJECTED, "Failpoint-triggered failure to extract a batch of {} rechecks", taken_count);
    });

    /// Nothing below throws.

    /// A taken replay is not pending in the queue any more, but still not handed out: with buckets
    /// it can be appended to a bucket cache behind a later file of its domain, see `in_flight_replays_per_domain`.
    for (const auto & [domain, paths] : taken_replays_per_domain)
        for (const auto & path : paths)
            forgetPendingReplay(domain, path);

    /// Splice the nodes: the domains which are not there yet first, then the paths of the others.
    in_flight_replays_per_domain.merge(taken_replays_per_domain);
    for (auto & [domain, paths] : taken_replays_per_domain)
        in_flight_replays_per_domain.find(domain)->second.merge(paths);

    for (auto & path : new_taken_replays)
        taken_replays.push_back(std::move(path));

    /// The path of a taken file stays in `inherited_foreign_processing_rechecks` until this pass
    /// lists it again: if the file is still foreign-held, `recheckForeignProcessingLater` queues it
    /// again, and the relisted copy must replace that entry instead of being added next to it.
    for (const auto & [_, i] : taken_order)
        due.push_back(std::move(foreign_processing_files_to_recheck[i].object));

    static_assert(std::is_nothrow_move_assignable_v<PendingRecheck>);
    size_t remaining_count = 0;
    for (size_t i = 0; i < pending_count; ++i)
    {
        if (is_taken[i])
            continue;
        if (remaining_count != i)
            foreign_processing_files_to_recheck[remaining_count] = std::move(foreign_processing_files_to_recheck[i]);
        ++remaining_count;
    }
    /// Erasing the tail of a deque does not allocate.
    foreign_processing_files_to_recheck.erase(
        foreign_processing_files_to_recheck.begin() + remaining_count, foreign_processing_files_to_recheck.end());

    return due;
}

time_t ObjectStorageQueueSource::FileIterator::getRecheckDeadline(const PendingRecheck & pending, size_t ttl_sec) const
{
    /// The cached status has the most recent observation of the foreign `processing` node.
    /// Without one (the status was evicted, or the file is not foreign-held any more) the
    /// observation recorded with the entry applies, so that cache eviction cannot make the
    /// recheck due before the observation it was queued for expires. Either way the current
    /// TTL applies, so that `ALTER TABLE ... MODIFY SETTING` takes effect on every pending recheck.
    /// Not trusted any more after the TTL, see `isProcessingObservedInKeeperTrusted`.
    const auto status = metadata->tryGetFileStatus(pending.object->getPath());
    if (status && status->state.load() == ObjectStorageQueueIFileMetadata::FileStatus::State::Processing
        && status->isProcessingObservedInKeeper())
    {
        const time_t observed_at = status->processing_observed_in_keeper_time.load();
        return observed_at ? observed_at + static_cast<time_t>(ttl_sec) : 0;
    }
    if (pending.observed_time)
        return pending.observed_time + static_cast<time_t>(ttl_sec);
    return pending.due_time;
}

std::vector<ObjectStorageQueueSource::FileIterator::PendingRecheck>
ObjectStorageQueueSource::FileIterator::takeForeignProcessingRechecksToInherit()
{
    std::vector<PendingRecheck> result;
    if (mode != ObjectStorageQueueMode::ORDERED)
    {
        /// The files beyond the cap are listed again by the next pass.
        const size_t inherited_count = std::min(foreign_processing_files_to_recheck.size(), max_foreign_processing_rechecks);
        std::move(
            foreign_processing_files_to_recheck.begin(),
            foreign_processing_files_to_recheck.begin() + inherited_count,
            std::back_inserter(result));
        foreign_processing_files_to_recheck.clear();
        inherited_foreign_processing_rechecks.clear();
        clearPendingReplays();
        in_flight_replays_per_domain.clear();
        return result;
    }

    /// Ordered mode: an invalidated iterator (lost bucket lock) stops early and may still hold
    /// unclaimed smaller files of a domain in `keys_cache_per_bucket`, `objects_to_retry` or its
    /// unfinished listing. An inherited later file could then be committed before the next
    /// listing pass reaches them and advance the `processed` pointer past them. Inherit nothing:
    /// the next listing pass rechecks every file in order.
    /// The same applies when the ordering barriers overflowed: the foreign-held files beyond the cap
    /// are not known, so an inherited file could be committed past one of them.
    if (iterator_invalidated || ordering_barriers_overflowed)
    {
        foreign_processing_files_to_recheck.clear();
        inherited_foreign_processing_rechecks.clear();
        clearPendingReplays();
        in_flight_replays_per_domain.clear();
        return result;
    }

    /// Ordered mode: the next iterator knows the unprocessed files of a domain below its listing
    /// position only from the inherited ones. A domain is inherited only if this iterator knows
    /// nothing else unprocessed in it:
    /// - every foreign-held file of the domain is pending a recheck - otherwise the next iterator
    ///   could process a later inherited file before its listing pass reaches the smaller
    ///   foreign-held one;
    /// - no file of the domain is retained behind a blocker (`blocked_files_per_domain`), and no
    ///   range of it was dropped at the replay cap (`dropped_blocked_files_per_domain`) - the next
    ///   iterator does not have these files, so once the inherited blockers resolve it could
    ///   process a later inherited file and advance the `processed` pointer past them;
    /// - no replay of the domain was taken from the queue without being handed out
    ///   (`in_flight_replays_per_domain`), and no file of the domain handed out to a processing
    ///   thread has an unknown set-processing outcome (`unresolved_set_processing_per_domain`,
    ///   normally empty here, see `isFinished`), for the same reason.
    /// The files of other domains are not inherited: the next listing pass rechecks them in order.
    /// The inherited replays become foreign-processing rechecks in the next iterator, so the
    /// domains are inherited whole only while they fit into `max_foreign_processing_rechecks`.
    /// A partition is ordered behind the files without a partition key of its bucket as well (see
    /// `OrderingDomain`), so it is inherited only if that domain satisfies the same conditions and,
    /// if it has pending rechecks, is inherited too.
    std::unordered_set<std::string> pending_paths;
    for (const auto & pending : foreign_processing_files_to_recheck)
        pending_paths.insert(pending.object->getPath());

    const auto is_inheritable = [&](const OrderingDomain & domain) TSA_REQUIRES(next_mutex)
    {
        const auto held = foreign_held_files_per_domain.find(domain);
        if (held != foreign_held_files_per_domain.end()
            && !std::ranges::all_of(held->second, [&](const std::string & path) { return pending_paths.contains(path); }))
            return false;
        return !blocked_files_per_domain.contains(domain) && !dropped_blocked_files_per_domain.contains(domain)
            && !in_flight_replays_per_domain.contains(domain) && !unresolved_set_processing_per_domain.contains(domain);
    };

    std::map<OrderingDomain, std::optional<size_t>> inheritable_count_per_domain;
    for (const auto & pending : foreign_processing_files_to_recheck)
    {
        const auto domain = getOrderingDomain(pending.object->getPath());
        auto [it, inserted] = inheritable_count_per_domain.try_emplace(domain, 0);
        if (inserted)
        {
            const auto shared_domain = getSharedPointerDomain(domain);
            if (!is_inheritable(domain) || (shared_domain && !is_inheritable(*shared_domain)))
                it->second.reset();
        }

        if (it->second)
            ++*it->second;
    }

    /// The map is ordered, so the domain without a partition key of a bucket is decided before its partitions.
    size_t inherited_count = 0;
    for (auto & [domain, count] : inheritable_count_per_domain)
    {
        if (!count)
            continue;
        if (const auto shared_domain = getSharedPointerDomain(domain))
        {
            const auto shared = inheritable_count_per_domain.find(*shared_domain);
            if (shared != inheritable_count_per_domain.end() && !shared->second)
            {
                count.reset();
                continue;
            }
        }
        if (inherited_count + *count > max_foreign_processing_rechecks)
            count.reset();
        else
            inherited_count += *count;
    }

    for (auto & pending : foreign_processing_files_to_recheck)
    {
        if (inheritable_count_per_domain.at(getOrderingDomain(pending.object->getPath())))
            result.push_back(std::move(pending));
    }
    foreign_processing_files_to_recheck.clear();
    inherited_foreign_processing_rechecks.clear();
    clearPendingReplays();
    in_flight_replays_per_domain.clear();
    return result;
}

void ObjectStorageQueueSource::FileIterator::inheritForeignProcessingRechecks(FileIterator & previous)
{
    std::vector<PendingRecheck> inherited;
    {
        std::lock_guard previous_lock(previous.next_mutex);
        inherited = previous.takeForeignProcessingRechecksToInherit();
    }
    if (inherited.empty())
        return;

    LOG_TEST(log, "Taking over {} pending rechecks of files processed by another processor from the previous iterator", inherited.size());

    std::lock_guard lock(next_mutex);
    for (auto & pending : inherited)
    {
        /// Ordered mode: an inherited file still blocks the later files of its ordering domain,
        /// as it did in the previous iterator, until its recheck resolves it.
        /// It is recorded as foreign-held here, so it does not need to be a replay barrier.
        recordForeignHeldFile(pending.object->getPath());
        inherited_foreign_processing_rechecks.insert(pending.object->getPath());
        pending.is_replay = false;
        foreign_processing_files_to_recheck.push_back(std::move(pending));
    }
}

std::optional<time_t> ObjectStorageQueueSource::FileIterator::earliestForeignProcessingRecheckTime()
{
    const auto ttl_sec = static_cast<time_t>(metadata->getProcessingStateCacheTTLSeconds());

    /// Whether a cached or retried file of this iterator is still to be handed out (possibly by
    /// another streaming task which owns its bucket): `isFinished` is false then, so the iterator
    /// is not replaced. Checked under `mutex` alone, without nesting `next_mutex` inside it:
    /// the result is only a scheduling hint, a concurrent change of the state is harmless.
    bool has_files_to_hand_out = false;
    if (!iterator_invalidated)
    {
        std::lock_guard lock(mutex);
        has_files_to_hand_out = !objects_to_retry.empty()
            || std::any_of(keys_cache_per_bucket.begin(), keys_cache_per_bucket.end(), [](const auto & v) { return !v.second->keys.empty(); });
    }

    std::lock_guard lock(next_mutex);
    if (foreign_processing_files_to_recheck.empty())
        return {};

    /// After the listing is over, this iterator does not take rechecks any more: they are taken
    /// by its replacement, which inherits them. While the iterator is kept because of the files
    /// still to be handed out, a due recheck cannot be taken by any streaming task, so it must not
    /// request an early poll: otherwise every task would run empty cycles without any delay until
    /// those files are processed. The regular polling backoff applies instead, and the replacement
    /// iterator rechecks the files once the remaining ones are handed out.
    if (is_finished && has_files_to_hand_out)
        return {};

    if (mode != ObjectStorageQueueMode::ORDERED)
    {
        std::optional<time_t> earliest;
        for (const auto & pending : foreign_processing_files_to_recheck)
        {
            const time_t recheck_time = getRecheckDeadline(pending, ttl_sec);
            if (!earliest.has_value() || recheck_time < *earliest)
                earliest = recheck_time;
        }
        return earliest;
    }

    /// Ordered mode: `takeDueForeignProcessingRechecks` takes a due file only when every smaller
    /// pending file of its ordering domain is due as well, so a file becomes actionable at the
    /// latest deadline among itself and the smaller pending files of its domain. Otherwise an
    /// expired file behind a fresh smaller one would request an immediate poll without any
    /// recheck being taken.
    std::map<OrderingDomain, std::vector<std::pair<std::string, time_t>>> deadlines_per_domain;
    for (const auto & pending : foreign_processing_files_to_recheck)
        deadlines_per_domain[getOrderingDomain(pending.object->getPath())].emplace_back(
            pending.object->getPath(), getRecheckDeadline(pending, ttl_sec));

    for (auto & [domain, deadlines] : deadlines_per_domain)
        std::ranges::sort(deadlines);

    std::optional<time_t> earliest;
    for (const auto & [domain, deadlines] : deadlines_per_domain)
    {
        /// A file of a partition is also taken only after the smaller pending files without
        /// a partition key of its bucket are due, see `OrderingDomain`.
        const std::vector<std::pair<std::string, time_t>> * shared_deadlines = nullptr;
        if (const auto shared_domain = getSharedPointerDomain(domain))
            if (const auto shared = deadlines_per_domain.find(*shared_domain); shared != deadlines_per_domain.end())
                shared_deadlines = &shared->second;

        time_t actionable_time = std::numeric_limits<time_t>::min();
        size_t shared_pos = 0;
        for (const auto & [path, deadline] : deadlines)
        {
            if (shared_deadlines)
                for (; shared_pos < shared_deadlines->size() && (*shared_deadlines)[shared_pos].first < path; ++shared_pos)
                    actionable_time = std::max(actionable_time, (*shared_deadlines)[shared_pos].second);
            actionable_time = std::max(actionable_time, deadline);
            if (!earliest.has_value() || actionable_time < *earliest)
                earliest = actionable_time;
        }
    }
    return earliest;
}

void ObjectStorageQueueSource::FileIterator::recheckForeignProcessingLater(
    ObjectInfoPtr object_info, const FileMetadataPtr & file_metadata)
{
    using FileStatus = ObjectStorageQueueIFileMetadata::FileStatus;

    const auto status = file_metadata->getFileStatus();
    const auto state = status->state.load();
    const bool foreign_processing = state == FileStatus::State::Processing && status->isProcessingObservedInKeeper();

    /// Ordered mode: only a foreign `processing` node or a terminal state is a known outcome.
    /// A claim which lost the race for `processing_lock` consulted neither keeper nor the cached
    /// state, and a file held by a concurrent local processor (e.g. of another table sharing the
    /// keeper path) may still be released without a commit. Either way the file can still turn
    /// out to be unprocessed, so it keeps blocking the later files of its ordering domain.
    const bool outcome_unknown = mode == ObjectStorageQueueMode::ORDERED && !foreign_processing
        && (file_metadata->isSetProcessingContended()
            || (state != FileStatus::State::Processed && state != FileStatus::State::Failed));

    std::lock_guard lock(next_mutex);

    if (outcome_unknown)
    {
        LOG_TEST(log, "The set-processing outcome of file {} is unknown (state: {}), will retry it", object_info->getPath(), state);
        retryUnresolvedSetProcessingLater(std::move(object_info));
        return;
    }

    /// The set-processing attempt is resolved. The unresolved barrier of the file is removed
    /// (waking up the later files of the ordering domain waiting for its outcome) only after
    /// the outcome is recorded, under the same lock: if recording it throws, the barrier is
    /// still there, and `abandonOrderingBarrierHandOff` blocks the rest of the pass before
    /// removing it, so no later file of the domain can pass the gate in between.
    if (!foreign_processing)
    {
        /// The failed attempt discovered a terminal state instead of a foreign
        /// `processing` node: the file no longer blocks its ordering domain.
        resolveForeignHeldFile(object_info->getPath());
        resolveSetProcessingUnlocked(object_info->getPath());
        return;
    }

    fiu_do_on(FailPoints::object_storage_queue_fail_ordering_barrier_hand_off,
    {
        throw Exception(
            ErrorCodes::FAULT_INJECTED,
            "Failpoint-triggered failure to record the ordering barrier of file {}", object_info->getPath());
    });

    recordForeignHeldFile(object_info->getPath());
    resolveSetProcessingUnlocked(object_info->getPath());

    /// Only a fresh observation defers the recheck. An already-expired one (e.g. the TTL
    /// is zero) means keeper is checked on every pass: queueing the file would make it
    /// due immediately and spin the iterator instead of letting the pass finish.
    if (!status->isProcessingObservedInKeeperTrusted(metadata->getProcessingStateCacheTTLSeconds()))
        return;

    queueForeignProcessingRecheck(std::move(object_info), status);
}

ObjectStorageQueueSource::FileIterator::OrderingDomain
ObjectStorageQueueSource::FileIterator::getOrderingDomain(const std::string & path) const
{
    const Bucket bucket = use_buckets_for_processing
        ? ObjectStorageQueueMetadata::getBucketForPath(
              path, buckets_num, metadata->getBucketingMode(), metadata->getPartitioningMode(), metadata->getFilenameParser())
        : 0;
    return {bucket, ObjectStorageQueueOrderedFileMetadata::getPartitionKeyForPath(path, metadata->getPartitioningMode(), metadata->getFilenameParser())};
}

std::optional<ObjectStorageQueueSource::FileIterator::OrderingDomain>
ObjectStorageQueueSource::FileIterator::getSharedPointerDomain(const OrderingDomain & domain) noexcept
{
    /// Without partitioning every domain has the empty key: it is the bucket-level pointer itself.
    if (domain.second.empty())
        return std::nullopt;
    return OrderingDomain{domain.first, std::string{}};
}

void ObjectStorageQueueSource::FileIterator::recordForeignHeldFile(const std::string & path)
{
    if (mode != ObjectStorageQueueMode::ORDERED || ordering_barriers_overflowed)
        return;

    const auto domain = getOrderingDomain(path);
    if (const auto it = foreign_held_files_per_domain.find(domain); it != foreign_held_files_per_domain.end() && it->second.contains(path))
        return;

    if (!reserveOrderingBarrier())
        return;

    insertIntoDomainEntry(foreign_held_files_per_domain, domain, [&](auto & paths) { paths.insert(path); });
    ++foreign_held_files_count;
}

bool ObjectStorageQueueSource::FileIterator::reserveOrderingBarrier()
{
    if (ordering_barriers_overflowed)
        return false;

    if (foreign_held_files_count + dropped_blocked_files_per_domain.size() < max_ordering_barriers)
        return true;

    LOG_TRACE(
        log,
        "Not retaining more than {} ordering barriers of files processed by another processor, "
        "the rest of this listing pass is blocked until the next listing pass lists it again",
        max_ordering_barriers);

    blockRestOfPass();
    return false;
}

void ObjectStorageQueueSource::FileIterator::blockRestOfPass() noexcept
{
    /// Everything is blocked from now on (`isBlockedByForeignHeldFile`), so the retained
    /// barriers, blocked files and pending rechecks are not needed any more. The replays which are
    /// in flight and the handed-out files with an unresolved set-processing outcome are kept:
    /// they are tracked until they leave the iterator.
    /// Nothing here allocates: it is also the cleanup of a failed hand-off of an ordering barrier.
    ordering_barriers_overflowed = true;
    foreign_held_files_per_domain.clear();
    foreign_held_files_count = 0;
    dropped_blocked_files_per_domain.clear();
    blocked_files_per_domain.clear();
    blocked_files_count = 0;
    foreign_processing_files_to_recheck.clear();
    inherited_foreign_processing_rechecks.clear();
    clearPendingReplays();
}

void ObjectStorageQueueSource::FileIterator::abandonOrderingBarrierHandOff(const ObjectInfoPtr & object) noexcept
{
    if (mode != ObjectStorageQueueMode::ORDERED)
        return;

    /// The hand-off usually fails on a memory limit: the cleanup must not fail on it again.
    LockMemoryExceptionInThread lock_memory_tracker(VariableContext::Global);
    std::lock_guard lock(next_mutex);

    /// First block the rest of the pass, and only then remove the unresolved barrier: the files
    /// waiting for it at the hand-out gate are then dropped instead of being processed, and the
    /// replacement of this iterator inherits nothing and lists everything again in order.
    blockRestOfPass();

    try
    {
        /// The ordering domain is not recomputed (it parses the path and allocates): the barrier
        /// is looked up in every domain instead, which is fine for a path taken on exceptions only.
        const auto path = object->getPath();
        for (auto it = unresolved_set_processing_per_domain.begin(); it != unresolved_set_processing_per_domain.end();)
        {
            it->second.erase(path);
            if (it->second.empty())
                it = unresolved_set_processing_per_domain.erase(it);
            else
                ++it;
        }
    }
    catch (...)
    {
        /// Not even the path could be obtained. An orphaned barrier would make `isFinished` wait
        /// forever, and the pass is blocked as a whole anyway.
        tryLogCurrentException(log, "Failed to remove the ordering barrier of a file, removing all the barriers of the pass");
        unresolved_set_processing_per_domain.clear();
    }

    set_processing_resolved_cv.notify_all();
}

void ObjectStorageQueueSource::FileIterator::resolveForeignHeldFile(const std::string & path)
{
    if (mode != ObjectStorageQueueMode::ORDERED || foreign_held_files_per_domain.empty())
        return;

    const auto it = foreign_held_files_per_domain.find(getOrderingDomain(path));
    if (it == foreign_held_files_per_domain.end())
        return;

    auto & held_files = it->second;
    const auto held_it = held_files.find(path);
    if (held_it == held_files.end())
        return;

    /// Only the smallest blocker of a domain blocks anything that the remaining ones do not.
    const bool smallest_blocker_resolved = held_it == held_files.begin();

    /// Everything that may throw (the copies allocate) is done before the path is erased: an
    /// exception must not leave an empty set of the domain published, because the hand-out gate
    /// may observe it once the unwinding releases `next_mutex`, and it dereferences the smallest
    /// element of every domain it finds.
    std::optional<OrderingDomain> domain;
    std::optional<std::string> smallest_remaining_blocker;
    if (smallest_blocker_resolved)
    {
        domain = it->first;
        if (const auto next_it = std::next(held_it); next_it != held_files.end())
            smallest_remaining_blocker = *next_it;
    }

    held_files.erase(held_it);
    chassert(foreign_held_files_count > 0);
    --foreign_held_files_count;
    if (held_files.empty())
        foreign_held_files_per_domain.erase(it);

    if (!smallest_blocker_resolved)
        return;

    recheckBlockedFilesForDomain(*domain, smallest_remaining_blocker);
}

void ObjectStorageQueueSource::FileIterator::rememberBlockedFile(ObjectInfoPtr object)
{
    /// The rest of the pass is blocked as a whole: the next listing pass lists the file again.
    if (ordering_barriers_overflowed)
        return;

    const auto & path = object->getPath();
    /// The file is retained under the domain whose barrier blocks it: when that barrier resolves,
    /// `recheckBlockedFilesForDomain` replays it, and the replay checks it against both domains again.
    /// A file which is not blocked any more (it is not expected here) is retained under its own domain,
    /// where it blocks the later files of the domain until it is replayed with them.
    const auto domain = findBlockingDomain(path).value_or(getOrderingDomain(path));

    /// This domain already dropped a smaller file: everything from that path on is blocked
    /// until a fresh listing pass lists it again, so retaining this one would only replay it
    /// into a range which must not be processed yet.
    const auto dropped = dropped_blocked_files_per_domain.find(domain);
    if (dropped != dropped_blocked_files_per_domain.end() && dropped->second <= path)
        return;

    /// Retaining the blocked files only saves them a relisting, so the memory spent on it
    /// must not depend on the size of the namespace: a foreign-held file near the beginning
    /// of a large domain blocks everything after it, which can be millions of objects.
    /// Beyond the cap the file is dropped and listed again by the next pass. The dropped
    /// range leaves this pass, so it also keeps its domain blocked from that path on
    /// (`isBlockedByForeignHeldFile`): once the blocker resolves the pass may still hand out
    /// later files of the domain, and committing one of them would advance the `processed`
    /// pointer past the dropped files and skip them forever.
    if (blocked_files_count >= max_blocked_files_to_replay)
    {
        dropFileUntilRelisted(domain, path);
        return;
    }

    insertIntoDomainEntry(blocked_files_per_domain, domain, [&](auto & objects) { objects.push_back(std::move(object)); });
    ++blocked_files_count;
}

void ObjectStorageQueueSource::FileIterator::dropFileUntilRelisted(const OrderingDomain & domain, const std::string & path)
{
    /// Only the smallest dropped path matters: everything above it is blocked anyway.
    if (const auto dropped = dropped_blocked_files_per_domain.find(domain); dropped != dropped_blocked_files_per_domain.end())
    {
        if (path < dropped->second)
            dropped->second = path;
    }
    else if (reserveOrderingBarrier())
        dropped_blocked_files_per_domain.emplace(domain, path);
    else
        return;

    if (!std::exchange(blocked_files_replay_capped, true))
    {
        LOG_TRACE(
            log,
            "Not retaining more than {} files blocked by a foreign-held file or deferred behind a replay in their ordering domain, "
            "the rest of their domains stays blocked until the next listing pass lists them again",
            max_blocked_files_to_replay);

        /// Test-only: park right after the first drop, so a test can resolve the blocker
        /// of the domain while the listing pass is still running.
        FailPointInjection::pauseFailPoint(FailPoints::object_storage_queue_pause_after_blocked_files_replay_cap);
    }
}

void ObjectStorageQueueSource::FileIterator::deferBehindReplay(ObjectInfoPtr object)
{
    /// The replay ahead of this file can stay pending for long: a file whose set-processing
    /// outcome is unknown (e.g. it is processed by another table sharing the keeper path) is
    /// retried again and again, and every later file of its domain is deferred behind it.
    /// Retaining them only saves a relisting, so beyond the cap the file is dropped, and its
    /// domain stays blocked from its path on until the next listing pass lists it again:
    /// committing a later file would advance the `processed` pointer past the dropped one.
    /// After the ordering barriers overflowed, the rest of the pass is blocked as a whole.
    if (ordering_barriers_overflowed)
        return;

    if (pending_replays_count >= max_blocked_files_to_replay)
    {
        const auto & path = object->getPath();
        dropFileUntilRelisted(getOrderingDomain(path), path);
        return;
    }

    queueReplay(std::move(object));
}

void ObjectStorageQueueSource::FileIterator::recheckBlockedFilesForDomain(
    const OrderingDomain & domain, const std::optional<std::string> & smallest_remaining_blocker)
{
    const auto it = blocked_files_per_domain.find(domain);
    if (it == blocked_files_per_domain.end())
        return;

    /// The files above the smallest remaining blocker are still blocked by it: keep them in front.
    /// The reordered sequence is built aside and swapped in only when complete: computing a path
    /// can throw, and an in-place `std::stable_partition` would then leave moved-from (null)
    /// objects in `blocked_files`, which other threads scan in `isBlockedByForeignHeldFile`.
    auto & blocked_files = it->second;
    ObjectInfos reordered;
    reordered.reserve(blocked_files.size());
    ObjectInfos unblocked;
    for (const auto & object : blocked_files)
    {
        if (smallest_remaining_blocker && *smallest_remaining_blocker < object->getPath())
            reordered.push_back(object);
        else
            unblocked.push_back(object);
    }

    const size_t unblocked_count = unblocked.size();
    if (!unblocked_count)
        return;

    reordered.insert(reordered.end(), unblocked.begin(), unblocked.end());
    blocked_files.swap(reordered);

    LOG_TEST(log, "Rechecking {} files after a foreign-held file in their ordering domain was resolved", unblocked_count);

    /// The files are copied, not moved, into the replays, and every file is removed from the
    /// blocked ones only after its replay was queued: if `queueReplay` throws, each file is
    /// either a replay or still blocked, and no null object remains in `blocked_files`.
    const size_t first_unblocked = blocked_files.size() - unblocked_count;
    size_t queued = 0;
    std::exception_ptr queue_error;
    try
    {
        /// Due immediately, unless the file turns out to be foreign-held itself.
        for (; queued < unblocked_count; ++queued)
            queueReplay(blocked_files[first_unblocked + queued]);
    }
    catch (...)
    {
        queue_error = std::current_exception();
    }

    blocked_files.erase(
        blocked_files.begin() + first_unblocked,
        blocked_files.begin() + first_unblocked + queued);
    chassert(blocked_files_count >= queued);
    blocked_files_count -= queued;
    if (blocked_files.empty())
        blocked_files_per_domain.erase(it);

    if (queue_error)
        std::rethrow_exception(queue_error);
}

bool ObjectStorageQueueSource::FileIterator::isBlockedByForeignHeldFile(const std::string & path)
{
    if (mode != ObjectStorageQueueMode::ORDERED)
        return false;

    /// A foreign-held file beyond `max_ordering_barriers` is not retained, so its domain is not
    /// known: no file may be processed before the next listing pass, see `ordering_barriers_overflowed`.
    if (ordering_barriers_overflowed)
        return true;

    if (foreign_held_files_per_domain.empty() && dropped_blocked_files_per_domain.empty() && blocked_files_per_domain.empty())
        return false;

    return findBlockingDomain(path).has_value();
}

std::optional<ObjectStorageQueueSource::FileIterator::OrderingDomain>
ObjectStorageQueueSource::FileIterator::findBlockingDomain(const std::string & path)
{
    auto domain = getOrderingDomain(path);
    if (isBlockedInDomain(domain, path))
        return domain;

    /// A smaller file without a partition key which is not processed yet is skipped forever
    /// once a file of a partition of its bucket is committed past it, see `OrderingDomain`.
    if (auto shared_domain = getSharedPointerDomain(domain); shared_domain && isBlockedInDomain(*shared_domain, path))
        return shared_domain;

    return std::nullopt;
}

bool ObjectStorageQueueSource::FileIterator::isBlockedInDomain(const OrderingDomain & domain, const std::string & path) const
{
    if (hasSmallerPathInDomain(foreign_held_files_per_domain, domain, path))
        return true;

    /// The files this pass dropped at the replay cap are not covered by it any more, so
    /// nothing at or above the smallest dropped path of the domain may be processed before a
    /// fresh listing pass lists that range again: the `processed` pointer of the domain would
    /// otherwise move past the dropped files and declare them processed forever.
    const auto dropped = dropped_blocked_files_per_domain.find(domain);
    if (dropped != dropped_blocked_files_per_domain.end() && dropped->second <= path)
        return true;

    /// A file retained behind a blocker is not processed yet, whether or not its blocker is still
    /// registered: `recheckBlockedFilesForDomain` removes the last foreign-held barrier of the domain
    /// before it queues the replays, and if queueing one of them throws, the file stays retained with
    /// no barrier in front of it. A later file of the domain must not pass it: committing that file
    /// would advance the `processed` pointer past the retained one and skip it forever. While the
    /// blocker is registered, every retained file is above it, so this only adds the orphaned ones.
    const auto blocked = blocked_files_per_domain.find(domain);
    return blocked != blocked_files_per_domain.end()
        && std::any_of(
            blocked->second.begin(),
            blocked->second.end(),
            [&](const ObjectInfoPtr & object) { return object->getPath() < path; });
}

void ObjectStorageQueueSource::FileIterator::queueReplay(ObjectInfoPtr object, time_t due_time)
{
    /// Either both the queue entry and the pending replay of the domain are added, or neither:
    /// a pending replay without its queue entry would block the later files of its domain.
    const auto domain = getOrderingDomain(object->getPath());
    const auto path = object->getPath();
    foreign_processing_files_to_recheck.push_back({std::move(object), /* observed_time */ 0, due_time, /* is_replay */ true});
    try
    {
        insertIntoDomainEntry(pending_replays_per_domain, domain, [&](auto & paths) { paths.insert(path); });
    }
    catch (...)
    {
        foreign_processing_files_to_recheck.pop_back();
        throw;
    }
    ++pending_replays_count;
}

void ObjectStorageQueueSource::FileIterator::clearPendingReplays()
{
    pending_replays_per_domain.clear();
    pending_replays_count = 0;
}

void ObjectStorageQueueSource::FileIterator::retryUnresolvedSetProcessingLater(ObjectInfoPtr object)
{
    chassert(mode == ObjectStorageQueueMode::ORDERED);
    const auto path = object->getPath();

    /// The file becomes a pending replay before its unresolved barrier is removed, under the same
    /// lock, so that no later file of the domain can pass the gate in between. The replay is
    /// delayed a little: the outcome usually becomes known within a keeper round trip, and
    /// retrying at once would spin the iterator while a concurrent local claim is in flight.
    queueReplay(std::move(object), std::time(nullptr) + 1);
    resolveSetProcessingUnlocked(path);
}

void ObjectStorageQueueSource::FileIterator::forgetPendingReplay(const std::string & path)
{
    forgetPendingReplay(getOrderingDomain(path), path);
}

void ObjectStorageQueueSource::FileIterator::forgetPendingReplay(const OrderingDomain & domain, const std::string & path) noexcept
{
    const auto it = pending_replays_per_domain.find(domain);
    if (it == pending_replays_per_domain.end())
        return;

    if (const auto path_it = it->second.find(path); path_it != it->second.end())
    {
        it->second.erase(path_it);
        chassert(pending_replays_count > 0);
        --pending_replays_count;
    }
    if (it->second.empty())
        pending_replays_per_domain.erase(it);
}

bool ObjectStorageQueueSource::FileIterator::isBehindPendingReplay(const std::string & path)
{
    if (mode != ObjectStorageQueueMode::ORDERED || pending_replays_per_domain.empty())
        return false;

    const auto domain = getOrderingDomain(path);
    if (hasSmallerPathInDomain(pending_replays_per_domain, domain, path))
        return true;
    const auto shared_domain = getSharedPointerDomain(domain);
    return shared_domain && hasSmallerPathInDomain(pending_replays_per_domain, *shared_domain, path);
}

void ObjectStorageQueueSource::FileIterator::forgetInFlightReplay(const std::string & path)
{
    const auto it = in_flight_replays_per_domain.find(getOrderingDomain(path));
    if (it == in_flight_replays_per_domain.end())
        return;

    if (const auto path_it = it->second.find(path); path_it != it->second.end())
        it->second.erase(path_it);
    if (it->second.empty())
        in_flight_replays_per_domain.erase(it);
}

bool ObjectStorageQueueSource::FileIterator::isBehindInFlightReplay(const std::string & path)
{
    if (mode != ObjectStorageQueueMode::ORDERED || in_flight_replays_per_domain.empty())
        return false;

    const auto domain = getOrderingDomain(path);
    if (hasSmallerPathInDomain(in_flight_replays_per_domain, domain, path))
        return true;
    const auto shared_domain = getSharedPointerDomain(domain);
    return shared_domain && hasSmallerPathInDomain(in_flight_replays_per_domain, *shared_domain, path);
}

void ObjectStorageQueueSource::FileIterator::registerUnresolvedSetProcessingOrInvalidate(const ObjectInfoPtr & object)
{
    if (mode != ObjectStorageQueueMode::ORDERED)
        return;

    try
    {
        registerUnresolvedSetProcessing(object->getPath());
    }
    catch (...)
    {
        /// The file is already taken from the listing or from a queue, and it is neither handed
        /// out nor registered as a barrier: the later files of its domain could be committed
        /// past it. Stop this iterator, as on a failure in `filterProcessableFiles`: its
        /// replacement inherits nothing and lists the file again in order.
        iterator_invalidated = true;
        abandonOrderingBarrierHandOff(object);
        throw;
    }
}

void ObjectStorageQueueSource::FileIterator::registerUnresolvedSetProcessing(const std::string & path)
{
    if (mode != ObjectStorageQueueMode::ORDERED)
        return;

    const auto domain = getOrderingDomain(path);
    std::lock_guard lock(next_mutex);
    /// Register the new barrier before removing the old one: if the insertion throws, the lock is
    /// released before the caller blocks the pass with `abandonOrderingBarrierHandOff`, and a file
    /// of the domain already handed out could pass the gate in between if neither barrier was there.
    /// The in-flight replay left behind on a failure is dropped together with the invalidated iterator.
    insertIntoDomainEntry(unresolved_set_processing_per_domain, domain, [&](auto & paths) { paths.insert(path); });
    if (const auto it = in_flight_replays_per_domain.find(domain); it != in_flight_replays_per_domain.end())
    {
        it->second.erase(path);
        if (it->second.empty())
            in_flight_replays_per_domain.erase(it);
    }
}

void ObjectStorageQueueSource::FileIterator::onSetProcessingException(const ObjectInfoPtr & object)
{
    if (mode != ObjectStorageQueueMode::ORDERED)
        return;

    /// The exception establishes neither the ownership of the file nor its terminal state (e.g.
    /// keeper retries were exhausted before a foreign `processing` node was observed), and the file
    /// is not among the processed files of the source yet, so nothing else would retry it. Keep it
    /// as an ordering barrier and retry it: the iterator outlives the failed source, and committing
    /// a later file of the domain would advance the `processed` pointer past this one.
    /// This is called while the exception of the claim is being handled, which is the one to
    /// report: a failure to queue the retry is only logged, after the barrier is cleaned up.
    try
    {
        std::lock_guard lock(next_mutex);
        retryUnresolvedSetProcessingLater(object);
    }
    catch (...)
    {
        abandonOrderingBarrierHandOff(object);
        tryLogCurrentException(log, "Failed to queue a retry of a file after a failed set-processing attempt");
    }
}

void ObjectStorageQueueSource::FileIterator::resolveSetProcessing(const std::string & path)
{
    if (mode != ObjectStorageQueueMode::ORDERED)
        return;

    std::lock_guard lock(next_mutex);
    resolveSetProcessingUnlocked(path);
}

void ObjectStorageQueueSource::FileIterator::resolveSetProcessingUnlocked(const std::string & path)
{
    if (unresolved_set_processing_per_domain.empty())
        return;

    const auto it = unresolved_set_processing_per_domain.find(getOrderingDomain(path));
    if (it == unresolved_set_processing_per_domain.end())
        return;

    it->second.erase(path);
    if (it->second.empty())
        unresolved_set_processing_per_domain.erase(it);

    set_processing_resolved_cv.notify_all();
}

bool ObjectStorageQueueSource::FileIterator::hasSmallerUnresolvedSetProcessing(const std::string & path)
{
    if (unresolved_set_processing_per_domain.empty())
        return false;

    const auto domain = getOrderingDomain(path);
    if (hasSmallerPathInDomain(unresolved_set_processing_per_domain, domain, path))
        return true;
    const auto shared_domain = getSharedPointerDomain(domain);
    return shared_domain && hasSmallerPathInDomain(unresolved_set_processing_per_domain, *shared_domain, path);
}

ObjectStorageQueueSource::FileIterator::OrderingDomainGate
ObjectStorageQueueSource::FileIterator::waitOrderingDomainGate(const ObjectInfoPtr & object_info)
{
    const auto path = object_info->getPath();
    std::unique_lock lock(next_mutex);

    while (!shutdown_called)
    {
        /// The deferred file is queued before its unresolved barrier is removed, under the same
        /// lock: otherwise its blocker could resolve in between and let a later file of the domain
        /// pass the gate, and nothing would replay this file before the later one is committed.
        /// If queueing it throws, the barrier is still registered and the caller cleans it up
        /// with `abandonOrderingBarrierHandOff`.
        if (isBlockedByForeignHeldFile(path))
        {
            LOG_TEST(log, "Skipping file {}: a smaller file of its ordering domain is processed by another processor", path);
            rememberBlockedFile(object_info);
            resolveSetProcessingUnlocked(path);
            return OrderingDomainGate::Blocked;
        }

        /// A replay which is not handed out yet can wait in a bucket cache behind this file.
        if (isBehindPendingReplay(path) || isBehindInFlightReplay(path))
        {
            LOG_TEST(log, "Deferring file {}: a smaller file of its ordering domain is pending a replay", path);
            deferBehindReplay(object_info);
            resolveSetProcessingUnlocked(path);
            return OrderingDomainGate::BehindReplay;
        }

        if (!hasSmallerUnresolvedSetProcessing(path))
            return OrderingDomainGate::Proceed;

        /// The outcome of the smaller file's set-processing attempt resolves within
        /// one keeper round trip; the timeout only guards against a missed wake-up.
        set_processing_resolved_cv.wait_for(lock, std::chrono::milliseconds(100));
    }

    resolveSetProcessingUnlocked(path);
    return OrderingDomainGate::Shutdown;
}

void ObjectStorageQueueSource::FileIterator::waitAllSetProcessingResolved()
{
    if (mode != ObjectStorageQueueMode::ORDERED)
        return;

    std::unique_lock lock(next_mutex);
    /// The outcome of a set-processing attempt resolves within one keeper round trip;
    /// the timeout only guards against a missed wake-up.
    while (!shutdown_called && !unresolved_set_processing_per_domain.empty())
        set_processing_resolved_cv.wait_for(lock, std::chrono::milliseconds(100));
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
            NextKeyFromBucket result;
            try
            {
                result = getNextKeyFromAcquiredBucket(processor);
            }
            catch (...)
            {
                /// Ordered mode: the bucket acquisition (Keeper I/O) can throw after a file was taken
                /// from the listing or from the replay queue. That file is neither handed out nor queued
                /// any more, and a taken replay stays in `in_flight_replays_per_domain`, deferring the
                /// later files of its domain forever. Continuing would also let the later files of the
                /// listing be committed past the lost one. Stop this iterator instead, as on a failure
                /// in `filterProcessableFiles`: the next one does not inherit anything from it, and its
                /// fresh listing pass lists the lost file again in order.
                if (mode == ObjectStorageQueueMode::ORDERED)
                    iterator_invalidated = true;
                throw;
            }
            object_info = result.object_info;
            file_metadata = result.file_metadata;
            bucket_info = result.bucket_info;

            /// While `mutex` is held: later files of the domain must see this file
            /// as unresolved before they can be handed out.
            if (object_info && !file_metadata)
                registerUnresolvedSetProcessingOrInvalidate(object_info);
        }
        else
        {
            std::lock_guard lock(mutex);

            if (iterator_invalidated)
            {
                LOG_WARNING(log, "Preparing a batch of files failed, stopping the file iterator");
                return {};
            }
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

            /// While `mutex` is held: later files of the domain must see this file
            /// as unresolved before they can be handed out.
            if (object_info && !file_metadata)
                registerUnresolvedSetProcessingOrInvalidate(object_info);
        }

        if (!object_info)
        {
            LOG_TEST(log, "No object left");
            return {};
        }

        if (shutdown_called)
        {
            LOG_DEBUG(log, "Shutdown was called, stopping file iterator");
            if (!file_metadata)
                resolveSetProcessing(object_info->getPath());
            return {};
        }

        if (mode == ObjectStorageQueueMode::ORDERED)
        {
            /// Wait until the set-processing attempts of the smaller files of the ordering
            /// domain are resolved: any of them can still turn out to be foreign-held, and
            /// committing this file would advance the `processed` pointer past a held file.
            ///
            /// `Blocked`: a smaller file of the same ordering domain is held by a foreign
            /// `processing` node: processing this file would advance the `processed` pointer past
            /// the held file and lose it forever. The gate keeps it pending until the blocker
            /// resolves, then it goes through filtering again.
            /// `BehindReplay`: a smaller file of the same ordering domain is pending a replay and
            /// is not handed out yet: the gate queues this file to be replayed together with it,
            /// in path order.
            OrderingDomainGate gate = OrderingDomainGate::Shutdown;
            try
            {
                gate = waitOrderingDomainGate(object_info);
            }
            catch (...)
            {
                abandonOrderingBarrierHandOff(object_info);
                throw;
            }
            if (gate == OrderingDomainGate::Shutdown)
                return {};
            if (gate == OrderingDomainGate::Blocked || gate == OrderingDomainGate::BehindReplay)
            {
                /// If the replay of the file is handed out before this reset completes, its claim
                /// sees our `processing` node, and is retried as an unknown outcome
                /// (see `recheckForeignProcessingLater`).
                if (file_metadata)
                    file_metadata->resetProcessing();
                continue;
            }
        }

        if (!file_metadata)
        {
            bool set_processing = false;
            try
            {
                file_metadata = metadata->getFileMetadata(object_info->getPath(), bucket_info);
                set_processing = file_metadata->trySetProcessing();
            }
            catch (const zkutil::KeeperException & e)
            {
                /// A plain `false` return from trySetProcessing() is a normal outcome (someone
                /// else already claimed/resolved this file); this catches a genuine Keeper
                /// communication failure escaping after retries are exhausted. Covers both the
                /// default (non-hash-ring-batched) claim path and Ordered mode's bucketed path,
                /// which both funnel through this same call when a bucket has no cached file
                /// metadata yet (see bucket_info.keys.emplace_back(object_info, nullptr) above).
                /// The cleanup goes first: the metric update allocates and can throw, and an
                /// exception from this handler is not caught by the sibling `catch (...)`, so
                /// the unresolved claim of the file would stay registered and block its ordering
                /// domain forever.
                onSetProcessingException(object_info);
                DimensionalMetrics::add(
                    DimensionalMetrics::ObjectStorageQueueFailures,
                    {storage_id.getDatabaseName(), storage_id.getTableName(), "set_processing", String(magic_enum::enum_name(e.code))});
                throw;
            }
            catch (...)
            {
                onSetProcessingException(object_info);
                throw;
            }
            if (!set_processing)
            {
                /// If the file is processing by another processor, recheck it when
                /// the cached observation of its `processing` node expires.
                /// In Ordered mode a foreign `processing` node also blocks the later
                /// files of the ordering domain until the file is resolved.
                /// The file is not among the processed files of the source, so if the hand-off
                /// of its ordering barrier throws, nothing would return it: the rest of the
                /// pass is blocked instead, and the next listing pass lists it again.
                try
                {
                    recheckForeignProcessingLater(object_info, file_metadata);
                }
                catch (...)
                {
                    abandonOrderingBarrierHandOff(object_info);
                    throw;
                }
                continue;
            }
            if (mode == ObjectStorageQueueMode::ORDERED)
            {
                /// This server now owns the file: it no longer blocks its ordering domain.
                try
                {
                    std::lock_guard lock(next_mutex);
                    resolveForeignHeldFile(object_info->getPath());
                    resolveSetProcessingUnlocked(object_info->getPath());
                }
                catch (...)
                {
                    abandonOrderingBarrierHandOff(object_info);
                    throw;
                }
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

    fiu_do_on(FailPoints::object_storage_queue_fail_bucket_acquisition,
    {
        throw Exception(ErrorCodes::FAULT_INJECTED, "Failpoint-triggered failure to acquire bucket {}", bucket);
    });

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
    IStreamingStorage & streaming_storage_,
    std::atomic_bool * iterator_consumed_)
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
    , iterator_consumed(iterator_consumed_)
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
                    /* need_only_count */ false,
                    /* count_in_one_chunk */ false,
                    /* top_k_query_condition_cache_key */ nullptr,
                    /* prefetch_input_format */ false,
                    iterator_consumed);
            }
            catch (...)
            {
                /// The iterator could already take a file out of the listing, and it is not in `processed_files`.
                failed_without_file = true;

                /// A cancelled read is not a failure of the file.
                const auto * failed_object = dynamic_cast<const ObjectStorageQueueObjectInfo *>(last_object_iterator->last_object.get());
                if (!failed_object || getCurrentExceptionCode() == ErrorCodes::QUERY_WAS_CANCELLED)
                    throw;

                /// `createReader` took the file from the iterator, but failed to open it.
                const auto message = getCurrentExceptionMessage(true);
                LOG_ERROR(log, "Got an error while opening file {}: {}", failed_object->getPath(), message);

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
                processed_files.back().exception_during_read_code = getCurrentExceptionCode();
                ++progress->acquired_files;
                failed_without_file = false;

                /// The same as for a read error: stop in ordered mode, to preserve the order.
                if (mode == ObjectStorageQueueMode::ORDERED)
                    return {};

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
            ++progress->acquired_files;

            if (auto object_metadata = reader.getObjectInfo()->getObjectMetadata();
                object_metadata && object_metadata->is_last_modified_known)
            {
                processed_files.back().last_modified = object_metadata->last_modified.epochTime();
            }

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

                            metadata_with_tags->tags
                                = object_storage->getObjectMetadata(object_info_for_tags->getPath(), /*with_tags=*/true).tags;
                            object_info_for_tags->setObjectMetadata(*metadata_with_tags);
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
    int error_code)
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

            if (processed_files[i].state != FileState::Processed)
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
        for (const auto & [file_state, file_metadata_, exception_during_read_, exception_during_read_code_, last_modified_] : processed_files)
            if (file_state == FileState::Processed)
                ++processed_count;
    }

    for (size_t i = 0; i < processed_files.size(); ++i)
    {
        const auto & [file_state, file_metadata, exception_during_read, exception_during_read_code, last_modified_] = processed_files[i];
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
                        if (last_processed_file_idx_per_bucket[bucket] == i)
                        {
                            file_metadata->prepareProcessedRequests(requests, created_nodes);
                        }
                        else
                        {
                            file_metadata->prepareResetProcessingRequests(requests);
                        }
                        if (has_partitioning)
                            file_metadata->preparePartitionProcessedMap(file_map);
                    }
                    else
                    {
                        file_metadata->prepareProcessedRequests(requests);
                    }
                    successful_files.push_back(StoredObject(file_metadata->getPath()));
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
                file_metadata->prepareFailedRequests(
                    requests,
                    exception_during_read,
                    /* reduce_retry_count */true);
                break;
            }
        }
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
    for (const auto & [file_state, file_metadata, exception_during_read, exception_during_read_code_, last_modified] : processed_files)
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
            if (!insert_succeeded && file_metadata->wasProcessingResetWithoutFailure())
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
    // `created_nodes` is nullptr here, because it is required only in mutithread case,
    // when `requests` is filled with several `prepareCommitRequests` calls.
    prepareCommitRequests(
        requests,
        insert_succeeded,
        successful_objects,
        last_processed_file_per_partition,
        /* created_nodes */ nullptr,
        exception_message,
        error_code);
    preparePartitionProcessedRequests(requests, last_processed_file_per_partition);

    const auto after_processing = files_metadata->getTableMetadata().after_processing.load();

    if (mode != ObjectStorageQueueMode::EXCLUSIVE && requests.empty() && successful_objects.empty())
        return;

    UnorderedSetWithMemoryTracking<String> post_processing_failed_paths;

    if (!successful_objects.empty())
    {
        if (after_processing != ObjectStorageQueueAction::KEEP)
        {
            auto postProcessor = ObjectStorageQueuePostProcessor(
                getContext(),
                configuration->getType(),
                object_storage,
                getName(),
                storage_id,
                files_metadata->getTableMetadata(),
                after_processing_settings);
            postProcessor.process(successful_objects, post_processing_failed_paths);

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
