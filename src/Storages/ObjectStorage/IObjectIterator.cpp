#include <Storages/VirtualColumnUtils.h>
#include <Storages/ObjectStorage/IObjectIterator.h>
#include <Interpreters/ExpressionActions.h>
#include <Interpreters/Cache/QueryConditionCache.h>
#include <Formats/FormatFactory.h>
#include <Formats/FormatFilterInfo.h>
#include <Interpreters/Context.h>
#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>
#include <IO/CompressionMethod.h>
#include <IO/ReadBufferFromFileBase.h>
#include <IO/Archives/ArchiveEntryPositions.h>
#include <Core/Settings.h>
#include <Core/Defines.h>
#include <Core/ProtocolDefines.h>
#include <Storages/ObjectStorage/Utils.h>
#include <Storages/ObjectStorage/StorageObjectStorageSource.h>
#include <Processors/Formats/IInputFormat.h>
#include <Common/ProfileEvents.h>
#include <Common/SipHash.h>
#include <Common/maskURIPassword.h>
#include <Common/logger_useful.h>

namespace ProfileEvents
{
    extern const Event ObjectStorageListedObjects;
    extern const Event ObjectStoragePredicateFilteredObjects;
    extern const Event ObjectStorageQueryConditionCacheSkippedFiles;
    extern const Event ObjectStorageQueryConditionCacheSkippedRowGroups;
}

namespace DB
{

namespace Setting
{
    extern const SettingsUInt64 cluster_table_function_buckets_batch_size;
    extern const SettingsBool cluster_table_function_split_by_split_offsets;
}

static ExpressionActionsPtr getExpressionActions(
    const DB::ActionsDAG & filter_,
    const NamesAndTypesList & virtual_columns_,
    const ContextPtr & context_)
{
    auto filter = VirtualColumnUtils::createPathAndFileFilterDAG(filter_.getOutputs().at(0), virtual_columns_, context_);
    if (filter.has_value())
    {
        VirtualColumnUtils::buildSetsForDAG(*filter, context_);
        return std::make_shared<ExpressionActions>(std::move(*filter), ExpressionActionsSettings(context_));
    }
    return nullptr;
}

ObjectIteratorWithPathAndFileFilter::ObjectIteratorWithPathAndFileFilter(
    ObjectIterator iterator_,
    const DB::ActionsDAG & filter_,
    const NamesAndTypesList & virtual_columns_,
    const NamesAndTypesList & hive_partition_columns_,
    StorageObjectStorageConfigurationPtr configuration_,
    const ContextPtr & context_,
    std::function<void(FileProgress)> file_progress_callback_)
    : WithContext(context_)
    , iterator(std::move(iterator_))
    , configuration(std::move(configuration_))
    , virtual_columns(virtual_columns_)
    , hive_partition_columns(hive_partition_columns_)
    , filter_actions(getExpressionActions(filter_, virtual_columns, context_))
    , file_progress_callback(std::move(file_progress_callback_))
{
}

ObjectInfoPtr ObjectIteratorWithPathAndFileFilter::next(size_t id)
{
    while (true)
    {
        auto object = iterator->next(id);
        if (!object)
            break;

        if (emit_profile_events)
            ProfileEvents::increment(ProfileEvents::ObjectStorageListedObjects);

        if (filter_actions)
        {
            const auto key = object->getPath();
            std::vector<std::string> keys({key});

            /// Must be the formatter the `_path` column is produced with: this filter is
            /// evaluated against that column's values.
            auto path = formatObjectPath(*configuration, key, /*include_connection_info=*/false);

            /// `_path` exposes the metadata URI, while `_file` comes from the resolved key, which can differ
            /// from the URI suffix (e.g. a query part that is not part of the key).
            std::optional<std::vector<std::string>> file_names;
            if (auto metadata_path = object->getPathInDataLakeMetadata())
            {
                path = *metadata_path;
                file_names.emplace(std::vector<std::string>{object->getFileName()});
            }

            VirtualColumnUtils::filterSourcesByIndexes(
                keys,
                VirtualColumnUtils::getFilterByPathAndFileIndexes(
                    std::vector<std::string>{path}, filter_actions,
                    virtual_columns, hive_partition_columns, getContext(),
                    /*format_settings=*/std::nullopt, file_names ? &*file_names : nullptr));

            if (keys.empty())
            {
                if (emit_profile_events)
                    ProfileEvents::increment(ProfileEvents::ObjectStoragePredicateFilteredObjects);
                LOG_TRACE(log, "Filtered out object: {}", object->getPath());
                continue;
            }
        }

        if (file_progress_callback && !scan_totals_requested)
        {
            if (auto metadata = object->getObjectMetadata())
                file_progress_callback(FileProgress(0, metadata->size_bytes));
            else if (auto hint = object->getFileSizeHint())
                file_progress_callback(FileProgress(0, *hint));
        }

        return object;
    }
    return {};
}

bool ObjectIteratorWithPathAndFileFilter::requestScanTotals()
{
    /// A filter by `_path` or `_file` drops objects that `iterator` has counted in its totals.
    if (filter_actions)
        return false;

    scan_totals_requested = iterator->requestScanTotals();
    return scan_totals_requested;
}

std::string ObjectInfo::getPathOrPathToArchiveIfArchive() const
{
    if (isArchive())
        return getPathToArchive();
    return getPath();
}


ObjectIteratorSplitByBuckets::ObjectIteratorSplitByBuckets(
    ObjectIterator iterator_,
    StorageObjectStorageConfigurationPtr configuration_,
    ObjectStoragePtr object_storage_,
    const ContextPtr & context_,
    std::shared_ptr<const std::atomic<UInt64>> min_worker_protocol_version_,
    const StorageID & storage_id_,
    FormatFilterInfoPtr format_filter_info_)
    : WithContext(context_)
    , iterator(std::move(iterator_))
    , configuration(std::move(configuration_))
    , object_storage(object_storage_)
    , format_settings(getFormatSettings(context_))
    , storage_id(storage_id_)
    , format_filter_info(std::move(format_filter_info_))
    , min_worker_protocol_version(std::move(min_worker_protocol_version_))
{
    if (format_filter_info && format_filter_info->condition_hash)
        query_condition_cache = context_->getQueryConditionCache();
}

ObjectInfoPtr ObjectIteratorSplitByBuckets::next(size_t id)
{
    while (true)
    {
        {
            std::unique_lock lock(mutex);
            objects_split_cv.wait(
                lock, [&] { return !pending_objects_info.empty() || !iterator_exhausted || objects_being_split == 0; });

            if (!pending_objects_info.empty())
            {
                auto result = std::move(pending_objects_info.front());
                pending_objects_info.pop();
                return result;
            }

            if (iterator_exhausted)
                return {};

            ++objects_being_split;
        }

        try
        {
            auto object_info = iterator->next(id);
            auto buckets = object_info ? splitToBuckets(object_info) : ObjectInfos{};

            std::lock_guard lock(mutex);
            if (!object_info)
                iterator_exhausted = true;
            for (auto & bucket : buckets)
                pending_objects_info.push(std::move(bucket));
            --objects_being_split;
        }
        catch (...)
        {
            std::lock_guard lock(mutex);
            --objects_being_split;
            objects_split_cv.notify_all();
            throw;
        }
        objects_split_cv.notify_all();
    }
}

ObjectInfos ObjectIteratorSplitByBuckets::splitToBuckets(const ObjectInfoPtr & object_info) const
{
    /// An archive entry is read through the archive, not by its own key, so it stays one task.
    if (object_info->isArchive())
        return {object_info};

    /// A worker of an older version keeps the row count and the query condition cache per file, so it gets whole files.
    if (!min_worker_protocol_version
        || min_worker_protocol_version->load() < DBMS_CLUSTER_PROCESSING_PROTOCOL_VERSION_WITH_FILE_BUCKET_BYTE_RANGE)
        return {object_info};

    /// The format of this file, which a data lake can tell per file (an Iceberg table may hold `ORC` files), as the reader does.
    /// Formats other than `Parquet` have no internal blocks, so the file stays one task.
    /// Dropping it here would make `bucket` granularity return no rows.
    auto splitter = FormatFactory::instance().getSplitter(object_info->getFileFormat().value_or(configuration->format));
    if (!splitter)
        return {object_info};

    /// A compressed file is read only from its start.
    if (chooseCompressionMethod(object_info->getFileName(), configuration->compression_method) != CompressionMethod::None)
        return {object_info};

    ObjectInfos result;

    RowGroupIndices matching_row_groups;
    bool has_cache_entry = false;
    if (query_condition_cache)
    {
        const auto query_condition_cache_key = object_info->getQueryConditionCacheIdentifier(object_storage);
        auto matching_marks = query_condition_cache->read(
            storage_id.uuid,
            query_condition_cache_key,
            *format_filter_info->condition_hash);
        if (matching_marks.has_value())
        {
            has_cache_entry = true;
            const auto & marks = *matching_marks;
            for (size_t i = 0; i < marks.size(); ++i)
                if (marks[i])
                    matching_row_groups.push_back(i);
            ProfileEvents::increment(
                ProfileEvents::ObjectStorageQueryConditionCacheSkippedRowGroups, marks.size() - matching_row_groups.size());
            if (matching_row_groups.empty())
            {
                ProfileEvents::increment(ProfileEvents::ObjectStorageQueryConditionCacheSkippedFiles);
                return {};
            }
        }
    }

    const auto & settings = getContext()->getSettingsRef();
    size_t bucket_size = settings[Setting::cluster_table_function_buckets_batch_size];
    if (!has_cache_entry)
    {
        auto file_size = getKnownObjectSize(*object_info);
        const auto metadata = object_info->getObjectMetadata();
        if (!file_size && (!metadata || (!metadata->is_fetched && !metadata->is_from_table_records)))
        {
            /// The worker skips a missing file or fails on it, as with a whole-file task.
            auto fetched = tryGetObjectMetadataForRead(*object_storage, object_info->relative_path_with_metadata, /*with_tags=*/ false);
            if (!fetched)
                return {object_info};
            object_info->relative_path_with_metadata.metadata = std::move(*fetched);
            file_size = getKnownObjectSize(*object_info);
        }
        if (file_size && *file_size <= bucket_size)
            return {object_info};
    }

    VectorWithMemoryTracking<FileBucketInfoPtr> file_bucket_infos;
    if (settings[Setting::cluster_table_function_split_by_split_offsets] && !has_cache_entry)
    {
        if (auto file_size = object_info->getFileSizeHint())
            file_bucket_infos = splitter->splitByByteRanges(bucket_size, *file_size, object_info->getSplitOffsetsHint());
    }
    if (file_bucket_infos.empty())
    {
        auto & object = object_info->relative_path_with_metadata;
        if (!object.metadata)
            object.metadata = StorageObjectStorageSource::tryMakeObjectMetadataFromTableRecords(
                *configuration, *object_info, object_storage, storage_id);
        auto storage_to_use = object_info->getResolvedStorage(object_storage);
        auto buffer = createReadBuffer(object, storage_to_use, getContext(), log);
        file_bucket_infos = splitter->splitToBuckets(bucket_size, *buffer, object, format_settings, getContext());
    }

    if (!has_cache_entry && file_bucket_infos.size() == 1)
        return {object_info};

    for (const auto & file_bucket : file_bucket_infos)
    {
        auto copy_object_info = object_info->clone();
        if (has_cache_entry)
        {
            auto filtered = file_bucket->filterByMatchingRowGroups(matching_row_groups);
            if (!filtered)
                continue;
            copy_object_info->file_bucket_info = std::move(filtered);
        }
        else
        {
            copy_object_info->file_bucket_info = file_bucket;
        }
        result.push_back(std::move(copy_object_info));
    }
    return result;
}

std::optional<size_t> getKnownObjectSize(const ObjectInfo & object_info)
{
    if (auto size = object_info.getFileSizeHint())
        return size;
    /// The placeholder of a skipped metadata request has size 0 too, but is not fetched.
    if (auto metadata = object_info.getObjectMetadata(); metadata && metadata->is_size_known && (metadata->size_bytes || metadata->is_fetched))
        return metadata->size_bytes;
    return std::nullopt;
}

String ObjectInfo::getIdentifier(bool include_file_bucket_info) const
{
    return getArchiveEntryKey(getIdentifierForPath(getPath(), include_file_bucket_info), archive_entry_index);
}

String ObjectInfo::getQueryConditionCacheIdentifier(const ObjectStoragePtr & base_storage) const
{
    const auto metadata_path = getPathInDataLakeMetadata();
    if (!metadata_path)
        return getIdentifier(/*include_file_bucket_info=*/ false);

    String result = getIdentifierForPath(*metadata_path, /*include_file_bucket_info=*/ false);
    String redacted_path = metadata_path->substr(0, metadata_path->find_first_of("?#"));
    if (maskURIUserinfo(redacted_path) || redacted_path.size() != metadata_path->size())
        result = getIdentifierForPath(redacted_path, /*include_file_bucket_info=*/ false) + "#path=" + sipHash128String(result);

    /// The name of an external storage is an opaque digest of the endpoint and the credentials of its client.
    if (const auto storage = getResolvedStorage(base_storage); storage != base_storage)
        result += "#storage=" + storage->getDiskName();
    return result;
}

String ObjectInfo::getIdentifierForPath(const String & path, bool include_file_bucket_info) const
{
    String result = path;
    if (relative_path_with_metadata.read_source_index)
        result = std::to_string(*relative_path_with_metadata.read_source_index) + ":" + result;
    if (include_file_bucket_info && file_bucket_info)
        result += file_bucket_info->getIdentifier();
    return result;
}

}
