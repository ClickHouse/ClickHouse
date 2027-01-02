#include "config.h"
#if USE_AVRO

#include <cstddef>
#include <memory>
#include <optional>
#include <Formats/FormatFilterInfo.h>
#include <Formats/FormatParserSharedResources.h>
#include <Processors/Formats/Impl/ParquetV3BlockInputFormat.h>
#include <Poco/JSON/Array.h>
#include <Poco/JSON/Object.h>
#include <Poco/JSON/Stringifier.h>
#include <Common/Exception.h>
#include <base/arithmeticOverflow.h>
#include <Common/FailPoint.h>


#include <Core/NamesAndTypes.h>
#include <Core/Settings.h>
#include <Databases/DataLake/Common.h>
#include <Databases/DataLake/ICatalog.h>
#include <Disks/DiskObjectStorage/ObjectStorages/StoredObject.h>
#include <Formats/FormatFactory.h>
#include <IO/ReadBufferFromFileBase.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <Interpreters/Context.h>

#include <IO/CompressedReadBufferWrapper.h>
#include <Interpreters/ExpressionActions.h>
#include <Storages/ObjectStorage/DataLakes/Common/Common.h>
#include <Storages/ObjectStorage/DataLakes/DataLakeStorageSettings.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergMetadataFilesCache.h>
#include <Storages/ObjectStorage/StorageObjectStorageSource.h>

#include <Interpreters/IcebergMetadataLog.h>
#include <Storages/ColumnsDescription.h>
#include <Storages/ObjectStorage/DataLakes/Common/AvroForIcebergDeserializer.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/Constant.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergMetadata.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/ManifestFile.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/ManifestFilesPruning.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/PositionDeleteTransform.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/Snapshot.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/StatelessMetadataFileGetter.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/Utils.h>
#include <Storages/ObjectStorage/Utils.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/ExternalPathResolver.h>


#include <IO/SharedThreadPools.h>
#include <Common/ElapsedTimeProfileEventIncrement.h>
#include <Common/ProfileEvents.h>
#include <Common/SharedLockGuard.h>
#include <Common/logger_useful.h>
#include <Common/setThreadName.h>
#include <Common/threadPoolCallbackRunner.h>

namespace ProfileEvents
{
extern const Event IcebergManifestListsRead;
extern const Event IcebergManifestListsReadMicroseconds;
extern const Event IcebergManifestFilesRead;
extern const Event IcebergManifestFilesReadBytes;
extern const Event IcebergManifestFilesReadMicroseconds;
}

namespace DB
{

namespace ErrorCodes
{
extern const int ICEBERG_SPECIFICATION_VIOLATION;
}

namespace FailPoints
{
extern const char iceberg_slow_manifest_read[];
}

namespace Setting
{
extern const SettingsIcebergMetadataLogLevel iceberg_metadata_log_level;
}

namespace Iceberg
{

namespace
{

PartitionFieldSummaries parsePartitionFieldSummaries(const AvroForIcebergDeserializer & manifest_list_deserializer, size_t row)
{
    if (!manifest_list_deserializer.hasPath(c_partitions_contains_null))
        return {};

    auto get_array = [&](const char * path) -> Array
    {
        if (!manifest_list_deserializer.hasPath(path))
            return {};
        auto value = manifest_list_deserializer.getValueFromRowByName(row, path);
        if (value.getType() != Field::Types::Array)
            return {};
        return value.safeGet<Array>();
    };

    const auto contains_null = get_array(c_partitions_contains_null);
    const auto contains_nan = get_array(c_partitions_contains_nan);
    const auto lower_bounds = get_array(c_partitions_lower_bound);
    const auto upper_bounds = get_array(c_partitions_upper_bound);

    if (contains_null.empty() || lower_bounds.size() != contains_null.size() || upper_bounds.size() != contains_null.size())
        return {};

    auto get_optional_string = [](const Array & array, size_t index) -> std::optional<String>
    {
        if (array[index].getType() != Field::Types::String)
            return std::nullopt;
        return array[index].safeGet<String>();
    };

    auto get_flag = [](const Array & array, size_t index) -> bool
    {
        if (index >= array.size() || array[index].getType() != Field::Types::UInt64)
            return false;
        return array[index].safeGet<UInt64>() != 0;
    };

    PartitionFieldSummaries summaries(contains_null.size());
    for (size_t field_index = 0; field_index < summaries.size(); ++field_index)
    {
        summaries[field_index].contains_null = get_flag(contains_null, field_index);
        summaries[field_index].contains_nan = get_flag(contains_nan, field_index);
        summaries[field_index].lower_bound = get_optional_string(lower_bounds, field_index);
        summaries[field_index].upper_bound = get_optional_string(upper_bounds, field_index);
    }
    return summaries;
}

bool useMetadataCacheForManifestFiles(const PersistentTableComponents & persistent_table_components, const ContextPtr & local_context)
{
    return persistent_table_components.metadata_cache
        && local_context->getSettingsRef()[Setting::iceberg_metadata_log_level].value < DB::IcebergMetadataLogLevel::ManifestFileMetadata;
}

/// A file of an external storage is cached per client of that storage, whose name reflects the credentials policy of the
/// session that resolved it, so a session with another policy does not get a file it could not read itself.
String getMetadataFilesCacheKey(
    const PersistentTableComponents & persistent_table_components,
    const IcebergPathFromMetadata & filename,
    const ObjectStoragePtr & storage_to_use,
    const ObjectStoragePtr & base_storage)
{
    auto key = IcebergMetadataFilesCache::getKey(*persistent_table_components.table_uuid, filename.serialize());
    if (storage_to_use != base_storage)
        key += "#" + storage_to_use->getDiskName();
    return key;
}

/// Reads the manifest file from the storage and key that `resolveObjectStorageForPath` resolved its path to.
/// The resolution checks the querying user's grant, so it must precede the lookup in the cache, which is shared between users.
Iceberg::ManifestFileCacheableInfo getResolvedManifestFile(
    const ObjectStoragePtr & object_storage,
    const PersistentTableComponents & persistent_table_components,
    const ContextPtr & local_context,
    const LoggerPtr & log,
    const IcebergPathFromMetadata & filename,
    const ObjectStoragePtr & storage_to_use,
    const String & resolved_key_in_storage)
{
    const bool use_iceberg_metadata_cache = useMetadataCacheForManifestFiles(persistent_table_components, local_context);

    auto create_fn = [&, use_iceberg_metadata_cache]()
    {
        ProfileEvents::increment(ProfileEvents::IcebergManifestFilesRead);
        ProfileEventTimeIncrement<Microseconds> watch(ProfileEvents::IcebergManifestFilesReadMicroseconds);

        RelativePathWithMetadata manifest_object_info(resolved_key_in_storage);
        /// `manifest_length` is not always exact, so the manifest is read to the end without a size.
        manifest_object_info.metadata = ObjectMetadata::fromTableRecords(std::nullopt);

        auto read_settings = local_context->getReadSettings();
        /// Do not utilize filesystem cache if more precise cache enabled
        if (use_iceberg_metadata_cache)
            read_settings.enable_filesystem_cache = false;

        // Test-only: simulate per-object latency.
        fiu_do_on(FailPoints::iceberg_slow_manifest_read,
        {
            std::this_thread::sleep_for(std::chrono::milliseconds(400));
        });

        auto buffer = createReadBuffer(manifest_object_info, storage_to_use, local_context, log, read_settings);
        String manifest_file_bytes;
        readStringUntilEOF(manifest_file_bytes, *buffer);

        ProfileEvents::increment(ProfileEvents::IcebergManifestFilesReadBytes, manifest_file_bytes.size());
        return Iceberg::ManifestFileCacheableInfo::fromBytes(std::move(manifest_file_bytes), filename, getFormatSettings(local_context));
    };

    if (use_iceberg_metadata_cache && persistent_table_components.table_uuid.has_value())
    {
        auto manifest_file = persistent_table_components.metadata_cache->getOrSetManifestFile(
            getMetadataFilesCacheKey(persistent_table_components, filename, storage_to_use, object_storage), create_fn);
        return manifest_file;
    }
    return create_fn();
}

}

Iceberg::ManifestFileCacheableInfo getManifestFile(
    ObjectStoragePtr object_storage,
    const PersistentTableComponents & persistent_table_components,
    ContextPtr local_context,
    LoggerPtr log,
    const IcebergPathFromMetadata & filename,
    ExternalStorageCache & external_storages,
    VerifiedLocalDirectories * verified_directories)
{
    auto [storage_to_use, resolved_key_in_storage] = resolveObjectStorageForPath(
        persistent_table_components.table_location, filename.serialize(), object_storage, external_storages, local_context,
        persistent_table_components.path_resolver, /*in_table_directory*/ nullptr, verified_directories);
    return getResolvedManifestFile(
        object_storage, persistent_table_components, local_context, log, filename, storage_to_use, resolved_key_in_storage);
}

Iceberg::ManifestFileIterator::ManifestFileEntriesHandle getManifestFileEntriesHandle(
    ObjectStoragePtr object_storage,
    const PersistentTableComponents & persistent_table_components,
    ContextPtr local_context,
    LoggerPtr log,
    const ManifestFileCacheKey & cache_key,
    Int32 table_snapshot_schema_id,
    Int32 table_format_version,
    ExternalStorageCache & external_storages,
    IcebergSchemaProcessor::LegacySchemaScopePtr legacy_schema_scope,
    Poco::JSON::Array::Ptr table_partition_specs)
{
    auto cacheable_info = getManifestFile(
        object_storage,
        persistent_table_components,
        local_context,
        log,
        cache_key.manifest_file_path,
        external_storages);

    return getManifestFileEntriesHandle(
        cacheable_info, persistent_table_components, local_context, cache_key, table_snapshot_schema_id, table_format_version,
        std::move(legacy_schema_scope), table_partition_specs);
}

Iceberg::ManifestFileIterator::ManifestFileEntriesHandle getManifestFileEntriesHandle(
    ObjectStoragePtr object_storage,
    const PersistentTableComponents & persistent_table_components,
    ContextPtr local_context,
    LoggerPtr log,
    const ManifestFileCacheKey & cache_key,
    Int32 table_snapshot_schema_id,
    Int32 table_format_version,
    ExternalStorageCache & external_storages,
    Poco::JSON::Array::Ptr table_partition_specs)
{
    return getManifestFileEntriesHandle(
        object_storage, persistent_table_components, local_context, log, cache_key, table_snapshot_schema_id, table_format_version,
        external_storages, persistent_table_components.schema_processor->getLegacySchemaScope(), table_partition_specs);
}

Iceberg::ManifestFileIterator::ManifestFileEntriesHandle getManifestFileEntriesHandle(
    const ManifestFileCacheableInfo & manifest_file,
    const PersistentTableComponents & persistent_table_components,
    ContextPtr local_context,
    const ManifestFileCacheKey & cache_key,
    Int32 table_snapshot_schema_id,
    Int32 table_format_version,
    Poco::JSON::Array::Ptr table_partition_specs)
{
    return getManifestFileEntriesHandle(
        manifest_file, persistent_table_components, local_context, cache_key, table_snapshot_schema_id, table_format_version,
        persistent_table_components.schema_processor->getLegacySchemaScope(), table_partition_specs);
}

Iceberg::ManifestFileIterator::ManifestFileEntriesHandle getManifestFileEntriesHandle(
    const ManifestFileCacheableInfo & manifest_file,
    const PersistentTableComponents & persistent_table_components,
    ContextPtr local_context,
    const ManifestFileCacheKey & cache_key,
    Int32 table_snapshot_schema_id,
    Int32 table_format_version,
    IcebergSchemaProcessor::LegacySchemaScopePtr legacy_schema_scope,
    Poco::JSON::Array::Ptr table_partition_specs)
{
    auto iterator = Iceberg::ManifestFileIterator::create(
        manifest_file.getDeserializer(),
        cache_key.manifest_file_path,
        persistent_table_components.path_resolver,
        *persistent_table_components.schema_processor,
        cache_key.added_sequence_number,
        cache_key.added_snapshot_id,
        cache_key.first_row_id,
        cache_key.partition_spec_id,
        local_context,
        nullptr,
        table_snapshot_schema_id,
        table_format_version,
        std::move(legacy_schema_scope),
        table_partition_specs);

    while (iterator->next())
    {
    }

    return iterator->getFilesWithoutDeletedHandle();
}

ManifestFileCacheKeys getManifestList(
    ObjectStoragePtr object_storage,
    const PersistentTableComponents & persistent_table_components,
    ContextPtr local_context,
    const IcebergPathFromMetadata & filename,
    LoggerPtr log,
    ExternalStorageCache & external_storages)
{
    IcebergMetadataLogLevel log_level = local_context->getSettingsRef()[Setting::iceberg_metadata_log_level].value;

    bool use_iceberg_metadata_cache
        = (persistent_table_components.metadata_cache && log_level < DB::IcebergMetadataLogLevel::ManifestListMetadata);

    /// Resolved before the cache lookup: it checks the querying user's grant, and the cache is shared between users.
    auto [storage_to_use, key_in_storage] = resolveObjectStorageForPath(
        persistent_table_components.table_location, filename.serialize(), object_storage, external_storages, local_context,
        persistent_table_components.path_resolver);

    auto create_fn = [&, use_iceberg_metadata_cache]()
    {
        ProfileEvents::increment(ProfileEvents::IcebergManifestListsRead);
        ProfileEventTimeIncrement<Microseconds> watch(ProfileEvents::IcebergManifestListsReadMicroseconds);

        RelativePathWithMetadata object_info(key_in_storage);

        auto read_settings = local_context->getReadSettings();
        /// Do not utilize filesystem cache if more precise cache enabled
        if (use_iceberg_metadata_cache)
            read_settings.enable_filesystem_cache = false;

        auto manifest_list_buf = createReadBuffer(object_info, storage_to_use, local_context, log, read_settings);
        AvroForIcebergDeserializer manifest_list_deserializer(std::move(manifest_list_buf), filename, getFormatSettings(local_context));

        /// The manifest list's own Avro metadata governs how it is parsed. A table whose
        /// `format-version` was upgraded from v1 to v2 by an external tool (e.g. Spark) may
        /// still reference v1 manifest lists, and those do not carry the v2-only
        /// `sequence_number`/`content` columns.
        const Int64 manifest_list_format_version = manifest_list_deserializer.getFormatVersionFromManifestFileMetadata();

        /// Iceberg Java before 1.5 names the file counts `added_data_files_count` etc.
        auto files_count_field = [&](const char * name, const char * old_name)
        { return manifest_list_deserializer.hasPath(name) ? name : old_name; };
        const char * added_files_count_field = files_count_field(f_added_files_count, f_added_data_files_count);
        const char * existing_files_count_field = files_count_field(f_existing_files_count, f_existing_data_files_count);
        const char * deleted_files_count_field = files_count_field(f_deleted_files_count, f_deleted_data_files_count);

        ManifestFileCacheKeys manifest_file_cache_keys;

        insertRowToLogTable(
            local_context,
            [&] { return manifest_list_deserializer.getMetadataContent(); },
            DB::IcebergMetadataLogLevel::ManifestListMetadata,
            persistent_table_components.table_path,
            filename,
            std::nullopt,
            std::nullopt);

        for (size_t i = 0; i < manifest_list_deserializer.rows(); ++i)
        {
            const IcebergPathFromMetadata manifest_file_name = IcebergPathFromMetadata::deserialize(
                manifest_list_deserializer.getValueFromRowByName(i, f_manifest_path, TypeIndex::String).safeGet<std::string>());
            Int64 added_sequence_number = 0;
            auto added_snapshot_id = manifest_list_deserializer.getValueFromRowByName(i, f_added_snapshot_id);
            if (added_snapshot_id.isNull())
                throw Exception(
                    ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
                    "Manifest list entry at index {} has null value for field '{}', but it is required",
                    i,
                    f_added_snapshot_id);

            ManifestFileContentType content_type = ManifestFileContentType::DATA;
            Int64 manifest_length
                = manifest_list_deserializer.getValueFromRowByName(i, f_manifest_length, TypeIndex::Int64).safeGet<Int64>();
            if (manifest_length < 0)
            {
                throw Exception(
                    ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
                    "Manifest list entry at index {} has negative value for field '{}', but it is required",
                    i,
                    f_manifest_length);
            }
            if (manifest_list_format_version > 1 && manifest_list_deserializer.hasPath(f_sequence_number))
                added_sequence_number
                    = manifest_list_deserializer.getValueFromRowByName(i, f_sequence_number, TypeIndex::Int64).safeGet<Int64>();
            if (manifest_list_format_version > 1 && manifest_list_deserializer.hasPath(f_content))
            {
                /// The value comes from the file: casting an arbitrary integer to the enum and
                /// comparing it with the enumerators below would be undefined behaviour, and an
                /// out-of-range value would be silently treated as a data manifest.
                const auto content_type_value
                    = manifest_list_deserializer.getValueFromRowByName(i, f_content, TypeIndex::Int32).safeGet<Int32>();
                if (content_type_value < Int32(Iceberg::ManifestFileContentType::DATA)
                    || content_type_value > Int32(Iceberg::ManifestFileContentType::DELETE))
                    throw Exception(
                        ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
                        "Manifest list entry at index {} has an unexpected value {} of the field '{}'",
                        i,
                        content_type_value,
                        f_content);
                content_type = Iceberg::ManifestFileContentType(content_type_value);
            }
            if (!manifest_list_deserializer.hasPath(f_partition_spec_id))
                throw Exception(
                    ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
                    "Manifest list entry at index {} is missing required field '{}'",
                    i,
                    f_partition_spec_id);
            Int32 partition_spec_id = static_cast<Int32>(
                manifest_list_deserializer.getValueFromRowByName(i, f_partition_spec_id, TypeIndex::Int32).safeGet<Int32>());
            Int64 live_files_count = 0;
            for (const auto * count_field : {added_files_count_field, existing_files_count_field})
            {
                if (!manifest_list_deserializer.hasPath(count_field))
                    continue;
                auto count = manifest_list_deserializer.getValueFromRowByName(i, count_field);
                if (count.isNull())
                    continue;
                /// The counts are `int` in the specification, but the type is taken from the schema of the file,
                /// so the values can be arbitrary `long`s and their sum can overflow.
                if (common::addOverflow(live_files_count, std::max<Int64>(0, count.safeGet<Int64>()), live_files_count))
                    throw Exception(
                        ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
                        "Manifest list entry at index {} has too large value of the field '{}'",
                        i,
                        count_field);
            }
            Int64 entries_count = 0;
            for (const auto * count_field : {added_files_count_field, existing_files_count_field, deleted_files_count_field})
            {
                auto count = manifest_list_deserializer.hasPath(count_field)
                    ? manifest_list_deserializer.getValueFromRowByName(i, count_field) : Field();
                if (count.isNull() || count.safeGet<Int64>() < 0
                    || common::addOverflow(entries_count, count.safeGet<Int64>(), entries_count))
                {
                    entries_count = -1;
                    break;
                }
            }

            std::optional<UInt64> first_row_id;
            if (manifest_list_format_version > 2 && manifest_list_deserializer.hasPath(f_manifest_first_row_id))
            {
                auto first_row_id_value = manifest_list_deserializer.getValueFromRowByName(i, f_manifest_first_row_id);
                if (!first_row_id_value.isNull())
                    first_row_id = first_row_id_value.safeGet<Int64>();
            }

            manifest_file_cache_keys.emplace_back(
                manifest_file_name, manifest_length, added_sequence_number, added_snapshot_id.safeGet<Int64>(), content_type,
                partition_spec_id, parsePartitionFieldSummaries(manifest_list_deserializer, i), live_files_count, first_row_id,
                entries_count);

            insertRowToLogTable(
                local_context,
                [&] { return manifest_list_deserializer.getContent(i); },
                DB::IcebergMetadataLogLevel::ManifestListEntry,
                persistent_table_components.table_path,
                filename,
                i,
                std::nullopt);
        }
        /// We only return the list of {file name, seq number} for cache.
        /// Because ManifestList holds a list of ManifestFilePtr which consume much memory space.
        /// ManifestFilePtr is shared pointers can be held for too much time, so we cache ManifestFile separately.
        return manifest_file_cache_keys;
    };

    ManifestFileCacheKeys manifest_file_cache_keys;
    if (use_iceberg_metadata_cache && persistent_table_components.table_uuid.has_value())
        manifest_file_cache_keys = persistent_table_components.metadata_cache->getOrSetManifestFileCacheKeys(
            getMetadataFilesCacheKey(persistent_table_components, filename, storage_to_use, object_storage), create_fn);
    else
        manifest_file_cache_keys = create_fn();
    return manifest_file_cache_keys;
}

ManifestFileCacheKeys getEmbeddedManifests(const Poco::JSON::Object::Ptr & snapshot_object)
{
    const Int64 snapshot_id = snapshot_object->getValue<Int64>(f_metadata_snapshot_id);
    const auto manifests = snapshot_object->getArray(f_manifests);
    if (!manifests)
        throw Exception(
            ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION, "Field '{}' of snapshot {} is not an array", f_manifests, snapshot_id);

    ManifestFileCacheKeys result;
    result.reserve(manifests->size());
    for (UInt32 i = 0; i < manifests->size(); ++i)
        result.emplace_back(
            IcebergPathFromMetadata::deserialize(manifests->getElement<String>(i)),
            /* manifest_file_byte_size */ 0,
            /* added_sequence_number */ 0,
            /* added_snapshot_id */ snapshot_id,
            ManifestFileContentType::DATA,
            /* partition_spec_id */ 0,
            PartitionFieldSummaries{},
            /* live_files_count */ 0,
            /* first_row_id */ std::nullopt);
    return result;
}

ManifestFilesPrefetcher::Fetch::Fetch(ManifestFilesPrefetcher & owner_, const ManifestFileCacheKey & manifest_, size_t leased_bytes_)
    : owner(owner_)
    , manifest(manifest_)
    , leased_bytes(leased_bytes_)
{
    ++owner.leased;
    owner.leased_bytes += leased_bytes;
}

ManifestFilesPrefetcher::Fetch::~Fetch()
{
    if (pending.valid())
        pending.wait();
    owner.leased_bytes -= leased_bytes;
    --owner.leased;
}

ManifestFileCacheableInfo ManifestFilesPrefetcher::Fetch::get()
{
    if (!cached)
        cached = pending.get();
    return *cached;
}

ManifestFilesPrefetcher::ManifestFilesPrefetcher(
    ObjectStoragePtr object_storage_,
    const PersistentTableComponents & persistent_table_components_,
    ContextPtr local_context_,
    LoggerPtr log_,
    ManifestFileCacheKeys manifests_,
    std::shared_ptr<ExternalStorageCache> external_storages_)
    : object_storage(std::move(object_storage_))
    , persistent_table_components(persistent_table_components_)
    , local_context(std::move(local_context_))
    , log(std::move(log_))
    , manifests(std::move(manifests_))
    , external_storages(std::move(external_storages_))
    , use_metadata_cache(
          useMetadataCacheForManifestFiles(persistent_table_components, local_context) && persistent_table_components.table_uuid.has_value())
{
    fill();
}

ManifestFilesPrefetcher::~ManifestFilesPrefetcher()
{
    *stopped = true;
    window.clear();
}

ManifestFilesPrefetcher::FetchPtr ManifestFilesPrefetcher::take()
{
    fill();
    if (window.empty())
        return nullptr;
    auto fetch = std::move(window.front());
    window.pop_front();
    return fetch;
}

void ManifestFilesPrefetcher::fill()
{
    auto runner = threadPoolCallbackRunnerUnsafe<ManifestFileCacheableInfo>(getIOThreadPool().get(), ThreadName::ICEBERG_ITERATOR);

    while (next_to_fetch < manifests.size() && leased < max_manifest_files_in_flight)
    {
        const auto & manifest = manifests[next_to_fetch];

        std::optional<ManifestFileCacheableInfo> cached;
        /// The storage and key of the manifest file, if resolved here; a read that misses the cache reuses them.
        std::optional<std::pair<ObjectStoragePtr, String>> resolved;
        if (use_metadata_cache)
        {
            /// Resolved before the cache lookup: it checks the querying user's grant, and the cache is shared between users.
            resolved = resolveObjectStorageForPath(
                persistent_table_components.table_location, manifest.manifest_file_path.serialize(), object_storage, *external_storages,
                local_context, persistent_table_components.path_resolver, /*in_table_directory*/ nullptr, verified_directories.get());
            cached = persistent_table_components.metadata_cache->tryGetManifestFile(
                getMetadataFilesCacheKey(persistent_table_components, manifest.manifest_file_path, resolved->first, object_storage));
        }

        const size_t known_bytes = manifest.manifest_file_byte_size;
        const size_t bytes = cached ? 0 : (known_bytes != 0 ? known_bytes : max_manifest_bytes_in_flight);
        if (bytes != 0 && leased_bytes != 0 && leased_bytes + bytes > max_manifest_bytes_in_flight)
            break;

        auto fetch = FetchPtr(new Fetch(*this, manifest, bytes));
        if (cached)
            fetch->cached = std::move(cached);
        else
            fetch->pending = runner(
                [stopped_ = stopped, object_storage_ = object_storage, components = persistent_table_components, context = local_context, log_ = log, path = manifest.manifest_file_path, external_storages_ = external_storages, verified_directories_ = verified_directories, resolved_ = resolved]
                {
                    if (*stopped_)
                        return ManifestFileCacheableInfo{};
                    if (resolved_)
                        return getResolvedManifestFile(object_storage_, components, context, log_, path, resolved_->first, resolved_->second);
                    return getManifestFile(
                        object_storage_, components, context, log_, path, *external_storages_, verified_directories_.get());
                },
                Priority{});

        window.push_back(std::move(fetch));
        ++next_to_fetch;
    }
}

}
}

#endif
