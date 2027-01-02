#include <Storages/ObjectStorage/DataLakes/Iceberg/SnapshotSummary.h>
#include <base/defines.h>
#include <DataTypes/DataTypeString.h>
#include <base/sleep.h>
#include <fmt/ranges.h>
#include <array>
#include "config.h"

#if USE_AVRO

#include <algorithm>
#include <cstddef>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <tuple>
#include <utility>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnSet.h>
#include <Core/UUID.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeSet.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/TypeTree.h>
#include <Formats/FormatFilterInfo.h>
#include <Formats/FormatParserSharedResources.h>
#include <Formats/ReadSchemaUtils.h>
#include <Functions/FunctionFactory.h>
#include <Functions/IFunctionAdaptors.h>
#include <Functions/tuple.h>
#include <Processors/Formats/ISchemaReader.h>
#include <Processors/Formats/Impl/ParquetV3BlockInputFormat.h>
#include <Processors/Sources/SourceFromSingleChunk.h>
#include <Processors/Formats/Impl/Puffin/PuffinCommon.h>
#include <Processors/Transforms/FilterTransform.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <Storages/ObjectStorage/StorageObjectStorageConfiguration.h>
#include <fmt/format.h>
#include <Poco/JSON/Array.h>
#include <Poco/JSON/Object.h>
#include <Poco/JSON/Stringifier.h>
#include <Common/Exception.h>
#include <Common/maskURIPassword.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>

#include <Interpreters/PreparedSets.h>
#include <Interpreters/ProcessList.h>
#include <Storages/ObjectStorage/Utils.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/ExternalPathResolver.h>

#include <Core/ColumnsWithTypeAndName.h>
#include <Core/ServerSettings.h>
#include <Core/Settings.h>
#include <Core/NamesAndTypes.h>
#include <Databases/DataLake/Common.h>
#include <Databases/DataLake/ICatalog.h>
#include <Disks/DiskObjectStorage/ObjectStorages/StoredObject.h>
#include <Disks/DiskType.h>
#include <Formats/FormatFactory.h>
#include <IO/ReadBufferFromFileBase.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <Parsers/ASTLiteral.h>
#include <IO/VarInt.h>
#include <Interpreters/Context.h>
#include <Interpreters/IcebergMetadataLog.h>
#include <Parsers/StorageID.h>

#include <Storages/ObjectStorage/DataLakes/Common/Common.h>
#include <Storages/ObjectStorage/StorageObjectStorageSource.h>
#include <IO/CompressedReadBufferWrapper.h>
#include <Interpreters/ExpressionActions.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergFieldParseHelpers.h>
#include <Storages/ObjectStorage/DataLakes/DataLakeStorageSettings.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergMetadataFilesCache.h>

#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>
#include <Storages/ColumnsDescription.h>
#include <Storages/ObjectStorage/DataLakes/Common/AvroForIcebergDeserializer.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/Constant.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/ExpireSnapshotsExecute.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/RemoveOrphanFilesExecute.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergDataObjectInfo.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergIterator.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergMetadata.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergTableStateSnapshot.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergWrites.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/AlterDropPartitionExecutor.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/ManifestColumnStatistics.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/ManifestFile.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/Compaction.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/ManifestFilesPruning.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/ManifestListPruning.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/MetadataGenerator.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/Mutations.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/PositionDeleteTransform.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/Snapshot.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/SnapshotFilesTraversal.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/SnapshotWriter.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/StatelessMetadataFileGetter.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/Utils.h>

#include <Storages/IStorage.h>
#include <Storages/PartitionCommands.h>
#include <Common/FailPoint.h>
#include <Common/FieldVisitorToString.h>

#include <Common/ProfileEvents.h>
#include <Common/SharedLockGuard.h>
#include <Common/logger_useful.h>
#include <Common/setThreadName.h>
#include <Common/threadPoolCallbackRunner.h>
#include <IO/SharedThreadPools.h>

#include <IO/WriteHelpers.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/SchemaProcessor.h>

namespace ProfileEvents
{
extern const Event IcebergIteratorInitializationMicroseconds;
extern const Event IcebergMetadataUpdateMicroseconds;
extern const Event IcebergTrivialCountOptimizationApplied;
extern const Event IcebergMinMaxOptimizationApplied;
extern const Event IcebergGetTableStateMicroseconds;
extern const Event IcebergMetadataJSONSchemaRegistrations;
}

namespace DB
{

namespace DataLakeStorageSetting
{
extern const DataLakeStorageSettingsString iceberg_metadata_file_path;
extern const DataLakeStorageSettingsString iceberg_metadata_table_uuid;
extern const DataLakeStorageSettingsUInt32 iceberg_metadata_async_prefetch_period_ms;
extern const DataLakeStorageSettingsBool iceberg_recent_metadata_file_by_last_updated_ms_field;
extern const DataLakeStorageSettingsBool iceberg_use_version_hint;
extern const DataLakeStorageSettingsNonZeroUInt64 iceberg_format_version;
extern const DataLakeStorageSettingsTimezone iceberg_timezone_for_timestamptz;
}

namespace ErrorCodes
{
extern const int ACCESS_DENIED;
extern const int BAD_ARGUMENTS;
extern const int LOGICAL_ERROR;
extern const int NOT_IMPLEMENTED;
extern const int PATH_ACCESS_DENIED;
extern const int ICEBERG_SPECIFICATION_VIOLATION;
extern const int TABLE_ALREADY_EXISTS;
extern const int SUPPORT_IS_DISABLED;
extern const int UNACCEPTABLE_URL;
extern const int FILE_DOESNT_EXIST;
extern const int LIMIT_EXCEEDED;
}

namespace FailPoints
{
extern const char iceberg_metadata_prefetch_pause[];
}

namespace Setting
{
extern const SettingsNonZeroUInt64 max_block_size;
extern const SettingsMaxThreads max_threads;
extern const SettingsBool use_datalake_metadata_statistics;
extern const SettingsBool use_statistics;
extern const SettingsUInt64 max_bytes_in_set;
extern const SettingsUInt64 max_rows_in_set;
extern const SettingsOverflowMode set_overflow_mode;
extern const SettingsInt64 iceberg_timestamp_ms;
extern const SettingsInt64 iceberg_snapshot_id;
extern const SettingsBool use_iceberg_metadata_files_cache;
extern const SettingsBool use_iceberg_partition_pruning;
extern const SettingsBool use_iceberg_manifest_list_partition_pruning;
extern const SettingsBool write_full_path_in_iceberg_metadata;
extern const SettingsBool input_format_parquet_preserve_order;
extern const SettingsBool allow_insert_into_iceberg;
extern const SettingsBool allow_iceberg_compaction;
extern const SettingsBool allow_geo_types_in_iceberg;
extern const SettingsBool allow_iceberg_remove_orphan_files;
extern const SettingsBool allow_expire_snapshots;
extern const SettingsBool iceberg_delete_data_on_drop;
extern const SettingsBool s3_allow_server_credentials_in_user_queries;
extern const SettingsBool object_storage_propagate_credentials_to_other_storages;
extern const SettingsSeconds lock_acquire_timeout;
extern const SettingsSeconds iceberg_compaction_delay_bias;
extern const SettingsSeconds iceberg_compaction_data_cleanup;
extern const SettingsBool enable_cleanup_old_data_files_compaction;
extern const SettingsUInt64 iceberg_insert_max_rows_in_data_file;
extern const SettingsUInt64 iceberg_insert_max_bytes_in_data_file;
extern const SettingsUInt64 iceberg_max_number_datafiles_to_compact;
extern const SettingsUInt64 iceberg_data_file_size_lower_threshold_compaction;
extern const SettingsUInt64 iceberg_compaction_max_bytes_to_merge;
extern const SettingsUInt64 iceberg_compaction_max_rows_to_merge;
extern const SettingsBool use_iceberg_table_statistics_ndv;
extern const SettingsNonZeroUInt64 iceberg_metadata_previous_versions_max;
}

namespace
{
String dumpMetadataObjectToString(const Poco::JSON::Object::Ptr & metadata_object)
{
    return stringifyJSON(metadata_object);
}

void checkNoUInt64(const ColumnsDescription & columns)
{
    for (const auto & column : columns.getAllPhysical())
    {
        if (anyInTypeTree(*column.type, [](const IDataType & type) { return type.getTypeId() == TypeIndex::UInt64; }))
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "Column {} of type {} cannot be stored in Iceberg: the widest Iceberg integer type is the signed 64-bit `long`, "
                "which cannot represent every UInt64 value. Use Int64 or Decimal(20, 0) instead",
                column.name, column.type->getName());
    }
}
}


using namespace Iceberg;

namespace
{
Iceberg::TableStateSnapshotPtr extractIcebergSnapshotIdFromMetadataObject(StorageMetadataPtr storage_metadata)
{
    if (!storage_metadata || !storage_metadata->datalake_table_state.has_value())
        return nullptr;
    chassert(std::holds_alternative<TableStateSnapshot>(storage_metadata->datalake_table_state.value()));
    return std::make_shared<TableStateSnapshot>(std::get<TableStateSnapshot>(storage_metadata->datalake_table_state.value()));
}

/// Source ids of the sort fields whose null order differs from ClickHouse's (NULLs last for ASC, first for DESC).
std::vector<Int32> getSourceIdsWithMismatchedNullOrder(const Poco::JSON::Object::Ptr & metadata_object, Int64 sort_order_id)
{
    Poco::JSON::Array::Ptr sort_orders = metadata_object->getArray(f_sort_orders);
    for (UInt32 i = 0; i < sort_orders->size(); ++i)
    {
        auto sort_order = sort_orders->getObject(i);
        if (sort_order->getValue<Int64>(f_order_id) != sort_order_id)
            continue;

        std::vector<Int32> result;
        auto fields = sort_order->getArray(f_fields);
        for (UInt32 field_index = 0; field_index < fields->size(); ++field_index)
        {
            auto field = fields->getObject(field_index);
            bool asc = field->getValue<String>(f_direction) == "asc";
            bool nulls_first = field->getValue<String>(f_null_order) == "nulls-first";
            if (asc == nulls_first)
                result.push_back(field->getValue<Int32>(f_source_id));
        }
        return result;
    }
    return {};
}

/// Source ids of the default sort order's `truncate` fields over a `long` column of `schema`.
VectorWithMemoryTracking<Int32> getSourceIdsOfTruncateOverLong(const Poco::JSON::Object::Ptr & metadata_object, const Poco::JSON::Object::Ptr & schema)
{
    const auto types = IcebergSchemaProcessor::collectIcebergPrimitiveTypesById(schema->getArray(f_fields));
    auto sort_fields = getDefaultSortOrderFields(metadata_object);
    VectorWithMemoryTracking<Int32> result;
    for (UInt32 i = 0; sort_fields && i < sort_fields->size(); ++i)
    {
        auto field = sort_fields->getObject(i);
        auto transform = parseTransformAndArgument(field->getValue<String>(f_transform));
        auto type = types.find(field->getValue<Int64>(f_source_id));
        if (transform && transform->transform_name == "icebergTruncate" && type != types.end()
            && (type->second == f_long || type->second == f_bigint))
            result.push_back(field->getValue<Int32>(f_source_id));
    }
    return result;
}

}

std::pair<Iceberg::PersistentTableComponents, Iceberg::MetadataFileWithInfo> IcebergMetadata::initializePersistentTableComponents(
    ObjectStoragePtr object_storage,
    StorageObjectStorageConfigurationPtr configuration,
    IcebergMetadataFilesCachePtr cache_ptr,
    ContextPtr context_,
    LoggerPtr log)
{
    const auto & check_access = configuration->getSourceAccessCheck();
    const auto latest_metadata = getLatestOrExplicitMetadataFileAndVersion(
        object_storage, configuration->getPathForRead().path, *configuration->getDataLakeSettings(), cache_ptr, context_, log.get(),
        std::nullopt, CompressionMethod::None, /* force_fetch_latest_metadata */ false, /* ignore_metadata_pointer_overrides */ false,
        [&](const String & path) { if (check_access) check_access(path, /* is_uri */ false); });
    const auto & [metadata_version, metadata_file_path, compression_method, _] = latest_metadata;
    LOG_DEBUG(log, "Latest metadata file path is {}, version {}", metadata_file_path, metadata_version);
    if (check_access)
        check_access(metadata_file_path, /* is_uri */ false);
    auto metadata_json_str = readMetadataJSONString(metadata_file_path, object_storage, cache_ptr != nullptr, context_, log);
    auto metadata_object = parseMetadataJSONString(metadata_json_str, metadata_file_path);
    validateTableMetadata(*metadata_object, metadata_file_path);
    Int32 format_version = metadata_object->getValue<Int32>(f_format_version);
    String table_location = metadata_object->getValue<String>(f_location);
    std::optional<String> table_uuid = std::nullopt;
    if (metadata_object->has(Iceberg::f_table_uuid))
        table_uuid = normalizeUuid(metadata_object->getValue<String>(f_table_uuid));
    if (cache_ptr && table_uuid)
        cache_ptr->getOrSetTableMetadata(
            IcebergMetadataFilesCache::getKey(*table_uuid, metadata_file_path),
            [&]()
            {
                auto cell = std::make_shared<IcebergMetadataFilesCacheCell>(metadata_object, metadata_json_str.size());
                /// The checks of getMetadataJSONObject; validateTableMetadata ran above.
                std::call_once(cell->table_metadata_validated, [&] { IcebergSchemaProcessor::checkTableSchemas(*metadata_object); });
                return cell;
            });
    String timezone_for_timestamptz
        = (*configuration->getDataLakeSettings())[DataLakeStorageSetting::iceberg_timezone_for_timestamptz].value;
    if (timezone_for_timestamptz.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Setting `iceberg_timezone_for_timestamptz` must not be empty");
    auto table_path = configuration->getPathForRead().path;
    auto root_derivation = IcebergPathResolver::deriveTableRoot(table_location, table_path, metadata_file_path);
    PersistentTableComponents persistent_components{
        .schema_processor = std::make_shared<IcebergSchemaProcessor>(
            context_->getSettingsRef()[Setting::allow_geo_types_in_iceberg], timezone_for_timestamptz),
        .metadata_cache = cache_ptr,
        .format_version = format_version,
        .table_location = table_location,
        .metadata_compression_method = compression_method,
        .table_path = table_path,
        .table_uuid = table_uuid,
        .path_resolver = IcebergPathResolver(
            table_location, root_derivation.table_root, Iceberg::BlobStorageDescription::fromConfiguration(*configuration)),
        .table_root_was_derived = root_derivation.relation == IcebergPathResolver::RootRelation::AdoptedDescendant,
    };
    return {std::move(persistent_components), latest_metadata};
}

void IcebergMetadata::setExplicitMetadataFilePath(const String & path)
{
    explicit_metadata_file_path.set(std::make_unique<const String>(path));
}

void IcebergMetadata::update(const ContextPtr &)
{
    std::lock_guard lock(cached_latest_metadata_mutex);
    cached_latest_metadata.reset();
}

Iceberg::MetadataFileWithInfo IcebergMetadata::fetchLatestMetadata(
    const ContextPtr & context, bool force_fetch_latest_metadata, bool ignore_metadata_pointer_overrides) const
{
    auto result = getLatestOrExplicitMetadataFileAndVersion(
        object_storage,
        persistent_components.table_path,
        getMetadataLookupSettings(),
        persistent_components.metadata_cache,
        context,
        log.get(),
        persistent_components.table_uuid,
        persistent_components.metadata_compression_method,
        force_fetch_latest_metadata,
        ignore_metadata_pointer_overrides,
        [this](const String & path) { persistent_components.path_resolver.checkAccess(path); });
    persistent_components.path_resolver.checkAccess(result.path);
    return result;
}

DataLakeStorageSettings IcebergMetadata::getMetadataLookupSettings() const
{
    DataLakeStorageSettings result = *data_lake_settings;
    if (auto path = explicit_metadata_file_path.get())
        result[DataLakeStorageSetting::iceberg_metadata_file_path] = *path;
    return result;
}

std::pair<IcebergDataSnapshotPtr, TableStateSnapshot> IcebergMetadata::getRelevantState(
    const ContextPtr & context, bool force_fetch_latest_metadata, bool ignore_metadata_pointer_overrides) const
{
    ProfileEventTimeIncrement<Microseconds> watch(ProfileEvents::IcebergGetTableStateMicroseconds);
    if (!force_fetch_latest_metadata && !ignore_metadata_pointer_overrides && !explicit_metadata_file_path.get()
        && !(*data_lake_settings)[DataLakeStorageSetting::iceberg_metadata_file_path].changed)
    {
        std::optional<Iceberg::MetadataFileWithInfo> latest_metadata;
        {
            std::lock_guard lock(cached_latest_metadata_mutex);
            latest_metadata = cached_latest_metadata;
        }
        if (latest_metadata)
            return getState(context, latest_metadata->path, latest_metadata->version);
    }

    const auto latest_metadata = fetchLatestMetadata(context, force_fetch_latest_metadata, ignore_metadata_pointer_overrides);
    return getState(context, latest_metadata.path, latest_metadata.version);
}

std::pair<IcebergDataSnapshotPtr, TableStateSnapshot> IcebergMetadata::getRelevantState(
    const ContextPtr & context, const Iceberg::MetadataFileWithInfo & metadata_file) const
{
    ProfileEventTimeIncrement<Microseconds> watch(ProfileEvents::IcebergGetTableStateMicroseconds);
    return getState(context, metadata_file.path, metadata_file.version);
}

IcebergMetadata::IcebergMetadata(
    ObjectStoragePtr object_storage_,
    StorageObjectStorageConfigurationPtr configuration_,
    Iceberg::PersistentTableComponents && persistent_components_,
    ContextPtr context_,
    std::optional<Iceberg::MetadataFileWithInfo> cached_latest_metadata_)
    : log(getLogger("IcebergMetadata"))
    , object_storage(std::move(object_storage_))
    , external_storages(std::make_shared<ExternalStorageCache>())
    , persistent_components(std::move(persistent_components_))
    , data_lake_settings(configuration_->getDataLakeSettings())
    , write_format(configuration_->format)
    , cached_latest_metadata(std::move(cached_latest_metadata_))
{
    /// TODO: for now it's okay to start/stop the task via constructor/destructor. Once refactored, we'd need to plumb startup/shutdown and schedule the task from there
    if (persistent_components.metadata_cache && (*data_lake_settings)[DataLakeStorageSetting::iceberg_metadata_async_prefetch_period_ms] != 0)
    {
        background_metadata_prefetch_task = context_->getIcebergSchedulePool()->createTask(
            StorageID("", persistent_components.table_uuid ? *persistent_components.table_uuid : persistent_components.table_path),
            "backgroundMetadataPrefetcherThread",
            [this]
            {
                this->backgroundMetadataPrefetcherThread();
            }
        );
        background_metadata_prefetch_task->activateAndSchedule();
    }
}

IcebergMetadata::~IcebergMetadata()
{
    if (background_metadata_prefetch_task)
        background_metadata_prefetch_task->deactivate();
}

void IcebergMetadata::backgroundMetadataPrefetcherThread()
{
    size_t interval = (*data_lake_settings)[DataLakeStorageSetting::iceberg_metadata_async_prefetch_period_ms];
    SCOPE_EXIT({
        background_metadata_prefetch_task->scheduleAfter(interval);
    });

    try
    {
        /// Lets a test hold the refresher before it reads the latest metadata
        FailPointInjection::pauseFailPoint(FailPoints::iceberg_metadata_prefetch_pause);

        if (!Context::getGlobalContextInstance())
        {
            /// Should never happen, but if seen, this is clear indicator that the task should be started/stopped via startup/shutdown mechanism (check TODOs above)
            LOG_DEBUG(log, "backgroundMetadataPrefetcherThread: no global context - skipping");
            return;
        }

        Stopwatch watch;

        /// TODO: also we'd want to run all these download operations as separate scheduled tasks - to parallelize it and
        ///       to prevent running a heavy multi-step operation as: IO > deserialization > parsing > IO > deserialization > parsing > ...
        ///       We'll be able to achieve that after getting asyncIterator refactoring

        /// first, we fetch the latest metadata version and cache it;
        /// as a part of the same method, we download metadata.json of the latest metadata version
        /// and after parsing it, we fetch manifest lists, parse and cache them
        auto ctx = Context::getGlobalContextInstance()->getBackgroundContext();
        auto [actual_data_snapshot, actual_table_state_snapshot] = getRelevantState(ctx, true);
        if (actual_data_snapshot)
        {
            for (const auto & entry : actual_data_snapshot->manifest_list_entries)
            {
                /// Manifests outside the table location need a user grant, so only queries read them.
                if (!isPathReadGranted(
                        persistent_components.table_location, entry.manifest_file_path.serialize(), object_storage, ctx,
                        persistent_components.path_resolver))
                    continue;

                /// second, we fetch, parse and cache each manifest file
                auto manifest_file_ptr = getManifestFileEntriesHandle(
                    object_storage, persistent_components, ctx, log, entry, actual_table_state_snapshot.schema_id,
                    actual_data_snapshot->format_version, *external_storages, actual_data_snapshot->legacy_schema_scope,
                    actual_data_snapshot->partition_specs);
            }
        }

        LOG_TRACE(log, "backgroundMetadataPrefetcherThread: interval={} prefetch_time_ms={} table_path={}/{} latest_metadata={}/{}",
                 interval,
                 watch.elapsedMilliseconds(),
                 persistent_components.table_path,
                 persistent_components.table_uuid ? *(persistent_components.table_uuid) : "no_uuid",
                 actual_table_state_snapshot.metadata_version,
                 actual_table_state_snapshot.metadata_file_path);
    }
    catch (...)
    {
        DB::tryLogCurrentException(log);
    }
}

Int32 IcebergMetadata::parseTableSchema(const Poco::JSON::Object::Ptr & metadata_object, IcebergSchemaProcessor & schema_processor)
{
    const auto format_version = metadata_object->getValue<Int32>(f_format_version);

    if (format_version > 3)
        throw Exception(
            ErrorCodes::NOT_IMPLEMENTED,
            "Iceberg format version {} is not supported, only versions 1, 2 and 3 are supported",
            format_version);

    auto [schema, current_schema_id] = parseCurrentTableSchema(metadata_object);
    schema_processor.addIcebergTableSchema(schema);
    return current_schema_id;
}

static Poco::JSON::Object::Ptr traverseMetadataAndFindNecessarySnapshotObject(
    const IcebergMetadataFilesCacheCellPtr & metadata_cell, Int64 snapshot_id, IcebergSchemaProcessorPtr schema_processor)
{
    const auto & metadata_object = metadata_cell->getMetadataObject();
    if (!metadata_object->has(f_snapshots))
        throw Exception(ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION, "No snapshot set found in metadata for iceberg file");
    auto snapshots = metadata_object->get(f_snapshots).extract<Poco::JSON::Array::Ptr>();

    schema_processor->processMetadataJSONOnce(metadata_cell, [&]
    {
        ProfileEvents::increment(ProfileEvents::IcebergMetadataJSONSchemaRegistrations);
        /// `schemas` is optional in format version 1, the table then has only the legacy `schema`.
        if (!metadata_object->has(f_schemas))
            schema_processor->addIcebergTableSchema(parseCurrentTableSchema(metadata_object).first);
        schema_processor->registerMetadata(metadata_object);
    });

    for (size_t i = snapshots->size(); i > 0; --i)
    {
        auto snapshot = snapshots->getObject(static_cast<UInt32>(i - 1));
        if (snapshot->getValue<Int64>(f_metadata_snapshot_id) == snapshot_id)
            return snapshot;
    }
    return nullptr;
}

IcebergDataSnapshotPtr IcebergMetadata::createIcebergDataSnapshotFromSnapshotJSON(
    Poco::JSON::Object::Ptr metadata_object, Poco::JSON::Object::Ptr snapshot_object, Int64 snapshot_id, ContextPtr local_context) const
{
    if (!snapshot_object->has(f_manifest_list) && !snapshot_object->has(f_manifests))
        throw Exception(
            ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
            "Snapshot with id `{}` has neither '{}' nor '{}'",
            snapshot_id, f_manifest_list, f_manifests);
    std::optional<size_t> total_rows;
    std::optional<size_t> total_bytes;
    std::optional<size_t> total_position_deletes;
    std::optional<size_t> total_equality_deletes;
    std::optional<String> refresh_cursor;

    if (snapshot_object->has(f_summary))
    {
        auto summary_object = snapshot_object->get(f_summary).extract<Poco::JSON::Object::Ptr>();
        if (summary_object->has(f_total_records))
            total_rows = summary_object->getValue<Int64>(f_total_records);

        if (summary_object->has(f_total_files_size))
            total_bytes = summary_object->getValue<Int64>(f_total_files_size);

        if (summary_object->has(f_total_position_deletes))
        {
            total_position_deletes = summary_object->getValue<Int64>(f_total_position_deletes);
        }

        if (summary_object->has(f_total_equality_deletes))
            total_equality_deletes = summary_object->getValue<Int64>(f_total_equality_deletes);

        if (summary_object->has(f_refresh_cursor))
            refresh_cursor = summary_object->getValue<String>(f_refresh_cursor);
    }

    /// `schema-id` of a snapshot is optional: the snapshot then has the current schema, as in Java.
    const Int32 schema_id = snapshot_object->has(f_schema_id) && !snapshot_object->isNull(f_schema_id)
        ? snapshot_object->getValue<Int32>(f_schema_id)
        : parseCurrentTableSchema(metadata_object).second;

    const Poco::JSON::Array::Ptr partition_specs = tryGetPartitionSpecs(metadata_object);

    ManifestFileCacheKeys manifest_list_entries;
    if (snapshot_object->has(f_manifest_list))
    {
        const auto manifest_list_file_path = IcebergPathFromMetadata::deserialize(snapshot_object->getValue<String>(f_manifest_list));
        manifest_list_entries = getManifestList(
            object_storage, persistent_components, local_context, manifest_list_file_path, log, *external_storages);

        /// A manifest list entry names one of the table's partition specs.
        UnorderedSetWithMemoryTracking<Int32> spec_ids;
        if (partition_specs)
            for (UInt32 i = 0; i < partition_specs->size(); ++i)
                if (const auto spec = partition_specs->getObject(i); spec && spec->has(f_spec_id))
                    spec_ids.insert(spec->getValue<Int32>(f_spec_id));

        for (const auto & entry : manifest_list_entries)
            if (!spec_ids.contains(entry.partition_spec_id))
                throw Exception(
                    ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
                    "Manifest '{}' in the manifest list '{}' refers to the partition spec {}, which is not in '{}' of the table metadata",
                    entry.manifest_file_path,
                    manifest_list_file_path,
                    entry.partition_spec_id,
                    f_partition_specs);
    }
    else
    {
        /// The manifests embedded in a snapshot have no manifest list entries, and so no partition spec ids to check.
        manifest_list_entries = getEmbeddedManifests(snapshot_object);
    }

    /// Parsed once: the scope of the legacy `schema` depends on it, and the read binds the columns of data files with it.
    auto name_mapping = getNameMapping(metadata_object);
    auto legacy_schema_scope = IcebergSchemaProcessor::makeLegacySchemaScope(metadata_object, name_mapping);

    return std::make_shared<IcebergDataSnapshot>(
        std::move(manifest_list_entries),
        snapshot_id,
        schema_id,
        total_rows,
        total_bytes,
        total_position_deletes,
        total_equality_deletes,
        refresh_cursor,
        partition_specs,
        metadata_object->getArray(f_statistics),
        metadata_object->getValue<Int32>(f_format_version),
        std::move(legacy_schema_scope),
        std::move(name_mapping));
}

std::optional<String> IcebergMetadata::getRefreshCursor(ContextPtr local_context) const
{
    auto state = getRelevantState(local_context);
    if (!state.first)
        return std::nullopt;
    return state.first->refresh_cursor;
}

IcebergDataSnapshotPtr
IcebergMetadata::getIcebergDataSnapshot(const IcebergMetadataFilesCacheCellPtr & metadata_cell, Int64 snapshot_id, ContextPtr local_context) const
{
    auto object = traverseMetadataAndFindNecessarySnapshotObject(metadata_cell, snapshot_id, persistent_components.schema_processor);
    if (!object)
        throw Exception(ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION, "No snapshot found for id `{}`", snapshot_id);

    return createIcebergDataSnapshotFromSnapshotJSON(metadata_cell->getMetadataObject(), object, snapshot_id, local_context);
}

bool IcebergMetadata::optimize(
    [[maybe_unused]] const StorageMetadataPtr & metadata_snapshot,
    ContextPtr context,
    [[maybe_unused]] const std::optional<FormatSettings> & format_settings,
    std::shared_ptr<DataLake::ICatalog> catalog)
{
    checkTableRootIsQueriedPath("OPTIMIZE");

    const auto & settings = context->getSettingsRef();
    if (settings[Setting::iceberg_snapshot_id].changed || settings[Setting::iceberg_timestamp_ms].changed)
        throw Exception(
            ErrorCodes::NOT_IMPLEMENTED,
            "OPTIMIZE is not supported with iceberg_snapshot_id or iceberg_timestamp_ms");

    /// `iceberg_metadata_file_path` also carries the catalog's metadata pointer, so reject it only without a catalog.
    if (!catalog)
    {
        const auto lookup_settings = getMetadataLookupSettings();
        if (lookup_settings[DataLakeStorageSetting::iceberg_metadata_file_path].changed)
            throw Exception(
                ErrorCodes::NOT_IMPLEMENTED,
                "OPTIMIZE is not supported with iceberg_metadata_file_path on a standalone Iceberg table");
    }

#if CLICKHOUSE_CLOUD
    if (!compaction_enabled)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS, "Enable `allow_iceberg_compaction` setting to call OPTIMIZE for Iceberg tables.");

    if (!iceberg_compaction_metadata_generator)
        throw Exception(
            ErrorCodes::LOGICAL_ERROR, "Background compaction is not initialized. This is a bug.");

    iceberg_compaction_metadata_generator->waitUntilUpdated();
    return true;
#else
    /// `compactIcebergTable` rewrites files directly and cannot commit through a catalog.
    if (catalog)
        throw Exception(
            ErrorCodes::NOT_IMPLEMENTED,
            "OPTIMIZE is not supported for catalog-backed Iceberg tables in this build");

    if (getMetadataLookupSettings()[DataLakeStorageSetting::iceberg_use_version_hint].value)
        throw Exception(
            ErrorCodes::NOT_IMPLEMENTED,
            "OPTIMIZE is not supported with iceberg_use_version_hint on a standalone Iceberg table");

    if (settings[Setting::allow_iceberg_compaction])
    {
        const auto sample_block = std::make_shared<const Block>(metadata_snapshot->getSampleBlock());
        auto snapshots_info = getHistory(context);
        compactIcebergTable(
            snapshots_info,
            persistent_components,
            object_storage,
            external_storages,
            getMetadataLookupSettings(),
            format_settings,
            sample_block,
            context,
            write_format);
        return true;
    }
    else
    {
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS, "Enable `allow_iceberg_compaction` setting to call OPTIMIZE for Iceberg tables.");
    }
#endif
}

bool IcebergMetadata::optimizeManifestFiles(
       const StorageMetadataPtr & metadata_snapshot,
       ContextPtr context,
       std::shared_ptr<DataLake::ICatalog> catalog,
       const StorageID & storage_id)
{
    checkTableRootIsQueriedPath("OPTIMIZE TABLE ... MANIFEST");

    if (context->getSettingsRef()[Setting::allow_iceberg_compaction])
    {
        /// Reject manifest compaction on format-version 3: the writer does not yet round-trip the row-lineage `first_row_id`, so a rewrite would drop row ids (fail-close).
        if (persistent_components.format_version >= 3)
            throw Exception(
                ErrorCodes::NOT_IMPLEMENTED,
                "OPTIMIZE TABLE ... MANIFEST is not yet supported for Iceberg format-version 3: "
                "row-lineage 'first_row_id' round-trip is not implemented");

        const auto sample_block = std::make_shared<const Block>(metadata_snapshot->getSampleBlock());

        // Perform manifest-only compaction using the current snapshot from the metadata file
        compactIcebergManifests(
            persistent_components,
            object_storage,
            *data_lake_settings,
            sample_block,
            context,
            write_format,
            catalog,
            storage_id,
            external_storages);

        return true;
    }
    else
    {
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS, "Enable `allow_iceberg_compaction` setting to call OPTIMIZE TABLE ... MANIFEST for Iceberg tables.");
    }
}

std::pair<IcebergDataSnapshotPtr, Int32>
IcebergMetadata::getStateImpl(const ContextPtr & local_context, const IcebergMetadataFilesCacheCellPtr & metadata_cell) const
{
    const auto & metadata_object = metadata_cell->getMetadataObject();
    std::optional<String> manifest_list_file;

    bool timestamp_changed = local_context->getSettingsRef()[Setting::iceberg_timestamp_ms].changed;
    bool snapshot_id_changed = local_context->getSettingsRef()[Setting::iceberg_snapshot_id].changed;
    if (timestamp_changed && snapshot_id_changed)
    {
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Time travel with timestamp and snapshot id for iceberg table by path {} cannot be changed simultaneously",
            persistent_components.table_path);
    }
    if (timestamp_changed)
    {
        if (!metadata_object->has(f_snapshot_log))
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "No snapshot log found in metadata for iceberg table {} so it is impossible to get relevant snapshot id using timestamp",
                persistent_components.table_path);
        std::optional<Int64> current_snapshot_id = std::nullopt;
        {
            Int64 closest_timestamp = 0;
            Int64 query_timestamp = local_context->getSettingsRef()[Setting::iceberg_timestamp_ms];
            auto snapshot_log = metadata_object->get(f_snapshot_log).extract<Poco::JSON::Array::Ptr>();
            for (size_t i = 0; i < snapshot_log->size(); ++i)
            {
                const auto snapshot = snapshot_log->getObject(static_cast<UInt32>(i));
                Int64 snapshot_timestamp = snapshot->getValue<Int64>(f_timestamp_ms);
                if (snapshot_timestamp <= query_timestamp && snapshot_timestamp > closest_timestamp)
                {
                    closest_timestamp = snapshot_timestamp;
                    current_snapshot_id = snapshot->getValue<Int64>(f_metadata_snapshot_id);
                }
            }
        }
        if (!current_snapshot_id)
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "No snapshot found in snapshot log before requested timestamp for iceberg table {}",
                persistent_components.table_path);
        auto data_snapshot = getIcebergDataSnapshot(metadata_cell, *current_snapshot_id, local_context);
        return {data_snapshot, static_cast<Int32>(data_snapshot->schema_id_on_snapshot_commit)};
    }
    else if (snapshot_id_changed)
    {
        Int64 current_snapshot_id = local_context->getSettingsRef()[Setting::iceberg_snapshot_id];
        auto data_snapshot = getIcebergDataSnapshot(metadata_cell, current_snapshot_id, local_context);
        return {data_snapshot, static_cast<Int32>(data_snapshot->schema_id_on_snapshot_commit)};
    }
    else
    {
        auto schema_id = parseTableSchema(metadata_object, *persistent_components.schema_processor);
        if (!metadata_object->has(f_current_snapshot_id))
        {
            return {nullptr, schema_id};
        }
        Int64 current_snapshot_id = metadata_object->isNull(f_current_snapshot_id)
            ? -1
            : metadata_object->getValue<Int64>(f_current_snapshot_id);
        if (current_snapshot_id < 0)
        {
            return {nullptr, schema_id};
        }
        auto data_snapshot = getIcebergDataSnapshot(metadata_cell, current_snapshot_id, local_context);
        return {data_snapshot, schema_id};
    }
}

std::pair<IcebergDataSnapshotPtr, TableStateSnapshot>
IcebergMetadata::getState(const ContextPtr & local_context, const String & metadata_path, Int32 metadata_version) const
{
    IcebergDataSnapshotPtr data_snapshot;
    TableStateSnapshot table_state_snapshot;
    /// The codec belongs to the file being opened, not to the file this table object was opened
    /// with: a table is allowed to change `write.metadata.compression-codec` between metadata
    /// files, and an external writer may pick a different one altogether. It is fully described
    /// by the file name.
    auto metadata_cell = getMetadataJSONManagedObject(
        metadata_path, object_storage, persistent_components.metadata_cache, local_context, log, persistent_components.table_uuid);
    const auto & metadata_object = metadata_cell->getMetadataObject();

    insertRowToLogTable(
        local_context,
        [&]
        {
            auto text = dumpMetadataObjectToString(metadata_object);
            maskCredentialsInText(text);
            return text;
        },
        DB::IcebergMetadataLogLevel::Metadata,
        persistent_components.path_resolver.getTableRoot(),
        Iceberg::IcebergPathFromMetadata::deserialize(metadata_path),
        std::nullopt,
        std::nullopt);

    std::tie(data_snapshot, table_state_snapshot.schema_id) = getStateImpl(local_context, metadata_cell);
    if (data_snapshot)
    {
        std::lock_guard lock(last_name_mapping_mutex);
        last_name_mapping.emplace(metadata_path, data_snapshot->name_mapping);
    }
    table_state_snapshot.snapshot_id = data_snapshot ? std::optional{data_snapshot->snapshot_id} : std::nullopt;
    table_state_snapshot.metadata_version = metadata_version;
    table_state_snapshot.metadata_file_path = metadata_path;
    return {data_snapshot, table_state_snapshot};
}

void IcebergMetadata::registerManifestSchemaIfUnknown(const ContextPtr & local_context, Int32 schema_id) const
{
    if (schema_id >= 0 || persistent_components.schema_processor->hasClickHouseTableSchemaById(schema_id))
        return;
    auto [data_snapshot, table_state_snapshot] = getRelevantState(local_context);
    if (!data_snapshot)
        return;
    for (const auto & manifest_list_entry : data_snapshot->manifest_list_entries)
        getManifestFileEntriesHandle(
            object_storage, persistent_components, local_context, log, manifest_list_entry, table_state_snapshot.schema_id,
            data_snapshot->format_version, *external_storages, data_snapshot->legacy_schema_scope,
            data_snapshot->partition_specs);
}

std::shared_ptr<NamesAndTypesList> IcebergMetadata::getInitialSchemaByPath(ContextPtr local_context, ObjectInfoPtr object_info) const
{
    IcebergDataObjectInfo * iceberg_object_info = dynamic_cast<IcebergDataObjectInfo *>(object_info.get());
    if (!iceberg_object_info)
        return nullptr;
    registerManifestSchemaIfUnknown(local_context, iceberg_object_info->info.underlying_format_read_schema_id);
    /// if we need schema evolution or have equality deletes files, we need to read all the columns.
    return (iceberg_object_info->info.underlying_format_read_schema_id != iceberg_object_info->info.schema_id_relevant_to_iterator
            || (!iceberg_object_info->info.equality_deletes_objects.empty()))
        ? persistent_components.schema_processor->getClickHouseTableSchemaById(iceberg_object_info->info.underlying_format_read_schema_id)
        : nullptr;
}

std::shared_ptr<const ActionsDAG> IcebergMetadata::getSchemaTransformer(ContextPtr local_context, ObjectInfoPtr object_info) const
{
    IcebergDataObjectInfo * iceberg_object_info = dynamic_cast<IcebergDataObjectInfo *>(object_info.get());
    if (!iceberg_object_info)
        return nullptr;
    registerManifestSchemaIfUnknown(local_context, iceberg_object_info->info.underlying_format_read_schema_id);
    return (iceberg_object_info->info.underlying_format_read_schema_id != iceberg_object_info->info.schema_id_relevant_to_iterator)
        ? persistent_components.schema_processor->getSchemaTransformationDagByIds(
              iceberg_object_info->info.underlying_format_read_schema_id, iceberg_object_info->info.schema_id_relevant_to_iterator)
        : nullptr;
}

void IcebergMetadata::mutate(
    const MutationCommands & commands,
    StoragePtr storage_ptr,
    ContextPtr context,
    const StorageID & storage_id,
    StorageMetadataPtr metadata_snapshot,
    std::shared_ptr<DataLake::ICatalog> catalog,
    const std::optional<FormatSettings> & format_settings)
{
    if (!context->getSettingsRef()[Setting::allow_insert_into_iceberg].value)
    {
        throw Exception(
            ErrorCodes::SUPPORT_IS_DISABLED,
            "Iceberg mutations is experimental. "
            "To allow its usage, enable setting allow_insert_into_iceberg");
    }

    /// The per-data-file Parquet validation now lives inside `DB::Iceberg::mutate`'s
    /// retry loop, bound to the metadata version actually being mutated. That closes
    /// the TOCTOU gap a pre-check here would leave for concurrent writers committing
    /// non-Parquet data files between the check and the write.

    DB::Iceberg::mutate(
        commands,
        context,
        storage_ptr,
        metadata_snapshot,
        storage_id,
        object_storage,
        *external_storages,
        *data_lake_settings,
        persistent_components,
        write_format,
        format_settings,
        catalog);
}

void IcebergMetadata::truncate(ContextPtr context, std::shared_ptr<DataLake::ICatalog> catalog, const StorageID & storage_id)
{
    if (!context->getSettingsRef()[Setting::allow_insert_into_iceberg].value)
        throw Exception(
            ErrorCodes::SUPPORT_IS_DISABLED,
            "Iceberg truncate is experimental. "
            "To allow its usage, enable setting allow_insert_into_iceberg");

    checkTableRootIsQueriedPath("TRUNCATE");

    /// A table pinned with `iceberg_metadata_file_path` never reads the new metadata file.
    if (!catalog && (*data_lake_settings)[DataLakeStorageSetting::iceberg_metadata_file_path].changed)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
        "Cannot truncate Iceberg table {} with iceberg_metadata_file_path set. Remove iceberg_metadata_file_path from the table configuration to truncate", persistent_components.table_path);

    const bool catalog_writes_metadata_file = catalog && catalog->isTransactional();

    /// Iceberg commits are optimistic. A concurrent writer makes the commit fail, and each retry builds on the latest metadata.
    constexpr size_t max_transaction_retries = 100;
    for (size_t attempt = 0; attempt < max_transaction_retries; ++attempt)
    {
        const auto [last_version, metadata_file_path, compression_method, base_catalog_metadata_location]
            = getLatestMetadataFileAndVersionWithCatalog(
                object_storage,
                catalog,
                storage_id.getTableName(),
                persistent_components.table_path,
                *data_lake_settings,
                persistent_components.metadata_cache,
                context,
                log.get(),
                persistent_components.table_uuid,
                persistent_components.metadata_compression_method,
                /* ignore_metadata_pointer_overrides */ true);

        auto metadata_object = deepCopy(getMetadataJSONObject(
            metadata_file_path,
            object_storage,
            persistent_components.metadata_cache,
            context,
            log,
            persistent_components.table_uuid));

        /// -1 means that the table has no snapshot yet.
        Int64 parent_snapshot_id = -1;
        if (metadata_object->has(Iceberg::f_current_snapshot_id) && !metadata_object->isNull(Iceberg::f_current_snapshot_id))
            parent_snapshot_id = metadata_object->getValue<Int64>(Iceberg::f_current_snapshot_id);

        FileNamesGenerator filename_generator(
            persistent_components.path_resolver.getTableLocation(),
            /* use_uuid_in_metadata */ catalog != nullptr,
            compression_method,
            write_format);
        filename_generator.setVersion(last_version + 1);

        auto metadata_info = filename_generator.generateMetadataPathWithInfo();

        auto result = MetadataGenerator(metadata_object, context->getSettingsRef()[Setting::iceberg_metadata_previous_versions_max]).generateNextMetadata(
            filename_generator, metadata_info.path, parent_snapshot_id,
            /* added_files */ 0, /* added_records */ 0, /* added_files_size */ 0,
            /* num_partitions */ 0, /* added_delete_files */ 0, /* num_deleted_rows */ 0,
            std::nullopt, std::nullopt, MetadataGenerator::SnapshotOperation::Delete);

        auto storage_manifest_list_name = persistent_components.path_resolver.resolve(result.manifest_list_path);

        /// The next attempt must read the latest metadata, so the cache is dropped even when the objects stay.
        auto cleanup = [&](bool remove_objects)
        {
            try
            {
                if (remove_objects)
                    object_storage->removeObjectIfExists(StoredObject(storage_manifest_list_name));
                persistent_components.invalidateMetadataCache();
            }
            catch (...)
            {
                tryLogCurrentException(log, "Iceberg truncate cleanup failed");
            }
        };

        /// True while a metadata file write or a catalog commit is in flight. A live snapshot can reference the written objects then.
        bool commit_result_unknown = false;
        try
        {
            /// The new snapshot references no manifests, so the table is empty.
            Iceberg::Snapshot snapshot(metadata_object, result.snapshot, result.manifest_list_path);
            snapshot.writeManifestListToObjectStorage(object_storage, *external_storages, persistent_components.path_resolver, context);

            if (!catalog_writes_metadata_file)
            {
                String metadata_content = dumpMetadataObjectToString(metadata_object);
                auto hint_path = filename_generator.generateVersionHint();

                /// Without a transactional catalog, the conditional write of the metadata file is the commit.
                commit_result_unknown = true;
                /// TODO: a shared helper must handle a lost response of `writeMetadataFileAndVersionHint` for all its callers.
                if (!writeMetadataFileAndVersionHint(
                        persistent_components.path_resolver,
                        metadata_info,
                        metadata_content,
                        hint_path,
                        object_storage,
                        context,
                        (*data_lake_settings)[DataLakeStorageSetting::iceberg_use_version_hint]))
                {
                    commit_result_unknown = false;
                    cleanup(/* remove_objects */ true);
                    continue;
                }
            }

            if (catalog)
            {
                /// The catalog needs the full URI of the metadata file.
                auto catalog_filename = persistent_components.path_resolver.resolveForCatalog(metadata_info.path);
                const auto & [namespace_name, table_name] = DataLake::parseTableName(storage_id.getTableName());
                commit_result_unknown = true;
                if (!catalog->updateMetadata(
                        namespace_name, table_name, catalog_filename, base_catalog_metadata_location, result.snapshot, metadata_object))
                {
                    /// `false` is a proven conflict, so the snapshot is not live.
                    commit_result_unknown = false;
                    /// The conditional write above created this file, so no other writer owns it.
                    if (!catalog_writes_metadata_file)
                        removeRejectedMetadataFile(persistent_components.path_resolver, metadata_info, object_storage);
                    cleanup(/* remove_objects */ true);
                    continue;
                }
                commit_result_unknown = false;
            }
        }
        catch (...)
        {
            cleanup(/* remove_objects */ !commit_result_unknown);
            throw;
        }

        /// Later queries must see the empty snapshot.
        persistent_components.invalidateMetadataCache();
        return;
    }

    throw Exception(
        ErrorCodes::LIMIT_EXCEEDED,
        "Too many unsuccessful retries to commit Iceberg truncate due to concurrent modifications");
}

void IcebergMetadata::checkTableRootIsQueriedPath(std::string_view operation) const
{
    if (!persistent_components.table_root_was_derived)
        return;

    throw Exception(
        ErrorCodes::NOT_IMPLEMENTED,
        "{} is not supported for an Iceberg table whose directory '{}' is below the queried path '{}'. "
        "Query the table directory itself instead of naming a deeper metadata file with the "
        "iceberg_metadata_file_path setting.",
        operation,
        persistent_components.path_resolver.getTableRoot(),
        persistent_components.table_path);
}

void IcebergMetadata::checkMutationIsPossible(const MutationCommands & commands)
{
    checkTableRootIsQueriedPath("Mutation");

    if (commands.size() > 1)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Iceberg does not support multiple mutation commands in a single ALTER");

    for (const auto & command : commands)
        if (command.type != MutationCommand::DELETE && command.type != MutationCommand::UPDATE)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Iceberg supports only DELETE and UPDATE mutations");

    Iceberg::validateMutationWriteFormat(write_format);
}

void IcebergMetadata::checkAlterIsPossible(const AlterCommands & commands)
{
    checkTableRootIsQueriedPath("ALTER");

    if (std::ranges::any_of(commands, [](const AlterCommand & command) { return command.isSettingsAlter(); }))
    {
        if (!commands.isSettingsAlter())
            throw Exception(
                ErrorCodes::NOT_IMPLEMENTED,
                "Iceberg storage does not support combining MODIFY SETTING or RESET SETTING with other ALTER commands");

        /// The settings which are stored only in the table definition, not in the Iceberg metadata, and which can change
        /// for an existing table: the lookup of the metadata file, and the settings of the background compaction and of
        /// the cleanup after it.
        static constexpr auto modifiable_settings = std::to_array<std::string_view>({
            "iceberg_use_version_hint",
            "iceberg_recent_metadata_file_by_last_updated_ms_field",
            "iceberg_metadata_async_prefetch_period_ms",
            "allow_iceberg_compaction",
            "enable_cleanup_old_data_files_compaction",
            "iceberg_compaction_lock_lease_seconds",
            "iceberg_compaction_delay_bias",
            "iceberg_compaction_data_cleanup",
            "iceberg_read_with_snapshot_lease",
            "iceberg_snapshot_lease_seconds",
            "iceberg_outdated_snapshot_lifetime_seconds",
            "iceberg_max_number_datafiles_to_compact",
            "iceberg_data_file_size_lower_threshold_compaction",
            "iceberg_compaction_max_bytes_to_merge",
            "iceberg_compaction_max_rows_to_merge",
            "iceberg_compaction_max_parsing_threads",
            "iceberg_compaction_max_download_threads",
            "iceberg_compaction_parquet_memory_high_watermark",
            "iceberg_compaction_parquet_row_group_size_bytes",
        });

        auto check_setting = [](std::string_view setting_name, bool reset)
        {
            if (DataLakeStorageSettings::isObsolete(setting_name))
            {
                if (reset)
                    return;
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS,
                    "Setting '{}' is obsolete and has no effect. Use RESET SETTING to remove it from the table definition",
                    setting_name);
            }

            if (!std::ranges::contains(modifiable_settings, DataLakeStorageSettings::resolveName(setting_name)))
                throw Exception(
                    ErrorCodes::NOT_IMPLEMENTED,
                    "Setting '{}' cannot be modified for Iceberg storage. Modifiable settings: {}",
                    setting_name,
                    fmt::join(modifiable_settings, ", "));
        };

        for (const auto & command : commands)
        {
            for (const auto & change : command.settings_changes)
                check_setting(change.name, /* reset */ false);
            for (const auto & setting_name : command.settings_resets)
                check_setting(setting_name, /* reset */ true);

            /// Validates the values before anything is changed.
            DataLakeStorageSettings new_settings;
            new_settings.loadFromSettingsChanges(command.settings_changes);
        }
        return;
    }

    for (const auto & command : commands)
    {
        if (command.type != AlterCommand::Type::ADD_COLUMN && command.type != AlterCommand::Type::DROP_COLUMN
            && command.type != AlterCommand::Type::MODIFY_COLUMN && command.type != AlterCommand::Type::RENAME_COLUMN)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Alter of type '{}' is not supported by Iceberg storage", command.type);

        if (command.type == AlterCommand::Type::MODIFY_COLUMN && command.to_remove != AlterCommand::RemoveProperty::NO_PROPERTY)
            throw Exception(
                ErrorCodes::NOT_IMPLEMENTED,
                "Removing column property '{}' from column '{}' is not supported by Iceberg storage", command.to_remove, command.column_name);

        if (command.type == AlterCommand::Type::MODIFY_COLUMN && !command.data_type)
            throw Exception(
                ErrorCodes::NOT_IMPLEMENTED,
                "Modifying column '{}' without changing its type is not supported by Iceberg storage", command.column_name);

        if ((command.type == AlterCommand::Type::ADD_COLUMN || command.type == AlterCommand::Type::MODIFY_COLUMN)
            && command.default_kind != ColumnDefaultKind::Default)
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "Column '{}' cannot be {}: special columns like MATERIALIZED, ALIAS or EPHEMERAL are not supported by Iceberg storage",
                command.column_name, toString(command.default_kind));
    }
}

void IcebergMetadata::checkAlterPartitionIsPossible(const PartitionCommands & commands) const
{
    checkTableRootIsQueriedPath("ALTER PARTITION");

    for (const auto & command : commands)
    {
        if (command.type != PartitionCommand::Type::DROP_PARTITION)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Alter partition of type '{}' is not supported by Iceberg storage", command.type);
    }
}

Pipe IcebergMetadata::alterPartition(
    const PartitionCommands & commands, ContextPtr context, std::shared_ptr<DataLake::ICatalog> catalog, StorageID storage_id)
{
    if (!context->getSettingsRef()[Setting::allow_insert_into_iceberg].value)
    {
        throw Exception(
            ErrorCodes::SUPPORT_IS_DISABLED,
            "Alter iceberg is experimental. To allow its usage, enable setting allow_insert_into_iceberg");
    }
    if (commands.size() != 1)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "ALTER TABLE ... on Iceberg expects exactly one partition command, got {}",
            commands.size());

    const auto & command = commands.front();
    chassert(command.type == PartitionCommand::Type::DROP_PARTITION);
    if (command.part || command.detach)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "{} is not supported by Iceberg", command.typeToString());

    if (catalog)
    {
        const auto catalog_type = catalog->getCatalogType();
        switch (catalog_type)
        {
            case DatabaseDataLakeCatalogType::ICEBERG_REST:
            case DatabaseDataLakeCatalogType::ICEBERG_ONELAKE:
            case DatabaseDataLakeCatalogType::ICEBERG_BIGLAKE:
            case DatabaseDataLakeCatalogType::ICEBERG_DELTA_SHARING:
            case DatabaseDataLakeCatalogType::ICEBERG_HORIZON:
            case DatabaseDataLakeCatalogType::ICEBERG_CLICKHOUSE:
            case DatabaseDataLakeCatalogType::S3_TABLES:
            case DatabaseDataLakeCatalogType::UNITY:
                break;
            case DatabaseDataLakeCatalogType::ICEBERG_HIVE: /// doesn't support writes
                throw DB::Exception(ErrorCodes::NOT_IMPLEMENTED, "DROP PARTITION doesn't support {} catalog", catalog_type);
            case DatabaseDataLakeCatalogType::GLUE: /// blocked by https://github.com/ClickHouse/ClickHouse/issues/112102
                throw DB::Exception(ErrorCodes::NOT_IMPLEMENTED, "DROP PARTITION doesn't support {} catalog", catalog_type);
            case DatabaseDataLakeCatalogType::NONE:
            case DatabaseDataLakeCatalogType::PAIMON_REST:
                throw DB::Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected catalog type {}", catalog_type);
        }
    }

    alterPartitionDropImpl(command, context, std::move(catalog), std::move(storage_id));
    persistent_components.invalidateMetadataCache();
    return {};
}

void IcebergMetadata::alterPartitionDropImpl(
    const PartitionCommand & command, ContextPtr context, std::shared_ptr<DataLake::ICatalog> catalog, StorageID storage_id)
{
    Iceberg::AlterDropPartitionExecutor executor(
        command,
        *this,
        context,
        object_storage,
        persistent_components,
        *data_lake_settings,
        external_storages,
        write_format,
        log,
        std::move(catalog),
        std::move(storage_id));
    executor.run();
}

void IcebergMetadata::alter(
    const AlterCommands & params,
    ContextPtr context,
    const StorageID & storage_id,
    std::shared_ptr<DataLake::ICatalog> catalog)
{
    if (!context->getSettingsRef()[Setting::allow_insert_into_iceberg].value)
    {
        throw Exception(
            ErrorCodes::SUPPORT_IS_DISABLED,
            "Alter iceberg is experimental. "
            "To allow its usage, enable setting allow_insert_into_iceberg");
    }

    Iceberg::alter(params, context, storage_id, object_storage, *data_lake_settings, persistent_components, write_format, catalog);
}

Pipe IcebergMetadata::executeCommand(
    const String & command_name,
    const ASTPtr & args,
    ObjectStoragePtr object_storage_,
    StorageObjectStorageConfigurationPtr /*configuration*/,
    std::shared_ptr<DataLake::ICatalog> catalog_,
    ContextPtr context,
    const StorageID & storage_id)
{
    if (!context->getSettingsRef()[Setting::allow_insert_into_iceberg].value)
    {
        throw Exception(
            ErrorCodes::SUPPORT_IS_DISABLED,
            "Iceberg EXECUTE commands are experimental. "
            "To allow their usage, enable setting allow_insert_into_iceberg");
    }

    if (command_name == "expire_snapshots")
    {
        if (!context->getSettingsRef()[Setting::allow_expire_snapshots].value)
        {
            throw Exception(
                ErrorCodes::SUPPORT_IS_DISABLED,
                "Iceberg expire_snapshots is experimental. "
                "To allow its usage, enable setting allow_expire_snapshots");
        }

        checkTableRootIsQueriedPath("expire_snapshots");
        return Iceberg::executeExpireSnapshots(
            args, context, object_storage_, *data_lake_settings, persistent_components,
            write_format, catalog_, storage_id.getTableName(), *external_storages);
    }
    else if (command_name == "remove_orphan_files")
    {
        if (!context->getSettingsRef()[Setting::allow_iceberg_remove_orphan_files].value)
        {
            throw Exception(
                ErrorCodes::SUPPORT_IS_DISABLED,
                "remove_orphan_files is experimental. "
                "To allow its usage, enable setting allow_iceberg_remove_orphan_files");
        }

        checkTableRootIsQueriedPath("remove_orphan_files");
        return Iceberg::executeRemoveOrphanFiles(
            args, context, object_storage_, *data_lake_settings, persistent_components,
            catalog_, storage_id.getTableName(), *external_storages);
    }
    else
    {
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown EXECUTE command '{}' for Iceberg table", command_name);
    }
}

void IcebergMetadata::createInitial(
    const ObjectStoragePtr & object_storage,
    const StorageObjectStorageConfigurationWeakPtr & configuration,
    const ContextPtr & local_context,
    const std::optional<ColumnsDescription> & columns,
    ASTPtr partition_by,
    ASTPtr order_by,
    bool if_not_exists,
    std::shared_ptr<DataLake::ICatalog> catalog,
    const StorageID & table_id_)
{
    auto configuration_ptr = configuration.lock();
    if (!configuration_ptr)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Trying to create Iceberg table, but storage configuration is expired");

    if (columns)
        checkNoUInt64(*columns);

    /// Either way the catalog writes the first metadata file, so the existence check and the prewrite move to it.
    const bool catalog_writes_metadata = catalog && (catalog->managesTableLocation() || catalog->writesInitialMetadata());

    String namespace_name;
    String table_name;
    if (catalog)
        std::tie(namespace_name, table_name) = DataLake::parseTableName(table_id_.getTableName());

    if (catalog_writes_metadata)
    {
        DataLake::TableMetadata existing_table;
        if (catalog->tryGetTableMetadata(namespace_name, table_name, existing_table))
        {
            if (if_not_exists)
                return;
            throw Exception(
                ErrorCodes::TABLE_ALREADY_EXISTS, "Table {}.{} already exists in the catalog", namespace_name, table_name);
        }
    }
    else
    {
        std::vector<String> metadata_files = listFilesNonRecursive(*object_storage, configuration_ptr->getPathForRead().path, "metadata", ".metadata.json");
        if (!metadata_files.empty())
        {
            if (if_not_exists)
                return;
            else
                throw Exception(
                    ErrorCodes::TABLE_ALREADY_EXISTS, "Iceberg table with path {} already exists", configuration_ptr->getPathForRead().path);
        }
    }

    String location_path = configuration_ptr->getRawPath().path;
    /// Other clients of a catalog resolve the location without this table's storage configuration.
    if (catalog || local_context->getSettingsRef()[Setting::write_full_path_in_iceberg_metadata].value)
        location_path = configuration_ptr->getMetadataLocationURI();
    else if (!location_path.contains("://") && !location_path.starts_with('/'))
        location_path = "/" + location_path;

    auto [metadata_content_object, metadata_content] = createEmptyMetadataFile(
        location_path, *columns, partition_by, order_by, local_context, (*configuration_ptr->getDataLakeSettings())[DataLakeStorageSetting::iceberg_format_version]);
    const auto compression_method = setMetadataCompressionCodecProperty(metadata_content_object, local_context);
    if (metadata_content_object->has("properties"))
        metadata_content = stringifyJSON(metadata_content_object, 4);

    /// Use the Iceberg spec file extension (gzip -> "gz"), not the raw setting token.
    auto compression_suffix = toIcebergMetadataCompressionExtension(compression_method);
    if (!compression_suffix.empty())
        compression_suffix = "." + compression_suffix;

    auto filename = fmt::format("{}metadata/v1{}.metadata.json", configuration_ptr->getRawPath().path, compression_suffix);

    if (catalog)
    {
        /// Register the namespace before any files are written (but after all local
        /// validation, so a rejected CREATE leaves no trace in the catalog): a catalog
        /// that shares its storage view with the data (e.g. SeaweedFS) refuses to create
        /// a namespace over the plain directory those files would leave behind.
        catalog->createNamespaceIfNotExists(namespace_name);
    }

    if (!catalog_writes_metadata)
    {
        try
        {
            writeMessageToFile(metadata_content, filename, object_storage, local_context, "*", "", compression_method);
        }
        catch (const Exception & e)
        {
            if (if_not_exists && isConditionalWriteConflict(e))
                return;
            throw;
        }

        if ((*configuration_ptr->getDataLakeSettings())[DataLakeStorageSetting::iceberg_use_version_hint].value)
        {
            auto filename_version_hint = configuration_ptr->getRawPath().path + "metadata/version-hint.text";
            writeMessageToFile("1", filename_version_hint, object_storage, local_context, "*", "");
        }
    }

    if (catalog)
    {
        auto catalog_filename = Iceberg::makeIcebergLocationURI(
            configuration_ptr->getTypeName(),
            configuration_ptr->getNamespace(),
            configuration_ptr->getRawPath().path + fmt::format("metadata/v1{}.metadata.json", compression_suffix));
        catalog->createTable(namespace_name, table_name, catalog_filename, metadata_content_object);
    }
}

Iceberg::IcebergDataSnapshotPtr IcebergMetadata::getRelevantDataSnapshotFromTableStateSnapshot(
    Iceberg::TableStateSnapshot table_state_snapshot, ContextPtr local_context) const
{
    IcebergDataSnapshotPtr data_snapshot;
    auto metadata_cell = getMetadataJSONManagedObject(
        table_state_snapshot.metadata_file_path,
        object_storage,
        persistent_components.metadata_cache,
        local_context,
        log,
        persistent_components.table_uuid);
    if (!table_state_snapshot.snapshot_id.has_value())
        return nullptr;
    Poco::JSON::Object::Ptr snapshot_object = traverseMetadataAndFindNecessarySnapshotObject(
        metadata_cell, *table_state_snapshot.snapshot_id, persistent_components.schema_processor);

    return createIcebergDataSnapshotFromSnapshotJSON(metadata_cell->getMetadataObject(), snapshot_object, *table_state_snapshot.snapshot_id, local_context);
}

DataLakeMetadataPtr IcebergMetadata::cloneWithNewSettings(StorageObjectStorageConfigurationPtr configuration, ContextPtr context) const
{
    auto metadata = std::make_unique<IcebergMetadata>(
        object_storage, std::move(configuration), Iceberg::PersistentTableComponents(persistent_components), std::move(context));
    if (auto path = explicit_metadata_file_path.get())
        metadata->explicit_metadata_file_path.set(std::make_unique<const String>(*path));
    return metadata;
}

DataLakeMetadataPtr IcebergMetadata::create(
    const ObjectStoragePtr & object_storage,
    const StorageObjectStorageConfigurationWeakPtr & configuration,
    const ContextPtr & local_context)
{
    auto configuration_ptr = configuration.lock();
    if (!configuration_ptr)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Trying to create Iceberg table, but storage configuration is expired");

    auto log = getLogger("IcebergMetadata");

    IcebergMetadataFilesCachePtr cache_ptr = nullptr;

    /// The cache is shared by all tables, and a metadata file or a setting can name the UUID of another table.
    if (configuration_ptr->isSourceAccessFiltered())
        LOG_TRACE(log, "Not using in-memory cache for iceberg metadata files, because the source grant of the call has a filter.");
    else if (local_context->getSettingsRef()[Setting::use_iceberg_metadata_files_cache])
        cache_ptr = local_context->getIcebergMetadataFilesCache();
    else
        LOG_TRACE(
            log, "Not using in-memory cache for iceberg metadata files, because the setting use_iceberg_metadata_files_cache is false.");
    auto [persistent_components, latest_metadata] = initializePersistentTableComponents(object_storage, configuration_ptr, cache_ptr, local_context, log);
    return std::make_unique<IcebergMetadata>(object_storage, configuration_ptr, std::move(persistent_components), local_context, latest_metadata);
}


IcebergMetadata::IcebergHistory IcebergMetadata::getHistory(ContextPtr local_context) const
{
    const auto [metadata_version, metadata_file_path, compression_method, _] = getLatestOrExplicitMetadataFileAndVersion(
        object_storage,
        persistent_components.table_path,
        getMetadataLookupSettings(),
        persistent_components.metadata_cache,
        local_context,
        log.get(),
        persistent_components.table_uuid,
        persistent_components.metadata_compression_method);

    auto metadata_object
        = getMetadataJSONObject(metadata_file_path, object_storage, persistent_components.metadata_cache, local_context, log, persistent_components.table_uuid);

    /// History
    std::vector<Iceberg::IcebergHistoryRecord> iceberg_history;

    auto snapshots = metadata_object->get(f_snapshots).extract<Poco::JSON::Array::Ptr>();
    /// snapshot-log is optional; treat an absent log as empty rather than throwing.
    Poco::JSON::Array::Ptr snapshot_logs
        = metadata_object->has(f_snapshot_log) ? metadata_object->getArray(f_snapshot_log) : Poco::JSON::Array::Ptr(new Poco::JSON::Array);

    std::vector<Int64> ancestors;
    std::map<Int64, Int64> parents_list;
    for (size_t i = 0; i < snapshots->size(); ++i)
    {
        const auto snapshot = snapshots->getObject(static_cast<UInt32>(i));
        auto snapshot_id = snapshot->getValue<Int64>(f_metadata_snapshot_id);

        if (snapshot->has(f_parent_snapshot_id) && !snapshot->isNull(f_parent_snapshot_id))
            parents_list[snapshot_id] = snapshot->getValue<Int64>(f_parent_snapshot_id);
        else
            parents_list[snapshot_id] = 0;
    }

    /// For empty table we may have no snapshots
    if (metadata_object->has(f_current_snapshot_id) && !metadata_object->isNull(f_current_snapshot_id))
    {
        auto current_snapshot_id = metadata_object->getValue<Int64>(f_current_snapshot_id);
        /// Add current snapshot-id to ancestors list
        ancestors.push_back(current_snapshot_id);
        while (parents_list[current_snapshot_id] != 0)
        {
            ancestors.push_back(parents_list[current_snapshot_id]);
            current_snapshot_id = parents_list[current_snapshot_id];
        }
    }

    /// Parse an Iceberg `timestamp-ms` field (unix milliseconds) into DateTime64.
    auto parse_timestamp_ms = [](const Poco::JSON::Object::Ptr & object) -> DateTime64
    {
        auto value = object->getValue<std::string>(f_timestamp_ms);
        ReadBufferFromString in(value);
        DateTime64 time = 0;
        readDateTime64Text(time, 6, in);
        return time;
    };

    for (size_t i = 0; i < snapshots->size(); ++i)
    {
        IcebergHistoryRecord history_record;

        const auto snapshot = snapshots->getObject(static_cast<UInt32>(i));
        history_record.snapshot_id = snapshot->getValue<Int64>(f_metadata_snapshot_id);
        if (snapshot->has(f_manifest_list))
            history_record.manifest_list_path = IcebergPathFromMetadata::deserialize(snapshot->getValue<String>(f_manifest_list));

        if (const auto summary = snapshot->getObject(f_summary))
        {
            auto snapshot_summary = SnapshotSummary::fromJSON(*summary, /*with_extra_fields=*/true);

            if (snapshot_summary)
                history_record.snapshot_summary = std::move(snapshot_summary.value());
            else
                LOG_ERROR(
                    log,
                    "Error '{}' while parsing snapshot's summary with snapshot_id={}",
                    snapshot_summary.error(),
                    history_record.snapshot_id);
        }

        if (snapshot->has(f_parent_snapshot_id) && !snapshot->isNull(f_parent_snapshot_id))
            history_record.parent_id = snapshot->getValue<Int64>(f_parent_snapshot_id);
        else
            history_record.parent_id = 0;

        bool found_in_snapshot_log = false;
        /// A snapshot-id can occur in snapshot-log more than once (a rollback makes an older
        /// snapshot current again); made_current_at is the LAST such time, so do not stop early.
        for (size_t j = 0; j < snapshot_logs->size(); ++j)
        {
            const auto snapshot_log = snapshot_logs->getObject(static_cast<UInt32>(j));
            if (snapshot_log->getValue<Int64>(f_metadata_snapshot_id) == history_record.snapshot_id)
            {
                history_record.made_current_at = parse_timestamp_ms(snapshot_log);
                found_in_snapshot_log = true;
            }
        }

        /// A retained snapshot can be missing from a trimmed snapshot-log; its log time is then
        /// unrecoverable, so fall back to the snapshot's own commit time instead of the epoch.
        /// `timestamp-ms` is required on a snapshot, so a missing one is corrupt metadata: let the
        /// parse throw rather than reporting the epoch as if it were a real time.
        if (!found_in_snapshot_log)
            history_record.made_current_at = parse_timestamp_ms(snapshot);

        if (std::find(ancestors.begin(), ancestors.end(), history_record.snapshot_id) != ancestors.end())
            history_record.is_current_ancestor = true;
        else
            history_record.is_current_ancestor = false;

        iceberg_history.push_back(history_record);
    }

    return iceberg_history;
}

IcebergMetadata::IcebergMetadataLogEntries IcebergMetadata::getMetadataLogEntries(ContextPtr local_context) const
{
    const auto [metadata_version, metadata_file_path, compression_method, _] = getLatestOrExplicitMetadataFileAndVersion(
        object_storage,
        persistent_components.table_path,
        getMetadataLookupSettings(),
        persistent_components.metadata_cache,
        local_context,
        log.get(),
        persistent_components.table_uuid,
        persistent_components.metadata_compression_method);

    const auto metadata_object = getMetadataJSONObject(
        metadata_file_path,
        object_storage,
        persistent_components.metadata_cache,
        local_context,
        log,
        persistent_components.table_uuid);

    using SnapshotTimestamps = std::vector<std::pair<Int64, Int64>>;
    using SnapshotsById = std::map<Int64, Poco::JSON::Object::Ptr>;

    /// snapshot-log is optional; treat an absent log as empty.
    SnapshotTimestamps snapshot_timestamps;
    if (metadata_object->has(f_snapshot_log))
    {
        const auto snapshot_logs = metadata_object->getArray(f_snapshot_log);
        for (size_t i = 0; i < snapshot_logs->size(); ++i)
        {
            const auto snapshot_log = snapshot_logs->getObject(static_cast<UInt32>(i));
            snapshot_timestamps.emplace_back(
                snapshot_log->getValue<Int64>(f_timestamp_ms), snapshot_log->getValue<Int64>(f_metadata_snapshot_id));
        }
    }

    SnapshotsById snapshots_by_id;
    if (metadata_object->has(f_snapshots))
    {
        const auto snapshots = metadata_object->getArray(f_snapshots);
        for (size_t i = 0; i < snapshots->size(); ++i)
        {
            const auto snapshot = snapshots->getObject(static_cast<UInt32>(i));
            snapshots_by_id.emplace(snapshot->getValue<Int64>(f_metadata_snapshot_id), snapshot);
        }
    }

    /// The latest snapshot is the one with the greatest timestamp not later than the entry, as in Iceberg.
    auto set_latest_snapshot = [&](IcebergMetadataLogEntry & record)
    {
        std::optional<Int64> latest_timestamp;
        for (const auto & [timestamp, snapshot_id] : snapshot_timestamps)
        {
            if (timestamp <= record.timestamp.value && (!latest_timestamp || timestamp > *latest_timestamp))
            {
                latest_timestamp = timestamp;
                record.latest_snapshot_id = snapshot_id;
            }
        }

        if (!record.latest_snapshot_id)
            return;

        const auto snapshot_it = snapshots_by_id.find(*record.latest_snapshot_id);
        if (snapshot_it == snapshots_by_id.end())
            return;

        const auto & snapshot = snapshot_it->second;
        if (snapshot->has(f_schema_id) && !snapshot->isNull(f_schema_id))
            record.latest_schema_id = snapshot->getValue<Int32>(f_schema_id);
        if (snapshot->has(f_metadata_sequence_number))
            record.latest_sequence_number = snapshot->getValue<Int64>(f_metadata_sequence_number);
    };

    IcebergMetadataLogEntries metadata_log_entries;
    std::unordered_set<String> metadata_files;

    if (metadata_object->has(f_metadata_log))
    {
        const auto metadata_logs = metadata_object->getArray(f_metadata_log);
        for (size_t i = 0; i < metadata_logs->size(); ++i)
        {
            const auto entry = metadata_logs->getObject(static_cast<UInt32>(i));
            const auto metadata_file = entry->getValue<String>(f_metadata_file);
            /// A metadata file outside the table location is listed only if the user may read it.
            if (!isPathReadGranted(
                    persistent_components.table_location, metadata_file, object_storage, local_context,
                    persistent_components.path_resolver))
                continue;

            IcebergMetadataLogEntry record;
            record.timestamp = entry->getValue<Int64>(f_timestamp_ms);
            record.file = persistent_components.path_resolver.resolve(IcebergPathFromMetadata::deserialize(metadata_file));
            set_latest_snapshot(record);
            metadata_files.insert(record.file);
            metadata_log_entries.push_back(std::move(record));
        }
    }

    /// The log holds only the previous metadata files, but some writers add the current one as well.
    if (!metadata_files.contains(metadata_file_path))
    {
        IcebergMetadataLogEntry record;
        record.timestamp = metadata_object->getValue<Int64>(f_last_updated_ms);
        record.file = metadata_file_path;
        set_latest_snapshot(record);
        metadata_log_entries.push_back(std::move(record));
    }

    return metadata_log_entries;
}

namespace
{

String formatPartitionKeyValue(const DB::Row & partition_key_value)
{
    if (partition_key_value.empty())
        return "{}";

    String result = "{";
    for (size_t i = 0; i < partition_key_value.size(); ++i)
    {
        if (i)
            result += ", ";
        result += applyVisitor(FieldVisitorToString(), partition_key_value[i]);
    }
    result += "}";
    return result;
}

IcebergFileRecord buildIcebergFileRecord(const Iceberg::ProcessedManifestFileEntryPtr & processed, Int64 inherited_snapshot_id)
{
    const auto & parsed = *processed->parsed_entry;

    IcebergFileRecord record;
    record.snapshot_id = parsed.parsed_snapshot_id.value_or(inherited_snapshot_id);
    record.content = parsed.content_type;
    record.file_path = parsed.file_path_key.serialize();
    record.file_format = parsed.file_format;
    record.record_count = parsed.record_count;
    record.file_size_in_bytes = parsed.file_size_in_bytes;
    record.partition = formatPartitionKeyValue(processed->normalized_partition_key_value);
    /// A negative id is an internal one of a manifest schema without `schema-id`, which is 0 by default.
    record.schema_id = std::max(processed->resolved_schema_id, 0);
    record.sequence_number = processed->sequence_number;
    record.sort_order_id = parsed.sort_order_id;
    record.first_row_id = processed->first_row_id;

    for (const auto & [column_id, info] : parsed.columns_infos)
    {
        if (info.bytes_size.has_value())
            record.column_sizes.emplace(column_id, *info.bytes_size);
        if (info.rows_count.has_value())
            record.value_counts.emplace(column_id, *info.rows_count);
        if (info.nulls_count.has_value())
            record.null_value_counts.emplace(column_id, *info.nulls_count);
    }

    record.equality_ids = parsed.equality_ids.value_or(std::vector<Int32>{});

    return record;
}

}

IcebergMetadata::IcebergFiles IcebergMetadata::getFilesForManifest(
    const Iceberg::IcebergDataSnapshotPtr & data_snapshot,
    const Iceberg::TableStateSnapshot & table_state,
    size_t manifest_index,
    ContextPtr local_context,
    VerifiedLocalDirectories & verified_directories) const
{
    chassert(data_snapshot);
    chassert(manifest_index < data_snapshot->manifest_list_entries.size());

    const auto & manifest_list_entry = data_snapshot->manifest_list_entries[manifest_index];
    auto handle = getManifestFileEntriesHandle(
        object_storage, persistent_components, local_context, log, manifest_list_entry, table_state.schema_id,
        data_snapshot->format_version, *external_storages, data_snapshot->legacy_schema_scope,
        data_snapshot->partition_specs);

    IcebergFiles result;
    for (auto content_type : {FileContentType::DATA, FileContentType::POSITION_DELETE, FileContentType::EQUALITY_DELETE})
    {
        for (const auto & processed : handle.getFilesWithoutDeleted(content_type))
        {
            if (!isPathReadGranted(
                    persistent_components.table_location,
                    processed->parsed_entry->file_path_key.serialize(),
                    object_storage,
                    local_context,
                    persistent_components.path_resolver,
                    &verified_directories))
                continue;

            result.push_back(buildIcebergFileRecord(processed, manifest_list_entry.added_snapshot_id));
        }
    }
    return result;
}

bool IcebergMetadata::isDataSortedBySortingKey(StorageMetadataPtr storage_metadata_snapshot, ContextPtr context) const
{
    if (!storage_metadata_snapshot->hasSortingKey())
        return false;

    auto sorting_key = storage_metadata_snapshot->getSortingKey();
    if (!sorting_key.sort_order_id.has_value())
        return false;

    auto table_state_snapshot = extractIcebergSnapshotIdFromMetadataObject(storage_metadata_snapshot);
    if (table_state_snapshot == nullptr)
    {
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Can't extract iceberg table state from storage snapshot for table location {}",
            persistent_components.table_location);
    }

    /// Empty table is sorted table
    auto data_snapshot = getRelevantDataSnapshotFromTableStateSnapshot(*table_state_snapshot, context);
    if (!data_snapshot)
        return true;

    auto metadata_object = getMetadataJSONObject(
        table_state_snapshot->metadata_file_path, object_storage, persistent_components.metadata_cache, context, log, persistent_components.table_uuid);
    /// Reading in order merges files with NULLs placed the ClickHouse way; files sorted with the other null order
    /// are only in that order if they have no NULLs.
    const auto mismatched_null_order_source_ids = getSourceIdsWithMismatchedNullOrder(metadata_object, *sorting_key.sort_order_id);
    const auto & schema_processor = *persistent_components.schema_processor;
    UnorderedSetWithMemoryTracking<Int32> ordered_schema_ids;
    /// Iceberg truncates an `int` in 32 bits, so a file written before its column was promoted to `long` is in another order.
    /// Its bounds keep the width of the type it was written with: 8 bytes for a `long`, 4 for an `int`.
    const auto truncate_over_long_source_ids
        = getSourceIdsOfTruncateOverLong(metadata_object, schema_processor.getIcebergTableSchemaById(table_state_snapshot->schema_id));

    for (const auto & manifest_list_entry : data_snapshot->manifest_list_entries)
    {
        auto files_handle = getManifestFileEntriesHandle(
            object_storage, persistent_components, context, log, manifest_list_entry, table_state_snapshot->schema_id,
            data_snapshot->format_version, *external_storages, data_snapshot->legacy_schema_scope,
            data_snapshot->partition_specs);

        if (!files_handle.areAllDataFilesSortedBySortOrderID(sorting_key.sort_order_id.value()))
            return false;

        for (const auto & file : files_handle.getFilesWithoutDeleted(FileContentType::DATA))
        {
            /// The sort order is kept by field ids, and the file may be matched by names that are not known to be the names
            /// of those fields in it.
            if (file->matched_by_unconfirmed_names)
                return false;

            /// A tagged file is in Iceberg's order of the sort key over the types it was written with, which is ClickHouse's order only for some types and transforms.
            if (!ordered_schema_ids.contains(file->resolved_schema_id))
            {
                if (!schema_processor.hasClickHouseTableSchemaById(file->resolved_schema_id)
                    || !isDefaultSortOrderOrderedAsInIceberg(metadata_object, schema_processor.getIcebergTableSchemaById(file->resolved_schema_id)))
                    return false;
                ordered_schema_ids.insert(file->resolved_schema_id);
            }

            for (Int32 source_id : mismatched_null_order_source_ids)
            {
                auto info = file->parsed_entry->columns_infos.find(source_id);
                if (info == file->parsed_entry->columns_infos.end() || info->second.nulls_count.value_or(1) != 0)
                    return false;
            }

            for (Int32 source_id : truncate_over_long_source_ids)
            {
                auto bounds = file->parsed_entry->value_bounds.find(source_id);
                String lower_bound;
                if (bounds == file->parsed_entry->value_bounds.end() || !bounds->second.first.tryGet(lower_bound)
                    || lower_bound.size() != sizeof(Int64))
                    return false;
            }
        }
    }
    return true;
}

bool IcebergMetadata::supportsLazyMaterialization(StorageMetadataPtr storage_metadata_snapshot, ContextPtr context) const
{
    auto table_state_snapshot = extractIcebergSnapshotIdFromMetadataObject(storage_metadata_snapshot);
    if (table_state_snapshot == nullptr)
    {
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Can't extract iceberg table state from storage snapshot for table location {}",
            persistent_components.table_location);
    }

    /// An empty table trivially satisfies the requirements.
    auto data_snapshot = getRelevantDataSnapshotFromTableStateSnapshot(*table_state_snapshot, context);
    if (!data_snapshot)
        return true;

    /// The lazy branch re-reads the surviving rows by their physical row numbers, and the main
    /// read must be able to prune the deferred columns. Prove that for every file of the snapshot:
    /// all data files are Parquet or Vortex, none needs schema evolution, and there are no equality deletes.
    /// The manifest files are cached, and the read itself traverses them anyway.
    for (const auto & manifest_list_entry : data_snapshot->manifest_list_entries)
    {
        auto files_handle = getManifestFileEntriesHandle(
            object_storage, persistent_components, context, log, manifest_list_entry, table_state_snapshot->schema_id,
            data_snapshot->format_version, *external_storages, data_snapshot->legacy_schema_scope,
            data_snapshot->partition_specs);

        if (!files_handle.areAllDataFilesEligibleForLazyMaterialization(table_state_snapshot->schema_id))
            return false;
    }
    return true;
}

namespace
{

/// Counts the rows of `data_files` removed by deletion vectors and by position delete files scoped to one data file,
/// matched as `IcebergIterator::next` matches them; std::nullopt if such a delete file has a negative `record_count`.
/// Calls `check_path_readable` on the path of every delete file it counts.
std::optional<UInt64> countDeletedRows(
    const std::vector<ProcessedManifestFileEntryPtr> & data_files,
    const std::vector<ProcessedManifestFileEntryPtr> & position_deletes,
    const StorageIdentityFunction & storage_identity,
    const std::function<void(const String &)> & check_path_readable,
    LoggerPtr log)
{
    auto grouped = groupPositionDeletesByDataFile(position_deletes, storage_identity);
    if (!grouped.other.empty())
        LOG_DEBUG(
            log, "The row estimate does not subtract {} position delete files not scoped to one resolvable data file", grouped.other.size());

    UInt64 deleted_rows = 0;
    if (grouped.single_data_file.empty())
        return deleted_rows;

    /// `defineDeletesSpan` needs them in the order of `operator<=>`.
    for (auto & [_, deletes] : grouped.single_data_file)
        std::sort(deletes.begin(), deletes.end());

    for (const auto & data_file : data_files)
    {
        const auto data_file_identity = storage_identity(data_file->parsed_entry->file_path_key);
        if (!data_file_identity)
            continue;
        const auto it = grouped.single_data_file.find(*data_file_identity);
        if (it == grouped.single_data_file.end())
            continue;

        UInt64 file_scoped_rows = 0;
        std::optional<UInt64> deletion_vector_rows;
        for (const auto & position_delete : defineDeletesSpan(data_file, it->second, /* is_equality_delete */ false, log))
        {
            const auto & entry = *position_delete->parsed_entry;
            check_path_readable(entry.file_path_key.serialize());
            if (entry.record_count < 0)
            {
                LOG_WARNING(
                    log,
                    "Position delete file '{}' has a negative record count {}, so the read gets no row estimate",
                    entry.file_path_key,
                    entry.record_count);
                return std::nullopt;
            }
            /// A data file has at most one deletion vector, which holds all its deleted positions, so it is not summed.
            if (entry.isDeletionVector())
                deletion_vector_rows = entry.record_count;
            else
                file_scoped_rows += entry.record_count;
        }
        /// A deletion vector replaces the position delete files of its data file (`IcebergDataObjectInfo::addDeletionVector`).
        deleted_rows += std::min(deletion_vector_rows.value_or(file_scoped_rows), static_cast<UInt64>(data_file->parsed_entry->record_count));
    }
    return deleted_rows;
}

/// An integer JSON value, std::nullopt for any other value. Poco keeps an integer above the `Int64` range as `UInt64`.
std::optional<Int64> tryGetInt64(const Poco::Dynamic::Var & value)
{
    if (!value.isInteger() || value.isBoolean())
        return std::nullopt;
    if (value.isSigned())
        return value.convert<Int64>();
    const auto unsigned_value = value.convert<UInt64>();
    if (unsigned_value > static_cast<UInt64>(std::numeric_limits<Int64>::max()))
        return std::nullopt;
    return static_cast<Int64>(unsigned_value);
}

/// Field id -> `ndv` of the one-column theta sketches in the first statistics file of snapshot `snapshot_id`; skips malformed
/// entries and the blobs that the file keeps from an earlier snapshot.
std::unordered_map<Int32, UInt64> readTableStatisticsDistinctValues(const Poco::JSON::Array::Ptr & statistics, Int64 snapshot_id)
{
    std::unordered_map<Int32, UInt64> distinct_values;
    if (!statistics)
        return distinct_values;

    for (unsigned i = 0; i < statistics->size(); ++i)
    {
        const auto statistics_file = statistics->getObject(i);
        if (!statistics_file || tryGetInt64(statistics_file->get(f_metadata_snapshot_id)) != snapshot_id)
            continue;

        const auto blobs = statistics_file->getArray(f_blob_metadata);
        for (unsigned j = 0; blobs && j < blobs->size(); ++j)
        {
            const auto blob = blobs->getObject(j);
            if (!blob)
                continue;

            const auto type = blob->get(f_type);
            const auto fields = blob->getArray(f_fields);
            if (!type.isString() || type.convert<String>() != PUFFIN_DATASKETCHES_THETA_BLOB_TYPE || !fields || fields->size() != 1
                || tryGetInt64(blob->get(f_metadata_snapshot_id)) != snapshot_id)
                continue;

            const auto field_id = tryGetInt64(fields->get(0));
            if (!field_id || *field_id < std::numeric_limits<Int32>::min() || *field_id > std::numeric_limits<Int32>::max())
                continue;

            const auto properties = blob->getObject(f_properties);
            const auto ndv = properties ? properties->get(f_ndv) : Poco::Dynamic::Var{};
            UInt64 num_distinct_values = 0;
            if (ndv.isString() && tryParse(num_distinct_values, ndv.convert<String>()))
                distinct_values[static_cast<Int32>(*field_id)] = num_distinct_values;
        }
        break;
    }
    return distinct_values;
}

}

std::optional<DataLakeReadEstimate>
IcebergMetadata::estimateRead(
    StorageMetadataPtr storage_metadata_snapshot, const ActionsDAG * filter, const Names & column_names, ContextPtr context) const
{
    if (!context->getSettingsRef()[Setting::use_datalake_metadata_statistics] || !context->getSettingsRef()[Setting::use_statistics])
        return std::nullopt;

    auto table_state_snapshot = extractIcebergSnapshotIdFromMetadataObject(storage_metadata_snapshot);
    if (table_state_snapshot == nullptr)
    {
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Can't extract iceberg table state from storage snapshot for table location {}",
            persistent_components.table_location);
    }

    DataLakeReadEstimate estimate;

    /// A table that was never written has no snapshot and no rows.
    auto data_snapshot = getRelevantDataSnapshotFromTableStateSnapshot(*table_state_snapshot, context);
    if (!data_snapshot)
    {
        estimate.rows = 0;
        return estimate;
    }

    const auto & settings = context->getSettingsRef();

    std::unordered_map<Int32, UInt64> table_distinct_values;
    if (settings[Setting::use_iceberg_table_statistics_ndv])
    {
        table_distinct_values = readTableStatisticsDistinctValues(data_snapshot->statistics, data_snapshot->snapshot_id);
        if (!table_distinct_values.empty())
            LOG_TRACE(
                log,
                "Table statistics of snapshot {} give the numbers of distinct values of {} fields",
                data_snapshot->snapshot_id,
                table_distinct_values.size());
    }

    ManifestColumnStatistics column_statistics(
        column_names,
        storage_metadata_snapshot->getColumns(),
        *persistent_components.schema_processor,
        table_state_snapshot->schema_id,
        context,
        table_distinct_values);

    /// Prune as the read does (`IcebergIterator`), but never build an `IN` set: planning must not run a subquery.
    const ActionsDAG * pruning_filter = settings[Setting::use_iceberg_partition_pruning] ? filter : nullptr;

    std::unique_ptr<ManifestListPruner> manifest_list_pruner;
    /// As in `IcebergIterator`: a manifest is not skipped when its data files may be matched by unconfirmed names.
    if (pruning_filter && data_snapshot->partition_specs && settings[Setting::use_iceberg_manifest_list_partition_pruning]
        && !(data_snapshot->legacy_schema_scope && !data_snapshot->legacy_schema_scope->namesAreConfirmedByMapping()))
        manifest_list_pruner = std::make_unique<ManifestListPruner>(
            *persistent_components.schema_processor,
            table_state_snapshot->schema_id,
            data_snapshot->schema_id_on_snapshot_commit,
            data_snapshot->partition_specs,
            data_snapshot->manifest_list_entries,
            pruning_filter,
            data_snapshot->name_mapping.get(),
            context,
            /* require_ready_sets */ true);

    /// Matched after the walk, since delete manifests can follow data manifests.
    std::vector<ProcessedManifestFileEntryPtr> remaining_data_files;
    std::vector<ProcessedManifestFileEntryPtr> position_deletes;
    std::vector<ProcessedManifestFileEntryPtr> equality_deletes;

    std::vector<ManifestFileCacheKey> manifests_to_decode;
    for (const auto & manifest_list_entry : data_snapshot->manifest_list_entries)
    {
        if (manifest_list_entry.content_type == ManifestFileContentType::DATA && manifest_list_pruner
            && manifest_list_pruner->canBePruned(manifest_list_entry.partition_spec_id, manifest_list_entry.partition_summaries))
            estimate.pruned_data_files = true;
        else
            manifests_to_decode.push_back(manifest_list_entry);
    }

    struct ManifestFilesPrunerCacheEntry
    {
        /// This must outlive the pruner, which stores a pointer to it.
        std::shared_ptr<const DB::KeyDescription> partition_key;
        std::unique_ptr<ManifestFilesPruner> pruner;
    };

    /// The inner map is keyed by each data file's `resolved_schema_id`, which can differ from
    /// `manifest_schema_id`. A merged manifest can contain multiple resolved schema IDs, and
    /// each `ManifestFilesPruner` is constructed for one resolved schema.
    using ManifestPrunersByResolvedDataFileSchemaId = std::unordered_map<Int32, ManifestFilesPrunerCacheEntry>;

    std::map<ManifestPrunerCacheKey, ManifestPrunersByResolvedDataFileSchemaId> file_pruners_by_manifest_identity;

    /// Read ahead on the IO thread pool as in `totalRows`, parsed in order on this thread.
    const auto query_status = context->getProcessListElement();
    Iceberg::ManifestFilesPrefetcher manifests(object_storage, persistent_components, context, log, std::move(manifests_to_decode), external_storages);
    VerifiedLocalDirectories verified_directories;
    /// The estimate is observable in `EXPLAIN`, so it must fail where the scan would.
    auto check_path_readable = [&](const String & path)
    {
        checkPathReadable(
            persistent_components.table_location,
            path,
            object_storage,
            *external_storages,
            context,
            persistent_components.path_resolver,
            &verified_directories);
    };
    while (auto fetch = manifests.take())
    {
        /// The walk runs during planning, before any pipeline, so it checks `KILL QUERY` and the time limit itself.
        if (query_status)
            query_status->checkTimeLimit();

        const auto & manifest_list_entry = fetch->key();
        const auto files_handle = getManifestFileEntriesHandle(
            fetch->get(), persistent_components, context, manifest_list_entry, table_state_snapshot->schema_id,
            data_snapshot->format_version, data_snapshot->legacy_schema_scope, data_snapshot->partition_specs);

        const auto & manifest_position_deletes = files_handle.getFilesWithoutDeleted(FileContentType::POSITION_DELETE);
        position_deletes.insert(position_deletes.end(), manifest_position_deletes.begin(), manifest_position_deletes.end());
        const auto & manifest_equality_deletes = files_handle.getFilesWithoutDeleted(FileContentType::EQUALITY_DELETE);
        equality_deletes.insert(equality_deletes.end(), manifest_equality_deletes.begin(), manifest_equality_deletes.end());
        if (!manifest_position_deletes.empty() || !manifest_equality_deletes.empty())
            estimate.has_delete_files = true;

        const auto & manifest_data_files = files_handle.getFilesWithoutDeleted(FileContentType::DATA);
        auto manifest_pruners_it = file_pruners_by_manifest_identity.end();
        if (pruning_filter && !manifest_data_files.empty())
            manifest_pruners_it
                = file_pruners_by_manifest_identity
                      .try_emplace(ManifestPrunerCacheKey{
                          manifest_list_entry.partition_spec_id,
                          files_handle.getPartitionSpecificationHeader(),
                          files_handle.getManifestSchemaId(),
                          files_handle.getSchemaHeader()})
                      .first;
        for (const auto & data_file : manifest_data_files)
        {
            check_path_readable(data_file->parsed_entry->file_path_key.serialize());

            if (pruning_filter)
            {
                auto & pruner_cache_entry = manifest_pruners_it->second[data_file->resolved_schema_id];
                if (!pruner_cache_entry.pruner)
                {
                    pruner_cache_entry.partition_key = files_handle.getSharedPartitionKeyDescription();
                    pruner_cache_entry.pruner = std::make_unique<ManifestFilesPruner>(
                        *persistent_components.schema_processor,
                        table_state_snapshot->schema_id,
                        data_file->resolved_schema_id,
                        pruning_filter,
                        pruner_cache_entry.partition_key.get(),
                        *data_file->common_partition_specification,
                        data_snapshot->name_mapping.get(),
                        context,
                        /* require_ready_sets */ true);
                }

                const auto hyperrectangles = getDataFileHyperrectangles(
                    *data_file, pruner_cache_entry.pruner->getMinMaxColumnTypes(), manifest_list_entry.manifest_file_path);
                if (pruner_cache_entry.pruner->canBePruned(data_file, hyperrectangles) != PruningReturnStatus::NOT_PRUNED)
                {
                    estimate.pruned_data_files = true;
                    continue;
                }
            }

            /// A negative count comes from a corrupted manifest, as in `totalRows`.
            if (data_file->parsed_entry->record_count < 0)
            {
                LOG_WARNING(
                    log,
                    "Data file '{}' of manifest '{}' has a negative record count {}, so the read gets no row estimate",
                    data_file->parsed_entry->file_path_key,
                    manifest_list_entry.manifest_file_path,
                    data_file->parsed_entry->record_count);
                return estimate;
            }
            column_statistics.addFile(*data_file, manifest_list_entry.manifest_file_path);
            remaining_data_files.push_back(data_file);
        }
    }

    /// Equality deletes do not change the estimate, but the scan opens those that apply to the remaining data files.
    /// `defineDeletesSpan` needs them in the order of `operator<=>`.
    std::sort(equality_deletes.begin(), equality_deletes.end());
    VectorWithMemoryTracking<bool> equality_delete_checked(equality_deletes.size());
    for (const auto & data_file : remaining_data_files)
    {
        for (const auto & equality_delete : defineDeletesSpan(data_file, equality_deletes, /* is_equality_delete */ true, log))
        {
            const auto index = static_cast<size_t>(&equality_delete - equality_deletes.data());
            if (!equality_delete_checked[index])
            {
                check_path_readable(equality_delete->parsed_entry->file_path_key.serialize());
                equality_delete_checked[index] = true;
            }
        }
    }

    auto storage_identity = [&](const IcebergPathFromMetadata & path)
    {
        return tryResolveStorageIdentity(
            persistent_components.table_location, path, object_storage, *external_storages, context, persistent_components.path_resolver);
    };
    const auto deleted_rows = countDeletedRows(remaining_data_files, position_deletes, storage_identity, check_path_readable, log);
    if (!deleted_rows)
        return estimate;
    column_statistics.subtractDeletedRows(*deleted_rows);
    column_statistics.finalize(estimate);
    return estimate;
}

std::optional<size_t> IcebergMetadata::totalRows(ContextPtr local_context, const std::optional<DataLakeTableStateSnapshot> & state) const
{
    IcebergDataSnapshotPtr actual_data_snapshot;
    TableStateSnapshot actual_table_state_snapshot;
    if (state)
    {
        actual_table_state_snapshot = std::get<TableStateSnapshot>(*state);
        actual_data_snapshot = getRelevantDataSnapshotFromTableStateSnapshot(actual_table_state_snapshot, local_context);
    }
    else
        std::tie(actual_data_snapshot, actual_table_state_snapshot) = getRelevantState(local_context);

    if (!actual_data_snapshot)
    {
        ProfileEvents::increment(ProfileEvents::IcebergTrivialCountOptimizationApplied);
        return 0;
    }


    /// The snapshot summary is in the metadata file, so the count from it does not depend on the data files.
    if (auto total_rows = actual_data_snapshot->getTotalRows(); total_rows.has_value())
    {
        ProfileEvents::increment(ProfileEvents::IcebergTrivialCountOptimizationApplied);
        return total_rows;
    }

    const Int32 schema_id = actual_table_state_snapshot.schema_id;

    UInt64 result = 0;
    Iceberg::ManifestFilesPrefetcher manifests(
        object_storage, persistent_components, local_context, log, actual_data_snapshot->manifest_list_entries, external_storages);
    VerifiedLocalDirectories verified_directories;
    while (auto fetch = manifests.take())
    {
        auto manifest_file_ptr = getManifestFileEntriesHandle(
            fetch->get(), persistent_components, local_context, fetch->key(), schema_id,
            actual_data_snapshot->format_version, actual_data_snapshot->legacy_schema_scope, actual_data_snapshot->partition_specs);

        for (const auto & processed : manifest_file_ptr.getFilesWithoutDeleted(FileContentType::DATA))
            checkPathReadable(
                persistent_components.table_location,
                processed->parsed_entry->file_path_key.serialize(),
                object_storage,
                *external_storages,
                local_context,
                persistent_components.path_resolver,
                &verified_directories);

        if (!manifest_file_ptr.getFilesWithoutDeleted(FileContentType::EQUALITY_DELETE).empty()
            || !manifest_file_ptr.getFilesWithoutDeleted(FileContentType::POSITION_DELETE).empty())
            return {};

        auto manifest_rows = manifest_file_ptr.getRowsCountInAllFilesExcludingDeleted(FileContentType::DATA);
        if (!manifest_rows.has_value())
            return {};
        result += *manifest_rows;
    }

    ProfileEvents::increment(ProfileEvents::IcebergTrivialCountOptimizationApplied);
    return result;
}

std::optional<size_t> IcebergMetadata::totalBytes(ContextPtr local_context) const
{
    auto [actual_data_snapshot, actual_table_state_snapshot] = getRelevantState(local_context);

    if (!actual_data_snapshot)
        return 0;

    /// All these "hints" with total rows or bytes are optional both in
    /// metadata files and in manifest files, so we try all of them one by one
    if (actual_data_snapshot->total_bytes.has_value())
        return actual_data_snapshot->total_bytes;

    Int64 result = 0;
    VerifiedLocalDirectories verified_directories;
    for (const auto & manifest_list_entry : actual_data_snapshot->manifest_list_entries)
    {
        auto manifest_file_ptr = getManifestFileEntriesHandle(
            object_storage, persistent_components, local_context, log, manifest_list_entry, actual_table_state_snapshot.schema_id,
            actual_data_snapshot->format_version, *external_storages, actual_data_snapshot->legacy_schema_scope,
            actual_data_snapshot->partition_specs);

        for (const auto & processed : manifest_file_ptr.getFilesWithoutDeleted(FileContentType::DATA))
            checkPathReadable(
                persistent_components.table_location,
                processed->parsed_entry->file_path_key.serialize(),
                object_storage,
                *external_storages,
                local_context,
                persistent_components.path_resolver,
                &verified_directories);

        auto count = manifest_file_ptr.getBytesCountInAllDataFilesExcludingDeleted();
        if (!count.has_value())
            return {};

        result += count.value();
    }

    return result;
}

namespace
{

bool hasExactBoundsInManifest(const IDataType & type)
{
    WhichDataType which(type);
    return which.isInt32() || which.isInt64() || which.isDate32() || which.isDateTime64();
}

void mergeMinMaxCountStatistics(MinMaxCountStatistics & to, const MinMaxCountStatistics & from)
{
    to.total_rows += from.total_rows;
    for (size_t i = 0; i < to.columns.size(); ++i)
    {
        auto & to_column = to.columns[i];
        const auto & from_column = from.columns[i];
        to_column.non_null_rows += from_column.non_null_rows;
        if (!from_column.min.isNull() && (to_column.min.isNull() || from_column.min < to_column.min))
            to_column.min = from_column.min;
        if (!from_column.max.isNull() && (to_column.max.isNull() || to_column.max < from_column.max))
            to_column.max = from_column.max;
    }
}

struct RequestedColumn
{
    Int32 field_id;
    DataTypePtr type;
    bool is_nullable;
    bool need_min;
    bool need_max;
};

/// `name_mapping` is the table property `schema.name-mapping.default`, nullptr when absent.
std::optional<MinMaxCountStatistics> getManifestMinMaxCountStatistics(
    const Iceberg::ManifestFileIterator::ManifestFileEntriesHandle & manifest_file,
    const IcebergSchemaProcessor & schema_processor,
    const std::vector<RequestedColumn> & requested_columns,
    const IcebergNameMapping * name_mapping)
{
    if (!manifest_file.getFilesWithoutDeleted(FileContentType::EQUALITY_DELETE).empty()
        || !manifest_file.getFilesWithoutDeleted(FileContentType::POSITION_DELETE).empty())
        return {};

    /// By the schema of a data file, see `IcebergSchemaProcessor::getFieldIdsUnboundByNameMapping`.
    std::unordered_map<Int32, UnorderedSetWithMemoryTracking<Int64>> unbound_field_ids_by_schema_id;

    MinMaxCountStatistics manifest_result;
    manifest_result.columns.resize(requested_columns.size());
    for (const auto & entry : manifest_file.getFilesWithoutDeleted(FileContentType::DATA))
    {
        if (entry->matched_by_unconfirmed_names && !requested_columns.empty())
            return {};

        /// The statistics of a data file without field ids may describe a column that the mapping does not bind to the
        /// field, as in `ManifestFilesPruner`. A manifest does not tell whether a data file has field ids.
        const UnorderedSetWithMemoryTracking<Int64> * unbound_field_ids = nullptr;
        if (name_mapping && !requested_columns.empty())
        {
            if (!schema_processor.hasClickHouseTableSchemaById(entry->resolved_schema_id))
                return {};
            auto [it, inserted] = unbound_field_ids_by_schema_id.try_emplace(entry->resolved_schema_id);
            if (inserted)
                it->second = schema_processor.getFieldIdsUnboundByNameMapping(*name_mapping, entry->resolved_schema_id);
            unbound_field_ids = &it->second;
        }

        const auto & parsed_entry = *entry->parsed_entry;
        if (parsed_entry.record_count < 0)
            return {};
        manifest_result.total_rows += parsed_entry.record_count;
        if (parsed_entry.record_count == 0)
            continue;

        MinMaxCountStatistics file_result;
        file_result.columns.resize(requested_columns.size());
        for (size_t i = 0; i < requested_columns.size(); ++i)
        {
            const auto & requested = requested_columns[i];
            if (unbound_field_ids && unbound_field_ids->contains(requested.field_id))
                return {};
            auto file_column = schema_processor.tryGetFieldCharacteristics(entry->resolved_schema_id, requested.field_id);
            if (!file_column)
                return {};

            std::optional<Int64> nulls_count;
            if (auto info_it = parsed_entry.columns_infos.find(requested.field_id); info_it != parsed_entry.columns_infos.end())
                nulls_count = info_it->second.nulls_count;
            if (!nulls_count && !canContainNull(*file_column->type))
                nulls_count = 0;
            if (!requested.is_nullable)
            {
                if ((requested.need_min || requested.need_max) && nulls_count != 0)
                    return {};
                nulls_count = 0;
            }
            if (!nulls_count || *nulls_count < 0 || *nulls_count > parsed_entry.record_count)
                return {};

            auto & column_result = file_result.columns[i];
            column_result.non_null_rows = parsed_entry.record_count - *nulls_count;
            if (column_result.non_null_rows == 0 || (!requested.need_min && !requested.need_max))
                continue;

            auto file_type = removeNullable(file_column->type);
            if (!file_type->equals(*requested.type) && !(WhichDataType(file_type).isInt32() && WhichDataType(requested.type).isInt64()))
                return {};

            /// TODO: Iceberg v4 tells whether the bounds are exact (`tight_stats`); require it instead of trusting the writer once v4 is supported.
            auto bounds_it = parsed_entry.value_bounds.find(requested.field_id);
            if (bounds_it == parsed_entry.value_bounds.end())
                return {};

            auto decode_bound = [&](const Field & bound, bool is_lower_bound) -> std::optional<Field>
            {
                String serialized;
                if (!bound.tryGet(serialized))
                    return {};
                return deserializeFieldFromBinaryRepr(serialized, file_type, is_lower_bound, /*compensate_rounding=*/false);
            };

            if (requested.need_min)
            {
                auto lower_value = decode_bound(bounds_it->second.first, true);
                if (!lower_value)
                    return {};
                column_result.min = std::move(*lower_value);
            }
            if (requested.need_max)
            {
                auto upper_value = decode_bound(bounds_it->second.second, false);
                if (!upper_value)
                    return {};
                column_result.max = std::move(*upper_value);
            }
            if (requested.need_min && requested.need_max && column_result.max < column_result.min)
                return {};
        }
        mergeMinMaxCountStatistics(manifest_result, file_result);
    }
    return manifest_result;
}

}

std::optional<MinMaxCountStatistics>
IcebergMetadata::getMinMaxCountStatistics(
    const MinMaxCountColumns & columns, ContextPtr local_context, const std::optional<DataLakeTableStateSnapshot> & state) const
{
    IcebergDataSnapshotPtr actual_data_snapshot;
    TableStateSnapshot actual_table_state_snapshot;
    if (state)
    {
        actual_table_state_snapshot = std::get<TableStateSnapshot>(*state);
        actual_data_snapshot = getRelevantDataSnapshotFromTableStateSnapshot(actual_table_state_snapshot, local_context);
    }
    else
        std::tie(actual_data_snapshot, actual_table_state_snapshot) = getRelevantState(local_context);

    MinMaxCountStatistics result;
    result.columns.resize(columns.size());
    if (!actual_data_snapshot)
    {
        ProfileEvents::increment(ProfileEvents::IcebergMinMaxOptimizationApplied);
        return result;
    }

    const auto & manifest_list_entries = actual_data_snapshot->manifest_list_entries;
    for (const auto & manifest_list_entry : manifest_list_entries)
        if (manifest_list_entry.content_type == ManifestFileContentType::DELETE)
            return {};

    const Int32 schema_id = actual_table_state_snapshot.schema_id;
    const auto & schema_processor = *persistent_components.schema_processor;
    const auto table_schema = persistent_components.schema_processor->getClickHouseTableSchemaById(schema_id);

    struct ManifestStatisticsWorkersState
    {
        std::vector<RequestedColumn> requested_columns;
        std::atomic<size_t> next_manifest = 0;
        std::atomic<bool> failed = false;
        VectorWithMemoryTracking<std::optional<MinMaxCountStatistics>> manifest_results;
    };
    auto workers_state = std::make_shared<ManifestStatisticsWorkersState>();

    for (const auto & column : columns)
    {
        auto table_column = table_schema->tryGetByName(column.column.name);
        if (!table_column)
            return {};

        const bool is_nullable = canContainNull(*table_column->type);
        auto type = removeNullable(table_column->type);
        if ((column.need_min || column.need_max) && (!hasExactBoundsInManifest(*type) || !type->equals(*removeNullable(column.column.type))))
            return {};

        auto field_id = schema_processor.tryGetColumnIDByName(schema_id, column.column.name);
        if (!field_id)
            return {};

        workers_state->requested_columns.push_back(
            {.field_id = *field_id, .type = std::move(type), .is_nullable = is_nullable, .need_min = column.need_min, .need_max = column.need_max});
    }
    workers_state->manifest_results.resize(manifest_list_entries.size());

    const size_t num_workers = std::min<size_t>(local_context->getSettingsRef()[Setting::max_threads], manifest_list_entries.size());
    {
        ThreadPoolCallbackRunnerLocal<void> runner(getIOThreadPool().get(), ThreadName::ICEBERG_ITERATOR);
        runner.reserve(num_workers);
        for (size_t i = 0; i < num_workers; ++i)
            runner.enqueueAndKeepTrack(
                [this, workers_state, actual_data_snapshot, local_context, schema_id, query_status = local_context->getProcessListElement()]
                {
                    const auto & entries = actual_data_snapshot->manifest_list_entries;
                    for (size_t manifest = workers_state->next_manifest++; manifest < entries.size() && !workers_state->failed;
                         manifest = workers_state->next_manifest++)
                    {
                        if (query_status)
                            query_status->checkTimeLimit();

                        auto manifest_file = getManifestFileEntriesHandle(
                            object_storage, persistent_components, local_context, log, entries[manifest], schema_id,
                            actual_data_snapshot->format_version, *external_storages, actual_data_snapshot->legacy_schema_scope,
                            actual_data_snapshot->partition_specs);
                        auto & manifest_result = workers_state->manifest_results[manifest];
                        manifest_result = getManifestMinMaxCountStatistics(
                            manifest_file, *persistent_components.schema_processor, workers_state->requested_columns,
                            actual_data_snapshot->name_mapping.get());
                        if (!manifest_result)
                            workers_state->failed = true;
                    }
                });
        runner.waitForAllToFinishAndRethrowFirstError();
    }

    if (workers_state->failed)
        return {};
    for (const auto & manifest_result : workers_state->manifest_results)
        mergeMinMaxCountStatistics(result, *manifest_result);

    ProfileEvents::increment(ProfileEvents::IcebergMinMaxOptimizationApplied);
    return result;
}

ObjectIterator IcebergMetadata::iterate(
    const ActionsDAG * filter_dag,
    FileProgressCallback callback,
    size_t /* list_batch_size */,
    StorageMetadataPtr storage_metadata,
    ContextPtr local_context) const
{
    if (prepared_iterator)
    {
        return prepared_iterator;
    }
    auto iceberg_table_state = extractIcebergSnapshotIdFromMetadataObject(storage_metadata);
    if (iceberg_table_state == nullptr)
    {
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Can't extract iceberg table state from storage snapshot for table location {}",
            persistent_components.table_location);
    }

    ProfileEventTimeIncrement<Microseconds> watch(ProfileEvents::IcebergIteratorInitializationMicroseconds);

    return std::make_shared<IcebergIterator>(
        object_storage,
        local_context,
        filter_dag,
        callback,
        iceberg_table_state,
        getRelevantDataSnapshotFromTableStateSnapshot(*iceberg_table_state, local_context),
        persistent_components,
        external_storages);
}

NamesAndTypesList IcebergMetadata::getTableSchema(ContextPtr local_context) const
{
    auto [actual_data_snapshot, actual_table_state_snapshot] = getRelevantState(local_context);
    return *persistent_components.schema_processor->getClickHouseTableSchemaById(actual_table_state_snapshot.schema_id);
}

std::optional<DataLakeTableStateSnapshot> IcebergMetadata::getTableStateSnapshot(ContextPtr local_context) const
{
    auto [actual_data_snapshot, actual_table_state_snapshot] = getRelevantState(local_context);
    return DataLakeTableStateSnapshot{actual_table_state_snapshot};
}

std::unique_ptr<StorageInMemoryMetadata> IcebergMetadata::buildStorageMetadataFromState(
    const DataLakeTableStateSnapshot & state, ContextPtr local_context) const
{
    ProfileEventTimeIncrement<Microseconds> watch(ProfileEvents::IcebergMetadataUpdateMicroseconds);
    chassert(std::holds_alternative<Iceberg::TableStateSnapshot>(state));
    const auto & iceberg_state = std::get<Iceberg::TableStateSnapshot>(state);
    auto result = std::make_unique<StorageInMemoryMetadata>();
    result->setColumns(
        ColumnsDescription{*persistent_components.schema_processor->getClickHouseTableSchemaById(iceberg_state.schema_id)});
    result->setDataLakeTableState(state);
    result->sorting_key = getSortingKey(local_context, iceberg_state);
    return result;
}

SettingsChanges IcebergMetadata::getSettingsToResolveState(const DataLakeTableStateSnapshot & state) const
{
    namespace fs = std::filesystem;
    chassert(std::holds_alternative<Iceberg::TableStateSnapshot>(state));

    /// A user-given path is forwarded with the other table function settings.
    if ((*data_lake_settings)[DataLakeStorageSetting::iceberg_metadata_file_path].changed)
        return {};

    const String & path = std::get<Iceberg::TableStateSnapshot>(state).metadata_file_path;
    const String & table_path = persistent_components.table_path;

    /// The other server reads `table_path / relative`.
    const String base = table_path.empty() || table_path.ends_with('/') ? table_path : table_path + "/";
    const fs::path relative = path.starts_with(base) ? path.substr(base.size()) : String{};
    if (relative.empty() || relative.is_absolute()
        || std::any_of(relative.begin(), relative.end(), [](const fs::path & part) { return part == "." || part == ".."; }))
    {
        LOG_DEBUG(log, "Metadata file {} is not addressable relative to table path {}", path, table_path);
        return {};
    }

    return {SettingChange{"iceberg_metadata_file_path", relative.string()}};
}

bool IcebergMetadata::shouldReloadSchemaForConsistency(ContextPtr) const
{
    return true;
}

void IcebergMetadata::modifyFormatSettings(FormatSettings & format_settings, const Context & local_context) const
{
    /// The format settings of an engine table are not taken from the query, so a query's request for order is applied here.
    if (local_context.getSettingsRef()[Setting::input_format_parquet_preserve_order])
        format_settings.parquet.preserve_order = true;
    Iceberg::useUTCForORCTimestamps(format_settings);
}

void IcebergMetadata::addDeleteTransformers(
    ObjectInfoPtr object_info,
    QueryPipelineBuilder & builder,
    const std::optional<FormatSettings> & format_settings,
    FormatParserSharedResourcesPtr parser_shared_resources,
    ContextPtr local_context) const
{
    auto iceberg_object_info = std::dynamic_pointer_cast<IcebergDataObjectInfo>(object_info);
    if (!iceberg_object_info)
        return;

    if (iceberg_object_info->info.hasPositionDeletes())
    {
        builder.addSimpleTransform(
            [&](const SharedHeader & header)
            {
                return iceberg_object_info->getPositionDeleteTransformer(
                    object_storage,
                    persistent_components.path_resolver,
                    header,
                    format_settings,
                    parser_shared_resources,
                    local_context,
                    external_storages);
            });
    }
    const auto & delete_files = iceberg_object_info->info.equality_deletes_objects;
    LOG_DEBUG(log, "Constructing filter transform for equality delete, there are {} delete files", delete_files.size());
    for (const EqualityDeleteObject & delete_file : delete_files)
    {
        if (auto query_status = local_context->getProcessListElementSafe())
            query_status->checkTimeLimit();

        auto simple_transform_adder = [&](const SharedHeader & header)
        {
            /// get header of delete file
            Block delete_file_header;

            auto [delete_storage_to_use, resolved_delete_key] = iceberg_object_info->resolveDeleteFileStorage(
                persistent_components.table_location, delete_file.file_path, object_storage, *external_storages, local_context,
                persistent_components.path_resolver);

            RelativePathWithMetadata delete_file_object(resolved_delete_key);
            /// Equality deletes may be Parquet/ORC/Avro; only the ones that will actually seek to a
            /// footer at the tail should skip the generic from-start prefetch.
            auto read_settings = local_context->getReadSettings();
            read_settings.remote_fs_settings.random_access
                = FormatFactory::instance().checkIfFormatIsRandomAccessInput(delete_file.file_format, local_context);
            /// Columns of the delete file are bound by field id, like the columns of data files.
            ColumnMapperPtr delete_mapper = persistent_components.schema_processor->getColumnMapperById(delete_file.schema_id);
            {
                auto schema_read_buffer = createReadBuffer(delete_file_object, delete_storage_to_use, local_context, log, read_settings);
                /// The set below must keep the delete file's NULLs, so take nullability from the file whatever the query settings say.
                FormatSettings delete_schema_format_settings = getFormatSettings(local_context);
                delete_schema_format_settings.schema_inference_make_columns_nullable = 3;
                auto schema_reader = FormatFactory::instance().getSchemaReader(
                    delete_file.file_format, *schema_read_buffer, local_context, delete_schema_format_settings);
                if (delete_mapper)
                    schema_reader->setColumnMapper(delete_mapper);
                auto columns_with_names = schema_reader->readSchema();
                ColumnsWithTypeAndName initial_header_data;
                for (const auto & elem : columns_with_names)
                {
                    initial_header_data.push_back(ColumnWithTypeAndName(elem.type, elem.name));
                }
                delete_file_header = Block(initial_header_data);
            }
            /// with equality ids, we can know which columns should be deleted, here we calculate the indexes.
            const std::vector<Int32> & equality_ids = *(delete_file.equality_ids);
            Block block_for_set;
            std::vector<size_t> equality_indexes_delete_file;
            for (Int32 col_id : equality_ids)
            {
                NameAndTypePair name_and_type
                    = persistent_components.schema_processor->getFieldCharacteristics(delete_file.schema_id, col_id);
                size_t position_in_delete_file = delete_file_header.getPositionByName(name_and_type.name);
                /// Iceberg `time` keys are read as the stored microseconds, like the data columns.
                if (delete_mapper && delete_mapper->isIcebergTimeFieldId(col_id))
                {
                    auto & column = delete_file_header.getByPosition(position_in_delete_file);
                    DataTypePtr key_type = removeNullable(name_and_type.type);
                    column.type = column.type->isNullable() ? makeNullable(key_type) : key_type;
                }
                /// Take the type from the delete file header rather than from the table schema:
                /// the nullability of a column in the delete file may differ from its nullability
                /// in the table schema, and the columns read below have exactly the header's types.
                block_for_set.insert(ColumnWithTypeAndName(delete_file_header.getByPosition(position_in_delete_file).type, name_and_type.name));
                equality_indexes_delete_file.push_back(position_in_delete_file);
            }
            /// Then we read the content of the delete file.
            auto mutable_columns_for_set = block_for_set.cloneEmptyColumns();
            std::unique_ptr<ReadBuffer> data_read_buffer = createReadBuffer(delete_file_object, delete_storage_to_use, local_context, log, read_settings);
            CompressionMethod compression_method = chooseCompressionMethod(delete_file.file_path, "auto");
            auto delete_format = FormatFactory::instance().getInput(
                delete_file.file_format,
                *data_read_buffer,
                delete_file_header,
                local_context,
                local_context->getSettingsRef()[DB::Setting::max_block_size],
                format_settings,
                parser_shared_resources,
                delete_mapper ? std::make_shared<FormatFilterInfo>(nullptr, local_context, delete_mapper, nullptr, nullptr) : nullptr,
                object_storage->isRemote(),
                compression_method);
            /// only get the delete columns and construct a set by 'block_for_set'
            while (true)
            {
                if (auto query_status = local_context->getProcessListElementSafe())
                    query_status->checkTimeLimit();

                Chunk delete_chunk = delete_format->read();
                if (!delete_chunk)
                    break;
                size_t rows = delete_chunk.getNumRows();
                Columns delete_columns = delete_chunk.detachColumns();
                for (size_t i = 0; i < equality_indexes_delete_file.size(); i++)
                {
                    mutable_columns_for_set[i]->insertRangeFrom(*delete_columns[equality_indexes_delete_file[i]], 0, rows);
                }
            }
            block_for_set.setColumns(std::move(mutable_columns_for_set));
            /// we are constructing a 'not in' expression
            const auto & settings = local_context->getSettingsRef();
            SizeLimits size_limits_for_set
                = {settings[Setting::max_rows_in_set], settings[Setting::max_bytes_in_set], settings[Setting::set_overflow_mode]};
            FutureSetPtr future_set = std::make_shared<FutureSetFromTuple>(
                CityHash_v1_0_2::uint128(), nullptr, block_for_set.getColumnsWithTypeAndName(), true, size_limits_for_set);
            ColumnConst::Ptr set_col = ColumnConst::create(ColumnSet::create(1, future_set), 0);
            ActionsDAG dag(header->getColumnsWithTypeAndName());
            /// Construct right argument of 'not in' expression, it is the column set.
            const ActionsDAG::Node * in_rhs_arg = &dag.addColumn(std::move(set_col), make_intrusive<DataTypeSet>(), "set column");
            /// Construct left argument of 'not in' expression
            ActionsDAG::NodeRawConstPtrs left_columns;
            std::unordered_map<std::string_view, const ActionsDAG::Node *> outputs;
            for (const auto & output : dag.getOutputs())
                outputs.emplace(output->result_name, output);
            /// select columns to use in 'notIn' function
            for (Int32 col_id : equality_ids)
            {
                NameAndTypePair name_and_type = persistent_components.schema_processor->getFieldCharacteristics(
                    iceberg_object_info->info.underlying_format_read_schema_id, col_id);
                auto it = outputs.find(name_and_type.name);
                if (it == outputs.end())
                    throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot find column {} in dag outputs", name_and_type.name);
                left_columns.push_back(it->second);
            }
            FunctionOverloadResolverPtr func_tuple_builder
                = std::make_unique<FunctionToOverloadResolverAdaptor>(std::make_shared<FunctionTuple>());
            const ActionsDAG::Node * in_lhs_arg
                = left_columns.size() == 1 ? left_columns.front() : &dag.addFunction(func_tuple_builder, std::move(left_columns), {});
            /// Iceberg compares equality-delete keys null-safely: a NULL key matches only a NULL delete value.
            /// The set above keeps NULLs (transform_null_in), and `notNullIn` looks NULL keys up in it.
            auto func_not_in = FunctionFactory::instance().get("notNullIn", nullptr);
            const auto & not_in_node = dag.addFunction(func_not_in, {in_lhs_arg, in_rhs_arg}, "notInResult");
            dag.getOutputs().push_back(&not_in_node);
            LOG_DEBUG(log, "Use expression {} in equality deletes", dag.dumpDAG());
            /// update_row_numbers_info = true: every transform that can precede this one (the
            /// position-delete transform, an earlier equality-delete filter) maintains
            /// `ChunkInfoRowNumbers`, so it still describes the chunk here. Keeping the physical row
            /// numbers consistent after rows are removed is what makes the `_row_number` virtual
            /// column and lazy materialization correct on top of equality deletes.
            return std::make_shared<FilterTransform>(
                header, std::make_shared<ExpressionActions>(std::move(dag)), "notInResult", true,
                /*on_totals=*/false, /*rows_filtered=*/nullptr, /*condition=*/std::nullopt,
                /*update_row_numbers_info=*/true);
        };
        builder.addSimpleTransform(simple_transform_adder);
    }
}

StorageWriteSessionPtr IcebergMetadata::beginWrite(
    SharedHeader sample_block,
    StorageMetadataPtr metadata_snapshot,
    const StorageID & table_id,
    ObjectStoragePtr /*object_storage*/,
    StorageObjectStorageConfigurationPtr configuration,
    const std::optional<FormatSettings> & format_settings,
    ContextPtr context,
    std::shared_ptr<DataLake::ICatalog> catalog)
{
    if (!context->getSettingsRef()[Setting::allow_insert_into_iceberg])
    {
        throw Exception(
            ErrorCodes::SUPPORT_IS_DISABLED,
            "Insert into iceberg is in beta. "
            "To allow its usage, enable setting allow_insert_into_iceberg");
    }

    checkTableRootIsQueriedPath("INSERT");
    if (catalog && !catalog->supportsMetadataUpdates())
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Catalog does not support Iceberg inserts");

    /// The schema the query planned the inserted columns with, pinned in the metadata snapshot like for a read.
    std::optional<Int32> planned_schema_id;
    if (metadata_snapshot && metadata_snapshot->datalake_table_state)
        planned_schema_id = std::get<Iceberg::TableStateSnapshot>(*metadata_snapshot->datalake_table_state).schema_id;
    return std::make_shared<IcebergWriteSession>(
        object_storage, configuration, format_settings, sample_block, context, catalog, persistent_components, table_id, planned_schema_id,
        external_storages);
}

std::vector<Iceberg::ExternalFile> IcebergMetadata::collectExternalFilesToDeleteOnDrop(
    ContextPtr context, bool include_deleted_entries, const Iceberg::VisitPathFn & check_before_read) const
{
    /// `drop` runs after the catalog entry is removed, so use the configured metadata head, not an uncommitted higher version.
    return Iceberg::collectReachableFiles(
        object_storage, persistent_components, getMetadataLookupSettings(), context, log, "drop", *external_storages,
        /* catalog */ nullptr, /* table_identifier */ "", /* scan_metadata_log_history */ false,
        /* ignore_explicit_metadata_file_path */ false, include_deleted_entries, check_before_read).external_files;
}

std::vector<Iceberg::ExternalFile>
IcebergMetadata::tryCollectExternalFilesToDeleteOnDrop(ContextPtr context, const Iceberg::VisitPathFn & check_before_read) const
{
    bool check_failed = false;
    Iceberg::VisitPathFn tracked_check_before_read;
    if (check_before_read)
        tracked_check_before_read = [&](const Iceberg::IcebergPathFromMetadata & path)
        {
            check_failed = true;
            check_before_read(path);
            check_failed = false;
        };

    try
    {
        return collectExternalFilesToDeleteOnDrop(context, /* include_deleted_entries */ false, tracked_check_before_read);
    }
    catch (const Exception & e)
    {
        /// Permanent path rejections, credential restrictions and missing metadata cannot succeed on retry;
        /// rethrow only transient failures and failures of `check_before_read`.
        if (check_failed
            || (e.code() != ErrorCodes::BAD_ARGUMENTS && e.code() != ErrorCodes::NOT_IMPLEMENTED
                && e.code() != ErrorCodes::SUPPORT_IS_DISABLED && e.code() != ErrorCodes::PATH_ACCESS_DENIED
                && e.code() != ErrorCodes::FILE_DOESNT_EXIST && e.code() != ErrorCodes::UNACCEPTABLE_URL
                && e.code() != ErrorCodes::ACCESS_DENIED))
            throw;

        LOG_ERROR(
            log,
            "Cannot enumerate the files of the Iceberg table at '{}' that live outside its directory: {}. "
            "The table directory is deleted, but those files are left behind and have to be removed manually.",
            persistent_components.table_path,
            e.displayText());
        return {};
    }
}

static ContextPtr withCredentialsPolicy(ContextPtr context, bool allow_server_credentials, bool propagate_credentials)
{
    auto result = Context::createCopy(context);
    result->setSetting("s3_allow_server_credentials_in_user_queries", Field(allow_server_credentials));
    result->setSetting("object_storage_propagate_credentials_to_other_storages", Field(propagate_credentials));
    return result;
}

bool IcebergMetadata::deletesDataOnDrop(ContextPtr query_context)
{
    /// `drop` reads the setting from the query context when it runs inside the query, and from the global context
    /// when it runs in the background.
    return query_context->getSettingsRef()[Setting::iceberg_delete_data_on_drop]
        || Context::getGlobalContextInstance()->getSettingsRef()[Setting::iceberg_delete_data_on_drop];
}

void IcebergMetadata::checkCanBeDropped(ContextPtr query_context, bool catalog_purges_files) const
{
    /// `drop` runs in the background with the global context, so the dropping user's grants are checked here.
    if (!deletesDataOnDrop(query_context) || persistent_components.table_root_was_derived)
        return;

    /// The external clients are created with the dropping session's credentials policy, which `drop` reapplies
    /// when it runs in the background.
    const bool allow_server_credentials = query_context->getSettingsRef()[Setting::s3_allow_server_credentials_in_user_queries];
    const bool propagate_credentials = query_context->getSettingsRef()[Setting::object_storage_propagate_credentials_to_other_storages];
    const auto resolve_context
        = withCredentialsPolicy(Context::getGlobalContextInstance(), allow_server_credentials, propagate_credentials);

    auto check_write_granted = [&](const Iceberg::IcebergPathFromMetadata & path)
    {
        if (!isPathWriteGranted(
                persistent_components.table_location, path.serialize(), object_storage, query_context,
                persistent_components.path_resolver))
            throw Exception(
                ErrorCodes::ACCESS_DENIED,
                "Not enough privileges to drop the Iceberg table: `iceberg_delete_data_on_drop` deletes files "
                "outside the table directory, which requires the `WRITE` grant on them");
    };

    /// `resolve_context` has the grants of the global context, so each path is authorized for the dropping user before
    /// it is resolved or read. The catalog purges even the files that cannot be enumerated here, so their check must fail the `DROP`.
    const auto external_files = catalog_purges_files
        ? collectExternalFilesToDeleteOnDrop(resolve_context, /* include_deleted_entries */ true, check_write_granted)
        : tryCollectExternalFilesToDeleteOnDrop(resolve_context, check_write_granted);

    std::unordered_set<String> authorized;
    for (const auto & file : external_files)
        authorized.insert(file.path.serialize());

    std::lock_guard lock(external_files_drop_authorized_mutex);
    external_files_drop_authorized = std::move(authorized);
    external_files_drop_allow_server_credentials = allow_server_credentials;
    external_files_drop_propagate_credentials = propagate_credentials;
}

void IcebergMetadata::drop(ContextPtr context)
{
    if (!context->getSettingsRef()[Setting::iceberg_delete_data_on_drop].value)
        return;

    /// The table is already marked dropped; throwing would make `DatabaseCatalog` retry forever.
    if (persistent_components.table_root_was_derived)
    {
        LOG_WARNING(
            log,
            "Keeping the data of the Iceberg table at '{}': it is below the queried path '{}', which also covers "
            "other tables. Drop it while querying the table directory itself to delete the data.",
            persistent_components.path_resolver.getTableRoot(),
            persistent_components.table_path);
        return;
    }

    std::unordered_set<String> authorized;
    bool allow_server_credentials = false;
    bool propagate_credentials = false;
    {
        std::lock_guard lock(external_files_drop_authorized_mutex);
        authorized = external_files_drop_authorized;
        allow_server_credentials = external_files_drop_allow_server_credentials;
        propagate_credentials = external_files_drop_propagate_credentials;
    }

    /// The metadata may have changed since `checkCanBeDropped`, and `context` does not have the dropping user's grants,
    /// so a path outside the table directory is resolved and read only if `checkCanBeDropped` checked it.
    /// No grant allows such a path to the background context, so it tells the paths inside the table directory.
    const auto background_context = Context::getGlobalContextInstance()->getBackgroundContext();
    bool unauthorized_path = false;
    auto check_authorized = [&](const Iceberg::IcebergPathFromMetadata & path)
    {
        const auto & serialized_path = path.serialize();
        if (authorized.contains(serialized_path))
            return;
        unauthorized_path = true;
        if (!isPathReadGranted(
                persistent_components.table_location, serialized_path, object_storage, background_context,
                persistent_components.path_resolver))
            throw Exception(
                ErrorCodes::ACCESS_DENIED,
                "Deleting the file '{}' outside the table directory was not authorized by a `DROP` query in this server process",
                serialized_path);
        unauthorized_path = false;
    };

    /// Enumerate external files before deleting the metadata needed to rediscover them on retry.
    std::vector<Iceberg::ExternalFile> external_files;
    try
    {
        external_files = tryCollectExternalFilesToDeleteOnDrop(
            withCredentialsPolicy(context, allow_server_credentials, propagate_credentials), check_authorized);
    }
    catch (const Exception & e)
    {
        if (!unauthorized_path)
            throw;
        LOG_WARNING(
            log,
            "Keeping the files of the Iceberg table at '{}' that live outside its directory: {}. They have to be removed manually.",
            persistent_components.table_path,
            e.displayText());
    }

    /// Delete leaves first, one per request: a partial batch failure could delete the manifest needed for retry.
    std::reverse(external_files.begin(), external_files.end());
    for (const auto & file : external_files)
    {
        LOG_DEBUG(
            log, "Removing external file during drop: storage={}, key={}", file.storage->getDescription(), file.key);
        file.storage->removeObjectIfExists(StoredObject(file.key));
    }

    auto files = listFiles(*object_storage, persistent_components.table_path, "", "");
    StoredObjects base_objects;
    base_objects.reserve(files.size());
    for (const auto & file : files)
        base_objects.emplace_back(file);
    const auto base_description = object_storage->getDescription();
    for (const auto & object : base_objects)
        LOG_DEBUG(log, "Removing file during drop: storage={}, key={}", base_description, object.remote_path);
    object_storage->removeObjectsIfExist(base_objects);
}

ColumnMapperPtr IcebergMetadata::getColumnMapperForObject(ObjectInfoPtr object_info) const
{
    IcebergDataObjectInfo * iceberg_object_info = dynamic_cast<IcebergDataObjectInfo *>(object_info.get());
    if (!iceberg_object_info)
        return nullptr;
    chassert(object_info->getFileFormat().has_value());
    /// Only these readers resolve columns through a mapper: `Parquet` and `Avro` for the columns they read
    /// (and `Parquet` for its filters), `Vortex` for the filters it pushes into the scan, `ORC` for the columns
    /// it reads.
    const auto file_format = Poco::toLower(*object_info->getFileFormat());
    if (file_format != "parquet" && file_format != "avro" && file_format != "vortex" && file_format != "orc")
        return nullptr;

    auto column_mapper
        = persistent_components.schema_processor->getColumnMapperById(iceberg_object_info->info.underlying_format_read_schema_id);
    /// An identity partition value of the file, even NULL, takes precedence over `initial-default`. Another field with
    /// the dot-joined name of the partition source keeps its own default.
    if (column_mapper)
    {
        const Int32 schema_id = iceberg_object_info->info.underlying_format_read_schema_id;
        const auto & identity_partition_columns = iceberg_object_info->info.identity_partition_columns;
        for (const auto & column : identity_partition_columns)
            if (auto source_id = Iceberg::tryGetIdentityPartitionSourceId(column, *persistent_components.schema_processor, schema_id))
                column_mapper->removeIcebergInitialDefault(column.name, *source_id);
        /// A non-NULL value makes the structs it is in present in every row of the file, also if the file does not store them.
        Iceberg::addDefaultsOfStructsWithIdentityPartitionValues(
            *column_mapper, identity_partition_columns, *persistent_components.schema_processor, schema_id);
    }
    return column_mapper;
}

// (TODO): usage of this function is wrong and should be removed completely (it was done as a temporary workaround for a bug which occurred during supporting concurrent SELECTs).
ColumnMapperPtr IcebergMetadata::getColumnMapperForCurrentSchema(StorageMetadataPtr storage_metadata_snapshot, ContextPtr context) const
{
    if (const auto format = Poco::toLower(write_format); format != "parquet" && format != "vortex")
        return nullptr;
    return getCurrentSchemaColumnMapperForFilters(storage_metadata_snapshot, context);
}

ColumnMapperPtr IcebergMetadata::getCurrentSchemaColumnMapperForFilters(StorageMetadataPtr storage_metadata_snapshot, ContextPtr context) const
{
    auto iceberg_table_state = extractIcebergSnapshotIdFromMetadataObject(storage_metadata_snapshot);
    // This is a temporary cludge for cluster functions because now the state on replicas is not synchronized with the primary state on the coordinator
    if (!iceberg_table_state)
    {
        auto [actual_data_snapshot, actual_table_state_snapshot] = getRelevantState(context);
        iceberg_table_state = std::make_shared<TableStateSnapshot>(actual_table_state_snapshot);
    }
    auto mapper = persistent_components.schema_processor->getColumnMapperById(iceberg_table_state->schema_id);
    if (mapper)
        mapper->setIcebergNameMapping(getNameMappingOfMetadataFile(iceberg_table_state->metadata_file_path, context));
    return mapper;
}

IcebergNameMappingPtr IcebergMetadata::getNameMappingOfMetadataFile(const String & metadata_file_path, ContextPtr local_context) const
{
    {
        std::lock_guard lock(last_name_mapping_mutex);
        if (last_name_mapping && last_name_mapping->first == metadata_file_path)
            return last_name_mapping->second;
    }

    auto name_mapping = Iceberg::getNameMapping(getMetadataJSONObject(
        metadata_file_path,
        object_storage,
        persistent_components.metadata_cache,
        local_context,
        log,
        persistent_components.table_uuid));
    std::lock_guard lock(last_name_mapping_mutex);
    last_name_mapping.emplace(metadata_file_path, name_mapping);
    return name_mapping;
}

KeyDescription IcebergMetadata::getSortingKey(ContextPtr local_context, const TableStateSnapshot & actual_table_state_snapshot) const
{
    auto metadata_object = getMetadataJSONObject(
        actual_table_state_snapshot.metadata_file_path,
        object_storage,
        persistent_components.metadata_cache,
        local_context,
        log,
        persistent_components.table_uuid);

    if (!metadata_object->has(f_sort_orders) && metadata_object->getValue<Int32>(f_format_version) == 1)
        return {};

    auto [schema, current_schema_id] = parseCurrentTableSchema(metadata_object);
    auto result = getSortingKeyDescriptionFromMetadata(metadata_object, *persistent_components.schema_processor->getClickHouseTableSchemaById(current_schema_id), local_context);
    auto sort_order_id = metadata_object->getValue<Int64>(f_default_sort_order_id);
    result.sort_order_id = sort_order_id;
    return result;
}

DataLakeMetadataPtr IcebergMetadata::createWithDeserialization(
    const ObjectStoragePtr & object_storage,
    const StorageObjectStorageConfigurationWeakPtr & configuration,
    const ContextPtr & local_context,
    ReadBuffer & in)
{
    auto log = getLogger("IcebergMetadata");
    Int32 format_version = 0;
    String table_location;
    readVarInt(format_version, in);
    readStringBinary(table_location, in);
    Int32 metadata_compression_method_val = 0;
    readVarInt(metadata_compression_method_val, in);
    auto metadata_compression_method = static_cast<CompressionMethod>(metadata_compression_method_val);
    IcebergMetadataFilesCachePtr cache_ptr = nullptr;
    if (local_context->getSettingsRef()[Setting::use_iceberg_metadata_files_cache])
        cache_ptr = local_context->getIcebergMetadataFilesCache();
    else
        LOG_TRACE(
            log, "Not using in-memory cache for iceberg metadata files, because the setting use_iceberg_metadata_files_cache is false.");
    auto configuration_ptr = configuration.lock();
    if (!configuration_ptr)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Trying to create Iceberg table, but storage configuration is expired");
    auto [standard_persistent_components, latest_metadata]
        = initializePersistentTableComponents(object_storage, configuration_ptr, cache_ptr, local_context, log);
    auto schema_processor = standard_persistent_components.schema_processor;
    auto deserialized_persistent_components = Iceberg::PersistentTableComponents{
        .schema_processor = schema_processor,
        .metadata_cache = standard_persistent_components.metadata_cache,
        .format_version = format_version,
        .table_location = table_location,
        .metadata_compression_method = metadata_compression_method,
        .table_path = standard_persistent_components.table_path,
        .table_uuid = standard_persistent_components.table_uuid,
        .path_resolver = IcebergPathResolver(
            table_location,
            standard_persistent_components.table_path,
            Iceberg::BlobStorageDescription::fromConfiguration(*configuration_ptr)),
        /// Consistent with the resolver above, which is rooted at `table_path` itself.
        .table_root_was_derived = false};
    auto metadata = std::make_unique<IcebergMetadata>(object_storage, configuration.lock(), std::move(deserialized_persistent_components), local_context, latest_metadata);
    return metadata;
}

}

#endif
