#include <DataTypes/DataTypeNullable.h>
#include "config.h"

#if USE_PARQUET && USE_DELTA_KERNEL_RS
#include <Storages/ObjectStorage/DataLakes/DeltaLakeMetadataDeltaKernel.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <Storages/ObjectStorage/DataLakes/DeltaLake/TableSnapshot.h>
#include <Storages/ObjectStorage/DataLakes/DeltaLake/TableChanges.h>
#include <Storages/ObjectStorage/DataLakes/DeltaLake/NativeTableChanges.h>
#include <Storages/ObjectStorage/DataLakes/DeltaLake/NativeTableSnapshot.h>
#include <Storages/ObjectStorage/DataLakes/DeltaLake/KernelUtils.h>
#include <Storages/ObjectStorage/DataLakes/DeltaLake/DeltaLakeSink.h>
#include <Storages/ObjectStorage/DataLakes/DeltaLake/DeltaLakePartitionedSink.h>
#include <Storages/ObjectStorage/DataLakes/DeltaLake/WriteTransaction.h>
#include <Storages/ObjectStorage/DataLakes/DeltaLake/TableStatisticsNdv.h>
#include <Storages/ObjectStorage/DataLakes/DeltaLake/KernelHelper.h>
#include <Storages/ObjectStorage/DataLakes/DeltaLake/DeltaLakeCatalogRegistration.h>
#include <Storages/ObjectStorage/DataLakes/Common/Common.h>
#include <Storages/ColumnsDescription.h>
#include <Storages/VirtualColumnUtils.h>
#include <Databases/DataLake/ICatalog.h>
#include <Storages/ObjectStorage/StorageObjectStorageSource.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/transformTypesRecursively.h>
#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>
#include <Interpreters/Context.h>
#include <Core/Settings.h>
#include <Common/logger_useful.h>
#include <fmt/ranges.h>
#include <Common/assert_cast.h>
#include <Common/FailPoint.h>
#include <Storages/ObjectStorage/Utils.h>
#include <Interpreters/DeltaMetadataLog.h>
#include <Formats/FormatFilterInfo.h>
#include <boost/algorithm/string/predicate.hpp>

namespace CurrentMetrics
{
    extern const Metric DeltaLakeSnapshotCacheSizeElements;
};

namespace DB
{

namespace ErrorCodes
{
    extern const int SUPPORT_IS_DISABLED;
    extern const int BAD_ARGUMENTS;
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
    extern const int TIMEOUT_EXCEEDED;
    extern const int QUERY_WAS_CANCELLED;
    extern const int CANNOT_SCHEDULE_TASK;
    extern const int ILLEGAL_COLUMN;
    extern const int DELTA_KERNEL_ERROR;
    extern const int INCORRECT_DATA;
}

namespace FailPoints
{
    extern const char delta_lake_metadata_iterate_pause[];
    extern const char delta_lake_create_table_pause[];
}

namespace Setting
{
    extern const SettingsBool enable_delta_lake_native_metadata_reader;
    extern const SettingsBool delta_lake_log_metadata;
    extern const SettingsBool allow_delta_lake_writes;
    extern const SettingsBool allow_delta_lake_create_table;
    extern const SettingsBool delta_lake_reload_schema_for_consistency;
    extern const SettingsInt64 delta_lake_snapshot_start_version;
    extern const SettingsInt64 delta_lake_snapshot_end_version;
    extern const SettingsInt64 delta_lake_snapshot_version;
}

void tracingCallback(struct ::Event event);
void tracingCallback(struct ::Event event)
{
    /// Do not pollute logs with very long messages
    if (event.message.len > 200)
        return;

    const auto message = fmt::format(
        "Message: {}, code line: {}:{}, target: {}",
        std::string_view(event.message.ptr, event.message.len),
        DeltaLake::KernelUtils::fromDeltaString(event.file),
        event.line,
        DeltaLake::KernelUtils::fromDeltaString(event.target));

    auto log = getLogger("DeltaKernelTracing");
    if (event.level == ::Level::ERROR)
    {
        LOG_ERROR(log, "{}", message);
    }
    else if (event.level == ::Level::WARN)
    {
        LOG_WARNING(log, "{}", message);
    }
    else if (event.level == ::Level::INFO)
    {
        LOG_INFO(log, "{}", message);
    }
    else if (event.level == ::Level::DEBUG)
    {
        LOG_DEBUG(log, "{}", message);
    }
    else if (event.level == ::Level::TRACE)
    {
        LOG_TRACE(log, "{}", message);
    }
}

static constexpr auto deltalake_metadata_directory = "_delta_log";
static constexpr auto metadata_file_suffix = ".json";

namespace
{

std::optional<size_t> extractDeltaLakeSnapshotVersionFromMetadata(StorageMetadataPtr storage_metadata)
{
    if (!storage_metadata || !storage_metadata->datalake_table_state.has_value())
        return std::nullopt;

    if (!std::holds_alternative<DeltaLake::TableStateSnapshot>(storage_metadata->datalake_table_state.value()))
        return std::nullopt;

    const auto & state = std::get<DeltaLake::TableStateSnapshot>(storage_metadata->datalake_table_state.value());
    return state.version;
}

}

DeltaLakeMetadataDeltaKernel::DeltaLakeMetadataDeltaKernel(
    ObjectStoragePtr object_storage_,
    StorageObjectStorageConfigurationWeakPtr configuration_)
    : log(getLogger("DeltaLakeMetadata"))
    , kernel_helper(DB::getKernelHelper(configuration_.lock(), object_storage_))
    , object_storage(object_storage_)
    , format_name(configuration_.lock()->format)
    /// TODO: Supports size limit, not just elements limit.
    /// TODO: Support weight function (by default weight = 1 for all elements).
    /// TODO: Add a setting for cache size.
    ///       At the moment leave it as a small value (10),
    ///       because in most cases users only use latest snapshot version.
    , snapshots(
        CurrentMetrics::end(),
        CurrentMetrics::DeltaLakeSnapshotCacheSizeElements,
        /* max_size_in_bytes */10,
        /* max_count */10)
    , native_snapshots(
        CurrentMetrics::end(),
        CurrentMetrics::DeltaLakeSnapshotCacheSizeElements,
        /* max_size_in_bytes */10,
        /* max_count */10)
{
}


static std::optional<DeltaLakeMetadataDeltaKernel::SnapshotVersion>
getSnapshotVersion(const Settings & settings)
{
    const auto & value = settings[Setting::delta_lake_snapshot_version].value;
    if (value >= 0)
        return static_cast<UInt64>(value);

    if (value == DeltaLake::TableSnapshot::LATEST_SNAPSHOT_VERSION)
        return std::nullopt;

    throw Exception(
        ErrorCodes::BAD_ARGUMENTS,
        "Incorrect delta_lake_snapshot_version setting value: {}. "
        "Expected value >= -1 "
        "(-1 is latest snapshot version, value >= 0 is a specific snapshot version)",
        value);
}

DeltaLakeMetadataDeltaKernel::LatestSnapshot DeltaLakeMetadataDeltaKernel::resolveLatestSnapshot() const
{
    DeltaLake::TableSnapshotPtr snapshot;
    UInt64 resolution = 0;
    {
        std::lock_guard lock(snapshots_mutex);
        /// Concurrent callers share one in-flight build. A latest-version load is never retried on
        /// the same object, so an abandoned one is replaced.
        if (!latest_snapshot_in_flight || latest_snapshot_in_flight->snapshot->isAbandonedWithoutWaiters())
        {
            ++latest_resolutions_started;
            latest_snapshot_in_flight = LatestSnapshotInFlight{
                /// Constructor itself is lightweight.
                .snapshot = std::make_shared<DeltaLake::TableSnapshot>(
                    /* version */std::nullopt,
                    kernel_helper,
                    object_storage,
                    log),
                .resolution = latest_resolutions_started,
                .users = 0};
        }
        ++latest_snapshot_in_flight->users;
        snapshot = latest_snapshot_in_flight->snapshot;
        resolution = latest_snapshot_in_flight->resolution;
    }

    /// May block on object storage, so not under `snapshots_mutex`.
    SnapshotVersion version = 0;
    std::string table_id;
    try
    {
        auto version_and_table_id = snapshot->getVersionAndTableId();
        version = version_and_table_id.version;
        table_id = std::move(version_and_table_id.table_id);
    }
    catch (...)
    {
        /// Keep the object for the callers still waiting on it; drop the entry with the last one.
        std::lock_guard lock(snapshots_mutex);
        if (latest_snapshot_in_flight && latest_snapshot_in_flight->snapshot == snapshot)
        {
            --latest_snapshot_in_flight->users;
            if (latest_snapshot_in_flight->users == 0)
                latest_snapshot_in_flight.reset();
        }
        throw;
    }

    std::lock_guard lock(snapshots_mutex);
    if (latest_snapshot_in_flight && latest_snapshot_in_flight->snapshot == snapshot)
        latest_snapshot_in_flight.reset();

    /// A resolution which started before the published one is older, so it must not move "latest"
    /// back; its caller still gets the snapshot it loaded, which is not cached.
    if (resolution < latest_published_resolution)
        return LatestSnapshot{.snapshot = snapshot, .version = version, .created = true};

    /// A newer resolution which finds another table identity, or a lower version, means the table was
    /// replaced at this location: the cached versions belong to the old table. The identity check is
    /// needed because the version counter of the new table restarts and may repeat a cached version.
    /// Before the first publication the identity of the cached versions (loaded by time-travel queries) is unknown,
    /// so they may belong to a table which was replaced since; they are dropped as well.
    if (!latest_table_id.has_value() || *latest_table_id != table_id
        || (latest_snapshot_version.has_value() && version < latest_snapshot_version.value()))
        snapshots.clear();
    latest_snapshot_version = version;
    latest_table_id = std::move(table_id);
    latest_published_resolution = resolution;

    /// Keep an initialized cached entry; replace only one which never got a state (e.g. a stuck load).
    auto [cached, created] = snapshots.getOrSet(version, [&]() { return snapshot; });
    if (!created && cached != snapshot && !cached->isInitialized())
    {
        snapshots.set(version, snapshot);
        cached = snapshot;
        created = true;
    }
    return LatestSnapshot{.snapshot = cached, .version = version, .created = created};
}

/// The version range of the change data feed, if the settings request it. A range without an end version ends at
/// `snapshot_version` if it is known, so that the change data feed and the schema are read at the same version.
static std::optional<DeltaLake::TableChangesVersionRange> getChangeDataFeedVersionRange(
    const Settings & settings, std::optional<DeltaLakeMetadataDeltaKernel::SnapshotVersion> snapshot_version)
{
    const auto start_version = settings[Setting::delta_lake_snapshot_start_version].value;
    if (start_version == DeltaLake::TableSnapshot::LATEST_SNAPSHOT_VERSION)
        return std::nullopt;

    auto version_range = DeltaLake::TableChanges::getVersionRange(start_version, settings[Setting::delta_lake_snapshot_end_version].value);
    if (!version_range.second.has_value())
        version_range.second = snapshot_version;
    return version_range;
}

DeltaLake::ITableSnapshotPtr
DeltaLakeMetadataDeltaKernel::getTableSnapshot(std::optional<SnapshotVersion> version, const ContextPtr & context) const
{
    if (context->getSettingsRef()[Setting::enable_delta_lake_native_metadata_reader])
        return getTableSnapshotImpl(version, context);
    return getTableSnapshotImpl(version, /* context */ nullptr);
}

DeltaLake::ITableSnapshotPtr DeltaLakeMetadataDeltaKernel::getKernelTableSnapshot(std::optional<SnapshotVersion> version) const
{
    return getTableSnapshotImpl(version, /* context */ nullptr);
}

std::shared_ptr<DeltaLake::NativeTableSnapshot>
DeltaLakeMetadataDeltaKernel::getNativeTableSnapshot(std::optional<SnapshotVersion> version, const ContextPtr & context) const
{
    return std::static_pointer_cast<DeltaLake::NativeTableSnapshot>(getTableSnapshotImpl(version, context));
}

DeltaLake::ITableSnapshotPtr
DeltaLakeMetadataDeltaKernel::getTableSnapshotImpl(std::optional<SnapshotVersion> version, const ContextPtr & context) const
{
    const bool is_native = context != nullptr;

    DeltaLake::ITableSnapshotPtr snapshot;
    bool created = true;
    std::optional<SnapshotVersion> result_snapshot_version;
    {
        std::lock_guard lock(snapshots_mutex);

        /// Fallback to latest_snapshot_version.
        /// In case we needed a newer version - update() must
        /// have been called to reload latest_snapshot_version.
        result_snapshot_version = version.has_value() ? version : latest_snapshot_version;

        if (is_native)
        {
            /// The native snapshot reads the protocol and the metadata of the table in its constructor.
            auto snapshot_creator = [&]() -> DeltaLake::ITableSnapshotPtr
            {
                return std::make_shared<DeltaLake::NativeTableSnapshot>(
                    result_snapshot_version,
                    kernel_helper,
                    object_storage,
                    context,
                    log);
            };

            if (result_snapshot_version.has_value())
            {
                std::tie(snapshot, created) = native_snapshots.getOrSet(result_snapshot_version.value(), std::move(snapshot_creator));
            }
            else
            {
                snapshot = snapshot_creator();
                result_snapshot_version = snapshot->getVersion();
                latest_snapshot_version = result_snapshot_version;
                native_snapshots.set(result_snapshot_version.value(), snapshot);
            }
        }
        else if (result_snapshot_version.has_value())
        {
            std::tie(snapshot, created) = snapshots.getOrSet(
                result_snapshot_version.value(),
                [&]()
                {
                    /// Constructor itself is lightweight.
                    return std::make_shared<DeltaLake::TableSnapshot>(
                        result_snapshot_version,
                        kernel_helper,
                        object_storage,
                        log);
                });
        }
    }

    /// The latest version of the delta-kernel-rs snapshot is resolved outside `snapshots_mutex`.
    if (!result_snapshot_version.has_value())
    {
        auto latest = resolveLatestSnapshot();
        snapshot = latest.snapshot;
        result_snapshot_version = latest.version;
        created = latest.created;
    }

    LOG_TEST(
        log, "Using snapshot version: {}, latest loaded snapshot version: {}, reused cached snapshot: {}, native: {}",
        result_snapshot_version.value(), latestSnapshotVersionToStr(), !created, is_native);

    return snapshot;
}

bool DeltaLakeMetadataDeltaKernel::operator ==(const IDataLakeMetadata & metadata) const
{
    const auto & delta_lake_metadata = dynamic_cast<const DeltaLakeMetadataDeltaKernel &>(metadata);
    return getKernelTableSnapshot()->getVersion() == delta_lake_metadata.getKernelTableSnapshot()->getVersion();
}

std::optional<size_t> DeltaLakeMetadataDeltaKernel::totalRows(ContextPtr context, const std::optional<DataLakeTableStateSnapshot> &) const
{
    const auto & settings = context->getSettingsRef();
    if (auto start_version = settings[Setting::delta_lake_snapshot_start_version].value;
        start_version != DeltaLake::TableSnapshot::LATEST_SNAPSHOT_VERSION)
    {
        /// TODO: Support total rows/bytes for CDF.
        return std::nullopt;
    }

    auto snapshot_version = getSnapshotVersion(settings);
    try
    {
        checkSessionMayUseServerIdentityIgnoringSharedFlag(*object_storage, context);
        DeltaLake::SnapshotLoadContextScope snapshot_load_context_scope(context);
        return getTableSnapshot(snapshot_version, context)->getTotalRows(context);
    }
    catch (const Exception & e)
    {
        /// Not "statistics unavailable": swallowed, the query would wait through a second load.
        if (e.code() == ErrorCodes::TIMEOUT_EXCEEDED || e.code() == ErrorCodes::QUERY_WAS_CANCELLED
            || e.code() == ErrorCodes::CANNOT_SCHEDULE_TASK)
            throw;
        DB::tryLogCurrentException(
            log, "Failed to get total rows for Delta Lake table at location " + kernel_helper->getTableLocation());
        return std::nullopt;
    }
    catch (...)
    {
        DB::tryLogCurrentException(
            log, "Failed to get total rows for Delta Lake table at location " + kernel_helper->getTableLocation());
        return std::nullopt;
    }
}

std::optional<size_t> DeltaLakeMetadataDeltaKernel::totalBytes(ContextPtr context) const
{
    const auto & settings = context->getSettingsRef();
    if (auto start_version = settings[Setting::delta_lake_snapshot_start_version].value;
        start_version != DeltaLake::TableSnapshot::LATEST_SNAPSHOT_VERSION)
    {
        /// TODO: Support total rows/bytes for CDF.
        return std::nullopt;
    }

    auto snapshot_version = getSnapshotVersion(settings);
    try
    {
        checkSessionMayUseServerIdentityIgnoringSharedFlag(*object_storage, context);
        DeltaLake::SnapshotLoadContextScope snapshot_load_context_scope(context);
        return getTableSnapshot(snapshot_version, context)->getTotalBytes(context);
    }
    catch (const Exception & e)
    {
        /// Not "statistics unavailable": swallowed, the query would wait through a second load.
        if (e.code() == ErrorCodes::TIMEOUT_EXCEEDED || e.code() == ErrorCodes::QUERY_WAS_CANCELLED
            || e.code() == ErrorCodes::CANNOT_SCHEDULE_TASK)
            throw;
        DB::tryLogCurrentException(
            log, "Failed to get total bytes for Delta Lake table at location " + kernel_helper->getTableLocation());
        return std::nullopt;
    }
    catch (...)
    {
        DB::tryLogCurrentException(
            log, "Failed to get total bytes for Delta Lake table at location " + kernel_helper->getTableLocation());
        return std::nullopt;
    }
}

void DeltaLakeMetadataDeltaKernel::update(const ContextPtr & context)
{
    /// The kernel takes the server's identity from the shared connection parameters, whose restriction flag concurrent
    /// sessions overwrite, so every entrypoint checks the session itself.
    checkSessionMayUseServerIdentityIgnoringSharedFlag(*object_storage, context);
    DeltaLake::SnapshotLoadContextScope snapshot_load_context_scope(context);
    const auto snapshot_version = getSnapshotVersion(context->getSettingsRef());
    if (!snapshot_version.has_value())
    {
        if (context->getSettingsRef()[Setting::enable_delta_lake_native_metadata_reader])
        {
            std::lock_guard lock(snapshots_mutex);
            /// The files of the log are listed to find the latest version. If the table has not changed,
            /// the snapshot of the version is already loaded, and nothing more is read.
            auto segment = DeltaLake::LogSegment::build(*object_storage, kernel_helper->getDataPath(), /* version */ std::nullopt, log);
            const auto version = segment.version;
            native_snapshots.getOrSet(version, [&]() -> DeltaLake::ITableSnapshotPtr
            {
                return std::make_shared<DeltaLake::NativeTableSnapshot>(std::move(segment), kernel_helper, object_storage, context, log);
            });

            /// Not `latestSnapshotVersionToStr`, which takes `snapshots_mutex`.
            LOG_TEST(
                log, "Updating latest snapshot version from {} to {}",
                latest_snapshot_version.has_value() ? toString(latest_snapshot_version.value()) : "Unknown", version);
            latest_snapshot_version = version;
            return;
        }

        const auto latest = resolveLatestSnapshot();
        LOG_TEST(
            log, "Updated latest snapshot version: resolved {}, published {}",
            latest.version, latestSnapshotVersionToStr());
    }
}

DeltaLake::ITableChangesPtr DeltaLakeMetadataDeltaKernel::getTableChanges(
    const DeltaLake::TableChangesVersionRange & version_range, const ContextPtr & context) const
{
    if (context->getSettingsRef()[Setting::enable_delta_lake_native_metadata_reader])
    {
        return std::make_shared<DeltaLake::NativeTableChanges>(
            getNativeTableSnapshot(version_range.first, context),
            getNativeTableSnapshot(version_range.second, context),
            kernel_helper,
            object_storage,
            log);
    }
    return std::make_shared<DeltaLake::TableChanges>(version_range, kernel_helper);
}

std::optional<DataLakeTableStateSnapshot> DeltaLakeMetadataDeltaKernel::getTableStateSnapshot(ContextPtr context) const
{
    checkSessionMayUseServerIdentityIgnoringSharedFlag(*object_storage, context);
    DeltaLake::SnapshotLoadContextScope snapshot_load_context_scope(context);
    const auto snapshot_version = getSnapshotVersion(context->getSettingsRef());
    auto snapshot = getTableSnapshot(snapshot_version, context);

    DeltaLake::TableStateSnapshot state;
    state.version = snapshot->getVersion();
    return DataLakeTableStateSnapshot{state};
}

std::unique_ptr<StorageInMemoryMetadata> DeltaLakeMetadataDeltaKernel::buildStorageMetadataFromState(
    const DataLakeTableStateSnapshot & state, ContextPtr context) const
{
    checkSessionMayUseServerIdentityIgnoringSharedFlag(*object_storage, context);
    DeltaLake::SnapshotLoadContextScope snapshot_load_context_scope(context);
    chassert(std::holds_alternative<DeltaLake::TableStateSnapshot>(state));
    const auto & delta_state = std::get<DeltaLake::TableStateSnapshot>(state);
    const auto snapshot_version = static_cast<SnapshotVersion>(delta_state.version);

    auto result = std::make_unique<StorageInMemoryMetadata>();
    /// The change data feed has its own columns (`_change_type`, ...), as in `getTableSchema`.
    if (auto version_range = getChangeDataFeedVersionRange(context->getSettingsRef(), snapshot_version))
        result->setColumns(ColumnsDescription{getTableChanges(*version_range, context)->getSchema()});
    else
        result->setColumns(ColumnsDescription{getTableSnapshot(snapshot_version, context)->getTableSchema()});
    result->setDataLakeTableState(state);
    return result;
}

bool DeltaLakeMetadataDeltaKernel::shouldReloadSchemaForConsistency(ContextPtr context) const
{
    return context->getSettingsRef()[Setting::delta_lake_reload_schema_for_consistency];
}

ObjectIterator DeltaLakeMetadataDeltaKernel::iterate(
    const ActionsDAG * filter_dag,
    FileProgressCallback callback,
    size_t list_batch_size,
    StorageMetadataPtr storage_metadata_snapshot,
    ContextPtr context) const
{
    checkSessionMayUseServerIdentityIgnoringSharedFlag(*object_storage, context);
    DeltaLake::SnapshotLoadContextScope snapshot_load_context_scope(context);
    logMetadataFiles(context);

    FailPointInjection::pauseFailPoint(FailPoints::delta_lake_metadata_iterate_pause);

    /// Use the snapshot version from the storage metadata snapshot if available.
    /// This ensures we use the same version that was captured when the storage snapshot was created,
    /// preventing logical races where the table is updated between snapshot creation and iteration.
    std::optional<SnapshotVersion> snapshot_version;
    if (auto version_from_metadata = extractDeltaLakeSnapshotVersionFromMetadata(storage_metadata_snapshot))
    {
        snapshot_version = static_cast<SnapshotVersion>(*version_from_metadata);
        LOG_TEST(log, "Using snapshot version {} from storage metadata snapshot", snapshot_version.value());
    }
    else
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR, "No version found in table state snapshot");
    }

    /// The change data feed (`delta_lake_snapshot_start_version`): delta-kernel-rs lists the data files with the changes,
    /// which are read like the data files of a snapshot. The column mapping is that of the last version of the range.
    if (auto version_range = getChangeDataFeedVersionRange(context->getSettingsRef(), snapshot_version))
    {
        /// A copy: the snapshot can be evicted from the cache of snapshots while the files are listed.
        const auto physical_names_map = getTableSnapshot(version_range->second, context)->getPhysicalNamesMap();
        return getTableChanges(*version_range, context)->iterate(filter_dag, physical_names_map, callback, context);
    }

    return getTableSnapshot(snapshot_version, context)->iterate(filter_dag, callback, list_batch_size, context);
}

NamesAndTypesList DeltaLakeMetadataDeltaKernel::getTableSchema(ContextPtr local_context) const
{
    checkSessionMayUseServerIdentityIgnoringSharedFlag(*object_storage, local_context);
    DeltaLake::SnapshotLoadContextScope snapshot_load_context_scope(local_context);
    const auto & settings = local_context->getSettingsRef();
    const auto snapshot_version = getSnapshotVersion(settings);
    /// A range without an end version ends at the version pinned by `delta_lake_snapshot_version`, as it does when
    /// the files are listed: the kernel rejects a range whose first and last versions have different schemas, so the
    /// range must not extend to a later commit which changes the schema.
    if (auto version_range = getChangeDataFeedVersionRange(settings, snapshot_version))
        return getTableChanges(*version_range, local_context)->getSchema();

    return getTableSnapshot(snapshot_version, local_context)->getTableSchema();
}

void DeltaLakeMetadataDeltaKernel::modifyFormatSettings(FormatSettings & format_settings, const Context &) const
{
    /// There can be missing columns because of ALTER ADD/DROP COLUMN.
    /// So to support reading from such tables it is enough to turn on this setting.
    format_settings.parquet.allow_missing_columns = true;
}

/// Returns non virtual column names, and virtual columns names and types.
static std::pair<Names, NamesAndTypesList> splitVirtualColumns(
    const Names & columns,
    const VirtualColumnsDescription & virtual_columns_description)
{
    Names non_virtual_columns;
    NamesAndTypesList virtual_columns;
    for (const auto & column_name : columns)
    {
        if (auto virtual_column = virtual_columns_description.tryGet(column_name, VirtualsKind::All, VirtualsMaterializationPlace::Reader))
            virtual_columns.emplace_back(std::move(*virtual_column));
        else
            non_virtual_columns.push_back(column_name);
    }
    return {non_virtual_columns, virtual_columns};
}

/// Finds the field named by `name` (field names joined with dots) among `names`, `types` and the tuple elements below them,
/// and returns its logical path. With dotted names several fields can match: the first one in schema order wins.
static std::optional<String> findLogicalPath(
    const Names & names, const DataTypes & types, std::string_view name, const String & parent_logical_path)
{
    for (size_t i = 0; i < names.size(); ++i)
    {
        if (!name.starts_with(names[i]))
            continue;

        auto logical_path = DeltaLake::appendToLogicalPath(parent_logical_path, names[i]);
        if (name.size() == names[i].size())
            return logical_path;

        const auto * tuple_type = typeid_cast<const DataTypeTuple *>(types[i].get());
        if (tuple_type && name[names[i].size()] == '.')
        {
            if (auto found = findLogicalPath(
                    tuple_type->getElementNames(), tuple_type->getElements(), name.substr(names[i].size() + 1), logical_path))
                return found;
        }
    }
    return {};
}

/// Returns the key of `physical_names_map` for a name in storage: a table column, or a tuple element of one named by joining
/// element names with dots. A table column is that column even if a nested field has the same joined name. A tuple element
/// is looked up in the type of its table column, whose field order can differ from the Delta schema when the schema is declared.
static String getLogicalPath(
    const String & name_in_storage,
    const ColumnsDescription & table_columns,
    const NamesAndTypesList & delta_schema,
    const NameToNameMap & physical_names_map)
{
    if (physical_names_map.empty())
        return name_in_storage;

    auto column_path = DeltaLake::appendToLogicalPath({}, name_in_storage);
    if (table_columns.has(name_in_storage) && physical_names_map.contains(column_path))
        return column_path;

    if (auto column = table_columns.tryGetColumnOrSubcolumn(GetColumnsOptions::AllPhysical, name_in_storage); column && column->isSubcolumn())
    {
        if (const auto * tuple_type = typeid_cast<const DataTypeTuple *>(column->getTypeInStorage().get()))
        {
            auto parent_logical_path = getLogicalPath(column->getNameInStorage(), table_columns, delta_schema, physical_names_map);
            if (auto found = findLogicalPath(
                    tuple_type->getElementNames(), tuple_type->getElements(), column->getSubcolumnName(), parent_logical_path))
                return *found;
        }
    }

    return findLogicalPath(delta_schema.getNames(), delta_schema.getTypes(), name_in_storage, {}).value_or(name_in_storage);
}

static bool isSameSubstream(const ISerialization::Substream & lhs, const ISerialization::Substream & rhs)
{
    return lhs.type == rhs.type && lhs.name_of_substream == rhs.name_of_substream
        && lhs.variant_element_name == rhs.variant_element_name
        && lhs.object_path_name == rhs.object_path_name && lhs.bucket == rhs.bucket;
}

static std::vector<ISerialization::SubstreamPath> getStaticStreams(const DataTypePtr & type)
{
    std::vector<ISerialization::SubstreamPath> streams;
    ISerialization::EnumerateStreamsSettings settings;
    settings.position_independent_encoding = false;
    settings.enumerate_dynamic_streams = false;
    settings.enumerate_virtual_streams = true;
    auto data = ISerialization::SubstreamData(type->getDefaultSerialization()).withType(type);
    data.serialization->enumerateStreams(settings, [&](const ISerialization::SubstreamPath & path) { streams.push_back(path); }, data);
    return streams;
}

/// Returns the name in `physical_type` of the subcolumn `subcolumn_name` of `type`. The types differ only in tuple element
/// names, so they have the same static streams in the same order and the subcolumn has the same path in both.
static String getPhysicalSubcolumnName(const DataTypePtr & type, const DataTypePtr & physical_type, const String & subcolumn_name)
{
    if (type->equals(*physical_type))
        return subcolumn_name;

    auto subcolumn = type->tryGetSubcolumnInfo(subcolumn_name);
    if (!subcolumn)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "There is no subcolumn {} in type {}", subcolumn_name, type->getName());

    const auto streams = getStaticStreams(type);
    const auto physical_streams = getStaticStreams(physical_type);
    if (streams.size() != physical_streams.size())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Types {} and {} have different streams", type->getName(), physical_type->getName());

    /// A dynamic subcolumn is a static one followed by a path inside its data, which is the same in both types.
    const auto & path = subcolumn->substreams_path;
    for (size_t len = path.size(); len > 0; --len)
    {
        for (size_t i = 0; i < streams.size(); ++i)
        {
            if (streams[i].size() < len || !ISerialization::hasSubcolumnForPath(streams[i], len)
                || !std::equal(path.begin(), path.begin() + len, streams[i].begin(), isSameSubstream))
                continue;

            auto name = ISerialization::getSubcolumnNameForStream(streams[i], len);
            auto physical_name = ISerialization::getSubcolumnNameForStream(physical_streams[i], len);
            if (len == path.size())
                return physical_name;
            if (subcolumn_name.starts_with(name + "."))
                return physical_name + subcolumn_name.substr(name.size());
        }
    }

    throw Exception(
        ErrorCodes::LOGICAL_ERROR, "Cannot find subcolumn {} of type {} in type {}", subcolumn_name, type->getName(), physical_type->getName());
}

/// A requested subcolumn can come as an ordinary column named by its full name. If the name is not a struct field with
/// a logical path in `physical_names_map`, e.g. a field of a struct inside an array or a map (`array_of_structs.field`),
/// returns it as a subcolumn of its table column, so that its physical name is derived from the physical type.
static NameAndTypePair resolveSubcolumn(
    const NameAndTypePair & column,
    const ColumnsDescription & table_columns,
    const NamesAndTypesList & delta_schema,
    const NameToNameMap & physical_names_map)
{
    if (column.isSubcolumn() || physical_names_map.empty()
        || physical_names_map.contains(getLogicalPath(column.name, table_columns, delta_schema, physical_names_map)))
        return column;

    auto found = table_columns.tryGetColumnOrSubcolumn(GetColumnsOptions::AllPhysical, column.name);
    if (!found || !found->isSubcolumn())
        return column;

    return NameAndTypePair(found->getNameInStorage(), found->getSubcolumnName(), found->getTypeInStorage(), column.type);
}

/// Returns physical column and whether it is readable from data file.
/// We do not change given column actual type,
/// but can only change names inside the type (in case of Tuple).
static std::pair<NameAndTypePair, bool> getPhysicalNameAndType(
    const NameAndTypePair & requested_column,
    const NamesAndTypesList & read_schema,
    const NameToNameMap & physical_names_map,
    const ColumnsDescription & table_columns,
    const NamesAndTypesList & delta_schema,
    LoggerPtr log)
{
    const auto column = resolveSubcolumn(requested_column, table_columns, delta_schema, physical_names_map);
    const auto logical_path = getLogicalPath(column.getNameInStorage(), table_columns, delta_schema, physical_names_map);
    auto physical_name_in_storage = DeltaLake::getPhysicalName(logical_path, physical_names_map);
    auto physical_type_in_storage = DeltaLake::replaceTypeNamesToPhysicalRecursively(column.getTypeInStorage(), logical_path, physical_name_in_storage, physical_names_map);

    /// Take column from read_schema, but only use it to check if column is readable,
    /// because read_schema_column.type can be different from physical_type_in_storage,
    /// because column.type is what user specified in CREATE TABLE query,
    /// and the second is what we parsed ourselves from delta-lake metadata.
    /// E.g. we abive by manually specified schema if it exists.
    auto read_schema_column = read_schema.tryGetByName(physical_name_in_storage);

    LOG_TEST(
        log, "Name: {}, name in storage: {}, subcolumn name: {}, "
        "physical name in storage: {}, physical type in storage: {}, read schema: {}",
        column.name, column.getNameInStorage(), column.getSubcolumnName(),
        physical_name_in_storage, physical_type_in_storage, read_schema_column.has_value() ? read_schema_column->dump() : "None");

    /// If column is not a readable column, but if columnMapping.mode == 'name'
    /// we will still have it named as col-<uuid> in metadata.
    NameAndTypePair result_column;
    if (column.isSubcolumn())
    {
        auto physical_subcolumn_name = getPhysicalSubcolumnName(column.getTypeInStorage(), physical_type_in_storage, column.getSubcolumnName());
        auto physical_subcolumn_type = column.getTypeInStorage()->equals(*physical_type_in_storage)
            ? column.type
            : physical_type_in_storage->getSubcolumnType(physical_subcolumn_name);
        result_column = NameAndTypePair(physical_name_in_storage, physical_subcolumn_name, physical_type_in_storage, physical_subcolumn_type);
    }
    else
    {
        result_column = NameAndTypePair(physical_name_in_storage, physical_type_in_storage);
    }

    /// Keep the form of the requested column: a subcolumn requested by its full name is read by its full physical name.
    if (!requested_column.isSubcolumn() && result_column.isSubcolumn())
        result_column = NameAndTypePair(result_column.name, result_column.type);

    return {result_column, /* readable */read_schema_column.has_value()};
}

ReadFromFormatInfo DeltaLakeMetadataDeltaKernel::prepareReadingFromFormat(
    const Strings & requested_columns,
    const StorageSnapshotPtr & storage_snapshot,
    const ContextPtr & context,
    bool supports_subset_of_columns,
    bool /*supports_tuple_elements*/)
{
    checkSessionMayUseServerIdentityIgnoringSharedFlag(*object_storage, context);
    DeltaLake::SnapshotLoadContextScope snapshot_load_context_scope(context);

    /// The below code is similar to what can be found in `prepareReadingFromFormat.cpp`,
    /// but is adjusted for delta-lake.
    ReadFromFormatInfo info;

    /// Use the snapshot version from the storage metadata snapshot if available.
    /// This ensures we use the same version that was captured when the storage snapshot was created,
    /// preventing logical races where the table is updated between snapshot creation and reading.
    std::optional<SnapshotVersion> snapshot_version;
    if (auto version_from_metadata = extractDeltaLakeSnapshotVersionFromMetadata(storage_snapshot->metadata))
    {
        snapshot_version = static_cast<SnapshotVersion>(*version_from_metadata);
        LOG_TEST(log, "Using snapshot version {} from storage metadata snapshot for prepareReadingFromFormat", snapshot_version.value());
    }
    else
    {
        /// Fall back to reading from settings if no version is stored in metadata.
        snapshot_version = getSnapshotVersion(context->getSettingsRef());
        LOG_TEST(
            log, "Using snapshot version {} from settings (no version in metadata)",
            snapshot_version.has_value() ? toString(snapshot_version.value()) : "Latest");
    }

    /// The change data feed is read with the schema of the last version of its range.
    const auto change_data_feed_version_range = getChangeDataFeedVersionRange(context->getSettingsRef(), snapshot_version);
    if (change_data_feed_version_range)
        snapshot_version = change_data_feed_version_range->second;

    auto snapshot = getTableSnapshot(snapshot_version, context);

    /// Read schema is different from table schema in case:
    /// 1. we have partition columns (they are not stored in the actual data)
    /// 2. columnMapping.mode = 'name' or 'id'.
    auto physical_names_map = snapshot->getPhysicalNamesMap();
    const auto & delta_schema = snapshot->getTableSchema();
    const auto & storage_columns = storage_snapshot->metadata->getColumns();
    const auto read_columns_desc = ColumnsDescription(snapshot->getReadSchema());
    /// Columns that are not read from the data files.
    std::unordered_set<std::string> partition_columns;
    {
        auto columns = snapshot->getPartitionColumns();
        partition_columns.insert(columns.begin(), columns.end());
    }

    /// The columns of the change data feed (`_change_type`, ...) are added by the schema transform of each data file
    /// (CDC files contain `_change_type`, but they read it as an additional column of the file). They are not in the
    /// column mapping, and keep their names.
    if (change_data_feed_version_range)
    {
        for (const auto & column : storage_snapshot->metadata->getColumns().getAllPhysical())
        {
            if (!DeltaLake::TableChanges::isChangeDataFeedColumn(column.name))
                continue;
            partition_columns.insert(column.name);
            if (!physical_names_map.empty())
                physical_names_map.emplace(DeltaLake::appendToLogicalPath({}, column.name), column.name);
        }
    }

    /// These columns are added by the schema transform of each data file, so the filter on them must not be used
    /// by the format: e.g. a data file can have an incidental physical `_change_type` column with other values.
    info.columns_added_after_format.insert(partition_columns.begin(), partition_columns.end());

    Names columns_to_read;
    std::tie(columns_to_read, info.requested_virtual_columns) =
        splitVirtualColumns(requested_columns, storage_snapshot->metadata->virtuals);

    /// Create header for Source with non virtual columns
    /// and add virtual columns at the end of the header.
    /// (because they will be added to the chunk after reading regular columns).
    info.source_header = storage_snapshot->getSampleBlockForColumns(columns_to_read);
    for (const auto & column : info.requested_virtual_columns)
        info.source_header.insert({column.type->createColumn(), column.type, column.name});

    /// Set requested columns that should be read from data.
    info.requested_columns = storage_snapshot->getColumnsByNames(
        GetColumnsOptions(GetColumnsOptions::All).withSubcolumns(),
        columns_to_read);

    /// Difference in `requested_table_columns` and `columns_to_read` after executing `filterTupleColumnsToRead`:
    /// If we have a column `c1.c2` which is an array and have `SELECT c1.c2.size0`,
    /// then in requested_table_columns we will have `c1.c2` as name in storage and `size0` as subcolumn name,
    /// while in columns_to_read we will have `c1` as name in storage and `c2` as subcolumn name.
    columns_to_read = filterTupleColumnsToRead(info.requested_columns);

    auto readable_columns_with_subcolumns = read_columns_desc.get(GetColumnsOptions(GetColumnsOptions::All).withSubcolumns());
    auto readable_columns = read_columns_desc.get(GetColumnsOptions(GetColumnsOptions::All));

    /// Unlike the read schema, the table schema contains partition columns, whose values are
    /// stored in the data file paths rather than in the data files themselves.
    /// Subcolumns are expanded because a name in storage can be a path into a Tuple
    /// (`SELECT c1.c2.size0` asks for `c1.c2`), which the table schema itself does not list.
    const auto table_columns_with_subcolumns = ColumnsDescription(delta_schema)
        .get(GetColumnsOptions(GetColumnsOptions::All).withSubcolumns());

    /// We include partition columns in requested_columns (and not in format_header),
    /// because we will insert partition columns into chunk right after it is read from data file,
    /// so we want it to be verified that chunk contains all the requested columns.
    for (auto & name_and_type : info.requested_columns)
    {
        auto [result_name_and_type, _] = getPhysicalNameAndType(
            name_and_type,
            readable_columns_with_subcolumns,
            physical_names_map,
            storage_columns,
            delta_schema,
            log);

        /// The columns of the change data feed (`_commit_version`, ...) are not in the table schema:
        /// they are added by the schema transform of each data file, see above.
        const auto name_in_storage = name_and_type.getNameInStorage();
        const bool is_change_data_feed_column = change_data_feed_version_range.has_value()
            && DeltaLake::TableChanges::isChangeDataFeedColumn(name_in_storage);

        if (!is_change_data_feed_column && !table_columns_with_subcolumns.tryGetByName(name_in_storage))
            throw Exception(
                ErrorCodes::INCORRECT_DATA,
                "Column {} is not present in the DeltaLake table schema. There are only columns: {}. "
                "The column may have been renamed or dropped in the Delta table",
                name_in_storage, fmt::join(delta_schema.getNames(), ", "));

        if (result_name_and_type.name != name_and_type.name)
            info.columns_read_under_other_names.insert(name_and_type.name);
        name_and_type = result_name_and_type;
    }

    if (supports_subset_of_columns)
    {
        /// If only virtual columns were requested, just read the smallest non-partitin column.
        /// Because format header cannot be empty.
        if (columns_to_read.empty())
        {
            auto table_columns = storage_snapshot->getColumns(GetColumnsOptions(GetColumnsOptions::All));
            NamesAndTypesList non_partition_columns;
            for (const auto & name_and_type : table_columns)
                if (!partition_columns.contains(name_and_type.name))
                    non_partition_columns.push_back(name_and_type);
            /// Partition columns are not read from the data files, so with only partition columns the format header stays empty.
            columns_to_read.push_back(
                ExpressionActions::getSmallestColumn(non_partition_columns.empty() ? table_columns : non_partition_columns).name);
        }

        info.columns_description = storage_snapshot->getDescriptionForColumns(columns_to_read);
    }
    else
    {
        info.columns_description = storage_snapshot->getDescriptionForColumns(
            storage_snapshot->getColumns(GetColumnsOptions(GetColumnsOptions::AllPhysical)).getNames());
    }

    info.serialization_hints = getSerializationHintsForFileLikeStorage(storage_snapshot->metadata, context);

    /// Set format_header with columns that should be read from data.
    auto columns_to_read_desc = info.columns_description.get(GetColumnsOptions(GetColumnsOptions::All).withSubcolumns());
    for (auto & name_and_type : columns_to_read_desc)
    {
        auto [result_name_and_type, readable] = getPhysicalNameAndType(
            name_and_type,
            readable_columns_with_subcolumns,
            physical_names_map,
            storage_columns,
            delta_schema,
            log);

        if (readable)
            info.format_header.insert(ColumnWithTypeAndName{result_name_and_type.type, result_name_and_type.name});
    }

    /// Build a new description rather than rename in place: the physical name of a column may be the logical name of
    /// another column that is not renamed yet (`k` renamed to `k_old` under column mapping keeps the physical name `k`),
    /// and `ColumnsDescription::rename` to an existing name erases the column, under the iteration over the description.
    ColumnsDescription physical_columns_description;
    for (const auto & column : info.columns_description)
    {
        ColumnDescription physical_column = column;
        physical_column.name = getPhysicalNameAndType(
            NameAndTypePair(column.name, column.type), readable_columns_with_subcolumns, physical_names_map, storage_columns, delta_schema, log)
            .first.name;
        physical_columns_description.add(std::move(physical_column));
    }
    info.columns_description = std::move(physical_columns_description);

    LOG_TEST(log, "Format header: {}", info.format_header.dumpStructure());
    LOG_TEST(log, "Source header: {}", info.source_header.dumpStructure());
    LOG_TEST(log, "Requested columns: {}", info.requested_columns.toString());
    LOG_TEST(log, "Columns description: {}", info.columns_description.toString(true));
    return info;
}

SinkToStoragePtr DeltaLakeMetadataDeltaKernel::write(
    SharedHeader sample_block,
    StorageMetadataPtr /*metadata_snapshot*/,
    const StorageID & table_id,
    ObjectStoragePtr object_storage_,
    StorageObjectStorageConfigurationPtr configuration,
    const std::optional<FormatSettings> & format_settings,
    ContextPtr context,
    std::shared_ptr<DataLake::ICatalog> catalog)
{
    checkSessionMayUseServerIdentityIgnoringSharedFlag(*object_storage_, context);
    DeltaLake::SnapshotLoadContextScope snapshot_load_context_scope(context);
    if (!context->getSettingsRef()[Setting::allow_delta_lake_writes])
    {
        throw Exception(
            ErrorCodes::SUPPORT_IS_DISABLED,
            "Delta Lake writes are a Beta feature disabled by default. "
            "To enable them, set allow_delta_lake_writes = 1");
    }

    /// Writes are done with delta-kernel-rs, so they take the table from it too.
    const auto snapshot_version = getSnapshotVersion(context->getSettingsRef());
    auto snapshot = getKernelTableSnapshot(snapshot_version);
    Names partition_columns = snapshot->getPartitionColumns();

    /// Reject column-mapped tables (snapshot exposes physical names): the writer emits logical
    /// names, not the required physical field names/ids. TODO: support it (delta-kernel-rs#1124).
    if (!snapshot->getPhysicalNamesMap().empty())
    {
        throw Exception(
            ErrorCodes::NOT_IMPLEMENTED,
            "Writing to DeltaLake tables with column mapping enabled is not supported");
    }

    auto write_object_storage = object_storage_;
    auto write_kernel_helper = kernel_helper;
    /// The credentials that the catalog vended for the reads may not allow writes.
    if (catalog && object_storage_->getCredentialsProvider())
    {
        if (auto write_credentials_provider = catalog->getWriteCredentialsProvider(table_id))
        {
            write_object_storage = configuration->createObjectStorage(context, /* is_readonly */ false, std::move(write_credentials_provider));
            write_kernel_helper = DB::getKernelHelper(configuration, write_object_storage);
        }
    }

    /// The kernel opens the table at its latest version for the transaction, so an older pinned
    /// snapshot's schema is not the one a reader resolves this data file against.
    std::unordered_set<String> table_timestamp_ntz_paths;
    if (snapshot_version.has_value())
    {
        auto latest_snapshot = std::make_shared<DeltaLake::TableSnapshot>(
            /* version */ std::nullopt, kernel_helper, object_storage, log);
        if (latest_snapshot->getVersion() == *snapshot_version)
            table_timestamp_ntz_paths = snapshot->getTimestampNtzPaths();
    }
    else
        table_timestamp_ntz_paths = snapshot->getTimestampNtzPaths();

    auto delta_transaction = std::make_shared<DeltaLake::WriteTransaction>(
        write_kernel_helper, snapshot->getTableSchema(), std::move(table_timestamp_ntz_paths));
    delta_transaction->create(partition_columns);

    if (DeltaLake::shouldWriteDeltaLakeTableStatisticsNdv(context))
        delta_transaction->createStatisticsWriter(
            *DeltaLake::makeDeltaWriteHeader(*sample_block, delta_transaction->getWriteSchema()), write_object_storage, context);

    /// ORC and Avro read any mapper as Iceberg metadata, so only Parquet may be handed one.
    const auto & timestamp_ntz_paths = delta_transaction->getTimestampNtzPaths();
    FormatFilterInfoPtr format_filter_info;
    if (!timestamp_ntz_paths.empty() && boost::iequals(configuration->format, "Parquet"))
    {
        auto column_mapper = std::make_shared<ColumnMapper>();
        column_mapper->setLocalTimestampPaths(ColumnMapper::Paths(timestamp_ntz_paths.begin(), timestamp_ntz_paths.end()));
        format_filter_info = std::make_shared<FormatFilterInfo>(nullptr, context, column_mapper, nullptr, nullptr);
    }

    if (partition_columns.empty())
    {
        return std::make_shared<DeltaLakeSink>(
            delta_transaction,
            write_object_storage,
            context,
            sample_block,
            format_settings,
            format_filter_info,
            configuration->format,
            configuration->compression_method);
    }

    return std::make_shared<DeltaLakePartitionedSink>(
        delta_transaction,
        partition_columns,
        assert_cast<const DeltaLake::TableSnapshot &>(*snapshot).getUtcAdjustedTimestampColumns(partition_columns),
        write_object_storage,
        context,
        sample_block,
        format_settings,
        format_filter_info,
        configuration->format,
        configuration->compression_method);
}

namespace
{

/// Whether a *valid* Delta table can be read at the location (forces a snapshot load, unlike `deltaLogExists`).
bool validDeltaTableExists(const DeltaLake::KernelHelperPtr & kernel_helper, const ObjectStoragePtr & object_storage, LoggerPtr log)
{
    try
    {
        auto snapshot = std::make_shared<DeltaLake::TableSnapshot>(/* version */ std::nullopt, kernel_helper, object_storage, log);
        snapshot->getVersion();
        return true;
    }
    catch (const Exception & e)
    {
        /// Not "no valid table": the load was not finished, so whether a table exists is unknown.
        if (e.code() == ErrorCodes::TIMEOUT_EXCEEDED || e.code() == ErrorCodes::QUERY_WAS_CANCELLED
            || e.code() == ErrorCodes::CANNOT_SCHEDULE_TASK)
            throw;
        /// Ok: a failed snapshot load means there is no valid table to attach to; report that as `false`.
        return false;
    }
    catch (...)
    {
        /// Ok: a failed snapshot load means there is no valid table to attach to; report that as `false`.
        return false;
    }
}

}

bool DeltaLakeMetadataDeltaKernel::createTable(
    const ObjectStoragePtr & object_storage_,
    const StorageObjectStorageConfigurationWeakPtr & configuration,
    const ContextPtr & local_context,
    const ColumnsDescription & columns,
    ASTPtr partition_by,
    bool delta_log_exists)
{
    auto log = getLogger("DeltaLakeMetadataDeltaKernel");

    auto configuration_ptr = configuration.lock();
    if (!configuration_ptr)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Trying to create Delta table, but storage configuration is expired");

    /// If a `_delta_log` already exists, attach to the existing table instead of creating. The declared
    /// columns are not required to match the table's schema: as with any DeltaLake read, ClickHouse adapts
    /// them to the data (a genuinely wrong column surfaces as a catchable error at read time).
    const auto data_path = configuration_ptr->getRawPath().path;
    if (delta_log_exists)
    {
        LOG_DEBUG(log, "Delta table already exists at `{}`; attaching to it without creating", data_path);
        return false;
    }

    /// A fresh CREATE must write the initial commit, which requires delta lake writes; fail when they are off.
    if (!local_context->getSettingsRef()[Setting::allow_delta_lake_writes])
        throw Exception(
            ErrorCodes::SUPPORT_IS_DISABLED,
            "Creating a new Delta Lake table requires allow_delta_lake_writes = 1");

    /// PARTITION BY is rejected earlier by `StorageFactory` (the DeltaLake engine does not set
    /// `supports_sort_order`), so `partition_by` cannot be non-null here.
    chassert(!partition_by);

    /// Qualify with `DB::`: a member `getKernelHelper()` shadows the free function here.
    auto kernel_helper = DB::getKernelHelper(configuration_ptr, object_storage_);

    /// Use `getAllPhysical()` so the Delta schema matches the physical columns the writer emits to Parquet.
    auto schema_list = columns.getAllPhysical();

    auto write_transaction = std::make_shared<DeltaLake::WriteTransaction>(kernel_helper, schema_list, std::unordered_set<String>{});

    /// Test hook: pause after the existence check so a concurrent CREATE can write the `_delta_log`
    /// first, exercising the lost-race attach path in the catch below.
    FailPointInjection::pauseFailPoint(FailPoints::delta_lake_create_table_pause);

    try
    {
        write_transaction->createTable();
    }
    catch (const Exception & e)
    {
        if (e.code() != ErrorCodes::DELTA_KERNEL_ERROR || !validDeltaTableExists(kernel_helper, object_storage_, log))
            throw;
        LOG_DEBUG(log, "Delta table was created concurrently at `{}`; attaching to it instead", data_path);
        return false;
    }

    LOG_DEBUG(log, "Initialized Delta table at `{}` with {} column(s)", data_path, schema_list.size());

    return true;
}

void DeltaLakeMetadataDeltaKernel::createInitial(
    const ObjectStoragePtr & object_storage,
    const StorageObjectStorageConfigurationWeakPtr & configuration,
    const ContextPtr & local_context,
    const std::optional<ColumnsDescription> & columns,
    ASTPtr partition_by,
    ASTPtr /*order_by*/,
    bool if_not_exists,
    std::shared_ptr<DataLake::ICatalog> catalog,
    const StorageID & table_id_)
{
    auto configuration_ptr = configuration.lock();
    if (!configuration_ptr)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Trying to create Delta table, but storage configuration is expired");

    checkSessionMayUseServerIdentityIgnoringSharedFlag(*object_storage, local_context);
    DeltaLake::SnapshotLoadContextScope snapshot_load_context_scope(local_context);

    /// Columnless CREATE is allowed only to register/attach an existing table (schema read from the
    /// `_delta_log`); a new table needs an explicit schema.
    const bool has_explicit_columns = columns.has_value() && !columns->empty();

    /// Register with the catalog whenever one is present: an attach to an existing `_delta_log` must be registered even with writes off, and a fresh CREATE that needs writes is already rejected in `createTable`.
    const bool register_with_catalog = catalog != nullptr;

    /// Decide everything the setting governs before touching storage or rejecting the catalog type, so that
    /// with the feature off 26.9 reproduces the pre-feature behaviour. Without a catalog, return silently, so a
    /// plain `CREATE TABLE ... ENGINE = DeltaLake(...)` stays lazy and adds no round trip. With a catalog the
    /// CREATE cannot do anything useful while the feature is off (the registration is the whole point), so fail
    /// instead of reporting success with no catalog entry.
    if (!local_context->getSettingsRef()[Setting::allow_delta_lake_create_table])
    {
        if (!register_with_catalog)
            return;

        throw Exception(
            ErrorCodes::SUPPORT_IS_DISABLED,
            "Creating a new DeltaLake table or registering an existing one into a catalog with CREATE TABLE "
            "is experimental; set allow_delta_lake_create_table = 1 to enable it");
    }

    if (register_with_catalog && catalog->getCatalogType() != DatabaseDataLakeCatalogType::UNITY)
        throw Exception(
            ErrorCodes::NOT_IMPLEMENTED,
            "CREATE TABLE with ENGINE = DeltaLake is only supported in a Unity catalog database");

    const bool delta_log_exists = deltaLogExists(*object_storage, configuration_ptr->getRawPath().path);

    if (has_explicit_columns)
    {
        /// Reject unsupported columns before the first commit, else `_delta_log` is written (and the catalog
        /// entry created) before `StorageObjectStorage`'s later `validateSupportedColumns` rejects the DDL.
        if (!columns->hasOnlyOrdinary())
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "Special columns like MATERIALIZED, ALIAS or EPHEMERAL are not supported for DeltaLake CREATE TABLE");

        /// Only on a fresh CREATE (these columns become the Delta schema): reject a name that shadows a virtual
        /// column. At attach the table already exists and works -- a real column of that name just hides the virtual.
        if (!delta_log_exists)
        {
            const auto reserved_virtual_columns = VirtualColumnUtils::getVirtualNamesForFileLikeStorage();
            for (const auto & column : *columns)
                if (reserved_virtual_columns.contains(column.name))
                    throw Exception(
                        ErrorCodes::ILLEGAL_COLUMN,
                        "Cannot create DeltaLake table with column `{}` because it is reserved for a virtual column",
                        column.name);
        }

        /// A catalog-backed table is rebuilt from the registered Delta schema, which cannot carry a DEFAULT expression; reject rather than silently drop it. Plain tables keep it in their own metadata.
        if (register_with_catalog && columns->hasDefaults())
            throw Exception(
                ErrorCodes::NOT_IMPLEMENTED,
                "DeltaLake CREATE TABLE in a catalog database does not support columns with a DEFAULT "
                "expression (it is not preserved in the catalog schema)");
    }

    /// With explicit columns, `createTable` writes commit 0 (fresh) or attaches (existing). Without columns
    /// we can only attach, so a fresh location (no `_delta_log`) is rejected here.
    if (has_explicit_columns)
        createTable(
            object_storage, configuration, local_context, *columns, partition_by, delta_log_exists);
    else if (!delta_log_exists)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "CREATE TABLE for a new DeltaLake table requires explicit column definitions");

    if (register_with_catalog)
        registerDeltaTableInCatalog(catalog, object_storage, configuration_ptr, if_not_exists, table_id_);
}

void DeltaLakeMetadataDeltaKernel::logMetadataFiles(ContextPtr context) const
{
    if (!context->getSettingsRef()[Setting::delta_lake_log_metadata].value)
        return;

    const auto keys = listFiles(*object_storage, kernel_helper->getDataPath(), deltalake_metadata_directory, metadata_file_suffix);
    auto read_settings = context->getReadSettings();
    for (const String & key : keys)
    {
        RelativePathWithMetadata object_info(key);
        auto buf = createReadBuffer(object_info, object_storage, context, log);
        String json_str;
        readStringUntilEOF(json_str, *buf);
        insertDeltaRowToLogTable(context, json_str, kernel_helper->getDataPath(), key);
    }

}

std::string DeltaLakeMetadataDeltaKernel::latestSnapshotVersionToStr() const
{
    std::lock_guard lock(snapshots_mutex);
    return latest_snapshot_version.has_value() ? toString(latest_snapshot_version.value()) : "Unknown";
}

}

#endif
