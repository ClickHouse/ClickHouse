#include "config.h"
#if USE_AVRO

#include <limits>
#include <set>
#include <unordered_set>

#include <Core/ColumnsWithTypeAndName.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <Databases/DataLake/Common.h>
#include <Disks/DiskObjectStorage/ObjectStorages/StoredObject.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <Interpreters/CancellationBudget.h>
#include <Interpreters/Context.h>
#include <Processors/Sources/SourceFromSingleChunk.h>

#include <Storages/ObjectStorage/DataLakes/Iceberg/Constant.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/ExecuteCommandArgs.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/ExpireSnapshotsExecute.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/ExpireSnapshotsTypes.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergFieldParseHelpers.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergPath.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergWrites.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/MetadataGenerator.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/SnapshotFilesTraversal.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/StatelessMetadataFileGetter.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/Utils.h>
#include <Storages/ObjectStorage/Utils.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/ExternalPathResolver.h>

#include <Poco/JSON/Array.h>
#include <Poco/JSON/Object.h>
#include <Poco/JSON/Stringifier.h>

#include <fmt/ranges.h>

#include <base/arithmeticOverflow.h>
#include <Common/Exception.h>
#include <Common/logger_useful.h>

namespace DB
{

namespace ErrorCodes
{
extern const int BAD_ARGUMENTS;
extern const int FILE_DOESNT_EXIST;
extern const int LOGICAL_ERROR;
extern const int LIMIT_EXCEEDED;
extern const int NOT_IMPLEMENTED;
}

namespace DataLakeStorageSetting
{
extern const DataLakeStorageSettingsBool iceberg_use_version_hint;
}

namespace Setting
{
extern const SettingsInt64 iceberg_expire_default_min_snapshots_to_keep;
extern const SettingsInt64 iceberg_expire_default_max_snapshot_age_ms;
extern const SettingsInt64 iceberg_expire_default_max_ref_age_ms;
extern const SettingsNonZeroUInt64 iceberg_metadata_previous_versions_max;
}

namespace Iceberg
{

namespace
{

constexpr auto MAX_TRANSACTION_RETRIES = 1000;

// ---------------------------------------------------------------------------
// Argument parsing
// ---------------------------------------------------------------------------

ExecuteCommandArgs makeSchema()
{
    ExecuteCommandArgs schema("expire_snapshots");
    schema.addPositional("expire_before", Field::Types::String);
    schema.addNamed("retention_period");
    schema.addNamed("retain_last");
    schema.addNamed("snapshot_ids");
    schema.addNamed("dry_run");
    schema.addDefault("dry_run", Field(UInt64(0)));
    return schema;
}

ExpireSnapshotsOptions buildOptions(const ExecuteCommandArgs::Result & parsed)
{
    ExpireSnapshotsOptions options;
    static constexpr std::string_view cmd = "expire_snapshots";

    if (parsed.has("expire_before"))
    {
        String ts = parsed.getAs<String>("expire_before");
        ReadBufferFromString buf(ts);
        time_t expire_time = 0;
        readDateTimeText(expire_time, buf);
        Int64 expire_before_ms = 0;
        if (common::mulOverflow(static_cast<Int64>(expire_time), Int64(1000), expire_before_ms))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "expire_snapshots 'expire_before' is out of range: {}", ts);
        options.expire_before_ms = expire_before_ms;
    }

    if (parsed.has("retention_period"))
        options.retention_period_ms = fieldToPeriodMs(parsed.get("retention_period"), cmd, "retention_period");

    if (parsed.has("retain_last"))
    {
        Int64 retain_last = fieldToInt64(parsed.get("retain_last"), cmd, "retain_last");
        if (retain_last <= 0)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "expire_snapshots expects 'retain_last' to be positive");
        if (retain_last > std::numeric_limits<Int32>::max())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "expire_snapshots 'retain_last' is too large: {}", retain_last);
        options.retain_last = static_cast<Int32>(retain_last);
    }

    if (parsed.has("snapshot_ids"))
        options.snapshot_ids = fieldToInt64Array(parsed.get("snapshot_ids"), cmd, "snapshot_ids");

    if (parsed.has("dry_run"))
        options.dry_run = fieldToBool(parsed.get("dry_run"), cmd, "dry_run");

    if (options.snapshot_ids && (options.retention_period_ms || options.retain_last))
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "expire_snapshots argument 'snapshot_ids' cannot be combined with 'retention_period' or 'retain_last'");

    return options;
}

Pipe resultToPipe(const ExpireSnapshotsResult & result)
{
    Block header{
        ColumnWithTypeAndName(make_intrusive<DataTypeString>(), "metric_name"),
        ColumnWithTypeAndName(make_intrusive<DataTypeInt64>(), "metric_value"),
    };

    MutableColumns columns = header.cloneEmptyColumns();

    auto add = [&](const char * name, Int64 value)
    {
        columns[0]->insert(String(name));
        columns[1]->insert(value);
    };

    add("deleted_data_files_count", result.deleted_data_files_count);
    add("deleted_position_delete_files_count", result.deleted_position_delete_files_count);
    add("deleted_equality_delete_files_count", result.deleted_equality_delete_files_count);
    add("deleted_manifest_files_count", result.deleted_manifest_files_count);
    add("deleted_manifest_lists_count", result.deleted_manifest_lists_count);
    add("deleted_statistics_files_count", result.deleted_statistics_files_count);
    add("dry_run", result.dry_run ? 1 : 0);
    add("failed_deletions_count", result.failed_deletions_count);

    const size_t rows = columns[0]->size();
    Chunk chunk(std::move(columns), rows);
    return Pipe(std::make_shared<SourceFromSingleChunk>(std::make_shared<const Block>(std::move(header)), std::move(chunk)));
}

// ---------------------------------------------------------------------------
// Retention policy
// ---------------------------------------------------------------------------

struct RetentionPolicy
{
    Int32 min_snapshots_to_keep = Iceberg::default_min_snapshots_to_keep;
    Int64 max_snapshot_age_ms = Iceberg::default_max_snapshot_age_ms;
    Int64 max_ref_age_ms = Iceberg::default_max_ref_age_ms;
};

RetentionPolicy readRetentionPolicy(const Poco::JSON::Object::Ptr & metadata, ContextPtr context, const ExpireSnapshotsOptions & options)
{
    RetentionPolicy policy;
    const auto & settings = context->getSettingsRef();
    Int64 min_keep_from_settings = settings[Setting::iceberg_expire_default_min_snapshots_to_keep].value;
    Int64 max_snapshot_age_from_settings = settings[Setting::iceberg_expire_default_max_snapshot_age_ms].value;
    Int64 max_ref_age_from_settings = settings[Setting::iceberg_expire_default_max_ref_age_ms].value;

    if (min_keep_from_settings <= 0 || min_keep_from_settings > std::numeric_limits<Int32>::max())
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "iceberg_expire_default_min_snapshots_to_keep must be in range [1, {}], got {}",
            std::numeric_limits<Int32>::max(),
            min_keep_from_settings);
    if (max_snapshot_age_from_settings < 0)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "iceberg_expire_default_max_snapshot_age_ms must be non-negative, got {}",
            max_snapshot_age_from_settings);
    if (max_ref_age_from_settings < 0)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "iceberg_expire_default_max_ref_age_ms must be non-negative, got {}",
            max_ref_age_from_settings);

    policy.min_snapshots_to_keep = static_cast<Int32>(min_keep_from_settings);
    policy.max_snapshot_age_ms = max_snapshot_age_from_settings;
    policy.max_ref_age_ms = max_ref_age_from_settings;

    if (metadata->has(Iceberg::f_properties))
    {
        auto props = metadata->getObject(Iceberg::f_properties);
        if (props->has(Iceberg::f_min_snapshots_to_keep))
            policy.min_snapshots_to_keep = std::stoi(props->getValue<String>(Iceberg::f_min_snapshots_to_keep));
        if (props->has(Iceberg::f_max_snapshot_age_ms))
            policy.max_snapshot_age_ms = std::stoll(props->getValue<String>(Iceberg::f_max_snapshot_age_ms));
        if (props->has(Iceberg::f_max_ref_age_ms))
            policy.max_ref_age_ms = std::stoll(props->getValue<String>(Iceberg::f_max_ref_age_ms));
    }

    if (options.retain_last.has_value())
        policy.min_snapshots_to_keep = *options.retain_last;
    if (options.retention_period_ms.has_value())
        policy.max_snapshot_age_ms = *options.retention_period_ms;

    return policy;
}

// ---------------------------------------------------------------------------
// Snapshot graph + retention policy application
// ---------------------------------------------------------------------------

class SnapshotGraph
{
public:
    explicit SnapshotGraph(const Poco::JSON::Array::Ptr & snapshots)
    {
        for (UInt32 i = 0; i < snapshots->size(); ++i)
        {
            auto snapshot = snapshots->getObject(i);
            Int64 snap_id = snapshot->getValue<Int64>(Iceberg::f_metadata_snapshot_id);
            timestamps[snap_id] = snapshot->getValue<Int64>(Iceberg::f_timestamp_ms);
            if (snapshot->has(Iceberg::f_parent_snapshot_id) && !snapshot->isNull(Iceberg::f_parent_snapshot_id))
                parent_chain[snap_id] = snapshot->getValue<Int64>(Iceberg::f_parent_snapshot_id);
        }
    }

    [[nodiscard]] bool hasSnapshot(Int64 snap_id) const { return timestamps.contains(snap_id); }

    [[nodiscard]] Int64 getTimestamp(Int64 snap_id) const { return timestamps.at(snap_id); }

    [[nodiscard]] std::optional<Int64> getParent(Int64 snap_id) const
    {
        auto it = parent_chain.find(snap_id);
        return it != parent_chain.end() ? std::optional(it->second) : std::nullopt;
    }

    void walkBranchAncestors(Int64 now_ms, Int64 head_id, Int32 min_keep, Int64 max_age_ms, std::set<Int64> & retained) const
    {
        /// A branch head is always retained, whatever `min_keep` and `max_age_ms` are.
        if (hasSnapshot(head_id))
            retained.insert(head_id);

        Int64 walk_id = head_id;
        Int32 count = 0;
        while (hasSnapshot(walk_id))
        {
            bool within_min_keep = (count < min_keep);
            bool within_max_age = (now_ms - getTimestamp(walk_id) <= max_age_ms);
            if (!within_min_keep && !within_max_age)
                break;
            retained.insert(walk_id);
            ++count;
            auto parent = getParent(walk_id);
            if (!parent)
                break;
            walk_id = *parent;
        }
    }

private:
    std::unordered_map<Int64, Int64> parent_chain;
    std::unordered_map<Int64, Int64> timestamps;
};

std::pair<std::set<Int64>, Strings> applyRetentionPolicy(
    const Poco::JSON::Object::Ptr & metadata,
    Int64 current_snapshot_id,
    const SnapshotGraph & graph,
    const RetentionPolicy & policy,
    Int64 now_ms)
{
    std::set<Int64> retained;
    Strings expired_ref_names;
    bool main_branch_walked = false;
    if (metadata->has(Iceberg::f_refs))
    {
        auto refs = metadata->getObject(Iceberg::f_refs);
        for (const auto & ref_name : refs->getNames())
        {
            auto ref_obj = refs->getObject(ref_name);
            Int64 ref_snap_id = ref_obj->getValue<Int64>(Iceberg::f_metadata_snapshot_id);
            String ref_type = ref_obj->getValue<String>(Iceberg::f_type);

            Int64 ref_max_ref_age = ref_obj->has(Iceberg::f_ref_max_ref_age_ms)
                ? ref_obj->getValue<Int64>(Iceberg::f_ref_max_ref_age_ms)
                : policy.max_ref_age_ms;

            bool is_main = (ref_name == Iceberg::f_main);

            if (!graph.hasSnapshot(ref_snap_id))
            {
                if (!is_main)
                {
                    LOG_WARNING(getLogger("IcebergExpireSnapshots"),
                        "Removing invalid ref {}: snapshot {} does not exist", ref_name, ref_snap_id);
                    expired_ref_names.push_back(ref_name);
                }
                else
                {
                    LOG_WARNING(getLogger("IcebergExpireSnapshots"),
                        "Main ref points to missing snapshot {}; falling back to current_snapshot_id walk", ref_snap_id);
                }
                continue;
            }

            bool ref_expired = !is_main && (now_ms - graph.getTimestamp(ref_snap_id)) > ref_max_ref_age;

            if (ref_expired)
            {
                expired_ref_names.push_back(ref_name);
                continue;
            }

            if (ref_type == Iceberg::f_branch)
            {
                Int32 min_keep = ref_obj->has(Iceberg::f_ref_min_snapshots_to_keep)
                    ? ref_obj->getValue<Int32>(Iceberg::f_ref_min_snapshots_to_keep)
                    : policy.min_snapshots_to_keep;
                Int64 max_age = ref_obj->has(Iceberg::f_ref_max_snapshot_age_ms)
                    ? ref_obj->getValue<Int64>(Iceberg::f_ref_max_snapshot_age_ms)
                    : policy.max_snapshot_age_ms;
                graph.walkBranchAncestors(now_ms, ref_snap_id, min_keep, max_age, retained);
                if (is_main)
                    main_branch_walked = true;
            }
            else if (ref_type == Iceberg::f_tag)
            {
                retained.insert(ref_snap_id);
            }
            else
            {
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "expire_snapshots: unexpected ref type '{}' for ref '{}'", ref_type, ref_name);
            }
        }
    }

    if (!main_branch_walked)
        graph.walkBranchAncestors(now_ms, current_snapshot_id, policy.min_snapshots_to_keep, policy.max_snapshot_age_ms, retained);

    return {retained, expired_ref_names};
}

// ---------------------------------------------------------------------------
// File collection helpers
// ---------------------------------------------------------------------------

Iceberg::IcebergPathFromMetadata resolveFileIdentity(
    const Iceberg::IcebergPathFromMetadata & path,
    const ObjectStoragePtr & object_storage,
    const PersistentTableComponents & persistent_table_components,
    const ContextPtr & context,
    ExternalStorageCache & external_storages)
{
    auto [storage, key] = resolveObjectStorageForPath(
        persistent_table_components.path_resolver.getTableLocation(),
        path.serialize(), object_storage, external_storages, context,
        persistent_table_components.path_resolver);
    return Iceberg::IcebergPathFromMetadata::makeStorageIdentity(storage, key);
}

Iceberg::IcebergPathFromMetadata resolveExistingFileIdentity(
    const Iceberg::IcebergPathFromMetadata & path,
    const ObjectStoragePtr & object_storage,
    const PersistentTableComponents & persistent_table_components,
    const ContextPtr & context,
    ExternalStorageCache & external_storages)
{
    auto [storage, key] = resolveObjectStorageForPath(
        persistent_table_components.path_resolver.getTableLocation(),
        path.serialize(), object_storage, external_storages, context,
        persistent_table_components.path_resolver);
    if (!storage->exists(StoredObject(key)))
        throw Exception(ErrorCodes::FILE_DOESNT_EXIST, "Iceberg metadata file {} does not exist", path);
    return Iceberg::IcebergPathFromMetadata::makeStorageIdentity(storage, key);
}

/// Maps the files referenced by `retained_snapshots` to their storage identities.
SnapshotReferencedFiles collectRetainedFiles(
    const Poco::JSON::Array::Ptr & retained_snapshots,
    ObjectStoragePtr object_storage,
    const PersistentTableComponents & persistent_table_components,
    ContextPtr context,
    LoggerPtr log,
    Int32 current_schema_id,
    Int32 table_format_version,
    const Poco::JSON::Array::Ptr & table_partition_specs,
    ExternalStorageCache & external_storages)
{
    auto referenced = collectSnapshotReferencedFiles(
        retained_snapshots, object_storage, persistent_table_components, context, log, current_schema_id, table_format_version,
        table_partition_specs, "expire_snapshots", external_storages, /* include_deleted_entries */ false);

    SnapshotReferencedFiles retained;
    for (const auto & path : referenced.manifest_list_paths)
        retained.manifest_list_paths.insert(resolveExistingFileIdentity(
            path, object_storage, persistent_table_components, context, external_storages));
    for (const auto & path : referenced.manifest_paths)
        retained.manifest_paths.insert(resolveExistingFileIdentity(
            path, object_storage, persistent_table_components, context, external_storages));
    for (const auto & path : referenced.data_file_paths)
        retained.data_file_paths.insert(resolveFileIdentity(
            path, object_storage, persistent_table_components, context, external_storages));
    return retained;
}

struct ExpiredFile
{
    Iceberg::IcebergPathFromMetadata path;
    FileCategory category;
};
using ExpiredFiles = std::vector<ExpiredFile>;

void countFile(ExpireSnapshotsResult & result, FileCategory category)
{
    switch (category)
    {
        case FileCategory::DATA_FILE:            ++result.deleted_data_files_count; break;
        case FileCategory::POSITION_DELETE_FILE: ++result.deleted_position_delete_files_count; break;
        case FileCategory::EQUALITY_DELETE_FILE: ++result.deleted_equality_delete_files_count; break;
        case FileCategory::MANIFEST_FILE:        ++result.deleted_manifest_files_count; break;
        case FileCategory::MANIFEST_LIST:        ++result.deleted_manifest_lists_count; break;
        case FileCategory::STATISTICS_FILE:      ++result.deleted_statistics_files_count; break;
        case FileCategory::METADATA_JSON:
            throw Exception(ErrorCodes::LOGICAL_ERROR, "expire_snapshots does not delete metadata files");
    }
}

ExpiredFiles collectExpiredFiles(
    const std::vector<Iceberg::IcebergPathFromMetadata> & expired_manifest_list_paths,
    const std::vector<Iceberg::IcebergPathFromMetadata> & expired_statistics_paths,
    const SnapshotReferencedFiles & retained,
    ObjectStoragePtr object_storage,
    const PersistentTableComponents & persistent_table_components,
    ContextPtr context,
    LoggerPtr log,
    Int32 current_schema_id,
    Int32 table_format_version,
    ExternalStorageCache & external_storages,
    const Poco::JSON::Array::Ptr & table_partition_specs)
{
    /// Metadata may spell one storage object in several ways, so files are matched by the storage object they name
    /// (see `resolveFileIdentity`); `retained` already holds such identities.
    std::set<Iceberg::IcebergPathFromMetadata> seen_expired_manifest_list_paths;
    std::set<Iceberg::IcebergPathFromMetadata> seen_expired_manifest_paths;
    std::set<Iceberg::IcebergPathFromMetadata> seen_expired_file_paths;

    ExpiredFiles result;
    for (const auto & manifest_list_path : expired_manifest_list_paths)
    {
        throwIfQueryCancelled(context, "expire_snapshots");
        Iceberg::IcebergPathFromMetadata manifest_list_id;
        try
        {
            manifest_list_id = resolveExistingFileIdentity(
                manifest_list_path, object_storage, persistent_table_components, context, external_storages);
        }
        catch (...)
        {
            tryLogCurrentException(log, fmt::format("Failed to resolve manifest list {}", manifest_list_path));
            throw;
        }
        if (retained.manifest_list_paths.contains(manifest_list_id))
            continue;

        if (seen_expired_manifest_list_paths.contains(manifest_list_id))
            continue;

        ManifestFileCacheKeys manifest_keys;
        try
        {
            manifest_keys = getManifestList(object_storage, persistent_table_components, context, manifest_list_path, log, external_storages);
        }
        catch (...)
        {
            tryLogCurrentException(log, fmt::format("Failed to read manifest list {}", manifest_list_path));
            throw;
        }

        for (const auto & manifest_entry : manifest_keys)
        {
            throwIfQueryCancelled(context, "expire_snapshots");
            Iceberg::IcebergPathFromMetadata manifest_id;
            try
            {
                manifest_id = resolveExistingFileIdentity(
                    manifest_entry.manifest_file_path, object_storage, persistent_table_components, context, external_storages);
            }
            catch (...)
            {
                tryLogCurrentException(log, fmt::format("Failed to resolve manifest file {}", manifest_entry.manifest_file_path));
                throw;
            }
            if (retained.manifest_paths.contains(manifest_id))
                continue;

            if (seen_expired_manifest_paths.contains(manifest_id))
                continue;

            try
            {
                auto entries_handle = getManifestFileEntriesHandle(
                    object_storage, persistent_table_components, context, log,
                    manifest_entry, current_schema_id, table_format_version, external_storages, table_partition_specs);

                for (const auto & entry : entries_handle.getFilesWithoutDeleted(FileContentType::DATA))
                {
                    auto id = resolveFileIdentity(entry->parsed_entry->file_path_key, object_storage, persistent_table_components, context, external_storages);
                    if (!retained.data_file_paths.contains(id) && seen_expired_file_paths.insert(id).second)
                        result.push_back({entry->parsed_entry->file_path_key, FileCategory::DATA_FILE});
                }
                for (const auto & entry : entries_handle.getFilesWithoutDeleted(FileContentType::POSITION_DELETE))
                {
                    auto id = resolveFileIdentity(entry->parsed_entry->file_path_key, object_storage, persistent_table_components, context, external_storages);
                    if (!retained.data_file_paths.contains(id) && seen_expired_file_paths.insert(id).second)
                        result.push_back({entry->parsed_entry->file_path_key, FileCategory::POSITION_DELETE_FILE});
                }
                for (const auto & entry : entries_handle.getFilesWithoutDeleted(FileContentType::EQUALITY_DELETE))
                {
                    auto id = resolveFileIdentity(entry->parsed_entry->file_path_key, object_storage, persistent_table_components, context, external_storages);
                    if (!retained.data_file_paths.contains(id) && seen_expired_file_paths.insert(id).second)
                        result.push_back({entry->parsed_entry->file_path_key, FileCategory::EQUALITY_DELETE_FILE});
                }
            }
            catch (...)
            {
                tryLogCurrentException(log, fmt::format("Failed to read manifest file {}", manifest_entry.manifest_file_path));
                throw;
            }

            seen_expired_manifest_paths.insert(manifest_id);
            result.push_back({manifest_entry.manifest_file_path, FileCategory::MANIFEST_FILE});
        }

        seen_expired_manifest_list_paths.insert(manifest_list_id);
        result.push_back({manifest_list_path, FileCategory::MANIFEST_LIST});
    }

    for (const auto & path : expired_statistics_paths)
    {
        auto id = resolveFileIdentity(path, object_storage, persistent_table_components, context, external_storages);
        if (!retained.data_file_paths.contains(id) && seen_expired_file_paths.insert(id).second)
            result.push_back({path, FileCategory::STATISTICS_FILE});
    }
    return result;
}

std::vector<Iceberg::IcebergPathFromMetadata> collectExternalExpiredFiles(
    const ExpiredFiles & files,
    ObjectStoragePtr object_storage,
    const PersistentTableComponents & persistent_table_components,
    ContextPtr context,
    ExternalStorageCache & external_storages)
{
    std::vector<Iceberg::IcebergPathFromMetadata> external;
    for (const auto & [file_path, _] : files)
    {
        auto [storage_to_use, key_in_storage] = resolveObjectStorageForPath(
            persistent_table_components.path_resolver.getTableLocation(), file_path.serialize(), object_storage,
            external_storages, context, persistent_table_components.path_resolver);

        if (!isObjectInTableDirectory(
                storage_to_use, key_in_storage, object_storage, persistent_table_components.table_path))
            external.push_back(file_path);
    }
    return external;
}

/// The paths of the `statistics` and `partition-statistics` entries whose snapshot is in `snapshot_ids`, or with
/// `!expired`, is not.
std::vector<Iceberg::IcebergPathFromMetadata> collectStatisticsPaths(
    const Poco::JSON::Object::Ptr & metadata, const std::set<Int64> & snapshot_ids, bool expired)
{
    std::vector<Iceberg::IcebergPathFromMetadata> paths;
    for (const char * field : {Iceberg::f_statistics, Iceberg::f_partition_statistics})
    {
        const auto entries = metadata->getArray(field);
        for (UInt32 i = 0; entries && i < entries->size(); ++i)
        {
            const auto entry = entries->getObject(i);
            if (snapshot_ids.contains(entry->getValue<Int64>(Iceberg::f_metadata_snapshot_id)) == expired)
                paths.push_back(Iceberg::IcebergPathFromMetadata::deserialize(entry->getValue<String>(Iceberg::f_statistics_path)));
        }
    }
    return paths;
}

void removeExpiredStatisticsEntries(Poco::JSON::Object::Ptr metadata, const std::set<Int64> & expired_snapshot_ids)
{
    for (const char * field : {Iceberg::f_statistics, Iceberg::f_partition_statistics})
    {
        const auto entries = metadata->getArray(field);
        if (!entries)
            continue;
        Poco::JSON::Array::Ptr retained_entries = new Poco::JSON::Array;
        for (UInt32 i = 0; i < entries->size(); ++i)
        {
            const auto entry = entries->getObject(i);
            if (!expired_snapshot_ids.contains(entry->getValue<Int64>(Iceberg::f_metadata_snapshot_id)))
                retained_entries->add(entry);
        }
        metadata->set(field, retained_entries);
    }
}

// ---------------------------------------------------------------------------
// Snapshot partitioning
// ---------------------------------------------------------------------------

void trimSnapshotLog(
    Poco::JSON::Object::Ptr metadata,
    const std::set<Int64> & expired_snapshot_ids)
{
    if (!metadata->has(Iceberg::f_snapshot_log))
        return;

    auto snapshot_log = metadata->get(Iceberg::f_snapshot_log).extract<Poco::JSON::Array::Ptr>();
    Int32 suffix_start = static_cast<Int32>(snapshot_log->size());
    for (Int32 j = static_cast<Int32>(snapshot_log->size()) - 1; j >= 0; --j)
    {
        auto entry = snapshot_log->getObject(static_cast<UInt32>(j));
        Int64 snap_id = entry->getValue<Int64>(Iceberg::f_metadata_snapshot_id);
        if (expired_snapshot_ids.contains(snap_id))
            break;
        suffix_start = j;
    }
    Poco::JSON::Array::Ptr retained_log = new Poco::JSON::Array;
    for (UInt32 j = static_cast<UInt32>(suffix_start); j < snapshot_log->size(); ++j)
        retained_log->add(snapshot_log->getObject(j));
    metadata->set(Iceberg::f_snapshot_log, retained_log);
}

struct SnapshotPartition
{
    Poco::JSON::Array::Ptr retained_snapshots = new Poco::JSON::Array;
    std::set<Int64> expired_snapshot_ids;
    std::vector<Iceberg::IcebergPathFromMetadata> expired_manifest_list_paths;
};

SnapshotPartition partitionSnapshots(
    const Poco::JSON::Array::Ptr & snapshots,
    const std::set<Int64> & retention_retained_ids,
    std::optional<Int64> expire_before_ms)
{
    SnapshotPartition result;
    for (UInt32 i = 0; i < snapshots->size(); ++i)
    {
        auto snapshot = snapshots->getObject(i);
        Int64 snap_id = snapshot->getValue<Int64>(Iceberg::f_metadata_snapshot_id);
        Int64 snap_ts = snapshot->getValue<Int64>(Iceberg::f_timestamp_ms);

        bool is_retained_by_policy = retention_retained_ids.contains(snap_id);
        bool is_protected_by_fuse = expire_before_ms.has_value() && (snap_ts >= *expire_before_ms);

        if (is_retained_by_policy || is_protected_by_fuse)
        {
            result.retained_snapshots->add(snapshot);
        }
        else
        {
            result.expired_snapshot_ids.insert(snap_id);
            if (snapshot->has(Iceberg::f_manifest_list))
                result.expired_manifest_list_paths.push_back(
                    Iceberg::IcebergPathFromMetadata::deserialize(snapshot->getValue<String>(Iceberg::f_manifest_list)));
        }
    }
    return result;
}

SnapshotPartition partitionSnapshotsByIds(
    const Poco::JSON::Object::Ptr & metadata,
    const Poco::JSON::Array::Ptr & snapshots,
    const std::vector<Int64> & snapshot_ids,
    Int64 current_snapshot_id,
    std::optional<Int64> expire_before_ms)
{
    std::unordered_set<Int64> requested_ids(snapshot_ids.begin(), snapshot_ids.end());
    std::unordered_set<Int64> existing_ids;
    std::unordered_set<Int64> ref_protected_ids;
    SnapshotPartition result;

    if (metadata->has(Iceberg::f_refs))
    {
        auto refs = metadata->getObject(Iceberg::f_refs);
        for (const auto & ref_name : refs->getNames())
        {
            auto ref = refs->getObject(ref_name);
            if (ref->has(Iceberg::f_metadata_snapshot_id))
                ref_protected_ids.insert(ref->getValue<Int64>(Iceberg::f_metadata_snapshot_id));
        }
    }

    ref_protected_ids.insert(current_snapshot_id);

    for (UInt32 i = 0; i < snapshots->size(); ++i)
    {
        auto snapshot = snapshots->getObject(i);
        Int64 snap_id = snapshot->getValue<Int64>(Iceberg::f_metadata_snapshot_id);
        Int64 snap_ts = snapshot->getValue<Int64>(Iceberg::f_timestamp_ms);

        existing_ids.insert(snap_id);
        bool requested = requested_ids.contains(snap_id);
        bool is_protected_by_fuse = expire_before_ms.has_value() && (snap_ts >= *expire_before_ms);

        if (requested && ref_protected_ids.contains(snap_id))
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "expire_snapshots cannot expire snapshot {} because it is referenced by current snapshot, branch, or tag",
                snap_id);

        if (requested && !is_protected_by_fuse)
        {
            result.expired_snapshot_ids.insert(snap_id);
            if (snapshot->has(Iceberg::f_manifest_list))
                result.expired_manifest_list_paths.push_back(Iceberg::IcebergPathFromMetadata::deserialize(snapshot->getValue<String>(Iceberg::f_manifest_list)));
        }
        else
        {
            result.retained_snapshots->add(snapshot);
        }
    }

    for (Int64 requested_id : requested_ids)
    {
        if (!existing_ids.contains(requested_id))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "expire_snapshots snapshot id {} does not exist", requested_id);
    }

    return result;
}

// ---------------------------------------------------------------------------
// Metadata mutation + file deletion
// ---------------------------------------------------------------------------

void updateMetadataForExpiration(
    Poco::JSON::Object::Ptr metadata,
    const Strings & expired_ref_names,
    const Poco::JSON::Array::Ptr & retained_snapshots,
    const std::set<Int64> & expired_snapshot_ids)
{
    for (const auto & ref_name : expired_ref_names)
        metadata->getObject(Iceberg::f_refs)->remove(ref_name);

    metadata->set(Iceberg::f_snapshots, retained_snapshots);
    trimSnapshotLog(metadata, expired_snapshot_ids);
    removeExpiredStatisticsEntries(metadata, expired_snapshot_ids);

    auto now = std::chrono::system_clock::now();
    auto ms = duration_cast<std::chrono::milliseconds>(now.time_since_epoch());
    metadata->set(Iceberg::f_last_updated_ms, ms.count());
}

/// Counts only the files it deleted; a removal that throws or a kept anchor is counted in `failed_deletions_count` instead.
/// Keep a manifest or manifest list if any dependency survived deletion, so surviving files remain discoverable.
ExpireSnapshotsResult deleteExpiredFiles(
    const ExpiredFiles & files,
    const Iceberg::IcebergPathResolver & path_resolver,
    ObjectStoragePtr object_storage,
    const ContextPtr & context,
    LoggerPtr log,
    ExternalStorageCache & external_storages,
    size_t & deleted_files)
{
    ExpireSnapshotsResult result;
    bool manifest_incomplete = false;
    bool manifest_list_incomplete = false;

    for (const auto & [path, category] : files)
    {
        throwIfQueryCancelled(context, "expire_snapshots");
        const bool keep_anchor
            = (category == FileCategory::MANIFEST_FILE && manifest_incomplete)
            || (category == FileCategory::MANIFEST_LIST && manifest_list_incomplete);

        if (keep_anchor)
        {
            ++result.failed_deletions_count;
            LOG_WARNING(log, "Keeping {}: a file it references could not be deleted", path);
        }
        else
        {
            try
            {
                auto [storage_to_use, key_in_storage] = resolveObjectStorageForPath(
                    path_resolver.getTableLocation(), path.serialize(), object_storage, external_storages, context,
                    path_resolver);
                storage_to_use->removeObjectIfExists(StoredObject(key_in_storage));
                ++deleted_files;
                countFile(result, category);
                LOG_DEBUG(log, "Deleted expired file {}", path);
            }
            catch (...)
            {
                /// The request also fails when the query is stopped.
                throwIfQueryCancelled(context, "expire_snapshots");
                ++result.failed_deletions_count;
                LOG_WARNING(log, "Failed to delete file {}: {}", path, getCurrentExceptionMessage(false));

                if (category != FileCategory::MANIFEST_FILE && category != FileCategory::MANIFEST_LIST)
                    manifest_incomplete = true;
                manifest_list_incomplete = true;
            }
        }

        if (category == FileCategory::MANIFEST_FILE)
            manifest_incomplete = false;
        else if (category == FileCategory::MANIFEST_LIST)
            manifest_list_incomplete = false;
    }
    throwIfQueryCancelled(context, "expire_snapshots");
    return result;
}

}


// ---------------------------------------------------------------------------
// Public: expireSnapshots orchestration
// ---------------------------------------------------------------------------

ExpireSnapshotsResult expireSnapshots(
    const ExpireSnapshotsOptions & options,
    ContextPtr context,
    ObjectStoragePtr object_storage,
    const DataLakeStorageSettings & data_lake_settings,
    const PersistentTableComponents & persistent_table_components,
    const String & write_format,
    std::shared_ptr<DataLake::ICatalog> catalog,
    const String & table_name,
    ExternalStorageCache & external_storages)
{
    auto common_path = persistent_table_components.table_path;
    if (!common_path.starts_with('/'))
        common_path = "/" + common_path;

    /// A transactional catalog writes the metadata itself: the removal of the snapshots is committed as a set of
    /// updates to it instead of a new metadata file.
    const bool catalog_commits_metadata = catalog && catalog->isTransactional();

    int max_retries = MAX_TRANSACTION_RETRIES;
    for (--max_retries; max_retries > 0; --max_retries)
    {
        throwIfQueryCancelled(context, "expire_snapshots");
        FileNamesGenerator filename_generator(
            persistent_table_components.path_resolver.getTableLocation(),
            /* use_uuid_in_metadata */ catalog != nullptr,
            CompressionMethod::None,
            write_format);
        auto log = getLogger("IcebergExpireSnapshots");
        auto [last_version, metadata_path, compression_method, base_catalog_metadata_location] = getLatestMetadataFileAndVersionWithCatalog(
            object_storage,
            catalog,
            table_name,
            persistent_table_components.table_path,
            data_lake_settings,
            persistent_table_components.metadata_cache,
            context,
            log.get(),
            persistent_table_components.table_uuid,
            persistent_table_components.metadata_compression_method);

        filename_generator.setVersion(last_version + 1);
        filename_generator.setCompressionMethod(compression_method);

        auto metadata = deepCopy(getMetadataJSONObject(
            metadata_path,
            object_storage,
            persistent_table_components.metadata_cache,
            context,
            log,
            persistent_table_components.table_uuid));

        if (metadata->getValue<Int32>(f_format_version) < 2)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "expire_snapshots is supported only for the second version of iceberg format");
        persistent_table_components.schema_processor->registerMetadata(metadata);

        if (!metadata->has(Iceberg::f_current_snapshot_id) || metadata->isNull(Iceberg::f_current_snapshot_id))
        {
            LOG_INFO(log, "No snapshots to expire (table has no current snapshot)");
            return {.dry_run = options.dry_run};
        }

        Int64 current_snapshot_id = metadata->getValue<Int64>(Iceberg::f_current_snapshot_id);
        if (current_snapshot_id < 0)
        {
            LOG_INFO(log, "No snapshots to expire (table has no current snapshot)");
            return {.dry_run = options.dry_run};
        }

        auto snapshots = metadata->get(Iceberg::f_snapshots).extract<Poco::JSON::Array::Ptr>();
        auto now_ms = duration_cast<std::chrono::milliseconds>(std::chrono::system_clock::now().time_since_epoch()).count();

        Strings expired_ref_names;
        SnapshotPartition partition;
        if (options.snapshot_ids.has_value())
        {
            partition = partitionSnapshotsByIds(metadata, snapshots, *options.snapshot_ids, current_snapshot_id, options.expire_before_ms);
        }
        else
        {
            auto policy = readRetentionPolicy(metadata, context, options);
            SnapshotGraph graph(snapshots);
            auto [retention_retained_ids, retention_expired_ref_names] = applyRetentionPolicy(metadata, current_snapshot_id, graph, policy, now_ms);
            expired_ref_names = std::move(retention_expired_ref_names);
            partition = partitionSnapshots(snapshots, retention_retained_ids, options.expire_before_ms);
        }

        if (partition.expired_snapshot_ids.empty())
        {
            LOG_INFO(log, "No snapshots to expire");
            return {.dry_run = options.dry_run};
        }
        LOG_INFO(log, "Expiring {} snapshots", partition.expired_snapshot_ids.size());

        Int32 current_schema_id = metadata->getValue<Int32>(Iceberg::f_current_schema_id);

        const auto expired_statistics_paths = collectStatisticsPaths(metadata, partition.expired_snapshot_ids, /*expired=*/ true);

        /// The files of the expired snapshots that none of `retained_snapshots` and `retained_statistics_paths` references.
        auto collect_expired_files = [&](const Poco::JSON::Array::Ptr & retained_snapshots,
                                         const std::vector<Iceberg::IcebergPathFromMetadata> & retained_statistics_paths,
                                         Int32 table_format_version,
                                         const Poco::JSON::Array::Ptr & table_partition_specs)
        {
            auto retained = collectRetainedFiles(
                retained_snapshots, object_storage, persistent_table_components, context, log, current_schema_id,
                table_format_version, table_partition_specs, external_storages);
            /// A Puffin file can hold both deletion vectors and statistics.
            for (const auto & path : retained_statistics_paths)
                retained.data_file_paths.insert(
                    resolveFileIdentity(path, object_storage, persistent_table_components, context, external_storages));
            auto expired = collectExpiredFiles(
                partition.expired_manifest_list_paths, expired_statistics_paths, retained, object_storage, persistent_table_components,
                context, log, current_schema_id, table_format_version, external_storages, table_partition_specs);

            auto external_expired_files = collectExternalExpiredFiles(
                expired, object_storage, persistent_table_components, context, external_storages);
            if (!external_expired_files.empty())
            {
                constexpr size_t max_files_to_name = 10;
                auto named = external_expired_files;
                if (named.size() > max_files_to_name)
                    named.resize(max_files_to_name);

                throw Exception(
                    ErrorCodes::NOT_IMPLEMENTED,
                    "expire_snapshots is not supported for Iceberg tables that reference files outside the table's "
                    "base directory (found {} such expired file(s), including: {}): expiration deletes the files it "
                    "drops from the metadata, and a file outside the table location may be owned or shared by "
                    "something else. Aborting to avoid deleting it",
                    external_expired_files.size(),
                    fmt::join(named, ", "));
            }
            return expired;
        };

        /// Collected before the commit, so that a failure to read the retained snapshots or an external expired file
        /// fails the whole request. A transactional catalog returns the snapshots it retains only with the commit, so
        /// the files are collected again after it from the committed metadata.
        auto expired_files = collect_expired_files(
            partition.retained_snapshots,
            collectStatisticsPaths(metadata, partition.expired_snapshot_ids, /*expired=*/ false),
            metadata->getValue<Int32>(Iceberg::f_format_version),
            Iceberg::tryGetPartitionSpecs(metadata));

        if (options.dry_run)
        {
            LOG_INFO(log, "Dry-run mode: skip metadata commit and file deletion");
            ExpireSnapshotsResult result{.dry_run = true};
            for (const auto & file : expired_files)
                countFile(result, file.category);
            return result;
        }

        throwIfQueryCancelled(context, "expire_snapshots");

        Poco::JSON::Object::Ptr committed_metadata;
        if (catalog_commits_metadata)
        {
            const auto & [namespace_name, parsed_table_name] = DataLake::parseTableName(table_name);
            committed_metadata = catalog->removeSnapshots(
                namespace_name,
                parsed_table_name,
                metadata,
                std::vector<Int64>(partition.expired_snapshot_ids.begin(), partition.expired_snapshot_ids.end()),
                expired_ref_names);
            if (!committed_metadata)
            {
                LOG_WARNING(log, "Catalog commit conflict during expire_snapshots, retrying ({} retries left)", max_retries);
                continue;
            }
            persistent_table_components.schema_processor->registerMetadata(committed_metadata);
        }
        else
        {
            updateMetadataForExpiration(metadata, expired_ref_names, partition.retained_snapshots, partition.expired_snapshot_ids);

            auto metadata_info = filename_generator.generateMetadataPathWithInfo();
            appendToMetadataLog(
                metadata,
                metadata_info.path.serialize(),
                metadata->getValue<Int64>(Iceberg::f_last_updated_ms),
                context->getSettingsRef()[Setting::iceberg_metadata_previous_versions_max]);
            std::string json_representation = stringifyJSON(metadata, 4);
            auto hint_path = filename_generator.generateVersionHint();
            if (!writeMetadataFileAndVersionHint(
                    persistent_table_components.path_resolver,
                    metadata_info,
                    json_representation,
                    hint_path,
                    object_storage,
                    context,
                    data_lake_settings[DataLakeStorageSetting::iceberg_use_version_hint]))
            {
                LOG_WARNING(log, "Metadata commit conflict during expire_snapshots, retrying ({} retries left)", max_retries);
                continue;
            }

            if (catalog)
            {
                auto catalog_filename = persistent_table_components.path_resolver.resolveForCatalog(metadata_info.path);
                const auto & [namespace_name, parsed_table_name] = DataLake::parseTableName(table_name);
                /// Nothing is deleted yet, so a conflict is retried like the metadata file conflict above.
                if (!catalog->updateMetadata(namespace_name, parsed_table_name, catalog_filename, base_catalog_metadata_location, nullptr, metadata))
                {
                    if (!catalog->isTransactional())
                        removeRejectedMetadataFile(persistent_table_components.path_resolver, metadata_info, object_storage);
                    LOG_WARNING(log, "Catalog commit conflict during expire_snapshots, retrying ({} retries left)", max_retries);
                    continue;
                }
            }
        }
        persistent_table_components.invalidateMetadataCache();

        size_t deleted_files = 0;
        ExpireSnapshotsResult result;
        try
        {
            /// The snapshots the committed metadata retains, not `partition.retained_snapshots`: the catalog may have
            /// committed snapshots without a reference since `metadata` was read, e.g. staged ones, which can
            /// reference the files of the expired snapshots.
            if (committed_metadata)
                expired_files = collect_expired_files(
                    committed_metadata->has(Iceberg::f_snapshots) ? committed_metadata->getArray(Iceberg::f_snapshots)
                                                                  : Poco::JSON::Array::Ptr(new Poco::JSON::Array),
                    collectStatisticsPaths(committed_metadata, {}, /*expired=*/ false),
                    committed_metadata->getValue<Int32>(Iceberg::f_format_version),
                    Iceberg::tryGetPartitionSpecs(committed_metadata));

            LOG_INFO(log, "Deleting {} expired files for {} expired snapshots", expired_files.size(), partition.expired_snapshot_ids.size());
            result = deleteExpiredFiles(
                expired_files, persistent_table_components.path_resolver, object_storage, context, log, external_storages,
                deleted_files);
        }
        catch (Exception & e)
        {
            e.addMessage(
                "expire_snapshots stopped after committing the removal of {} snapshots and deleting {} of their files; "
                "the files it did not delete are no longer referenced, and remove_orphan_files can delete them",
                partition.expired_snapshot_ids.size(), deleted_files);
            throw;
        }
        LOG_INFO(log, "Expired {} snapshots, deleted {} of {} files ({} failed)", partition.expired_snapshot_ids.size(),
            expired_files.size() - result.failed_deletions_count, expired_files.size(), result.failed_deletions_count);

        return result;
    }

    if (max_retries == 0)
        throw Exception(ErrorCodes::LIMIT_EXCEEDED, "Too many unsuccessful retries to expire iceberg snapshots");

    UNREACHABLE();
}


// ---------------------------------------------------------------------------
// Public: executeExpireSnapshots (entry point from ALTER TABLE ... EXECUTE)
// ---------------------------------------------------------------------------

Pipe executeExpireSnapshots(
    const ASTPtr & args,
    ContextPtr context,
    ObjectStoragePtr object_storage,
    const DataLakeStorageSettings & data_lake_settings,
    const PersistentTableComponents & persistent_components,
    const String & write_format,
    std::shared_ptr<DataLake::ICatalog> catalog,
    const String & table_name,
    ExternalStorageCache & external_storages)
{
    auto parsed = makeSchema().parse(args);
    auto options = buildOptions(parsed);

    auto result = expireSnapshots(
        options,
        context,
        object_storage,
        data_lake_settings,
        persistent_components,
        write_format,
        catalog,
        table_name,
        external_storages);

    return resultToPipe(result);
}

}
}

#endif
