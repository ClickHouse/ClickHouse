#include <optional>
#include <config.h>
#include <Poco/Logger.h>
#include <Common/logger_useful.h>

#if USE_AVRO

#include <algorithm>
#include <charconv>
#include <cstddef>
#include <cstring>
#include <filesystem>
#include <limits>
#include <string>
#include <system_error>
#include <unordered_map>
#include <utility>
#include <vector>
#include <DataTypes/DataTypeDateTime64.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypesDecimal.h>
#include <DataTypes/DataTypesNumber.h>
#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>
#include <Disks/DiskObjectStorage/ObjectStorages/StoredObject.h>
#include <Disks/IStoragePolicy.h>
#include <IO/ReadHelpers.h>
#include <Interpreters/Context.h>
#include <Interpreters/Context_fwd.h>
#include <Storages/ObjectStorage/DataLakes/Common/Common.h>
#include <Storages/ObjectStorage/DataLakes/Paimon/PaimonClient.h>
#include <Storages/ObjectStorage/DataLakes/Paimon/PaimonTableSchema.h>
#include <Storages/ObjectStorage/StorageObjectStorageSettings.h>
#include <base/types.h>
#include <base/pathToString.h>
#include <Common/Exception.h>
#include <Common/assert_cast.h>

#include <Columns/ColumnString.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnsNumber.h>
#include <Columns/IColumn.h>
#include <DataTypes/DataTypeTuple.h>
#include <Formats/FormatFactory.h>
#include <Storages/ObjectStorage/DataLakes/Common/AvroForIcebergDeserializer.h>
#include <Storages/ObjectStorage/DataLakes/Paimon/Utils.h>
#include <Storages/ObjectStorage/Utils.h>
#include <boost/graph/properties.hpp>
#include <fmt/format.h>
#include <fmt/ranges.h>


using namespace Paimon;

namespace DB
{
namespace ErrorCodes
{
extern const int FILE_DOESNT_EXIST;
extern const int CANNOT_PARSE_NUMBER;
extern const int MEMORY_LIMIT_EXCEEDED;
extern const int QUERY_WAS_CANCELLED;
extern const int QUERY_WAS_CANCELLED_BY_CLIENT;
}

/// A valid `LATEST` contains one positive decimal `Int64` and fits well within this limit.
/// Use the same value as the minimum read buffer size so it is read in one underlying request.
constexpr size_t PAIMON_HINT_FILE_SIZE = 64;

namespace
{

Int64 parseSnapshotVersionFromPath(const String & relative_file_path)
{
    String file_name(relative_file_path.begin() + relative_file_path.find_last_of('/') + 1, relative_file_path.end());
    String version_string = file_name.substr(file_name.find(PAIMON_SNAPSHOT_PREFIX) + strlen(PAIMON_SNAPSHOT_PREFIX));
    Int64 current_version = 0;
    auto [_, ec] = std::from_chars(version_string.data(), version_string.data() + version_string.size(), current_version);
    if (ec != std::errc())
    {
        throw Exception(
            ErrorCodes::CANNOT_PARSE_NUMBER, "The Paimon snapshot file: {} version: {} is invalid.", file_name, version_string);
    }
    return current_version;
}

}

PaimonSnapshot::PaimonSnapshot(const Poco::JSON::Object::Ptr & json_object)
{
    Paimon::getValueFromJSON(id, json_object, "id");
    Paimon::getValueFromJSON(schema_id, json_object, "schemaId");
    Paimon::getValueFromJSON(base_manifest_list, json_object, "baseManifestList");
    Paimon::getValueFromJSON(delta_manifest_list, json_object, "deltaManifestList");
    Paimon::getValueFromJSON(commit_user, json_object, "commitUser");
    Paimon::getValueFromJSON(commit_identifier, json_object, "commitIdentifier");
    Paimon::getValueFromJSON(commit_kind, json_object, "commitKind");
    Paimon::getValueFromJSON(time_millis, json_object, "timeMillis");
    Paimon::getOptionalValueFromJSON(version, json_object, "version");
    Paimon::getOptionalValueFromJSON(index_manifest, json_object, "indexManifest");
    Paimon::getOptionalValueFromJSON(base_manifest_list_size, json_object, "baseManifestListSize");
    Paimon::getOptionalValueFromJSON(delta_manifest_list_size, json_object, "deltaManifestListSize");
    Paimon::getOptionalValueFromJSON(changelog_manifest_list, json_object, "changelogManifestList");
    Paimon::getOptionalValueFromJSON(changelog_manifest_list_size, json_object, "changelogManifestListSize");
    Paimon::getOptionalValueFromJSON(total_record_count, json_object, "totalRecordCount");
    Paimon::getOptionalValueFromJSON(delta_record_count, json_object, "deltaRecordCount");
    Paimon::getOptionalValueFromJSON(changelog_record_count, json_object, "changelogRecordCount");
    Paimon::getOptionalValueFromJSON(watermark, json_object, "watermark");
    Paimon::getOptionalValueFromJSON(statistics, json_object, "statistics");

    if (json_object->has("logOffsets"))
    {
        log_offsets = std::unordered_map<Int32, Int64>();
        auto inner_map_json = json_object->getObject("logOffsets");
        log_offsets->reserve(inner_map_json->size());
        for (const auto & inner_key : inner_map_json->getNames())
        {
            Int32 key = 0;
            auto [_, ec] = std::from_chars(inner_key.data(), inner_key.data() + inner_key.size(), key);
            if (ec != std::errc())
            {
                throw Exception(ErrorCodes::CANNOT_PARSE_NUMBER, "The Paimon snapshot logOffsets key: {} is invalid.", inner_key);
            }
            log_offsets->emplace(key, inner_map_json->getValue<Int64>(inner_key));
        }
    }
}

PaimonTableClient::PaimonTableClient(ObjectStoragePtr object_storage_, const String & table_location_, const DB::ContextPtr & context_)
    : WithContext(context_)
    , object_storage(object_storage_)
    , table_location(table_location_)
    , log(getLogger("PaimonTableClient"))
{}

ReadSettings PaimonTableClient::getPaimonMetadataReadSettings(bool disable_filesystem_cache) const
{
    auto read_settings = getContext()->getReadSettings();
    /// Do not utilize filesystem cache if more precise cache enabled.
    /// This mirrors the Iceberg pattern in StatelessMetadataFileGetter.cpp.
    if (disable_filesystem_cache)
        read_settings.enable_filesystem_cache = false;
    return read_settings;
}

std::pair<Int32, String> PaimonTableClient::getLatestTableSchemaInfo()
{
    /// list all schema files
    const auto listing = listPrefixNonRecursive(
        *object_storage,
        table_location,
        PAIMON_SCHEMA_DIR,
        "",
        [](const RelativePathWithMetadata & path_with_metadata)
        {
            String relative_path = path_with_metadata.relative_path;
            String file_name(relative_path.begin() + relative_path.find_last_of('/') + 1, relative_path.end());
            return file_name.starts_with(PAIMON_SCHEMA_PREFIX);
        });
    const auto & schema_files = listing.matched;
    if (schema_files.empty())
    {
        throw Exception(
            ErrorCodes::FILE_DOESNT_EXIST,
            "The metadata file for Paimon table with path {} doesn't exist. No schema file was found under {}, "
            "which held {}",
            table_location,
            listing.listed_prefix,
            describeListedObjects(listing.entries, listing.listed_prefix, MAX_REPORTED_LISTING_ENTRIES));
    }
    /// find max schema version
    std::vector<std::pair<UInt32, String>> schema_files_with_versions;
    schema_files_with_versions.reserve(schema_files.size());
    auto parse_version = [](const String & relative_file_path)
    {
        String file_name(relative_file_path.begin() + relative_file_path.find_last_of('/') + 1, relative_file_path.end());
        String version_string = file_name.substr(file_name.find(PAIMON_SCHEMA_PREFIX) + strlen(PAIMON_SCHEMA_PREFIX));
        size_t current_version = 0;
        auto [_, ec] = std::from_chars(version_string.data(), version_string.data() + version_string.size(), current_version);
        if (ec != std::errc())
        {
            throw Exception(
                ErrorCodes::CANNOT_PARSE_NUMBER, "The Paimon schema file: {} version: {} is invalid.", file_name, version_string);
        }
        return current_version;
    };
    for (const auto & path : schema_files)
    {
        schema_files_with_versions.emplace_back(std::make_pair(parse_version(path), path));
    }
    return *std::max_element(schema_files_with_versions.begin(), schema_files_with_versions.end());
}

std::pair<Int32, String> PaimonTableClient::getTableSchemaInfoById(Int32 schema_id) const
{
    std::filesystem::path schema_path
        = std::filesystem::path(table_location) / PAIMON_SCHEMA_DIR / fmt::format("{}{}", PAIMON_SCHEMA_PREFIX, schema_id);
    return {schema_id, pathToGenericString(schema_path)};
}

/// schema
Poco::JSON::Object::Ptr PaimonTableClient::getTableSchemaJSON(const std::pair<Int32, String> & schema_meta_info)
{
    const auto [max_schema_version, max_schema_path] = schema_meta_info;
    /// parse schema json
    RelativePathWithMetadata object_info(max_schema_path);
    auto context = getContext();
    auto read_settings = getPaimonMetadataReadSettings(/*disable_filesystem_cache=*/false);
    auto buf = createReadBuffer(object_info, object_storage, context, log, read_settings);
    String json_str;
    readJSONObjectPossiblyInvalid(json_str, *buf);
    Poco::JSON::Parser parser;
    Poco::Dynamic::Var json = parser.parse(json_str);
    const auto & shcema_json = json.extract<Poco::JSON::Object::Ptr>();

    return shcema_json;
}

std::optional<std::pair<Int64, String>> PaimonTableClient::getLatestTableSnapshotInfo()
{
    /// try to read latest hint
    Int64 snapshot_version{-1};
    String latest_snapshot_path;
    String latest_hint_path = pathToGenericString(std::filesystem::path(table_location) / PAIMON_SNAPSHOT_DIR / PAIMON_SNAPSHOT_LATEST_HINT);
    StoredObject latest_hint_object(latest_hint_path);
    try
    {
        if (object_storage->exists(latest_hint_object))
        {
            auto read_settings = getPaimonMetadataReadSettings(/*disable_filesystem_cache=*/true);
            read_settings.local_fs_settings.buffer_size
                = std::max(read_settings.local_fs_settings.buffer_size, PAIMON_HINT_FILE_SIZE);
            read_settings.remote_fs_settings.buffer_size
                = std::max(read_settings.remote_fs_settings.buffer_size, PAIMON_HINT_FILE_SIZE);

            auto hint_data
                = object_storage->readSmallObjectAndGetObjectMetadata(latest_hint_object, read_settings, PAIMON_HINT_FILE_SIZE);
            const String & hint_version_string = hint_data.data;
            {
                const auto * end = hint_version_string.data() + hint_version_string.size();
                auto [ptr, ec] = std::from_chars(hint_version_string.data(), end, snapshot_version);
                if (ec != std::errc() || ptr != end || snapshot_version <= 0 || snapshot_version == std::numeric_limits<Int64>::max())
                {
                    throw Exception(
                        ErrorCodes::CANNOT_PARSE_NUMBER, "The Paimon snapshot hint file content: {} is invalid.", hint_version_string);
                }
            }
            latest_snapshot_path
                = pathToGenericString(std::filesystem::path(table_location) / PAIMON_SNAPSHOT_DIR / (PAIMON_SNAPSHOT_PREFIX + std::to_string(snapshot_version)));
        }
    }
    catch (...)
    {
        LOG_WARNING(
            log, "Failed to read Paimon LATEST hint file, falling back to snapshot listing: {}", getCurrentExceptionMessage(false));
        snapshot_version = -1;
        latest_snapshot_path.clear();
    }

    /// check latest hint is real latest snapshot
    if (!latest_snapshot_path.empty())
    {
        Int64 next_snapshot_version = snapshot_version + 1;
        StoredObject snapshot_object(latest_snapshot_path);
        StoredObject next_snapshot_object(
            pathToGenericString(std::filesystem::path(table_location) / PAIMON_SNAPSHOT_DIR
            / (PAIMON_SNAPSHOT_PREFIX + std::to_string(next_snapshot_version))));
        if (object_storage->exists(snapshot_object) && !object_storage->exists(next_snapshot_object))
        {
            return std::make_pair(snapshot_version, latest_snapshot_path);
        }
    }

    // find real latest snapshot
    auto snapshot_files = listFilesNonRecursive(
        *object_storage,
        table_location,
        PAIMON_SNAPSHOT_DIR,
        [](const RelativePathWithMetadata & path_with_metadata)
        {
            String relative_path = path_with_metadata.relative_path;
            String file_name(relative_path.begin() + relative_path.find_last_of('/') + 1, relative_path.end());
            return file_name.starts_with(PAIMON_SNAPSHOT_PREFIX);
        });
    if (snapshot_files.empty())
        return std::nullopt;

    std::vector<std::pair<Int64, String>> snapshot_files_with_versions;
    snapshot_files_with_versions.reserve(snapshot_files.size());

    for (const auto & path : snapshot_files)
    {
        snapshot_files_with_versions.emplace_back(std::make_pair(parseSnapshotVersionFromPath(path), path));
    }
    return *std::max_element(snapshot_files_with_versions.begin(), snapshot_files_with_versions.end());
}

std::optional<Int64> PaimonTableClient::getEarliestSnapshotId()
{
    const auto snapshot_dir = std::filesystem::path(table_location) / PAIMON_SNAPSHOT_DIR;

    /// Returns the EARLIEST hint only when it agrees with the directory: it must point at an
    /// existing snapshot whose predecessor is already gone. nullopt if the hint is missing or stale.
    auto read_verified_earliest_hint = [&]() -> std::optional<Int64>
    {
        StoredObject earliest_hint_object(pathToGenericString(snapshot_dir / PAIMON_SNAPSHOT_EARLIEST_HINT));
        if (!object_storage->exists(earliest_hint_object))
            return std::nullopt;

        auto read_settings = getPaimonMetadataReadSettings(/*disable_filesystem_cache=*/true);
        read_settings.local_fs_settings.buffer_size
            = std::max(read_settings.local_fs_settings.buffer_size, PAIMON_HINT_FILE_SIZE);
        read_settings.remote_fs_settings.buffer_size
            = std::max(read_settings.remote_fs_settings.buffer_size, PAIMON_HINT_FILE_SIZE);

        auto hint_data = object_storage->readSmallObjectAndGetObjectMetadata(earliest_hint_object, read_settings, PAIMON_HINT_FILE_SIZE);
        const String & hint_version_string = hint_data.data;
        Int64 hinted_version = -1;
        const auto * end = hint_version_string.data() + hint_version_string.size();
        auto [ptr, ec] = std::from_chars(hint_version_string.data(), end, hinted_version);
        if (ec != std::errc() || ptr != end || hinted_version <= 0 || hinted_version == std::numeric_limits<Int64>::max())
        {
            throw Exception(
                ErrorCodes::CANNOT_PARSE_NUMBER, "The Paimon snapshot hint file content: {} is invalid.", hint_version_string);
        }

        StoredObject hinted_object(pathToGenericString(snapshot_dir / (PAIMON_SNAPSHOT_PREFIX + std::to_string(hinted_version))));
        StoredObject previous_object(pathToGenericString(snapshot_dir / (PAIMON_SNAPSHOT_PREFIX + std::to_string(hinted_version - 1))));
        if (object_storage->exists(hinted_object) && !object_storage->exists(previous_object))
            return hinted_version;
        return std::nullopt;
    };

    /// The hint is only a shortcut: whatever it says, the decision is the directory listing's
    /// when the hint cannot be used. So a hint that cannot be read or parsed (a transient error,
    /// the file being rewritten between the `exists` and the read, partially written content) is
    /// treated like a stale one. This does not fail open: if the storage itself is unavailable,
    /// the listing below throws, and the caller then leaves the cursor where it is.
    try
    {
        if (auto hinted_version = read_verified_earliest_hint())
            return hinted_version;
    }
    catch (...)
    {
        /// The query is going away, so there is no point in listing the directory.
        const auto code = getCurrentExceptionCode();
        if (code == ErrorCodes::QUERY_WAS_CANCELLED || code == ErrorCodes::QUERY_WAS_CANCELLED_BY_CLIENT
            || code == ErrorCodes::MEMORY_LIMIT_EXCEEDED)
            throw;

        LOG_WARNING(
            log, "Failed to use the Paimon EARLIEST hint file, falling back to snapshot listing: {}", getCurrentExceptionMessage(false));
    }

    /// The hint is missing, unusable or stale - the snapshot directory is the source of truth.
    auto snapshot_files = listFilesNonRecursive(
        *object_storage,
        table_location,
        PAIMON_SNAPSHOT_DIR,
        [](const RelativePathWithMetadata & path_with_metadata)
        {
            String relative_path = path_with_metadata.relative_path;
            String file_name(relative_path.begin() + relative_path.find_last_of('/') + 1, relative_path.end());
            return file_name.starts_with(PAIMON_SNAPSHOT_PREFIX);
        });
    if (snapshot_files.empty())
        return std::nullopt;

    Int64 earliest = std::numeric_limits<Int64>::max();
    for (const auto & path : snapshot_files)
        earliest = std::min(earliest, parseSnapshotVersionFromPath(path));
    return earliest;
}

PaimonSnapshot PaimonTableClient::getSnapshot(const std::pair<Int64, String> & snapshot_meta_info)
{
    /// read latest hint
    const auto [latest_snapshot_version, latest_snapshot_path] = snapshot_meta_info;

    /// read snapshot and parse
    RelativePathWithMetadata snapshot_object(latest_snapshot_path);
    auto context = getContext();
    auto read_settings = getPaimonMetadataReadSettings(/*disable_filesystem_cache=*/false);
    auto snapshot_buf = createReadBuffer(snapshot_object, object_storage, context, log, read_settings);
    String json_str;
    readJSONObjectPossiblyInvalid(json_str, *snapshot_buf);
    Poco::JSON::Parser parser;
    Poco::Dynamic::Var json = parser.parse(json_str);
    const auto & snapshot_json = json.extract<Poco::JSON::Object::Ptr>();
    return PaimonSnapshot(snapshot_json);
}

std::pair<std::vector<PaimonManifestFileMeta>, size_t> PaimonTableClient::getManifestMeta(const String & manifest_list_path, bool disable_filesystem_cache)
{
    /// read manifest list file
    Paimon::checkPathIsRelativeToTable(manifest_list_path, "manifest list");
    auto context = getContext();
    RelativePathWithMetadata relative_path(pathToGenericString(std::filesystem::path(table_location) / PAIMON_MANIFEST_DIR / manifest_list_path));
    auto read_settings = getPaimonMetadataReadSettings(disable_filesystem_cache);
    auto manifest_list_buf = createReadBuffer(relative_path, object_storage, context, log, read_settings);
    /// createReadBuffer fills relative_path.metadata->size_bytes via a HEAD request.
    size_t manifest_list_file_bytes = relative_path.metadata ? relative_path.metadata->size_bytes : 0;
    Iceberg::AvroForIcebergDeserializer manifest_list_deserializer(
        std::move(manifest_list_buf), Iceberg::IcebergPathFromMetadata::deserialize(manifest_list_path), getFormatSettings(getContext()));

    std::vector<PaimonManifestFileMeta> paimon_manifest_file_meta_vec;
    paimon_manifest_file_meta_vec.reserve(manifest_list_deserializer.rows());

    for (size_t i = 0; i < manifest_list_deserializer.rows(); ++i)
    {
        paimon_manifest_file_meta_vec.emplace_back(manifest_list_deserializer, "", i);
    }
    return {std::move(paimon_manifest_file_meta_vec), manifest_list_file_bytes};
}

PaimonManifest
PaimonTableClient::getDataManifest(String manifest_path, const PaimonTableSchema & table_schema, const String & partition_default_name, bool disable_filesystem_cache)
{
    Paimon::checkPathIsRelativeToTable(manifest_path, "manifest");
    String manifest_file_name(manifest_path.begin() + manifest_path.find_last_of('/') + 1, manifest_path.end());
    if (manifest_file_name.starts_with("index-manifest-"))
        return {};

    auto context = getContext();
    RelativePathWithMetadata object_info(pathToGenericString(std::filesystem::path(table_location) / PAIMON_MANIFEST_DIR / manifest_path));
    auto read_settings = getPaimonMetadataReadSettings(disable_filesystem_cache);
    auto manifest_buf = createReadBuffer(object_info, object_storage, context, log, read_settings);
    /// createReadBuffer fills object_info.metadata->size_bytes via a HEAD request.
    size_t manifest_file_bytes = object_info.metadata ? object_info.metadata->size_bytes : 0;
    Iceberg::AvroForIcebergDeserializer manifest_deserializer(std::move(manifest_buf), Iceberg::IcebergPathFromMetadata::deserialize(manifest_path), getFormatSettings(getContext()));

    PaimonManifest paimon_manifest;
    paimon_manifest.file_bytes_size = manifest_file_bytes;
    paimon_manifest.entries.reserve(manifest_deserializer.rows());
    for (size_t i = 0; i < manifest_deserializer.rows(); ++i)
    {
        paimon_manifest.entries.emplace_back(manifest_deserializer, "", i, table_schema, partition_default_name);
    }
    return paimon_manifest;
}

PaimonIndexManifest PaimonTableClient::getIndexManifest(const String & index_manifest_path, bool disable_filesystem_cache)
{
    Paimon::checkPathIsRelativeToTable(index_manifest_path, "index manifest");
    auto context = getContext();
    RelativePathWithMetadata object_info(pathToGenericString(std::filesystem::path(table_location) / PAIMON_MANIFEST_DIR / index_manifest_path));
    auto read_settings = getPaimonMetadataReadSettings(disable_filesystem_cache);
    auto index_manifest_buf = createReadBuffer(object_info, object_storage, context, log, read_settings);
    Iceberg::AvroForIcebergDeserializer index_manifest_deserializer(
        std::move(index_manifest_buf), Iceberg::IcebergPathFromMetadata::deserialize(index_manifest_path), getFormatSettings(context));

    for (size_t i = 0; i < index_manifest_deserializer.rows(); ++i)
    {
        /// When compaction removes the last deletion vector of a bucket, Paimon writes an empty index file for it.
        if (index_manifest_deserializer.getValueFromRowByName(i, COLUMN_PAIMON_INDEX_MANIFEST_INDEX_TYPE, TypeIndex::String).safeGet<String>()
                == PAIMON_DELETION_VECTORS_INDEX
            && index_manifest_deserializer.getValueFromRowByName(i, COLUMN_PAIMON_INDEX_MANIFEST_ROW_COUNT, TypeIndex::Int64).safeGet<Int64>() > 0)
            return {.has_deletion_vectors = true};
    }
    return {};
}

}

#endif
