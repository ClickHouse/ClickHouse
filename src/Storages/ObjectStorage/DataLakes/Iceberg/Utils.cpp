
#include <charconv>
#include <memory>
#include <ranges>
#include <set>
#include <string>
#include <unordered_set>
#include <config.h>
#include <Core/ColumnsWithTypeAndName.h>
#include <Core/Settings.h>
#include <Core/TypeId.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeCustom.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypesDecimal.h>
#include <Common/assert_cast.h>
#include <Common/typeid_cast.h>
#include <Common/logger_useful.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/NestedUtils.h>
#include <IO/CompressionMethod.h>
#include <IO/ReadBufferFromString.h>
#include <Interpreters/Context_fwd.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTOrderByElement.h>
#include <Storages/ColumnsDescription.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergFieldParseHelpers.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergTableStateSnapshot.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergWrites.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/StatelessMetadataFileGetter.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/PersistentTableComponents.h>
#include <base/getThreadId.h>
#include <base/types.h>
#include <base/pathToString.h>
#include <Poco/Dynamic/Var.h>
#include <Poco/JSON/Array.h>
#include <Poco/JSON/Object.h>
#include <Poco/JSON/Stringifier.h>
#include <Poco/UUID.h>
#include <Poco/UUIDGenerator.h>
#include <Common/DateLUT.h>
#include <Common/ElapsedTimeProfileEventIncrement.h>
#include <Common/ErrnoException.h>
#include <Common/FailPoint.h>
#include <Common/LockMemoryExceptionInThread.h>
#include <Common/Stopwatch.h>
#include <Common/quoteString.h>
#include <Core/ColumnWithTypeAndName.h>
#include <DataTypes/DataTypesNumber.h>
#include <Disks/DiskObjectStorage/ObjectStorages/Cached/CachedObjectStorage.h>
#include <Disks/IStoragePolicy.h>
#include <Formats/FormatSettings.h>
#include <Functions/FunctionFactory.h>
#include <Interpreters/convertFieldToType.h>
#include <Interpreters/sortBlock.h>
#include <Poco/String.h>
#include <Planner/AnalyzeExpression.h>

#if USE_AVRO

#include <Processors/Formats/Impl/AvroRowInputFormat.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/Utils.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/Constant.h>
#include <IO/ReadHelpers.h>
#include <filesystem>
#include <regex>

#include <Databases/DataLake/Common.h>
#include <Databases/DataLake/ICatalog.h>
#include <Interpreters/Context.h>
#include <Parsers/StorageID.h>
#include <Storages/ObjectStorage/DataLakes/Common/Common.h>
#include <Storages/ObjectStorage/DataLakes/DataLakeStorageSettings.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergMetadataFilesCache.h>
#include <Storages/ObjectStorage/StorageObjectStorageSource.h>
#include <Storages/ObjectStorage/Utils.h>

#if USE_AWS_S3
#include <IO/S3Common.h>
#include <IO/S3/getObjectInfo.h>
#endif


using namespace DB;


#include <Columns/IColumn.h>

namespace DB::ErrorCodes
{
extern const int FILE_DOESNT_EXIST;
extern const int BAD_ARGUMENTS;
extern const int ICEBERG_SPECIFICATION_VIOLATION;
extern const int LOGICAL_ERROR;
extern const int UNSUPPORTED_METHOD;
extern const int READONLY;
extern const int ICEBERG_COMMIT_STATE_UNKNOWN;
extern const int NOT_IMPLEMENTED;
extern const int FILE_ALREADY_EXISTS;
extern const int STALE_VERSION;
extern const int S3_ERROR;
extern const int CANNOT_WRITE_TO_FILE;
extern const int ICEBERG_COMMIT_REJECTED;
extern const int NETWORK_ERROR;
}

namespace DB::FailPoints
{
extern const char iceberg_writes_fail_version_hint_after_publication[];
}

namespace DB::DataLakeStorageSetting
{
    extern const DataLakeStorageSettingsString iceberg_metadata_file_path;
    extern const DataLakeStorageSettingsString iceberg_metadata_table_uuid;
    extern const DataLakeStorageSettingsBool iceberg_recent_metadata_file_by_last_updated_ms_field;
    extern const DataLakeStorageSettingsBool iceberg_use_version_hint;
    extern const DataLakeStorageSettingsNonZeroUInt64 iceberg_format_version;
}

namespace DB::Setting
{
extern const SettingsString iceberg_metadata_compression_method;
}

namespace ProfileEvents
{
    extern const Event IcebergVersionHintUsed;
    extern const Event IcebergVersionHintReadMicroseconds;
    extern const Event IcebergMetadataJSONReads;
    extern const Event IcebergMetadataJSONReadMicroseconds;
    extern const Event IcebergMetadataJSONParses;
    extern const Event IcebergMetadataJSONParsedBytes;
    extern const Event IcebergMetadataJSONParseMicroseconds;
    extern const Event IcebergMetadataJSONValidations;
}

namespace DB::Setting
{
    extern const SettingsBool iceberg_list_only_v_prefixed_metadata_files;
    extern const SettingsUInt64 iceberg_metadata_staleness_ms;
    extern const SettingsMaxThreads max_generic_compression_threads;
    extern const SettingsUInt64 output_format_compression_level;
}

/// Hard to imagine a hint file larger than 10 MB
static constexpr size_t MAX_HINT_FILE_SIZE = 10 * 1024 * 1024;
static constexpr auto MAX_TRANSACTION_RETRIES = 1000;

static constexpr size_t MAX_LIST_RETRIES = 5;

namespace DB::Iceberg
{

void useUTCForORCTimestamps(FormatSettings & settings)
{
    settings.orc.reader_time_zone_name = "UTC";
    settings.orc.writer_time_zone_name = "UTC";
}

using namespace DB;

/// Best-effort heuristic based on ClickHouse naming conventions.
/// Files produced by other engines (Spark, Flink, Trino) may use different
/// patterns and fall through to DATA_FILE; this only affects per-category
/// reporting metrics, not deletion safety.
FileCategory inspectFileCategory(const String & relative_path)
{
    if (relative_path.contains("/metadata/") || relative_path.starts_with("metadata/"))
    {
        if (relative_path.contains(".metadata.json"))
            return FileCategory::METADATA_JSON;
        if (relative_path.ends_with(".avro"))
        {
            if (relative_path.contains("snap-"))
                return FileCategory::MANIFEST_LIST;
            return FileCategory::MANIFEST_FILE;
        }
        if (relative_path.ends_with(".puffin") || relative_path.ends_with(".stats"))
            return FileCategory::STATISTICS_FILE;
    }

    if (relative_path.contains("eq-del"))
        return FileCategory::EQUALITY_DELETE_FILE;

    if (relative_path.contains("-deletes.parquet") || relative_path.contains("-delete-"))
        return FileCategory::POSITION_DELETE_FILE;

    return FileCategory::DATA_FILE;
}

CompressionMethod getCompressionMethodFromMetadataFile(const String & path)
{
    constexpr std::string_view metadata_suffix = ".metadata.json";

    auto compression_method = chooseCompressionMethod(path, "auto");

    /// NOTE you will be surprised, but some metadata files store compression not in the end of the file name,
    /// but somewhere in the middle of the file name, before metadata.json suffix.
    /// Maybe history of Iceberg metadata files is not so long, but it is already full of surprises.
    /// Example of weird engineering decisions: 00000-85befd5a-69c7-46d4-bca6-cfbd67f0f7e6.gz.metadata.json
    if (compression_method == CompressionMethod::None && path.ends_with(metadata_suffix))
        compression_method = chooseCompressionMethod(path.substr(0, path.size() - metadata_suffix.size()), "auto");

    return compression_method;
}


static bool isTemporaryMetadataFile(const String & file_name)
{
    auto string_position = file_name.find_first_of('.');
    if (string_position == String::npos)
        return true;
    String substring = String(file_name.begin(), file_name.begin() + string_position);
    return Poco::UUID{}.tryParse(substring);
}

/// True for `v<N>.metadata.json`, the only scheme whose file name is itself the compare-and-set:
/// aiming at an N that exists collides, so existence means N is committed and a higher N carries a
/// superset of the state. A uuid in the name removes both properties.
static bool isVersionNumberedCommitScheme(const String & file_name)
{
    if (!file_name.starts_with('v'))
        return false;
    auto end_pos = file_name.find_first_of(".-");
    if (end_pos == String::npos || end_pos <= 1 || file_name[end_pos] != '.')
        return false;
    return std::all_of(file_name.begin() + 1, file_name.begin() + end_pos, isdigit);
}

/// The file name a configured pointer addresses, resolved the way the reader resolves it: a bare
/// version number can only address `v<N>`, any other content names a file directly, and a
/// directory part is dropped because the reader reads the name alone under `metadata/`.
static std::optional<String> metadataPointerTargetName(const String & pointer_content)
{
    if (pointer_content.empty())
        return {};
    if (std::all_of(pointer_content.begin(), pointer_content.end(), isdigit))
        return "v" + pointer_content + ".metadata.json";
    String named = pointer_content.ends_with(".metadata.json") ? pointer_content : pointer_content + ".metadata.json";
    return pathToGenericString(std::filesystem::path(named).filename());
}

/// The version a metadata file name carries: `N` of `v<N>.metadata.json`, `v<N>-<uuid>.metadata.json` or `<N>-<uuid>.metadata.json`.
std::optional<Int32> tryGetMetadataFileVersion(const String & file_name)
{
    String version_str;
    /// `vN.metadata.json` or `vN-<uuid>.metadata.json` (the latter is what
    /// `apache/iceberg-rest-fixture` and other iceberg-java REST catalogs
    /// write when committing a new metadata file).
    if (file_name.starts_with('v'))
    {
        auto end_pos = file_name.find_first_of(".-");
        if (end_pos == String::npos || end_pos <= 1)
            return {};
        version_str = String(file_name.begin() + 1, file_name.begin() + end_pos);
    }
    /// <V>-<random-uuid>.metadata.json
    else
    {
        auto dash_pos = file_name.find_first_of('-');
        if (dash_pos == String::npos || dash_pos == 0)
            return {};
        version_str = String(file_name.begin(), file_name.begin() + dash_pos);
    }

    if (!std::all_of(version_str.begin(), version_str.end(), isdigit))
        return {};
    Int32 version = 0;
    const char * end = version_str.data() + version_str.size();
    auto [ptr, ec] = std::from_chars(version_str.data(), end, version);
    if (ec != std::errc{} || ptr != end)
        return {};
    return version;
}

MetadataFileWithInfo getMetadataFileAndVersion(const std::string & path)
{
    String file_name = pathToGenericString(std::filesystem::path(path).filename());
    if (isTemporaryMetadataFile(file_name))
    {
        throw Exception(
            ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
            "Temporary metadata file '{}' should not be used for reading. It is created during commit operation and should be ignored",
            path);
    }

    return MetadataFileWithInfo{
        .version = tryGetMetadataFileVersion(file_name).value_or(-1),
        .path = path,
        .compression_method = getCompressionMethodFromMetadataFile(path)};
}

/// Resolve metadata filename from version hint content.
/// Version hint may contain just a version number (e.g. "1") or a full filename (e.g. "v1.metadata.json").
/// When only a version number is given, we try to find the actual file, which may have a compression suffix.
static std::optional<String> resolveMetadataFilenameFromVersionHint(
    const String & version_hint_content,
    const String & table_path,
    const ObjectStoragePtr & object_storage,
    CompressionMethod known_compression_method,
    const ContextPtr & local_context,
    const std::function<void(const String & path)> & check_access = {})
{
    auto exists = [&](const String & path)
    {
        if (check_access)
            check_access(path);
        return object_storage->exists(StoredObject(path));
    };

    String metadata_file = version_hint_content;
    if (metadata_file.ends_with(".metadata.json"))
        return metadata_file;

    if (!std::all_of(metadata_file.begin(), metadata_file.end(), isdigit))
        return metadata_file + ".metadata.json";

    /// Version hint is a number. Try to find the actual file.
    String version_number = metadata_file;

    /// First try without compression.
    String candidate = "v" + version_number + ".metadata.json";
    auto candidate_path = pathToGenericString(std::filesystem::path(table_path) / "metadata" / candidate);
    if (exists(candidate_path))
        return candidate;

    /// Try with known compression method.
    auto compression_method = known_compression_method;
    if (compression_method == CompressionMethod::None)
    {
        auto compression_method_str = local_context->getSettingsRef()[Setting::iceberg_metadata_compression_method].value;
        compression_method = chooseCompressionMethod(compression_method_str, compression_method_str);
    }
    if (compression_method != CompressionMethod::None)
    {
        /// Try the Iceberg spec extension first (gzip -> "gz"), then the legacy
        /// Content-Encoding token ("gzip") that older ClickHouse versions wrote.
        for (const auto & suffix : {toIcebergMetadataCompressionExtension(compression_method), toContentEncodingName(compression_method)})
        {
            String compressed_candidate = "v" + version_number + "." + suffix + ".metadata.json";
            auto compressed_path = pathToGenericString(std::filesystem::path(table_path) / "metadata" / compressed_candidate);
            if (exists(compressed_path))
                return compressed_candidate;
        }
    }

    /// Nothing found via direct checks.
    return std::nullopt;
}


void writeMessageToFile(
    const String & data,
    const String & filename,
    ObjectStoragePtr object_storage,
    ContextPtr context,
    const std::string & write_if_none_match,
    const std::string & write_if_match,
    CompressionMethod compression_method)
{
    auto write_settings = context->getWriteSettings();
    write_settings.object_storage_write_if_none_match = write_if_none_match;
    write_settings.object_storage_write_if_match = write_if_match;
    auto buffer_metadata = object_storage->writeObject(
        StoredObject(filename), WriteMode::Rewrite, std::nullopt, DBMS_DEFAULT_BUFFER_SIZE, write_settings);
    if (compression_method != CompressionMethod::None)
    {
        auto settings = context->getSettingsRef();
        /// Holding the whole message lets the zstd buffer size its context to it at `finalize`.
        size_t buf_size = DBMS_DEFAULT_BUFFER_SIZE;
        if (compression_method == CompressionMethod::Zstd)
            buf_size = std::max(buf_size, data.size());
        /// Iceberg metadata snappy is always the Hadoop block format (`SnappyMode::Basic`),
        /// independent of the session `snappy_mode`. The wire format is not encoded in the
        /// `.snappy.metadata.json` suffix, so it must be deterministic for the read path (which
        /// always decodes basic, see `getMetadataJSONObject`) to round-trip its own metadata and
        /// stay interoperable with other Iceberg engines.
        auto compressed_buffer_metadata = wrapWriteBufferWithCompressionMethod(
            std::move(buffer_metadata),
            compression_method,
            static_cast<int>(settings[Setting::output_format_compression_level]),
            /*zstd_window_log=*/ 0,
            SnappyMode::Basic,
            buf_size, /* existing_memory */ nullptr, /* alignment */ 0, /* compress_empty */ true,
            settings[Setting::max_generic_compression_threads]);
        compressed_buffer_metadata->write(data.data(), data.size());
        compressed_buffer_metadata->finalize();
    }
    else
    {
        buffer_metadata->write(data.data(), data.size());
        buffer_metadata->finalize();
    }
}

bool isConditionalWriteConflict(const Exception & e)
{
    return e.code() == ErrorCodes::FILE_ALREADY_EXISTS
        || e.code() == ErrorCodes::STALE_VERSION
        || (e.code() == ErrorCodes::S3_ERROR && e.message().contains("PreconditionFailed"));
}

namespace
{

/// What `version-hint.text` holds right now: whether it is there at all, the tag of the copy that
/// was read (a rewrite has to name it to be a compare-and-swap), its content as the readers take it
/// and the metadata version it points at.
struct VersionHintState
{
    /// Whether the state was actually read from the object storage; a default-constructed one says nothing.
    bool read = false;
    bool exists = false;
    std::string etag;
    std::string value;
    /// -1 for an absent hint and for one that names no metadata file version, as in `getMetadataFileAndVersion`.
    Int32 version = -1;
    /// The hint names a metadata file, but no version of it; such a hint cannot be ahead of a commit, so it is overwritten.
    bool names_no_version = false;
};

VersionHintState readVersionHint(const DB::ObjectStoragePtr & object_storage, const std::string & path, const DB::ContextPtr & context)
{
    VersionHintState state;
    state.read = true;

    StoredObject object_info(path);
    if (!object_storage->exists(object_info))
        return state;

    auto [object_data, object_metadata]
        = object_storage->readSmallObjectAndGetObjectMetadata(object_info, context->getReadSettings(), MAX_HINT_FILE_SIZE);
    state.exists = true;
    state.etag = object_metadata.etag;

    /// As the readers take it: `readString` stops at the first tab or line feed, and nothing is trimmed.
    ReadBufferFromString object_data_buf(object_data);
    readString(state.value, object_data_buf);

    if (auto target = metadataPointerTargetName(state.value))
    {
        /// The name of a temporary file starts with a UUID, whose first group can be all digits.
        auto version = isTemporaryMetadataFile(*target) ? std::nullopt : tryGetMetadataFileVersion(*target);
        if (version)
            state.version = *version;
        else
            state.names_no_version = true;
    }

    return state;
}

/// The rewrite of an existing hint is kept monotonic by a compare-and-swap on the tag of the copy
/// that was read. `ETag` is an optional response header, and without it the write would degrade
/// into an unconditional overwrite, so two concurrent writers could move `version-hint.text`
/// backwards. Skipping the rewrite instead is not an option either: the commit would report success
/// while every reader with `iceberg_use_version_hint = 1` stays pinned to the previous snapshot,
/// because `getLatestOrExplicitMetadataFileAndVersion` trusts the hint without cross-checking the
/// listing. Fail the commit instead, the same way a backend that cannot express the compare-and-swap
/// of the metadata file itself does.
[[noreturn]] void throwVersionHintCannotBeAdvanced(const std::string & storage_version_hint_path, Int32 version)
{
    throw Exception(
        ErrorCodes::UNSUPPORTED_METHOD,
        "The object storage did not report an ETag for {}, so the version hint cannot be advanced to {} "
        "under a compare-and-swap. Refusing to commit: leaving the hint behind would serve stale metadata "
        "to readers with `iceberg_use_version_hint = 1`.",
        storage_version_hint_path,
        version);
}

}

/// Whether `path` is known to be absent; a failed check proves nothing.
static bool isKnownAbsent(const DB::ObjectStoragePtr & object_storage, const std::string & path)
{
    try
    {
        return !object_storage->exists(StoredObject(path));
    }
    catch (...)
    {
        tryLogCurrentException(__PRETTY_FUNCTION__);
        return false;
    }
}

namespace
{

enum class RemovalOutcome
{
    /// The object is known to be gone.
    Removed,
    /// The removal failed and the object is known to be still there.
    Kept,
    /// The removal failed and whether it took effect is unknown.
    Unknown,
};

/// `CachedObjectStorage::removeObjectIfExists` only drops the cached copy: a disk removes the underlying object
/// through its metadata storage, and `DataLakeConfiguration::fromDisk` keeps the cache layers of the disk. Remove
/// the object from the storage under every cache layer first, and only then from the cache of each layer, so that
/// a concurrent read cannot fill the cache again from an object that is still there.
void removeObjectThroughCacheLayers(const DB::ObjectStoragePtr & object_storage, const StoredObject & object)
{
    std::vector<DB::ObjectStoragePtr> layers{object_storage};
    while (const auto * cached = typeid_cast<const DB::CachedObjectStorage *>(layers.back().get()))
        layers.push_back(cached->getWrappedObjectStorage());

    for (auto it = layers.rbegin(); it != layers.rend(); ++it)
        (*it)->removeObjectIfExists(object);
}

/// A removal that throws may still have taken effect before its response was lost, so it is
/// followed by an existence check, and only an object known to be absent counts as removed.
RemovalOutcome removeObjectAndReconcile(const DB::ObjectStoragePtr & object_storage, const std::string & path)
{
    try
    {
        removeObjectThroughCacheLayers(object_storage, StoredObject(path));
        return RemovalOutcome::Removed;
    }
    catch (...)
    {
        tryLogCurrentException(__PRETTY_FUNCTION__);
    }

    try
    {
        return object_storage->exists(StoredObject(path)) ? RemovalOutcome::Kept : RemovalOutcome::Removed;
    }
    catch (...)
    {
        tryLogCurrentException(__PRETTY_FUNCTION__);
        return RemovalOutcome::Unknown;
    }
}

}

bool isUnknownCommitStatus()
{
    return getCurrentExceptionCode() == ErrorCodes::ICEBERG_COMMIT_STATE_UNKNOWN;
}

[[noreturn]] static void throwUnknownCommitStatus(const std::string & storage_metadata_path, const std::string & reason)
{
    throw Exception(
        ErrorCodes::ICEBERG_COMMIT_STATE_UNKNOWN,
        "Unknown status of the commit of {}: {}. The metadata file may still be published, so the files it "
        "references are kept",
        storage_metadata_path,
        reason);
}

bool takeBackVersionHintWithoutETag(
    const DB::ObjectStoragePtr & object_storage,
    const std::string & storage_version_hint_path,
    Int32 version,
    const std::vector<std::string> & files_to_take_back,
    const DB::ContextPtr & context,
    bool no_concurrent_writer)
{
    /// Read the tag back the same way `readVersionHint` does for the next commit. A metadata-only
    /// request may legitimately disagree with a read about whether the optional header is there,
    /// and only the tag the next commit will see decides whether it can advance the hint.
    ///
    /// If the read fails, nothing is proven: another writer may already have advanced the hint and
    /// published a metadata file on top of ours, and removing either would break the table for every
    /// reader. Everything stays, and the operation is kept as it is. That holds for `CREATE TABLE` too:
    /// once its first metadata file is published, a writer on another server that attached the same
    /// location may already have committed on top of it and advanced the hint, and a failed read cannot
    /// tell that apart from a hint nobody has touched. The worst outcome of keeping a hint without a tag
    /// is that a later commit refuses to advance it, which is an explicit error rather than lost data.
    VersionHintState hint;
    try
    {
        hint = readVersionHint(object_storage, storage_version_hint_path, context);
    }
    catch (...)
    {
        LOG_WARNING(
            getLogger("IcebergVersionHint"),
            "The newly created {} could not be checked for an ETag ({}). Keeping it; later commits may be "
            "unable to advance it under a compare-and-swap.",
            storage_version_hint_path,
            getCurrentExceptionMessage(false));
        return false;
    }

    /// Another writer has replaced the hint since it was created (that takes a compare-and-swap
    /// under a tag it has read, so the tag is evidently there), and its metadata file builds on
    /// the one published here. Neither file is ours to take back anymore.
    if (!hint.exists || hint.version != version)
        return false;

    if (!hint.etag.empty())
        return false;

    if (!no_concurrent_writer)
    {
        /// A commit has already published its metadata file by the time it gets here, and the
        /// listing makes it visible before the hint does: another writer that resolves the table by
        /// listing may already have built its own snapshot on top of it, inheriting the manifests and
        /// data files it references, and committed without ever looking at the hint. Taking the
        /// metadata file back, and letting the caller clean up the files it references, would corrupt
        /// that acknowledged snapshot. So only the hint is taken back, which leaves the table exactly
        /// as a commit without `iceberg_use_version_hint` would, and the commit succeeds. Whether the
        /// removal takes effect does not matter: a hint that stays points at a metadata file that
        /// stays too.
        const auto removal = removeObjectAndReconcile(object_storage, storage_version_hint_path);
        LOG_WARNING(
            getLogger("IcebergVersionHint"),
            "The object storage did not report an ETag for the newly created {}, so later commits could not "
            "advance it under a compare-and-swap. {} it; the commit is kept without a version hint. Disable "
            "`iceberg_use_version_hint` for this object storage.",
            storage_version_hint_path,
            removal == RemovalOutcome::Removed ? "Removed" : "Tried to remove");
        return true;
    }

    /// The hint still holds the first version and has no tag, so no writer that uses the hint has built
    /// on the first metadata file: it would refuse to advance a hint without a tag. A writer that
    /// resolves the table by listing may have, but the first metadata file of a new table has no
    /// snapshots, so a metadata file built on it inherits no manifests or data files from it and only
    /// mentions it in its `metadata-log`. So take all of them back. Remove the hint first and the files
    /// it references only after that: if the hint cannot be removed it may still point at the metadata
    /// file, and the files must stay.
    if (removeObjectAndReconcile(object_storage, storage_version_hint_path) == RemovalOutcome::Removed)
        for (const auto & path : files_to_take_back)
            removeObjectAndReconcile(object_storage, path);

    throw Exception(
        ErrorCodes::UNSUPPORTED_METHOD,
        "The object storage did not report an ETag for the newly created {}, so later commits could not "
        "advance it under a compare-and-swap. Refusing to create it: disable `iceberg_use_version_hint` "
        "for this object storage.",
        storage_version_hint_path);
}

/// Whether the storage refused the request itself rather than its condition, so that a retry is refused again.
static bool isRefusedWrite(const Exception & e)
{
    if (e.code() == ErrorCodes::UNSUPPORTED_METHOD || e.code() == ErrorCodes::READONLY)
        return true;
    if (const auto * errno_exception = dynamic_cast<const ErrnoException *>(&e))
        return errno_exception->getErrno() == EACCES || errno_exception->getErrno() == EPERM
            || errno_exception->getErrno() == EROFS;
#if USE_AWS_S3
    if (const auto * s3_exception = dynamic_cast<const S3Exception *>(&e))
        return DB::S3::isAuthenticationError(s3_exception->getS3ErrorCode())
            || s3_exception->getS3ErrorCode() == Aws::S3::S3Errors::SIGNATURE_DOES_NOT_MATCH;
#endif
    return false;
}

bool writeMetadataFile(
    const IcebergPathResolver & resolver,
    const GeneratedMetadataFileWithInfo & metadata_file_info,
    const std::string & metadata_file_content,
    DB::ObjectStoragePtr object_storage,
    DB::ContextPtr context)
{
    auto storage_metadata_path = resolver.resolve(metadata_file_info.path);
    bool write_attempted = false;
    try
    {
        if (object_storage->exists(StoredObject(storage_metadata_path)))
            return false;

        write_attempted = true;
        Iceberg::writeMessageToFile(
            metadata_file_content,
            storage_metadata_path,
            object_storage,
            context,
            /* write-if-none-match */ "*",
            "",
            metadata_file_info.compression_method);
    }
    catch (const Exception & e)
    {
        /// A refused write is not a lost race, and retrying the commit cannot get past it. Once the write was sent,
        /// a refusal (e.g. of the check after an upload) proves nothing was written only while the file is absent.
        if (isRefusedWrite(e) && (!write_attempted || isKnownAbsent(object_storage, storage_metadata_path)))
            throw;
        if (isConditionalWriteConflict(e))
            LOG_DEBUG(
                getLogger("IcebergWrites"), "Metadata file {} was written by a concurrent commit: {}", storage_metadata_path, e.message());
        else
            tryLogCurrentException(__PRETTY_FUNCTION__);
        return false;
    }
    catch (...)
    {
        tryLogCurrentException(__PRETTY_FUNCTION__);
        return false;
    }

    return true;
}

/// `initial_hint` is the state of the hint the caller has already read; the first attempt uses it
/// instead of reading the hint again. For an existing hint that is safe because the rewrite is a
/// compare-and-swap on the tag that was read, so a hint changed in between makes the attempt fail, and
/// the next one reads it again. For an absent one, a creating writer creates it with
/// `If-None-Match: *`, which fails the same way if another writer has created it in between. A writer
/// that does not create hints leaves it absent and so may miss a hint another writer has just created;
/// that hint then points at an older snapshot until the next commit advances it. A check made after
/// the publication has the same race with a hint created right after the check, so reading the hint
/// once more would only narrow the window at the cost of a request for every commit.
static bool tryWriteVersionHintFileImpl(
    const IcebergPathResolver & resolver,
    const GeneratedMetadataFileWithInfo & metadata_file_info,
    const IcebergPathFromMetadata & version_hint_path,
    ObjectStoragePtr object_storage,
    ContextPtr context,
    bool create,
    bool assert_version_exactly,
    std::optional<VersionHintState> initial_hint)
{
    auto storage_metadata_path = resolver.resolve(metadata_file_info.path);
    auto storage_version_hint_path = resolver.resolve(version_hint_path);

    /// Once any writer has created `version-hint.text`, every subsequent writer must keep it in
    /// sync, otherwise readers with `iceberg_use_version_hint = 1` observe stale data when a
    /// writer that does not have the setting enabled advances the table.
    for (size_t attempt = 0; attempt < MAX_TRANSACTION_RETRIES; ++attempt)
    {
        /// first, let's resolve an existing hint and the version it points to
        VersionHintState version_hint;
        try
        {
            version_hint = (attempt == 0 && initial_hint)
                ? *initial_hint
                : readVersionHint(object_storage, storage_version_hint_path, context);
        }
        catch (...)
        {
            /// A hint that cannot be read is not overwritten: without its ETag the write cannot be conditional.
            LockMemoryExceptionInThread lock(VariableContext::Global);
            tryLogCurrentException(
                getLogger("IcebergWrites"), fmt::format("Cannot read version hint {}", storage_version_hint_path), LogsLevel::warning);
            return false;
        }
        if (!version_hint.exists && !create)
            return true;

        /// A hint that names no version cannot be ahead of this commit, so it is overwritten.
        if (version_hint.names_no_version)
            LOG_WARNING(
                getLogger("IcebergWrites"),
                "Version hint {} holds '{}', which names no metadata file version, so it is overwritten with version {}",
                storage_version_hint_path,
                version_hint.value,
                metadata_file_info.version);

        /// second, let's check exit conditions on the hint's state
        if (assert_version_exactly)
        {
            if (version_hint.version > metadata_file_info.version)
                return false;
            else if (version_hint.version == metadata_file_info.version)
            {
                auto resolved = resolveMetadataFilenameFromVersionHint(
                    version_hint.value, resolver.getTableRoot(), object_storage, metadata_file_info.compression_method, context);
                return resolved && std::filesystem::path(*resolved).filename() == std::filesystem::path(storage_metadata_path).filename();
            }
        }
        else
        {
            if (version_hint.version >= metadata_file_info.version)
                return true;
        }

        if (version_hint.exists && version_hint.etag.empty())
        {
            /// `checkVersionHintCanBeAdvanced` checks this before publishing the metadata file,
            /// so there the hint was created concurrently after that check. The new metadata file
            /// is already published and visible to listing-based readers, and another writer may
            /// already have built its own snapshot on top of it, inheriting the files it references.
            /// Taking it back, or failing in the ordinary way so that the caller cleans up those
            /// files, could corrupt that snapshot. The hint cannot be advanced either, so report the
            /// status as unknown: the caller keeps the referenced files.
            throwUnknownCommitStatus(
                storage_metadata_path,
                fmt::format("{} was created without an ETag during the commit, so it cannot be advanced, and the "
                    "already published metadata file is kept", storage_version_hint_path));
        }

        /// lastly, let's update it
        bool written = false;
        try
        {
            /// Write just the version number for Spark/spec compatibility.
            Iceberg::writeMessageToFile(
                std::to_string(metadata_file_info.version),
                storage_version_hint_path,
                object_storage,
                context,
                /* write-if-none-match */ version_hint.exists ? "" : "*",
                /* write-if-match */ version_hint.etag);
            written = true;
        }
        catch (const Exception & e)
        {
            if (isConditionalWriteConflict(e))
                LOG_DEBUG(
                    getLogger("IcebergWrites"),
                    "Version hint {} was changed by a concurrent writer: {}",
                    storage_version_hint_path,
                    e.message());
            else
                tryLogCurrentException(__PRETTY_FUNCTION__);
        }
        catch (...)
        {
            tryLogCurrentException(__PRETTY_FUNCTION__);
        }

        if (written)
        {
            /// A hint this commit has just created must be advanceable by the next one, the same
            /// rule applied above to an existing hint. If it is not, it is taken back, while the
            /// already published metadata file stays and the commit succeeds without a hint (see
            /// `takeBackVersionHintWithoutETag`).
            /// Exact mode cannot confirm a hint that has been taken back, and creating it again would
            /// only be taken back again, so it reports the hint as not confirmed right away.
            if (!version_hint.exists
                && takeBackVersionHintWithoutETag(
                    object_storage,
                    storage_version_hint_path,
                    metadata_file_info.version,
                    /*files_to_take_back=*/ {},
                    context,
                    /*no_concurrent_writer=*/ false))
                return !assert_version_exactly;

            if (!assert_version_exactly)
                return true;
        }
    }
    return false;
}

bool tryWriteVersionHintFile(
    const IcebergPathResolver & resolver,
    const GeneratedMetadataFileWithInfo & metadata_file_info,
    const IcebergPathFromMetadata & version_hint_path,
    ObjectStoragePtr object_storage,
    ContextPtr context,
    bool create,
    bool assert_version_exactly)
{
    return tryWriteVersionHintFileImpl(
        resolver, metadata_file_info, version_hint_path, object_storage, context, create, assert_version_exactly, std::nullopt);
}

/// Whether the hint can be advanced at all is decided *before* the new metadata file is
/// published. `expireSnapshots` and the schema-alter path in `Mutations.cpp` do not remove that
/// file when the commit throws, so failing after writing it would leave the new snapshot visible
/// to listing-based readers while readers with `iceberg_use_version_hint = 1` stay on the old
/// one.
/// A storage that reports a tag for every object can never fail this check, so it is skipped
/// there and the commit does not pay for an extra request; the returned state is then empty.
static VersionHintState checkVersionHintCanBeAdvanced(
    const IcebergPathResolver & resolver,
    const GeneratedMetadataFileWithInfo & metadata_file_info,
    const IcebergPathFromMetadata & version_hint_path,
    const ObjectStoragePtr & object_storage,
    const ContextPtr & context)
{
    VersionHintState version_hint;
    if (!object_storage->alwaysReportsETag())
    {
        auto storage_version_hint_path = resolver.resolve(version_hint_path);
        version_hint = readVersionHint(object_storage, storage_version_hint_path, context);
        if (version_hint.exists && version_hint.etag.empty() && version_hint.version < metadata_file_info.version)
            throwVersionHintCannotBeAdvanced(storage_version_hint_path, metadata_file_info.version);
    }
    return version_hint;
}

/// The hint phase of a commit whose metadata file is already published and visible to listing-based
/// readers. Another writer may already have built its own snapshot on top of it, inheriting the files
/// it references, so no failure of this phase may look like a failed commit to the caller, which would
/// then remove those files. A hint that cannot be read (`exists`, the read itself) is left in place and
/// reported as not advanced (see `tryWriteVersionHintFileImpl`); any other exception leaves as
/// `ICEBERG_COMMIT_STATE_UNKNOWN`, the one the callers keep the referenced files on (see `isUnknownCommitStatus`).
///
/// The state of the hint read before the publication (`hint_before_publication`), existing or absent,
/// is reused, so that a commit does not pay for reading it twice (see `tryWriteVersionHintFileImpl`).
/// A hint that was not read (a storage that always reports a tag skips the check) is read here.
static bool advanceVersionHintAfterPublication(
    const IcebergPathResolver & resolver,
    const GeneratedMetadataFileWithInfo & metadata_file_info,
    const IcebergPathFromMetadata & version_hint_path,
    const ObjectStoragePtr & object_storage,
    const ContextPtr & context,
    bool create,
    const VersionHintState & hint_before_publication)
{
    try
    {
        fiu_do_on(FailPoints::iceberg_writes_fail_version_hint_after_publication,
        {
            throw Exception(ErrorCodes::NETWORK_ERROR, "Failpoint for a failed read of the version hint after the publication enabled");
        });

        return tryWriteVersionHintFileImpl(
            resolver,
            metadata_file_info,
            version_hint_path,
            object_storage,
            context,
            create,
            /* assert_version_exactly */ false,
            hint_before_publication.read ? std::optional<VersionHintState>(hint_before_publication) : std::nullopt);
    }
    catch (...)
    {
        if (isUnknownCommitStatus())
            throw;
        throwUnknownCommitStatus(
            resolver.resolve(metadata_file_info.path),
            fmt::format(
                "the metadata file is published, but advancing {} failed: {}",
                resolver.resolve(version_hint_path),
                getCurrentExceptionMessage(false)));
    }
}

bool writeMetadataFileAndVersionHint(
    const IcebergPathResolver & resolver,
    const GeneratedMetadataFileWithInfo & metadata_file_info,
    const std::string & metadata_file_content,
    const IcebergPathFromMetadata & version_hint_path,
    ObjectStoragePtr object_storage,
    ContextPtr context,
    bool try_write_version_hint)
{
    const auto version_hint = checkVersionHintCanBeAdvanced(resolver, metadata_file_info, version_hint_path, object_storage, context);

    if (!writeMetadataFile(resolver, metadata_file_info, metadata_file_content, object_storage, context))
        return false;

    /// The hint is not a part of the commit: if it could not be advanced, the next writer advances it.
    (void)advanceVersionHintAfterPublication(
        resolver, metadata_file_info, version_hint_path, object_storage, context, /* create */ try_write_version_hint, version_hint);
    return true;
}

void removeRejectedMetadataFile(
    const IcebergPathResolver & resolver,
    const GeneratedMetadataFileWithInfo & metadata_file_info,
    ObjectStoragePtr object_storage)
{
    object_storage->removeObjectIfExists(StoredObject(resolver.resolve(metadata_file_info.path)));
}

bool hasSnapshot(const Poco::JSON::Object::Ptr & metadata, Int64 snapshot_id)
{
    if (!metadata->has(f_snapshots))
        return false;
    auto snapshots = metadata->getArray(f_snapshots);
    for (UInt32 i = 0; i < snapshots->size(); ++i)
        if (snapshots->getObject(i)->getValue<Int64>(f_metadata_snapshot_id) == snapshot_id)
            return true;
    return false;
}

bool commitMetadataFile(
    const IcebergPathResolver & resolver,
    const GeneratedMetadataFileWithInfo & metadata_file_info,
    const IcebergPathFromMetadata & version_hint_path,
    const Poco::JSON::Object::Ptr & metadata,
    const Poco::JSON::Object::Ptr & new_snapshot,
    const String & base_catalog_metadata_location,
    const std::shared_ptr<DataLake::ICatalog> & catalog,
    const StorageID & table_id,
    bool create_version_hint,
    const std::function<Poco::JSON::Object::Ptr()> & read_latest_metadata,
    const MetadataCommitFailPoints & fail_points,
    std::string_view operation,
    bool & commit_outcome_unknown,
    ObjectStoragePtr object_storage,
    ContextPtr context,
    LoggerPtr log)
{
    /// There are three cases:
    /// 1. Without a catalog: write `v<N>.metadata.json`, which is the commit, and update the version hint.
    /// 2. With a catalog that writes the metadata file itself (REST): update the catalog.
    /// 3. With a catalog that does not write the metadata file (Glue): write `<N>-<uuid>.metadata.json` and update the catalog.
    ///
    /// The main complexity comes from network failures: a failed write of the metadata file or a failed update of the
    /// catalog does not mean that it did not happen. Even a later GET/HEAD of the attempted file does not prove it: the
    /// write request may be stuck in a slow proxy while the GET/HEAD request goes through a fast one.
    ///
    /// `commit_outcome_unknown` marks this uncertainty: while it is set, the caller does not remove the files of the
    /// attempt, although the commit was not confirmed. Such situations are rare, so we only check for the positive outcome:
    /// 1. The attempted file exists (GET/HEAD succeeds), but that alone does not mean that it is our write.
    /// 2. If it holds our snapshot, it is our write, and the commit succeeded.
    ///
    /// Overall, the Iceberg commit protocol is complex and may leave garbage behind.
    const Int64 snapshot_id = new_snapshot->getValue<Int64>(f_metadata_snapshot_id);
    const String json_representation = stringifyJSON(metadata, 4);
    const bool catalog_writes_metadata_file = catalog && catalog->isTransactional();

    const auto check_fail_point = [](const char * name)
    {
        bool hit = false;
        if (name)
            fiu_do_on(name, { hit = true; });
        return hit;
    };
    const auto pause_before_reconciliation = [&]
    {
        if (fail_points.pause_before_reconciliation)
            FailPointInjection::pauseFailPoint(fail_points.pause_before_reconciliation);
    };

    /// Nothing is written yet, so a hint that cannot be advanced fails the commit in the ordinary way.
    /// A catalog that writes the metadata file itself keeps no hint.
    VersionHintState version_hint;
    if (!catalog_writes_metadata_file)
        version_hint = checkVersionHintCanBeAdvanced(resolver, metadata_file_info, version_hint_path, object_storage, context);

    LOG_DEBUG(log, "Committing metadata file {} with snapshot {}", metadata_file_info.path, snapshot_id);
    bool committed = false;
    if (!catalog) /// Without a catalog the write of the metadata file is the commit.
    {
        /// The request was lost, so nothing was written, but the writer cannot know it.
        const bool request_lost = check_fail_point(fail_points.lose_request);
        /// The name of the metadata file is the commit lock. Throws only if nothing was written.
        committed = !request_lost && writeMetadataFile(resolver, metadata_file_info, json_representation, object_storage, context);
        /// The write landed, but its response was lost.
        if (check_fail_point(fail_points.lose_response))
            committed = false;

        if (!committed)
        {
            /// From here on the outcome is unknown, and the files are kept: `exists` and reading the metadata file may throw.
            commit_outcome_unknown = true;

            pause_before_reconciliation();
            const auto attempted_path = resolver.resolve(metadata_file_info.path);
            if (!object_storage->exists(StoredObject(attempted_path)))
                throw Exception(
                    ErrorCodes::CANNOT_WRITE_TO_FILE,
                    "The outcome of the {} commit of the Iceberg table {} is unknown: the write of {} was not "
                    "confirmed, and the file may still appear. Keeping the files of the commit, "
                    "`ALTER TABLE ... EXECUTE remove_orphan_files` removes them if it does not",
                    operation,
                    table_id.getNameForLogs(),
                    attempted_path);

            committed = hasSnapshot(
                getMetadataJSONObject(
                    attempted_path, object_storage, nullptr, context, log, std::nullopt),
                snapshot_id);
            if (committed)
                LOG_INFO(log, "Commit of snapshot {} reported a failure, but {} holds it", snapshot_id, attempted_path);
        }
    }
    else
    {
        /// A catalog that does not write the metadata file itself (Glue) needs it before the update. If its write is not
        /// confirmed, the catalog is not updated, and nothing references the files of the attempt.
        const bool metadata_file_written = catalog_writes_metadata_file
            || writeMetadataFile(resolver, metadata_file_info, json_representation, object_storage, context);
        if (metadata_file_written)
        {
            /// From here on the outcome is unknown, and the files are kept.
            commit_outcome_unknown = true;

            const auto catalog_filename = resolver.resolveForCatalog(metadata_file_info.path);
            const auto & [namespace_name, table_name] = DataLake::parseTableName(table_id.getTableName());
            try
            {
                committed = catalog->updateMetadata(
                    namespace_name, table_name, catalog_filename, base_catalog_metadata_location, new_snapshot, metadata);
            }
            catch (const Exception & e)
            {
                if (e.code() == ErrorCodes::ICEBERG_COMMIT_REJECTED)
                {
                    commit_outcome_unknown = false;
                    if (!catalog_writes_metadata_file)
                        removeRejectedMetadataFile(resolver, metadata_file_info, object_storage);
                }
                throw;
            }

            if (!committed)
            {
                pause_before_reconciliation();
                /// The catalog keeps no file per attempt: its pointer tells whether one landed.
                committed = hasSnapshot(read_latest_metadata(), snapshot_id);
                if (committed)
                    LOG_INFO(log, "Commit of snapshot {} reported a failure, but the catalog holds it", snapshot_id);
                else if (!catalog_writes_metadata_file)
                    removeRejectedMetadataFile(resolver, metadata_file_info, object_storage);
            }
        }
    }

    if (!committed)
    {
        /// The attempt was refused.
        commit_outcome_unknown = false;
        LOG_DEBUG(log, "Commit of metadata file {} was refused", metadata_file_info.path);
        return false;
    }

    /// The commit succeeded, so its files stay referenced even if advancing the version hint throws.
    commit_outcome_unknown = true;
    /// The version hint is not a part of the commit: if writing it fails, the next writer advances it.
    if (!catalog_writes_metadata_file
        && !advanceVersionHintAfterPublication(
            resolver, metadata_file_info, version_hint_path, object_storage, context, create_version_hint, version_hint))
    {
        LOG_WARNING(
            log,
            "Committed {}, but could not advance `version-hint.text` to version {}: readers that use it do not see this commit "
            "until the hint is advanced",
            metadata_file_info.path,
            metadata_file_info.version);
    }
    commit_outcome_unknown = false;
    LOG_DEBUG(log, "Metadata file {} committed", metadata_file_info.path);
    return true;
}

String normalizeIcebergTransformFunctionName(const String & function_name)
{
    if (function_name == "toYearNumSinceEpoch")
        return "icebergYear";
    if (function_name == "toMonthNumSinceEpoch")
        return "icebergMonth";
    if (function_name == "toRelativeDayNum")
        return "icebergDay";
    if (function_name == "toRelativeHourNum")
        return "icebergHour";
    return function_name;
}

std::optional<TransformAndArgument> parseTransformAndArgument(const String & transform_name_src)
{
    std::string transform_name = Poco::toLower(transform_name_src);

    if (transform_name == "year" || transform_name == "years")
        return TransformAndArgument{"icebergYear", std::nullopt};

    if (transform_name == "month" || transform_name == "months")
        return TransformAndArgument{"icebergMonth", std::nullopt};

    if (transform_name == "day" || transform_name == "date" || transform_name == "days" || transform_name == "dates")
        return TransformAndArgument{"icebergDay", std::nullopt};

    if (transform_name == "hour" || transform_name == "hours")
        return TransformAndArgument{"icebergHour", std::nullopt};

    if (transform_name == "identity")
        return TransformAndArgument{"identity", std::nullopt};

    if (transform_name == "void")
        return TransformAndArgument{"tuple", std::nullopt};

    if (transform_name.starts_with("truncate") || transform_name.starts_with("bucket"))
    {
        /// should look like transform[N] or bucket[N]

        if (transform_name.back() != ']')
            return std::nullopt;

        auto argument_start = transform_name.find('[');

        if (argument_start == std::string::npos)
            throw Exception(DB::ErrorCodes::BAD_ARGUMENTS, "Incorrect transform name {}", transform_name);

        auto argument_width = transform_name.length() - 2 - argument_start;
        std::string argument_string_representation = transform_name.substr(argument_start + 1, argument_width);
        size_t argument = 0;
        bool parsed = DB::tryParse<size_t>(argument, argument_string_representation);

        if (!parsed)
            return std::nullopt;

        if (transform_name.starts_with("truncate"))
        {
            return TransformAndArgument{"icebergTruncate", argument};
        }
        else if (transform_name.starts_with("bucket"))
        {
            return TransformAndArgument{"icebergBucket", argument};
        }
    }
    return std::nullopt;
}

enum class MostRecentMetadataFileSelectionWay
{
    BY_LAST_UPDATED_MS_FIELD,
    BY_METADATA_FILE_VERSION
};

struct ShortMetadataFileInfo
{
    Int32 version;
    Int64 last_updated_ms;
    String path;
};

std::string normalizeUuid(const std::string & uuid)
{
    std::string result;
    result.reserve(uuid.size());
    for (char c : uuid)
    {
        if (std::isalnum(c))
        {
            result.push_back(static_cast<char>(std::tolower(c)));
        }
    }
    return result;
}

String readMetadataJSONString(
    const String & metadata_file_path,
    ObjectStoragePtr object_storage,
    bool use_metadata_cache,
    const ContextPtr & local_context,
    LoggerPtr log)
{
    ProfileEvents::increment(ProfileEvents::IcebergMetadataJSONReads);
    ProfileEventTimeIncrement<Microseconds> watch(ProfileEvents::IcebergMetadataJSONReadMicroseconds);

    ObjectInfo object_info(metadata_file_path);

    /// The codec is a property of the file, not of the table: an external writer may publish the next
    /// metadata version under another codec, and the file name says which one it is. A name that
    /// carries no codec is plain JSON.
    const auto compression_method = getCompressionMethodFromMetadataFile(metadata_file_path);

    auto read_settings = local_context->getReadSettings();
    /// Do not utilize filesystem cache if more precise cache enabled
    if (use_metadata_cache)
        read_settings.enable_filesystem_cache = false;

    auto source_buf = createReadBuffer(object_info.relative_path_with_metadata, object_storage, local_context, log, read_settings);

    std::unique_ptr<ReadBuffer> buf;
    if (compression_method != CompressionMethod::None)
        /// Iceberg metadata snappy is always the Hadoop block format (`SnappyMode::Basic`); the
        /// write path in `writeMessageToFile` pins the same mode. The wire format cannot be
        /// inferred from the `.snappy.metadata.json` suffix, so both sides must agree statically.
        buf = wrapReadBufferWithCompressionMethod(std::move(source_buf), compression_method, /*zstd_window_log_max=*/ 0, SnappyMode::Basic);
    else
        buf = std::move(source_buf);

    String json_str;
    readJSONObjectPossiblyInvalid(json_str, *buf);
    return json_str;
}

namespace
{

enum class MetadataFieldType : uint8_t
{
    Int32,
    Int64,
    String,
    Array,
    Object,
};

struct MetadataField
{
    const char * name;
    MetadataFieldType type;
    /// The first format version that requires the field, 0 if the field is optional.
    Int32 required_since;
    /// If set, the field is not required from format version `required_unless_since` on when this field is present instead.
    const char * required_unless = nullptr;
    Int32 required_unless_since = 0;
};

/// The fields of a table metadata file and of its entries that the Iceberg spec requires or types,
/// except the schemas, which are checked when they are parsed.
constexpr MetadataField table_metadata_fields[] = {
    {f_location, MetadataFieldType::String, 1},
    {f_last_updated_ms, MetadataFieldType::Int64, 1},
    {f_last_column_id, MetadataFieldType::Int32, 1},
    {f_table_uuid, MetadataFieldType::String, 2},
    {f_last_sequence_number, MetadataFieldType::Int64, 2},
    {f_partition_specs, MetadataFieldType::Array, 2},
    {f_last_partition_id, MetadataFieldType::Int32, 2},
    {f_sort_orders, MetadataFieldType::Array, 2},
    {f_current_snapshot_id, MetadataFieldType::Int64, 0},
    {f_next_row_id, MetadataFieldType::Int64, 0},
    {f_snapshots, MetadataFieldType::Array, 0},
    {f_snapshot_log, MetadataFieldType::Array, 0},
    {f_metadata_log, MetadataFieldType::Array, 0},
    {f_refs, MetadataFieldType::Object, 0},
};
constexpr MetadataField partition_spec_fields[] = {{f_spec_id, MetadataFieldType::Int32, 1}, {f_fields, MetadataFieldType::Array, 1}};
constexpr MetadataField sort_order_fields[] = {{f_order_id, MetadataFieldType::Int32, 1}, {f_fields, MetadataFieldType::Array, 1}};
constexpr MetadataField partition_field_fields[] = {
    {f_source_id, MetadataFieldType::Int32, 1, f_source_ids, 3},
    {f_source_ids, MetadataFieldType::Array, 0},
    {f_field_id, MetadataFieldType::Int32, 0},
    {f_name, MetadataFieldType::String, 1},
    {f_transform, MetadataFieldType::String, 1},
};
constexpr MetadataField sort_field_fields[] = {
    {f_transform, MetadataFieldType::String, 1},
    {f_source_id, MetadataFieldType::Int32, 1, f_source_ids, 3},
    {f_source_ids, MetadataFieldType::Array, 0},
    {f_direction, MetadataFieldType::String, 1},
    {f_null_order, MetadataFieldType::String, 1},
};
constexpr MetadataField snapshot_fields[] = {
    {f_metadata_snapshot_id, MetadataFieldType::Int64, 1},
    {f_timestamp_ms, MetadataFieldType::Int64, 1},
    {f_parent_snapshot_id, MetadataFieldType::Int64, 0},
    {f_metadata_sequence_number, MetadataFieldType::Int64, 0},
    {f_schema_id, MetadataFieldType::Int32, 0},
    {f_first_row_id, MetadataFieldType::Int64, 0},
    {f_added_rows, MetadataFieldType::Int64, 0},
};
constexpr MetadataField snapshot_log_fields[] = {{f_metadata_snapshot_id, MetadataFieldType::Int64, 1}, {f_timestamp_ms, MetadataFieldType::Int64, 1}};
constexpr MetadataField metadata_log_fields[] = {{f_metadata_file, MetadataFieldType::String, 1}, {f_timestamp_ms, MetadataFieldType::Int64, 1}};
constexpr MetadataField ref_fields[] = {{f_metadata_snapshot_id, MetadataFieldType::Int64, 1}, {f_type, MetadataFieldType::String, 1}};

bool isIntegerInRange(const Poco::Dynamic::Var & value, Int64 min, Int64 max)
{
    /// The JSON parser keeps an integer as `Poco::Int64`, and as `Poco::UInt64` only if it does not fit `Poco::Int64`.
    if (value.type() != typeid(Poco::Int64))
        return false;
    const Int64 integer = value.extract<Poco::Int64>();
    return min <= integer && integer <= max;
}

bool hasType(const Poco::Dynamic::Var & value, MetadataFieldType type)
{
    switch (type)
    {
        case MetadataFieldType::Int32:
            return isIntegerInRange(value, std::numeric_limits<Int32>::min(), std::numeric_limits<Int32>::max());
        case MetadataFieldType::Int64:
            return isIntegerInRange(value, std::numeric_limits<Int64>::min(), std::numeric_limits<Int64>::max());
        case MetadataFieldType::String:
            return value.type() == typeid(std::string);
        case MetadataFieldType::Array:
            return value.type() == typeid(Poco::JSON::Array::Ptr);
        case MetadataFieldType::Object:
            return value.type() == typeid(Poco::JSON::Object::Ptr);
    }
}

std::string_view typeDescription(MetadataFieldType type)
{
    switch (type)
    {
        case MetadataFieldType::Int32: return "a 32-bit integer";
        case MetadataFieldType::Int64: return "a 64-bit integer";
        case MetadataFieldType::String: return "a string";
        case MetadataFieldType::Array: return "an array";
        case MetadataFieldType::Object: return "an object";
    }
}

void checkField(
    const Poco::JSON::Object & object, const MetadataField & field, Int32 format_version, std::string_view prefix, const String & metadata_file_path)
{
    const auto value = object.get(field.name);
    if (value.isEmpty())
    {
        if (field.required_since && format_version >= field.required_since
            && (!field.required_unless || format_version < field.required_unless_since || object.isNull(field.required_unless)))
            throw Exception(
                ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
                "Iceberg table metadata file '{}' doesn't contain required field '{}{}'",
                metadata_file_path, prefix, field.name);
        return;
    }
    if (!hasType(value, field.type))
        throw Exception(
            ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
            "Iceberg table metadata file '{}' has invalid field '{}{}': expected {}",
            metadata_file_path, prefix, field.name, typeDescription(field.type));
}

void checkEntries(
    const Poco::JSON::Object & parent,
    const char * array_name,
    std::span<const MetadataField> fields,
    Int32 format_version,
    const String & metadata_file_path,
    std::string_view parent_prefix = "",
    std::span<const MetadataField> nested_fields = {})
{
    if (parent.isNull(array_name))
        return;
    const auto entries = parent.getArray(array_name);
    size_t i = 0;
    for (const auto & entry : *entries)
    {
        if (entry.type() != typeid(Poco::JSON::Object::Ptr))
            throw Exception(
                ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
                "Iceberg table metadata file '{}' has invalid field '{}{}[{}]': expected an object",
                metadata_file_path, parent_prefix, array_name, i);
        const auto & object = *entry.extract<Poco::JSON::Object::Ptr>();
        const String prefix = fmt::format("{}{}[{}].", parent_prefix, array_name, i);
        for (const auto & field : fields)
            checkField(object, field, format_version, prefix, metadata_file_path);
        /// The entries of a partition spec or a sort order are in its `fields`, checked above to be an array.
        if (!nested_fields.empty())
            checkEntries(object, f_fields, nested_fields, format_version, metadata_file_path, prefix);
        ++i;
    }
}

void checkPartitionFieldIds(const Poco::JSON::Array::Ptr & fields, std::string_view field_path, const String & metadata_file_path)
{
    const auto field_ids = getPartitionSpecFieldIds(fields);
    const auto missing = std::ranges::count_if(field_ids, [](const auto & field_id) { return !field_id; });
    if (missing != 0)
        throw Exception(
            ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
            "Iceberg table metadata file '{}' has invalid field '{}': {} of its {} partition fields have no '{}'. "
            "Field ids are assigned by position only when no field has one",
            metadata_file_path, field_path, missing, field_ids.size(), f_field_id);
}

Int64 getLastUpdatedMs(const Poco::JSON::Object & metadata, const String & metadata_file_path)
{
    checkField(metadata, {f_last_updated_ms, MetadataFieldType::Int64, 1}, 1, "", metadata_file_path);
    return metadata.getValue<Int64>(f_last_updated_ms);
}

}

void validateTableMetadata(const Poco::JSON::Object & metadata, const String & metadata_file_path)
{
    ProfileEvents::increment(ProfileEvents::IcebergMetadataJSONValidations);
    checkField(metadata, {f_format_version, MetadataFieldType::Int32, 1}, 1, "", metadata_file_path);
    const auto format_version = metadata.getValue<Int32>(f_format_version);
    if (format_version < 1)
        throw Exception(
            ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
            "Iceberg table metadata file '{}' has invalid field '{}': expected 1, 2 or 3, got {}",
            metadata_file_path, f_format_version, format_version);
    if (format_version > 3)
        throw Exception(
            ErrorCodes::NOT_IMPLEMENTED,
            "Iceberg format version {} is not supported, only versions 1, 2 and 3 are supported",
            format_version);

    for (const auto & field : table_metadata_fields)
        checkField(metadata, field, format_version, "", metadata_file_path);
    /// Format version 1 may have only the deprecated `partition-spec`.
    if (metadata.isNull(f_partition_specs))
        checkField(metadata, {f_partition_spec, MetadataFieldType::Array, 1}, format_version, "", metadata_file_path);
    else
        checkField(metadata, {f_default_spec_id, MetadataFieldType::Int32, 1}, format_version, "", metadata_file_path);
    if (!metadata.isNull(f_sort_orders))
        checkField(metadata, {f_default_sort_order_id, MetadataFieldType::Int32, 1}, format_version, "", metadata_file_path);

    checkEntries(metadata, f_partition_specs, partition_spec_fields, format_version, metadata_file_path, "", partition_field_fields);
    /// The deprecated `partition-spec` is ignored when `partition-specs` is present.
    if (metadata.isNull(f_partition_specs))
    {
        checkEntries(metadata, f_partition_spec, partition_field_fields, format_version, metadata_file_path);
        checkPartitionFieldIds(metadata.getArray(f_partition_spec), f_partition_spec, metadata_file_path);
    }
    else
    {
        const auto specs = metadata.getArray(f_partition_specs);
        for (UInt32 i = 0; i < specs->size(); ++i)
            checkPartitionFieldIds(
                specs->getObject(i)->getArray(f_fields), fmt::format("{}[{}].{}", f_partition_specs, i, f_fields), metadata_file_path);
    }
    checkEntries(metadata, f_sort_orders, sort_order_fields, format_version, metadata_file_path, "", sort_field_fields);
    checkEntries(metadata, f_snapshots, snapshot_fields, format_version, metadata_file_path);
    checkEntries(metadata, f_snapshot_log, snapshot_log_fields, format_version, metadata_file_path);
    checkEntries(metadata, f_metadata_log, metadata_log_fields, format_version, metadata_file_path);

    if (!metadata.isNull(f_refs))
    {
        for (const auto & [name, ref] : *metadata.getObject(f_refs))
        {
            if (ref.type() != typeid(Poco::JSON::Object::Ptr))
                throw Exception(
                    ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
                    "Iceberg table metadata file '{}' has invalid field '{}.{}': expected an object",
                    metadata_file_path, f_refs, name);
            const String prefix = fmt::format("{}.{}.", f_refs, name);
            for (const auto & field : ref_fields)
                checkField(*ref.extract<Poco::JSON::Object::Ptr>(), field, format_version, prefix, metadata_file_path);
        }
    }
}

Poco::JSON::Object::Ptr parseMetadataJSONString(const String & metadata_json_str, const String & metadata_file_path)
{
    ProfileEvents::increment(ProfileEvents::IcebergMetadataJSONParses);
    ProfileEvents::increment(ProfileEvents::IcebergMetadataJSONParsedBytes, metadata_json_str.size());
    ProfileEventTimeIncrement<Microseconds> watch(ProfileEvents::IcebergMetadataJSONParseMicroseconds);

    Poco::JSON::Parser parser; /// For some reason base/base/JSON.h can not parse this json file
    Poco::Dynamic::Var json;
    try
    {
        json = parser.parse(metadata_json_str);
    }
    catch (const Poco::Exception & e)
    {
        throw Exception(
            ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
            "Cannot parse Iceberg table metadata file '{}': {}",
            metadata_file_path, e.displayText());
    }
    return json.extract<Poco::JSON::Object::Ptr>();
}

static Poco::Dynamic::Var deepCopyJSONValue(const Poco::Dynamic::Var & value);

static Poco::JSON::Array::Ptr deepCopy(const Poco::JSON::Array::Ptr & array)
{
    Poco::JSON::Array::Ptr result = new Poco::JSON::Array(array->getEscapeUnicode() ? Poco::JSON_ESCAPE_UNICODE : 0);
    for (const auto & element : *array)
        result->add(deepCopyJSONValue(element));
    return result;
}

static bool isJSONContainer(const Poco::Dynamic::Var & value)
{
    const auto & type = value.type();
    return type == typeid(Poco::JSON::Object::Ptr) || type == typeid(Poco::JSON::Array::Ptr)
        || type == typeid(Poco::JSON::Object) || type == typeid(Poco::JSON::Array);
}

static Poco::Dynamic::Var deepCopyJSONValue(const Poco::Dynamic::Var & value)
{
    const auto & type = value.type();
    if (type == typeid(Poco::JSON::Object::Ptr))
        return deepCopy(value.extract<Poco::JSON::Object::Ptr>());
    if (type == typeid(Poco::JSON::Array::Ptr))
        return deepCopy(value.extract<Poco::JSON::Array::Ptr>());
    if (type == typeid(Poco::JSON::Object))
        return deepCopy(Poco::JSON::Object::Ptr(new Poco::JSON::Object(value.extract<Poco::JSON::Object>())));
    if (type == typeid(Poco::JSON::Array))
        return deepCopy(Poco::JSON::Array::Ptr(new Poco::JSON::Array(value.extract<Poco::JSON::Array>())));
    return value;
}

Poco::JSON::Object::Ptr deepCopy(const Poco::JSON::Object::Ptr & object)
{
    Poco::JSON::Object::Ptr result = new Poco::JSON::Object(*object);
    for (const auto & [key, value] : *object)
    {
        if (isJSONContainer(value))
            result->set(key, deepCopyJSONValue(value));
    }
    return result;
}

String getManifestListPathForWrite(const Poco::JSON::Object::Ptr & snapshot)
{
    if (!snapshot->has(f_manifest_list))
        throw Exception(
            ErrorCodes::NOT_IMPLEMENTED,
            "Writing to an Iceberg table is not supported when its snapshot {} lists its manifests in '{}' instead of a manifest list",
            snapshot->getValue<Int64>(f_metadata_snapshot_id),
            f_manifests);
    return snapshot->getValue<String>(f_manifest_list);
}

static IcebergMetadataFilesCacheCellPtr getMetadataJSONManagedObjectImpl(
    const String & metadata_file_path,
    ObjectStoragePtr object_storage,
    IcebergMetadataFilesCachePtr metadata_cache,
    const ContextPtr & local_context,
    LoggerPtr log,
    const std::optional<String> & table_uuid,
    bool validate)
{
    auto read_fn = [&]()
    {
        return readMetadataJSONString(metadata_file_path, object_storage, metadata_cache != nullptr, local_context, log);
    };

    if (!metadata_cache || !table_uuid.has_value())
    {
        auto metadata_json_str = read_fn();
        auto cell = std::make_shared<IcebergMetadataFilesCacheCell>(
            parseMetadataJSONString(metadata_json_str, metadata_file_path), metadata_json_str.size());
        if (validate)
        {
            validateTableMetadata(*cell->getMetadataObject(), metadata_file_path);
            IcebergSchemaProcessor::checkTableSchemas(*cell->getMetadataObject());
        }
        return cell;
    }

    std::function<void(const Poco::JSON::Object &)> validate_fn;
    if (validate)
        validate_fn = [&](const Poco::JSON::Object & metadata)
        {
            validateTableMetadata(metadata, metadata_file_path);
            IcebergSchemaProcessor::checkTableSchemas(metadata);
        };
    return metadata_cache->getOrSetTableMetadataCell(
        IcebergMetadataFilesCache::getKey(*table_uuid, metadata_file_path),
        [&]()
        {
            auto metadata_json_str = read_fn();
            return std::make_shared<IcebergMetadataFilesCacheCell>(
                parseMetadataJSONString(metadata_json_str, metadata_file_path), metadata_json_str.size());
        },
        validate_fn);
}

static Poco::JSON::Object::Ptr getMetadataJSONObjectImpl(
    const String & metadata_file_path,
    ObjectStoragePtr object_storage,
    IcebergMetadataFilesCachePtr metadata_cache,
    const ContextPtr & local_context,
    LoggerPtr log,
    const std::optional<String> & table_uuid,
    bool validate)
{
    return getMetadataJSONManagedObjectImpl(
        metadata_file_path, object_storage, metadata_cache, local_context, log, table_uuid, validate)->getMetadataObject();
}

Poco::JSON::Object::Ptr getMetadataJSONObject(
    const String & metadata_file_path,
    ObjectStoragePtr object_storage,
    IcebergMetadataFilesCachePtr metadata_cache,
    const ContextPtr & local_context,
    LoggerPtr log,
    const std::optional<String> & table_uuid)
{
    return getMetadataJSONObjectImpl(
        metadata_file_path, object_storage, metadata_cache, local_context, log, table_uuid, /* validate = */ true);
}

IcebergMetadataFilesCacheCellPtr getMetadataJSONManagedObject(
    const String & metadata_file_path,
    ObjectStoragePtr object_storage,
    IcebergMetadataFilesCachePtr metadata_cache,
    const ContextPtr & local_context,
    LoggerPtr log,
    const std::optional<String> & table_uuid)
{
    return getMetadataJSONManagedObjectImpl(
        metadata_file_path, object_storage, metadata_cache, local_context, log, table_uuid, /* validate = */ true);
}

/// Returns type and required
std::pair<Poco::Dynamic::Var, bool> getIcebergType(DataTypePtr type, Int32 & iter)
{
    switch (type->getTypeId())
    {
        case TypeIndex::UInt8:
            if (isBool(type))
                return {Iceberg::f_boolean, true};
            [[fallthrough]];
        case TypeIndex::Int8:
        case TypeIndex::Int16:
        case TypeIndex::UInt16:
        case TypeIndex::Int32:
            /// Iceberg has no 8- or 16-bit integers.
            return {"int", true};
        case TypeIndex::UInt32:
        case TypeIndex::Int64:
            return {"long", true};
        case TypeIndex::UInt64:
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "Type {} cannot be stored in Iceberg: the widest Iceberg integer type is the signed 64-bit `long`, "
                "which cannot represent every UInt64 value. Use Int64 or Decimal(20, 0) instead",
                type->getName());
        case TypeIndex::Float32:
            return {"float", true};
        case TypeIndex::Float64:
            return {"double", true};
        case TypeIndex::Date:
        case TypeIndex::Date32:
            return {"date", true};
        case TypeIndex::DateTime:
        case TypeIndex::DateTime64:
            return {"timestamp", true};
        case TypeIndex::String:
            return {"string", true};
        case TypeIndex::UUID:
            return {"uuid", true};
        case TypeIndex::Decimal32:
        case TypeIndex::Decimal64:
        case TypeIndex::Decimal128:
        case TypeIndex::Decimal256:
            return {fmt::format("decimal({}, {})", getDecimalPrecision(*type), getDecimalScale(*type)), true};
        case TypeIndex::Tuple:
        {
            auto type_tuple = boost::static_pointer_cast<const DataTypeTuple>(type);
            Poco::JSON::Object::Ptr result = new Poco::JSON::Object;
            result->set(Iceberg::f_type, "struct");
            Poco::JSON::Array::Ptr fields = new Poco::JSON::Array;
            size_t iter_names = 1;
            size_t iter_fields = iter;
            iter += type_tuple->getElements().size();
            for (const auto & element : type_tuple->getElements())
            {
                Poco::JSON::Object::Ptr field = new Poco::JSON::Object;
                ++iter_fields;
                field->set(Iceberg::f_id, iter_fields);
                field->set(Iceberg::f_name, type_tuple->getNameByPosition(iter_names));
                /// Recurse on the element itself: `getNormalizedType` would rename a nested
                /// tuple's elements to "1", "2", ... (`DataTypeTuple::getNormalizedType`).
                auto child_type = getIcebergType(element, iter);
                field->set(Iceberg::f_required, child_type.second);
                field->set(Iceberg::f_type, child_type.first);
                fields->add(field);
                ++iter_names;
            }
            result->set(Iceberg::f_fields, fields);
            return {result, true};
        }
        case TypeIndex::Array:
        {
            auto type_array = boost::static_pointer_cast<const DataTypeArray>(type);
            Poco::JSON::Object::Ptr field = new Poco::JSON::Object;

            field->set(Iceberg::f_type, "list");
            ++iter;
            field->set(Iceberg::f_element_id, iter);
            auto child_type = getIcebergType(type_array->getNestedType(), iter);
            field->set(Iceberg::f_element, child_type.first);
            field->set(Iceberg::f_element_required, child_type.second);
            return {field, true};
        }
        case TypeIndex::Map:
        {
            auto type_map = boost::static_pointer_cast<const DataTypeMap>(type);
            Poco::JSON::Object::Ptr field = new Poco::JSON::Object;

            field->set(Iceberg::f_type, "map");
            ++iter;
            field->set(Iceberg::f_key_id, iter);
            ++iter;
            field->set(Iceberg::f_value_id, iter);

            field->set(Iceberg::f_key, getIcebergType(type_map->getKeyType(), iter).first);
            auto value_type = getIcebergType(type_map->getValueType(), iter);
            field->set(Iceberg::f_value, value_type.first);
            field->set(Iceberg::f_value_required, value_type.second);
            return {field, true};
        }
        case TypeIndex::Nullable:
        {
            auto type_nullable = boost::static_pointer_cast<const DataTypeNullable>(type);
            return {getIcebergType(type_nullable->getNestedType(), iter).first, false};
        }
        case TypeIndex::Variant:
        {
            if (type->getCustomName() && type->getCustomName()->getName() == "Geometry")
                return {Iceberg::f_geometry, false};
            if (type->getCustomName())
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unsupported type for iceberg {}", type->getName());
            return {Iceberg::f_variant, false};
        }
        case TypeIndex::Dynamic:
            return {Iceberg::f_variant, false};
        default:
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unsupported type for iceberg {}", type->getName());
    }
}

bool canGetAvroType(const DataTypePtr & type)
{
    /// Must agree with `getAvroType`.
    switch (type->getTypeId())
    {
        case TypeIndex::UInt8:
        case TypeIndex::Int8:
        case TypeIndex::UInt16:
        case TypeIndex::Int16:
        case TypeIndex::Int32:
        case TypeIndex::Date:
        case TypeIndex::Date32:
        case TypeIndex::Time:
        case TypeIndex::UInt32:
        case TypeIndex::UInt64:
        case TypeIndex::Int64:
        case TypeIndex::DateTime:
        case TypeIndex::Float32:
        case TypeIndex::Float64:
        case TypeIndex::String:
        case TypeIndex::UUID:
        case TypeIndex::Decimal32:
        case TypeIndex::Decimal64:
        case TypeIndex::Decimal128:
        case TypeIndex::Decimal256:
            return true;
        case TypeIndex::DateTime64:
            return getDecimalScale(*type) == 6;
        case TypeIndex::Nullable:
            return canGetAvroType(assert_cast<const DataTypeNullable &>(*type).getNestedType());
        default:
            return false;
    }
}

bool isIcebergVariantType(const DataTypePtr & type)
{
    return type->getTypeId() == TypeIndex::Dynamic || (type->getTypeId() == TypeIndex::Variant && !type->getCustomName());
}

static bool icebergTypeContainsVariant(const Poco::Dynamic::Var & type)
{
    if (type.isString())
        return type.extract<String>() == Iceberg::f_variant;

    const auto & object = type.extract<Poco::JSON::Object::Ptr>();
    const auto kind = object->getValue<String>(Iceberg::f_type);
    if (kind == "struct")
    {
        const auto fields = object->getArray(Iceberg::f_fields);
        for (UInt32 i = 0; i < fields->size(); ++i)
            if (icebergTypeContainsVariant(fields->getObject(i)->get(Iceberg::f_type)))
                return true;
        return false;
    }
    if (kind == "list")
        return icebergTypeContainsVariant(object->get(Iceberg::f_element));
    if (kind == "map")
        return icebergTypeContainsVariant(object->get(Iceberg::f_key)) || icebergTypeContainsVariant(object->get(Iceberg::f_value));
    return false;
}

void checkIcebergTypeSupportedByFormatVersion(const Poco::Dynamic::Var & type, Int64 format_version, const String & column_name)
{
    if (format_version < 3 && icebergTypeContainsVariant(type))
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Cannot store the column {} in an Iceberg table of format version {}: the Iceberg type `variant` requires format "
            "version 3",
            column_name, format_version);
}

Poco::Dynamic::Var getAvroType(DataTypePtr type, Int32 field_id, bool is_binary)
{
    switch (type->getTypeId())
    {
        case TypeIndex::UInt8:
            if (isBool(type))
                return "boolean";
            [[fallthrough]];
        case TypeIndex::Int8:
        case TypeIndex::UInt16:
        case TypeIndex::Int16:
        case TypeIndex::Int32:
        case TypeIndex::Date:
        case TypeIndex::Date32:
        case TypeIndex::Time:
            return "int";
        case TypeIndex::UInt32:
        case TypeIndex::UInt64:
        case TypeIndex::Int64:
        case TypeIndex::DateTime:
            return "long";
        case TypeIndex::DateTime64:
        {
            if (getDecimalScale(*type) != 6)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unsupported type for iceberg {}", type->getName());

            Poco::JSON::Object::Ptr timestamp_type = new Poco::JSON::Object;
            timestamp_type->set("type", "long");
            timestamp_type->set("logicalType", "timestamp-micros");
            timestamp_type->set("adjust-to-utc", assert_cast<const DataTypeDateTime64 &>(*type).hasExplicitTimeZone());
            return timestamp_type;
        }
        case TypeIndex::Float32:
            return "float";
        case TypeIndex::Float64:
            return "double";
        case TypeIndex::String:
            return is_binary ? "bytes" : "string";
        case TypeIndex::UUID:
        {
            Poco::JSON::Object::Ptr uuid_type = new Poco::JSON::Object;
            uuid_type->set("type", "fixed");
            uuid_type->set("size", 16);
            uuid_type->set("name", fmt::format("uuid_{}", field_id));
            uuid_type->set("logicalType", "uuid");
            return uuid_type;
        }
        case TypeIndex::Decimal32:
        case TypeIndex::Decimal64:
        case TypeIndex::Decimal128:
        case TypeIndex::Decimal256:
        {
            const UInt32 precision = getDecimalPrecision(*type);
            const UInt32 scale = getDecimalScale(*type);

            Poco::JSON::Object::Ptr decimal_type = new Poco::JSON::Object;
            decimal_type->set("type", "fixed");
            decimal_type->set("size", getDecimalMinimalByteSize(precision));
            /// `fixed` is a named Avro type, so the name must be unique within the manifest schema:
            /// two partition fields of the same decimal shape must not both define `decimal_P_S`.
            decimal_type->set("name", fmt::format("decimal_{}_{}_{}", precision, scale, field_id));
            decimal_type->set("logicalType", "decimal");
            decimal_type->set("precision", precision);
            decimal_type->set("scale", scale);
            return decimal_type;
        }
        case TypeIndex::Nullable:
        {
            /// Iceberg manifest partition fields backed by ClickHouse `Nullable(T)`
            /// must be encoded as an Avro `["null", T]` union so the manifest can
            /// distinguish NULL from the inner type's default value (issue #105852).
            auto type_nullable = boost::static_pointer_cast<const DataTypeNullable>(type);
            Poco::JSON::Array::Ptr union_array = new Poco::JSON::Array;
            union_array->add("null");
            union_array->add(getAvroType(type_nullable->getNestedType(), field_id, is_binary));
            return union_array;
        }
        default:
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unsupported type for iceberg {}", type->getName());
    }
}

static Poco::JSON::Object::Ptr getPartitionField(
    ASTPtr partition_by_element,
    const std::unordered_map<String, Int32> & column_name_to_source_id,
    Int32 & partition_iter)
{
    const auto * partition_function = partition_by_element->as<ASTFunction>();
    if (!partition_function)
    {
        const auto * ast_identifier = partition_by_element->as<ASTIdentifier>();
        if (!ast_identifier)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown expression for partitioning: {}", partition_by_element->formatForLogging());

        Poco::JSON::Object::Ptr result = new Poco::JSON::Object;
        auto field = ast_identifier->name();
        auto it = column_name_to_source_id.find(field);
        if (it == column_name_to_source_id.end())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown field to partition {}", field);
        result->set(Iceberg::f_name, field);
        result->set(Iceberg::f_source_id, it->second);
        ++partition_iter;
        result->set(Iceberg::f_field_id, partition_iter);
        result->set(Iceberg::f_transform, "identity");
        return result;
    }

    std::optional<String> field;
    std::optional<Int64> param;
    for (const auto & child : partition_function->children)
    {
        const auto * expression_list = child->as<ASTExpressionList>();
        if (!expression_list)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unsupported partitioning for Iceberg table.");

        for (const auto & expression_list_child : expression_list->children)
        {
            const auto * identifier = expression_list_child->as<ASTIdentifier>();
            if (identifier)
            {
                if (field.has_value())
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Functions with multiple arguments are not supported in Iceberg.");
                field = identifier->name();
            }
            const auto * literal = expression_list_child->as<ASTLiteral>();
            if (literal)
            {
                param = literal->value.safeGet<Int64>();
            }
        }
    }
    if (!field)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Functions with no arguments are not supported in Iceberg.");

    Poco::JSON::Object::Ptr result = new Poco::JSON::Object;
    result->set(Iceberg::f_name, field.value());

    if (!column_name_to_source_id.contains(*field))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown field to partition {}", *field);
    result->set(Iceberg::f_source_id, column_name_to_source_id.at(*field));
    ++partition_iter;
    result->set(Iceberg::f_field_id, partition_iter);

    const String function_name = normalizeIcebergTransformFunctionName(partition_function->name);
    if (function_name == "identity")
    {
        result->set(Iceberg::f_transform, "identity");
        return result;
    }
    else if (function_name == "icebergYear")
    {
        result->set(Iceberg::f_transform, "year");
        return result;
    }
    else if (function_name == "icebergMonth")
    {
        result->set(Iceberg::f_transform, "month");
        return result;
    }
    else if (function_name == "icebergDay")
    {
        result->set(Iceberg::f_transform, "day");
        return result;
    }
    else if (function_name == "icebergHour")
    {
        result->set(Iceberg::f_transform, "hour");
        return result;
    }
    else if (function_name == "icebergTruncate")
    {
        if (!param.has_value())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "TRUNCATE function for iceberg partitioning requires one integer parameter");
        result->set(Iceberg::f_transform, fmt::format("truncate[{}]", *param));
        return result;
    }
    else if (function_name == "icebergBucket")
    {
        if (!param.has_value())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "BUCKET function for iceberg partitioning requires one integer parameter");
        result->set(Iceberg::f_transform, fmt::format("bucket[{}]", *param));
        return result;
    }

    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unsupported function for iceberg partitioning {}", partition_function->name);
}

static std::pair<Poco::JSON::Object::Ptr, Int32> getPartitionSpec(
    ASTPtr partition_by,
    const std::unordered_map<String, Int32> & column_name_to_source_id)
{
    Poco::JSON::Object::Ptr result = new Poco::JSON::Object;
    result->set(Iceberg::f_spec_id, 0);

    Poco::JSON::Array::Ptr fields = new Poco::JSON::Array;
    /// Partition field ids start at 1000. The first field gets 1000 after the pre-increment.
    Int32 partition_iter = 999;
    if (partition_by)
    {
        if (const auto * partition_function = partition_by->as<ASTFunction>(); partition_function && partition_function->name == "tuple")
        {
            for (const auto & child : partition_function->children)
            {
                const auto * expression_list = child->as<ASTExpressionList>();
                for (const auto & expression_list_child : expression_list->children)
                {
                    auto partition_field = getPartitionField(expression_list_child, column_name_to_source_id, partition_iter);
                    fields->add(partition_field);
                }
            }
        }
        else
        {
            auto partition_field = getPartitionField(partition_by, column_name_to_source_id, partition_iter);
            fields->add(partition_field);
        }
    }

    result->set(Iceberg::f_fields, fields);
    return {result, partition_iter};
}

static String parseColumnArgument(const ASTPtr & arg_ast, const String & clickhouse_name, const String & error_suffix)
{
    const auto * identifier = arg_ast ? arg_ast->as<ASTIdentifier>() : nullptr;
    if (!identifier)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Invalid iceberg sort order function {}: {}",
            clickhouse_name, error_suffix);
    return identifier->name();
}

static std::pair<String, String> parseFunction(const ASTPtr & func_object)
{
    const static std::unordered_map<String, String> clickhouse_name_to_iceberg = {
            {"identity", "identity"},
            {"icebergBucket", "bucket"},
            {"icebergTruncate", "truncate"},
            {"icebergYear", "year"},
            {"icebergMonth", "month"},
            {"icebergDay", "day"},
            {"icebergHour", "hour"}
        };

    const auto * func = func_object ? func_object->as<ASTFunction>() : nullptr;
    if (!func)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid iceberg sort order expression, expected a function");

    const String & clickhouse_name = func->name;
    const auto it = clickhouse_name_to_iceberg.find(normalizeIcebergTransformFunctionName(clickhouse_name));
    if (it == clickhouse_name_to_iceberg.end())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unsupported function {} for iceberg", clickhouse_name);

    const auto * args_list = func->arguments ? func->arguments->as<ASTExpressionList>() : nullptr;
    if (!args_list)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid iceberg sort order function {}: arguments are missing", clickhouse_name);
    const auto & args = args_list->children;

    std::optional<size_t> arg;
    String column_name;

    if (args.size() == 1)
    {
        column_name = parseColumnArgument(args[0], clickhouse_name, "expected a column identifier as an argument");
    }
    else if (args.size() == 2)
    {
        const auto * literal = args[0] ? args[0]->as<ASTLiteral>() : nullptr;
        if (!literal)
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "Invalid iceberg sort order function {}: expected (integer_literal, column_identifier), but there is no integer_literal",
                clickhouse_name);

        column_name = parseColumnArgument(args[1], clickhouse_name, "expected (integer_literal, column_identifier), but there is no column_identifier");

        UInt64 u_param = 0;
        Int64 i_param = 0;
        if (literal->value.tryGet(u_param))
            arg = static_cast<size_t>(u_param);
        else if (literal->value.tryGet(i_param) && i_param >= 0)
            arg = static_cast<size_t>(i_param);
        else
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "Invalid iceberg sort order function {}: expected a non-negative integer literal as first argument",
                clickhouse_name);
    }
    else
    {
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Invalid iceberg sort order function {}: expected 1 or 2 arguments, but got {}",
            clickhouse_name, args.size());
    }

    String transform = it->second;
    if (arg.has_value())
        transform += "[" + std::to_string(arg.value()) + "]";

    return {transform, column_name};
}

static ASTPtr unwrapOrderByElement(ASTPtr ast)
{
    if (!ast)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid iceberg sort order expression");
    if (const auto * elem = ast->as<ASTStorageOrderByElement>())
    {
        if (elem->children.size() != 1 || !elem->children.front())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid iceberg sort order expression");
        return elem->children.front();
    }
    return ast;
}


/// Parse transform and argument from input parameter
/// "x" -> {"identity", "x"}
/// "identity(x)" -> {"identity", "x"}
/// "bucket(16, x)" -> {"bucket[16]", "x"}
static std::pair<String, String> parseTransformAndColumnElement(ASTPtr element)
{
    element = unwrapOrderByElement(element);

    if (const auto * identifier = element->as<ASTIdentifier>())
        return {"identity", identifier->name()};

    if (const auto * func = element->as<ASTFunction>(); func && func->name != "tuple")
        return parseFunction(element);

    throw Exception(
        ErrorCodes::BAD_ARGUMENTS,
        "Invalid iceberg sort order expression '{}', expected a column identifier or a supported function",
        element->getColumnName());
}

static std::vector<std::pair<String, String>> parseTransformAndColumnPairs(ASTPtr object)
{
    if (!object)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Invalid iceberg sort order expression");

    std::vector<std::pair<String, String>> result;

    if (const auto * expression_list = object->as<ASTExpressionList>())
    {
        result.reserve(expression_list->children.size());
        for (const auto & child : expression_list->children)
        {
            result.push_back(parseTransformAndColumnElement(child));
        }
        return result;
    }

    if (const auto * identifier = object->as<ASTIdentifier>())
    {
        result.push_back({"identity", identifier->name()});
        return result;
    }

    if (const auto * func = object->as<ASTFunction>(); func && func->name == "tuple")
    {
        const auto * args_list = func->arguments ? func->arguments->as<ASTExpressionList>() : nullptr;
        if (!args_list)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid iceberg sort order tuple expression");

        result.reserve(args_list->children.size());
        for (const auto & child : args_list->children)
        {
            result.push_back(parseTransformAndColumnElement(child));
        }
        return result;
    }

    result.push_back(parseTransformAndColumnElement(object));
    return result;
}

std::pair<Poco::JSON::Object::Ptr, String> createEmptyMetadataFile(
    const String & path_location,
    const ColumnsDescription & columns,
    ASTPtr partition_by,
    ASTPtr order_by,
    ContextPtr context,
    UInt64 format_version)
{
    std::unordered_map<String, Int32> column_name_to_source_id;
    static Poco::UUIDGenerator uuid_generator;

    Poco::JSON::Object::Ptr new_metadata_file_content = new Poco::JSON::Object;
    new_metadata_file_content->set(Iceberg::f_format_version, format_version);
    new_metadata_file_content->set(Iceberg::f_table_uuid, uuid_generator.createRandom().toString());
    new_metadata_file_content->set(Iceberg::f_location, path_location);
    if (format_version > 1)
        new_metadata_file_content->set(Iceberg::f_last_sequence_number, 0);
    /// Row lineage starts at table creation. No rows yet, so the next row id is 0.
    if (format_version >= 3)
        new_metadata_file_content->set(Iceberg::f_next_row_id, 0);

    auto now = std::chrono::system_clock::now();
    auto ms = duration_cast<std::chrono::milliseconds>(now.time_since_epoch());
    new_metadata_file_content->set(Iceberg::f_last_updated_ms, ms.count());
    new_metadata_file_content->set(Iceberg::f_current_schema_id, 0);

    Poco::JSON::Object::Ptr schema_representation = new Poco::JSON::Object;
    schema_representation->set(Iceberg::f_type, "struct");
    schema_representation->set(Iceberg::f_schema_id, 0);

    Poco::JSON::Array::Ptr schema_fields = new Poco::JSON::Array;
    /// Top-level columns get ids 1..N; nested tuple/array/map children get ids
    /// N+1.. via the shared `iter`. After the loop `iter` is the max assigned
    /// field id, which is what last-column-id must record (not the top-level
    /// column count) so a later ADD COLUMN does not reuse a nested field id.
    Int32 iter = static_cast<Int32>(columns.size());
    Int32 iter_for_initial_columns = 0;
    for (const auto & column : columns)
    {
        Poco::JSON::Object::Ptr field = new Poco::JSON::Object;
        ++iter_for_initial_columns;
        field->set(Iceberg::f_id, iter_for_initial_columns);
        field->set(Iceberg::f_name, column.name);
        auto type = getIcebergType(column.type, iter);
        checkIcebergTypeSupportedByFormatVersion(type.first, format_version, column.name);
        field->set(Iceberg::f_required, type.second);
        field->set(Iceberg::f_type, type.first);
        column_name_to_source_id[column.name] = iter_for_initial_columns;
        schema_fields->add(field);
    }
    new_metadata_file_content->set(Iceberg::f_last_column_id, iter);
    schema_representation->set(Iceberg::f_fields, schema_fields);
    Poco::JSON::Array::Ptr schema_array = new Poco::JSON::Array;
    schema_array->add(schema_representation);
    new_metadata_file_content->set(Iceberg::f_schemas, schema_array);

    new_metadata_file_content->set(Iceberg::f_default_spec_id, 0);
    Poco::JSON::Object::Ptr partition_spec = new Poco::JSON::Object;
    partition_spec->set(Iceberg::f_spec_id, 0);
    partition_spec->set(Iceberg::f_fields, Poco::JSON::Array::Ptr(new Poco::JSON::Array));
    Poco::JSON::Array::Ptr partition_specs = new Poco::JSON::Array;
    const auto & [part_spec, last_partition_id] = getPartitionSpec(partition_by, column_name_to_source_id);
    const auto partition_fields = part_spec->getArray(Iceberg::f_fields);
    for (UInt32 i = 0; i < partition_fields->size(); ++i)
    {
        const auto partition_field = partition_fields->getObject(i);
        const auto source_id = partition_field->getValue<Int32>(Iceberg::f_source_id);
        if (icebergTypeContainsVariant(schema_fields->getObject(source_id - 1)->get(Iceberg::f_type)))
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "Cannot partition an Iceberg table by the column {}: the Iceberg type `variant` cannot be a partition source, "
                "only primitive types can",
                partition_field->getValue<String>(Iceberg::f_name));
    }
    partition_specs->add(part_spec);
    new_metadata_file_content->set(Iceberg::f_partition_specs, partition_specs);
    new_metadata_file_content->set(Iceberg::f_last_partition_id, last_partition_id);
    new_metadata_file_content->set(Iceberg::f_current_snapshot_id, -1);

    /// No snapshots yet, so no refs.
    new_metadata_file_content->set(Iceberg::f_refs, Poco::JSON::Object::Ptr(new Poco::JSON::Object));
    new_metadata_file_content->set(Iceberg::f_snapshots, Poco::JSON::Array::Ptr(new Poco::JSON::Array));
    new_metadata_file_content->set(Iceberg::f_statistics, Poco::JSON::Array::Ptr(new Poco::JSON::Array));
    new_metadata_file_content->set(Iceberg::f_snapshot_log, Poco::JSON::Array::Ptr(new Poco::JSON::Array));
    new_metadata_file_content->set(Iceberg::f_metadata_log, Poco::JSON::Array::Ptr(new Poco::JSON::Array));

    /// The spec reserves sort order id 0 for the unsorted order.
    Int64 sort_order_id = 0;
    Poco::JSON::Object::Ptr sort_order = new Poco::JSON::Object;

    if (order_by)
    {
        auto sort_columns_key_description = KeyDescription::getKeyFromAST(order_by, columns, {}, context);

        SortDescription sort_description;
        Names sort_columns = sort_columns_key_description.column_names;
        std::vector<bool> reverse_flags = sort_columns_key_description.reverse_flags;

        auto transform_and_column_pairs = parseTransformAndColumnPairs(order_by);
        if (transform_and_column_pairs.size() != sort_columns.size())
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "Invalid iceberg sort order: expected {} elements, but got {}",
                sort_columns.size(),
                transform_and_column_pairs.size());

        /// Resolves columns and struct fields nested in them, but nothing inside a list or a map.
        IcebergSchemaProcessor schema_processor(/*allow_geo_parser=*/ true);
        schema_processor.addIcebergTableSchema(schema_representation);

        Poco::JSON::Array::Ptr sorting_fields = new Poco::JSON::Array;
        for (size_t i = 0; i < transform_and_column_pairs.size(); ++i)
        {
            const auto & [transform_name, column_name] = transform_and_column_pairs[i];
            const auto source_id = schema_processor.tryGetColumnIDByName(/*schema_id=*/ 0, column_name);
            if (!source_id)
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS,
                    "Cannot sort an Iceberg table by {}: it is neither a column nor a field of a tuple column",
                    column_name);
            const auto source_type = removeNullable(schema_processor.getFieldCharacteristics(/*schema_version=*/ 0, *source_id).type);
            if (isDynamic(source_type))
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS,
                    "Cannot sort an Iceberg table by {}: the Iceberg type `variant` cannot be a sort source, only primitive types can",
                    column_name);
            if (!column_name_to_source_id.contains(column_name))
            {
                if (isTuple(source_type) || isArray(source_type) || isMap(source_type))
                    throw Exception(
                        ErrorCodes::BAD_ARGUMENTS,
                        "Cannot sort an Iceberg table by {}: a field of a tuple column must have a primitive type to be sorted by, got {}",
                        column_name,
                        source_type->getName());
            }
            Poco::JSON::Object::Ptr sorting_field = new Poco::JSON::Object;
            sorting_field->set(f_source_id, *source_id);
            sorting_field->set(f_transform, transform_name);
            const bool descending = !reverse_flags.empty() && reverse_flags[i];
            sorting_field->set(f_direction, descending ? "desc" : "asc");
            /// ClickHouse sorts NULLs as greater than any value, see `sortBlockByKeyDescription`.
            sorting_field->set(f_null_order, descending ? "nulls-first" : "nulls-last");
            sorting_fields->add(sorting_field);
        }
        sort_order->set(Iceberg::f_fields, sorting_fields);

        /// ORDER BY with no sorting fields (i.e., ORDER BY tuple()) represents the unsorted order.
        sort_order_id = sorting_fields->size() ? 1 : 0;
    }
    else
    {
        sort_order->set(Iceberg::f_fields, Poco::JSON::Array::Ptr(new Poco::JSON::Array));
    }

    new_metadata_file_content->set(Iceberg::f_default_sort_order_id, sort_order_id);
    sort_order->set(Iceberg::f_order_id, sort_order_id);

    Poco::JSON::Array::Ptr sort_orders = new Poco::JSON::Array;
    sort_orders->add(sort_order);
    new_metadata_file_content->set(Iceberg::f_sort_orders, sort_orders);

    setFormatVersion1SchemaAndPartitionSpec(new_metadata_file_content);

    return {new_metadata_file_content, stringifyJSON(new_metadata_file_content, 4)};
}

CompressionMethod setMetadataCompressionCodecProperty(Poco::JSON::Object::Ptr metadata_object, const ContextPtr & context)
{
    const auto & compression_method_str = context->getSettingsRef()[Setting::iceberg_metadata_compression_method].value;
    const auto compression_method = chooseCompressionMethod(compression_method_str, compression_method_str);
    if (compression_method_str.empty())
        return compression_method;

    /// Key on the raw setting: an explicit `none` must reach a catalog that defaults to gzip.
    const String codec_name = compression_method == CompressionMethod::None ? "none" : toContentEncodingName(compression_method);
    Poco::JSON::Object::Ptr properties = metadata_object->getObject("properties");
    if (!properties)
    {
        properties = new Poco::JSON::Object;
        metadata_object->set("properties", properties);
    }
    properties->set("write.metadata.compression-codec", codec_name);
    return compression_method;
}

Poco::JSON::Object::Ptr getDefaultPartitionSpec(const Poco::JSON::Object::Ptr & metadata)
{
    const auto specs = tryGetPartitionSpecs(metadata);
    if (!specs)
    {
        if (tryGetInt32Value(metadata, f_format_version) == 1)
            throw Exception(
                ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
                "Cannot resolve the partition spec of Iceberg table metadata: neither '{}' nor '{}' field is present",
                f_partition_specs,
                f_partition_spec);
        throw Exception(
            ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
            "Cannot resolve the partition spec of Iceberg table metadata: '{}' field is missing",
            f_partition_specs);
    }

    Int32 default_spec_id = 0;
    if (metadata->has(f_partition_specs))
    {
        if (!metadata->has(f_default_spec_id))
            throw Exception(
                ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
                "Cannot resolve the partition spec of Iceberg table metadata: '{}' field is missing",
                f_default_spec_id);
        default_spec_id = metadata->getValue<Int32>(f_default_spec_id);
    }

    for (UInt32 i = 0; i < specs->size(); ++i)
    {
        const auto spec = specs->getObject(i);
        if (spec && spec->has(f_spec_id) && spec->getValue<Int32>(f_spec_id) == default_spec_id && spec->getArray(f_fields))
            return spec;
    }
    throw Exception(
        ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
        "Cannot resolve the partition spec of Iceberg table metadata: there is no partition spec with '{}' {}",
        f_spec_id,
        default_spec_id);
}

void setFormatVersion1SchemaAndPartitionSpec(Poco::JSON::Object::Ptr metadata)
{
    if (metadata->getValue<Int32>(f_format_version) != 1)
        return;

    metadata->set(f_schema, deepCopy(parseTableSchemaV2Method(metadata).first));

    const auto default_spec = getDefaultPartitionSpec(metadata);
    if (!metadata->has(f_partition_specs))
    {
        Poco::JSON::Array::Ptr specs = new Poco::JSON::Array;
        specs->add(deepCopy(default_spec));
        metadata->set(f_partition_specs, specs);
        metadata->set(f_default_spec_id, default_spec->getValue<Int32>(f_spec_id));
    }
    metadata->set(f_partition_spec, deepCopy(default_spec->getArray(f_fields)));
}

template <typename LoadFunc>
static MetadataFileWithInfo getOrLoadLatestMetadataFileAndVersion(
    IcebergMetadataFilesCachePtr metadata_cache,
    const String & table_path,
    const std::optional<String> & table_uuid,
    const ContextPtr & local_context,
    bool force_fetch_latest_metadata,
    LoadFunc && load_fn)
{
    /// We'll query latest metadata from either cache or the actual remote catalog with a certain configured tolerance of staleness
    size_t tolerated_staleness_ms = static_cast<size_t>(local_context->getSettingsRef()[Setting::iceberg_metadata_staleness_ms]);
    /// If the force is been requested (normally it's required by certain types of operations), the tolerance will be 0 and we'll go to the remote catalog
    if (force_fetch_latest_metadata)
        tolerated_staleness_ms = 0;

    if (metadata_cache)
    {
        return metadata_cache->getOrSetLatestMetadataVersion(
            table_path,
            table_uuid,
            load_fn,
            tolerated_staleness_ms
        )->latest_metadata;
    }
    return load_fn();
}

/// Returns `std::nullopt` if the table has no `version-hint.text`. A hint that exists but cannot be read throws.
static std::optional<String> readVersionHintIfExists(
    const ObjectStoragePtr & object_storage, const String & table_path, const std::function<void(const String & path)> & check_access)
{
    const String version_hint_path = pathToGenericString(std::filesystem::path(table_path) / "metadata" / "version-hint.text");
    if (check_access)
        check_access(version_hint_path);
    if (!object_storage->exists(StoredObject(version_hint_path)))
        return std::nullopt;
    String content;
    auto buf = object_storage->readObject(StoredObject(version_hint_path), ReadSettings{});
    readString(content, *buf);
    return content;
}

/**
 * Each version of table metadata is stored in a `metadata` directory and
 * has one of 2 formats:
 *   1) v<V>.metadata.json, where V - metadata version.
 *   2) <V>-<random-uuid>.metadata.json, where V - metadata version
 *   Any other name has no version: it is skipped when ranking by version.

On S3 and Azure, with `iceberg_list_only_v_prefixed_metadata_files`, a read with no pointer setting takes the files named `v...` as the only candidates whenever any exist.

We use table_uuid both for metadata cache queries and selection of the latest metadata file.
For legacy reasons, we keep the option to not use table_uuid for metadata file selection.
 */
static MetadataFileWithInfo getLatestMetadataFileAndVersion(
    const ObjectStoragePtr & object_storage,
    const String & table_path,
    const DataLakeStorageSettings & data_lake_settings,
    IcebergMetadataFilesCachePtr metadata_cache,
    const ContextPtr & local_context,
    std::optional<String> table_uuid,
    bool use_table_uuid_for_metadata_file_selection,
    bool force_fetch_latest_metadata,
    bool ignore_metadata_pointer_overrides,
    const std::function<void(const String & path)> & check_access)
{
    auto load_fn = [&]()
    {
        if (check_access)
            check_access((std::filesystem::path(table_path) / "metadata" / "").string());
        auto log = getLogger("IcebergMetadataFileResolver");
        MostRecentMetadataFileSelectionWay selection_way
            = data_lake_settings[DataLakeStorageSetting::iceberg_recent_metadata_file_by_last_updated_ms_field].value
            ? MostRecentMetadataFileSelectionWay::BY_LAST_UPDATED_MS_FIELD
            : MostRecentMetadataFileSelectionWay::BY_METADATA_FILE_VERSION;
        bool need_all_metadata_files_parsing = (selection_way == MostRecentMetadataFileSelectionWay::BY_LAST_UPDATED_MS_FIELD)
            || (table_uuid.has_value() && use_table_uuid_for_metadata_file_selection);

        const bool list_v_prefixed_names_only = local_context->getSettingsRef()[Setting::iceberg_list_only_v_prefixed_metadata_files]
            && !ignore_metadata_pointer_overrides && !need_all_metadata_files_parsing
            && !data_lake_settings[DataLakeStorageSetting::iceberg_use_version_hint].value
            && !data_lake_settings[DataLakeStorageSetting::iceberg_metadata_file_path].changed;

        std::vector<String> metadata_files;
        String listed_prefix;
        {
            PrefixListing listing;
            Stopwatch listing_watch;
            for (size_t attempt = 0; attempt < MAX_LIST_RETRIES; ++attempt)
            {
                /// Manifests and manifest lists share this directory but are never named `v...`.
                if (list_v_prefixed_names_only)
                    listing = listPrefixNonRecursive(*object_storage, table_path, "metadata", "v", ".metadata.json");
                if (!list_v_prefixed_names_only || listing.matched.empty())
                    listing = listPrefixNonRecursive(*object_storage, table_path, "metadata", "", ".metadata.json");
                if (!listing.matched.empty())
                    break;
                if (attempt + 1 < MAX_LIST_RETRIES)
                    LOG_DEBUG(
                        log,
                        "Listing of metadata files for Iceberg table with path {} returned no usable metadata file "
                        "(attempt {} of {}), retrying",
                        table_path,
                        attempt + 1,
                        MAX_LIST_RETRIES);
            }
            metadata_files = std::move(listing.matched);
            listed_prefix = std::move(listing.listed_prefix);
            if (metadata_files.empty())
            {
                throw Exception(
                    ErrorCodes::FILE_DOESNT_EXIST,
                    "The metadata file for Iceberg table with path {} doesn't exist. {} listing attempts over {} ms found "
                    "no .metadata.json under {}, which held {}",
                    table_path,
                    MAX_LIST_RETRIES,
                    listing_watch.elapsedMilliseconds(),
                    listed_prefix,
                    describeListedObjects(listing.entries, listed_prefix, MAX_REPORTED_LISTING_ENTRIES));
            }
        }

        /// A candidate outside the scheme the table itself commits through counts a version sequence
        /// that is not this table's, so it must not be ranked against this table's files. A pointer
        /// declares the scheme; uuid selection identifies files by content and needs no name rule.
        std::optional<bool> own_scheme_is_version_numbered;
        std::optional<String> declared_target;
        Int32 declared_target_version = 0;
        if (!(table_uuid.has_value() && use_table_uuid_for_metadata_file_selection))
        {
            /// The version a pointer names may be stale, which is why these callers list instead,
            /// but the scheme it spells is this table's. A commit advances the hint and never the
            /// explicit path, so only the hint spells it here; a reader obeys the explicit path.
            String pointer_content;
            bool pointer_is_version_hint = false;
            if (data_lake_settings[DataLakeStorageSetting::iceberg_use_version_hint].value
                && (ignore_metadata_pointer_overrides
                    || !data_lake_settings[DataLakeStorageSetting::iceberg_metadata_file_path].changed))
            {
                /// A hint that cannot be read leaves the scheme unknown, and guessing it here would
                /// widen what a destructive caller may delete, so the read is allowed to throw. A hint
                /// that is known to be absent declares nothing, as without `iceberg_use_version_hint`:
                /// a commit takes back a hint it created when the object storage reports no `ETag` for it.
                if (auto hint = readVersionHintIfExists(object_storage, table_path, check_access))
                {
                    pointer_content = std::move(*hint);
                    pointer_is_version_hint = true;
                }
            }
            else if (data_lake_settings[DataLakeStorageSetting::iceberg_metadata_file_path].changed)
                pointer_content = data_lake_settings[DataLakeStorageSetting::iceberg_metadata_file_path].value;
            if (auto target = metadataPointerTargetName(pointer_content))
            {
                const bool version_numbered = isVersionNumberedCommitScheme(*target);
                /// A bare version number addresses a compressed spelling of the name just as well,
                /// so `v<N>.` is what identifies the file the pointer means, not the whole name.
                const String target_prefix = target->substr(0, target->size() - strlen(".metadata.json")) + ".";
                bool scheme_present = false;
                bool target_present = false;
                String only_spelling;
                size_t spellings = 0;
                for (const auto & path : metadata_files)
                {
                    String name = pathToGenericString(std::filesystem::path(path).filename());
                    /// A commit in progress leaves one of these behind and it is never a candidate,
                    /// so counting its name as a scheme would describe the table by a file that
                    /// cannot be current.
                    if (isTemporaryMetadataFile(name))
                        continue;
                    if (isVersionNumberedCommitScheme(name) == version_numbered)
                        scheme_present = true;
                    if (name == *target)
                        target_present = true;
                    else if (version_numbered && isVersionNumberedCommitScheme(name) && name.starts_with(target_prefix))
                    {
                        only_spelling = name;
                        ++spellings;
                    }
                }
                /// A pointer naming a file declares nothing unless that file is really there, and a
                /// bare version number needs one spelling of it to be unambiguous.
                if (scheme_present && (version_numbered || target_present))
                {
                    /// Hiding the other scheme hides the file the table committed last unless the name
                    /// that declares it is both a commit order and current: a uuid-named one is neither,
                    /// and an explicit path no commit advances may predate a change of writer.
                    if (!ignore_metadata_pointer_overrides || (version_numbered && pointer_is_version_hint))
                        own_scheme_is_version_numbered = version_numbered;
                    /// A file that is really there says more than the scheme: this table committed it,
                    /// so nothing older is current and nothing else holds its version. A bare version
                    /// number names one spelling of it, and two spellings name neither.
                    if (ignore_metadata_pointer_overrides)
                    {
                        if (!target_present && spellings > 1)
                            throw Exception(
                                ErrorCodes::BAD_ARGUMENTS,
                                "Iceberg table with path {} holds {} metadata files spelling the version its pointer "
                                "names ('{}'), so which of them is current cannot be determined. Refusing, because "
                                "this operation deletes or rewrites metadata. Remove the spelling that is not current",
                                table_path,
                                spellings,
                                *target);
                        if (target_present || spellings == 1)
                        {
                            declared_target = target_present ? *target : only_spelling;
                            declared_target_version = getMetadataFileAndVersion(*declared_target).version;
                        }
                    }
                }
            }
        }

        std::vector<ShortMetadataFileInfo> metadata_files_with_versions;
        metadata_files_with_versions.reserve(metadata_files.size());
        size_t temporary_candidates = 0;
        String unversioned_metadata_file;
        bool has_versioned_candidate = false;
        for (const auto & path : metadata_files)
        {
            String filename = pathToGenericString(std::filesystem::path(path).filename());
            if (isTemporaryMetadataFile(filename))
            {
                ++temporary_candidates;
                continue;
            }
            if (own_scheme_is_version_numbered && isVersionNumberedCommitScheme(filename) != *own_scheme_is_version_numbered)
                continue;
            if (!tryGetMetadataFileVersion(filename))
            {
                if (ignore_metadata_pointer_overrides)
                    throw Exception(
                        ErrorCodes::BAD_ARGUMENTS,
                        "Iceberg table with path {} has metadata file '{}', whose name has no version number, so it "
                        "cannot be ordered against the other metadata files. Refusing, because this operation deletes "
                        "or rewrites metadata. Remove or rename it",
                        table_path,
                        path);
                if (selection_way == MostRecentMetadataFileSelectionWay::BY_METADATA_FILE_VERSION)
                {
                    LOG_DEBUG(log, "Skipping metadata file {}, its name has no version number", path);
                    unversioned_metadata_file = path;
                    continue;
                }
            }
            else
                has_versioned_candidate = true;
            auto [version, metadata_file_path, compression_method, _] = getMetadataFileAndVersion(path);

            if (need_all_metadata_files_parsing)
            {
                if (check_access)
                    check_access(metadata_file_path);
                /// A candidate may be another table's metadata file, so it is checked only once it is chosen.
                auto metadata_file_object = getMetadataJSONObjectImpl(
                    metadata_file_path, object_storage, metadata_cache, local_context, log, table_uuid, /* validate = */ false);
                if (table_uuid.has_value() && use_table_uuid_for_metadata_file_selection)
                {
                    if (metadata_file_object->has(Iceberg::f_table_uuid))
                    {
                        auto current_table_uuid = metadata_file_object->getValue<String>(Iceberg::f_table_uuid);
                        if (normalizeUuid(table_uuid.value()) == normalizeUuid(current_table_uuid))
                        {
                            metadata_files_with_versions.emplace_back(
                                version, getLastUpdatedMs(*metadata_file_object, metadata_file_path), metadata_file_path);
                        }
                    }
                    else
                    {
                        Int64 format_version = metadata_file_object->getValue<Int64>(Iceberg::f_format_version);
                        throw Exception(
                            format_version == 1 ? ErrorCodes::BAD_ARGUMENTS : ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
                            "Table UUID is not specified in some metadata files for table by path {}",
                            metadata_file_path);
                    }
                }
                else
                {
                    metadata_files_with_versions.emplace_back(version, getLastUpdatedMs(*metadata_file_object, metadata_file_path), metadata_file_path);
                }
            }
            else
            {
                metadata_files_with_versions.emplace_back(version, 0, metadata_file_path);
            }
        }

        if (!has_versioned_candidate && !unversioned_metadata_file.empty())
            throw Exception(
                ErrorCodes::FILE_DOESNT_EXIST,
                "Iceberg table with path {} has no metadata file named `v<N>.metadata.json`, `v<N>-<uuid>.metadata.json` "
                "or `<N>-<uuid>.metadata.json`, so the latest one cannot be found by its version number. Read one of the "
                "other metadata files, such as '{}', with `iceberg_metadata_file_path`, or select the latest by "
                "`iceberg_recent_metadata_file_by_last_updated_ms_field`",
                table_path,
                unversioned_metadata_file);

        if (metadata_files_with_versions.empty())
        {
            const String candidates = describeObjectKeys(metadata_files, listed_prefix, MAX_REPORTED_LISTING_ENTRIES);
            const char * candidate_noun = metadata_files.size() == 1 ? "candidate" : "candidates";
            if (table_uuid.has_value() && use_table_uuid_for_metadata_file_selection)
            {
                throw Exception(
                    ErrorCodes::FILE_DOESNT_EXIST,
                    "The metadata file for Iceberg table with path {} and table UUID {} doesn't exist. "
                    "{} {} found under {}, {} of them temporary commit files: {}",
                    table_path,
                    table_uuid.value(),
                    metadata_files.size(),
                    candidate_noun,
                    listed_prefix,
                    temporary_candidates,
                    candidates);
            }
            throw Exception(
                ErrorCodes::FILE_DOESNT_EXIST,
                "The metadata file for Iceberg table with path {} doesn't exist. "
                "{} {} found under {}, {} of them temporary commit files: {}",
                table_path,
                metadata_files.size(),
                candidate_noun,
                listed_prefix,
                temporary_candidates,
                candidates);
        }

        /// Two schemes among the candidates mean no `v<N>` pointer declared one, and their numbers are
        /// unrelated: the highest can name a file this table never committed, or sit either side of a
        /// uuid-named declaration. A destructive caller cannot undo rooting there.
        if (ignore_metadata_pointer_overrides)
        {
            bool version_numbered_candidate = false;
            bool uuid_named_candidate = false;
            for (const auto & candidate : metadata_files_with_versions)
            {
                if (isVersionNumberedCommitScheme(pathToGenericString(std::filesystem::path(candidate.path).filename())))
                    version_numbered_candidate = true;
                else
                    uuid_named_candidate = true;
            }
            if (version_numbered_candidate && uuid_named_candidate && declared_target
                && !isVersionNumberedCommitScheme(*declared_target))
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS,
                    "Iceberg table with path {} declares '{}' as its current metadata file, but the table also "
                    "holds `v<N>.metadata.json` files, whose numbers cannot be ordered against a "
                    "`<N>-<uuid>.metadata.json` one, so a file this table committed may rank either side of the "
                    "declared one. Refusing, because this operation deletes or rewrites metadata. Declare the "
                    "current `v<N>.metadata.json` instead, or remove the metadata files of the other scheme",
                    table_path,
                    *declared_target);
            if (version_numbered_candidate && uuid_named_candidate)
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS,
                    "Iceberg table with path {} has metadata files named `v<N>.metadata.json` and metadata "
                    "files named `<N>-<uuid>.metadata.json`, and nothing declares which of the two schemes "
                    "this table commits through, so its current metadata file cannot be identified. "
                    "Refusing, because this operation deletes or rewrites metadata. Declare the current "
                    "`v<N>.metadata.json` with `iceberg_use_version_hint = 1` and a "
                    "`metadata/version-hint.text` naming it, or remove the metadata files of the other scheme",
                    table_path);
        }

        /// Get the latest version of metadata file: v<V>.metadata.json
        auto ranks_below = [selection_way](const ShortMetadataFileInfo & a, const ShortMetadataFileInfo & b)
        {
            if (selection_way == MostRecentMetadataFileSelectionWay::BY_LAST_UPDATED_MS_FIELD)
                return a.last_updated_ms < b.last_updated_ms;
            return a.version < b.version;
        };

        const ShortMetadataFileInfo & latest_metadata_file_info
            = *std::max_element(metadata_files_with_versions.begin(), metadata_files_with_versions.end(), ranks_below);

        /// Ranking selected another file than the one the table declares current: either the
        /// declaration is stale or that file was never committed, and nothing here tells which.
        /// Only a higher `v<N>` is no disagreement, that number exists because a commit wrote it.
        if (declared_target)
        {
            const bool superseded_in_own_scheme = isVersionNumberedCommitScheme(*declared_target)
                && latest_metadata_file_info.version > declared_target_version;
            if (!superseded_in_own_scheme
                && std::filesystem::path(latest_metadata_file_info.path).filename() != *declared_target)
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS,
                    "Iceberg table with path {} declares '{}' as its current metadata file, but ranking selects "
                    "'{}', so which one is current cannot be determined. Refusing, because this operation deletes "
                    "or rewrites metadata. Point the table at the newest committed metadata file, or remove the "
                    "one that is not current",
                    table_path,
                    *declared_target,
                    latest_metadata_file_info.path);
        }

        /// `max_element` returns the first of equal elements, so a candidate ranking equal to the
        /// winner was separated from it by listing order alone. Ambiguity is whatever the policy in
        /// force cannot order: one number spelled plain and compressed, or one timestamp on two numbers.
        if (own_scheme_is_version_numbered || ignore_metadata_pointer_overrides)
            for (const auto & candidate : metadata_files_with_versions)
                if (candidate.path != latest_metadata_file_info.path
                    && !ranks_below(candidate, latest_metadata_file_info)
                    && !ranks_below(latest_metadata_file_info, candidate))
                    throw Exception(
                        ErrorCodes::BAD_ARGUMENTS,
                        "Iceberg table with path {} has two metadata files that rank equal by {}: '{}' and '{}', "
                        "so which one is current cannot be determined. Remove or rename the one that is not current",
                        table_path,
                        selection_way == MostRecentMetadataFileSelectionWay::BY_LAST_UPDATED_MS_FIELD
                            ? "their last-updated-ms field"
                            : "their version number",
                        latest_metadata_file_info.path,
                        candidate.path);

        return MetadataFileWithInfo{
            latest_metadata_file_info.version,
            latest_metadata_file_info.path,
            getCompressionMethodFromMetadataFile(latest_metadata_file_info.path)};
    };

    return getOrLoadLatestMetadataFileAndVersion(metadata_cache, table_path, table_uuid, local_context, force_fetch_latest_metadata, load_fn);
}

MetadataFileWithInfo getLatestOrExplicitMetadataFileAndVersion(
    const ObjectStoragePtr & object_storage,
    const String & table_path,
    const DataLakeStorageSettings & data_lake_settings,
    IcebergMetadataFilesCachePtr metadata_cache,
    const ContextPtr & local_context,
    Poco::Logger * log,
    const std::optional<String> & table_uuid,
    CompressionMethod known_compression_method,
    bool force_fetch_latest_metadata,
    bool ignore_metadata_pointer_overrides,
    const std::function<void(const String & path)> & check_access)
{
    if (data_lake_settings[DataLakeStorageSetting::iceberg_metadata_file_path].changed && !ignore_metadata_pointer_overrides)
    {
        auto explicit_metadata_path = data_lake_settings[DataLakeStorageSetting::iceberg_metadata_file_path].value;
        if (explicit_metadata_path.contains('\0'))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Iceberg metadata file path contains a null byte");
        LOG_TEST(log, "Explicit metadata file path is specified {}, will read from this metadata file", explicit_metadata_path);
        std::filesystem::path p(explicit_metadata_path);
        auto it = p.begin();
        if (it != p.end())
        {
            if (*it == "." || *it == "..")
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Relative paths are not allowed");
        }
        String resolved_path = resolvePathInsideTable(table_path, explicit_metadata_path);
        return getMetadataFileAndVersion(resolved_path);
    }
    else if (data_lake_settings[DataLakeStorageSetting::iceberg_metadata_table_uuid].changed)
    {
        String explicit_table_uuid = data_lake_settings[DataLakeStorageSetting::iceberg_metadata_table_uuid].value;
        if (table_uuid.has_value())
        {
            if (normalizeUuid(explicit_table_uuid) != table_uuid.value())
            {
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS,
                    "Explicit table UUID '{}' doesn't match the one from table properties '{}'",
                    normalizeUuid(explicit_table_uuid),
                    table_uuid.value());
            }
        }
        LOG_TEST(
            log,
            "Explicit table UUID is specified {}, will read the latest metadata file for Iceberg table at path {}",
            explicit_table_uuid,
            table_path);
        return getLatestMetadataFileAndVersion(
            object_storage,
            table_path,
            data_lake_settings,
            metadata_cache,
            local_context,
            normalizeUuid(explicit_table_uuid),
            true,
            force_fetch_latest_metadata,
            ignore_metadata_pointer_overrides,
            check_access);
    }
    else if (data_lake_settings[DataLakeStorageSetting::iceberg_use_version_hint].value && !ignore_metadata_pointer_overrides)
    {
        auto load_fn = [&]
        {
            ProfileEventTimeIncrement<Microseconds> watch(ProfileEvents::IcebergVersionHintReadMicroseconds);
            /// A table without the hint is resolved by listing, as without `iceberg_use_version_hint`: a commit
            /// takes back a hint it created when the object storage reports no `ETag` for it, and a writer
            /// without the setting never creates one. A hint that is there but cannot be read still throws.
            const std::optional<String> metadata_file = readVersionHintIfExists(object_storage, table_path, check_access);
            if (!metadata_file)
            {
                LOG_DEBUG(log, "Version hint file of Iceberg table with path {} does not exist, falling back to listing", table_path);
            }
            else
            {
                auto resolved = resolveMetadataFilenameFromVersionHint(
                    *metadata_file, table_path, object_storage, known_compression_method, local_context, check_access);
                if (resolved.has_value())
                {
                    LOG_TEST(log, "Version hint file points to {}, will read from this metadata file", *resolved);
                    ProfileEvents::increment(ProfileEvents::IcebergVersionHintUsed);
                    return getMetadataFileAndVersion(pathToGenericString(std::filesystem::path(table_path) / "metadata" / fs::path(*resolved).filename()));
                }
                LOG_WARNING(log, "Version hint content '{}' could not be resolved to a metadata file, falling back to listing", *metadata_file);
            }
            return getLatestMetadataFileAndVersion(
                object_storage,
                table_path,
                data_lake_settings,
                metadata_cache,
                local_context,
                table_uuid,
                false,
                /* force_fetch_latest_metadata */ true,
                ignore_metadata_pointer_overrides,
                check_access);
        };
        return getOrLoadLatestMetadataFileAndVersion(metadata_cache, table_path, table_uuid, local_context, force_fetch_latest_metadata, load_fn);
    }

    {
        return getLatestMetadataFileAndVersion(
            object_storage,
            table_path,
            data_lake_settings,
            metadata_cache,
            local_context,
            table_uuid,
            false,
            force_fetch_latest_metadata,
            ignore_metadata_pointer_overrides,
            check_access);
    }
}

CatalogMetadataFilePath getCatalogMetadataFilePath(const std::shared_ptr<DataLake::ICatalog> & catalog, const String & table_identifier)
{
    DataLake::TableMetadata table_metadata;
    table_metadata.withDataLakeSpecificProperties().withLocation();
    const auto & [namespace_name, table_name] = DataLake::parseTableName(table_identifier);
    catalog->getTableMetadata(namespace_name, table_name, table_metadata);

    auto specific_properties = table_metadata.getDataLakeSpecificProperties();
    if (!specific_properties.has_value() || specific_properties->iceberg_metadata_file_location.empty())
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Catalog did not return a metadata file location for table '{}.{}'",
            namespace_name, table_name);

    return {
        .location = specific_properties->iceberg_metadata_file_location,
        .path = table_metadata.getMetadataLocation(specific_properties->iceberg_metadata_file_location)};
}

MetadataFileWithInfo getLatestMetadataFileAndVersionWithCatalog(
    const ObjectStoragePtr & object_storage,
    const std::shared_ptr<DataLake::ICatalog> & catalog,
    const String & table_identifier,
    const String & table_path,
    const DataLakeStorageSettings & data_lake_settings,
    IcebergMetadataFilesCachePtr metadata_cache,
    const ContextPtr & local_context,
    Poco::Logger * log,
    const std::optional<String> & table_uuid,
    CompressionMethod known_compression_method,
    bool ignore_metadata_pointer_overrides,
    const std::function<void(const String & path)> & check_access)
{
    if (!catalog)
        return getLatestOrExplicitMetadataFileAndVersion(
            object_storage,
            table_path,
            data_lake_settings,
            metadata_cache,
            local_context,
            log,
            table_uuid,
            known_compression_method,
            /* force_fetch_latest_metadata */ true,
            ignore_metadata_pointer_overrides,
            check_access);

    const auto catalog_metadata_file = getCatalogMetadataFilePath(catalog, table_identifier);
    DataLakeStorageSettings effective_settings = data_lake_settings;
    effective_settings[DataLakeStorageSetting::iceberg_metadata_file_path] = catalog_metadata_file.path;

    /// A catalog's pointer IS the committed state, so it is resolved rather than overridden.
    auto result = getLatestOrExplicitMetadataFileAndVersion(
        object_storage,
        table_path,
        effective_settings,
        metadata_cache,
        local_context,
        log,
        table_uuid,
        known_compression_method,
        /* force_fetch_latest_metadata */ true,
        /* ignore_metadata_pointer_overrides */ false,
        check_access);
    result.catalog_metadata_location = catalog_metadata_file.location;
    return result;
}


std::pair<Poco::JSON::Object::Ptr, Int32> parseTableSchemaV2Method(const Poco::JSON::Object::Ptr & metadata_object)
{
    Poco::JSON::Object::Ptr schema;
    if (!metadata_object->has(f_current_schema_id))
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS, "Cannot parse Iceberg table schema: '{}' field is missing in metadata", f_current_schema_id);
    auto current_schema_id = metadata_object->getValue<int>(f_current_schema_id);
    if (!metadata_object->has(f_schemas))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot parse Iceberg table schema: '{}' field is missing in metadata", f_schemas);
    auto schemas = metadata_object->get(f_schemas).extract<Poco::JSON::Array::Ptr>();
    if (schemas->size() == 0)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot parse Iceberg table schema: '{}' field is empty", f_schemas);
    for (uint32_t i = 0; i != schemas->size(); ++i)
    {
        auto current_schema = schemas->getObject(i);
        if (!current_schema->has(f_schema_id))
        {
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot parse Iceberg table schema: '{}' field is missing in schema", f_schema_id);
        }
        if (current_schema->getValue<int>(f_schema_id) == current_schema_id)
        {
            schema = current_schema;
        }
    }

    if (!schema)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS, R"(There is no schema with "{}" that matches "{}" in metadata)", f_schema_id, f_current_schema_id);
    if (schema->getValue<int>(f_schema_id) != current_schema_id)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS, R"(Field "{}" of the schema doesn't match "{}" in metadata)", f_schema_id, f_current_schema_id);
    return {schema, current_schema_id};
}

std::pair<Poco::JSON::Object::Ptr, Int32> parseTableSchemaV1Method(const Poco::JSON::Object::Ptr & metadata_object)
{
    if (!metadata_object->has(f_schema))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot parse Iceberg table schema: '{}' field is missing in metadata", f_schema);
    Poco::JSON::Object::Ptr schema = metadata_object->getObject(f_schema);
    /// `schema-id` of the legacy `schema` is optional, the schema is then the schema 0 (as in Java).
    if (!schema->has(f_schema_id) || schema->isNull(f_schema_id))
    {
        /// A copy: the metadata object is shared through the metadata files cache.
        schema = deepCopy(schema);
        schema->set(f_schema_id, 0);
    }
    return {schema, schema->getValue<Int32>(f_schema_id)};
}

std::pair<Poco::JSON::Object::Ptr, Int32> parseCurrentTableSchema(const Poco::JSON::Object::Ptr & metadata_object)
{
    /// `schema` is deprecated and may be stale (a writer that evolved the schema only via `schemas`), so `schemas` wins when present.
    if (metadata_object->has(f_schemas) || metadata_object->getValue<Int32>(f_format_version) >= 2)
        return parseTableSchemaV2Method(metadata_object);
    return parseTableSchemaV1Method(metadata_object);
}

Poco::JSON::Array::Ptr getDefaultSortOrderFields(const Poco::JSON::Object::Ptr & metadata_object)
{
    auto sort_order_id = metadata_object->getValue<Int64>(f_default_sort_order_id);
    Poco::JSON::Array::Ptr sort_orders = metadata_object->getArray(f_sort_orders);

    for (UInt32 i = 0; i < sort_orders->size(); ++i)
    {
        auto sort_order = sort_orders->getObject(i);
        if (sort_order->getValue<Int64>(f_order_id) == sort_order_id)
            return sort_order->getArray(f_fields);
    }
    return nullptr;
}

/// ClickHouse orders floats and UUIDs differently from Iceberg, truncates `binary` by characters, not bytes, and
/// truncates `int` in 64 bits, where Iceberg wraps around in 32.
static bool isOrderedAsInIceberg(const String & transform, const String & type)
{
    if (transform == "icebergBucket" || transform == "icebergYear" || transform == "icebergMonth" || transform == "icebergDay"
        || transform == "icebergHour")
        return true;
    if (transform != "identity" && transform != "icebergTruncate")
        return false;
    if (type == Iceberg::f_binary || type == Iceberg::f_int)
        return transform == "identity";
    return type == Iceberg::f_boolean || type == Iceberg::f_long || type == Iceberg::f_bigint
        || type == Iceberg::f_date || type == Iceberg::f_time || type.starts_with("timestamp") || type == Iceberg::f_string
        || type.starts_with("decimal(") || type.starts_with("fixed[");
}

bool isDefaultSortOrderOrderedAsInIceberg(const Poco::JSON::Object::Ptr & metadata_object, const Poco::JSON::Object::Ptr & schema)
{
    const auto types = IcebergSchemaProcessor::collectIcebergPrimitiveTypesById(schema->getArray(Iceberg::f_fields));
    auto sort_fields = Iceberg::getDefaultSortOrderFields(metadata_object);
    for (UInt32 i = 0; i < sort_fields->size(); ++i)
    {
        auto field = sort_fields->getObject(i);
        auto transform = Iceberg::parseTransformAndArgument(field->getValue<String>(Iceberg::f_transform));
        auto type = types.find(field->getValue<Int64>(Iceberg::f_source_id));
        if (!transform || type == types.end() || !isOrderedAsInIceberg(transform->transform_name, type->second))
            return false;
    }
    return true;
}

KeyDescription getSortingKeyDescriptionFromMetadata(Poco::JSON::Object::Ptr metadata_object, const NamesAndTypesList & ch_schema, ContextPtr local_context, SortDescription * sort_description)
{
    auto fields = getDefaultSortOrderFields(metadata_object);
    if (!fields || fields->size() == 0)
        return KeyDescription{};

    std::unordered_map<Int64, String> source_id_to_column_name;
    auto [schema, current_schema_id] = parseCurrentTableSchema(metadata_object);

    auto mapper = createColumnMapper(schema)->getStorageColumnEncoding();
    for (const auto & [col_name, source_id] : mapper)
    {
        source_id_to_column_name[source_id] = col_name;
    }

    String order_by_str;
    std::vector<int> nulls_directions;

    for (UInt32 field_index = 0; field_index < fields->size(); ++field_index)
    {
        auto field = fields->getObject(field_index);
        auto source_id = field->getValue<Int64>(f_source_id);
        auto column = source_id_to_column_name.find(source_id);
        /// No such column in the current schema: drop the sort order, as for an unknown transform.
        if (column == source_id_to_column_name.end())
            return KeyDescription{};
        const auto & column_name = column->second;
        int direction = field->getValue<String>(f_direction) == "asc" ? 1 : -1;
        nulls_directions.push_back(field->optValue<String>(f_null_order, "") == "nulls-first" ? -direction : direction);
        auto iceberg_transform_name = field->getValue<String>(f_transform);
        std::optional<TransformAndArgument> clickhouse_transform_name;
        try
        {
            clickhouse_transform_name = parseTransformAndArgument(iceberg_transform_name);
        }
        catch (const Exception & e)
        {
            if (e.code() != ErrorCodes::BAD_ARGUMENTS)
                throw;
        }
        if (!clickhouse_transform_name.has_value())
        {
            /// An unknown or malformed transform is not a reason to reject the table: an Iceberg
            /// sort order is only an optimization hint, so drop it and read/write the table as unsorted.
            return KeyDescription{};
        }
        /// Quote the column name so identifiers with special characters (e.g. `@timestamp`)
        /// produce a parseable ORDER BY clause.
        auto quoted_column_name = backQuoteIfNeed(column_name);
        String full_argument;
        if (clickhouse_transform_name->transform_name != "identity")
        {
            full_argument = clickhouse_transform_name->transform_name + "(";
            if (clickhouse_transform_name->argument)
            {
                full_argument += std::to_string(*clickhouse_transform_name->argument) +  ", ";
            }
            full_argument += quoted_column_name + ")";
        }
        else
        {
            full_argument = quoted_column_name;
        }
        if (direction == 1)
            order_by_str += fmt::format("{} ASC,", full_argument);
        else
            order_by_str += fmt::format("{} DESC,", full_argument);
    }
    order_by_str.pop_back();
    auto key = KeyDescription::parse(order_by_str, ColumnsDescription(ch_schema), {}, local_context, true);
    if (sort_description)
        for (size_t i = 0; i < key.column_names.size(); ++i)
            sort_description->emplace_back(key.column_names[i], key.reverse_flags.empty() || !key.reverse_flags[i] ? 1 : -1, nulls_directions[i]);
    return key;
}

DataTypePtr getFunctionResultType(const String & iceberg_transform_name, DataTypePtr source_type)
{
    if (iceberg_transform_name.starts_with("identity") || iceberg_transform_name.starts_with("truncate"))
        return source_type;
    return make_intrusive<DataTypeInt32>();
}

void sortBlockByKeyDescription(Block & block, const KeyDescription & sort_description, SortDescription & result_sort_description, ContextPtr context)
{
    Block source_block;
    for (const auto & required_column : sort_description.expression->getRequiredColumns())
    {
        if (block.has(required_column))
            source_block.insert(block.getByName(required_column));
        /// A struct field in the key, e.g. `t.a`, is a subcolumn of a block column.
        else if (auto subcolumn = block.findSubcolumnByName(required_column))
            source_block.insert(std::move(*subcolumn));
    }

    const auto & keys = sort_description.expression_list_ast->children;
    for (size_t i = 0; i < keys.size(); ++i)
    {
        String sort_column_name = sort_description.column_names[i];
        const bool is_identifier = keys[i]->as<ASTIdentifier>();
        if (!is_identifier || !block.has(sort_column_name))
        {
            /// Each key is evaluated alone on its own inputs, so a column named like the key is never taken for it.
            /// A computed key is not named like a source column, which a later identity key may denote.
            ASTPtr key_ast = keys[i];
            auto key_actions = analyzeExpressionToActions(key_ast, source_block.getNamesAndTypesList(), context);
            Block key_block;
            for (const auto & column_name : key_actions->getRequiredColumns())
                key_block.insert(source_block.getByName(column_name));
            key_actions->execute(key_block);

            auto key_column = key_block.getByName(sort_column_name);
            while (block.has(key_column.name) || (!is_identifier && source_block.has(key_column.name)))
                key_column.name = "_" + key_column.name;
            sort_column_name = key_column.name;
            block.insert(std::move(key_column));
        }
        result_sort_description[i].column_name = sort_column_name;
    }
    sortBlock(block, result_sort_description);
}

void forEachAvroEntry(
    const String & filename,
    ObjectStoragePtr object_storage,
    ContextPtr context,
    const String & logger_name,
    std::function<void(const avro::GenericDatum &)> callback)
{
    RelativePathWithMetadata relative_path_with_metadata(filename);
    auto manifest_list_buf = createReadBuffer(relative_path_with_metadata, object_storage, context, getLogger(logger_name));

    auto input_stream = std::make_unique<AvroInputStreamReadBufferAdapter>(*manifest_list_buf);
    auto reader_base = std::make_unique<avro::DataFileReaderBase>(std::move(input_stream), MAX_AVRO_SCHEMA_DEPTH);
    avro::DataFileReader<avro::GenericDatum> reader(std::move(reader_base));

    if (reader.readerSchema().root()->type() != avro::AVRO_RECORD)
        throw Exception(
            ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
            "Avro file {} has root schema type {}, but Iceberg manifest-list entries must be records",
            filename,
            static_cast<int>(reader.readerSchema().root()->type()));

    avro::GenericDatum datum(reader.readerSchema());
    while (reader.read(datum))
        callback(datum);
}

namespace
{

/// Iceberg keeps a decimal partition value as an Avro `fixed`: the unscaled value in two's-complement
/// big-endian form, using the minimum number of bytes. ClickHouse reads such a `fixed` as a `String`,
/// so restore the decimal here. Accumulate into the unsigned counterpart, pre-filled with the sign
/// bits, so that the sign extension comes out of the shifts themselves.
///
/// The result always uses `Decimal256` as its carrier, whatever the width of the ClickHouse type of the
/// column is: Iceberg allows widening `decimal(P, S)` to `decimal(P', S)`, and `Field` ordering and
/// equality dispatch on the variant tag before they look at the number, so a `Decimal64` written before
/// the widening would never match the `Decimal128` of a manifest written after it. Keeping one carrier
/// makes the normalized tuple of a partition independent of the schema of the manifest that wrote it.
/// The scale is unaffected: widening a decimal may not change it.
template <typename DecimalType>
Field decodePartitionDecimal(const String & bytes, const IDataType & type)
{
    using NativeType = typename DecimalType::NativeType;
    using UnsignedType = make_unsigned_t<NativeType>;

    if (bytes.empty() || bytes.size() > sizeof(NativeType))
        throw Exception(
            ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
            "Iceberg partition value of a decimal column is {} bytes long, which does not fit into {} bytes of {}",
            bytes.size(),
            sizeof(NativeType),
            type.getName());

    UnsignedType unscaled_value = (bytes[0] & 0x80) ? ~UnsignedType(0) : UnsignedType(0);
    for (const auto byte : bytes)
        unscaled_value = (unscaled_value << 8) | static_cast<UInt8>(byte);

    return DecimalField<Decimal256>(Int256(static_cast<NativeType>(unscaled_value)), getDecimalScale(type));
}

Field decodePartitionDecimalByType(const String & bytes, const IDataType & type)
{
    if (checkDecimal<Decimal32>(type))
        return decodePartitionDecimal<Decimal32>(bytes, type);
    if (checkDecimal<Decimal64>(type))
        return decodePartitionDecimal<Decimal64>(bytes, type);
    if (checkDecimal<Decimal128>(type))
        return decodePartitionDecimal<Decimal128>(bytes, type);
    if (checkDecimal<Decimal256>(type))
        return decodePartitionDecimal<Decimal256>(bytes, type);
    throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected decimal type {} of an Iceberg partition column", type.getName());
}

}

Field normalizePartitionValue(const Field & value, const DataTypePtr & type)
{
    const auto & value_type = removeNullable(type);

    /// ClickHouse used to write a timestamp partition value as a simple long in Avro.
    if (value.getType() == Field::Types::Int64 && WhichDataType(value_type).isDateTime64())
        return DecimalField<Decimal64>(value.safeGet<Int64>(), getDecimalScale(*value_type));

    /// ClickHouse used to write a `boolean` partition value as an Avro `int`.
    if (value.getType() == Field::Types::Int64 && isBool(value_type))
        return Field(static_cast<UInt64>(value.safeGet<Int64>() != 0));

    if (value.getType() == Field::Types::String && WhichDataType(value_type).isDecimal())
        return decodePartitionDecimalByType(value.safeGet<String>(), *value_type);

    if (value.getType() == Field::Types::String && WhichDataType(value_type).isUUID())
    {
        if (auto uuid = deserializeUUIDFromBinaryRepr(value.safeGet<String>()))
            return *uuid;
    }

    /// A decimal that a manifest already carried in a decoded form: bring it to the canonical carrier
    /// too, so that it matches the value decoded from the raw `fixed` of another manifest.
    if (Field::isDecimal(value.getType()) && value.getType() != Field::Types::Decimal256
        && WhichDataType(value_type).isDecimal())
        return convertFieldToTypeOrThrow(value, DataTypeDecimal<Decimal256>(DecimalUtils::max_precision<Decimal256>, getDecimalScale(*value_type)));

    return value;
}

Field convertPartitionValueToType(const Field & value, const DataTypePtr & type)
{
    Field normalized = normalizePartitionValue(value, type);

    /// Partition values are kept in a canonical decimal carrier, which is not the carrier of the column
    /// type in general; a consumer that hands the value to code typed by the column has to bring it back.
    const auto & value_type = removeNullable(type);
    if (Field::isDecimal(normalized.getType()) && WhichDataType(value_type).isDecimal())
        return convertFieldToTypeOrThrow(normalized, *value_type);

    return normalized;
}

DB::Row normalizePartitionKeyValue(
    const DB::Row & partition_key_value,
    const PartitionSpecification & partition_specification,
    const IcebergSchemaProcessor & schema_processor,
    Int32 schema_id)
{
    DB::Row result = partition_key_value;

    for (const auto & partition_field : partition_specification)
    {
        /// Only these transforms keep the type of the source column, so only for them the ClickHouse
        /// type of the source column tells how the stored partition value has to be interpreted.
        /// A `bucket`, `year`, `month`, `day` or `hour` value is an integer of its own, unrelated to
        /// the type of the source column, and must be left alone.
        const auto transform_name = Poco::toLower(partition_field.transform_name);
        if (transform_name != "identity" && !transform_name.starts_with("truncate"))
            continue;

        if (partition_field.tuple_index < 0 || static_cast<size_t>(partition_field.tuple_index) >= result.size())
            continue;

        const auto name_and_type = schema_processor.tryGetFieldCharacteristics(schema_id, partition_field.source_id);
        if (!name_and_type.has_value())
            continue;

        auto & value = result[partition_field.tuple_index];
        value = normalizePartitionValue(value, name_and_type->type);
    }

    return result;
}

PartitionColumnValues getIdentityPartitionColumnValues(
    const ProcessedManifestFileEntry & manifest_file_entry, const IcebergSchemaProcessor & schema_processor)
{
    const auto & partition_key_value = manifest_file_entry.normalized_partition_key_value;
    if (partition_key_value.empty())
        return {};

    PartitionColumnValues result;
    for (const auto & partition_field : *manifest_file_entry.common_partition_specification)
    {
        if (Poco::toLower(partition_field.transform_name) != "identity")
            continue;

        if (partition_field.tuple_index < 0 || static_cast<size_t>(partition_field.tuple_index) >= partition_key_value.size())
            continue;

        const auto name_and_type
            = schema_processor.tryGetFieldCharacteristics(manifest_file_entry.resolved_schema_id, partition_field.source_id);
        if (!name_and_type.has_value())
            continue;

        Field value = convertFieldToTypeOrThrow(
            normalizePartitionValue(partition_key_value[partition_field.tuple_index], name_and_type->type), *name_and_type->type);

        const Int32 schema_id = manifest_file_entry.resolved_schema_id;
        const Names path = schema_processor.getFieldPath(schema_id, partition_field.source_id);

        /// A reader header may carry the field flattened or any of its ancestor tuples: one site per prefix.
        std::vector<std::pair<String, Names>> injection_sites;
        String joined;
        for (size_t k = 0; k < path.size(); ++k)
        {
            if (k)
                joined += '.';
            joined += path[k];
            /// An identifier resolves a top-level column before a subcolumn, so `path[0]` is unambiguous;
            /// a deeper prefix shared with another column or subcolumn denotes neither.
            if (k > 0 && !schema_processor.flatNameIdentifiesOneColumn(schema_id, joined))
                continue;
            injection_sites.emplace_back(joined, Names(path.begin() + k + 1, path.end()));
        }
        std::ranges::reverse(injection_sites);

        result.push_back(IdentityPartitionColumn{name_and_type->name, std::move(injection_sites), std::move(value)});
    }

    return result;
}

std::optional<Int32> tryGetIdentityPartitionSourceId(
    const IdentityPartitionColumn & column, const IcebergSchemaProcessor & schema_processor, Int32 schema_id)
{
    if (column.injection_sites.empty())
        return {};

    /// The site of the top-level column has the whole element path of the field.
    const auto & [column_name, element_path]
        = *std::ranges::max_element(column.injection_sites, {}, [](const auto & site) { return site.second.size(); });
    Names path{column_name};
    path.insert(path.end(), element_path.begin(), element_path.end());
    if (auto source_id = schema_processor.tryGetFieldIdByPath(schema_id, path))
        return source_id;

    /// An initiator that does not send the sites names a field of a struct by the dot-joined name alone.
    if (element_path.empty())
        return schema_processor.tryGetColumnIDByName(schema_id, column_name);
    return {};
}

void addDefaultsOfStructsWithIdentityPartitionValues(
    ColumnMapper & column_mapper,
    const PartitionColumnValues & identity_partition_columns,
    const IcebergSchemaProcessor & schema_processor,
    Int32 schema_id)
{
    /// The element paths of the structs that have a non-NULL partition value. A struct goes before the structs in it.
    std::set<Names> struct_paths;
    for (const auto & column : identity_partition_columns)
    {
        if (column.value.isNull())
            continue;
        const auto source_id = tryGetIdentityPartitionSourceId(column, schema_processor, schema_id);
        const auto path = source_id ? schema_processor.tryGetFieldPath(schema_id, *source_id) : std::nullopt;
        if (!path)
            continue;
        for (size_t size = 1; size < path->size(); ++size)
            struct_paths.emplace(path->begin(), path->begin() + size);
    }

    /// The defaults are keyed by the dot-joined names, which several fields can have: the default of the field at `field_path`.
    auto find_default = [&](const String & name, const Names & field_path) -> const ColumnMapper::IcebergInitialDefault *
    {
        const auto * initial_defaults = column_mapper.getIcebergInitialDefaultsOfName(name);
        if (!initial_defaults)
            return nullptr;
        for (const auto & initial_default : *initial_defaults)
            if (schema_processor.tryGetFieldPath(schema_id, static_cast<Int32>(initial_default.field_id)) == field_path)
                return &initial_default;
        return nullptr;
    };

    /// The structs in a struct go first: its default has theirs.
    for (const auto & path : struct_paths | std::views::reverse)
    {
        const auto struct_id = schema_processor.tryGetFieldIdByPath(schema_id, path);
        if (!struct_id)
            continue;
        const auto name_and_type = schema_processor.tryGetFieldCharacteristics(schema_id, *struct_id);
        const auto * tuple_type = name_and_type ? typeid_cast<const DataTypeTuple *>(name_and_type->type.get()) : nullptr;
        if (!tuple_type || !tuple_type->hasExplicitNames())
            continue;

        /// The default of a struct that has one is made of the defaults of its fields already, but a struct in it
        /// that has no default of its own is NULL there.
        const auto * own_default = find_default(name_and_type->name, path);
        const Tuple * own_value = own_default ? &own_default->value.safeGet<Tuple>() : nullptr;

        Tuple value;
        value.reserve(tuple_type->getElements().size());
        Names element_path = path;
        element_path.emplace_back();
        for (size_t i = 0; i < tuple_type->getElements().size(); ++i)
        {
            const String & element_name = tuple_type->getElementNames()[i];
            element_path.back() = element_name;
            const auto * element_default = find_default(Nested::concatenateName(name_and_type->name, element_name), element_path);

            if (element_default && (!own_value || struct_paths.contains(element_path)))
                value.push_back(element_default->value);
            else if (own_value)
                value.push_back(own_value->at(i));
            else
                value.push_back(tuple_type->getElement(i)->getDefault());
        }
        column_mapper.setIcebergInitialDefault(
            name_and_type->name,
            ColumnMapper::IcebergInitialDefault{std::move(value), name_and_type->type, *struct_id, /*is_column=*/ path.size() == 1});
    }
}

}

#endif
