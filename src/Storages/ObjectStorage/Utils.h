#pragma once
#include <IO/CompressionMethod.h>
#include <Storages/ObjectStorage/StorageObjectStorage.h>
#include <Storages/ObjectStorage/DataLakes/DataLakeStorageSettings.h>
#include <Storages/StorageFactory.h>
#include <Parsers/IAST_fwd.h>
#include <filesystem>

namespace fs = std::filesystem;


namespace DB
{

class IObjectStorage;

/// The function returns a new key when `key` exists and `create_new_file_on_insert` is set. `check_new_key` is called
/// on each candidate before it is looked up, so that a candidate outside the grant of the writer is refused before
/// its existence can be observed.
std::optional<std::string> checkAndGetNewFileOnInsertIfNeeded(
    const IObjectStorage & object_storage,
    const StorageObjectStorageConfiguration & configuration,
    const StorageObjectStorageQuerySettings & settings,
    const std::string & key,
    size_t sequence_number,
    const std::function<void(const std::string & new_key)> & check_new_key = {});

void resolveSchemaAndFormat(
    ColumnsDescription & columns,
    std::string & format,
    ObjectStoragePtr object_storage,
    const StorageObjectStorageConfigurationPtr & configuration,
    const std::optional<FormatSettings> & format_settings,
    std::string & sample_path,
    const ContextPtr & context);

void validateSupportedColumns(
    ColumnsDescription & columns,
    const StorageObjectStorageConfiguration & configuration);

/// The raw path as the hive partitioning sample path when no listing is needed for it: every glob is in the file
/// name and the reader's regexp cannot match '/' there, so every object the reader matches has the directory of the
/// path, the only part hive partitioning reads. Throws if the reader would refuse the glob. Otherwise std::nullopt.
std::optional<String> tryGetHivePartitioningSamplePathOfFileNameGlobs(const StorageObjectStorageConfiguration & configuration);

/// Throws `ACCESS_DENIED` if the client of `object_storage` uses the server's own Azure identity or S3 credentials and
/// the session of `context` may not. For entrypoints that do not refresh the client for the session, e.g. `ALTER` of a data lake.
void checkSessionMayUseServerIdentity(const IObjectStorage & object_storage, const ContextPtr & context);

/// Like `checkSessionMayUseServerIdentity`, but ignores the restriction flag in the shared connection parameters, which
/// concurrent sessions overwrite. For delta-kernel, which builds its credentials from those parameters.
void checkSessionMayUseServerIdentityIgnoringSharedFlag(const IObjectStorage & object_storage, const ContextPtr & context);

/// An empty column name has no identifier to render it with, so it cannot survive analysis.
void validateLakeSchemaColumnNames(const NamesAndTypesList & schema, std::string_view lake_name);

/// Clears `metadata.sorting_key` unless every column the key expression reads is present in
/// `metadata.columns`, as a column or a subcolumn, with the same type. Read-in-order trusts the
/// key to describe the columns being emitted, so a key that does not is unsound rather than stale.
void dropSortingKeyIfItDoesNotDescribeColumns(StorageInMemoryMetadata & metadata);

std::unique_ptr<ReadBufferFromFileBase> createReadBuffer(
    RelativePathWithMetadata & object_info,
    const ObjectStoragePtr & object_storage,
    const ContextPtr & context_,
    const LoggerPtr & log,
    const std::optional<ReadSettings> & read_settings = std::nullopt,
    bool allow_page_cache = true,
    bool read_is_authorized = false);

class IDisk;
using DiskPtr = std::shared_ptr<IDisk>;

/// The disk that the `disk` setting of a data lake table function or engine names, after the checks that
/// `DataLakeConfiguration::fromDisk` makes: the disk must be in `allowed_disks_for_table_engines`, and a custom disk must be
/// usable by this session (`DiskFromAST::ensureDiskIsAllowed`, which a replayed stored definition is exempt from). They are
/// made before the backend of the disk is inspected to choose the configuration, so that a caller who may not use a disk
/// learns neither whether it exists nor what its backend is.
DiskPtr getDiskForDataLake(const String & disk_name, const ContextPtr & context, bool is_replayed_definition);

/// Chooses the compression to apply on top of the read buffer `read_buf` of an object, by its file name and the
/// `compression_hint`. If the server removes the `gzip` content encoding of the object while serving it (GCS
/// decompressive transcoding), `gzip` inferred from the file name is applied only if the served bytes start with the
/// gzip magic number (the file under the content encoding is gzip-compressed too), otherwise `CompressionMethod::None`
/// is returned. To look at the served bytes, `read_buf` may be replaced with a buffer reading the same stream. The
/// transcoding is known only from a `HEAD` response, so call it after `createReadBuffer`, which may fetch the metadata.
/// If the object still has only the `skip_object_metadata` placeholder (cluster functions), its metadata is fetched
/// here. Metadata from a bucket listing does not have this information.
CompressionMethod chooseCompressionMethodForRead(
    RelativePathWithMetadata & object,
    const IObjectStorage & object_storage,
    std::unique_ptr<ReadBuffer> & read_buf,
    const std::string & file_name,
    const std::string & compression_hint);

/// Fetches the metadata of an object to read (e.g. by an S3 `HEAD` request), when its size and ETag are not
/// known from listing or table metadata. Every metadata request of the read path must go through these
/// functions, so that it is accounted in `ObjectStorageMetadataFetchedForRead` and `ObjectStorageMetadataFetchMicroseconds`.
ObjectMetadata getObjectMetadataForRead(const IObjectStorage & object_storage, const RelativePathWithMetadata & object, bool with_tags);
/// Same as `getObjectMetadataForRead`, but returns `std::nullopt` if the object does not exist.
std::optional<ObjectMetadata> tryGetObjectMetadataForRead(
    const IObjectStorage & object_storage, const RelativePathWithMetadata & object, bool with_tags);

/// Checks with a request made with the reader's own credentials that it may read the object, whose metadata may come
/// from a listing: for native GCS a listing needs only `storage.objects.list`, while the caches that answer without
/// reading the object (the query condition, schema and row-count caches, the filesystem cache, the caches of the input
/// formats) have no identity of the credentials in their keys. The metadata the request returns is discarded: the read
/// stays pinned to the generation it has already seen, and a concurrent overwrite is detected by that pin. Other
/// backends need no such check. Returns false if the object does not exist, and throws then if `must_exist`.
bool authorizeObjectRead(const IObjectStorage & object_storage, const RelativePathWithMetadata & object, bool must_exist);

/// Joins an object's path under a storage prefix (a namespace, or a data source description).
/// A leading separator is dropped only when there is a prefix to join under, since `fs::path`
/// would otherwise treat the path as absolute and discard the prefix. An empty prefix leaves the
/// path as written: on a filesystem-backed storage that separator is what makes a path absolute.
std::string joinPathUnderPrefix(const std::string & prefix, const std::string & path);

/// Inverse of `joinPathUnderPrefix` under the same prefix. An empty prefix leaves the path as
/// written. Returns `std::nullopt` when `path` is not under `prefix`, so no key could produce it.
std::optional<std::string> relativizePathUnderPrefix(const std::string & prefix, const std::string & path);

std::string formatObjectPath(
    const StorageObjectStorageConfiguration & configuration, const std::string & path, bool include_connection_info);
/// `joinPathUnderPrefix` is not injective under a non-empty prefix: a key with a leading separator
/// and the same key without it render to the same `_path` value, so `relativizePathUnderPrefix`
/// alone cannot tell which of them produced a given value. Returns every key that could have, so
/// that a caller which needs the original key can see when the answer is not unique, and nothing
/// when no key could have.
Strings candidateKeysUnderPrefix(const std::string & prefix, const std::string & path);

ASTs::iterator getFirstKeyValueArgument(ASTs & args);
std::unordered_map<std::string, Field> parseKeyValueArguments(const ASTs & function_args, ContextPtr context);

template <typename T>
std::optional<T> getFromPositionOrKeyValue(
    const std::string & key,
    const ASTs & args,
    const std::unordered_map<std::string_view, size_t> & engine_args_to_idx,
    const std::unordered_map<std::string, Field> & key_value_args)
{
    if (auto arg_it = key_value_args.find(key); arg_it != key_value_args.end())
        return arg_it->second.safeGet<T>();

    if (auto arg_it = engine_args_to_idx.find(key); arg_it != engine_args_to_idx.end())
        return checkAndGetLiteralArgument<T>(args[arg_it->second], key);

    return std::nullopt;
};

struct ParseFromDiskResult
{
    String path_suffix;
    std::optional<String> format;
    std::optional<String> structure;
    std::optional<String> compression_method;
};

ParseFromDiskResult parseFromDisk(ASTs args, bool with_structure, ContextPtr context, const fs::path & prefix);

void expandPaimonKeeperMacrosIfNeeded(
    const StorageFactory::Arguments & args,
    const DataLakeStorageSettingsPtr & storage_settings);


}
