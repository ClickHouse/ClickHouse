#pragma once
#include <algorithm>
#include <functional>
#include <IO/CompressionMethod.h>
#include <Storages/ObjectStorage/StorageObjectStorage.h>
#include <Storages/ObjectStorage/DataLakes/DataLakeStorageSettings.h>
#include <Storages/NumberedFileName.h>
#include <Storages/StorageFactory.h>
#include <Parsers/IAST_fwd.h>
#include <filesystem>

namespace fs = std::filesystem;


namespace DB
{

class IObjectStorage;

/// The keys that one insert has generated for the objects it is writing, held for as long as the insert
/// lasts, so that a concurrent insert into the same table cannot generate the same key while the object
/// is not there yet - see `StorageObjectStorageConfiguration::tryReservePathForWrite`. The reservations
/// are released when the object is destroyed, which is when the sink of the insert is gone: by then every
/// key of the insert either names a committed object, or names nothing at all because the insert failed.
class WrittenPathReservations
{
public:
    explicit WrittenPathReservations(StorageObjectStorageConfigurationPtr configuration_)
        : configuration(std::move(configuration_))
    {
    }

    WrittenPathReservations(const WrittenPathReservations &) = delete;
    WrittenPathReservations & operator=(const WrittenPathReservations &) = delete;

    ~WrittenPathReservations()
    {
        for (const auto & path : reserved)
            configuration->releasePathReservedForWrite(path);
    }

    /// Returns false when another insert into the same table is already writing this key.
    bool tryReserve(const std::string & path)
    {
        /// Everything that can throw is done before the key is reserved in the configuration: a key reserved
        /// there but not remembered here would never be released, and would block the inserts into the table.
        auto entry = prepareEntry(path);
        if (!configuration->tryReservePathForWrite(path))
            return false;
        reserved.push_back(std::move(entry));
        return true;
    }

    /// The same for the key the insert starts with, which is a part of the table already,
    /// see `StorageObjectStorageConfiguration::tryReserveStartingPathForWrite`.
    bool tryReserveStartingPath(const std::string & path)
    {
        auto entry = prepareEntry(path);
        if (!configuration->tryReserveStartingPathForWrite(path))
            return false;
        reserved.push_back(std::move(entry));
        return true;
    }

    /// Whether this insert has already reserved the key.
    [[nodiscard]] bool holds(const std::string & path) const
    {
        return std::ranges::find(reserved, path) != reserved.end();
    }

    /// Releases a key that this insert has reserved but is not going to write after all.
    void release(const std::string & path)
    {
        auto it = std::ranges::find(reserved, path);
        if (it == reserved.end())
            return;
        reserved.erase(it);
        configuration->releasePathReservedForWrite(path);
    }

private:
    /// Copies the key and makes room for it, so that `push_back` of the copy cannot throw.
    std::string prepareEntry(const std::string & path)
    {
        std::string entry = path;
        /// Grow geometrically: an insert can reserve many keys, and growing by one each time is quadratic.
        if (reserved.size() == reserved.capacity())
            reserved.reserve(std::max<size_t>(8, reserved.capacity() * 2));
        return entry;
    }

    StorageObjectStorageConfigurationPtr configuration;
    std::vector<std::string> reserved;
};

using WrittenPathReservationsPtr = std::shared_ptr<WrittenPathReservations>;

/// Checks whether the insert can write into the object with the given key, and reserves the key it is going
/// to write. If the object exists and `*_create_new_file_on_insert` is enabled, returns the first free key
/// of `numbered_keys` starting from `sequence_number`, which is advanced past the returned key so that an
/// insert split by size continues the numbering from it. A key that another insert into the same table has
/// reserved is taken as well - also the starting key itself: its object is not there until the insert writing
/// it is committed, and without the reservation every concurrent insert would start writing the same key.
/// `check_new_key` is called on each generated key before it is looked up, so that a key outside the grant of
/// the writer is refused before its existence can be observed.
std::optional<std::string> checkAndGetNewFileOnInsertIfNeeded(
    const IObjectStorage & object_storage,
    const StorageObjectStorageConfiguration & configuration,
    const StorageObjectStorageQuerySettings & settings,
    const std::string & key,
    const NumberedFileNames & numbered_keys,
    size_t & sequence_number,
    WrittenPathReservations & reservations,
    const std::function<void(const std::string & new_key)> & check_new_key = {});

/// Returns the key of the next object to write when the data is split by size (see `*_split_on_write_by_size_bytes`).
/// `sequence_number` is advanced past the returned key. If the generated key is already taken, either the number is
/// skipped (when `create_new_file_on_insert` is enabled) or an exception is thrown. A key reserved by another insert
/// into the same table is skipped whatever the settings are: the object is not there yet, but it is being written.
/// `check_new_key` is called on each generated key before it is looked up, like in `checkAndGetNewFileOnInsertIfNeeded`.
std::string getNextKeyForSplittingBySize(
    const IObjectStorage & object_storage,
    const StorageObjectStorageConfiguration & configuration,
    const StorageObjectStorageQuerySettings & settings,
    const NumberedFileNames & numbered_keys,
    size_t & sequence_number,
    WrittenPathReservations & reservations,
    const std::function<void(const std::string & new_key)> & check_new_key = {});

/// A truncating insert overwrites the whole dataset of the table. If the previous insert has produced
/// more objects than the current one, the leftovers have to be deleted - otherwise the stale data will be
/// still visible both for the readers of this table and for the readers of the glob pattern over the prefix.
///
/// This is the precise variant, for a table that has written these objects itself and still remembers them:
/// exactly they are deleted, even if the previous insert had to skip some of the numbers because the keys
/// were taken by someone else.
/// `on_removed` is called for every key that is no longer there, right after it is gone, so that the caller can
/// retire it from the list of the paths of the table one by one. A cleanup that throws in the middle then leaves
/// the table reading exactly the objects that still exist, instead of the ones it has already removed.
/// Every removal is written to `log`: not every object storage logs the objects it deletes itself.
/// A key that another insert into the table is still writing (see `StorageObjectStorageConfiguration::tryReservePathForWrite`)
/// is left alone, and stays in the list: it is not a leftover of a previous insert but a part of one that is not over yet.
/// Every other key is reserved for the time its object is removed, so that no insert can start writing it in between.
void removeStaleSplitObjects(
    IObjectStorage & object_storage,
    StorageObjectStorageConfiguration & configuration,
    const std::vector<std::string> & stale_keys,
    const std::function<void(const std::string &)> & on_removed,
    const LoggerPtr & log);

/// The same for a table that does not know the keys of the objects of the previous insert - an `INSERT` into
/// a table function, or a table that was reloaded since then. The objects are written with consecutive numbers
/// starting from 1, so the removal stops at the first missing number.
/// Nothing is removed if `create_new_file_on_insert` is enabled - see the comment in the implementation.
/// A key that another insert into the table is still writing is skipped, like in `removeStaleSplitObjects`.
/// `check_key` is called on each numbered key before it is looked up or removed, so that an insert cannot probe
/// or delete an object outside the grant of the writer.
void removeStaleSplitObjectsByNumber(
    IObjectStorage & object_storage,
    StorageObjectStorageConfiguration & configuration,
    const NumberedFileNames & numbered_keys,
    bool create_new_file_on_insert,
    const LoggerPtr & log,
    const std::function<void(const std::string & key)> & check_key = {});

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
