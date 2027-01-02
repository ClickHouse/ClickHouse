#include <Disks/DiskObjectStorage/ObjectStorages/HDFS/HDFSObjectStorage.h>

#include <IO/copyData.h>
#include <Storages/ObjectStorage/HDFS/WriteBufferFromHDFS.h>
#include <Storages/ObjectStorage/HDFS/HDFSCommon.h>

#include <Disks/IO/ReadBufferFromRemoteFSGather.h>
#include <Storages/ObjectStorage/HDFS/ReadBufferFromHDFS.h>
#include <Common/BlobStorageLogWriter.h>
#include <Common/ObjectStorageKeyGenerator.h>
#include <Common/RemoteHostFilter.h>
#include <Common/Stopwatch.h>
#include <Common/getRandomASCIIString.h>
#include <Common/logger_useful.h>
#include <Interpreters/BlobStorageLog.h>

#include <Poco/URI.h>


#if USE_HDFS

namespace DB
{

namespace ErrorCodes
{
    extern const int UNSUPPORTED_METHOD;
    extern const int HDFS_ERROR;
    extern const int READONLY;
}

/// HDFS has no native ETag, so we synthesise a version identifier from the
/// attributes of the file: the last modification time and the size.
///
/// This token is NOT a strong content identifier and cannot identify mutable content
/// in a cache (see `ObjectMetadata::etag_is_strong`, which we set to
/// `false`). Its precision is only one second, as it was with libhdfs3, which exposed
/// the modification time in seconds; the format of the `_etag` virtual column is kept.
/// Consequently a rewrite within the same wall-clock second that keeps the exact same
/// byte size yields the same token for different content. That is acceptable for the
/// informational `_etag` virtual column, but if it keyed the Parquet metadata / filesystem /
/// page caches it could serve stale data. Filesystem caching is opt-in and requires immutable files.
void HDFSObjectStorage::checkRemoteHostFilter(const RemoteHostFilter & filter) const
{
    filter.checkURL(Poco::URI(url));
}

std::string HDFSObjectStorage::makeETag(Int64 last_modified, Int64 size)
{
    return fmt::format("{}_{}", last_modified, size);
}

ObjectMetadata HDFSObjectStorage::makeObjectMetadata(Int64 last_modified, Int64 size)
{
    ObjectMetadata metadata;
    metadata.size_bytes = static_cast<uint64_t>(size);
    metadata.last_modified = Poco::Timestamp::fromEpochTime(last_modified);
    metadata.etag = makeETag(last_modified, size);
    /// The HDFS etag is only a second-precision (mtime, size) token, so it cannot identify mutable
    /// content in a cache. See `makeETag` for the precision caveat.
    metadata.etag_is_strong = false;
    return metadata;
}

HDFS::ClientPtr HDFSObjectStorage::getClient() const
{
    std::lock_guard lock(client_mutex);
    if (!client)
        client = createHDFSClient(client_parameters ? *client_parameters : loadHDFSClientParameters(url, config, datanode_check));
    return client;
}

std::string HDFSObjectStorage::extractObjectKeyFromURL(const StoredObject & object) const
{
    /// This is very unfortunate, but for disk HDFS we made a mistake
    /// and now its behaviour is inconsistent with S3 and Azure disks.
    /// The mistake is that for HDFS we write into metadata files whole URL + data directory + key,
    /// while for S3 and Azure we write there only data_directory + key.
    /// This leads us into ambiguity that for StorageHDFS we have just key in object.remote_path,
    /// but for DiskHDFS we have there URL as well.
    auto path = object.remote_path;
    if (path.starts_with(url))
        path = path.substr(url.size());
    if (path.starts_with("/"))
        path = path.substr(1);
    return path;
}

ObjectStorageKeyGeneratorPtr HDFSObjectStorage::createKeyGenerator() const
{
    /// what ever data_source_description.description value is, consider that key as relative key
    chassert(data_directory.starts_with("/"));
    return createObjectStorageKeyGeneratorByPrefix(fs::path(url_without_path) / data_directory.substr(1));
}

bool HDFSObjectStorage::exists(const StoredObject & object) const
{
    std::string path = object.remote_path;
    if (path.starts_with(url_without_path))
        path = path.substr(url_without_path.size());

    return getClient()->getFileInfo(path).has_value();
}

void HDFSObjectStorage::checkReadAccess(const std::string & path) const
{
    const auto key = extractObjectKeyFromURL(StoredObject(path));
    (void)getClient()->open((fs::path(data_directory) / key).string());
}

std::unique_ptr<ReadBufferFromFileBase> HDFSObjectStorage::readObject( /// NOLINT
    const StoredObject & object,
    const ReadSettings & read_settings,
    std::optional<size_t>,
    bool use_external_buffer,
    bool /* restrict_seek */) const
{
    auto path = extractObjectKeyFromURL(object);

    BlobStorageLogWriterPtr blob_storage_log;
    if (read_settings.remote_fs_settings.enable_blob_storage_log)
    {
        blob_storage_log = BlobStorageLogWriter::create(disk_name);
        if (blob_storage_log)
            blob_storage_log->local_path = object.local_path;
    }

    return std::make_unique<ReadBufferFromHDFS>(
        getClient(),
        fs::path(url_without_path) / "",
        fs::path(data_directory) / path,
        patchSettings(read_settings),
        /* read_until_position */0,
        use_external_buffer,
        /// `bytes_size` may be `StoredObject::UnknownSize` when the object size is not known; it is a
        /// sentinel, not a real size, so map it (and the legacy `0`) to `std::nullopt` (read to EOF).
        (object.bytes_size && object.bytes_size != StoredObject::UnknownSize) ? std::optional<size_t>(object.bytes_size) : std::nullopt,
        std::move(blob_storage_log));
}

std::unique_ptr<WriteBufferFromFileBase> HDFSObjectStorage::writeObject( /// NOLINT
    const StoredObject & object,
    WriteMode mode,
    std::optional<ObjectAttributes> attributes,
    size_t buf_size,
    const WriteSettings & write_settings)
{
    throwIfReadonly();

    /// A conditional write is a compare-and-swap request. HDFS can express only its If-None-Match
    /// half: the flag `CREATE` alone, which the NameNode rejects when the file exists, whereas the
    /// rewrite used below is `CREATE | OVERWRITE` and truncates. If-Match has no equivalent at all: renames
    /// are unconditional and the only synthesisable etag is weak. Writing anyway would downgrade the
    /// CAS to a plain overwrite, so two concurrent writers would both be acknowledged while one of
    /// them, and all of its rows, is silently discarded; honouring only the expressible half would
    /// leave the other silently degraded. So both are refused, and exclusive create is the sanctioned
    /// way to support the If-None-Match half later. Checked before `getClient` so no NameNode
    /// contact is needed to reject a request that cannot be satisfied.
    if (!write_settings.object_storage_write_if_none_match.empty() || !write_settings.object_storage_write_if_match.empty())
        throw Exception(
            ErrorCodes::UNSUPPORTED_METHOD,
            "HDFSObjectStorage does not support conditional writes (If-None-Match / If-Match), so the "
            "requested compare-and-swap on {} cannot be performed atomically",
            object.remote_path);

    /// The client library repeats a request by itself, and it cannot be told not to.
    if (write_settings.object_storage_write_single_request)
        throw Exception(
            ErrorCodes::UNSUPPORTED_METHOD,
            "HDFSObjectStorage cannot write {} by a request that is sent at most once", object.remote_path);

    if (attributes.has_value())
        throw Exception(
            ErrorCodes::UNSUPPORTED_METHOD,
            "HDFS API doesn't support custom attributes/metadata for stored objects");

    auto path = extractObjectKeyFromURL(object);

    auto blob_storage_log = BlobStorageLogWriter::create(disk_name);
    if (blob_storage_log)
        blob_storage_log->local_path = object.local_path;

    const auto file_path = fs::path(data_directory) / path;

    /// Unlike blob storages, HDFS has real directories, and a file cannot be created in a
    /// directory that does not exist. The generated object keys contain a nested prefix
    /// (e.g. `abc/xyzxyzxyz...`), so create the parent first; `createDirectory` creates all
    /// missing path components and is a no-op if the directory already exists.
    const auto hdfs_client = getClient();
    const auto parent_path = file_path.parent_path();
    if (!parent_path.empty() && parent_path != "/")
        hdfs_client->createDirectory(parent_path.string());

    return std::make_unique<WriteBufferFromHDFS>(
        hdfs_client,
        url_without_path,
        file_path,
        settings->replication,
        patchSettings(write_settings),
        buf_size,
        /* append= */ mode == WriteMode::Append,
        std::move(blob_storage_log));
}


/// Remove file. Throws exception if file doesn't exists or it's a directory.
void HDFSObjectStorage::removeObject(const StoredObject & object)
{
    throwIfReadonly();
    auto path = object.remote_path;
    if (path.starts_with(url_without_path))
        path = path.substr(url_without_path.size());

    auto blob_storage_log = BlobStorageLogWriter::create(disk_name);

    Stopwatch watch;
    Int32 error_code = 0;
    String error_message;

    /// Add path from root to file name
    bool removed = false;
    try
    {
        removed = getClient()->remove(path, /* recursive= */ false);
        if (!removed)
            error_message = "The file does not exist";
    }
    catch (const Exception & e)
    {
        error_code = e.code();
        error_message = e.message();
    }

    auto elapsed = watch.elapsedMicroseconds();

    if (blob_storage_log)
        blob_storage_log->addEvent(
            BlobStorageLogElement::EventType::Delete,
            /* bucket */ url_without_path,
            /* remote_path */ path,
            /* local_path */ object.local_path,
            /* data_size */ object.bytes_size,
            elapsed,
            error_code,
            error_message);

    if (!removed)
        throw Exception(ErrorCodes::HDFS_ERROR, "HDFSDelete failed with path: {}: {}", path, error_message);
}

void HDFSObjectStorage::removeObjects(const StoredObjects & objects)
{
    for (const auto & object : objects)
        removeObject(object);
}

void HDFSObjectStorage::removeObjectIfExists(const StoredObject & object)
{
    if (exists(object))
        removeObject(object);
}

void HDFSObjectStorage::removeObjectsIfExist( /// NOLINT
    const StoredObjects & objects,
    StoredObjects * successful_objects)
{
    for (const auto & object : objects)
    {
        removeObjectIfExists(object);

        if (successful_objects)
            successful_objects->emplace_back(object);
    }
}

ObjectMetadata HDFSObjectStorage::getObjectMetadata(const std::string & path, bool) const
{
    auto metadata = tryGetObjectMetadata(path, /*with_tags=*/ false);
    if (!metadata.has_value())
        throw Exception(ErrorCodes::HDFS_ERROR, "{} does not exist", path);
    return metadata.value();
}

std::optional<ObjectMetadata> HDFSObjectStorage::tryGetObjectMetadata(const std::string & path, bool) const
{
    auto status = getClient()->getFileInfo(path);
    if (!status)
        return {};
    return makeObjectMetadata(static_cast<Int64>(status->modification_time / 1000), static_cast<Int64>(status->length));
}

void HDFSObjectStorage::listObjects(const std::string & path, RelativePathsWithMetadata & children, size_t max_keys) const
{
    LOG_TEST(log, "Trying to list files for {}", path);

    /// A directory that does not exist has no files.
    auto entries = getClient()->listDirectory(path);
    if (!entries)
        return;

    LOG_TEST(log, "Listed {} files for {}", entries->size(), path);

    for (const auto & entry : *entries)
    {
        const String file_path = fs::path(entry.path).lexically_normal();
        if (entry.isDirectory())
        {
            listObjects(fs::path(file_path) / "", children, max_keys);
        }
        else
        {
            children.emplace_back(std::make_shared<RelativePathWithMetadata>(
                String(file_path),
                makeObjectMetadata(static_cast<Int64>(entry.modification_time / 1000), static_cast<Int64>(entry.length))));
        }

        if (max_keys && children.size() >= max_keys)
            break;
    }
}

void HDFSObjectStorage::throwIfReadonly() const
{
    if (settings->read_only)
        throw Exception(ErrorCodes::READONLY, "Cannot write to HDFS `{}`: tables of a DataLakeCatalog database located on HDFS are read-only", url);
}

void HDFSObjectStorage::copyObject( /// NOLINT
    const StoredObject & object_from,
    const StoredObject & object_to,
    const ReadSettings & read_settings,
    const WriteSettings & write_settings,
    std::optional<ObjectAttributes> object_to_attributes)
{
    if (object_to_attributes.has_value())
        throw Exception(
            ErrorCodes::UNSUPPORTED_METHOD,
            "HDFS API doesn't support custom attributes/metadata for stored objects");

    auto in = readObject(object_from, read_settings);
    auto out = writeObject(object_to, WriteMode::Rewrite, /* attributes= */ {}, /* buf_size= */ DBMS_DEFAULT_BUFFER_SIZE, write_settings);
    copyData(*in, *out);
    out->finalize();
}


}

#endif
