#include <Disks/DiskObjectStorage/ObjectStorages/SFTP/SFTPObjectStorage.h>

#if USE_SSH

#include <Common/Exception.h>
#include <Common/ObjectStorageKeyGenerator.h>
#include <Common/RemoteHostFilter.h>
#include <Common/Scheduler/CurrentCPULease.h>
#include <Common/logger_useful.h>
#include <Core/Settings.h>
#include <Disks/DiskObjectStorage/ObjectStorages/ObjectStorageIterator.h>
#include <IO/WriteBufferFromFileBase.h>
#include <Common/CurrentThread.h>
#include <Interpreters/Context.h>
#include <Interpreters/ProcessList.h>
#include <Storages/ObjectStorage/SFTP/ReadBufferFromSFTP.h>

#include <mutex>


namespace DB
{

namespace Setting
{
    extern const SettingsMilliseconds sftp_connect_timeout_ms;
    extern const SettingsUInt64 sftp_max_connections;
    extern const SettingsMilliseconds sftp_request_timeout_ms;
}

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int FILE_DOESNT_EXIST;
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
    extern const int SFTP_ERROR;
}

namespace
{

constexpr std::string_view HOME_PREFIX = "/~";

/// Walks a directory tree, one directory at a time: a batch is the files of one directory.
class SFTPObjectStorageIterator final : public IObjectStorageIterator
{
public:
    SFTPObjectStorageIterator(SFTPClientPtr client_, const String & path_prefix, std::function<bool(const std::string &)> should_descend_)
        : client(std::move(client_))
        , should_descend(std::move(should_descend_))
    {
        /// The files are listed for the query that makes the iterator, and it may be cancelled while they are listed.
        if (auto query_context = CurrentThread::tryGetQueryContext())
            query_status = query_context->getProcessListElementSafe();

        String directory = path_prefix;
        if (!directory.ends_with('/'))
            directory += '/';
        directories.push_back(std::move(directory));
    }

    void next() override
    {
        std::lock_guard lock(mutex);
        if (loadBatch())
            ++position;
    }

    bool isValid() override
    {
        std::lock_guard lock(mutex);
        return loadBatch();
    }

    RelativePathWithMetadataPtr current() override
    {
        std::lock_guard lock(mutex);
        if (!loadBatch())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Trying to access invalid iterator");
        return batch[position];
    }

    std::optional<RelativePathsWithMetadata> getCurrentBatchAndScheduleNext() override
    {
        std::lock_guard lock(mutex);
        if (!loadBatch())
            return std::nullopt;
        return takeBatch();
    }

    size_t getAccumulatedSize() const override
    {
        std::lock_guard lock(mutex);
        return accumulated_size;
    }

private:
    void nextBatch() override
    {
        std::lock_guard lock(mutex);
        if (loadBatch())
            takeBatch();
    }

    RelativePathsWithMetadata currentBatch() override
    {
        std::lock_guard lock(mutex);
        if (!loadBatch())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Trying to access invalid iterator");
        return RelativePathsWithMetadata(batch.begin() + position, batch.end());
    }

    /// What is left of the current batch.
    RelativePathsWithMetadata takeBatch()
    {
        RelativePathsWithMetadata result;
        if (position == 0)
            result = std::move(batch);
        else
            result.assign(std::make_move_iterator(batch.begin() + position), std::make_move_iterator(batch.end()));
        batch.clear();
        position = 0;
        return result;
    }

    /// Lists directories until there is a file to return. Returns false if there is nothing more.
    bool loadBatch()
    {
        while (position >= batch.size())
        {
            batch.clear();
            position = 0;

            if (directories.empty())
                return false;

            checkCancelled();

            /// The directory is taken off the list only when it is listed or when it does not exist: if the listing
            /// fails for another reason, the iterator is left as it was, and it does not continue as if the directory
            /// were empty.
            const String directory = directories.back();
            const bool is_root = !root_is_listed;

            SFTPDirectoryEntries entries;
            try
            {
                entries = client->listDirectory(SFTPObjectStorage::getServerPath(directory), [this] { checkCancelled(); });
            }
            catch (const Exception & e)
            {
                if (e.code() != ErrorCodes::FILE_DOESNT_EXIST)
                    throw;

                /// A directory that does not exist has no files, the same as a prefix without objects in an object storage.
                /// It is so for the directory that was asked for, and also for a directory that was in the listing of
                /// its parent and has been removed since: the directories of a tree are listed one after another, not at
                /// one moment, and the result is the same as if it had been removed before its parent was listed.
                /// An entry of a directory that is removed while the directory is listed is passed over the same way.
                if (!is_root)
                    LOG_DEBUG(getLogger("SFTPObjectStorage"),
                        "Directory '{}' on SFTP server {} has been removed since its parent directory was listed, it is passed over",
                        directory, client->getParameters().getDescription());

                directories.pop_back();
                root_is_listed = true;
                continue;
            }

            /// An entry of an unknown type may be a file to read or a directory with files to read.
            /// If it were skipped, the result would silently lack these files.
            for (const auto & entry : entries)
            {
                if (entry.type == SFTPFileAttributes::Type::Unknown)
                    throw Exception(ErrorCodes::SFTP_ERROR,
                        "SFTP server {} does not tell whether '{}' is a file or a directory: the type, which is a part "
                        "of the permissions, is neither in its listing of '{}' nor in its answer to a request "
                        "about this path. So the files that match a path with wildcards cannot be found on this server. "
                        "A file can still be read by its full path",
                        client->getParameters().getDescription(), directory + entry.name, directory);
            }

            directories.pop_back();
            root_is_listed = true;

            for (auto & entry : entries)
            {
                /// A symbolic link to a directory is a directory to list only where the filter bounds the depth of
                /// the walk: there the path asks for it by a name or by a wildcard, and the files under it are
                /// found with the link in their paths, as a shell does. In a walk of the whole tree it is passed
                /// over: a link to a directory above itself would make the tree endless, and a link to a directory
                /// of the same tree would give every file under it twice.
                const bool is_directory_to_list = entry.type == SFTPFileAttributes::Type::Directory
                    || (entry.type == SFTPFileAttributes::Type::LinkToDirectory && should_descend);

                if (is_directory_to_list)
                {
                    String subdirectory = directory + entry.name + '/';
                    if (!should_descend || should_descend(subdirectory))
                        directories.push_back(std::move(subdirectory));
                }
                else if (entry.type == SFTPFileAttributes::Type::File)
                {
                    batch.push_back(std::make_shared<RelativePathWithMetadata>(
                        directory + entry.name, SFTPObjectStorage::makeObjectMetadata(entry)));
                }
            }

            accumulated_size += batch.size();
        }
        return true;
    }

    void checkCancelled() const
    {
        if (auto status = query_status.lock())
            status->throwIfKilled();
    }

    const SFTPClientPtr client;
    const std::function<bool(const std::string &)> should_descend;
    /// Not an owning pointer: the iterator must not keep the query in the process list.
    std::weak_ptr<QueryStatus> query_status;

    mutable std::mutex mutex;
    /// The directories that are not listed yet.
    std::vector<String> directories;
    bool root_is_listed = false;
    RelativePathsWithMetadata batch;
    size_t position = 0;
    size_t accumulated_size = 0;
};

}


SFTPObjectStorage::SFTPObjectStorage(
    SFTPConnectionParameters parameters, const SFTPClientSettings & settings, const String & url_, BackgroundSchedulePoolPtr schedule_pool)
    : client(std::make_shared<SFTPClient>(std::move(parameters), settings, std::move(schedule_pool)))
    , url(url_)
{
}

SFTPClientSettings SFTPObjectStorage::getClientSettings(const ContextPtr & context)
{
    const auto & settings = context->getSettingsRef();
    return SFTPClientSettings{
        .connect_timeout_ms = static_cast<UInt64>(settings[Setting::sftp_connect_timeout_ms].totalMilliseconds()),
        .request_timeout_ms = static_cast<UInt64>(settings[Setting::sftp_request_timeout_ms].totalMilliseconds()),
        .max_connections = settings[Setting::sftp_max_connections].value,
    };
}

void SFTPObjectStorage::applyNewSettings(
    const Poco::Util::AbstractConfiguration & /* config */,
    const std::string & /* config_prefix */,
    ContextPtr context,
    const ApplyNewSettingsOptions & /* options */)
{
    /// The connections of a table are shared by the queries that read it at the same time, so, as with the request
    /// settings of the other object storages, a query can work with the values of a query that has started after it.
    /// It is fine for how long to wait and how many connections to open, and it is why nothing else follows the query.
    client->applySettings(getClientSettings(context));
}

String SFTPObjectStorage::getServerPath(const String & key)
{
    if (key == HOME_PREFIX)
        return ".";

    if (key.starts_with(HOME_PREFIX) && key[HOME_PREFIX.size()] == '/')
    {
        String relative_path = key.substr(HOME_PREFIX.size() + 1);
        return relative_path.empty() ? "." : relative_path;
    }

    if (!key.starts_with('/'))
        return "/" + key;

    return key;
}

ObjectMetadata SFTPObjectStorage::makeObjectMetadata(const SFTPFileAttributes & attributes)
{
    ObjectMetadata metadata;

    metadata.is_size_known = attributes.size.has_value();
    if (attributes.size)
        metadata.size_bytes = *attributes.size;

    metadata.is_last_modified_known = attributes.modification_time.has_value();
    if (attributes.modification_time)
        metadata.last_modified = Poco::Timestamp::fromEpochTime(*attributes.modification_time);

    /// Without one of its two parts it does not identify a version of the file.
    if (attributes.size && attributes.modification_time)
        metadata.etag = fmt::format("{}_{}", *attributes.modification_time, *attributes.size);
    metadata.etag_is_strong = false;

    return metadata;
}

void SFTPObjectStorage::checkRemoteHostFilter(const RemoteHostFilter & filter) const
{
    const auto & parameters = client->getParameters();
    filter.checkHostAndPort(parameters.host, std::to_string(parameters.port));
}

bool SFTPObjectStorage::exists(const StoredObject & object) const
{
    return client->tryStat(getServerPath(object.remote_path)).has_value();
}

std::unique_ptr<ReadBufferFromFileBase> SFTPObjectStorage::readObject( /// NOLINT
    const StoredObject & object,
    const ReadSettings & read_settings,
    std::optional<size_t>,
    bool use_external_buffer,
    bool /* restrict_seek */) const
{
    /// The constructor of the buffer opens the file on the server.
    CPULeaseParkGuard cpu_park;

    return std::make_unique<ReadBufferFromSFTP>(
        client,
        getServerPath(object.remote_path),
        object.remote_path,
        patchSettings(read_settings),
        use_external_buffer,
        /// `bytes_size` is `UnknownSize` when the size is not known. Then it is requested from the server.
        /// A known size of zero is kept: the file is read only up to its size at discovery, even if it has grown since.
        object.bytes_size != StoredObject::UnknownSize ? std::optional<size_t>(object.bytes_size) : std::nullopt);
}

std::optional<ObjectMetadata> SFTPObjectStorage::tryGetObjectMetadata(const std::string & path, bool) const
{
    /// A directory is not an object: a listing does not give it, so here it does not exist either. Otherwise a filter
    /// by `_path` that names a directory under a glob would fail, while the same glob without the filter reads the files.
    auto attributes = client->tryStat(getServerPath(path));
    if (!attributes || attributes->type == SFTPFileAttributes::Type::Directory)
        return {};

    return makeObjectMetadata(*attributes);
}

ObjectMetadata SFTPObjectStorage::getObjectMetadata(const std::string & path, bool) const
{
    auto attributes = client->tryStat(getServerPath(path));
    if (!attributes)
        throw Exception(ErrorCodes::FILE_DOESNT_EXIST,
            "File '{}' does not exist on SFTP server {}", path, client->getParameters().getDescription());

    if (attributes->type == SFTPFileAttributes::Type::Directory)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "'{}' on SFTP server {} is a directory, not a file. To read the files of a directory, use a path with wildcards, such as '{}*'",
            path, client->getParameters().getDescription(), path.ends_with('/') ? path : path + '/');

    return makeObjectMetadata(*attributes);
}

void SFTPObjectStorage::listObjects(const std::string & path, RelativePathsWithMetadata & children, size_t max_keys) const
{
    SFTPObjectStorageIterator iterator(client, path, {});
    while (auto batch = iterator.getCurrentBatchAndScheduleNext())
    {
        for (auto & object : *batch)
        {
            children.push_back(std::move(object));
            if (max_keys && children.size() >= max_keys)
                return;
        }
    }
}

ObjectStorageIteratorPtr SFTPObjectStorage::iterate(
    const std::string & path_prefix,
    size_t /* max_keys */,
    bool /* with_tags */,
    const std::optional<std::string> & /* start_after */) const
{
    return std::make_shared<SFTPObjectStorageIterator>(client, path_prefix, std::function<bool(const std::string &)>{});
}

ObjectStorageIteratorPtr SFTPObjectStorage::iterateWithDirectoryFilter(
    const std::string & path_prefix,
    std::function<bool(const std::string & directory)> should_descend) const
{
    return std::make_shared<SFTPObjectStorageIterator>(client, path_prefix, std::move(should_descend));
}

void SFTPObjectStorage::throwReadOnly() const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED,
        "Writing to SFTP is not supported: the files of SFTP server {} can only be read", client->getParameters().getDescription());
}

std::unique_ptr<WriteBufferFromFileBase> SFTPObjectStorage::writeObject( /// NOLINT
    const StoredObject &,
    WriteMode,
    std::optional<ObjectAttributes>,
    size_t,
    const WriteSettings &)
{
    throwReadOnly();
}

void SFTPObjectStorage::removeObjectIfExists(const StoredObject &)
{
    throwReadOnly();
}

void SFTPObjectStorage::removeObjectsIfExist(const StoredObjects &, StoredObjects *) /// NOLINT
{
    throwReadOnly();
}

void SFTPObjectStorage::copyObject( /// NOLINT
    const StoredObject &,
    const StoredObject &,
    const ReadSettings &,
    const WriteSettings &,
    std::optional<ObjectAttributes>)
{
    throwReadOnly();
}

ObjectStorageKeyGeneratorPtr SFTPObjectStorage::createKeyGenerator() const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "createKeyGenerator is not supported for {}", getName());
}

}

#endif
