#include <Disks/DiskObjectStorage/ObjectStorages/SFTP/SFTPObjectStorage.h>

#if USE_SSH

#include <Disks/DiskObjectStorage/ObjectStorages/SFTP/ReadBufferFromSFTP.h>
#include <IO/ReadSettings.h>
#include <IO/WriteBufferFromFileBase.h>
#include <Common/ObjectStorageKeyGenerator.h>
#include <Common/RemoteHostFilter.h>
#include <Common/logger_useful.h>

#include <algorithm>
#include <filesystem>


namespace DB
{

namespace ErrorCodes
{
    extern const int FILE_DOESNT_EXIST;
    extern const int UNSUPPORTED_METHOD;
}

SFTPObjectStorage::SFTPObjectStorage(const SFTPConnectionParameters & parameters)
    : session_pool(SFTPSessionPool::create(parameters))
    , url("sftp://" + parameters.getDescription())
    , log(getLogger("SFTPObjectStorage(" + parameters.getDescription() + ")"))
{
}

String SFTPObjectStorage::getPath(const String & key) const
{
    String path = key;
    if (path.starts_with(url))
        path = path.substr(url.size());
    if (!path.starts_with('/'))
        path = '/' + path;
    return path;
}

ObjectMetadata SFTPObjectStorage::makeObjectMetadata(const SFTPFileInfo & info)
{
    ObjectMetadata metadata;
    /// An unknown size must not look like an empty file (it would be skipped), and an unknown modification time
    /// must not look like the epoch (a cached schema or row count would always look valid).
    metadata.is_size_known = info.size.has_value();
    metadata.size_bytes = info.size.value_or(0);
    metadata.is_last_modified_known = info.modification_time.has_value();
    if (info.modification_time)
        metadata.last_modified = Poco::Timestamp::fromEpochTime(*info.modification_time);
    /// The etag is set only when both parts are known, otherwise different versions of a file could have the same etag.
    if (info.size && info.modification_time)
        metadata.etag = fmt::format("{}_{}", *info.modification_time, *info.size);
    /// A rewrite of a file within the same second with the same size has the same etag,
    /// so it must not be used as the key of a cache of the contents.
    metadata.etag_is_strong = false;
    return metadata;
}

bool SFTPObjectStorage::exists(const StoredObject & object) const
{
    auto info = session_pool->get()->tryStat(getPath(object.remote_path));
    return info && !info->is_directory;
}

std::optional<ObjectMetadata> SFTPObjectStorage::tryGetObjectMetadata(const std::string & path, bool /* with_tags */) const
{
    auto info = session_pool->get()->tryStat(getPath(path));
    if (!info || info->is_directory)
        return std::nullopt;
    return makeObjectMetadata(*info);
}

ObjectMetadata SFTPObjectStorage::getObjectMetadata(const std::string & path, bool with_tags) const
{
    auto metadata = tryGetObjectMetadata(path, with_tags);
    if (!metadata)
        throw Exception(ErrorCodes::FILE_DOESNT_EXIST, "File {} does not exist on {}", getPath(path), url);
    return *metadata;
}

bool SFTPObjectStorage::checkReadAccess(const std::string & path, bool must_exist) const
{
    auto session = session_pool->get();
    String full_path = getPath(path);
    if (!must_exist)
    {
        auto info = session->tryStat(full_path);
        if (!info || info->is_directory)
            return false;
    }
    /// Throws if the file cannot be opened, e.g. without the permission to read it.
    SFTPFile file(std::move(session), full_path);
    return true;
}

void SFTPObjectStorage::listObjects(const std::string & path, RelativePathsWithMetadata & children, size_t max_keys) const
{
    auto session = session_pool->get();
    listDirectory(*session, getPath(path), children, max_keys);
}

void SFTPObjectStorage::listDirectory(SFTPSession & session, const String & path, RelativePathsWithMetadata & children, size_t max_keys) const
{
    /// The directories are traversed with an explicit stack rather than a recursion, so a deep tree does not exhaust the thread stack.
    /// Like `find` without `-L`, the symbolic links to directories are not traversed, because they may form a cycle.
    VectorWithMemoryTracking<String> directories{path};
    while (!directories.empty())
    {
        String directory = std::move(directories.back());
        directories.pop_back();

        LOG_TEST(log, "Listing directory {}", directory);

        /// A directory that does not exist has no files.
        auto entries = session.tryListDirectory(directory);
        if (!entries)
            continue;

        /// The subdirectories are pushed in the reverse order, so they are listed in the order of the server.
        size_t first_subdirectory = directories.size();
        for (const auto & entry : *entries)
        {
            if (max_keys && children.size() >= max_keys)
                return;

            String entry_path = std::filesystem::path(directory) / entry.name;
            if (entry.is_directory)
            {
                if (!entry.is_symlink)
                    directories.push_back(entry_path + "/");
            }
            else
                children.emplace_back(std::make_shared<RelativePathWithMetadata>(
                    entry_path, makeObjectMetadata(entry)));
        }
        std::reverse(directories.begin() + first_subdirectory, directories.end());
    }
}

std::unique_ptr<ReadBufferFromFileBase> SFTPObjectStorage::readObject( /// NOLINT
    const StoredObject & object,
    const ReadSettings & read_settings,
    std::optional<size_t> /* read_hint */,
    bool use_external_buffer,
    bool /* restrict_seek */) const
{
    /// `bytes_size` is `StoredObject::UnknownSize` (or the legacy 0) when the size is not known.
    std::optional<size_t> file_size;
    if (object.bytes_size && object.bytes_size != StoredObject::UnknownSize)
        file_size = object.bytes_size;

    return std::make_unique<ReadBufferFromSFTP>(
        session_pool,
        getPath(object.remote_path),
        patchSettings(read_settings).remote_fs_settings.buffer_size,
        use_external_buffer,
        file_size,
        read_settings.remote_throttler);
}

void SFTPObjectStorage::throwReadOnly(const String & operation) const
{
    throw Exception(ErrorCodes::UNSUPPORTED_METHOD, "Cannot {} on {}: SFTP storage is read-only", operation, url);
}

std::unique_ptr<WriteBufferFromFileBase> SFTPObjectStorage::writeObject( /// NOLINT
    const StoredObject & /* object */,
    WriteMode /* mode */,
    std::optional<ObjectAttributes> /* attributes */,
    size_t /* buf_size */,
    const WriteSettings & /* write_settings */)
{
    throwReadOnly("write a file");
}

void SFTPObjectStorage::removeObjectIfExists(const StoredObject & /* object */)
{
    throwReadOnly("remove a file");
}

void SFTPObjectStorage::removeObjectsIfExist(const StoredObjects & /* objects */, StoredObjects * /* successful_objects */) /// NOLINT
{
    throwReadOnly("remove files");
}

void SFTPObjectStorage::copyObject( /// NOLINT
    const StoredObject & /* object_from */,
    const StoredObject & /* object_to */,
    const ReadSettings & /* read_settings */,
    const WriteSettings & /* write_settings */,
    std::optional<ObjectAttributes> /* object_to_attributes */)
{
    throwReadOnly("copy a file");
}

ObjectStorageKeyGeneratorPtr SFTPObjectStorage::createKeyGenerator() const
{
    return createObjectStorageKeyGeneratorByPrefix(url);
}

void SFTPObjectStorage::checkRemoteHostFilter(const RemoteHostFilter & filter) const
{
    const auto & parameters = session_pool->getParameters();
    filter.checkHostAndPort(parameters.host, std::to_string(parameters.port));
}

}

#endif
