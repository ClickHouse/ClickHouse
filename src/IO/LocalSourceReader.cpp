#include <IO/LocalSourceReader.h>
#include <Disks/IO/createReadBufferFromFileBase.h>
#include <Common/ErrnoException.h>
#include <Common/ProfileEvents.h>
#include <Common/logger_useful.h>

#include <fcntl.h>

namespace ProfileEvents
{
    extern const Event CreatedReadBufferDirectIOFailed;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int CANNOT_FSTAT;
}

LocalSourceReader::File LocalSourceReader::createFile(const StoredObject & object, bool use_descriptors_cache) const
{
    const String & path = object.remote_path;

    auto open_file = [&](int flags)
    {
        auto file = use_descriptors_cache ? OpenedFileCache::instance().get(path, flags) : std::make_shared<OpenedFile>(path, flags);
        file->getFD(); /// Opens the file.
        return file;
    };

    File file{.opened_file = nullptr, .flags = O_RDONLY | O_CLOEXEC, .version = {}};

#if defined(OS_LINUX) || defined(OS_FREEBSD)
    const auto & local_settings = read_settings.local_fs_settings;
    if (local_settings.direct_io_threshold && object.bytes_size != StoredObject::UnknownSize
        && object.bytes_size >= local_settings.direct_io_threshold)
    {
        try
        {
            file.opened_file = open_file(file.flags | O_DIRECT);
            file.flags |= O_DIRECT;
        }
        catch (const ErrnoException &)
        {
            /// Fallback to cached IO if O_DIRECT is not supported.
            ProfileEvents::increment(ProfileEvents::CreatedReadBufferDirectIOFailed);
        }
    }
#endif

    if (!file.opened_file)
        file.opened_file = open_file(file.flags);

    if (0 != platformFileVersionOfDescriptor(file.opened_file->getFD(), file.version))
        ErrnoException::throwFromPath(ErrorCodes::CANNOT_FSTAT, path, "Cannot fstat file {}", path);

    return file;
}

const LocalSourceReader::File & LocalSourceReader::getFile(
    const StoredObject & object, const std::optional<PlatformFileVersion> & current_version)
{
    if (auto it = files.find(object.remote_path); it != files.end())
        return it->second;

    /// As in `createReadBufferFromFileBase`, the `read` method does not use the descriptors cache.
    const bool use_descriptors_cache = current_version && read_settings.local_fs_settings.method != LocalFSReadMethod::read;
    File file = createFile(object, use_descriptors_cache);

    /// The cache returns a descriptor that another reader still holds, also when its file is no longer at the path.
    if (use_descriptors_cache && file.version != *current_version)
        file = createFile(object, /*use_descriptors_cache=*/ false);

    return files.emplace(object.remote_path, std::move(file)).first->second;
}

std::unique_ptr<ReadBufferFromFileBase> LocalSourceReader::open(const StoredObject & object)
{
    const File & file = getFile(object, /*current_version=*/ {});
    LOG_TRACE(log, "open: file={}, size={}", object.remote_path,
        file.version.is_regular_file ? std::to_string(file.version.size) : "unknown");
    /// The file size drives the mmap threshold choice in `createReadBufferFromFileBase`.
    return createReadBufferFromFileBase(
        object.remote_path,
        read_settings,
        /*read_hint=*/ {},
        file.version.is_regular_file ? std::optional<size_t>(file.version.size) : std::nullopt,
        file.flags,
        /*existing_memory=*/ nullptr,
        file.opened_file);
}

}
