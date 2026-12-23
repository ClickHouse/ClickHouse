#include <Common/Kerberos/FileLock.h>

#include <Common/ErrnoException.h>
#include <Common/Exception.h>
#include <Common/UnorderedMapWithMemoryTracking.h>

#include <base/scope_guard.h>

#include <fmt/format.h>

#include <climits>
#include <filesystem>
#include <memory>
#include <mutex>

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int CANNOT_FCNTL;
    extern const int CANNOT_STAT;
}

}

namespace DB::Kerberos
{

namespace
{

/// The limit of the C library (`SYMLOOP_MAX` on Linux).
constexpr size_t MAX_SYMBOLIC_LINKS = 40;

/// Linux: `O_PATH` needs only the search permission of the directory, as `stat` of a path does. Elsewhere there is none,
/// and the directory of a link must be readable.
#if defined(O_PATH)
constexpr int DIRECTORY_OPEN_FLAGS = O_PATH | O_DIRECTORY | O_CLOEXEC;
#else
constexpr int DIRECTORY_OPEN_FLAGS = O_RDONLY | O_DIRECTORY | O_CLOEXEC;
#endif

}

struct InProcessFileLock::Entry
{
    std::mutex mutex;
    /// Holders and waiters, under the mutex of the map.
    size_t users = 0;
};

namespace
{

struct FileLockRegistry
{
    std::mutex mutex;
    UnorderedMapWithMemoryTracking<String, std::unique_ptr<InProcessFileLock::Entry>> entries;
};

FileLockRegistry & fileLockRegistry()
{
    static FileLockRegistry registry;
    return registry;
}

}

bool hasOpenFileDescriptionLocks()
{
#if defined(F_OFD_SETLKW)
    return true;
#else
    return false;
#endif
}

void lockWholeFile(int fd, short type, const String & path, std::string_view what)
{
    struct flock lock{};
    lock.l_type = type;
    lock.l_whence = SEEK_SET;
    lock.l_start = 0;
    lock.l_len = 0;
#if defined(F_OFD_SETLKW)
    /// Linux: a lock of the open file description. It conflicts with the POSIX locks of MIT on other systems too.
    constexpr int lock_command = F_OFD_SETLKW;
#else
    /// macOS and FreeBSD have no open file description locks; MIT takes POSIX record locks there.
    constexpr int lock_command = F_SETLKW;
#endif
    while (::fcntl(fd, lock_command, &lock) != 0)
    {
        if (errno != EINTR)
            ErrnoException::throwFromPath(ErrorCodes::CANNOT_FCNTL, path, "Cannot lock the {} {}", what, path);
    }
}

namespace
{

/// The same key for every spelling of one path (`/c/cc`, `/c/./cc`, a link to the directory `/c`): the device and inode
/// of the directory, and the last component. Not the inode of the file itself, which changes when a writer renames
/// a new file over it. A directory that cannot be read gives the path as it is: opening the file fails then anyway.
String fileLockKey(const String & path)
{
    std::filesystem::path file(path);
    String directory = file.parent_path().string();
    if (directory.empty())
        directory = ".";
    struct stat directory_stat;
    if (::stat(directory.c_str(), &directory_stat) != 0)
        return "path:" + path;
    return fmt::format("{}:{}/{}", directory_stat.st_dev, directory_stat.st_ino, file.filename().string());
}

}

InProcessFileLock::InProcessFileLock(const String & path)
    : key(fileLockKey(path))
{
    auto & registry = fileLockRegistry();
    {
        std::lock_guard lock(registry.mutex);
        auto & slot = registry.entries[key];
        if (!slot)
            slot = std::make_unique<Entry>();
        entry = slot.get();
        ++entry->users;
    }
    entry->mutex.lock();
}

InProcessFileLock::~InProcessFileLock()
{
    entry->mutex.unlock();
    auto & registry = fileLockRegistry();
    std::lock_guard lock(registry.mutex);
    if (--entry->users == 0)
        registry.entries.erase(key);
}

String resolveSymbolicLinks(const String & path)
{
    String current = path;
    for (size_t hop = 0; hop <= MAX_SYMBOLIC_LINKS; ++hop)
    {
        const std::filesystem::path current_path(current);
        String link_directory = current_path.parent_path().string();
        if (link_directory.empty())
            link_directory = ".";
        const String name = current_path.filename().string();

        /// The directory is opened once, and the link is examined and read through the descriptor, so that the check
        /// of the directory below and the read of the link refer to the same directory even if its path is changed.
        const int directory_fd = ::open(link_directory.c_str(), DIRECTORY_OPEN_FLAGS);
        if (directory_fd < 0)
        {
            if (errno == ENOENT)
                return current;
            ErrnoException::throwFromPath(ErrorCodes::CANNOT_STAT, link_directory, "Cannot open the directory {}", link_directory);
        }
        SCOPE_EXIT({ [[maybe_unused]] int closed = ::close(directory_fd); });

        struct stat link_stat;
        if (::fstatat(directory_fd, name.c_str(), &link_stat, AT_SYMLINK_NOFOLLOW) != 0)
        {
            if (errno == ENOENT)
                return current;
            ErrnoException::throwFromPath(ErrorCodes::CANNOT_STAT, current, "Cannot stat {}", current);
        }
        if (!S_ISLNK(link_stat.st_mode))
            return current;

        /// Anybody can create a link in `/tmp`, where the default cache is: a link planted there by another user would
        /// make us write our tickets into a file that user chose. The kernel (`protected_symlinks`) does not stop it
        /// because the target is opened directly, so links in world writable sticky directories are not followed.
        struct stat directory_stat;
        if (::fstat(directory_fd, &directory_stat) != 0)
            ErrnoException::throwFromPath(ErrorCodes::CANNOT_STAT, link_directory, "Cannot stat {}", link_directory);
        if ((directory_stat.st_mode & S_ISVTX) && (directory_stat.st_mode & S_IWOTH))
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "{} is a symbolic link in the world writable directory {}, refusing to follow it", current, link_directory);

        char buffer[PATH_MAX];
        ssize_t size = ::readlinkat(directory_fd, name.c_str(), buffer, sizeof(buffer));
        if (size < 0)
            ErrnoException::throwFromPath(ErrorCodes::CANNOT_STAT, current, "Cannot read the symbolic link {}", current);
        if (size == 0 || static_cast<size_t>(size) >= sizeof(buffer))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The symbolic link {} has an empty or too long target", current);

        std::filesystem::path target(std::string_view(buffer, static_cast<size_t>(size)));
        if (target.is_relative())
            target = current_path.parent_path() / target;
        current = target.string();
    }
    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Too many levels of symbolic links in {}", path);
}

}
