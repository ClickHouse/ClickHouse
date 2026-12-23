#include <Common/Kerberos/FileLock.h>

#include <Common/ErrnoException.h>
#include <Common/Exception.h>
#include <Common/UnorderedMapWithMemoryTracking.h>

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

InProcessFileLock::InProcessFileLock(const String & path_)
    : path(path_)
{
    auto & registry = fileLockRegistry();
    {
        std::lock_guard lock(registry.mutex);
        auto & slot = registry.entries[path];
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
        registry.entries.erase(path);
}

String resolveSymbolicLinks(const String & path)
{
    String current = path;
    for (size_t hop = 0; hop <= MAX_SYMBOLIC_LINKS; ++hop)
    {
        struct stat link_stat;
        if (::lstat(current.c_str(), &link_stat) != 0)
        {
            if (errno == ENOENT)
                return current;
            ErrnoException::throwFromPath(ErrorCodes::CANNOT_STAT, current, "Cannot stat {}", current);
        }
        if (!S_ISLNK(link_stat.st_mode))
            return current;

        char buffer[PATH_MAX];
        ssize_t size = ::readlink(current.c_str(), buffer, sizeof(buffer));
        if (size < 0)
            ErrnoException::throwFromPath(ErrorCodes::CANNOT_STAT, current, "Cannot read the symbolic link {}", current);
        if (size == 0 || static_cast<size_t>(size) >= sizeof(buffer))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The symbolic link {} has an empty or too long target", current);

        std::filesystem::path target(std::string_view(buffer, static_cast<size_t>(size)));
        if (target.is_relative())
            target = std::filesystem::path(current).parent_path() / target;
        current = target.string();
    }
    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Too many levels of symbolic links in {}", path);
}

}
