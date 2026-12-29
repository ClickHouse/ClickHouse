#include <Common/Kerberos/FileLock.h>

#include <Common/ErrnoException.h>
#include <Common/Exception.h>
#include <Common/UnorderedMapWithMemoryTracking.h>

#include <base/scope_guard.h>

#include <fmt/format.h>

#include <algorithm>
#include <atomic>
#include <climits>
#include <filesystem>
#include <memory>
#include <mutex>
#include <thread>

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
    extern const int KERBEROS_ERROR;
}

}

namespace DB::Kerberos
{

namespace
{

/// As `SYMLOOP_MAX` of the C library.
constexpr size_t MAX_SYMBOLIC_LINKS = 40;

std::atomic<Int64> file_lock_timeout_milliseconds{DEFAULT_FILE_LOCK_TIMEOUT.count()};

/// The pauses between two attempts to take a held lock: short at first, longer later.
constexpr std::chrono::milliseconds FIRST_LOCK_RETRY_PAUSE{1};
constexpr std::chrono::milliseconds MAX_LOCK_RETRY_PAUSE{20};

/// `O_PATH` and `O_SEARCH` need only the search permission of the directory, as `stat` does. Without them opening needs
/// the read permission (`DIRECTORY_OPEN_NEEDS_READ`).
#if defined(O_PATH)
constexpr int DIRECTORY_OPEN_FLAGS = O_PATH | O_DIRECTORY | O_CLOEXEC;
constexpr bool DIRECTORY_OPEN_NEEDS_READ = false;
#elif defined(O_SEARCH)
constexpr int DIRECTORY_OPEN_FLAGS = O_SEARCH | O_DIRECTORY | O_CLOEXEC;
constexpr bool DIRECTORY_OPEN_NEEDS_READ = false;
#else
constexpr int DIRECTORY_OPEN_FLAGS = O_RDONLY | O_DIRECTORY | O_CLOEXEC;
constexpr bool DIRECTORY_OPEN_NEEDS_READ = true;
#endif

void closeDescriptor(int & fd)
{
    if (fd >= 0)
    {
        [[maybe_unused]] int closed = ::close(fd);
        fd = -1;
    }
}

}

struct InProcessFileLock::Entry
{
    std::timed_mutex mutex;
    /// Holders and waiters, guarded by the mutex of the registry.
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
#if defined(F_OFD_SETLK)
    return true;
#else
    return false;
#endif
}

FileLockDeadline getFileLockDeadline()
{
    return std::chrono::steady_clock::now() + std::chrono::milliseconds(file_lock_timeout_milliseconds.load());
}

void setFileLockTimeoutForTesting(std::chrono::milliseconds timeout)
{
    file_lock_timeout_milliseconds.store(timeout.count());
}

void lockWholeFile(int fd, Int16 type, const String & path, std::string_view what, FileLockDeadline deadline)
{
    struct flock lock{};
    lock.l_type = type;
    lock.l_whence = SEEK_SET;
    lock.l_start = 0;
    lock.l_len = 0;
#if defined(F_OFD_SETLK)
    /// Linux: a lock of the open file description. It conflicts with the POSIX locks that MIT krb5 programs take on the same file.
    constexpr int lock_command = F_OFD_SETLK;
#else
    /// macOS and FreeBSD have no open file description locks; MIT krb5 takes POSIX record locks there.
    constexpr int lock_command = F_SETLK;
#endif
    /// The kernel has no lock command that waits with a timeout, so the command that does not wait is repeated until the deadline.
    auto pause = FIRST_LOCK_RETRY_PAUSE;
    while (::fcntl(fd, lock_command, &lock) != 0)
    {
        if (errno == EINTR)
            continue;
        /// POSIX allows both for a lock held by somebody else.
        if (errno != EAGAIN && errno != EACCES)
            ErrnoException::throwFromPath(ErrorCodes::CANNOT_FCNTL, path, "Cannot lock the {} {}", what, path);
        const auto now = std::chrono::steady_clock::now();
        if (now >= deadline)
            throw Exception(
                ErrorCodes::KERBEROS_ERROR, "Timeout waiting for the lock of the {} {}, held by another process", what, path);
        std::this_thread::sleep_for(std::min<std::chrono::steady_clock::duration>(pause, deadline - now));
        pause = std::min(pause * 2, MAX_LOCK_RETRY_PAUSE);
    }
}

void lockWholeFile(int fd, Int16 type, const String & path, std::string_view what)
{
    lockWholeFile(fd, type, path, what, getFileLockDeadline());
}

namespace
{

/// The same key for every spelling of one path: the device and inode of the directory, and the last component.
/// Not the inode of the file, which changes when a writer renames a new file over it.
String fileLockKey(const String & path)
{
    std::filesystem::path file(path);
    String directory = file.parent_path().string();
    if (directory.empty())
        directory = ".";
    struct stat directory_stat{};
    if (::stat(directory.c_str(), &directory_stat) != 0)
        return "path:" + path;
    return fmt::format("{}:{}/{}", directory_stat.st_dev, directory_stat.st_ino, file.filename().string());
}

}

InProcessFileLock::InProcessFileLock(const String & path, FileLockDeadline deadline)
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
    if (entry->mutex.try_lock_until(deadline))
        return;
    {
        std::lock_guard lock(registry.mutex);
        --entry->users;
        if (entry->users == 0)
            registry.entries.erase(key);
    }
    throw Exception(ErrorCodes::KERBEROS_ERROR, "Timeout waiting for the lock of the file {}, held by another thread", path);
}

InProcessFileLock::~InProcessFileLock()
{
    entry->mutex.unlock();
    auto & registry = fileLockRegistry();
    std::lock_guard lock(registry.mutex);
    --entry->users;
    if (entry->users == 0)
        registry.entries.erase(key);
}

String resolveSymbolicLinks(const String & path)
{
    String current = path;
    /// The directory of the previous link, against which its relative target is resolved, so that a rename between two
    /// hops does not mix two generations of the tree.
    int previous_directory_fd = -1;
    SCOPE_EXIT({ closeDescriptor(previous_directory_fd); });
    /// The directory of `current` relative to `previous_directory_fd`.
    String directory_from_previous;
    for (size_t hop = 0; hop <= MAX_SYMBOLIC_LINKS; ++hop)
    {
        const std::filesystem::path current_path(current);
        String link_directory = current_path.parent_path().string();
        if (link_directory.empty())
            link_directory = ".";
        const String name = current_path.filename().string();

        /// The check of the directory and the read of the link go through one descriptor, so they see the same directory.
        int directory_fd = previous_directory_fd >= 0
            ? ::openat(previous_directory_fd, directory_from_previous.c_str(), DIRECTORY_OPEN_FLAGS)
            : ::open(link_directory.c_str(), DIRECTORY_OPEN_FLAGS);
        const int open_error = errno;
        closeDescriptor(previous_directory_fd);
        SCOPE_EXIT({ closeDescriptor(directory_fd); });
        /// A directory that we may search but not read: look up by path.
        const bool by_path = directory_fd < 0 && DIRECTORY_OPEN_NEEDS_READ && open_error == EACCES;
        if (directory_fd < 0 && !by_path)
        {
            if (open_error == ENOENT)
                return current;
            errno = open_error;
            ErrnoException::throwFromPath(ErrorCodes::CANNOT_STAT, link_directory, "Cannot open the directory {}", link_directory);
        }
        const int lookup_fd = by_path ? AT_FDCWD : directory_fd;
        const String & lookup_name = by_path ? current : name;

        struct stat link_stat{};
        if (::fstatat(lookup_fd, lookup_name.c_str(), &link_stat, AT_SYMLINK_NOFOLLOW) != 0)
        {
            if (errno == ENOENT)
                return current;
            ErrnoException::throwFromPath(ErrorCodes::CANNOT_STAT, current, "Cannot stat {}", current);
        }
        if (!S_ISLNK(link_stat.st_mode))
            return current;

        /// A link planted by another user in `/tmp` would make us write our tickets into a file that user chose;
        /// `protected_symlinks` does not stop it because the target is opened directly.
        struct stat directory_stat{};
        if ((by_path ? ::stat(link_directory.c_str(), &directory_stat) : ::fstat(directory_fd, &directory_stat)) != 0)
            ErrnoException::throwFromPath(ErrorCodes::CANNOT_STAT, link_directory, "Cannot stat {}", link_directory);
        if ((directory_stat.st_mode & S_ISVTX) && (directory_stat.st_mode & S_IWOTH))
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "{} is a symbolic link in the world writable directory {}, refusing to follow it", current, link_directory);

        char buffer[PATH_MAX];
        ssize_t size = ::readlinkat(lookup_fd, lookup_name.c_str(), buffer, sizeof(buffer));
        if (size < 0)
            ErrnoException::throwFromPath(ErrorCodes::CANNOT_STAT, current, "Cannot read the symbolic link {}", current);
        if (size == 0 || static_cast<size_t>(size) >= sizeof(buffer))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The symbolic link {} has an empty or too long target", current);

        std::filesystem::path target(std::string_view(buffer, static_cast<size_t>(size)));
        if (target.is_relative())
        {
            directory_from_previous = target.parent_path().empty() ? "." : target.parent_path().string();
            if (directory_fd >= 0)
                std::swap(previous_directory_fd, directory_fd);
            target = current_path.parent_path() / target;
        }
        current = target.string();
    }
    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Too many levels of symbolic links in {}", path);
}

}
