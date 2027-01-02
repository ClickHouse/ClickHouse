#include <Common/filesystemHelpers.h>
#include <base/pathToString.h>
#include <limits>
#if defined(OS_WINDOWS)
#include <Poco/UnWindows.h>
#endif

#if defined(OS_LINUX)
#    include <mntent.h>
#    include <sys/sysmacros.h>
#endif
#include <algorithm>
#include <cerrno>
#include <Poco/Timestamp.h>
#include <filesystem>
#include <fcntl.h>
#include <unistd.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <IO/PlatformFileIO.h>
#include <IO/ReadBufferFromFile.h>
#include <IO/Operators.h>
#include <IO/WriteBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <Common/Exception.h>
#include <Common/ErrnoException.h>
#include <Common/ProfileEvents.h>
#include <Common/logger_useful.h>
#include <Disks/IDisk.h>

namespace fs = std::filesystem;


namespace ProfileEvents
{
    extern const Event ExternalProcessingFilesTotal;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int SYSTEM_ERROR;
    extern const int NOT_IMPLEMENTED;
    extern const int CANNOT_STAT;
    extern const int CANNOT_FSTAT;
    extern const int CANNOT_STATVFS;
    extern const int PATH_ACCESS_DENIED;
    extern const int CANNOT_CREATE_FILE;
}

struct statvfs getStatVFS(String path)
{
    struct statvfs fs{};
#if defined(OS_WINDOWS)
    while (true)
    {
        ULARGE_INTEGER available_to_caller{};
        ULARGE_INTEGER total{};
        ULARGE_INTEGER free_total{};
        if (GetDiskFreeSpaceExW(pathFromString(path).c_str(), &available_to_caller, &total, &free_total))
        {
            /// Report in bytes: `GetDiskFreeSpaceEx` gives byte counts, so a fragment is one byte
            /// and the free-space arithmetic elsewhere (`f_bavail * f_frsize`) comes out right.
            fs.f_bsize = 1;
            fs.f_frsize = 1;
            fs.f_blocks = total.QuadPart;
            fs.f_bavail = available_to_caller.QuadPart;
            /// NTFS has no fixed inode table, so there is no limit to report and no way to run
            /// out. `max` is the truthful answer here, where 0 would read as "no inodes left".
            fs.f_files = std::numeric_limits<unsigned long long>::max();
            fs.f_favail = std::numeric_limits<unsigned long long>::max();
            return fs;
        }

        /// Same as below: we sometimes ask about a directory that is yet to be created.
        /// The parent of a volume root such as `X:/` is the root itself, so stop there
        /// instead of retrying the same failing call forever when the volume is unavailable.
        auto fs_path = pathFromString(path);
        const auto error = GetLastError();
        if ((error == ERROR_PATH_NOT_FOUND || error == ERROR_FILE_NOT_FOUND) && fs_path.has_parent_path()
            && fs_path.parent_path() != fs_path)
        {
            path = pathToString(fs_path.parent_path());
            continue;
        }

        throw Exception(
            ErrorCodes::CANNOT_STATVFS,
            "Could not calculate available disk space for {} (GetDiskFreeSpaceEx), error code: {}",
            path,
            error);
    }
#else
    while (statvfs(path.c_str(), &fs) != 0)
    {
        if (errno == EINTR)
            continue;

        /// Sometimes we create directories lazily, so we can request free space in a directory that yet to be created.
        auto fs_path = std::filesystem::path(path);
        if (errno == ENOENT && fs_path.has_parent_path() && fs_path.parent_path() != fs_path)
        {
            path = fs_path.parent_path();
            continue;
        }

        ErrnoException::throwFromPath(ErrorCodes::CANNOT_STATVFS, path, "Could not get disk stat (statvfs)");
    }
    return fs;
#endif
}

bool enoughSpaceInDirectory(const std::string & path, size_t data_size)
{
    fs::path filepath = pathFromString(path);
    /// `path` may point to nonexisting file, then we can't check it directly, move to parent directory
    /// Stop at the root (its parent is itself), which may be missing if it is an unavailable volume.
    while (filepath.has_parent_path() && filepath.parent_path() != filepath && !fs::exists(filepath))
        filepath = filepath.parent_path();
    auto free_space = fs::space(filepath).free;
    return data_size <= free_space;
}

std::unique_ptr<Poco::TemporaryFile> createTemporaryFile(const std::string & folder_path)
{
    ProfileEvents::increment(ProfileEvents::ExternalProcessingFilesTotal);
    fs::create_directories(pathFromString(folder_path));
    return std::make_unique<Poco::TemporaryFile>(folder_path);
}

#if !defined(OS_LINUX)
[[noreturn]]
#endif
String getBlockDeviceId(const String & path)
{
#if defined(OS_LINUX)
    struct stat sb{};
    if (lstat(path.c_str(), &sb))
        DB::ErrnoException::throwFromPath(DB::ErrorCodes::CANNOT_STAT, path, "Cannot lstat {}", path);
    WriteBufferFromOwnString ss;
    ss << major(sb.st_dev) << ":" << minor(sb.st_dev);
    return ss.str();
#else
    UNUSED(path);
    throw DB::Exception(ErrorCodes::NOT_IMPLEMENTED, "The function getDeviceId is supported on Linux only");
#endif
}


std::optional<String> tryGetBlockDeviceId(const String & path)
{
#if defined(OS_LINUX)
    struct stat sb{};
    if (lstat(path.c_str(), &sb))
        return {};
    WriteBufferFromOwnString ss;
    ss << major(sb.st_dev) << ":" << minor(sb.st_dev);
    return ss.str();
#else
    UNUSED(path);
    return {};
#endif

}

#if !defined(OS_LINUX)
[[noreturn]]
#endif
BlockDeviceType getBlockDeviceType(const String & device_id)
{
#if defined(OS_LINUX)
    try
    {
        const auto path{std::filesystem::path("/sys/dev/block/") / device_id / "queue/rotational"};
        if (!std::filesystem::exists(path))
            return BlockDeviceType::UNKNOWN;
        ReadBufferFromFile in(path);
        int rotational = 0;
        readText(rotational, in);
        return rotational ? BlockDeviceType::ROT : BlockDeviceType::NONROT;
    }
    catch (const std::exception &)
    {
        return BlockDeviceType::UNKNOWN;
    }
#else
    UNUSED(device_id);
    throw DB::Exception(ErrorCodes::NOT_IMPLEMENTED, "The function getDeviceType is supported on Linux only");
#endif
}

#if !defined(OS_LINUX)
[[noreturn]]
#endif
UInt64 getBlockDeviceReadAheadBytes(const String & device_id)
{
#if defined(OS_LINUX)
    try
    {
        const auto path{std::filesystem::path("/sys/dev/block/") / device_id / "queue/read_ahead_kb"};
        ReadBufferFromFile in(path);
        int read_ahead_kb = 0;
        readText(read_ahead_kb, in);
        return read_ahead_kb * 1024;
    }
    catch (const std::exception &)
    {
        return static_cast<UInt64>(-1);
    }
#else
    UNUSED(device_id);
    throw DB::Exception(ErrorCodes::NOT_IMPLEMENTED, "The function getDeviceType is supported on Linux only");
#endif
}

/// Returns name of filesystem mounted to mount_point
std::filesystem::path getMountPoint(std::filesystem::path absolute_path)
{
    if (absolute_path.is_relative())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Path is relative. It's a bug.");

    absolute_path = std::filesystem::canonical(absolute_path);

    const auto get_device_id = [](const std::filesystem::path & p)
    {
#if defined(OS_WINDOWS)
        /// `path::c_str()` is a `const wchar_t *` here, so the wide variant is the matching one -
        /// and the only one that can name a path outside the active code page.
        struct _stat64 st{};
        if (_wstat64(p.c_str(), &st))
            DB::ErrnoException::throwFromPath(DB::ErrorCodes::SYSTEM_ERROR, pathToString(p), "Cannot stat {}", pathToString(p));
        return st.st_dev;
#else
        struct stat st{};
        if (stat(p.c_str(), &st))   /// NOTE: man stat does not list EINTR as possible error
            DB::ErrnoException::throwFromPath(DB::ErrorCodes::SYSTEM_ERROR, p.string(), "Cannot stat {}", p.string());
        return st.st_dev;
#endif
    };

    /// If /some/path/to/dir/ and /some/path/to/ have different device id,
    /// then device which contains /some/path/to/dir/filename is mounted to /some/path/to/dir/
    auto device_id = get_device_id(absolute_path);
    while (absolute_path.has_relative_path())
    {
        auto parent = absolute_path.parent_path();
        auto parent_device_id = get_device_id(parent);
        if (device_id != parent_device_id)
            return absolute_path;
        absolute_path = parent;
    }

    return absolute_path;
}

/// Decodes one mount-table field the way `getmntent_r` does: `\\` is a backslash and `\NNN` (up to
/// three octal digits) is that character, so `/data\040disk` reads as `/data disk`.
static String unescapeMountField(const char * begin, size_t size)
{
    String result;
    result.reserve(size);
    for (size_t i = 0; i < size; ++i)
    {
        if (begin[i] != '\\')
        {
            result.push_back(begin[i]);
            continue;
        }
        if (i + 1 < size && begin[i + 1] == '\\')
        {
            result.push_back('\\');
            ++i;
            continue;
        }
        unsigned value = 0;
        size_t digits = i + 1;
        int count = 0;
        while (count < 3 && digits < size && begin[digits] >= '0' && begin[digits] <= '7')
        {
            value = value * 8 + static_cast<unsigned>(begin[digits] - '0');
            ++digits;
            ++count;
        }
        if (value != 0)
        {
            result.push_back(static_cast<char>(value));
            i = digits - 1;
        }
        else
        {
            result.push_back('\\');
        }
    }
    return result;
}

bool readMountTableEntry(FILE * file, String & device, String & mount_point, String & fs_type)
{
    String line;
    for (;;)
    {
        line.clear();
        int symbol;
        bool read_any = false;
        while ((symbol = fgetc(file)) != EOF)
        {
            read_any = true;
            if (symbol == '\n')
                break;
            line.push_back(static_cast<char>(symbol));
        }
        if (!read_any)
            return false;

        size_t pos = 0;
        while (pos < line.size() && (line[pos] == ' ' || line[pos] == '\t'))
            ++pos;
        if (pos == line.size() || line[pos] == '#')
            continue;

        String fields[3];
        size_t field_count = 0;
        while (pos < line.size() && field_count < 3)
        {
            size_t begin = pos;
            while (pos < line.size() && line[pos] != ' ' && line[pos] != '\t')
                ++pos;
            fields[field_count++] = unescapeMountField(line.data() + begin, pos - begin);
            while (pos < line.size() && (line[pos] == ' ' || line[pos] == '\t'))
                ++pos;
        }
        if (field_count < 3)
            continue;

        device = std::move(fields[0]);
        mount_point = std::move(fields[1]);
        fs_type = std::move(fields[2]);
        return true;
    }
}

/// Returns name of filesystem mounted to mount_point
#if !defined(OS_LINUX)
[[noreturn]]
#endif
String getFilesystemName(const String & mount_point)
{
#if defined(OS_LINUX)
    FILE * mounted_filesystems = setmntent("/etc/mtab", "r");
    if (!mounted_filesystems)
        throw DB::Exception(ErrorCodes::SYSTEM_ERROR, "Cannot open /etc/mtab to get name of filesystem");
    String device;
    String entry_mount_point;
    String fs_type;
    bool found = false;
    /// `readMountTableEntry` reads an entry of any length, so a long entry preceding the target
    /// mount no longer hides it.
    while (readMountTableEntry(mounted_filesystems, device, entry_mount_point, fs_type))
    {
        if (entry_mount_point == mount_point)
        {
            found = true;
            break;
        }
    }
    endmntent(mounted_filesystems);
    if (!found)
        throw DB::Exception(ErrorCodes::SYSTEM_ERROR, "Cannot find name of filesystem by mount point {}", mount_point);
    return device;
#else
    UNUSED(mount_point);
    throw DB::Exception(ErrorCodes::NOT_IMPLEMENTED, "The function getFilesystemName is supported on Linux only");
#endif
}

String getDirectoryFilesystemType([[maybe_unused]] const std::string & directory, [[maybe_unused]] const std::string & mounts_file_path)
{
#if defined(OS_LINUX)
    std::error_code ec;
    const String canonical_directory = fs::canonical(directory, ec).string();
    String filesystem_type_of_directory;
    size_t longest_mount_point_match = 0;

    FILE * mounts_file = setmntent(mounts_file_path.c_str(), "r");
    if (!mounts_file)
        return {};

    String device;
    String mount_point;
    String fs_type;
    /// `readMountTableEntry` decodes the mount-table escapes and reads an entry of any length, so an
    /// ancestor mount does not win over a child mounted at an escaped path, and a long covering
    /// mount is no longer skipped and misclassified as its ancestor.
    while (readMountTableEntry(mounts_file, device, mount_point, fs_type))
    {
        const bool contains_directory = canonical_directory == mount_point
            || (canonical_directory.starts_with(mount_point)
                && (mount_point == "/" || canonical_directory[mount_point.size()] == '/'));
        if (contains_directory && mount_point.size() >= longest_mount_point_match)
        {
            longest_mount_point_match = mount_point.size();
            filesystem_type_of_directory = fs_type;
        }
    }
    endmntent(mounts_file);

    return filesystem_type_of_directory;
#else
    return {};
#endif
}

String getDirectoryFilesystemType(const std::string & directory)
{
    return getDirectoryFilesystemType(directory, "/proc/self/mounts");
}

/// A path with an embedded NUL is malformed, and, more importantly, it cannot be validated: the
/// comparisons below see the whole value, while every syscall the path is later passed to (`open`,
/// `mkdir`, `stat`) stops at the first NUL. A path shaped as `<target>\0/<traversal back into the
/// prefix>` would therefore be reported as contained in the prefix while it addresses `<target>`,
/// anywhere on the filesystem. Report such a path as not contained, so that every containment check
/// fails closed.
static bool containsEmbeddedNul(const std::filesystem::path & path)
{
    return path.native().contains('\0');
}

bool pathStartsWith(const std::filesystem::path & path, const std::filesystem::path & prefix_path)
{
    if (containsEmbeddedNul(path) || containsEmbeddedNul(prefix_path))
        return false;

    auto rel = fs::relative(path, prefix_path);
    if (rel.empty() || rel == "..")
        return false;

    while (rel.has_relative_path())
    {
        rel = rel.parent_path();
        if (rel == "..")
            return false;
    }

    return true;
}

bool fileOrSymlinkPathStartsWith(const std::filesystem::path & path, const std::filesystem::path & prefix_path)
{
    /// Differs from pathStartsWith in how `path` is normalized before comparison.
    /// Make `path` absolute if it was relative and put it into normalized form: remove
    /// `.` and `..` and extra `/`. Path is not canonized because otherwise path will
    /// not be a path of a symlink itself.

    if (containsEmbeddedNul(path) || containsEmbeddedNul(prefix_path))
        return false;

    auto rel = fs::absolute(path).lexically_normal().lexically_relative(fs::absolute(prefix_path).lexically_normal());

    if (rel.empty() || rel == "..")
        return false;

    while (rel.has_relative_path())
    {
        rel = rel.parent_path();
        if (rel == "..")
            return false;
    }

    return true;
}

/// The `String` overloads take UTF-8 and enter `std::filesystem` through `pathFromString`: the narrow
/// `std::filesystem::path` constructor decodes through the active code page on Windows, which would
/// make a non-ASCII path compare against a different prefix than the one it names.
bool pathStartsWith(const String & path, const String & prefix_path)
{
    return pathStartsWith(pathFromString(path), pathFromString(prefix_path));
}

bool fileOrSymlinkPathStartsWith(const String & path, const String & prefix_path)
{
    return fileOrSymlinkPathStartsWith(pathFromString(path), pathFromString(prefix_path));
}

std::filesystem::path resolveDotDotForContainmentCheck(const std::filesystem::path & path, std::error_code & ec)
{
    fs::path head;
    fs::path tail;
    for (const auto & component : path)
    {
        tail /= component;
        if (component == "..")
        {
            head /= tail;
            tail.clear();
        }
    }

    if (head.empty())
        return path;

    head = fs::weakly_canonical(head, ec);
    if (ec)
        return {};
    return tail.empty() ? head : head / tail;
}

bool fileOrSymlinkPathStartsWithResolvingDotDot(const String & path, const String & prefix_path, std::error_code & ec)
{
    /// Resolving probes the filesystem, which would see a path truncated at an embedded NUL byte.
    if (path.contains('\0') || prefix_path.contains('\0'))
        return false;

    const fs::path filesystem_path = pathFromString(path);
    const fs::path filesystem_prefix_path = pathFromString(prefix_path);
    if (std::none_of(filesystem_path.begin(), filesystem_path.end(), [](const fs::path & component) { return component == ".."; }))
        return fileOrSymlinkPathStartsWith(filesystem_path, filesystem_prefix_path);

    const fs::path resolved_path = resolveDotDotForContainmentCheck(filesystem_path, ec);
    if (ec)
        return false;

    /// The resolved head is canonical, so the prefix must be too: a symlink in `prefix_path` itself
    /// (e.g. `user_files_path` on another mount) must not put the paths through it outside.
    const fs::path canonical_prefix_path = fs::weakly_canonical(filesystem_prefix_path, ec);
    if (ec)
        return false;

    return fileOrSymlinkPathStartsWith(resolved_path, canonical_prefix_path);
}

size_t getSizeFromFileDescriptor(int fd, const String & file_name)
{
    struct stat buf{};
    int res = fstat(fd, &buf);
    if (-1 == res)
    {
        DB::ErrnoException::throwFromPath(
            DB::ErrorCodes::CANNOT_FSTAT, file_name, "Cannot execute fstat{}", file_name.empty() ? "" : " file: " + file_name);
    }
    return buf.st_size;
}

Int64 getINodeNumberFromPath(const String & path)
{
    struct stat file_stat{};
    if (stat(path.data(), &file_stat))
    {
        DB::ErrnoException::throwFromPath(DB::ErrorCodes::CANNOT_STAT, path, "Cannot execute stat for file {}", path);
    }
    return file_stat.st_ino;
}

String computeFileCacheVersionToken(const PlatformFileVersion & version)
{
    return fmt::format(
        "{}.{:09}_{}_{}_{}",
        version.mtime_sec,
        version.mtime_nsec,
        version.device_id,
        version.file_id,
        version.size);
}

bool isFileCacheVersionTokenSettled(Int64 mtime_sec)
{
    static constexpr Int64 file_version_settle_seconds = 3;
    return mtime_sec + file_version_settle_seconds <= static_cast<Int64>(time(nullptr));
}

std::optional<size_t> tryGetSizeFromFilePath(const String & path)
{
    std::error_code ec;

    size_t size = fs::file_size(pathFromString(path), ec);
    if (!ec)
        return size;

    if (ec == std::errc::no_such_file_or_directory)
        return std::nullopt;
    if (ec == std::errc::operation_not_supported)
        return std::nullopt;

    throw fs::filesystem_error("Got unexpected error while getting file size", path, ec);
}

}


/// Copied from Poco::File
namespace FS
{

bool createFile(const std::string & path)
{
    int n = DB::platformOpenFile(path, O_WRONLY | O_CREAT | O_EXCL, S_IRUSR | S_IWUSR | S_IRGRP | S_IWGRP | S_IROTH | S_IWOTH);
    if (n != -1)
    {
        close(n);
        return true;
    }
    DB::ErrnoException::throwFromPath(DB::ErrorCodes::CANNOT_CREATE_FILE, path, "Cannot create file: {}", path);
}

#if defined(OS_WINDOWS)
/// mingw-w64 does not define the `access` mode bits; the CRT's own spellings are these values.
#ifndef F_OK
#define F_OK 0
#endif
#ifndef W_OK
#define W_OK 2
#endif
#ifndef R_OK
#define R_OK 4
#endif
#ifndef X_OK
#define X_OK 1
#endif
#endif

/// `access(2)` against the current directory, which is what the `AT_FDCWD` below asks for.
///
/// Windows has no `faccessat`, and `_waccess` differs in two ways worth knowing. Its mode bits
/// happen to match F_OK/W_OK/R_OK above but it has no execute bit at all - Windows decides
/// whether a file can be executed from its contents, not from a permission - so an `X_OK` query
/// degrades to asking whether the file exists. And it reports only the read-only attribute and
/// ACL-based denial, not the calling user's effective permissions the way `AT_EACCESS` does.
static int checkAccess(const std::string & path, int mode)
{
#if defined(OS_WINDOWS)
    const int windows_mode = (mode == X_OK) ? F_OK : mode;
    return ::_waccess(pathFromString(path).c_str(), windows_mode);
#else
    return faccessat(AT_FDCWD, path.c_str(), mode, AT_EACCESS);
#endif
}

bool exists(const std::string & path)
{
    return checkAccess(path, F_OK) == 0;
}

bool canRead(const std::string & path, bool allow_throw)
{
    int err = checkAccess(path, R_OK);
    if (err == 0)
        return true;

    if (errno == EACCES)
        return false;

    if (!allow_throw)
        return false;

    DB::ErrnoException::throwFromPath(DB::ErrorCodes::PATH_ACCESS_DENIED, path, "Cannot check read access to file: {}", path);
}

bool canWrite(const std::string & path, bool allow_throw)
{
    int err = checkAccess(path, W_OK);
    if (err == 0)
        return true;

    if (errno == EACCES)
        return false;

    if (!allow_throw)
        return false;

    DB::ErrnoException::throwFromPath(DB::ErrorCodes::PATH_ACCESS_DENIED, path, "Cannot check write access to file: {}", path);
}

bool canExecute(const std::string & path, bool allow_throw)
{
    int err = checkAccess(path, X_OK);
    if (err == 0)
        return true;

    if (errno == EACCES)
        return false;

    if (!allow_throw)
        return false;

    DB::ErrnoException::throwFromPath(DB::ErrorCodes::PATH_ACCESS_DENIED, path, "Cannot check execute access to file: {}", path);
}

time_t getModificationTime(const std::string & path)
{
    struct stat st{};
    if (DB::platformStat(path, st) == 0)
        return st.st_mtime;
    std::error_code m_ec(errno, std::generic_category());
    throw fs::filesystem_error("Cannot check modification time for file", path, m_ec);
}

time_t getChangeTime(const std::string & path)
{
    struct stat st{};
    if (DB::platformStat(path, st) == 0)
        return st.st_ctime;
    std::error_code m_ec(errno, std::generic_category());
    throw fs::filesystem_error("Cannot check change time for file", path, m_ec);
}

Poco::Timestamp getModificationTimestamp(const std::string & path)
{
    return Poco::Timestamp::fromEpochTime(getModificationTime(path));
}

void setModificationTime(const std::string & path, time_t time)
{
    if (DB::platformSetFileTimes(path, time, time) != 0)
        DB::ErrnoException::throwFromPath(DB::ErrorCodes::PATH_ACCESS_DENIED, path, "Cannot set modification time to file: {}", path);
}

bool isSymlink(const fs::path & path)
{
    /// Remove trailing slash before checking if file is symlink.
    /// Let /path/to/link is a symlink to /path/to/target/dir/ directory.
    /// In this case is_symlink("/path/to/link") is true,
    /// but is_symlink("/path/to/link/") is false (it's a directory)
    if (path.filename().empty())
        return fs::is_symlink(path.parent_path());      /// STYLE_CHECK_ALLOW_STD_FS_SYMLINK
    return fs::is_symlink(path);        /// STYLE_CHECK_ALLOW_STD_FS_SYMLINK
}

bool isSymlinkNoThrow(const fs::path & path)
{
    std::error_code dummy;
    if (path.filename().empty())
        return fs::is_symlink(path.parent_path(), dummy);      /// STYLE_CHECK_ALLOW_STD_FS_SYMLINK
    return fs::is_symlink(path, dummy);        /// STYLE_CHECK_ALLOW_STD_FS_SYMLINK
}

fs::path readSymlink(const fs::path & path)
{
    /// See the comment for isSymlink
    if (path.filename().empty())
        return fs::read_symlink(path.parent_path());        /// STYLE_CHECK_ALLOW_STD_FS_SYMLINK
    return fs::read_symlink(path);      /// STYLE_CHECK_ALLOW_STD_FS_SYMLINK
}

bool tryDelete(const fs::path & path, LoggerPtr log)
{
    std::error_code ec;
    bool removed = fs::remove(path, ec);
    if (ec)
        LOG_WARNING(log, "Cannot remove {}: {}", path.string(), ec.message());
    return removed;
}

}
