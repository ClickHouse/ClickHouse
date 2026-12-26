#pragma once

#include <base/types.h>
#include <Common/Exception.h>
#include <Common/Logger.h>

#include <filesystem>
#include <vector>
#include <memory>
#include <string>
#include <sys/stat.h>
#if defined(OS_WINDOWS)
/// Windows has no `statvfs`. Only these six fields are read anywhere in the codebase, and
/// `GetDiskFreeSpaceEx` supplies the ones that describe blocks; see `getStatVFS`.
struct statvfs
{
    unsigned long long f_bsize;   /// Preferred I/O block size.
    unsigned long long f_frsize;  /// Fragment size, i.e. the unit `f_blocks`/`f_bavail` count in.
    unsigned long long f_blocks;  /// Total number of fragments.
    unsigned long long f_bavail;  /// Fragments available to an unprivileged process.
    unsigned long long f_files;   /// Total number of inodes.
    unsigned long long f_favail;  /// Inodes available to an unprivileged process.
};
#else
#include <sys/statvfs.h>
#endif
#include <Poco/TemporaryFile.h>

namespace fs = std::filesystem;

namespace DB
{

bool enoughSpaceInDirectory(const std::string & path, size_t data_size);
std::unique_ptr<Poco::TemporaryFile> createTemporaryFile(const std::string & folder_path);


// Determine what block device is responsible for specified path
#if !defined(OS_LINUX)
[[noreturn]]
#endif
String getBlockDeviceId([[maybe_unused]] const String & path);

std::optional<String> tryGetBlockDeviceId([[maybe_unused]] const String & path);

enum class BlockDeviceType : uint8_t
{
    UNKNOWN = 0, // we were unable to determine device type
    NONROT = 1, // not a rotational device (SSD, NVME, etc)
    ROT = 2 // rotational device (HDD)
};

// Try to determine block device type
#if !defined(OS_LINUX)
[[noreturn]]
#endif
BlockDeviceType getBlockDeviceType([[maybe_unused]] const String & device_id);

// Get size of read-ahead in bytes for specified block device
#if !defined(OS_LINUX)
[[noreturn]]
#endif
UInt64 getBlockDeviceReadAheadBytes([[maybe_unused]] const String & device_id);

/// Returns mount point of filesystem where absolute_path (must exist) is located
std::filesystem::path getMountPoint(std::filesystem::path absolute_path);

/// Returns name of filesystem mounted to mount_point
#if !defined(OS_LINUX)
[[noreturn]]
#endif
String getFilesystemName([[maybe_unused]] const String & mount_point);

struct statvfs getStatVFS(String path);

/// Returns true if path starts with prefix path
bool pathStartsWith(const std::filesystem::path & path, const std::filesystem::path & prefix_path);

/// Returns true if path starts with prefix path
bool pathStartsWith(const String & path, const String & prefix_path);

/// Same as pathStartsWith, but without canonization, i.e. allowed to check symlinks.
/// (Path is made absolute and normalized.)
bool fileOrSymlinkPathStartsWith(const std::filesystem::path & path, const std::filesystem::path & prefix_path);

/// Same as pathStartsWith, but without canonization, i.e. allowed to check symlinks.
/// (Path is made absolute and normalized.)
bool fileOrSymlinkPathStartsWith(const String & path, const String & prefix_path);

/// Makes `path` absolute and resolves every symlink in it, including a dangling one: unlike
/// `std::filesystem::weakly_canonical`, a symlink whose target does not exist is replaced by its target,
/// so the result names the file that opening `path` with `O_CREAT` would create.
/// Components that do not exist are appended lexically. Sets `ec` on an error (e.g. a symlink loop).
std::filesystem::path canonicalPathFollowingDanglingSymlinks(const std::filesystem::path & path, std::error_code & ec);

/// Returns true if the resolved path is inside the resolved prefix path.
/// Unlike `fileOrSymlinkPathStartsWith`, this rejects symlinks that point outside
/// the prefix, including dangling ones (see `canonicalPathFollowingDanglingSymlinks`).
/// Returns false when either path cannot be resolved or contains an embedded NUL.
bool weaklyCanonicalPathStartsWith(const String & path, const String & prefix_path);

/// `fileOrSymlinkPathStartsWith` folds a `..` lexically, while opening the path resolves it against the
/// target of a preceding symlink, so a path that can carry a `..` must be passed through this first.
/// Splits `path` at its last `..`, resolves the head (up to and including that `..`) physically and
/// appends the tail as written, because a symlink in the tail must stay unresolved to stay reachable.
/// `ec` is set only if resolving fails.
std::filesystem::path resolveDotDotForContainmentCheck(const std::filesystem::path & path, std::error_code & ec);

/// Same as `fileOrSymlinkPathStartsWith`, but a path with a `..` is passed through `resolveDotDotForContainmentCheck`
/// and then compared with the canonical `prefix_path`. A path with an embedded NUL byte is not inside.
/// If resolving fails, `ec` is set and false is returned.
bool fileOrSymlinkPathStartsWithResolvingDotDot(const String & path, const String & prefix_path, std::error_code & ec);

size_t getSizeFromFileDescriptor(int fd, const String & file_name = "");

std::optional<size_t> tryGetSizeFromFilePath(const String & path);

/// Existence probe over the throwing `std::filesystem` overloads. A path whose component exceeds
/// NAME_MAX names no file, so for such a probe that is a normal "not found under this name".
/// Every other stat() failure keeps throwing: callers rely on it to tell "missing" from "broken"
/// (e.g. MergeTreeData::loadFormatVersion, IMergeTreeDataPart::loadColumns).
template <typename Func>
bool existsOrFileNameTooLong(Func && func)
try
{
    return func();
}
catch (const fs::filesystem_error & e)
{
    if (e.code() == std::errc::filename_too_long)
        return false;
    throw;
}

/// Get inode number for a file path.
/// Will not work correctly if filesystem does not support inodes.
Int64 getINodeNumberFromPath(const String & path);

struct PlatformFileVersion;

/// Version token of a local file: modification time with nanoseconds, device, file identity and size.
/// Built from `PlatformFileVersion` rather than `stat`, because on Windows the CRT's `stat` carries
/// whole seconds and reports `st_ino` as zero - which would collapse the token for exactly the
/// same-size in-place rewrite it exists to distinguish.
String computeFileCacheVersionToken(const PlatformFileVersion & version);

/// Whether the last modification (`mtime_sec`, in whole seconds) is far enough in the past that any
/// later write changes the token.
bool isFileCacheVersionTokenSettled(Int64 mtime_sec);

}

// On illumos, <sys/regset.h> defines FS as a macro (x86 segment register).
// Undef it to avoid conflict with FS namespace below.
#ifdef FS
#  undef FS
#endif

namespace FS
{
bool createFile(const std::string & path);

bool exists(const std::string & path);
bool canRead(const std::string & path, bool allow_throw = true);
bool canWrite(const std::string & path, bool allow_throw = true);
bool canExecute(const std::string & path, bool allow_throw = true);

/// st_mtime
time_t getModificationTime(const std::string & path);
Poco::Timestamp getModificationTimestamp(const std::string & path);
void setModificationTime(const std::string & path, time_t time);
/// st_ctime
time_t getChangeTime(const std::string & path);

bool isSymlink(const fs::path & path);
bool isSymlinkNoThrow(const fs::path & path);
fs::path readSymlink(const fs::path & path);

/// Returns false and logs a warning if the file cannot be removed (a missing file is not an error).
bool tryDelete(const fs::path & path, LoggerPtr log);

}
