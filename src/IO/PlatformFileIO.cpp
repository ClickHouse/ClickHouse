#include <IO/PlatformFileIO.h>

#include <base/pathToString.h>
#include <Common/SipHash.h>

#include <algorithm>
#include <cerrno>
#include <cstring>
#include <limits>
#include <mutex>
#include <string>

#include <fcntl.h>
#include <sys/stat.h>

#if defined(OS_WINDOWS)
#include <io.h>
#include <Poco/UnWindows.h>
#else
#include <sys/file.h>
#include <unistd.h>
#include <utime.h>
#endif

namespace DB
{

#if defined(OS_WINDOWS)

namespace
{

/// Shared by all four: resolve the descriptor to a handle, clamp the count to the `DWORD` the
/// Win32 calls take, and optionally point at an explicit offset.
HANDLE toHandle(int fd)
{
    auto * handle = reinterpret_cast<HANDLE>(_get_osfhandle(fd));
    if (handle == INVALID_HANDLE_VALUE)
        errno = EBADF;
    return handle;
}

DWORD clampCount(size_t bytes)
{
    return static_cast<DWORD>(std::min<size_t>(bytes, std::numeric_limits<DWORD>::max()));
}

/// Callers tell the benign failures from the fatal ones by `errno`: a reader that exits early (the
/// feeder of `clickhouse-disks sed`, the `stdin` of a user-defined function driver) is `EPIPE`, which
/// they suppress, so it must not be flattened into `EIO`.
int writeErrorToErrno(DWORD error)
{
    switch (error)
    {
        /// `ERROR_NO_DATA` is what writing to a pipe whose read end is being closed reports.
        case ERROR_BROKEN_PIPE:
        case ERROR_NO_DATA:
            return EPIPE;
        case ERROR_DISK_FULL:
        case ERROR_HANDLE_DISK_FULL:
            return ENOSPC;
        case ERROR_ACCESS_DENIED:
        case ERROR_LOCK_VIOLATION:
            return EACCES;
        case ERROR_INVALID_HANDLE:
            return EBADF;
        case ERROR_NOT_ENOUGH_MEMORY:
        case ERROR_OUTOFMEMORY:
            return ENOMEM;
        default:
            return EIO;
    }
}

OVERLAPPED makeOffset(size_t offset)
{
    OVERLAPPED overlapped{};
    overlapped.Offset = static_cast<DWORD>(offset & 0xFFFFFFFFull);
    overlapped.OffsetHigh = static_cast<DWORD>(offset >> 32);
    return overlapped;
}

/// A console in cooked mode does not deliver UTF-8 through `ReadFile`, even with the input code
/// page set to `CP_UTF8`: on older Windows 10 releases every non-ASCII character arrives as a NUL
/// byte, and a line of only such characters reads as zero bytes, which is the end of the stream.
/// Read UTF-16 with `ReadConsoleW` and convert it here instead. One line can convert to more bytes
/// than the caller asked for; the rest is kept for the next read. There is one console input per
/// process, so one buffer is enough.
Int64 readConsoleAsUTF8(HANDLE handle, char * to, size_t bytes)
{
    static std::mutex mutex;
    static std::string pending;
    /// A high surrogate that ended the previous read: the console hands over a long line in pieces,
    /// and a piece can end in the middle of a surrogate pair. Converted alone, either half would
    /// become U+FFFD, so it waits for the low surrogate that starts the next piece.
    static wchar_t pending_high_surrogate = 0;
    std::lock_guard lock(mutex);

    while (pending.empty())
    {
        wchar_t wide[4096 + 1];
        DWORD carried = 0;
        if (pending_high_surrogate)
        {
            wide[0] = pending_high_surrogate;
            carried = 1;
        }

        DWORD chars_read = 0;
        if (!ReadConsoleW(handle, wide + carried, static_cast<DWORD>(std::size(wide) - carried), &chars_read, nullptr))
        {
            errno = EIO;
            return -1;
        }

        /// Ctrl+Z at the start of the input is the end of the stream, as `ReadFile` reports it.
        if (chars_read > 0 && wide[carried] == 0x1A)
            return 0;

        /// Nothing was read but the console is still open (e.g. the read was interrupted by
        /// Ctrl+C, which is handled elsewhere): wait for the next input rather than report EOF.
        if (chars_read == 0)
            continue;

        DWORD chars = carried + chars_read;
        pending_high_surrogate = 0;
        if (IS_HIGH_SURROGATE(wide[chars - 1]))
        {
            pending_high_surrogate = wide[chars - 1];
            --chars;
            if (chars == 0)
                continue;
        }

        const int size = WideCharToMultiByte(CP_UTF8, 0, wide, static_cast<int>(chars), nullptr, 0, nullptr, nullptr);
        if (size <= 0)
        {
            errno = EIO;
            return -1;
        }
        pending.resize(size);
        WideCharToMultiByte(CP_UTF8, 0, wide, static_cast<int>(chars), pending.data(), size, nullptr, nullptr);
    }

    const size_t copied = std::min(bytes, pending.size());
    std::memcpy(to, pending.data(), copied);
    pending.erase(0, copied);
    return static_cast<Int64>(copied);
}

}

Int64 platformRead(int fd, char * to, size_t bytes)
{
    auto * handle = toHandle(fd);
    if (handle == INVALID_HANDLE_VALUE)
        return -1;

    if (DWORD console_mode = 0; GetFileType(handle) == FILE_TYPE_CHAR && GetConsoleMode(handle, &console_mode))
        return readConsoleAsUTF8(handle, to, bytes);

    DWORD bytes_read = 0;
    if (!ReadFile(handle, to, clampCount(bytes), &bytes_read, nullptr))
    {
        /// A pipe (or redirected stdin) whose write end has been closed reports the normal end
        /// of the stream as `ERROR_BROKEN_PIPE`, not `ERROR_HANDLE_EOF`; POSIX `read` returns 0
        /// there.
        const DWORD error = GetLastError();
        if (error == ERROR_HANDLE_EOF || error == ERROR_BROKEN_PIPE)
            return 0;
        /// `ERROR_NO_DATA` is the empty-but-still-open case of a pipe opened in nonblocking-wait
        /// mode: there is nothing to read *right now*, which is `EAGAIN`, not the end of the stream.
        errno = error == ERROR_NO_DATA ? EAGAIN : EIO;
        return -1;
    }
    return bytes_read;
}

Int64 platformPRead(int fd, char * to, size_t bytes, size_t offset)
{
    auto * handle = toHandle(fd);
    if (handle == INVALID_HANDLE_VALUE)
        return -1;

    /// Like `pread` on a pipe or a terminal: there is no offset to read at.
    if (GetFileType(handle) != FILE_TYPE_DISK)
    {
        errno = ESPIPE;
        return -1;
    }

    /// The descriptors here are synchronous handles, and on a synchronous handle `ReadFile` with an
    /// `OVERLAPPED` offset reads at that offset but still moves the file position to the end of what
    /// it read - the position that `platformRead` and every other user of the descriptor continues
    /// from (e.g. `clickhouse-local` reading the same `stdin` again in a later query). Restoring the
    /// position afterwards would race with those users. So the read goes through a second handle,
    /// opened for the same file by `ReOpenFile`: it is a separate file object with its own position,
    /// and only that position moves.
    auto * read_handle = ReOpenFile(handle, GENERIC_READ, FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE, 0);
    if (read_handle == INVALID_HANDLE_VALUE)
    {
        const DWORD error = GetLastError();
        errno = error == ERROR_ACCESS_DENIED || error == ERROR_SHARING_VIOLATION ? EACCES : EIO;
        return -1;
    }

    OVERLAPPED overlapped = makeOffset(offset);
    DWORD bytes_read = 0;
    const bool success = ReadFile(read_handle, to, clampCount(bytes), &bytes_read, &overlapped);
    const DWORD error = success ? ERROR_SUCCESS : GetLastError();
    CloseHandle(read_handle);

    if (!success)
    {
        /// Reading at or past the end with an explicit offset is reported as an error rather than
        /// as a short read; it is the end of the file, not a failure.
        if (error == ERROR_HANDLE_EOF)
            return 0;
        errno = EIO;
        return -1;
    }
    return bytes_read;
}

Int64 platformWrite(int fd, const char * from, size_t bytes)
{
    auto * handle = toHandle(fd);
    if (handle == INVALID_HANDLE_VALUE)
        return -1;

    DWORD bytes_written = 0;
    if (!WriteFile(handle, from, clampCount(bytes), &bytes_written, nullptr))
    {
        errno = writeErrorToErrno(GetLastError());
        return -1;
    }
    return bytes_written;
}

int platformFDataSync(int fd)
{
    return ::_commit(fd);
}

namespace
{

/// `flock` locks are advisory: they exclude other lockers and nothing else, and the holder (or
/// anyone) can still read and write the file through any descriptor. `LockFileEx` locks are
/// mandatory for the range they cover - even the locking process cannot access it through a
/// second handle - so locking the whole file would make e.g. the client history, which is locked
/// through one descriptor and read and written through streams, inaccessible to its own owner.
/// Lock a single byte far beyond any real end of file instead (locking past the end is allowed):
/// lockers still exclude each other, and no actual data is covered.
OVERLAPPED lockRange()
{
    OVERLAPPED overlapped{};
    overlapped.Offset = 0xFFFFFFFE;
    overlapped.OffsetHigh = 0x7FFFFFFF;
    return overlapped;
}

int lockFile(int fd, DWORD flags)
{
    auto * handle = toHandle(fd);
    if (handle == INVALID_HANDLE_VALUE)
        return -1;

    OVERLAPPED overlapped = lockRange();
    if (!LockFileEx(handle, flags, 0, 1, 0, &overlapped))
    {
        errno = GetLastError() == ERROR_LOCK_VIOLATION ? EWOULDBLOCK : EACCES;
        return -1;
    }
    return 0;
}

}

int platformLockFileExclusive(int fd, bool blocking)
{
    return lockFile(fd, LOCKFILE_EXCLUSIVE_LOCK | (blocking ? 0u : LOCKFILE_FAIL_IMMEDIATELY));
}

int platformLockFileShared(int fd, bool blocking)
{
    return lockFile(fd, blocking ? 0u : LOCKFILE_FAIL_IMMEDIATELY);
}

int platformUnlockFile(int fd)
{
    auto * handle = toHandle(fd);
    if (handle == INVALID_HANDLE_VALUE)
        return -1;

    OVERLAPPED overlapped = lockRange();
    if (!UnlockFileEx(handle, 0, 1, 0, &overlapped))
    {
        errno = EACCES;
        return -1;
    }
    return 0;
}

int platformTruncate(const std::string & path, UInt64 size)
{
    auto * handle = CreateFileW(
        pathFromString(path).c_str(), GENERIC_WRITE, FILE_SHARE_READ, nullptr, OPEN_EXISTING, FILE_ATTRIBUTE_NORMAL, nullptr);
    if (handle == INVALID_HANDLE_VALUE)
    {
        errno = GetLastError() == ERROR_FILE_NOT_FOUND ? ENOENT : EACCES;
        return -1;
    }

    LARGE_INTEGER position;
    position.QuadPart = static_cast<LONGLONG>(size);
    const bool ok = SetFilePointerEx(handle, position, nullptr, FILE_BEGIN) && SetEndOfFile(handle);
    CloseHandle(handle);

    if (!ok)
    {
        errno = EIO;
        return -1;
    }
    return 0;
}

int platformOpenFile(const std::string & path, int flags, int mode)
{
    const int fd = ::_wopen(pathFromString(path).c_str(), flags | _O_BINARY, mode);
    if (fd < 0)
        return fd;

    /// `_wopen` shares the file for reading and writing but not for deletion, and then the file cannot be
    /// renamed or removed while it is open. POSIX allows that, and it is relied upon: for example,
    /// `rename_files_after_processing` renames a file whose reader may still be open. So the file is
    /// reopened with `FILE_SHARE_DELETE` added. `_wopen` has already applied `_O_CREAT`, `_O_EXCL`,
    /// `_O_TRUNC` and the mode, so the reopened handle only has to carry the access.
    ///
    /// `_O_APPEND` is implemented by the CRT's `_write`, which seeks to the end before every write, but
    /// `platformWrite` calls `WriteFile` on the handle directly. So with `_O_APPEND` the access is
    /// `FILE_APPEND_DATA` without `FILE_WRITE_DATA`: then the kernel itself puts every write at the end of
    /// the file, atomically, as `O_APPEND` does on POSIX.
    DWORD access = 0;
    if (flags & _O_APPEND)
    {
        access = FILE_APPEND_DATA | FILE_READ_ATTRIBUTES | FILE_WRITE_ATTRIBUTES | SYNCHRONIZE;
        if (flags & _O_RDWR)
            access |= FILE_READ_DATA;
    }
    else if (flags & _O_RDWR)
        access = GENERIC_READ | GENERIC_WRITE;
    else if (flags & _O_WRONLY)
        access = GENERIC_WRITE;
    else
        access = GENERIC_READ;

    auto * reopened_handle = ReOpenFile(toHandle(fd), access, FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE, 0);
    if (reopened_handle == INVALID_HANDLE_VALUE)
    {
        const DWORD error = GetLastError();
        ::_close(fd);
        errno = error == ERROR_SHARING_VIOLATION || error == ERROR_ACCESS_DENIED ? EACCES : EIO;
        return -1;
    }
    ::_close(fd);

    const int reopened_fd = ::_open_osfhandle(reinterpret_cast<intptr_t>(reopened_handle), (flags & _O_APPEND) | _O_BINARY);
    if (reopened_fd < 0)
        CloseHandle(reopened_handle);
    return reopened_fd;
}

int platformStat(const std::string & path, struct stat & out)
{
    return ::wstat(pathFromString(path).c_str(), &out);
}

int platformSetFileMode(int fd, mode_t mode)
{
    auto * handle = toHandle(fd);
    if (handle == INVALID_HANDLE_VALUE)
        return -1;

    FILE_BASIC_INFO info{};
    if (!GetFileInformationByHandleEx(
            handle, FileBasicInfo, &info, sizeof(info)))
    {
        errno = EIO;
        return -1;
    }

    if (mode & (S_IWUSR | S_IWGRP | S_IWOTH))
    {
        info.FileAttributes &= ~FILE_ATTRIBUTE_READONLY;
        if (info.FileAttributes == 0)
            info.FileAttributes = FILE_ATTRIBUTE_NORMAL;
    }
    else
    {
        info.FileAttributes &= ~FILE_ATTRIBUTE_NORMAL;
        info.FileAttributes |= FILE_ATTRIBUTE_READONLY;
    }

    if (!SetFileInformationByHandle(
            handle, FileBasicInfo, &info, sizeof(info)))
    {
        errno = EACCES;
        return -1;
    }
    return 0;
}

int platformUnlink(const std::string & path)
{
    return ::_wunlink(pathFromString(path).c_str());
}

int platformRmdir(const std::string & path)
{
    return ::_wrmdir(pathFromString(path).c_str());
}

int platformSetFileTimes(const std::string & path, time_t access_time, time_t modification_time)
{
    /// Not `_wutime`: it opens the file without `FILE_FLAG_BACKUP_SEMANTICS`, so it cannot open
    /// a directory and fails with `EACCES` - and the directories of new data parts get their
    /// modification time set on every `INSERT` into a `MergeTree` table.
    auto * handle = CreateFileW(
        pathFromString(path).c_str(),
        FILE_WRITE_ATTRIBUTES,
        FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
        nullptr,
        OPEN_EXISTING,
        FILE_FLAG_BACKUP_SEMANTICS,
        nullptr);

    if (handle == INVALID_HANDLE_VALUE)
    {
        errno = GetLastError() == ERROR_FILE_NOT_FOUND || GetLastError() == ERROR_PATH_NOT_FOUND ? ENOENT : EACCES;
        return -1;
    }

    /// `FILETIME` counts 100-nanosecond ticks since 1601-01-01.
    auto to_file_time = [](time_t time)
    {
        constexpr Int64 ticks_per_second = 10'000'000;
        constexpr Int64 seconds_between_epochs = 11'644'473'600;
        const auto ticks = static_cast<UInt64>((static_cast<Int64>(time) + seconds_between_epochs) * ticks_per_second);
        FILETIME file_time;
        file_time.dwLowDateTime = static_cast<DWORD>(ticks & 0xFFFFFFFFull);
        file_time.dwHighDateTime = static_cast<DWORD>(ticks >> 32);
        return file_time;
    };

    const FILETIME access = to_file_time(access_time);
    const FILETIME modification = to_file_time(modification_time);
    const bool ok = SetFileTime(handle, nullptr, &access, &modification);
    CloseHandle(handle);
    if (!ok)
    {
        errno = EACCES;
        return -1;
    }
    return 0;
}

namespace
{

int fileVersionFromHandle(HANDLE handle, PlatformFileVersion & out)
{
    BY_HANDLE_FILE_INFORMATION info{};
    if (!GetFileInformationByHandle(handle, &info))
    {
        errno = EIO;
        return -1;
    }

    /// `FILETIME` counts 100-nanosecond ticks since 1601-01-01; shift it to the Unix epoch.
    const auto ticks = (static_cast<UInt64>(info.ftLastWriteTime.dwHighDateTime) << 32) | info.ftLastWriteTime.dwLowDateTime;
    constexpr UInt64 ticks_per_second = 10'000'000;
    constexpr Int64 seconds_between_epochs = 11'644'473'600;
    out.mtime_sec = static_cast<Int64>(ticks / ticks_per_second) - seconds_between_epochs;
    out.mtime_nsec = static_cast<Int64>(ticks % ticks_per_second) * 100;
    out.device_id = info.dwVolumeSerialNumber;
    out.file_id = (static_cast<UInt64>(info.nFileIndexHigh) << 32) | info.nFileIndexLow;

    /// The 64-bit index above is a legacy view of a 128-bit file ID, and on ReFS two files can
    /// share it. `FileIdInfo` reports the full ID with a 64-bit volume serial. On NTFS its upper
    /// half is zero and the lower half is the index above, so the identity stays exact there; for a
    /// full 128-bit ID keep a hash of it, whose chance of a collision is negligible, rather than a
    /// truncation that is documented to collide.
    if (FILE_ID_INFO id_info{}; GetFileInformationByHandleEx(handle, FileIdInfo, &id_info, sizeof(id_info)))
    {
        UInt64 id_low = 0;
        UInt64 id_high = 0;
        static_assert(sizeof(id_info.FileId.Identifier) == sizeof(id_low) + sizeof(id_high));
        std::memcpy(&id_low, id_info.FileId.Identifier, sizeof(id_low));
        std::memcpy(&id_high, id_info.FileId.Identifier + sizeof(id_low), sizeof(id_high));
        out.device_id = id_info.VolumeSerialNumber;
        out.file_id = id_high == 0 ? id_low : sipHash64(reinterpret_cast<const char *>(id_info.FileId.Identifier), sizeof(id_info.FileId.Identifier));
    }
    out.size = (static_cast<UInt64>(info.nFileSizeHigh) << 32) | info.nFileSizeLow;
    out.is_regular_file = !(info.dwFileAttributes & FILE_ATTRIBUTE_DIRECTORY);
    return 0;
}

}

int platformFileVersion(const std::string & path, PlatformFileVersion & out)
{
    /// `FILE_FLAG_BACKUP_SEMANTICS` so that a directory opens too, as `stat` allows.
    auto * handle = CreateFileW(
        pathFromString(path).c_str(),
        FILE_READ_ATTRIBUTES,
        FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
        nullptr,
        OPEN_EXISTING,
        FILE_FLAG_BACKUP_SEMANTICS,
        nullptr);

    if (handle == INVALID_HANDLE_VALUE)
    {
        errno = GetLastError() == ERROR_FILE_NOT_FOUND || GetLastError() == ERROR_PATH_NOT_FOUND ? ENOENT : EACCES;
        return -1;
    }

    const int res = fileVersionFromHandle(handle, out);
    CloseHandle(handle);
    return res;
}

int platformFileVersionOfDescriptor(int fd, PlatformFileVersion & out)
{
    auto * handle = toHandle(fd);
    if (handle == INVALID_HANDLE_VALUE)
        return -1;
    return fileVersionFromHandle(handle, out);
}

int platformIsDescriptorUnlinked(int fd)
{
    auto * handle = toHandle(fd);
    if (handle == INVALID_HANDLE_VALUE)
        return -1;

    FILE_STANDARD_INFO info{};
    if (!GetFileInformationByHandleEx(handle, FileStandardInfo, &info, sizeof(info)))
    {
        errno = EIO;
        return -1;
    }
    /// Not `DeletePending`: it is about the link this handle was opened by, and is set as soon as that
    /// one name is removed, while the file may still be reachable by another hard link. `NumberOfLinks`
    /// does not count the links whose delete is pending, so it is zero exactly when no name is left.
    return info.NumberOfLinks == 0;
}

int platformOpenDirectory(const std::string & path)
{
    /// The only consumer of this descriptor is `platformFDataSync`, i.e. `_commit`, i.e.
    /// `FlushFileBuffers` - which requires the handle to have the `GENERIC_WRITE` access
    /// right. A read-only handle would make every directory sync (`LocalDirectorySyncGuard`)
    /// fail with `EBADF` instead of flushing the directory's metadata.
    auto * handle = CreateFileW(
        pathFromString(path).c_str(),
        GENERIC_READ | GENERIC_WRITE,
        FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
        nullptr,
        OPEN_EXISTING,
        FILE_FLAG_BACKUP_SEMANTICS,
        nullptr);

    if (handle == INVALID_HANDLE_VALUE)
    {
        errno = GetLastError() == ERROR_FILE_NOT_FOUND || GetLastError() == ERROR_PATH_NOT_FOUND ? ENOENT : EACCES;
        return -1;
    }

    const int fd = _open_osfhandle(reinterpret_cast<intptr_t>(handle), 0);
    if (fd == -1)
    {
        CloseHandle(handle);
        errno = EMFILE;
    }
    return fd;
}

#else

Int64 platformRead(int fd, char * to, size_t bytes)
{
    return ::read(fd, to, bytes);
}

Int64 platformPRead(int fd, char * to, size_t bytes, size_t offset)
{
    return ::pread(fd, to, bytes, static_cast<off_t>(offset));
}

Int64 platformWrite(int fd, const char * from, size_t bytes)
{
    return ::write(fd, from, bytes);
}

int platformFDataSync(int fd)
{
#if defined(OS_DARWIN)
    /// macOS has `fdatasync` only as a stub; `fsync` is the honest one there.
    return ::fsync(fd);
#else
    return ::fdatasync(fd);
#endif
}

int platformLockFileExclusive(int fd, bool blocking)
{
    return ::flock(fd, LOCK_EX | (blocking ? 0 : LOCK_NB));
}

int platformLockFileShared(int fd, bool blocking)
{
    return ::flock(fd, LOCK_SH | (blocking ? 0 : LOCK_NB));
}

int platformUnlockFile(int fd)
{
    return ::flock(fd, LOCK_UN);
}

int platformTruncate(const std::string & path, UInt64 size)
{
    return ::truncate(path.c_str(), static_cast<off_t>(size));
}

int platformOpenDirectory(const std::string & path)
{
    /// macOS has no `O_DIRECTORY`; a plain read-only open of a directory works there.
#if defined(O_DIRECTORY)
    return ::open(path.c_str(), O_DIRECTORY | O_CLOEXEC);
#else
    return ::open(path.c_str(), O_RDONLY | O_CLOEXEC);
#endif
}

int platformOpenFile(const std::string & path, int flags, int mode)
{
    return ::open(path.c_str(), flags, mode);
}

int platformStat(const std::string & path, struct stat & out)
{
    return ::stat(path.c_str(), &out);
}

int platformSetFileMode(int fd, mode_t mode)
{
    return ::fchmod(fd, mode);
}

int platformUnlink(const std::string & path)
{
    return ::unlink(path.c_str());
}

int platformRmdir(const std::string & path)
{
    return ::rmdir(path.c_str());
}

int platformSetFileTimes(const std::string & path, time_t access_time, time_t modification_time)
{
    struct utimbuf times{};
    times.actime = access_time;
    times.modtime = modification_time;
    return ::utime(path.c_str(), &times);
}

namespace
{

void fileVersionFromStat(const struct stat & st, PlatformFileVersion & out)
{
#if defined(OS_DARWIN)
    out.mtime_sec = st.st_mtimespec.tv_sec;
    out.mtime_nsec = st.st_mtimespec.tv_nsec;
#else
    out.mtime_sec = st.st_mtim.tv_sec;
    out.mtime_nsec = st.st_mtim.tv_nsec;
#endif
    out.device_id = st.st_dev;
    out.file_id = st.st_ino;
    out.size = st.st_size;
    out.is_regular_file = S_ISREG(st.st_mode);
}

}

int platformFileVersion(const std::string & path, PlatformFileVersion & out)
{
    struct stat st{};
    if (0 != ::stat(path.c_str(), &st))
        return -1;
    fileVersionFromStat(st, out);
    return 0;
}

int platformFileVersionOfDescriptor(int fd, PlatformFileVersion & out)
{
    struct stat st{};
    if (0 != ::fstat(fd, &st))
        return -1;
    fileVersionFromStat(st, out);
    return 0;
}

int platformIsDescriptorUnlinked(int fd)
{
    struct stat st{};
    if (0 != ::fstat(fd, &st))
        return -1;
    return st.st_nlink == 0;
}

#endif

}
