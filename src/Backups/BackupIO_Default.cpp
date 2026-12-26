#include <Backups/BackupIO_Default.h>

#include <Core/UUID.h>
#include <base/pathToString.h>
#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>
#include <Disks/IDisk.h>
#include <IO/PlatformFileIO.h>
#include <IO/ReadBufferFromFileBase.h>
#include <IO/WriteBufferFromFileBase.h>
#include <IO/WriteHelpers.h>
#include <IO/copyData.h>
#include <Common/Exception.h>
#include <Common/ErrnoException.h>
#include <Common/ProfileEvents.h>
#include <Common/Stopwatch.h>
#include <Common/FailPoint.h>
#include <Common/StringUtils.h>
#include <Common/logger_useful.h>
#include <Common/scope_guard_safe.h>
#include <Poco/Exception.h>

#include <fcntl.h>
#include <unistd.h>

namespace fs = std::filesystem;

/// OSX does not have O_DIRECTORY. Windows opens directories with `platformOpenDirectory` instead.
#if !defined(O_DIRECTORY) && !defined(OS_WINDOWS)
#define O_DIRECTORY O_RDONLY
#endif

namespace ProfileEvents
{
    extern const Event FileSync;
    extern const Event FileSyncElapsedMicroseconds;
    extern const Event DirectorySync;
    extern const Event DirectorySyncElapsedMicroseconds;
}

namespace DB
{

namespace FailPoints
{
    extern const char backup_pause_before_reading_file_contents[];
}

namespace ErrorCodes
{
    extern const int CANNOT_OPEN_FILE;
    extern const int CANNOT_FSYNC;
    extern const int CANNOT_CLOSE_FILE;
    extern const int FAILED_TO_SYNC_BACKUP_OR_RESTORE;
}

std::unique_ptr<WriteBuffer> IBackupWriter::writeFileIfNotExists(const String & file_name)
{
    return writeFile(file_name);
}

void fsyncBackupFileContents(const fs::path & path)
{
#if defined(OS_WINDOWS)
    /// `platformFDataSync` is `_commit`, i.e. `FlushFileBuffers`, which fails with access denied on
    /// a handle without `GENERIC_WRITE`. POSIX lets a read-only descriptor flush the file it names.
    int fd = platformOpenFile(pathToString(path), O_WRONLY | O_CLOEXEC);
#else
    int fd = platformOpenFile(pathToString(path), O_RDONLY | O_CLOEXEC);
#endif
    if (-1 == fd)
        ErrnoException::throwFromPath(ErrorCodes::CANNOT_OPEN_FILE, pathToString(path), "Cannot open file {} for fsync", pathToString(path));

    ProfileEvents::increment(ProfileEvents::FileSync);
    Stopwatch watch;
    try
    {
        if (-1 == platformFDataSync(fd))
            ErrnoException::throwFromPath(ErrorCodes::CANNOT_FSYNC, pathToString(path), "Cannot fdatasync {}", pathToString(path));
    }
    catch (...)
    {
        [[maybe_unused]] int err = ::close(fd);
        throw;
    }
    ProfileEvents::increment(ProfileEvents::FileSyncElapsedMicroseconds, watch.elapsedMicroseconds());

    if (-1 == ::close(fd))
        ErrnoException::throwFromPath(ErrorCodes::CANNOT_CLOSE_FILE, pathToString(path), "Cannot close file {} after fsync", pathToString(path));
}

void fsyncBackupDirectory(const fs::path & path)
{
#if defined(OS_WINDOWS)
    int fd = platformOpenDirectory(pathToString(path));
#else
    int fd = ::open(path.c_str(), O_DIRECTORY | O_CLOEXEC);
#endif
    if (-1 == fd)
        ErrnoException::throwFromPath(ErrorCodes::CANNOT_OPEN_FILE, pathToString(path), "Cannot open directory {} for fsync", pathToString(path));

    ProfileEvents::increment(ProfileEvents::DirectorySync);
    Stopwatch watch;
    try
    {
        if (-1 == platformFDataSync(fd))
            ErrnoException::throwFromPath(ErrorCodes::CANNOT_FSYNC, pathToString(path), "Cannot fdatasync directory {}", pathToString(path));
    }
    catch (...)
    {
        [[maybe_unused]] int err = ::close(fd);
        throw;
    }
    ProfileEvents::increment(ProfileEvents::DirectorySyncElapsedMicroseconds, watch.elapsedMicroseconds());

    if (-1 == ::close(fd))
        ErrnoException::throwFromPath(ErrorCodes::CANNOT_CLOSE_FILE, pathToString(path), "Cannot close directory {} after fsync", pathToString(path));
}


BackupReaderDefault::BackupReaderDefault(const ReadSettings & read_settings_, const WriteSettings & write_settings_, LoggerPtr log_)
    : log(log_)
    , read_settings(read_settings_)
    , write_settings(write_settings_)
    , write_buffer_size(DBMS_DEFAULT_BUFFER_SIZE)
{
}

void BackupReaderDefault::copyFileToDisk(const String & path_in_backup, size_t file_size, bool encrypted_in_backup,
                                         DiskPtr destination_disk, const String & destination_path, WriteMode write_mode,
                                         const CopyFileToDiskWrapper & wrapper)
{
    LOG_TRACE(log, "Copying file {} to disk {} through buffers", path_in_backup, destination_disk->getName());

    auto read_buffer = readFile(path_in_backup);

    std::unique_ptr<WriteBuffer> write_buffer;
    auto buf_size = std::min(file_size, write_buffer_size);
    if (encrypted_in_backup)
        write_buffer = destination_disk->writeEncryptedFile(destination_path, buf_size, write_mode, write_settings);
    else
        write_buffer = destination_disk->writeFile(destination_path, buf_size, write_mode, write_settings);

    WriteBuffer & out = (wrapper && !encrypted_in_backup) ? wrapper(*write_buffer) : *write_buffer;
    copyData(*read_buffer, out, file_size);
    if (&out != write_buffer.get())
        out.finalize();
    write_buffer->finalize();
}

void BackupReaderDefault::copyFileRangeToDisk(const String & path_in_backup, size_t offset, size_t size, size_t /* file_size */,
                                              bool encrypted_in_backup, DiskPtr destination_disk, const String & destination_path,
                                              WriteMode write_mode)
{
    LOG_TRACE(log, "Copying a range of file {} to disk {} through buffers", path_in_backup, destination_disk->getName());

    auto read_buffer = readFile(path_in_backup);
    read_buffer->seek(offset, SEEK_SET);

    std::unique_ptr<WriteBuffer> write_buffer;
    auto buf_size = std::min(size, write_buffer_size);
    if (encrypted_in_backup)
        write_buffer = destination_disk->writeEncryptedFile(destination_path, buf_size, write_mode, write_settings);
    else
        write_buffer = destination_disk->writeFile(destination_path, buf_size, write_mode, write_settings);

    copyData(*read_buffer, *write_buffer, size);
    write_buffer->finalize();
}

BackupWriterDefault::BackupWriterDefault(const ReadSettings & read_settings_, const WriteSettings & write_settings_, LoggerPtr log_)
    : log(log_)
    , read_settings(read_settings_)
    , write_settings(write_settings_)
    , write_buffer_size(DBMS_DEFAULT_BUFFER_SIZE)
{
}

bool BackupWriterDefault::fileContentsEqual(const String & file_name, const String & expected_file_contents, String & actual_file_contents)
try
{
    if (!fileExists(file_name))
        return false;

    /// The window a caller has to survive: a file removed after the check above fails the read below.
    FailPointInjection::pauseFailPoint(FailPoints::backup_pause_before_reading_file_contents);

    auto in = readFile(file_name, expected_file_contents.size());
    actual_file_contents = String(expected_file_contents.size(), ' ');
    return (in->read(actual_file_contents.data(), actual_file_contents.size()) == actual_file_contents.size())
        && (actual_file_contents == expected_file_contents) && in->eof();
}
catch (const Exception &)
{
    throw;
}
catch (const Poco::Exception & ex)
{
    throw Exception(
        ErrorCodes::FAILED_TO_SYNC_BACKUP_OR_RESTORE,
        "Failed to check file {} contents: {}", file_name, ex.message());
}
catch (const std::exception & ex)
{
    throw Exception(
        ErrorCodes::FAILED_TO_SYNC_BACKUP_OR_RESTORE,
        "Failed to check file {} contents: {}", file_name, ex.what());
}

void BackupWriterDefault::copyDataToFile(const String & path_in_backup, const CreateReadBufferFunction & create_read_buffer, UInt64 start_pos, UInt64 length)
{
    auto read_buffer = create_read_buffer();

    if (start_pos)
        read_buffer->seek(start_pos, SEEK_SET);

    auto write_buffer = writeFile(path_in_backup);

    copyData(*read_buffer, *write_buffer, length);
    write_buffer->finalize();
}

bool BackupWriterDefault::copyFileFromDiskNatively(
    const String &, DiskPtr, const String &, bool, UInt64, UInt64)
{
    return false;
}

void BackupWriterDefault::copyFileFromDiskWithFallback(
    const String & path_in_backup, DiskPtr src_disk, const String & src_path, bool copy_encrypted, UInt64 start_pos, UInt64 length)
{
    /// Copy through buffers (derived classes may override with optimized implementations)
    LOG_TRACE(log, "Copying file {} from disk {} through buffers", src_path, src_disk->getName());

    auto create_read_buffer = [src_disk, src_path, copy_encrypted, settings = read_settings.adjustBufferSize(start_pos + length)]
    {
        if (copy_encrypted)
            return src_disk->readEncryptedFile(src_path, settings);
        return src_disk->readFile(src_path, settings);
    };

    copyDataToFile(path_in_backup, create_read_buffer, start_pos, length);
}

bool BackupWriterDefault::copyFileFromBlobPath(
    const String & /* path_in_backup */,
    DiskPtr /* src_disk */,
    const String & /* src_blob_key */,
    const String & /* src_blob_namespace */,
    bool /* copy_encrypted */,
    UInt64 /* start_pos */,
    UInt64 /* length */,
    UInt64 /* src_object_size */,
    const CreateReadBufferFunction & /* create_fallback_read_buffer */)
{
    /// Default implementation: no native blob copy support
    return false;
}

bool BackupWriterDefault::probeCaseInsensitivity()
{
    const String probe_name = fmt::format("clickhouse_case_sensitivity_check_{}", toString(UUIDHelpers::generateV4()));
    SCOPE_EXIT_SAFE(removeFile(probe_name));
    writeFile(probe_name)->finalize();
    return fileExists(toUpperCopyASCII(probe_name));
}

void BackupWriterDefault::removeFiles(const Strings & file_names)
{
    /// Derived classes can override removeFiles() to remove files faster (e.g. by using batch remove).
    for (const auto & file_name : file_names)
        removeFile(file_name);
}

void BackupWriterDefault::removeEmptyDirectories()
{
}

}
