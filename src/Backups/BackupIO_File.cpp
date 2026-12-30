#include <base/pathToString.h>
#include <Backups/BackupIO_File.h>
#include <fcntl.h>
#include <Common/Exception.h>
#include <Common/checkStackSize.h>
#include <Disks/DiskLocal.h>
#include <Disks/IO/createReadBufferFromFileBase.h>
#include <IO/PackedFilesReader.h>
#include <IO/WriteBufferFromFile.h>
#include <Common/logger_useful.h>


namespace fs = std::filesystem;


namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

BackupReaderFile::BackupReaderFile(const std::filesystem::path & root_path_, const ReadSettings & read_settings_, const WriteSettings & write_settings_)
    : BackupReaderDefault(read_settings_, write_settings_, getLogger("BackupReaderFile"))
    , root_path(root_path_)
    , data_source_description(DiskLocal::getLocalDataSourceDescription(pathToGenericString(root_path)))
{
}

bool BackupReaderFile::fileExists(const String & file_name)
{
    return fs::exists(root_path / pathFromString(file_name));
}

UInt64 BackupReaderFile::getFileSize(const String & file_name)
{
    return fs::file_size(root_path / pathFromString(file_name));
}

std::unique_ptr<ReadBufferFromFileBase> BackupReaderFile::readFile(const String & file_name)
{
    return createReadBufferFromFileBase(pathToGenericString(root_path / pathFromString(file_name)), read_settings);
}

std::unique_ptr<ReadBufferFromFileBase> BackupReaderFile::readFileForPackedMember(const String & file_name)
{
    return createReadBufferFromFileBase(pathToGenericString(root_path / pathFromString(file_name)), PackedFilesReader::disableDirectIOAndMmap(read_settings));
}

void BackupReaderFile::copyFileToDisk(const String & path_in_backup, size_t file_size, bool encrypted_in_backup,
                                      DiskPtr destination_disk, const String & destination_path, WriteMode write_mode)
{
    /// std::filesystem::copy() can copy from the filesystem only, and can't do throttling or appending.
    bool has_throttling = static_cast<bool>(read_settings.local_throttler);
    if (!has_throttling && (write_mode == WriteMode::Rewrite))
    {
        auto destination_data_source_description = destination_disk->getDataSourceDescription();
        if (destination_data_source_description.sameKind(data_source_description)
            && (destination_data_source_description.is_encrypted == encrypted_in_backup))
        {
            /// Use more optimal way.
            LOG_TRACE(log, "Copying file {} to disk {} locally", path_in_backup, destination_disk->getName());

            auto write_blob_function = [abs_source_path = root_path / pathFromString(path_in_backup), file_size](
                const Strings & blob_path, WriteMode mode, const std::optional<ObjectAttributes> &, const ObjectStoragePtr &) -> size_t
            {
                /// For local disks the size of a blob path is expected to be 1.
                if (blob_path.size() != 1 || mode != WriteMode::Rewrite)
                    throw Exception(ErrorCodes::LOGICAL_ERROR,
                                    "Blob writing function called with unexpected blob_path.size={} or mode={}",
                                    blob_path.size(), mode);
                fs::copy(abs_source_path, pathFromString(blob_path.at(0)), fs::copy_options::overwrite_existing);
                return file_size;
            };

            destination_disk->writeFileUsingBlobWritingFunction(destination_path, write_mode, write_blob_function);
            return; /// copied!
        }
    }

    /// Fallback to copy through buffers.
    BackupReaderDefault::copyFileToDisk(path_in_backup, file_size, encrypted_in_backup, destination_disk, destination_path, write_mode);
}


BackupWriterFile::BackupWriterFile(
    const std::filesystem::path & root_path_,
    const std::filesystem::path & allowed_path_,
    const ReadSettings & read_settings_,
    const WriteSettings & write_settings_)
    : BackupWriterDefault(read_settings_, write_settings_, getLogger("BackupWriterFile"))
    , root_path(root_path_)
    , data_source_description(DiskLocal::getLocalDataSourceDescription(pathToGenericString(root_path)))
{
    /// The chain the backup may have to create, sampled before anything is written. `boundary` is the
    /// deepest ancestor that already exists, and also bounds the parent walk in `syncFileToDisk` to the
    /// configured area: fsyncing needs `O_DIRECTORY`, which writing a backup does not.
    auto allowed_path = fs::path{allowed_path_}.lexically_normal();

    /// `lexically_normal` keeps a trailing slash, which never compares equal to a file path's ancestors.
    if (!allowed_path.has_filename())
        allowed_path = allowed_path.parent_path();

    std::error_code ec;
    auto boundary = allowed_path;
    while (boundary.has_relative_path() && !fs::is_directory(boundary, ec))
        boundary = boundary.parent_path();

    std::lock_guard lock{dirs_to_sync_mutex};
    for (auto dir = allowed_path;; dir = dir.parent_path())
    {
        dirs_to_sync.emplace(dir);
        if (dir == boundary || !dir.has_relative_path())
            break;
    }

    /// Existence is not durability: a concurrent backup may have created any level above the boundary
    /// without fsyncing its parent, so every level up to the root is recorded, best-effort. The
    /// fixed-point test, not `has_relative_path`, because this walk does reach the root.
    if (boundary.has_relative_path())
    {
        for (auto dir = boundary.parent_path();; dir = dir.parent_path())
        {
            best_effort_dirs_to_sync.push_back(dir);
            if (dir.parent_path() == dir)
                break; /// reached the filesystem root
        }
    }
}

bool BackupWriterFile::fileExists(const String & file_name)
{
    return fs::exists(root_path / pathFromString(file_name));
}

UInt64 BackupWriterFile::getFileSize(const String & file_name)
{
    return fs::file_size(root_path / pathFromString(file_name));
}

std::unique_ptr<ReadBuffer> BackupWriterFile::readFile(const String & file_name, size_t expected_file_size)
{
    /// This reads back a file this process just wrote, so it must observe the filesystem
    /// rather than a read cache that may still hold the previous contents at the same path.
    auto settings = read_settings.adjustBufferSize(expected_file_size);
    settings.disableCaches();
    return createReadBufferFromFileBase(pathToGenericString(root_path / pathFromString(file_name)), settings);
}

std::unique_ptr<WriteBuffer> BackupWriterFile::writeFile(const String & file_name)
{
    auto file_path = root_path / pathFromString(file_name);
    fs::create_directories(file_path.parent_path());
    return std::make_unique<WriteBufferFromFile>(pathToGenericString(file_path), write_buffer_size, -1, write_settings.local_throttler);
}

std::unique_ptr<WriteBuffer> BackupWriterFile::writeFileIfNotExists(const String & file_name)
{
    auto file_path = root_path / pathFromString(file_name);
    fs::create_directories(file_path.parent_path());
    /// `O_EXCL` makes the creation atomic: the open either creates the file or fails with `EEXIST`,
    /// so this never replaces a file another backup has created.
    return std::make_unique<WriteBufferFromFile>(
        pathToGenericString(file_path), write_buffer_size, O_WRONLY | O_CREAT | O_EXCL, write_settings.local_throttler);
}

void BackupWriterFile::removeFile(const String & file_name)
{
    (void)fs::remove(root_path / pathFromString(file_name));
}

void BackupWriterFile::removeEmptyDirectories()
{
    if (root_path.empty())
        return;

    removeEmptyDirectoriesImpl(root_path);
}

void BackupWriterFile::removeEmptyRootDirectory()
{
    if (root_path.empty())
        return;
    const fs::path path = root_path.has_filename() ? root_path : root_path.parent_path();
    const auto status = fs::symlink_status(path);
    if (fs::is_directory(status) && fs::is_empty(path))
        (void)fs::remove(path);
}

bool BackupWriterFile::rootDirectoryExists()
{
    /// On an error the answer is yes: the directory is not taken for one the backup created.
    std::error_code ec;
    return root_path.empty() || fs::exists(root_path, ec) || ec;
}

void BackupWriterFile::removeEmptyDirectoriesImpl(const fs::path & current_dir)
{
    checkStackSize();

    if (!fs::is_directory(current_dir))
        return;

    if (fs::is_empty(current_dir))
    {
        (void)fs::remove(current_dir);
        return;
    }

    for (const auto & it : std::filesystem::directory_iterator{current_dir})
        removeEmptyDirectoriesImpl(it.path());

    if (fs::is_empty(current_dir))
        (void)fs::remove(current_dir);
}

bool BackupWriterFile::copyFileFromDiskNatively(
    const String & path_in_backup, DiskPtr src_disk, const String & src_path, bool copy_encrypted, UInt64 start_pos, UInt64 length)
{
    /// std::filesystem::copy() can copy from the filesystem only, and can't do throttling or copy a part of the file.
    bool has_throttling = static_cast<bool>(read_settings.local_throttler);
    if (!has_throttling)
    {
        auto source_data_source_description = src_disk->getDataSourceDescription();
        if (source_data_source_description.sameKind(data_source_description)
            && (source_data_source_description.is_encrypted == copy_encrypted))
        {
            /// std::filesystem::copy() can copy from a single file only.
            if (auto blob_path = src_disk->getBlobPath(src_path); blob_path.size() == 1)
            {
                auto abs_source_path = pathFromString(blob_path[0]);

                /// std::filesystem::copy() can copy a file as a whole only.
                if ((start_pos == 0) && (length == fs::file_size(abs_source_path)))
                {
                    /// Use more optimal way.
                    LOG_TRACE(log, "Copying file {} from disk {} locally", src_path, src_disk->getName());
                    auto abs_dest_path = root_path / pathFromString(path_in_backup);
                    fs::create_directories(abs_dest_path.parent_path());
                    fs::copy(abs_source_path, abs_dest_path, fs::copy_options::overwrite_existing);
                    return true;
                }
            }
        }
    }

    return false;
}

void BackupWriterFile::copyFile(const String & destination, const String & source, size_t /*size*/)
{
    LOG_TRACE(log, "Copying file inside backup from {} to {} ", source, destination);

    auto abs_source_path = root_path / pathFromString(source);
    auto abs_dest_path = root_path / pathFromString(destination);
    fs::create_directories(abs_dest_path.parent_path());
    fs::copy(abs_source_path, abs_dest_path, fs::copy_options::overwrite_existing);
}

void BackupWriterFile::syncFileToDisk(const String & file_name)
{
    auto file_path = (root_path / pathFromString(file_name)).lexically_normal();
    fsyncBackupFileContents(file_path);

    /// A file entry is durable only once its parent directory is fsynced, and the same holds for
    /// that directory's own entry, so record every ancestor of the file. The constructor recorded
    /// the backup area itself, which is what stops this walk (see there).
    std::lock_guard lock{dirs_to_sync_mutex};
    for (auto dir = file_path.parent_path(); dir.has_relative_path(); dir = dir.parent_path())
    {
        if (!dirs_to_sync.emplace(dir).second)
            break; /// this dir and all its ancestors are already recorded
    }
}

void BackupWriterFile::syncDirectoriesToDisk()
{
    std::set<fs::path> dirs;
    {
        std::lock_guard lock{dirs_to_sync_mutex};
        dirs = dirs_to_sync;
    }
    if (dirs.empty())
        return;

    /// Sync deepest-first: a child directory entry is durable only once its parent is fsynced.
    for (auto it = dirs.rbegin(); it != dirs.rend(); ++it)
        fsyncBackupDirectory(*it);

    /// The ancestors of the backup area, so that its own entry and every entry above it is persisted
    /// too. They are outside what the configuration asked ClickHouse to write in, so each is attempted
    /// independently: a failure at one level (typically a search-only directory that cannot be opened
    /// for fsync) is logged rather than failing an otherwise complete backup, and must not skip the
    /// levels above it, whose entries still matter.
    for (const auto & dir : best_effort_dirs_to_sync)
    {
        try
        {
            fsyncBackupDirectory(dir);
        }
        catch (...)
        {
            LOG_WARNING(
                log,
                "Could not fsync {}, which contains the backup area: {}",
                pathToString(dir),
                getCurrentExceptionMessage(/* with_stacktrace = */ false));
        }
    }
}

}
