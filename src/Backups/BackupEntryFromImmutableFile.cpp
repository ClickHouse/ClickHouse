#include <Backups/BackupEntryFromImmutableFile.h>
#include <IO/ReadBufferFromFileBase.h>
#include <Disks/IDisk.h>
#include <base/pathToString.h>


namespace DB
{

BackupEntryFromImmutableFile::Directory::Directory(
    DiskPtr disk_, String path_, bool copy_encrypted_, bool allow_checksum_from_remote_path_, std::shared_ptr<const void> holder_)
    : disk(std::move(disk_))
    , path(std::move(path_))
    , copy_encrypted(copy_encrypted_ && disk->getDataSourceDescription().is_encrypted)
    , allow_checksum_from_remote_path(allow_checksum_from_remote_path_)
    , holder(std::move(holder_))
{
}

BackupEntryFromImmutableFile::BackupEntryFromImmutableFile(
    std::shared_ptr<const Directory> directory_,
    String file_name_,
    const std::optional<UInt64> & file_size_,
    const std::optional<UInt128> & checksum_)
    : directory(std::move(directory_))
    , file_name(std::move(file_name_))
    , passed_file_size(file_size_)
    , passed_checksum(checksum_)
{
}

BackupEntryFromImmutableFile::~BackupEntryFromImmutableFile() = default;

String BackupEntryFromImmutableFile::getFilePath() const
{
    return pathToGenericString(pathFromString(directory->path) / pathFromString(file_name));
}

DataSourceDescription BackupEntryFromImmutableFile::getDataSourceDescription() const
{
    return directory->disk->getDataSourceDescription();
}

std::unique_ptr<SeekableReadBuffer> BackupEntryFromImmutableFile::getReadBuffer(const ReadSettings & read_settings) const
{
    const auto & disk = directory->disk;
    if (directory->copy_encrypted)
        return disk->readEncryptedFile(getFilePath(), read_settings);
    return disk->readFile(getFilePath(), read_settings);
}

UInt64 BackupEntryFromImmutableFile::getSize() const
{
    {
        std::lock_guard lock{mutex};
        if (calculated_size)
            return *calculated_size;
    }

    UInt64 size = calculateSize();

    {
        std::lock_guard lock{mutex};
        calculated_size = size;
    }

    return size;
}

UInt64 BackupEntryFromImmutableFile::calculateSize() const
{
    const auto & disk = directory->disk;
    if (directory->copy_encrypted)
        return passed_file_size ? disk->getEncryptedFileSize(*passed_file_size) : disk->getEncryptedFileSize(getFilePath());

    if (passed_file_size)
        return *passed_file_size;

    return disk->getFileSize(getFilePath());
}

}
