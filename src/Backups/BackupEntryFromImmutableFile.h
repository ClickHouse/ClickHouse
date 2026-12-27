#pragma once

#include <Backups/BackupEntryWithChecksumCalculation.h>
#include <base/defines.h>
#include <mutex>


namespace DB
{
class IDisk;
using DiskPtr = std::shared_ptr<IDisk>;

/// Represents a file prepared to be included in a backup, assuming that until this backup entry is destroyed the file won't be changed.
class BackupEntryFromImmutableFile : public BackupEntryWithChecksumCalculation
{
public:
    /// What the entries of the files in one directory share, so that each entry keeps only the name of its file:
    /// a backup has an entry for every file of every part, and all of them are alive at once.
    struct Directory
    {
        Directory(
            DiskPtr disk_, String path_, bool copy_encrypted_, bool allow_checksum_from_remote_path_, std::shared_ptr<const void> holder_);

        const DiskPtr disk;
        /// Empty if the names of the files are their paths on the disk.
        const String path;
        const bool copy_encrypted;
        const bool allow_checksum_from_remote_path;
        /// Keeps the files on the disk for as long as an entry of them exists.
        const std::shared_ptr<const void> holder;
    };

    /// The constructor is allowed to not set `file_size_` or `checksum_`, in that case it will be calculated from the data.
    BackupEntryFromImmutableFile(
        std::shared_ptr<const Directory> directory_,
        String file_name_,
        const std::optional<UInt64> & file_size_ = {},
        const std::optional<UInt128> & checksum_ = {});

    ~BackupEntryFromImmutableFile() override;

    std::unique_ptr<SeekableReadBuffer> getReadBuffer(const ReadSettings & read_settings) const override;
    UInt64 getSize() const override;

    /// Asked from the disk rather than kept in the entry: a backup has one entry per file of every part, so for a
    /// large table the copies hold hundreds of megabytes describing the same few disks.
    DataSourceDescription getDataSourceDescription() const override;
    bool isEncryptedByDisk() const override { return directory->copy_encrypted; }
    bool isFromFile() const override { return true; }
    bool isFromImmutableFile() const override { return true; }
    DiskPtr getDisk() const override { return directory->disk; }
    String getFilePath() const override;

protected:
    std::optional<UInt128> getPrecalculatedChecksum() const override { return passed_checksum; }
    bool isPartialChecksumAllowed() const override { return false; }
    bool isChecksumFromRemotePathAllowed() const override { return directory->allow_checksum_from_remote_path; }

private:
    UInt64 calculateSize() const;

    const std::shared_ptr<const Directory> directory;
    const String file_name;
    const std::optional<UInt64> passed_file_size;
    const std::optional<UInt128> passed_checksum;
    mutable std::optional<UInt64> calculated_size TSA_GUARDED_BY(mutex);
};

}
