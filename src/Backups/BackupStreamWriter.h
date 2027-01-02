#pragma once

#include <Backups/BackupFactory.h>
#include <Backups/IBackup.h>
#include <Common/Logger_fwd.h>

#include <atomic>
#include <mutex>


namespace DB
{

class IBackupCoordination;
class WriteBuffer;

/// A backup that is not stored anywhere: it is written to a buffer as one sequential stream, see `BackupStreamFormat.h`.
/// `BACKUP ... TO Client` uses it to send a backup through the connection of the query.
///
/// The list of files goes first in the stream, so the first file can be written only after the files of the backup
/// have been collected, which is how `BackupsWorker` works. The files are then written one by one.
class BackupStreamWriter : public IBackup
{
public:
    /// `out_` is finalized when the backup is finalized, and canceled if the backup fails.
    BackupStreamWriter(const BackupFactory::CreateParams & params_, std::unique_ptr<WriteBuffer> out_);
    ~BackupStreamWriter() override;

    const String & getNameForLogging() const override { return backup_name_for_logging; }
    OpenMode getOpenMode() const override { return OpenMode::WRITE; }
    std::map<String, String> getEngineSettings() const override { return {}; }
    time_t getTimestamp() const override { return timestamp; }
    UUID getUUID() const override { return uuid; }
    const String & getBackupId() const override { return backup_id; }
    const String & getMetadataSHA256() const override;
    BackupPtr getBaseBackup() const override { return nullptr; }
    size_t getNumFiles() const override { return num_files; }
    UInt64 getTotalSize() const override { return total_size; }
    size_t getNumEntries() const override { return num_entries; }
    UInt64 getSizeOfEntries() const override { return size_of_entries; }
    UInt64 getUncompressedSize() const override { return size_of_entries; }
    UInt64 getCompressedSize() const override { return size_of_entries; }
    size_t getNumReadFiles() const override { return 0; }
    UInt64 getNumReadBytes() const override { return 0; }

    bool directoryExists(const String & directory) const override;
    Strings listFiles(const String & directory, bool recursive) const override;
    bool hasFiles(const String & directory) const override;
    bool fileExists(const String & file_name) const override;
    bool fileExists(const SizeAndChecksum & size_and_checksum) const override;
    UInt64 getFileSize(const String & file_name) const override;
    UInt128 getFileChecksum(const String & file_name) const override;
    SizeAndChecksum getFileSizeAndChecksum(const String & file_name) const override;
    std::unique_ptr<ReadBufferFromFileBase> readFile(const String & file_name) const override;
    std::unique_ptr<ReadBufferFromFileBase> readFile(const String & file_name, const SizeAndChecksum & size_and_checksum) const override;
    size_t copyFileToDisk(const String & file_name, DiskPtr destination_disk, const String & destination_path, WriteMode write_mode, bool sync) const override;
    size_t copyFileToDisk(const SizeAndChecksum & size_and_checksum, DiskPtr destination_disk, const String & destination_path, WriteMode write_mode, bool sync) const override;

    void writeFile(const BackupFileInfo & info, BackupEntryPtr entry) override;
    void writeFilePack(size_t pack_id, const PackMembers & members) override;
    void setOriginalEndpointAndNamespaceIfEmpty(const String &, const String &) noexcept override {}

    /// The files follow each other in the stream.
    bool supportsWritingInMultipleThreads() const override { return false; }

    void finalizeWriting() override;
    bool setIsCorrupted() noexcept override;

    /// Nothing is stored, so there is nothing to remove.
    bool tryRemoveAllFiles() noexcept override { return true; }
    bool tryRemoveLockFileIfNothingWritten() noexcept override { return true; }

private:
    /// The header lists the files which `coordination` has, so it is written when the first of them is.
    void writeHeaderIfNeeded() TSA_REQUIRES(mutex);

    [[noreturn]] void throwOpenedForWriting() const;

    const String backup_name_for_logging;
    const UUID uuid;
    const String backup_id;
    const time_t timestamp;
    const std::shared_ptr<IBackupCoordination> coordination;
    const ReadSettings read_settings;
    const LoggerPtr log;

    std::mutex mutex;
    std::unique_ptr<WriteBuffer> out TSA_GUARDED_BY(mutex);
    bool header_written TSA_GUARDED_BY(mutex) = false;
    /// The files which are not empty: listed in the header, and written after it.
    size_t num_files_with_contents_listed TSA_GUARDED_BY(mutex) = 0;
    size_t num_files_with_contents_written TSA_GUARDED_BY(mutex) = 0;
    bool finalized TSA_GUARDED_BY(mutex) = false;
    bool corrupted TSA_GUARDED_BY(mutex) = false;

    /// Read by `BackupsWorker` to report the progress while the files are written.
    std::atomic<size_t> num_files = 0;
    std::atomic<UInt64> total_size = 0;
    std::atomic<size_t> num_entries = 0;
    std::atomic<UInt64> size_of_entries = 0;
};

}
