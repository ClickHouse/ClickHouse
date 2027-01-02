#pragma once

#include <Backups/BackupStreamFormat.h>
#include <Backups/IBackup.h>
#include <Common/Logger_fwd.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/StringWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Interpreters/Context_fwd.h>

#include <atomic>
#include <mutex>
#include <optional>
#include <string_view>


namespace DB
{

class ReadBuffer;
class TemporaryDataOnDiskScope;
class TemporaryDataRawFile;

/// A backup that is read from one sequential stream, see `BackupStreamFormat.h`: the other side of `BackupStreamWriter`.
/// `ALTER TABLE ... FETCH PARTITION ... FROM remote(...)` restores from it what another server sends.
///
/// The stream cannot be rewound, and a file is somewhere in it only once:
/// - `listFiles` returns the names in the order of the stream. A reader that asks for the files in that order
///   (as the restore of a `MergeTree` table does when its tasks run one by one) gets each of them copied
///   straight from the stream to its destination.
/// - A file that is asked for while other files are before it in the stream waits for them: they are kept aside,
///   in memory if they are small, in the temporary data of the query otherwise, until they are asked for.
/// - `copyFileToDisk` gives a file away: the file cannot be read again after it.
///   `readFile` keeps the contents, so the definitions of the tables can be read more than once.
class BackupStreamReader : public IBackup
{
public:
    /// Reads the list of files from `in_`. The end of `in_` must be right after the end of the stream.
    BackupStreamReader(const String & backup_name_for_logging_, std::unique_ptr<ReadBuffer> in_, const ContextPtr & context_);
    ~BackupStreamReader() override;

    /// Reads the stream to its end and checks that it ended as it should: the stream is known to be complete only
    /// after that, or after its last file has been read. The files which nobody has asked for yet are kept aside,
    /// so they can still be read.
    void ensureComplete() const override;

    const String & getNameForLogging() const override { return backup_name_for_logging; }
    OpenMode getOpenMode() const override { return OpenMode::READ; }
    std::map<String, String> getEngineSettings() const override { return {}; }
    time_t getTimestamp() const override { return timestamp; }
    UUID getUUID() const override { return uuid; }
    const String & getBackupId() const override { return backup_id; }
    const String & getMetadataSHA256() const override;
    BackupPtr getBaseBackup() const override { return nullptr; }
    size_t getNumFiles() const override { return files.size(); }
    UInt64 getTotalSize() const override { return total_size; }
    size_t getNumEntries() const override { return num_files_with_contents; }
    UInt64 getSizeOfEntries() const override { return total_size; }
    UInt64 getUncompressedSize() const override { return total_size; }
    UInt64 getCompressedSize() const override { return total_size; }
    size_t getNumReadFiles() const override { return num_read_files; }
    UInt64 getNumReadBytes() const override { return num_read_bytes; }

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
    bool supportsWritingInMultipleThreads() const override { return false; }
    void finalizeWriting() override;
    bool setIsCorrupted() noexcept override { return false; }
    bool tryRemoveAllFiles() noexcept override { return false; }
    bool tryRemoveLockFileIfNothingWritten() noexcept override { return false; }

private:
    /// Where the contents of a file are now.
    enum class Location : uint8_t
    {
        NOT_RECEIVED, /// Still in the stream. A file which is empty stays here.
        IN_MEMORY,
        IN_TEMPORARY_FILE,
        GIVEN_AWAY, /// Copied to its destination or skipped: not available anymore.
    };

    struct FileState
    {
        Location location = Location::NOT_RECEIVED;
        StringWithMemoryTracking contents;
        std::shared_ptr<const TemporaryDataRawFile> temporary_file;
    };

    /// Returns the position of the file in `files`. Throws `BACKUP_ENTRY_NOT_FOUND` if there is no such file.
    size_t getFileIndex(const String & file_name) const;
    size_t getFileIndex(const SizeAndChecksum & size_and_checksum) const;

    /// Reads the name which precedes the contents of the next file in the stream, unless it has been read already.
    void readNameOfNextFile() const TSA_REQUIRES(mutex);

    /// Reads the stream up to the contents of the file `index`, keeping aside the files which are before it.
    void readUntilFile(size_t index) const TSA_REQUIRES(mutex);

    /// Keeps aside the file whose contents are next in the stream.
    void keepNextFileAside() const TSA_REQUIRES(mutex);

    /// To be called when the contents of the next file have been read from the stream.
    void onNextFileRead() const TSA_REQUIRES(mutex);

    size_t copyFileToDiskImpl(size_t index, DiskPtr destination_disk, const String & destination_path, WriteMode write_mode, bool sync) const;

    void checkStreamIsUsable() const TSA_REQUIRES(mutex);

    [[noreturn]] void throwOpenedForReading() const;

    const String backup_name_for_logging;
    const ContextPtr context;
    const LoggerPtr log;

    /// Set by the constructor from the header of the stream, and not changed after it.
    UUID uuid;
    String backup_id;
    time_t timestamp = 0;
    /// What is made of the list of the files and of their contents is in the containers that refuse to grow beyond
    /// the memory limit of the query: the other server decides how much it sends.
    VectorWithMemoryTracking<BackupStreamFormat::File> files; /// In the order of the header.
    /// Ordered alphabetically, see `listFiles`. The names are the ones in `files`.
    MapWithMemoryTracking<std::string_view, size_t> index_by_name;
    MapWithMemoryTracking<SizeAndChecksum, size_t> index_by_size_and_checksum; /// The first of the files with such contents.
    UInt64 total_size = 0;
    size_t num_files_with_contents = 0;

    /// Where files which are not small are kept aside. Null if the server has no place for temporary data.
    std::shared_ptr<TemporaryDataOnDiskScope> temporary_data;

    mutable std::mutex mutex;
    mutable std::unique_ptr<ReadBuffer> in TSA_GUARDED_BY(mutex);
    mutable VectorWithMemoryTracking<FileState> states TSA_GUARDED_BY(mutex);
    /// The file whose name has been read from the stream, and whose contents have not.
    mutable std::optional<size_t> next_file_in_stream TSA_GUARDED_BY(mutex);
    mutable size_t num_files_left_in_stream TSA_GUARDED_BY(mutex) = 0;
    mutable bool stream_ended TSA_GUARDED_BY(mutex) = false;
    /// A read of the stream has failed in the middle, so the position in it is unknown.
    mutable bool stream_failed TSA_GUARDED_BY(mutex) = false;
    /// How much of the stream was kept in memory or in temporary files: the files read with `readFile`,
    /// and the files that were asked for not in the order of the stream.
    mutable size_t num_files_kept_aside TSA_GUARDED_BY(mutex) = 0;
    mutable UInt64 size_of_files_kept_aside TSA_GUARDED_BY(mutex) = 0;

    mutable std::atomic<size_t> num_read_files = 0;
    mutable std::atomic<UInt64> num_read_bytes = 0;
};

}
