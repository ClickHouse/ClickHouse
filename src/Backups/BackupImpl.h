#pragma once

#include "config.h"
#include <Backups/BackupFactory.h>
#include <Backups/IBackup.h>
#include <Backups/IBackupCoordination.h>
#include <Backups/BackupInfo.h>
#include <Common/Logger_fwd.h>
#include <Common/SharedMutex.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/callOnce.h>
#include <atomic>
#include <map>
#include <memory>
#include <mutex>


namespace DB
{
class IBackupCoordination;
class IBackupReader;
class IBackupWriter;
class SeekableReadBuffer;
class IArchiveReader;
class IArchiveWriter;
class TemporaryDataRawFile;
class TemporaryDataOnDiskScope;
#if CLICKHOUSE_CLOUD && USE_SSL
class BackupEncryptionSidecar;
#endif

/// Implementation of IBackup.
/// Along with passed files it also stores backup metadata - a single file named ".backup" in XML format
/// which contains a list of all files in the backup with their sizes and checksums and information
/// whether the base backup should be used for each entry.
class BackupImpl : public IBackup
{
#if CLICKHOUSE_CLOUD
    /// Reopens a destination this backup already owns, which needs the writer, the lock file and the
    /// helpers below that claim and release it.
    friend class BackupResumer;
#endif
#if CLICKHOUSE_CLOUD && USE_SSL
    /// Owns `encryption_config.json` in the destination, which needs the writer, the reader and the
    /// archive name.
    friend class BackupEncryptionSidecar;
#endif

public:
    struct ArchiveParams
    {
        String archive_name;
        String password;
        String compression_method;
        int compression_level = 0;
        size_t max_volume_size = 0;
        size_t adaptive_buffer_max_size = 8 * DBMS_DEFAULT_BUFFER_SIZE;
    };

    using SnapshotReaderCreator = std::function<std::shared_ptr<IBackupReader>(const String &, const String &)>;

    /// RESTORE
    BackupImpl(
        BackupFactory::CreateParams params_,
        const ArchiveParams & archive_params_,
        std::shared_ptr<IBackupReader> reader_,
        SnapshotReaderCreator lightweight_snapshot_reader_creator_ = {});

    /// BACKUP
    BackupImpl(
        BackupFactory::CreateParams params_,
        const ArchiveParams & archive_params_,
        std::shared_ptr<IBackupWriter> writer_);

    /// UNLOCK
    BackupImpl(
        const BackupInfo & backup_info_,
        const ArchiveParams & archive_params_,
        std::shared_ptr<IBackupReader> reader_);

    ~BackupImpl() override;

    const String & getNameForLogging() const override { return backup_name_for_logging; }
    OpenMode getOpenMode() const override { return open_mode; }
    std::map<String, String> getEngineSettings() const override;
    time_t getTimestamp() const override { return timestamp; }
    UUID getUUID() const override { return *uuid; }
    const String & getBackupId() const override { return backup_id; }
    const String & getMetadataSHA256() const override { return metadata_sha256; }
    BackupPtr getBaseBackup() const override;
    size_t getNumFiles() const override;
    UInt64 getTotalSize() const override;
    size_t getNumEntries() const override;
    UInt64 getSizeOfEntries() const override;
    UInt64 getUncompressedSize() const override;
    UInt64 getCompressedSize() const override;
    size_t getNumReadFiles() const override;
    UInt64 getNumReadBytes() const override;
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
    size_t copyFileToDisk(
        const String & file_name, DiskPtr destination_disk, const String & destination_path, WriteMode write_mode, bool sync,
        const CopyFileToDiskWrapper & wrapper) const override;
    size_t copyFileToDisk(
        const SizeAndChecksum & size_and_checksum, DiskPtr destination_disk, const String & destination_path, WriteMode write_mode,
        bool sync, const CopyFileToDiskWrapper & wrapper) const override;
    void writeFile(const BackupFileInfo & info, BackupEntryPtr entry) override;
    void writeFilePack(size_t pack_id, const PackMembers & members) override;
#if CLICKHOUSE_CLOUD && USE_SSL
    /// See `getBackupEncryptionKeyInfos`, which is how the rest of the code reaches it.
    BackupEncryptionSidecar & getEncryptionSidecar() const { return *encryption_sidecar; }
#endif
    bool supportsWritingInMultipleThreads() const override { return !isArchive(); }
    void finalizeWriting() override;
    bool setIsCorrupted() noexcept override;
    bool tryRemoveAllFiles() noexcept override;
    bool tryRemoveLockFileIfNothingWritten() noexcept override;
    void setOriginalEndpointAndNamespaceIfEmpty(const String & endpoint_, const String & namespace_) noexcept override;

private:
    void open();
    void close();

    void openArchive();
    void closeArchive(bool finalize);

    /// Writes the file ".backup" containing backup's metadata.
    void writeBackupMetadata() TSA_REQUIRES(mutex);
#if CLICKHOUSE_CLOUD
    /// Reached only while continuing an interrupted backup, whose manifest is already published.
    void recalculateMetadataCounters() TSA_REQUIRES(mutex);
#endif
    void readBackupMetadata() TSA_REQUIRES(mutex);

#if CLICKHOUSE_CLOUD
    size_t copyFileToDiskByObjectKey(const String & object_key, DiskPtr destination_disk, const String & destination_path, WriteMode write_mode) const;
#endif

    String getObjectKey(const String & file_name) const;
    std::unique_ptr<ReadBufferFromFileBase> readFileByObjectKey(const BackupFileInfo & info) const;

    /// Copies a lightweight-snapshot (object-key) entry to the destination through a live write buffer
    /// and fsyncs it (the optimized object-key copy exposes no buffer to fsync). Reached only in the
    /// cloud build, where object keys are present; defined unconditionally so it is type-checked everywhere.
    size_t copyObjectKeyEntryToDiskSynced(
        const String & object_key, DiskPtr destination_disk, const String & destination_path, WriteMode write_mode,
        const CopyFileToDiskWrapper & wrapper) const;

    /// Returns the base backup or null if there is no base backup.
    std::shared_ptr<const IBackup> getBaseBackupUnlocked() const TSA_REQUIRES(mutex);

    /// Returns the size and checksum of a file by its name without a leading slash, or null if there is no such file.
    const SizeAndChecksum * findFileUnlocked(const String & file_name) const TSA_REQUIRES_SHARED(mutex);

    /// Checks that a new backup doesn't exist yet.
    void checkBackupDoesntExist() const;

    /// Lock file named ".lock" and containing the UUID of a backup is used to own the place where we're writing the backup.
    /// Thus it will not be allowed to put any other backup to the same place (even if the BACKUP command is executed on a different node).
    void createLockFile();
    bool checkLockFile(bool throw_if_failed) const;
    /// Both return true only when the destination no longer holds this backup's lock file.
    bool removeLockFile();
    bool tryRemoveOwnLockFile() noexcept;

    /// Calculates and sets `compressed_size`.
    void setCompressedSize();

    /// Throws if the destination is case-insensitive and two data files of the backup differ only in case.
    void checkDataFileNamesDoNotCollideIgnoringCase();

    std::unique_ptr<ReadBufferFromFileBase>
    readFileImpl(const String & file_name, const SizeAndChecksum & size_and_checksum, bool read_encrypted) const;

    /// Where a packed data file's bytes are inside its pack object.
    struct MemberLocation
    {
        size_t pack_id = 0;
        UInt64 offset = 0;
        UInt64 size = 0;
    };

    /// A pack object downloaded whole on its first read, kept until its last expected read.
    struct PackDownload
    {
        UInt64 size = 0; /// Of the pack object, set when the pack indexes are loaded.
        std::mutex mutex;
        std::shared_ptr<const TemporaryDataRawFile> file TSA_GUARDED_BY(mutex); /// Null until a download succeeds.
        bool failed TSA_GUARDED_BY(mutex) = false; /// The pack didn't fit the temporary data: its members are read from the backup.
        size_t reads_left TSA_GUARDED_BY(mutex) = 0; /// Reads expected before `file` is released.
        bool released TSA_GUARDED_BY(mutex) = false; /// `file` was released: later reads go to the backup.
    };

    /// Pack objects of a packed backup. Empty for other layouts.
    struct Packs
    {
        /// data_file_name -> its location inside a pack. Built once at restore start (see loadPackIndexes).
        UnorderedMapWithMemoryTracking<String, MemberLocation> member_locations;
        /// Number of pack objects: from the manifest on read, counted as they are written on write.
        size_t count = 0;
    };

    /// Not guarded by `mutex`: set up at open, before the backup is shared, and never resized after, so a slot is
    /// reached without `mutex` and locks itself.
    struct PackDownloads
    {
        /// A scope in the query's temporary data, where the downloads are kept so that its limits apply. Null if nothing is downloaded.
        std::shared_ptr<TemporaryDataOnDiskScope> temporary_data;
        /// By pack id; empty unless restoring a packed backup from object storage with downloads on.
        mutable VectorWithMemoryTracking<PackDownload> slots;
    };

    /// Reads each pack's front index (packs_0000 .. packs_{packs.count-1}), checks that every member fits in its pack,
    /// and fills `packs.member_locations`.
    void loadPackIndexes() TSA_REQUIRES(mutex);
    /// Fails closed unless the pack indexes and the manifest agree on which data files are packed and on each
    /// member's size.
    void checkPacksMatchManifest(const UnorderedSetWithMemoryTracking<String> & declared_packed_files) const TSA_REQUIRES(mutex);
    /// `pack_download` is the member's pack slot in `pack_downloads.slots`, or null to read the member from the backup directly.
    std::unique_ptr<ReadBufferFromFileBase> readPackedMember(const MemberLocation & member, PackDownload * pack_download) const;
    /// Null if the pack doesn't fit the temporary data limit or the free space.
    std::unique_ptr<TemporaryDataRawFile> downloadPack(const String & pack_object, PackDownload & pack_download) const
        TSA_REQUIRES(pack_download.mutex);

    /// How the backup's objects are laid out, set at construction. Packed is set only on write, from the setting;
    /// a read finds packed members via `packs.member_locations`.
    enum class BackupLayout : uint8_t
    {
        PerFile, /// One object per backed-up file.
        Archive,
        Packed,
    };

    bool isArchive() const { return layout == BackupLayout::Archive; }
    bool isPacked() const { return layout == BackupLayout::Packed; }

    const BackupFactory::CreateParams params;
    BackupInfo backup_info;
    const String backup_name_for_logging;
    const BackupLayout layout;
    const ArchiveParams archive_params;
    const OpenMode open_mode;
    /// Used to write data to destinated object storage.
    std::shared_ptr<IBackupWriter> writer;
    /// Used to read data from backup files.
    std::shared_ptr<IBackupReader> reader;
    /// Only used for lightweight backup, we read data from original object storage so the endpoint may be different from the backup files.
    std::shared_ptr<IBackupReader> lightweight_snapshot_reader;
    SnapshotReaderCreator lightweight_snapshot_reader_creator;
    String original_endpoint; /// endpoint of source disk, we need to write it to metafile to restore a snapshot.
    String original_namespace; /// namespace of source disk, we need to write it to metafile to restore a snapshot.

    std::shared_ptr<IBackupCoordination> coordination;

    /// Shared: the file maps it guards are filled in `open` and only read afterwards, so lookups take it shared.
    /// Code that takes it after `open` to write takes it exclusively, as in `getBaseBackup`, `writeFilePack`,
    /// `finalizeWriting`, `setIsCorrupted` and `close`.
    mutable SharedMutex mutex;

    using SizeAndChecksum = std::pair<UInt64, UInt128>;
    std::map<String /* file_name */, SizeAndChecksum> file_names TSA_GUARDED_BY(mutex); /// Should be ordered alphabetically, see listFiles(). For empty files we assume checksum = 0.
    std::map<SizeAndChecksum, BackupFileInfo> file_infos TSA_GUARDED_BY(mutex); /// Information about files. Without empty files.
    /// Instead of `file_infos` when the backup is opened only for lookups (`CreateParams::for_file_lookups_only`): the sizes
    /// and checksums of its files, sorted and without duplicates. Without empty files.
    std::vector<SizeAndChecksum> sizes_and_checksums TSA_GUARDED_BY(mutex);
    /// Instead of `file_names` when the backup is opened only for lookups: the size and checksum of each file by the
    /// 128-bit hash of its name, sorted by the hash. A backup being written only asks its base about a file with the
    /// same name and takes data from the base only if the checksums match, so the names themselves aren't kept:
    /// a collision of the hashes of two names never makes a wrong backup, at worst a file that grew is stored whole.
    VectorWithMemoryTracking<std::pair<UInt128 /* hash of file_name */, SizeAndChecksum>> sizes_and_checksums_by_name_hash TSA_GUARDED_BY(mutex);
    Packs packs TSA_GUARDED_BY(mutex);
    PackDownloads pack_downloads;
    /// object_key -> file name, only used by lightweight snapshot
    std::unordered_map<String, String> file_object_keys TSA_GUARDED_BY(mutex);
    std::unordered_map<String, BackupFileInfo> lightweight_snapshot_file_infos TSA_GUARDED_BY(mutex);

    std::optional<UUID> uuid;
    String backup_id; /// Set from params on write, from the manifest on read; empty for legacy backups without the field.
    String metadata_sha256; /// Set on read.
    time_t timestamp = 0;
    /// Not guarded by `mutex`: independent counters, each read on its own by a reporting getter, so
    /// nothing is gained by bumping them under the lock. `writeFile` runs once per file in the backup
    /// thread pool and would otherwise take `mutex` exclusively twice per file for nothing else, which
    /// a shared `mutex` makes more expensive than a plain one: `SharedMutex::unlock` wakes every waiter,
    /// so writers that find it taken wake up only to queue again.
    std::atomic<size_t> num_files = 0;
    std::atomic<UInt64> total_size = 0;
    std::atomic<size_t> num_entries = 0;
    std::atomic<UInt64> size_of_entries = 0;
    std::atomic<UInt64> uncompressed_size = 0;
    std::atomic<UInt64> compressed_size = 0;
    /// Progress totals for `system.backups` and `system.backup_log`. Atomic rather than guarded by `mutex`:
    /// they are independent counters read only for reporting, so bumping them doesn't need the lock.
    mutable std::atomic<size_t> num_read_files = 0;
    mutable std::atomic<UInt64> num_read_bytes = 0;
    int version{};
    mutable std::optional<BackupInfo> base_backup_info TSA_GUARDED_BY(mutex);
    mutable std::shared_ptr<const IBackup> base_backup TSA_GUARDED_BY(mutex);
    mutable std::optional<UUID> base_backup_uuid TSA_GUARDED_BY(mutex);
    /// Whether metadata has a marker to copy `S3` credentials from this backup locator to the base backup locator.
    bool base_backup_copy_s3_credentials_from_backup = false;
    std::shared_ptr<IArchiveReader> archive_reader;
    std::shared_ptr<IArchiveWriter> archive_writer;
    String lock_file_name;
#if CLICKHOUSE_CLOUD && USE_SSL
    /// `encryption_config.json` next to the backup, if this one holds files of KMS-encrypted disks.
    /// It keeps the keys and its own size, which the sizes reported here include.
    std::unique_ptr<BackupEncryptionSidecar> encryption_sidecar;
#endif
    String lock_file_contents;
    std::atomic<bool> lock_file_before_first_file_checked = false;
    OnceFlag data_file_names_check_once;

    bool writing_finalized = false;
    bool started_writing_metadata = false;
    bool corrupted = false;
    /// Outcome of the one own-lock cleanup a failed `open` performs; see `tryRemoveOwnLockFile`.
    std::optional<bool> own_lock_cleanup_result;
    /// Whether this `open` wrote the destination lock, which is what makes it ours to take back. After a
    /// failed lock write it is set only on a backend that creates the lock exclusively: elsewhere the
    /// matching contents `removeLockFile` relies on may sit in a lock this attempt wrote over.
    bool created_own_lock_file = false;
    /// `createLockFile` has created the lock file exclusively, or read it back and found this attempt's own
    /// contents in it, so there is nothing for an immediate re-check to add.
    bool lock_file_verified_on_create = false;
    const LoggerPtr log;
};

}
