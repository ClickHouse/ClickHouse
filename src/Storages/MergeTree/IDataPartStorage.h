#pragma once
#include <Core/NamesAndTypes.h>
#include <Disks/WriteMode.h>
#include <IO/ReadBufferFromFileBase.h>
#include <IO/WriteBufferFromFileBase.h>
#include <IO/WriteSettings.h>
#include <Storages/MergeTree/MergeTreeDataPartChecksum.h>
#include <Storages/MergeTree/MergeTreeDataPartType.h>
#include <base/types.h>
#include <Common/TransactionID.h>

#include <memory>
#include <optional>

#include <boost/core/noncopyable.hpp>
#include <Poco/Timestamp.h>

namespace DB
{
struct ReadSettings;
class ReadBufferFromFileBase;
class ReadPipeline;
class WriteBufferFromFileBase;

struct IDiskTransaction;
using DiskTransactionPtr = std::shared_ptr<IDiskTransaction>;

struct CanRemoveDescription
{
    bool can_remove_anything;
    NameSet files_not_to_remove;
};

using CanRemoveCallback = std::function<CanRemoveDescription()>;

class IDataPartStorageIterator
{
public:
    /// Iterate to the next file.
    virtual void next() = 0;

    /// Return `true` if the iterator points to a valid element.
    [[nodiscard]] virtual bool isValid() const = 0;

    /// Return `true` if the iterator points to a file.
    [[nodiscard]] virtual bool isFile() const = 0;

    /// Name of the file that the iterator currently points to.
    [[nodiscard]] virtual std::string name() const = 0;

    /// Path of the file that the iterator currently points to.
    [[nodiscard]] virtual std::string path() const = 0;

    virtual ~IDataPartStorageIterator() = default;
};

using DataPartStorageIteratorPtr = std::unique_ptr<IDataPartStorageIterator>;

struct MergeTreeDataPartChecksums;

class IReservation;
using ReservationPtr = std::unique_ptr<IReservation>;

class IDisk;
using DiskPtr = std::shared_ptr<IDisk>;

class ISyncGuard;
using SyncGuardPtr = std::unique_ptr<ISyncGuard>;

class MergeTreeTransaction;
using MergeTreeTransactionPtr = std::shared_ptr<MergeTreeTransaction>;

class IBackupEntry;
using BackupEntryPtr = std::shared_ptr<const IBackupEntry>;
using BackupEntries = std::vector<std::pair<String, BackupEntryPtr>>;
struct BackupSettings;

struct WriteSettings;

class TemporaryFileOnDisk;

class TemporaryDataOnDiskScope;
using TemporaryDataOnDiskScopePtr = std::shared_ptr<TemporaryDataOnDiskScope>;


struct HardlinkedFiles
{
    /// Shared table uuid where hardlinks live
    std::string source_table_shared_id;
    /// Hardlinked from part
    std::string source_part_name;
    /// Hardlinked files list
    NameSet hardlinks_from_source_part;
};

/// This is an abstraction of storage for data part files.
/// Ideally, it is assumed to contain read-only methods from IDisk.
/// It is not fulfilled now, but let's try our best.
class IDataPartStorage : public boost::noncopyable
{
public:
    virtual ~IDataPartStorage() = default;

    [[nodiscard]] virtual MergeTreeDataPartStorageType getType() const = 0;

    /// Methods to get path components of a data part.
    [[nodiscard]] virtual std::string getFullPath() const = 0;         /// '/var/lib/clickhouse/data/database/table/moving/all_1_5_1'
    [[nodiscard]] virtual std::string getRelativePath() const = 0;     ///                          'database/table/moving/all_1_5_1'
    [[nodiscard]] virtual std::string getPartDirectory() const = 0;    ///                                                'all_1_5_1'
    [[nodiscard]] virtual std::string getFullRootPath() const = 0;     /// '/var/lib/clickhouse/data/database/table/moving'
    [[nodiscard]] virtual std::string getParentDirectory() const = 0;  ///                                                '' (or 'detached' for 'detached/all_1_5_1')
    /// Can add it if needed                             ///                          'database/table/moving'
    /// virtual std::string getRelativeRootPath() const = 0;

    /// Get a storage for projection.
    virtual std::shared_ptr<IDataPartStorage> getProjection(const std::string & name, bool use_parent_transaction = true) = 0; // NOLINT

    virtual std::shared_ptr<IDataPartStorage> getProjectionNoInitialize(const std::string & name, bool use_parent_transaction = true) // NOLINT
    {
        return getProjection(name, use_parent_transaction);
    }

    [[nodiscard]] virtual std::shared_ptr<const IDataPartStorage> getProjection(const std::string & name) const = 0;

    /// Part directory exists.
    [[nodiscard]] virtual bool exists() const = 0;

    /// File inside part directory exists. Specified path is relative to the part path.
    [[nodiscard]] virtual bool existsFile(const std::string & name) const = 0;
    [[nodiscard]] virtual bool existsDirectory(const std::string & name) const = 0;

    /// Modification time for part directory.
    [[nodiscard]] virtual Poco::Timestamp getLastModified() const = 0;

    /// Iterate part directory. Iteration in subdirectory is not needed yet.
    [[nodiscard]] virtual DataPartStorageIteratorPtr iterate() const = 0;

    /// Get metadata for a file inside path dir.
    [[nodiscard]] virtual Poco::Timestamp getFileLastModified(const std::string & file_name) const = 0;
    [[nodiscard]] virtual size_t getFileSize(const std::string & file_name) const = 0;
    /// Uncompressed size of a packed skip-index substream from the archive index, or nullopt if
    /// unknown (non-packed file, or v0 archive). Callers fall back to the compressed size.
    [[nodiscard]] virtual std::optional<UInt64> getPackedFileUncompressedSize(const std::string & /*file_name*/) const { return {}; }
    [[nodiscard]] virtual UInt32 getRefCount(const std::string & file_name) const = 0;

    /// Get path on remote filesystem from file name on local filesystem.
    [[nodiscard]] virtual std::vector<std::string> getRemotePaths(const std::string & file_name) const = 0;

    [[nodiscard]] virtual UInt64 calculateTotalSizeOnDisk() const = 0;

    /// Open the file for read and return ReadBufferFromFileBase object.
    /// Convenience wrapper: calls prepareRead() + pipeline.build().
    [[nodiscard]] std::unique_ptr<ReadBufferFromFileBase> readFile(
        const std::string & name,
        const ReadSettings & settings,
        std::optional<size_t> read_hint) const;

    /// Populate a ReadPipeline with the stages needed to read from this part storage.
    /// Every implementation must override this method.
    virtual void prepareRead(
        const std::string & name,
        const ReadSettings & settings,
        std::optional<size_t> read_hint,
        ReadPipeline & pipeline) const = 0;

    [[nodiscard]] virtual std::unique_ptr<ReadBufferFromFileBase> readFileIfExists(
        const std::string & name,
        const ReadSettings & settings,
        std::optional<size_t> read_hint) const
    {
        if (existsFile(name))
            return readFile(name, settings, read_hint);
        return {};
    }

    struct ProjectionChecksums
    {
        const std::string & name;
        const MergeTreeDataPartChecksums & checksums;
    };

    /// Remove data part.
    /// can_remove_shared_data, names_not_to_remove are specific for DiskObjectStorage.
    /// projections, checksums are needed to avoid recursive listing
    virtual void remove(
        CanRemoveCallback && can_remove_callback,
        const MergeTreeDataPartChecksums & checksums,
        std::list<ProjectionChecksums> projections,
        bool is_temp,
        LoggerPtr log) = 0;

    /// Answers "is this directory name already taken?". The part storage can only see its own
    /// disk, so a caller that owns a storage policy passes a predicate covering all of its disks.
    using NameTakenChecker = std::function<bool(const String & /*dir_name*/)>;

    /// Get a name like 'prefix_partdir_tryN' which does not exist in a root dir.
    /// TODO: remove it.
    [[nodiscard]] virtual std::optional<String> getRelativePathForPrefix(
        LoggerPtr log, const String & prefix, bool detached, bool broken,
        const NameTakenChecker & name_taken_anywhere) const = 0;

    /// Reset part directory, used for in-memory parts.
    /// TODO: remove it.
    virtual void setRelativePath(const std::string & path) = 0;

    /// Some methods from IDisk. Needed to avoid getting internal IDisk interface.
    [[nodiscard]] virtual std::string getDiskName() const = 0;
    [[nodiscard]] virtual std::string getDiskType() const = 0;
    [[nodiscard]] virtual bool isStoredOnRemoteDisk() const { return false; }
    [[nodiscard]] virtual std::optional<String> getCacheName() const { return std::nullopt; }
    [[nodiscard]] virtual bool supportZeroCopyReplication() const { return false; }
    [[nodiscard]] virtual bool supportParallelWrite() const = 0;
    /// Whether the files are stored on a disk with the `plain` or `plain_rewritable` metadata type
    /// (see `IDisk::isPlain`), where a file that is not a hard link is rewritten under the object key it has.
    [[nodiscard]] virtual bool isStoredOnPlainDisk() const = 0;
    [[nodiscard]] virtual bool isBroken() const = 0;
    [[nodiscard]] virtual bool isReadonly() const = 0;

    /// Get a path for internal disk if relevant. It is used mainly for logging.
    [[nodiscard]] virtual std::string getDiskPath() const = 0;

    /// Reserve space on the same disk.
    /// Probably we should try to remove it later.
    /// TODO: remove constness
    [[nodiscard]] virtual ReservationPtr reserve(UInt64 /*bytes*/) const  { return nullptr; }
    [[nodiscard]] virtual ReservationPtr tryReserve(UInt64 /*bytes*/) const  { return nullptr; }

    /// A leak of abstraction.
    /// Return some uniq string for file.
    /// Required for distinguish different copies of the same part on remote FS.
    [[nodiscard]] virtual String getUniqueId() const = 0;

    /// The identity of the directory of the part on a shared object storage (see `IDisk::getDirectoryIdentity`).
    /// Another directory created later under the same name has another identity, even if its part has the same
    /// name and its files are hard links to the same blobs (see `MergeTreeData::getPartSharedStorageIncarnation`).
    /// `std::nullopt` if the disk does not have such identities or there is no directory.
    [[nodiscard]] virtual std::optional<String> getSharedStorageIdentity() const { return std::nullopt; }

    /// Binds this storage to the directory with the given identity (see `getSharedStorageIdentity`), which must be
    /// the one it refers to now. Files are opened by the name of the directory, and on a storage shared between
    /// servers (a `MergeTree` table with `leader_election`) another server can remove the directory and create a new
    /// one with the same name while a query still reads the part. From now on, opening a file throws
    /// `DATA_PART_CHANGED_ON_SHARED_STORAGE` if the name no longer refers to the directory with this identity, so
    /// that a reader cannot combine the files of two different parts. A projection storage created from this one
    /// is bound to the directory of the projection that belongs to this directory.
    virtual void pinSharedStorageIdentity(const String & /*identity*/) {}
    [[nodiscard]] virtual bool isPinnedToSharedStorageIdentity() const { return false; }

    /// Throws `DATA_PART_CHANGED_ON_SHARED_STORAGE` if this storage is bound to a directory
    /// (see `pinSharedStorageIdentity`) and its name no longer refers to it. Does nothing otherwise.
    virtual void assertSharedStorageIdentityUnchanged() const {}

    /// Represents metadata which is required for fetching of part.
    struct ReplicatedFilesDescription
    {
        using InputBufferGetter = std::function<std::unique_ptr<ReadBuffer>()>;

        struct ReplicatedFileDescription
        {
            InputBufferGetter input_buffer_getter;
            size_t file_size{};
        };

        std::map<String, ReplicatedFileDescription> files;

        /// Unique string that is used to distinguish different
        /// copies of the same part on remote disk
        String unique_id;
    };

    [[nodiscard]] virtual ReplicatedFilesDescription getReplicatedFilesDescription(const NameSet & file_names) const = 0;
    [[nodiscard]] virtual ReplicatedFilesDescription getReplicatedFilesDescriptionForRemoteDisk(const NameSet & file_names) const = 0;

    /// Create a backup of a data part.
    /// This method adds the entries of the part's files to backup_entries.
    /// Also creates a new tmp_dir for internal disk (if disk is mentioned the first time).
    /// Each entry keeps `files_holder` until it is destroyed, unless `make_temporary_hard_links`: then the entries keep
    /// the hard links, and `files_holder` must be null.
    using TemporaryFilesOnDisks = std::map<DiskPtr, std::shared_ptr<TemporaryFileOnDisk>>;
    virtual void backup(
        const MergeTreeDataPartChecksums & checksums,
        const NameSet & files_without_checksums,
        const String & path_in_backup,
        const BackupSettings & backup_settings,
        bool make_temporary_hard_links,
        const std::shared_ptr<const void> & files_holder,
        BackupEntries & backup_entries,
        TemporaryFilesOnDisks * temp_dirs,
        bool is_projection_part,
        bool allow_backup_broken_projection) const = 0;

    /// Creates hardlinks into 'to/dir_path' for every file in data part.
    /// Some files can be copied instead of hardlinks. It's because of details of zero copy replication
    /// implementation which relies on paths of some blobs in S3. For example if we want to hardlink
    /// the whole part during mutation we shouldn't hardlink checksums.txt, because otherwise
    /// zero-copy locks for different parts will be on the same path in zookeeper.
    ///
    /// If `external_transaction` is provided, the disk operations (creating directories, hardlinking,
    /// etc) won't be applied immediately; instead, they'll be added to external_transaction, which the
    /// caller then needs to commit.

    struct ClonePartParams
    {
        MergeTreeTransactionPtr txn = NO_TRANSACTION_PTR;
        HardlinkedFiles * hardlinked_files = nullptr;
        bool copy_instead_of_hardlink = false;
        NameSet files_to_copy_instead_of_hardlinks = {};
        bool keep_metadata_version = false;
        bool make_source_readonly = false;
        DiskTransactionPtr external_transaction = nullptr;
        std::optional<int32_t> metadata_version_to_write = std::nullopt;
        NameSet invalidated_columns_to_write = {};
        /// fsync the cloned/frozen directories (the clone subtree plus the ancestor chain up to
        /// the disk root) so the new hardlink directory entries survive a power loss. Only honored
        /// by freeze() on a local disk, outside an external transaction.
        bool fsync_part_directory = false;
        /// Where the buffered data of the files is moved if the clone rewrites them, see `setTemporaryDataForTransaction`.
        /// It is not moved if `max_bytes_to_buffer_for_packed_part` is 0.
        TemporaryDataOnDiskScopePtr temporary_data = nullptr;
        size_t max_bytes_to_buffer_for_packed_part = 0;
        /// If the copy fails, the directory it was written to is removed, unless this is set and returns false:
        /// see `MergeTreeData::getRemovalGuardOfFailedCopy`.
        std::function<bool()> may_remove_after_failure = {};
    };

    /// For packed storage the whole data.packed archive is rewritten (copied) during a clone whenever
    /// any file it contains must be copied instead of hardlinked, the metadata version is overwritten,
    /// or the version is dropped. When that happens none of the archive's logical members (of the part
    /// or its packed projections) are hardlinked from the source, so the caller must not record them as
    /// shared blobs. Full storage hardlinks members individually and has no such archive, so it never
    /// copies a whole archive.
    [[nodiscard]] virtual bool cloneCopiesWholeArchive(const ClonePartParams & /*params*/) const { return false; }

    virtual std::shared_ptr<IDataPartStorage> freeze(
        const std::string & to,
        const std::string & dir_path,
        const ReadSettings & read_settings,
        const WriteSettings & write_settings,
        std::function<void(const DiskPtr &)> save_metadata_callback,
        const ClonePartParams & params) const = 0;

    virtual std::shared_ptr<IDataPartStorage> freezeRemote(
    const std::string & to,
    const std::string & dir_path,
    const DiskPtr & dst_disk,
    const ReadSettings & read_settings,
    const WriteSettings & write_settings,
    std::function<void(const DiskPtr &)> save_metadata_callback,
    const ClonePartParams & params) const = 0;

    /// Make a full copy of a data part into 'to/dir_path' (possibly to a different disk).
    /// If the copy fails, the partially copied directory is removed, unless `may_remove_after_failure`
    /// is set and returns false (the destination may then belong to someone else, see
    /// `MergeTreePartsMover::clonePart`).
    virtual std::shared_ptr<IDataPartStorage> clonePart(
        const std::string & to,
        const std::string & dir_path,
        const DiskPtr & disk,
        const ReadSettings & read_settings,
        const WriteSettings & write_settings,
        LoggerPtr log,
        const std::function<void()> & cancellation_hook,
        const std::function<bool()> & may_remove_after_failure
        ) const = 0;

    /// Change part's root. from_root should be a prefix path of current root path.
    /// Right now, this is needed for rename table query.
    virtual void changeRootPath(const std::string & from_root, const std::string & to_root) = 0;

    virtual void createDirectories() = 0;
    virtual void createProjection(const std::string & name) = 0;

    /// Hint for the preferred on-disk order of files. Packed storage uses it to lay out the
    /// single archive; storages that keep files separately can ignore it (default no-op).
    virtual void setPreferredFileOrder(const Strings & /*file_names*/) {}

    virtual std::unique_ptr<WriteBufferFromFileBase> writeFile(
        const String & name,
        size_t buf_size,
        WriteMode mode,
        const WriteSettings & settings) = 0;

    std::unique_ptr<WriteBufferFromFileBase> writeFile(
        const String & name,
        size_t buf_size,
        const WriteSettings & settings)
    {
        return writeFile(name, buf_size, WriteMode::Rewrite, settings);
    }

    /// A special const method to write transaction file.
    /// It's const, because file with transaction metadata
    /// can be modified after part creation.
    [[nodiscard]] virtual std::unique_ptr<WriteBufferFromFileBase> writeTransactionFile(const String & txn_file_name, WriteMode mode) const = 0;

    virtual void createFile(const String & name) = 0;
    virtual void moveFile(const String & from_name, const String & to_name) = 0;
    virtual void replaceFile(const String & from_name, const String & to_name) = 0;

    virtual void removeFile(const String & name) = 0;
    virtual void removeFileIfExists(const String & name) = 0;
    virtual void removeRecursive() = 0;
    virtual void removeSharedRecursive(bool keep_in_remote_fs) = 0;

    [[nodiscard]] virtual SyncGuardPtr getDirectorySyncGuard() const { return nullptr; }

    virtual void createHardLinkFrom(const IDataPartStorage & source, const std::string & from, const std::string & to) = 0;
    virtual void copyFileFrom(const IDataPartStorage & source, const std::string & from, const std::string & to) = 0;

    /// Rename part.
    /// Ideally, new_root_path should be the same as current root (but it is not true).
    /// Examples are: 'all_1_2_1' -> 'detached/all_1_2_1'
    ///               'moving/tmp_all_1_2_1' -> 'all_1_2_1'
    virtual void rename(
        std::string new_root_path,
        std::string new_part_dir,
        LoggerPtr log,
        bool remove_new_dir_if_exists,
        bool fsync_part_dir) = 0;

    /// Starts a transaction of mutable operations.
    virtual void beginTransaction() = 0;
    /// Commits a transaction of mutable operations.
    virtual void commitTransaction() = 0;
    /// Rolls back an uncommitted transaction of mutable operations, removing what it has already written
    /// (e.g. uploaded blobs on object storage). Does nothing if there is no uncommitted transaction.
    virtual void undoTransaction() = 0;

    /// Commits the accumulated operations and starts a fresh transaction, keeping the storage
    /// writable (commit->begin). Used mid-build to bound the volume of a single commit; a storage
    /// that accumulates no per-file operations may make it a no-op.
    virtual void checkpointTransaction()
    {
        commitTransaction();
        beginTransaction();
    }
    /// Prepares transaction to commit.
    /// It may be flush of buffered data or similar.
    virtual void precommitTransaction() = 0;
    [[nodiscard]] virtual bool hasActiveTransaction() const = 0;
    /// The active transaction was passed in at construction (e.g. the one of the parent part), and its owner commits or undoes it.
    [[nodiscard]] virtual bool hasSharedTransaction() const = 0;

    /// Lets the active transaction move the buffered data of the files being written to `tmp_data`
    /// once it takes more than `max_bytes_in_memory` of memory. Applies until the transaction
    /// is committed or rolled back, and to the projections that share the transaction.
    /// Storages that write files directly instead of buffering them ignore it.
    virtual void setTemporaryDataForTransaction(const TemporaryDataOnDiskScopePtr & /*tmp_data*/, size_t /*max_bytes_in_memory*/) {}

    /// Returns true if underlying filesystem is case-insensitive,
    /// e.g. file_name and FILE_NAME are the same files.
    [[nodiscard]] virtual bool isCaseInsensitive() const = 0;
};

using DataPartStoragePtr = std::shared_ptr<const IDataPartStorage>;
using MutableDataPartStoragePtr = std::shared_ptr<IDataPartStorage>;

/// A holder that encapsulates data part storage and
/// gives access to const storage from const methods
/// and to mutable storage from non-const methods.
class DataPartStorageHolder : public boost::noncopyable
{
public:
    explicit DataPartStorageHolder(MutableDataPartStoragePtr storage_)
        : storage(std::move(storage_))
    {
    }

    IDataPartStorage & getDataPartStorage() { return *storage; }
    [[nodiscard]] const IDataPartStorage & getDataPartStorage() const { return *storage; }

    MutableDataPartStoragePtr getDataPartStoragePtr() { return storage; }
    [[nodiscard]] DataPartStoragePtr getDataPartStoragePtr() const { return storage; }

private:
    MutableDataPartStoragePtr storage;
};

inline bool isFullPartStorage(const IDataPartStorage & storage)
{
    return storage.getType() == MergeTreeDataPartStorageType::Full;
}

inline bool isPackedPartStorage(const IDataPartStorage & storage)
{
    return storage.getType() == MergeTreeDataPartStorageType::Packed;
}

/// Storage formats with one addressable object per logical file (Full), unlike the packed
/// single-archive format. Only these support per-file hardlink reuse during mutations.
inline bool isPerFilePartStorage(const IDataPartStorage & storage)
{
    return isFullPartStorage(storage);
}

}
