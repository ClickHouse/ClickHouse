#pragma once

#include <Disks/DiskObjectStorage/MetadataStorages/IMetadataStorage.h>
#include <Disks/DiskObjectStorage/MetadataStorages/DiskObjectStorageMetadata.h>
#include <Disks/DiskObjectStorage/ObjectStorages/StoredObject.h>

#include <Common/ObjectStorageKeyGenerator.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/SharedMutex.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>

#include <mutex>
#include <optional>

namespace DB
{

/// In-memory metadata storage for object storage disks.
/// Keeps all file metadata (path -> blobs mapping) and directory structure in memory.
/// Nothing is persisted. On restart, all data is lost.
/// Intended for temporary tables.
class MetadataStorageInMemory final : public IMetadataStorage
{
    friend class MetadataStorageInMemoryTransaction;

public:
    MetadataStorageInMemory(std::string compatible_key_prefix_, ObjectStorageKeyGeneratorPtr key_generator_);

    MetadataTransactionPtr createTransaction() override;

    const std::string & getPath() const override;

    MetadataStorageType getType() const override { return MetadataStorageType::Memory; }

    /// The metadata is kept in the memory of this process, no network interaction is involved.
    bool isRemote() const override { return false; }

    /// Everything lives in RAM, so nothing survives a restart.
    bool keepsMetadataAcrossRestarts() const override { return false; }

    bool supportsEmptyFilesWithoutBlobs() const override { return true; }

    /// Plain files (`writeStringToFile`) and small `Rewrite`s (`writeInlineDataToFile`) keep their
    /// content in `BlobGroup::inline_data` with no backing objects. `DiskObjectStorage::prepareRead`
    /// and `DiskObjectStorageTransaction::copyFileImpl` only look at the inline payload when this is
    /// true; otherwise such a file would read and copy as empty.
    bool supportsInlineData() const override { return true; }
    bool areBlobPathsRandom() const override { return true; }

    bool existsFile(const std::string & path) const override;
    bool existsDirectory(const std::string & path) const override;
    bool existsFileOrDirectory(const std::string & path) const override;

    uint64_t getFileSize(const std::string & path) const override;

    Poco::Timestamp getLastModified(const std::string & path) const override;

    bool supportsStat() const override { return false; }

    std::vector<std::string> listDirectory(const std::string & path) const override;

    DirectoryIteratorPtr iterateDirectory(const std::string & path) const override;

    uint32_t getHardlinkCount(const std::string & path) const override;

    std::string readFileToString(const std::string & path) const override;

    std::string readInlineDataToString(const std::string & path) const override;

    StoredObjects getStorageObjects(const std::string & path) const override;

    bool isReadOnly() const override { return false; }

    ObjectStorageKeyGeneratorPtr getKeyGenerator() const override { return key_generator; }

    /// `getPath()` returns a placeholder root ("/"), not a real host directory: there is
    /// nothing on the local filesystem backing this metadata storage.
    bool isPathOnLocalFilesystem() const override { return false; }

    bool supportWritingWithAppend() const override { return true; }

    BlobsToRemove getBlobsToRemove(const ClusterConfigurationPtr & cluster, int64_t max_count) override;
    int64_t recordAsRemoved(const StoredObjects & blobs) override;
    int64_t getDeadBlobsQueueEstimate() override;

private:
    /// Per-inode state shared by all hardlinks: object list, inline data, and modification time.
    /// On disk, these come from the metadata file content / inode mtime, so hardlinks observe
    /// the same values. The in-memory storage mirrors that by sharing this struct via shared_ptr.
    /// `objects` are removed when the last reference is gone.
    struct BlobGroup
    {
        StoredObjects objects;
        std::string inline_data;
        Poco::Timestamp last_modified;
        int32_t ref_count = 1; /// number of FileEntry instances sharing this group
    };

    struct FileEntry
    {
        std::shared_ptr<BlobGroup> blob_group;

        FileEntry() : blob_group(std::make_shared<BlobGroup>()) {}
        explicit FileEntry(std::shared_ptr<BlobGroup> blob_group_) : blob_group(std::move(blob_group_)) {}
    };

    /// The containers of the long-lived state (and of the transaction journal) enforce the memory limit, so that
    /// a workload with many small files fails with `MEMORY_LIMIT_EXCEEDED` instead of growing past the limit.
    using Files = UnorderedMapWithMemoryTracking<std::string, FileEntry>;
    using Directories = MapWithMemoryTracking<std::string, Poco::Timestamp>;

    FileEntry * findFile(const std::string & path) const;

    mutable SharedMutex metadata_mutex;

    const std::string compatible_key_prefix;
    const ObjectStorageKeyGeneratorPtr key_generator;
    const std::string root_path;

    /// File metadata: path -> FileEntry
    mutable Files files;
    /// Known directories, each mapped to its modification time. `MergeTree` reads a part
    /// directory's mtime as the part `modification_time` (`DataPartStorageOnDiskBase::getLastModified`),
    /// so directories must carry timestamps just like files instead of reporting the epoch.
    mutable Directories directories;

    mutable std::mutex removed_objects_mutex;
    StoredObjectSet objects_to_remove TSA_GUARDED_BY(removed_objects_mutex);
};

class MetadataStorageInMemoryTransaction final : public IMetadataTransaction
{
public:
    explicit MetadataStorageInMemoryTransaction(MetadataStorageInMemory & metadata_storage_);

    void commit(const TransactionCommitOptionsVariant & options) override;
    TransactionCommitOutcomeVariant tryCommit(const TransactionCommitOptionsVariant & options) override;

    void writeStringToFile(const std::string & path, const std::string & data) override;
    void writeInlineDataToFile(const std::string & path, const std::string & data) override;

    void setLastModified(const std::string & path, const Poco::Timestamp & timestamp) override;

    /// Needed so `FREEZE` and detached-part cloning (`BackupImpl` with `make_source_readonly`) work on
    /// `borrow_from_cache` `MergeTree` tables instead of throwing `NOT_IMPLEMENTED`; a validated no-op
    /// for this ephemeral backend (see the implementation for the rationale).
    void setReadOnly(const std::string & path) override;

    void unlinkFile(const std::string & path, bool if_exists, bool should_remove_objects) override;

    void createDirectory(const std::string & path) override;
    void createDirectoryRecursive(const std::string & path) override;
    void removeDirectory(const std::string & path) override;

    void removeRecursive(const std::string & path, const ShouldRemoveObjectsPredicate & should_remove_objects) override;

    void createHardLink(const std::string & path_from, const std::string & path_to) override;

    void moveFile(const std::string & path_from, const std::string & path_to) override;
    void moveDirectory(const std::string & path_from, const std::string & path_to) override;
    void replaceFile(const std::string & path_from, const std::string & path_to) override;

    void createMetadataFile(const std::string & path, const StoredObjects & objects) override;
    void addBlobToMetadata(const std::string & path, const StoredObject & object) override;

    void truncateFile(const std::string & path, size_t target_size) override;

    ObjectStorageKey generateObjectKeyForPath(const std::string & path) override;
    StoredObjects getSubmittedForRemovalBlobs() override;

private:
    /// Each deferred operation captures what to do on commit.
    using Operation = std::function<void()>;
    VectorWithMemoryTracking<Operation> operations;
    StoredObjects objects_to_remove;

    /// Operation-level rollback journal. Each operation records, before mutating,
    /// what is needed to restore the original state of the touched entries.
    /// On a partial-failure exception we replay these in reverse, so commit cost
    /// stays proportional to changed entries instead of the whole `files` map.
    /// All `record*` helpers are idempotent within a transaction, so multiple
    /// operations touching the same key (or shared `BlobGroup`) preserve only the
    /// pre-transaction state.
    void recordFileBefore(const std::string & path);
    void recordBlobGroupBefore(const std::shared_ptr<MetadataStorageInMemory::BlobGroup> & group);
    void recordDirBefore(const std::string & dir);
    void rollback();
    /// Adds `objects_to_remove` to the removal set of the storage with the strong exception guarantee.
    void publishObjectsToRemove();

    /// The undo containers below hold complete pre-transaction entries, so that `rollback` only
    /// moves already allocated nodes back into the storage and never allocates: it runs exactly
    /// when an allocation has just failed, and a failure inside it would leave the storage half
    /// restored (original entries missing, entries of the failed transaction still published).

    /// Pre-mutation snapshot of every file entry touched by this transaction. It has the same type
    /// as `MetadataStorageInMemory::files`, so `rollback` can transfer its nodes there. An entry
    /// with a null `blob_group` means the path did not exist before the transaction started.
    MetadataStorageInMemory::Files files_undo;
    /// Pre-mutation content of every `BlobGroup` mutated in place. The `shared_ptr` copy
    /// in `BlobGroupSnapshot::alive` keeps the group alive across the whole transaction:
    /// without it, a group whose only reference is erased mid-transaction can be freed,
    /// then a new allocation may reuse the same address, causing the rollback step to
    /// dereference an unrelated `BlobGroup`.
    struct BlobGroupSnapshot
    {
        std::shared_ptr<MetadataStorageInMemory::BlobGroup> alive;
        MetadataStorageInMemory::BlobGroup snapshot;
    };
    UnorderedMapWithMemoryTracking<MetadataStorageInMemory::BlobGroup *, BlobGroupSnapshot> blob_group_undo;
    /// Pre-mutation timestamp of every directory that existed before the transaction started and
    /// was touched by it (rollback restores the directory entry with its original mtime). Same
    /// type as `MetadataStorageInMemory::directories`, so `rollback` can transfer its nodes there.
    MetadataStorageInMemory::Directories dirs_undo;
    /// Every touched directory that did not exist before the transaction started (rollback: erase).
    UnorderedSetWithMemoryTracking<std::string> dirs_undo_absent;

    MetadataStorageInMemory & metadata_storage;
};

}
