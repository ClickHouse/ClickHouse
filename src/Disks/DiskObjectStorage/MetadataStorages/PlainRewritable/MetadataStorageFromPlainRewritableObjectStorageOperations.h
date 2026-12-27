#pragma once

#include <Disks/DiskObjectStorage/MetadataStorages/IMetadataOperation.h>
#include <Disks/DiskObjectStorage/MetadataStorages/PlainRewritable/Metadata/FsMetadata.h>
#include <Disks/DiskObjectStorage/MetadataStorages/PlainRewritable/Metadata/FsSnapshot.h>
#include <Disks/DiskObjectStorage/MetadataStorages/Plain/MetadataStorageFromPlainObjectStorage.h>
#include <Disks/DiskObjectStorage/MetadataStorages/PlainRewritable/PlainRewritableLayout.h>
#include <Disks/DiskObjectStorage/MetadataStorages/PlainRewritable/PlainRewritableMetrics.h>
#include <Disks/DiskObjectStorage/MetadataStorages/PlainRewritable/Transactions/Preconditions.h>
#include <Disks/DiskObjectStorage/MetadataStorages/PlainRewritable/UndoWithRetries.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>

#include <filesystem>
#include <memory>
#include <optional>

namespace DB
{

/// Whether a file move must be done by changing the file lists of the directories instead of copying the blob.
/// Used both when the transaction is planned and when it is committed.
bool isMetadataOnlyMove(
    const FsSnapshot & fs_tree,
    const DirectoryRemoteInfo & directory_from,
    const DirectoryRemoteInfo & directory_to,
    const std::string & blob_key_from,
    const std::optional<std::string> & blob_key_of_existing_target);

class MetadataStorageFromPlainObjectStorageValidatePreconditionsOperation final : public IMetadataOperation
{
private:
    const std::shared_ptr<Preconditions> preconditions;
    const std::shared_ptr<FsSnapshot> fs_tree;

public:
    MetadataStorageFromPlainObjectStorageValidatePreconditionsOperation(
        std::shared_ptr<Preconditions> preconditions_,
        std::shared_ptr<FsSnapshot> fs_tree_);

    void execute() override;
};

/// Publishes the changes recorded by the transaction snapshot as the latest state of the metadata.
/// It is the last operation of a transaction: if it fails, the preceding operations are rolled back as usual.
class MetadataStorageFromPlainObjectStoragePublishOperation final : public IMetadataOperation
{
private:
    const std::shared_ptr<FsSnapshot> fs_tree;
    FsMetadata & fs;
    const std::shared_ptr<IObjectStorage> object_storage;
    const std::shared_ptr<PlainRewritableLayout> layout;
    StoredObjects & removed_objects;

    /// The blobs that lost their last link only when the changes were published, see `FsMetadata::applyJournal`.
    StoredObjects unlinked_blobs;

public:
    MetadataStorageFromPlainObjectStoragePublishOperation(
        std::shared_ptr<FsSnapshot> fs_tree_,
        FsMetadata & fs_,
        std::shared_ptr<IObjectStorage> object_storage_,
        std::shared_ptr<PlainRewritableLayout> layout_,
        StoredObjects & removed_objects_);

    void execute() override;
    void finalize() override;
};

class MetadataStorageFromPlainObjectStorageCreateDirectoryOperation final : public IMetadataOperation
{
private:
    const bool recursive;
    const std::filesystem::path path;
    const std::string directory_remote_path;
    const std::shared_ptr<FsSnapshot> fs_tree;
    const std::shared_ptr<IObjectStorage> object_storage;
    const std::shared_ptr<PlainRewritableLayout> layout;
    const std::shared_ptr<PlainRewritableMetrics> metrics;

    /// Set after all validation and before the write, so `undo` runs exactly when `execute` may have changed object
    /// storage; see `source_copy_attempted` of the move operation.
    bool write_attempted = false;

public:
    MetadataStorageFromPlainObjectStorageCreateDirectoryOperation(
        bool recursive_,
        std::filesystem::path path_,
        std::string directory_remote_path_,
        std::shared_ptr<FsSnapshot> fs_tree_,
        std::shared_ptr<IObjectStorage> object_storage_,
        std::shared_ptr<PlainRewritableLayout> layout_,
        std::shared_ptr<PlainRewritableMetrics> metrics_);

    void execute() override;
    void undo() override;
};

class MetadataStorageFromPlainObjectStorageMoveDirectoryOperation final : public IMetadataOperation
{
private:
    const std::filesystem::path path_from;
    const std::filesystem::path path_to;
    const std::shared_ptr<FsSnapshot> fs_tree;
    const std::shared_ptr<IObjectStorage> object_storage;
    const std::shared_ptr<PlainRewritableLayout> layout;
    const std::shared_ptr<PlainRewritableMetrics> metrics;

    std::unordered_map<std::string, std::optional<DirectoryRemoteInfo>> from_tree_info;
    /// See `setFileListsToWrite`.
    UnorderedMapWithMemoryTracking<std::string, DirectoryRemoteInfo> file_lists_to_write;
    /// See `setUndoFence` and `setUndoFenceOfRemoval`.
    UndoFence * undo_fence = nullptr;
    /// See `setUndoFenceOfRemoval`.
    bool is_move_of_removal = false;
    /// See `setConditionalOnStoredState`.
    bool conditional_on_stored_state = false;
    /// Whether `execute` has started a request that gives a directory its new name.
    bool rename_attempted = false;
    /// The directories of the subtree (by the keys of `from_tree_info`) that `execute` has started to rename, in order.
    VectorWithMemoryTracking<std::string> attempted_subdirs;

    std::unique_ptr<WriteBufferFromFileBase> createWriteBuf(const DirectoryRemoteInfo & remote_info, std::optional<std::string> expected_logical_path);
    /// `kept_files`: see `serializePrefixPath`.
    void rewriteSingleDirectory(
        const std::filesystem::path & from, const std::filesystem::path & to, const DirectoryRemoteInfo & remote_info, WriteBuffer & buffer,
        const std::unordered_map<std::string, FileRemoteInfo> & kept_files = {});
    /// Under a path that this server shares with other servers (see `setConditionalOnStoredState`), for a request
    /// that may have been sent before: gives a directory of the subtree the path `target_path` with the files of
    /// `target_info`, if its object has it under `current_path` with the files of `current_info`. The write replaces
    /// only the object that was read, as the rename does. Does nothing if the object has the directory as it has to
    /// be, and refuses if it has anything else.
    /// `undo` gives the directories that `execute` has reached their old paths back with it, and `execute` finishes
    /// with it a rename whose last request has failed.
    void moveSingleDirectoryIfStoredAs(
        const std::filesystem::path & current_path, const DirectoryRemoteInfo & current_info,
        const std::filesystem::path & target_path, const DirectoryRemoteInfo & target_info);

public:
    MetadataStorageFromPlainObjectStorageMoveDirectoryOperation(
        std::filesystem::path path_from_,
        std::filesystem::path path_to_,
        std::shared_ptr<FsSnapshot> fs_tree_,
        std::shared_ptr<IObjectStorage> object_storage_,
        std::shared_ptr<PlainRewritableLayout> layout_,
        std::shared_ptr<PlainRewritableMetrics> metrics_);

    /// The metadata objects of these directories of the subtree (by the keys of `FsSnapshot::getSubtreeRemoteInfo`) are
    /// written under the new path with the given file lists instead of the ones the directories have. The files that
    /// a given list leaves out are written after it as the kept ones (see `PrefixPath.h`), so that the directory can
    /// get all its files back. The state in memory is not affected, and `undo` writes the file lists that
    /// the directories have.
    /// Used by a removal, see `MetadataStorageFromPlainObjectStorageRemoveRecursiveOperation`.
    void setFileListsToWrite(UnorderedMapWithMemoryTracking<std::string, DirectoryRemoteInfo> file_lists_to_write_);

    /// The fence of the transaction is told before the request that gives the directory itself its new name, which
    /// `execute` sends after the ones for its subdirectories (see `UndoFence::onDirectoryRename`). If that request
    /// fails, it is repeated until the directory has its new name (see `finishWithRetries`). Not for the move
    /// that a removal makes: see `setUndoFenceOfRemoval`.
    void setUndoFence(UndoFence & undo_fence_) { undo_fence = &undo_fence_; }

    /// For the move that a removal makes under a path that this server shares with other servers (see
    /// `MetadataStorageFromPlainObjectStorageRemoveRecursiveOperation::setConditionalOnStoredState`). It gives a
    /// reserved name, under which no server takes a directory, so the fence is not told of the rename, and the move
    /// is reversed like any other change. The fence is told only if the object storage has a directory not as this
    /// server knows it (`UndoFence::onStoredStateDiffers`).
    void setUndoFenceOfRemoval(UndoFence & undo_fence_)
    {
        undo_fence = &undo_fence_;
        is_move_of_removal = true;
    }

    /// For a directory under a path that this server shares with other servers. This server checks that it may write
    /// under the path before it sends the rename, but the check says nothing about when the request reaches the
    /// object storage: it can arrive after another server has become the writer and has read the directory under its
    /// old name. So the rename is made a compare-and-swap of the `prefix.path` object of every directory of the
    /// subtree: the object is read, the rename is refused if it does not have the directory under the path that this
    /// server knows, and it is replaced only if it is still the object that was read (a conditional write).
    /// A server that becomes the writer gives another name to every directory that an earlier writer could still
    /// publish as a data part (see `MergeTreeData::renameTemporaryDirectoriesOfEarlierLeaders`), so such a rename of
    /// the earlier writer either is seen by that server or changes nothing.
    /// A rename that finds the directory under another path means that this server does not know what is stored, so
    /// the writers of the path are told to read it again (see `UndoFence::onStoredStateDiffers`).
    /// Also for the move that a removal makes. The reserved name is not one that another server reads a directory
    /// under, but the directory may have another name in the object storage than this server knows, and then it is
    /// not this server's to remove (see
    /// `MetadataStorageFromPlainObjectStorageRemoveRecursiveOperation::setConditionalOnStoredState`).
    void setConditionalOnStoredState() { conditional_on_stored_state = true; }

    void execute() override;
    void undo() override;
};

class MetadataStorageFromPlainObjectStorageRemoveDirectoryOperation final : public IMetadataOperation
{
private:
    const std::filesystem::path path;
    const std::shared_ptr<FsSnapshot> fs_tree;
    const std::shared_ptr<IObjectStorage> object_storage;
    const std::shared_ptr<PlainRewritableLayout> layout;
    const std::shared_ptr<PlainRewritableMetrics> metrics;

    DirectoryRemoteInfo info;
    /// Set once `info` is captured and before the removal; see `source_copy_attempted` of the move operation.
    bool remove_attempted = false;

    /// See `setRemovalUnderPathSharedWithOtherServers`.
    std::unique_ptr<IMetadataOperation> removal_under_shared_path;

public:
    MetadataStorageFromPlainObjectStorageRemoveDirectoryOperation(
        std::filesystem::path path_,
        std::shared_ptr<FsSnapshot> fs_tree_,
        std::shared_ptr<IObjectStorage> object_storage_,
        std::shared_ptr<PlainRewritableLayout> layout_,
        std::shared_ptr<PlainRewritableMetrics> metrics_);

    /// For a directory under a path that this server shares with other servers. A request that deletes the
    /// `prefix.path` object by its key has no condition: when it reaches the object storage late, from a server that
    /// is not the writer anymore, it deletes the object of a directory that the new writer has renamed or has written
    /// files to, and the blobs of these files cannot be found anymore. So the directory, once this operation has
    /// checked that it is empty, is removed by `removal`: the removal of the subtree of this one directory with
    /// `MetadataStorageFromPlainObjectStorageRemoveRecursiveOperation::setConditionalOnStoredState`. It takes the
    /// object under a reserved name with a compare-and-swap, and deletes it only after that.
    void setRemovalUnderPathSharedWithOtherServers(std::unique_ptr<IMetadataOperation> removal)
    {
        removal_under_shared_path = std::move(removal);
    }

    void execute() override;
    void undo() override;
    void finalize() override;
};

/// Records a file whose blob has already been written.
/// The blob key is relative to the common key prefix; an empty key means the default location, `<directory remote path>/<file name>`.
/// A blob at the default location only fits a directory with the implicit file list; a directory with the explicit file list
/// gets its `prefix.path` rewritten with the new file, and a blob outside of the default location switches the directory to that form.
class MetadataStorageFromPlainObjectStorageWriteFileOperation final : public IMetadataOperation
{
private:
    const std::filesystem::path path;
    const StoredObject object;
    const std::string blob_key;
    const std::shared_ptr<FsSnapshot> fs_tree;
    const std::shared_ptr<IObjectStorage> object_storage;
    const std::shared_ptr<PlainRewritableLayout> layout;
    const std::shared_ptr<PlainRewritableMetrics> metrics;
    StoredObjects & removed_objects;

    std::optional<DirectoryRemoteInfo> previous_directory_info;
    /// What `execute` has put into `prefix.path` instead: `undo` takes back only this.
    std::optional<DirectoryRemoteInfo> written_directory_info;
    bool prefix_path_written = false;
    std::optional<StoredObject> replaced_blob;

public:
    /// Records a file in the filesystem and changes nothing in object storage, so it has nothing to reverse.
    MetadataStorageFromPlainObjectStorageWriteFileOperation(
        std::string path_,
        StoredObject object_,
        std::string blob_key_,
        std::shared_ptr<FsSnapshot> fs_tree_,
        std::shared_ptr<IObjectStorage> object_storage_,
        std::shared_ptr<PlainRewritableLayout> layout_,
        std::shared_ptr<PlainRewritableMetrics> metrics_,
        StoredObjects & removed_objects_);

    void execute() override;
    void undo() override;
    void finalize() override;
};

class MetadataStorageFromPlainObjectStorageUnlinkMetadataFileOperation final : public IMetadataOperation
{
private:
    const std::filesystem::path path;
    const bool if_exists;
    const std::shared_ptr<FsSnapshot> fs_tree;
    const std::shared_ptr<IObjectStorage> object_storage;
    const std::shared_ptr<PlainRewritableLayout> layout;
    const std::shared_ptr<PlainRewritableMetrics> metrics;
    /// The owner of the marker of the temporary copy, see `PlainRewritableLayout::makeTombstoneOwner`.
    const std::string tombstone_owner;
    StoredObjects & removed_objects;

    /// A file of a directory with the implicit file list, whose blob is not shared, is removed together with its blob:
    /// otherwise the blob would be discovered as a file again when the metadata is loaded. To be able to undo the removal,
    /// the blob is first copied to a temporary location.
    std::string remote_source_path;
    std::string tmp_name;
    std::string remote_tmp_path;
    /// Set right before their steps; see `source_copy_attempted` of the move operation.
    bool copy_attempted = false;
    bool remove_attempted = false;

    /// Otherwise the file is removed from the explicit file list of the directory (switching the directory to that form
    /// if needed), and the blob is removed after the commit if this was its last link.
    std::optional<DirectoryRemoteInfo> previous_directory_info;
    /// What `execute` has put into `prefix.path` instead: `undo` takes back only this.
    std::optional<DirectoryRemoteInfo> written_directory_info;
    bool prefix_path_written = false;
    std::optional<StoredObject> blob_to_remove;

public:
    MetadataStorageFromPlainObjectStorageUnlinkMetadataFileOperation(
        std::filesystem::path path_,
        bool if_exists_,
        std::shared_ptr<FsSnapshot> fs_tree_,
        std::shared_ptr<IObjectStorage> object_storage_,
        std::shared_ptr<PlainRewritableLayout> layout_,
        std::shared_ptr<PlainRewritableMetrics> metrics_,
        std::string tombstone_owner_,
        StoredObjects & removed_objects_);

    void execute() override;
    void undo() override;
    void finalize() override;
};

/// Duplicates the blob of the source file. Used when hard links are disabled for the disk, so that the metadata
/// stays in the form that older servers can read (see `MetadataStorageFromPlainRewritableObjectStorage`).
/// Throws an exception if path_to_ already exists.
class MetadataStorageFromPlainObjectStorageCopyFileOperation final : public IMetadataOperation
{
private:
    const std::filesystem::path path_from;
    const std::filesystem::path path_to;
    /// The key of the new blob: empty for the default location of an implicit target directory, and a random one
    /// for a target directory in the explicit form.
    const std::string blob_key;
    const std::shared_ptr<FsSnapshot> fs_tree;
    const std::shared_ptr<IObjectStorage> object_storage;
    const std::shared_ptr<PlainRewritableLayout> layout;
    const std::shared_ptr<PlainRewritableMetrics> metrics;

    std::string remote_path_from;
    std::string remote_path_to;
    /// Set right before the copy; see `source_copy_attempted` of the move operation.
    bool copy_attempted = false;
    std::optional<DirectoryRemoteInfo> previous_directory_info;
    /// What `execute` has put into `prefix.path` instead: `undo` takes back only this.
    std::optional<DirectoryRemoteInfo> written_directory_info;
    bool prefix_path_written = false;
    bool superseded = false;

public:
    MetadataStorageFromPlainObjectStorageCopyFileOperation(
        std::filesystem::path path_from_,
        std::filesystem::path path_to_,
        std::string blob_key_,
        std::shared_ptr<FsSnapshot> fs_tree_,
        std::shared_ptr<IObjectStorage> object_storage_,
        std::shared_ptr<PlainRewritableLayout> layout_,
        std::shared_ptr<PlainRewritableMetrics> metrics_);

    /// The same transaction rewrites the target after this copy, so the copy has nothing to contribute. It would also
    /// go to the key of the rewritten blob and overwrite the new bytes at commit, because the copy stands in for a hard
    /// link (hard links are disabled), and the target directory keeps the implicit form where a file has one key.
    void supersede() { superseded = true; }

    void execute() override;
    void undo() override;
};

/// Creates a hard link: a file in the target directory that shares the blob of the source file.
/// The target directory is switched to the explicit file list form, and the number of links to the blob is incremented.
/// Throws an exception if path_to_ already exists.
class MetadataStorageFromPlainObjectStorageHardLinkOperation final : public IMetadataOperation
{
private:
    const std::filesystem::path path_from;
    const std::filesystem::path path_to;
    const std::shared_ptr<FsSnapshot> fs_tree;
    const std::shared_ptr<IObjectStorage> object_storage;
    const std::shared_ptr<PlainRewritableLayout> layout;
    const std::shared_ptr<PlainRewritableMetrics> metrics;

    std::optional<DirectoryRemoteInfo> previous_directory_info;
    /// What `execute` has put into `prefix.path` instead: `undo` takes back only this.
    std::optional<DirectoryRemoteInfo> written_directory_info;
    bool prefix_path_written = false;

public:
    MetadataStorageFromPlainObjectStorageHardLinkOperation(
        std::filesystem::path path_from_,
        std::filesystem::path path_to_,
        std::shared_ptr<FsSnapshot> fs_tree_,
        std::shared_ptr<IObjectStorage> object_storage_,
        std::shared_ptr<PlainRewritableLayout> layout_,
        std::shared_ptr<PlainRewritableMetrics> metrics_);

    void execute() override;
    void undo() override;
};

/**
 * @brief MetadataStorageFromPlainObjectStorageMoveFileOperation move file from {path_from, remote_path_from} to {path_to, remote_path_to}.
 *  If `replacable` is enabled, the target file will be replaced if exists. If disabled, the target file must not exist.
 *  Both source and target files must not be directories.
 *
 *  When both directories have the implicit file list and the blobs involved are not shared, the blob is moved by copying.
 *  Otherwise the move only changes the file lists of the two directories (switching them to the explicit form if needed),
 *  and the blob stays where it is.
 */
class MetadataStorageFromPlainObjectStorageMoveFileOperation final : public IMetadataOperation
{
private:
    bool replaceable{false};
    const std::filesystem::path path_from;
    const std::filesystem::path path_to;
    const std::shared_ptr<FsSnapshot> fs_tree;
    const std::shared_ptr<IObjectStorage> object_storage;
    const std::shared_ptr<PlainRewritableLayout> layout;
    const std::shared_ptr<PlainRewritableMetrics> metrics;
    /// The owners of the markers of the temporary copies of the source and of the target, see
    /// `PlainRewritableLayout::makeTombstoneOwner`: each one is of the path that its file is under.
    const std::string tombstone_owner_from;
    const std::string tombstone_owner_to;
    StoredObjects & removed_objects;

    bool metadata_only_move{false};
    std::optional<DirectoryRemoteInfo> previous_directory_info_from;
    std::optional<DirectoryRemoteInfo> previous_directory_info_to;
    /// What `execute` has put into the `prefix.path` objects instead: `undo` takes back only this.
    std::optional<DirectoryRemoteInfo> written_directory_info_from;
    std::optional<DirectoryRemoteInfo> written_directory_info_to;
    bool prefix_path_written_from{false};
    bool prefix_path_written_to{false};
    std::optional<StoredObject> replaced_blob;

    std::string remote_path_from;
    std::string remote_path_to;
    std::string tmp_name_from;
    std::string tmp_name_to;
    std::string tmp_remote_path_from;
    std::string tmp_remote_path_to;
    std::optional<FileRemoteInfo> file_from_remote_info;
    /// What the marker of the backup of an existing target says until the replacement is in place.
    std::optional<PlainRewritableLayout::PendingReplace> pending_replace;
    /// Each flag is set right before its step: a step can land even when it throws, so a set flag says that the step
    /// may have changed object storage and that the steps before it completed. `undo` asks object storage for the rest.
    bool source_copy_attempted{false};
    bool target_remove_attempted{false};
    bool source_remove_attempted{false};
    bool had_existing_target{false};

public:
    MetadataStorageFromPlainObjectStorageMoveFileOperation(
        bool replaceable_,
        std::filesystem::path path_from_,
        std::filesystem::path path_to_,
        std::shared_ptr<FsSnapshot> fs_tree_,
        std::shared_ptr<IObjectStorage> object_storage_,
        std::shared_ptr<PlainRewritableLayout> layout_,
        std::shared_ptr<PlainRewritableMetrics> metrics_,
        std::string tombstone_owner_from_,
        std::string tombstone_owner_to_,
        StoredObjects & removed_objects_);
    /**
     * @brief Move a file from remote_path_from to remote_path_to
     *  1. Copy remote_path_from to tmp_remote_path_from.
     *  2. If the target exists, copy remote_path_to to tmp_remote_path_to and remove remote_path_to.
     *  3. Copy remote_path_from to remote_path_to.
     *  4. Remove remote_path_from.
     *  5. Update fs_tree
     */
    void execute() override;
    /**
     * @brief Undo the `execute` logic:
     *  1. Restore remote_path_from from tmp_remote_path_from, if its removal was attempted.
     *  2. Restore remote_path_to from tmp_remote_path_to, if its removal was attempted,
     *     or remove it if there was no target.
     *  3. Remove the temporary copies.
     */
    void undo() override;
    /**
     * @brief Finalize `execute` logic
     *  1. Remove tmp_remote_path_from if exists
     *  2. Remove tmp_remote_path_to if exists
     */
    void finalize() override;
};

class MetadataStorageFromPlainObjectStorageRemoveRecursiveOperation final : public IMetadataOperation
{
private:
    const std::filesystem::path path;
    const std::shared_ptr<FsSnapshot> fs_tree;
    const std::shared_ptr<IObjectStorage> object_storage;
    const std::shared_ptr<PlainRewritableLayout> layout;
    const std::shared_ptr<PlainRewritableMetrics> metrics;
    /// The owner of the marker of the removal, see `PlainRewritableLayout::makeTombstoneOwner`. It is not empty if
    /// the subtree is under a path shared with other servers.
    const std::string tombstone_owner;
    /// See the constructor.
    const bool leave_only_removed_blobs_in_leftovers;
    StoredObjects & removed_objects;

    const LoggerPtr log;

    std::string tmp_name;
    std::filesystem::path tmp_path;
    std::unique_ptr<MetadataStorageFromPlainObjectStorageMoveDirectoryOperation> move_to_tmp_op;
    /// The blobs whose last links were inside the removed subtree, and the metadata objects of the removed directories.
    /// They are removed in this order, see `finalize`.
    StoredObjects data_objects_to_remove;
    StoredObjects metadata_objects_to_remove;
    bool move_tried = false;
    bool marker_written = false;

    /// The blobs that the leftovers list as kept (the files left out of the lists of `getFileListsWithoutKeptBlobs`).
    UnorderedSetWithMemoryTracking<std::string> kept_blob_keys;

    /// The file lists of the directories of the subtree without the files whose blobs stay, see the constructor.
    /// Records the blobs that stay in `kept_blob_keys`.
    [[nodiscard]] UnorderedMapWithMemoryTracking<std::string, DirectoryRemoteInfo> getFileListsWithoutKeptBlobs();

public:
    /// The removal keeps the blobs that are linked from the files outside of the subtree. What it leaves on the object
    /// storage if the process dies before `finalize` is deleted by the initial load of the next server that starts,
    /// and that load keeps the blobs that are linked from the files that it has listed.
    ///
    /// If the subtree is under a path that other servers write to (see
    /// `IMetadataStorage::registerPathSharedWithOtherServers`; `tombstone_owner_` is not empty then), the leftovers
    /// are deleted by the server that takes over the writes under that path, and not by a server that starts. Its
    /// listing may still be not a state of the storage at one moment: a request of the previous writer can reach the
    /// storage late, and this server finishes its own removals while it lists. So the directories are moved under the
    /// reserved name without the files whose blobs stay, in the explicit form: the leftovers list only the blobs that
    /// this removal deletes, as decided by the server that removes (the only one that knows the links to these blobs),
    /// and nothing links to them anymore.
    ///
    /// The price is that a removal that is rolled back (the process died before the removal was committed) returns the
    /// directories without these files. So it is for the paths where a directory that is being removed is not used
    /// again, which is the case for a `MergeTree` table: it renames a part before removing it, and removes it again
    /// when it finds it.
    ///
    /// Under such a path the removal must also be told that it is conditional, see `setConditionalOnStoredState`.
    MetadataStorageFromPlainObjectStorageRemoveRecursiveOperation(
        std::filesystem::path path_,
        std::shared_ptr<FsSnapshot> fs_tree_,
        std::shared_ptr<IObjectStorage> object_storage_,
        std::shared_ptr<PlainRewritableLayout> layout_,
        std::shared_ptr<PlainRewritableMetrics> metrics_,
        std::string tombstone_owner_,
        StoredObjects & removed_objects_);

    /// For a subtree under a path that this server shares with other servers. This server removes a directory by the
    /// name that it has in its memory, and the directory may have another one in the object storage: a rename of this
    /// server may have reached the object storage without an answer, after which another server has become the writer
    /// and has taken the directory under its new name (a data part that a `RESTORE` has published, while this server
    /// still has its temporary directory to clean up). Removing it would delete the files of a part of the other
    /// server. So the move under the reserved name is a compare-and-swap, as a rename is (see
    /// `MetadataStorageFromPlainObjectStorageMoveDirectoryOperation::setConditionalOnStoredState`): if the object
    /// storage has a directory of the subtree not as this server knows it, nothing is moved and nothing is deleted,
    /// and the writers of the path are told to read it again (`UndoFence::onStoredStateDiffers`).
    void setConditionalOnStoredState(UndoFence & undo_fence)
    {
        move_to_tmp_op->setUndoFenceOfRemoval(undo_fence);
        move_to_tmp_op->setConditionalOnStoredState();
    }

    void execute() override;
    void undo() override;
    void finalize() override;
};

}
