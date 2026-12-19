#pragma once

#include <Disks/DiskObjectStorage/MetadataStorages/IMetadataOperation.h>
#include <Disks/DiskObjectStorage/MetadataStorages/PlainRewritable/Metadata/FsMetadata.h>
#include <Disks/DiskObjectStorage/MetadataStorages/PlainRewritable/Metadata/FsSnapshot.h>
#include <Disks/DiskObjectStorage/MetadataStorages/Plain/MetadataStorageFromPlainObjectStorage.h>
#include <Disks/DiskObjectStorage/MetadataStorages/PlainRewritable/PlainRewritableLayout.h>
#include <Disks/DiskObjectStorage/MetadataStorages/PlainRewritable/PlainRewritableMetrics.h>
#include <Disks/DiskObjectStorage/MetadataStorages/PlainRewritable/Transactions/Preconditions.h>
#include <Disks/DiskObjectStorage/MetadataStorages/PlainRewritable/UndoWithRetries.h>
#include <IO/WriteSettings.h>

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

/// Writes a metadata object of the layout (a `prefix.path` object or a marker) atomically, see `getWriteSettingsForMetadataObject`.
void writeMetadataObject(IObjectStorage & object_storage, const StoredObject & object, const std::string & contents, const WriteSettings & settings);

/// The settings to write a metadata object of the layout with: the object is published only once it is written completely.
/// `LocalObjectStorage` otherwise writes to the final key directly, and a process killed in the middle of the write would
/// leave a torn object. Some torn shapes are indistinguishable from valid contents: an explicit file list cut right after
/// the logical path reads as a directory in the implicit form, and a long logical path cut in the middle reads as another
/// directory. Others, such as an explicit file list missing some of its entries, make the load fail.
/// An object storage that does not support atomic writes, see `IObjectStorage::supportsAtomicWrite`, gets a plain write.
WriteSettings getWriteSettingsForMetadataObject(const IObjectStorage & object_storage, WriteSettings settings);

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

    std::unique_ptr<WriteBufferFromFileBase> createWriteBuf(const DirectoryRemoteInfo & remote_info, std::optional<std::string> expected_logical_path, size_t buf_size);
    void rewriteSingleDirectory(const std::filesystem::path & from, const std::filesystem::path & to, const std::string & contents, WriteBuffer & buffer);

public:
    MetadataStorageFromPlainObjectStorageMoveDirectoryOperation(
        std::filesystem::path path_from_,
        std::filesystem::path path_to_,
        std::shared_ptr<FsSnapshot> fs_tree_,
        std::shared_ptr<IObjectStorage> object_storage_,
        std::shared_ptr<PlainRewritableLayout> layout_,
        std::shared_ptr<PlainRewritableMetrics> metrics_);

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

public:
    MetadataStorageFromPlainObjectStorageRemoveDirectoryOperation(
        std::filesystem::path path_,
        std::shared_ptr<FsSnapshot> fs_tree_,
        std::shared_ptr<IObjectStorage> object_storage_,
        std::shared_ptr<PlainRewritableLayout> layout_,
        std::shared_ptr<PlainRewritableMetrics> metrics_);

    void execute() override;
    void undo() override;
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
    bool prefix_path_written = false;
    std::optional<StoredObject> replaced_blob;
    std::string replaced_blob_key;
    /// The marker of the removal of `replaced_blob`, see `PlainRewritableLayout::BLOB_REMOVAL_TOMBSTONE_PREFIX`.
    std::string blob_removal_marker_name;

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
    bool prefix_path_written = false;
    std::optional<StoredObject> blob_to_remove;
    /// The marker of the removal of `blob_to_remove`, see `PlainRewritableLayout::BLOB_REMOVAL_TOMBSTONE_PREFIX`.
    std::string blob_removal_marker_name;

public:
    MetadataStorageFromPlainObjectStorageUnlinkMetadataFileOperation(
        std::filesystem::path path_,
        bool if_exists_,
        std::shared_ptr<FsSnapshot> fs_tree_,
        std::shared_ptr<IObjectStorage> object_storage_,
        std::shared_ptr<PlainRewritableLayout> layout_,
        std::shared_ptr<PlainRewritableMetrics> metrics_,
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
    StoredObjects & removed_objects;

    bool metadata_only_move{false};
    std::optional<DirectoryRemoteInfo> previous_directory_info_from;
    std::optional<DirectoryRemoteInfo> previous_directory_info_to;
    bool prefix_path_written_from{false};
    bool prefix_path_written_to{false};
    std::optional<StoredObject> replaced_blob;
    /// The marker of the removal of `replaced_blob`, see `PlainRewritableLayout::BLOB_REMOVAL_TOMBSTONE_PREFIX`.
    std::string blob_removal_marker_name;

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

public:
    MetadataStorageFromPlainObjectStorageRemoveRecursiveOperation(
        std::filesystem::path path_,
        std::shared_ptr<FsSnapshot> fs_tree_,
        std::shared_ptr<IObjectStorage> object_storage_,
        std::shared_ptr<PlainRewritableLayout> layout_,
        std::shared_ptr<PlainRewritableMetrics> metrics_,
        StoredObjects & removed_objects_);

    void execute() override;
    void undo() override;
    void finalize() override;
};

}
