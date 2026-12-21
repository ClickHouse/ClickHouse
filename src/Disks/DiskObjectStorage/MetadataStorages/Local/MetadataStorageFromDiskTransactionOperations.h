#pragma once

#include <Disks/DiskObjectStorage/MetadataStorages/IMetadataOperation.h>
#include <Disks/DiskObjectStorage/MetadataStorages/IMetadataStorage.h>
#include <Disks/DiskObjectStorage/ObjectStorages/StoredObject.h>

#include <set>
#include <utility>

#include <base/types.h>

namespace DB
{

class MetadataStorageFromDisk;
class MetadataStorageFromDiskTransaction;
class IDisk;

/**
 * Implementations for transactional operations with metadata used by MetadataStorageFromDisk.
 */

struct SetLastModifiedOperation final : public IMetadataOperation
{
    SetLastModifiedOperation(std::string path_, Poco::Timestamp new_timestamp_, IDisk & disk_);

    void execute() override;
    void undo() override;

private:
    const std::string path;
    const Poco::Timestamp new_timestamp;
    IDisk & disk;

    std::optional<Poco::Timestamp> old_timestamp;
};

struct WriteFileOperation final : public IMetadataOperation
{
    WriteFileOperation(std::string path_, std::string data_, IDisk & disk_, bool sync_);

    void execute() override;
    void undo() override;

private:
    const std::string path;
    const std::string data;
    IDisk & disk;
    const bool sync;

    std::optional<std::string> prev_data;
    bool write_attempted = false;
};

struct UnlinkFileOperation final : public IMetadataOperation
{
    UnlinkFileOperation(std::string path_, bool if_exists_, bool should_remove_objects_, const std::string & compatible_key_prefix_, IDisk & disk_, StoredObjects & objects_to_remove_, bool sync_);

    void tryUnlinkMetadataFile();

    void execute() override;
    void undo() override;
    void finalize() override;

private:
    const std::string path;
    const bool if_exists;
    const bool should_remove_objects;
    const std::string & compatible_key_prefix;
    IDisk & disk;
    StoredObjects & objects_to_remove;
    const bool sync;

    std::optional<std::string> tmp_file_path;
    std::unique_ptr<WriteFileOperation> write_operation;
    StoredObjects removed_objects;
};

struct CreateDirectoryOperation final : public IMetadataOperation
{
    CreateDirectoryOperation(std::string path_, IDisk & disk_);

    void execute() override;
    void undo() override;

private:
    const std::string path;
    IDisk & disk;

    bool created = false;
};

struct CreateDirectoryRecursiveOperation final : public IMetadataOperation
{
    CreateDirectoryRecursiveOperation(std::string path_, IDisk & disk_);

    void execute() override;
    void undo() override;

private:
    const std::string path;
    IDisk & disk;

    std::vector<std::string> paths_created;
};

struct RemoveDirectoryOperation final : public IMetadataOperation
{
    RemoveDirectoryOperation(std::string path_, IDisk & disk_);

    void execute() override;
    void undo() override;

private:
    const std::string path;
    IDisk & disk;

    bool removed = false;
};

struct RemoveRecursiveOperation final : public IMetadataOperation
{
    RemoveRecursiveOperation(std::string path_, IMetadataTransaction::ShouldRemoveObjectsPredicate should_remove_objects_, const std::string & compatible_key_prefix_, IDisk & disk_, StoredObjects & objects_to_remove_, bool sync_);

    void traverseFile(const std::string & leaf);
    void traverseDirectory(const std::string & mid_path);

    void execute() override;
    void undo() override;
    void finalize() override;

private:
    const std::string path;
    const IMetadataTransaction::ShouldRemoveObjectsPredicate should_remove_objects;
    const std::string & compatible_key_prefix;
    IDisk & disk;
    StoredObjects & objects_to_remove;
    const bool sync;

    std::optional<std::string> temp_file_path;
    std::optional<std::string> temp_directory_path;
    /// (device id, file id) of every path seen by `traverseDirectory`, for cycle detection.
    /// Not `st_ino` alone: an inode number repeats across filesystems, and on Windows the CRT's
    /// `stat` reports it as zero for every file - `platformFileVersion` is what fills in a real
    /// identity (the volume serial number and the NTFS file index) there.
    std::set<std::pair<UInt64, UInt64>> visited_file_ids;
    std::vector<std::unique_ptr<WriteFileOperation>> write_operations;
    StoredObjects removed_objects;
};

struct CreateHardlinkOperation final : public IMetadataOperation
{
    CreateHardlinkOperation(std::string path_from_, std::string path_to_, const std::string & compatible_key_prefix, IDisk & disk_, bool sync_);

    void execute() override;
    void undo() override;

private:
    const std::string path_from;
    const std::string path_to;
    const std::string & compatible_key_prefix;
    IDisk & disk;
    const bool sync;

    std::unique_ptr<WriteFileOperation> write_operation;
    bool link_created = false;
};

struct MoveFileOperation final : public IMetadataOperation
{
    MoveFileOperation(std::string path_from_, std::string path_to_, IDisk & disk_);

    void execute() override;
    void undo() override;

private:
    const std::string path_from;
    const std::string path_to;
    IDisk & disk;

    bool moved = false;
};

struct MoveDirectoryOperation final : public IMetadataOperation
{
    MoveDirectoryOperation(std::string path_from_, std::string path_to_, IDisk & disk_);

    void execute() override;
    void undo() override;

private:
    const std::string path_from;
    const std::string path_to;
    IDisk & disk;

    bool moved = false;
};

struct ReplaceFileOperation final : public IMetadataOperation
{
    ReplaceFileOperation(std::string path_from_, std::string path_to_, const std::string & compatible_key_prefix, IDisk & disk_, StoredObjects & objects_to_remove_, bool sync_);

    void execute() override;
    void undo() override;
    void finalize() override;

private:
    const std::string path_from;
    const std::string path_to;
    const std::string & compatible_key_prefix;
    IDisk & disk;
    StoredObjects & objects_to_remove;
    const bool sync;

    std::unique_ptr<UnlinkFileOperation> unlink_operation;
    bool moved = false;
};

struct WriteInlineDataOperation final : public IMetadataOperation
{
    WriteInlineDataOperation(std::string path_, std::string inline_data_, const std::string & compatible_key_prefix, IDisk & disk_, bool sync_);

    void execute() override;
    void undo() override;

private:
    const std::string path;
    const String inline_data;
    const std::string & compatible_key_prefix;
    IDisk & disk;
    const bool sync;

    std::unique_ptr<WriteFileOperation> write_operation;
};

struct RewriteFileOperation final : public IMetadataOperation
{
    RewriteFileOperation(std::string path_, StoredObjects objects_, const std::string & compatible_key_prefix_, IDisk & disk_, StoredObjects & objects_to_remove_, bool sync_);

    void execute() override;
    void undo() override;
    void finalize() override;

private:
    const std::string path;
    const StoredObjects objects;
    const std::string & compatible_key_prefix;
    IDisk & disk;
    StoredObjects & objects_to_remove;
    const bool sync;

    std::unique_ptr<WriteFileOperation> write_operation;
    StoredObjects removed_objects;
};

struct AddBlobOperation final : public IMetadataOperation
{
    AddBlobOperation(std::string path_, StoredObject object_, const std::string & compatible_key_prefix, IDisk & disk_, StoredObjects & objects_to_remove_, bool sync_);

    void execute() override;
    void undo() override;
    void finalize() override;

private:
    const std::string path;
    const StoredObject object;
    const std::string & compatible_key_prefix;
    IDisk & disk;
    StoredObjects & objects_to_remove;
    const bool sync;

    std::unique_ptr<WriteFileOperation> write_operation;
};

struct SetReadonlyFileOperation final : public IMetadataOperation
{
    SetReadonlyFileOperation(std::string path_, const std::string & compatible_key_prefix, IDisk & disk_, bool sync_);

    void execute() override;
    void undo() override;

private:
    const std::string path;
    const std::string & compatible_key_prefix;
    IDisk & disk;
    const bool sync;

    std::unique_ptr<WriteFileOperation> write_operation;
};

struct TruncateMetadataFileOperation final : public IMetadataOperation
{
    TruncateMetadataFileOperation(std::string path_, size_t target_size_, const std::string & compatible_key_prefix, IDisk & disk_, StoredObjects & objects_to_remove_, bool sync_);

    void execute() override;
    void undo() override;
    void finalize() override;

private:
    const std::string path;
    const size_t target_size;
    const std::string & compatible_key_prefix;
    IDisk & disk;
    StoredObjects & objects_to_remove;
    const bool sync;

    std::unique_ptr<WriteFileOperation> write_operation;
    StoredObjects removed_objects;
};

}
