#include <base/pathToString.h>
#include <Disks/DiskObjectStorage/MetadataStorages/PlainRewritable/MetadataStorageFromPlainRewritableObjectStorageOperations.h>
#include <Disks/DiskObjectStorage/MetadataStorages/PlainRewritable/Metadata/FsSnapshot.h>
#include <Disks/DiskObjectStorage/MetadataStorages/PlainRewritable/Metadata/PrefixPath.h>
#include <Disks/DiskObjectStorage/MetadataStorages/PlainRewritable/PlainRewritableLayout.h>
#include <Disks/DiskObjectStorage/MetadataStorages/PlainRewritable/Transactions/Preconditions.h>
#include <Disks/DiskObjectStorage/MetadataStorages/NormalizedPath.h>
#include <Disks/DiskObjectStorage/ObjectStorages/StoredObject.h>
#include <IO/ReadSettings.h>
#include <IO/WriteSettings.h>

#include <algorithm>
#include <filesystem>
#include <ranges>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <fmt/ranges.h>
#include <Poco/Timestamp.h>
#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/LockMemoryExceptionInThread.h>
#include <Common/MemoryTrackerBlockerInThread.h>
#include <Common/SharedLockGuard.h>
#include <Common/logger_useful.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int FILE_DOESNT_EXIST;
    extern const int FILE_ALREADY_EXISTS;
    extern const int DIRECTORY_DOESNT_EXIST;
    extern const int DIRECTORY_ALREADY_EXISTS;
    extern const int INCORRECT_DATA;
    extern const int FAULT_INJECTED;
    extern const int LOGICAL_ERROR;
    extern const int CANNOT_RMDIR;
    extern const int CANNOT_CREATE_DIRECTORY;
    extern const int CORRUPTED_DATA;
    extern const int ABORTED;
    extern const int NOT_IMPLEMENTED;
};

namespace FailPoints
{
    extern const char plain_object_storage_write_fail_on_directory_create[];
    extern const char plain_object_storage_write_fail_on_directory_move[];
    extern const char plain_object_storage_write_fail_on_shared_directory_move_after_first[];
    extern const char plain_object_storage_fail_after_shared_directory_rename[];
    extern const char plain_object_storage_copy_fail_on_file_move[];
    extern const char plain_object_storage_copy_temp_source_file_fail_on_file_move[];
    extern const char plain_object_storage_copy_temp_target_file_fail_on_file_move[];
    extern const char plain_object_storage_fail_after_copy_on_file_move[];
    extern const char plain_object_storage_pause_on_file_copy[];
    extern const char plain_object_storage_pause_before_unlink_file_finalize[];
    extern const char plain_object_storage_pause_before_remove_recursive_finalize[];
    extern const char plain_object_storage_pause_after_remove_recursive_move[];
    extern const char plain_object_storage_pause_before_remove_recursive_metadata[];
    extern const char plain_object_storage_pause_before_conditional_file_list_write[];
    extern const char plain_object_storage_fail_on_finalize[];
}

namespace
{

/// A `prefix.path` object with an explicit file list has a line per file of the directory. The limit is only there
/// because the function that returns the contents together with the ETag takes one.
constexpr size_t MAX_SIZE_OF_DIRECTORY_METADATA = 1ULL << 30;

/// A name of the shape of `generateRemovedName` is garbage only if it is marked as such: the marker object is
/// written before the removal is committed and deleted only after all the objects of the removal are gone.
/// The shape of the name decides nothing by itself, because an older version, which reserved nothing, could
/// have created a name of this shape as ordinary data.
///
/// A marker written with `pending_original_path` belongs to a removal that is not committed yet, see
/// `PlainRewritableLayout::PENDING_TOMBSTONE_PREFIX`.
///
/// `owner` is not empty for an operation under a path shared with other servers, see
/// `PlainRewritableLayout::makeTombstoneOwner`. Every write and the removal of one marker take the same owner.
void writeTombstoneMarkerContent(
    IObjectStorage & object_storage,
    const PlainRewritableLayout & layout,
    const std::string & removed_name,
    const std::string & owner,
    const std::string & content)
{
    StoredObject marker_object(layout.constructTombstoneMarkerKey(removed_name, owner));
    auto buf = object_storage.writeObject(
        marker_object,
        WriteMode::Rewrite,
        /*object_attributes*/ std::nullopt,
        /*buf_size*/ 128,
        /*settings*/ getWriteSettingsForMetadata());

    writeString(content, *buf);
    buf->finalize();
}

void writeTombstoneMarker(
    IObjectStorage & object_storage,
    const PlainRewritableLayout & layout,
    const std::string & removed_name,
    const std::string & owner,
    const std::optional<std::string> & pending_original_path = std::nullopt)
{
    writeTombstoneMarkerContent(
        object_storage,
        layout,
        removed_name,
        owner,
        pending_original_path ? PlainRewritableLayout::makePendingTombstoneContent(*pending_original_path)
                              : PlainRewritableLayout::makeCommittedTombstoneContent(removed_name));
}

/// See `PlainRewritableLayout::PENDING_REPLACE_TOMBSTONE_PREFIX`.
void writePendingReplaceTombstoneMarker(
    IObjectStorage & object_storage,
    const PlainRewritableLayout & layout,
    const std::string & removed_name,
    const std::string & owner,
    const PlainRewritableLayout::PendingReplace & pending_replace)
{
    writeTombstoneMarkerContent(object_storage, layout, removed_name, owner, PlainRewritableLayout::makePendingReplaceTombstoneContent(pending_replace));
}

void removeTombstoneMarker(
    IObjectStorage & object_storage, const PlainRewritableLayout & layout, const std::string & removed_name, const std::string & owner)
{
    object_storage.removeObjectIfExists(StoredObject(layout.constructTombstoneMarkerKey(removed_name, owner)));
}

}

namespace
{

/// What a `prefix.path` object has, and the ETag that a write has to give to replace exactly that object.
struct StoredDirectoryMetadata
{
    PrefixPathContents contents;
    std::string etag;
};

/// The contents and the ETag come from one request, so a write with the ETag replaces the object only if it is the
/// one whose contents the caller has checked.
StoredDirectoryMetadata readDirectoryMetadataWithETag(IObjectStorage & object_storage, const std::string & metadata_object_key)
{
    auto read_settings = getReadSettings();
    read_settings.useForSmallRemoteRead(1024);

    auto stored = object_storage.readSmallObjectAndGetObjectMetadata(StoredObject(metadata_object_key), read_settings, MAX_SIZE_OF_DIRECTORY_METADATA);
    if (stored.metadata.etag.empty())
        throw Exception(
            ErrorCodes::NOT_IMPLEMENTED,
            "Cannot change a directory under a path shared with other servers: "
            "the object storage did not return the ETag of the object '{}'",
            metadata_object_key);

    return {.contents = parsePrefixPath(stored.data), .etag = std::move(stored.metadata.etag)};
}

/// The logical path of a directory as it is written to `prefix.path`.
std::string getLogicalDirectoryPath(const NormalizedPath & directory)
{
    if (directory.empty())
        return "/";
    return pathToGenericString(directory) + "/";
}

/// Whether a `prefix.path` object has a directory as this server has it: under the same name and, in the explicit
/// form, with the same files in the same blobs. In the implicit form the object has only the name: the files of the
/// directory are the blobs that are stored under its prefix.
bool hasDirectoryAsKnown(const PrefixPathContents & stored, const std::string & logical_path, const DirectoryRemoteInfo & known)
{
    if (normalizePath(stored.logical_path) != normalizePath(logical_path)
        || stored.has_explicit_file_list != known.has_explicit_file_list)
        return false;

    if (!known.has_explicit_file_list)
        return true;

    if (stored.files.size() != known.files.size())
        return false;

    for (const auto & file : stored.files)
    {
        const auto it = known.files.find(file.name);
        if (it == known.files.end()
            || it->second.bytes_size != file.bytes_size
            || getBlobKey(known, file.name, it->second) != file.blob_key)
            return false;
    }

    return true;
}

std::string describeFileList(bool has_explicit_file_list, size_t files)
{
    return has_explicit_file_list ? fmt::format("{} files listed explicitly", files) : "no list of files";
}

/// Rewrites the `prefix.path` object of a directory with the given contents (`info`).
///
/// Under a path that this server shares with other servers, the object is replaced only if it is the one that this
/// server has read, and only if it has the directory as this server has it (`replaced_info`): under the same name and
/// with the same list of files, as for a rename of the directory (see
/// `MetadataStorageFromPlainObjectStorageMoveDirectoryOperation::setConditionalOnStoredState`).
///
/// The name: the object has the name of the directory next to the list of its files, so a request that reaches the
/// object storage after another server has started to write there would otherwise give the directory the name that
/// it had for this server (a data part that the other server has attached would be a directory of an unfinished
/// `ATTACH` again).
///
/// The list: such a late request of a server that was the writer before is accepted if this server has not changed the
/// object yet. If this server then wrote the list that it has in memory over the result, the files that the request has
/// added would be gone, and the ones that it has removed would be listed again, without their blobs. So a server that
/// finds another state than it knows changes nothing, gives its writing up (`UndoFence::onStoredStateDiffers`) and
/// reads the object storage again.
///
/// A directory in the implicit form has no list to compare. The first write of a list records the files as this server
/// has them: the blobs that it has listed when it took the path over, and what it has written itself. A blob that
/// another server has put under the prefix after that listing is then not a file of the directory, as if the request
/// had arrived after this write (and it is what has to be: nothing that is acknowledged is written this way to a
/// directory that keeps its name). A blob that another server has removed is missing in either form.
///
/// `may_be_written_already` is for a write that takes an earlier one back, when it is not known whether that one has
/// reached the object storage: the object has either what the earlier write has put there (`replaced_info`), or the
/// directory as it has to be (`info`), and then nothing is written.
void writeDirectoryMetadata(
    IObjectStorage & object_storage,
    const PlainRewritableLayout & layout,
    const NormalizedPath & directory,
    const DirectoryRemoteInfo & info,
    const DirectoryRemoteInfo & replaced_info,
    bool may_be_written_already = false)
{
    auto metadata_object_key = layout.constructDirectoryObjectKey(info.remote_path);
    LOG_TRACE(
        getLogger("MetadataStorageFromPlainRewritableObjectStorage"),
        "Rewriting metadata for directory '{}' with remote path='{}', {} files listed explicitly",
        pathToGenericString(directory),
        metadata_object_key,
        info.has_explicit_file_list ? info.files.size() : 0);

    auto write_settings = getWriteSettings();

    if (auto * undo_fence = UndoFence::getOfCurrentTransactionForSharedDirectory(pathToGenericString(directory)))
    {
        const auto logical_path = getLogicalDirectoryPath(directory);
        const auto stored = readDirectoryMetadataWithETag(object_storage, metadata_object_key);

        if (may_be_written_already && hasDirectoryAsKnown(stored.contents, logical_path, info))
            return;

        if (!hasDirectoryAsKnown(stored.contents, logical_path, replaced_info))
        {
            /// Repeating the write would find the same: this server has to read the object storage again.
            undo_fence->onStoredStateDiffers();

            throw Exception(
                ErrorCodes::ABORTED,
                "Not going to rewrite the list of files of the directory '{}' ({}): the object '{}' has it as '{}' ({}), "
                "or with other files, so another server has changed it under a path that this server shares with other servers",
                logical_path,
                describeFileList(replaced_info.has_explicit_file_list, replaced_info.files.size()),
                metadata_object_key,
                stored.contents.logical_path,
                describeFileList(stored.contents.has_explicit_file_list, stored.contents.files.size()));
        }

        write_settings.object_storage_write_if_match = stored.etag;

        FailPointInjection::pauseFailPoint(FailPoints::plain_object_storage_pause_before_conditional_file_list_write);
    }

    auto buf = object_storage.writeObject(
        StoredObject(metadata_object_key, pathToGenericString(directory)),
        WriteMode::Rewrite,
        /*object_attributes*/ std::nullopt,
        /*buf_size*/ 128,
        /*settings*/ write_settings);

    writeString(serializePrefixPath(getLogicalDirectoryPath(directory), info), *buf);
    buf->finalize();
}

DirectoryRemoteInfo getDirectoryInfoOrThrow(const FsSnapshot & fs_tree, const NormalizedPath & directory)
{
    const auto info = fs_tree.getDirectoryRemoteInfo(pathToGenericString(directory));
    if (!info)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Directory '{}' does not exist or is virtual", pathToGenericString(directory));
    return *info;
}

/// The blob is removed only when its last link is gone. The link count is tracked only for blobs that are referenced,
/// so the count is not decremented for the removed blob: a new blob may appear under the same key later.
std::optional<StoredObject> removeLinkAndGetBlobToRemove(
    FsSnapshot & fs_tree, const PlainRewritableLayout & layout, const std::string & blob_key)
{
    if (fs_tree.getBlobLinkCount(blob_key) == 1)
        return StoredObject(layout.constructBlobObjectKey(blob_key));

    fs_tree.removeBlobLink(blob_key);
    return std::nullopt;
}

/// A listed blob that is missing means metadata and object storage diverged before this transaction.
void copyBlobOfListedFile(
    IObjectStorage & object_storage,
    const std::filesystem::path & path,
    const std::string & remote_path,
    const std::string & remote_path_to,
    const ReadSettings & read_settings,
    const WriteSettings & write_settings)
{
    try
    {
        object_storage.copyObject(StoredObject(remote_path), StoredObject(remote_path_to), read_settings, write_settings);
    }
    catch (...)
    {
        /// Some object storages (Azure) throw their own exception types.
        if (!object_storage.exists(StoredObject(remote_path)))
            throw Exception(
                ErrorCodes::CORRUPTED_DATA,
                "The metadata lists the file '{}', but its blob '{}' does not exist: metadata and object storage diverged "
                "before this transaction. Copying the blob to '{}' failed with: {}",
                path,
                remote_path,
                remote_path_to,
                getCurrentExceptionMessage(/*with_stacktrace=*/ false));

        if (auto * e = current_exception_cast<Exception *>())
            e->addMessage(fmt::format("While copying the blob '{}' of the file '{}' to '{}'", remote_path, path, remote_path_to));
        throw;
    }
}

}

bool isMetadataOnlyMove(
    const FsSnapshot & fs_tree,
    const DirectoryRemoteInfo & directory_from,
    const DirectoryRemoteInfo & directory_to,
    const std::string & blob_key_from,
    const std::optional<std::string> & blob_key_of_existing_target)
{
    /// A directory with the implicit file list cannot lose a file whose blob stays under its prefix (the blob would be discovered
    /// as a file again), nor gain a file whose blob lives elsewhere. And a shared blob cannot be moved or overwritten.
    return directory_from.has_explicit_file_list
        || directory_to.has_explicit_file_list
        || fs_tree.getBlobLinkCount(blob_key_from) > 1
        || (blob_key_of_existing_target && fs_tree.getBlobLinkCount(*blob_key_of_existing_target) > 1);
}

MetadataStorageFromPlainObjectStorageValidatePreconditionsOperation::MetadataStorageFromPlainObjectStorageValidatePreconditionsOperation(
    std::shared_ptr<Preconditions> preconditions_,
    std::shared_ptr<FsSnapshot> fs_tree_)
    : preconditions(std::move(preconditions_))
    , fs_tree(std::move(fs_tree_))
{
}

void MetadataStorageFromPlainObjectStorageValidatePreconditionsOperation::execute()
{
    preconditions->runChecks(fs_tree);
}

MetadataStorageFromPlainObjectStoragePublishOperation::MetadataStorageFromPlainObjectStoragePublishOperation(
    std::shared_ptr<FsSnapshot> fs_tree_,
    FsMetadata & fs_,
    std::shared_ptr<IObjectStorage> object_storage_,
    std::shared_ptr<PlainRewritableLayout> layout_,
    StoredObjects & removed_objects_)
    : fs_tree(std::move(fs_tree_))
    , fs(fs_)
    , object_storage(std::move(object_storage_))
    , layout(std::move(layout_))
    , removed_objects(removed_objects_)
{
}

void MetadataStorageFromPlainObjectStoragePublishOperation::execute()
{
    /// A transaction that removes a link to a shared blob does not exclude the transactions removing the other links
    /// to it, because they lock only the paths of their own files. Each of them may see the other link left and keep
    /// the blob, so the last link is found only here, where the publications are serialized.
    for (const auto & blob_key : fs.applyJournal(fs_tree->getJournal()))
        unlinked_blobs.emplace_back(layout->constructBlobObjectKey(blob_key));
}

void MetadataStorageFromPlainObjectStoragePublishOperation::finalize()
{
    if (unlinked_blobs.empty())
        return;

    LOG_TRACE(getLogger("MetadataStorageFromPlainObjectStoragePublishOperation"),
        "Removing {} blobs whose last links were removed by concurrent transactions", unlinked_blobs.size());
    object_storage->removeObjectsIfExist(unlinked_blobs);
    removed_objects.append_range(unlinked_blobs);
}

MetadataStorageFromPlainObjectStorageCreateDirectoryOperation::MetadataStorageFromPlainObjectStorageCreateDirectoryOperation(
    bool recursive_,
    std::filesystem::path path_,
    std::string directory_remote_path_,
    std::shared_ptr<FsSnapshot> fs_tree_,
    std::shared_ptr<IObjectStorage> object_storage_,
    std::shared_ptr<PlainRewritableLayout> layout_,
    std::shared_ptr<PlainRewritableMetrics> metrics_)
    : recursive(recursive_)
    , path(std::move(path_))
    , directory_remote_path(std::move(directory_remote_path_))
    , fs_tree(std::move(fs_tree_))
    , object_storage(std::move(object_storage_))
    , layout(std::move(layout_))
    , metrics(std::move(metrics_))
{
    chassert(path.empty() || pathToGenericString(path).ends_with('/'));
    chassert(metrics);
}

void MetadataStorageFromPlainObjectStorageCreateDirectoryOperation::execute()
{
    if (fs_tree->getDirectoryRemoteInfo(pathToGenericString(path)))
        return;

    if (fs_tree->existsFile(pathToGenericString(path)))
        throw Exception(ErrorCodes::CANNOT_CREATE_DIRECTORY, "File '{}' already exists", path.parent_path());

    if (!recursive)
        if (!fs_tree->existsDirectory(pathToGenericString(path.parent_path().parent_path())))
            throw Exception(ErrorCodes::DIRECTORY_DOESNT_EXIST, "Directory '{}' does not exist", path.parent_path().parent_path());

    auto metadata_object_key = layout->constructDirectoryObjectKey(directory_remote_path);

    if (fs_tree->existsDirectory(pathToGenericString(path)))
        LOG_TRACE(
            getLogger("MetadataStorageFromPlainObjectStorageCreateDirectoryOperation"),
            "Materializing virtual directory '{}' with remote path='{}'",
            path,
            metadata_object_key);
    else
        LOG_TRACE(
            getLogger("MetadataStorageFromPlainObjectStorageCreateDirectoryOperation"),
            "Creating metadata for directory '{}' with remote path='{}'",
            path,
            metadata_object_key);

    auto metadata_object = StoredObject(metadata_object_key, pathToGenericString(path));

    write_attempted = true;
    auto buf = object_storage->writeObject(
        metadata_object,
        WriteMode::Rewrite,
        /*object_attributes*/ std::nullopt,
        /*buf_size*/ 128,
        /*settings*/ getWriteSettings());

    writeString(pathToGenericString(path), *buf);
    fiu_do_on(FailPoints::plain_object_storage_write_fail_on_directory_create, {
        throw Exception(ErrorCodes::FAULT_INJECTED, "Injecting fault when creating '{}' directory", path);
    });
    buf->finalize();

    ProfileEvents::increment(metrics->directory_created);
    auto metadata = object_storage->getObjectMetadata(metadata_object.remote_path, /*with_tags=*/ false);
    fs_tree->recordDirectoryPath(pathToGenericString(path), DirectoryRemoteInfo{directory_remote_path, metadata.etag, metadata.last_modified.epochTime(), {}});
}

void MetadataStorageFromPlainObjectStorageCreateDirectoryOperation::undo()
{
    auto log = getLogger("MetadataStorageFromPlainObjectStorageCreateDirectoryOperation");
    LOG_TRACE(log, "Reversing directory creation for path '{}'", path);

    if (!write_attempted)
        return;

    undoWithRetries(log, fmt::format("remove the metadata of the directory '{}'", path), [&]
    {
        auto metadata_object_key = layout->constructDirectoryObjectKey(directory_remote_path);
        object_storage->removeObjectIfExists(StoredObject(metadata_object_key, pathToGenericString(path)));
    });
}

MetadataStorageFromPlainObjectStorageMoveDirectoryOperation::MetadataStorageFromPlainObjectStorageMoveDirectoryOperation(
    std::filesystem::path path_from_,
    std::filesystem::path path_to_,
    std::shared_ptr<FsSnapshot> fs_tree_,
    std::shared_ptr<IObjectStorage> object_storage_,
    std::shared_ptr<PlainRewritableLayout> layout_,
    std::shared_ptr<PlainRewritableMetrics> metrics_)
    : path_from(std::move(path_from_))
    , path_to(std::move(path_to_))
    , fs_tree(std::move(fs_tree_))
    , object_storage(std::move(object_storage_))
    , layout(std::move(layout_))
    , metrics(std::move(metrics_))
{
    chassert(path_from.empty() || pathToGenericString(path_from).ends_with('/'));
    chassert(path_to.empty() || pathToGenericString(path_to).ends_with('/'));
    chassert(metrics);
}

std::unique_ptr<WriteBufferFromFileBase> MetadataStorageFromPlainObjectStorageMoveDirectoryOperation::createWriteBuf(
    const DirectoryRemoteInfo & remote_info, std::optional<std::string> expected_logical_path)
{
    auto metadata_object_key = layout->constructDirectoryObjectKey(remote_info.remote_path);
    StoredObject metadata_object(metadata_object_key);
    auto write_settings = getWriteSettings();

    if (expected_logical_path && conditional_on_stored_state)
    {
        chassert(expected_logical_path.value().ends_with('/'));

        /// The write below replaces the object only if it is the one that is checked here. The object must have the
        /// directory as this server has it, with its list of files: the rename writes the list that this server has in
        /// memory next to the new name (see `writeDirectoryMetadata`).
        const auto stored = readDirectoryMetadataWithETag(*object_storage, metadata_object_key);
        const auto & parsed = stored.contents;
        if (!hasDirectoryAsKnown(parsed, expected_logical_path.value(), remote_info))
        {
            /// Repeating the rename would find the same: this server has to read the object storage again.
            if (undo_fence)
                undo_fence->onStoredStateDiffers();

            throw Exception(
                ErrorCodes::ABORTED,
                "Not going to rename the directory '{}' ({}): the object '{}' has it as '{}' ({}), or with other files, "
                "so another server has changed it under a path that this server shares with other servers",
                expected_logical_path.value(),
                describeFileList(remote_info.has_explicit_file_list, remote_info.files.size()),
                metadata_object_key,
                parsed.logical_path,
                describeFileList(parsed.has_explicit_file_list, parsed.files.size()));
        }

        write_settings.object_storage_write_if_match = stored.etag;
    }
    else if (expected_logical_path)
    {
        chassert(expected_logical_path.value().ends_with('/'));
        LockMemoryExceptionInThread temporarily_lock_exceptions;

        std::string data;
        auto read_settings = getReadSettings();
        read_settings.useForSmallRemoteRead(1024);

        auto read_buf = object_storage->readObject(metadata_object, read_settings);
        readStringUntilEOF(data, *read_buf);
        const auto parsed = parsePrefixPath(data);
        if (normalizePath(parsed.logical_path) != normalizePath(expected_logical_path.value())
            || parsed.has_explicit_file_list != remote_info.has_explicit_file_list)
            throw Exception(
                ErrorCodes::INCORRECT_DATA,
                "Incorrect data for object key {}, expected logical path {} (explicit file list: {}), got {} (explicit file list: {})",
                metadata_object_key,
                expected_logical_path.value(),
                remote_info.has_explicit_file_list,
                parsed.logical_path,
                parsed.has_explicit_file_list);
    }

    auto write_buf = object_storage->writeObject(
        metadata_object,
        WriteMode::Rewrite,
        /*object_attributes*/ std::nullopt,
        /*buf_size*/ 128,
        /*settings*/ write_settings);

    return write_buf;
}

void MetadataStorageFromPlainObjectStorageMoveDirectoryOperation::rewriteSingleDirectory(
    const std::filesystem::path & from, const std::filesystem::path & to, const DirectoryRemoteInfo & remote_info, WriteBuffer & buffer,
    const std::unordered_map<std::string, FileRemoteInfo> & kept_files)
{
    LOG_TRACE(getLogger("MetadataStorageFromPlainObjectStorageMoveDirectoryOperation"), "Rewriting '{}' to '{}'", from, to);

    writeString(serializePrefixPath(pathToGenericString(to), remote_info, kept_files), buffer);
    buffer.finalize();

    LOG_TRACE(getLogger("MetadataStorageFromPlainObjectStorageMoveDirectoryOperation"), "Updated '{}' to '{}'", from, to);
}

void MetadataStorageFromPlainObjectStorageMoveDirectoryOperation::execute()
{
#ifdef DEBUG_OR_SANITIZER_BUILD
    constexpr bool validate_content = true;
#else
    constexpr bool validate_content = false;
#endif

    if (!fs_tree->existsDirectory(pathToGenericString(path_from)))
        throw Exception(ErrorCodes::DIRECTORY_DOESNT_EXIST, "Directory '{}' does not exist", path_from);
    else if (fs_tree->existsDirectory(pathToGenericString(path_to)))
        throw Exception(ErrorCodes::DIRECTORY_ALREADY_EXISTS, "Directory '{}' already exists", path_to);
    else if (normalizePath(pathToGenericString(path_from)).empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Can't move root folder");

    from_tree_info = fs_tree->getSubtreeRemoteInfo(pathToGenericString(path_from));

    /// The directories of the subtree are renamed one by one, the deepest first and the directory itself last
    /// (`getSubtreeRemoteInfo` gives it under the empty key). Until the last request, the directory has its old name,
    /// so no server takes it under the new one: the renames of its subdirectories can still be reversed if a later
    /// request fails. Only the request that renames the directory itself is the one after which the transaction
    /// is not reversed (see `UndoFence::onDirectoryRename`). A directory that is virtual itself has no object with its
    /// name, so there every request gives a part of it the new name.
    /// A request after which the transaction is not reversed must not be left unfinished either, or the directory
    /// would keep its old name while everything inside it has the new paths: see `finishWithRetries` below.
    VectorWithMemoryTracking<std::string> subdirs_in_order;
    subdirs_in_order.reserve(from_tree_info.size());
    for (const auto & [subdir, _] : from_tree_info)
        subdirs_in_order.push_back(subdir);
    std::ranges::sort(subdirs_in_order, [](const std::string & lhs, const std::string & rhs)
    {
        const auto depth = [](const std::string & subdir)
        {
            return subdir.empty() ? 0 : std::ranges::count(subdir, '/') + 1;
        };
        const auto lhs_depth = depth(lhs);
        const auto rhs_depth = depth(rhs);
        return lhs_depth != rhs_depth ? lhs_depth > rhs_depth : lhs < rhs;
    });

    const auto root_info = from_tree_info.find("");
    const bool root_is_virtual = root_info == from_tree_info.end() || !root_info->second.has_value();
    attempted_subdirs.reserve(subdirs_in_order.size());

    for (const auto & subdir : subdirs_in_order)
    {
        const auto & remote_info = from_tree_info.at(subdir);
        auto sub_path_to = path_to / pathFromString(subdir) / "";
        auto sub_path_from = path_from / pathFromString(subdir) / "";

        if (!remote_info.has_value())
        {
            LOG_TRACE(getLogger("MetadataStorageFromPlainObjectStorageMoveDirectoryOperation"), "Directory '{}' is virtual will not update in object storage", sub_path_from);
            continue;
        }

        /// An unconditional write may change the marker already when its buffer is created (a local object storage
        /// opens and truncates the file), so the marker is written back by `undo` from here on, also when the buffer
        /// or a fault below throws. Writing the old contents back over an unchanged marker does no harm. The vector is
        /// reserved above, so the addition does not throw.
        const bool reversed_before_write = !conditional_on_stored_state;
        if (reversed_before_write)
            attempted_subdirs.push_back(subdir);

        auto write_buf = createWriteBuf(
            remote_info.value(),
            /*expected_logical_path*/ validate_content || conditional_on_stored_state ? std::make_optional(pathToGenericString(sub_path_from)) : std::nullopt);

        /// Forward pass only: the reversal rewrites markers through the same helper, and a fault that never stops
        /// firing cannot be retried to an end.
        fiu_do_on(FailPoints::plain_object_storage_write_fail_on_directory_move,
        {
            throw Exception(
                ErrorCodes::FAULT_INJECTED, "Injecting fault when moving from '{}' to '{}'", sub_path_from, sub_path_to);
        });

        /// The same for a rename under a path that this server shares with other servers, but only after a directory
        /// of the subtree has got its new path: the rename stops in the middle.
        if (rename_attempted && conditional_on_stored_state)
        {
            fiu_do_on(FailPoints::plain_object_storage_write_fail_on_shared_directory_move_after_first,
            {
                throw Exception(
                    ErrorCodes::FAULT_INJECTED, "Injecting fault when moving from '{}' to '{}' after a part of the subtree was moved",
                    sub_path_from, sub_path_to);
            });
        }

        /// After the faults above, which fail before anything is sent: see `setUndoFence`.
        const bool gives_directory_its_new_name = !is_move_of_removal && (subdir.empty() || root_is_virtual);
        if (undo_fence && gives_directory_its_new_name)
            undo_fence->onDirectoryRename();
        rename_attempted = true;
        if (!reversed_before_write)
            attempted_subdirs.push_back(subdir);

        const auto file_list_to_write = file_lists_to_write.find(subdir);
        const auto & info_to_write = file_list_to_write == file_lists_to_write.end() ? remote_info.value() : file_list_to_write->second;

        /// The files of the directory that are not in the list to write are recorded apart from it (see `PrefixPath.h`):
        /// if the process dies before the removal is committed, the directory gets its path back with all its files.
        std::unordered_map<std::string, FileRemoteInfo> kept_files;
        if (file_list_to_write != file_lists_to_write.end())
        {
            for (const auto & [file_name, file_info] : remote_info->files)
                if (!info_to_write.files.contains(file_name))
                    kept_files.emplace(file_name, file_info);
        }

        /// Under a path that this server shares with other servers the transaction is not reversed from here.
        const bool is_not_reversed_anymore = conditional_on_stored_state && undo_fence && gives_directory_its_new_name;

        bool request_failed = false;
        try
        {
            try
            {
                rewriteSingleDirectory(sub_path_from, sub_path_to, info_to_write, *write_buf, kept_files);

                /// The request has reached the object storage, and this server does not know it.
                if (is_not_reversed_anymore)
                {
                    fiu_do_on(FailPoints::plain_object_storage_fail_after_shared_directory_rename,
                    {
                        throw Exception(
                            ErrorCodes::FAULT_INJECTED, "Injecting fault after the directory '{}' was renamed to '{}'", sub_path_from, sub_path_to);
                    });
                }
            }
            catch (Exception & e)
            {
                if (conditional_on_stored_state)
                    e.addMessage(
                        "While renaming the directory '{}' to '{}' under a path shared with other servers: "
                        "the object storage refuses the rename if another server has changed the directory meanwhile",
                        pathToGenericString(sub_path_from),
                        pathToGenericString(sub_path_to));
                throw;
            }
        }
        catch (...)
        {
            if (!is_not_reversed_anymore || getCurrentExceptionCode() == ErrorCodes::LOGICAL_ERROR)
                throw;

            tryLogCurrentException(
                getLogger("MetadataStorageFromPlainObjectStorageMoveDirectoryOperation"),
                fmt::format("The request that renames the directory '{}' to '{}' has failed, and the rename is going to be finished",
                    pathToGenericString(sub_path_from), pathToGenericString(sub_path_to)));

            /// The request is made anew, so nothing more is written to the buffer of the failed one. It does nothing
            /// if the buffer is finalized (the failure was after the write) or canceled (the write has failed).
            write_buf->cancel();
            request_failed = true;
        }

        /// The failed request may have reached the object storage, or may reach it later, and the rename is not going
        /// to be reversed. Leaving it here would leave the directory without its new name while everything inside it
        /// has the new paths, so the request is repeated for as long as this server is the writer of the path, unless
        /// the object has the new name already. If another server has changed the object, it is that server that
        /// reads the object storage as it is.
        if (request_failed)
        {
            finishWithRetries(
                getLogger("MetadataStorageFromPlainObjectStorageMoveDirectoryOperation"),
                fmt::format("finish the rename of the directory '{}' to '{}'", pathToGenericString(sub_path_from), pathToGenericString(sub_path_to)),
                [&] { moveSingleDirectoryIfStoredAs(sub_path_from, remote_info.value(), sub_path_to, info_to_write); });
        }
    }

    fs_tree->moveDirectory(pathToGenericString(path_from), pathToGenericString(path_to));
}

void MetadataStorageFromPlainObjectStorageMoveDirectoryOperation::setFileListsToWrite(
    UnorderedMapWithMemoryTracking<std::string, DirectoryRemoteInfo> file_lists_to_write_)
{
    file_lists_to_write = std::move(file_lists_to_write_);
}

void MetadataStorageFromPlainObjectStorageMoveDirectoryOperation::undo()
{
    auto log = getLogger("MetadataStorageFromPlainObjectStorageMoveDirectoryOperation");

    /// A conditional rename that sent no request has changed nothing. What it has found in the object storage may
    /// differ from what this server knows (that is why it has stopped), so the old logical paths are not written back:
    /// the directories may have their new names from another server.
    if (conditional_on_stored_state && !rename_attempted)
        return;

    LOG_TRACE(log, "Reversing directory move from '{}' to '{}'", path_from, path_to);

    /// Only the markers that `execute` has started to rewrite are written back, in the reverse order. A marker that
    /// `execute` never reached has the old logical path, and under a path shared with other servers a write of it
    /// could reach the object storage after another server has changed it.
    for (const auto & subdir : attempted_subdirs | std::views::reverse)
    {
        auto sub_path_to = path_to / pathFromString(subdir) / "";
        auto sub_path_from = path_from / pathFromString(subdir) / "";
        const auto & remote_info = from_tree_info.at(subdir);

        undoWithRetries(log, fmt::format("restore the metadata of the directory '{}'", sub_path_from), [&]
        {
            if (conditional_on_stored_state)
            {
                /// For the same reason a marker that `execute` has started to rewrite is written back only if it is
                /// what `execute` has written, and only over the object that was read. If the request of `execute`
                /// has not reached the object storage, the marker has the old logical path, and nothing is written.
                const auto file_list_written = file_lists_to_write.find(subdir);
                moveSingleDirectoryIfStoredAs(
                    sub_path_to, file_list_written == file_lists_to_write.end() ? remote_info.value() : file_list_written->second,
                    sub_path_from, remote_info.value());
                return;
            }

            auto write_buf = createWriteBuf(remote_info.value(), /*expected_logical_path*/std::nullopt);
            rewriteSingleDirectory(sub_path_to, sub_path_from, remote_info.value(), *write_buf);
        });
    }
}

void MetadataStorageFromPlainObjectStorageMoveDirectoryOperation::moveSingleDirectoryIfStoredAs(
    const std::filesystem::path & current_path, const DirectoryRemoteInfo & current_info,
    const std::filesystem::path & target_path, const DirectoryRemoteInfo & target_info)
{
    const auto metadata_object_key = layout->constructDirectoryObjectKey(current_info.remote_path);
    const auto stored = readDirectoryMetadataWithETag(*object_storage, metadata_object_key);

    /// The directory is as it has to be: no request has changed it, or an earlier request for the same has reached
    /// the object storage.
    if (hasDirectoryAsKnown(stored.contents, pathToGenericString(target_path), target_info))
        return;

    if (!hasDirectoryAsKnown(stored.contents, pathToGenericString(current_path), current_info))
    {
        /// Neither what this server expects nor what it is going to write: it has to read the object storage again.
        if (undo_fence)
            undo_fence->onStoredStateDiffers();

        throw Exception(
            ErrorCodes::ABORTED,
            "Not going to give the directory '{}' the path '{}': the object '{}' has it as '{}' ({}), or with other files, "
            "so another server has changed it under a path that this server shares with other servers",
            pathToGenericString(current_path),
            pathToGenericString(target_path),
            metadata_object_key,
            stored.contents.logical_path,
            describeFileList(stored.contents.has_explicit_file_list, stored.contents.files.size()));
    }

    /// Only the object that was checked is replaced, like in `execute`.
    auto write_settings = getWriteSettings();
    write_settings.object_storage_write_if_match = stored.etag;

    auto write_buf = object_storage->writeObject(
        StoredObject(metadata_object_key),
        WriteMode::Rewrite,
        /*object_attributes*/ std::nullopt,
        /*buf_size*/ 128,
        /*settings*/ write_settings);

    rewriteSingleDirectory(current_path, target_path, target_info, *write_buf);
}

MetadataStorageFromPlainObjectStorageRemoveDirectoryOperation::MetadataStorageFromPlainObjectStorageRemoveDirectoryOperation(
    std::filesystem::path path_,
    std::shared_ptr<FsSnapshot> fs_tree_,
    std::shared_ptr<IObjectStorage> object_storage_,
    std::shared_ptr<PlainRewritableLayout> layout_,
    std::shared_ptr<PlainRewritableMetrics> metrics_)
    : path(std::move(path_))
    , fs_tree(std::move(fs_tree_))
    , object_storage(std::move(object_storage_))
    , layout(std::move(layout_))
    , metrics(std::move(metrics_))
{
    chassert(path.empty() || pathToGenericString(path).ends_with('/'));
    chassert(metrics);
}

void MetadataStorageFromPlainObjectStorageRemoveDirectoryOperation::execute()
{
    if (!fs_tree->existsDirectory(pathToGenericString(path)))
        throw Exception(ErrorCodes::DIRECTORY_DOESNT_EXIST, "Directory '{}' does not exist", path);
    else if (auto children = fs_tree->listDirectory(pathToGenericString(path)); !children.empty())
        throw Exception(ErrorCodes::CANNOT_RMDIR, "Directory '{}' is not empty. Children: [{}]", path, fmt::join(children, ", "));
    else if (normalizePath(pathToGenericString(path)).empty())
        return;

    if (removal_under_shared_path)
    {
        LOG_TRACE(getLogger("MetadataStorageFromPlainObjectStorageRemoveDirectoryOperation"),
            "Removing directory '{}' if the object storage has it as this server knows it", path);

        removal_under_shared_path->execute();
        ProfileEvents::increment(metrics->directory_removed);
        return;
    }

    info = getDirectoryInfoOrThrow(*fs_tree, normalizePath(pathToGenericString(path)));

    LOG_TRACE(getLogger("MetadataStorageFromPlainObjectStorageRemoveDirectoryOperation"), "Removing directory '{}'", path);

    remove_attempted = true;
    auto metadata_object_key = layout->constructDirectoryObjectKey(info.remote_path);
    const auto path_string = pathToGenericString(path);
    auto metadata_object = StoredObject(/*remote_path*/ metadata_object_key, path_string, path_string.length());
    object_storage->removeObjectIfExists(metadata_object);

    fs_tree->removeDirectory(pathToGenericString(path));
    ProfileEvents::increment(metrics->directory_removed);
}

void MetadataStorageFromPlainObjectStorageRemoveDirectoryOperation::undo()
{
    if (removal_under_shared_path)
    {
        /// It does nothing if `execute` has not started the removal.
        removal_under_shared_path->undo();
        return;
    }

    if (!remove_attempted)
        return;

    auto log = getLogger("MetadataStorageFromPlainObjectStorageRemoveDirectoryOperation");
    LOG_TRACE(log, "Reversing directory removal for '{}'", path);

    undoWithRetries(log, fmt::format("restore the metadata of the directory '{}'", path), [&]
    {
        auto metadata_object_key = layout->constructDirectoryObjectKey(info.remote_path);
        auto metadata_object = StoredObject(metadata_object_key, pathToGenericString(path));

        auto buf = object_storage->writeObject(
            metadata_object,
            WriteMode::Rewrite,
            /*object_attributes*/ std::nullopt,
            /*buf_size*/ 128,
            /*settings*/ DB::getWriteSettings());
        writeString(serializePrefixPath(pathToGenericString(path), info), *buf);
        buf->finalize();
    });
}

void MetadataStorageFromPlainObjectStorageRemoveDirectoryOperation::finalize()
{
    /// The object of the directory is deleted here, when the transaction is committed. It does nothing if `execute`
    /// has not started the removal.
    if (removal_under_shared_path)
        removal_under_shared_path->finalize();
}

MetadataStorageFromPlainObjectStorageWriteFileOperation::MetadataStorageFromPlainObjectStorageWriteFileOperation(
    std::string path_,
    StoredObject object_,
    std::string blob_key_,
    std::shared_ptr<FsSnapshot> fs_tree_,
    std::shared_ptr<IObjectStorage> object_storage_,
    std::shared_ptr<PlainRewritableLayout> layout_,
    std::shared_ptr<PlainRewritableMetrics> metrics_,
    StoredObjects & removed_objects_)
    : path(pathFromString(path_))
    , object(std::move(object_))
    , blob_key(std::move(blob_key_))
    , fs_tree(std::move(fs_tree_))
    , object_storage(std::move(object_storage_))
    , layout(std::move(layout_))
    , metrics(std::move(metrics_))
    , removed_objects(removed_objects_)
{
    chassert(metrics);
}

void MetadataStorageFromPlainObjectStorageWriteFileOperation::execute()
{
    LOG_TEST(getLogger("MetadataStorageFromPlainObjectStorageWriteFileOperation"), "Creating metadata for a file '{}', size: {}, blob key: '{}'", path, object.bytes_size, blob_key);

    const auto normalized_path = normalizePath(pathToGenericString(path));
    const auto directory = normalized_path.parent_path();
    const auto file_name = pathToGenericString(normalized_path.filename());

    auto directory_info = getDirectoryInfoOrThrow(*fs_tree, directory);
    const std::string default_blob_key = getDefaultBlobKey(directory_info.remote_path, file_name);
    /// `generateObjectKeyForPath` chose the key: the default location `<remote path>/<file name>` for an implicit
    /// directory or a fresh name, and a random name when the file already exists in an explicit directory or shares
    /// its blob (so a new file never clobbers a blob still linked from elsewhere).
    const std::string new_blob_key = blob_key.empty() ? default_blob_key : blob_key;

    if (const auto it = directory_info.files.find(file_name); it != directory_info.files.end())
    {
        const auto existing_blob_key = getBlobKey(directory_info, file_name, it->second);
        /// Rewriting a file to a new blob drops the link to the old one; the old blob is removed if it was the last link.
        /// When the key is reused (an in-place overwrite in the default location) the caller has already replaced the
        /// blob's content, so there is nothing to remove and the link count is unchanged.
        if (existing_blob_key != new_blob_key)
            replaced_blob = removeLinkAndGetBlobToRemove(*fs_tree, *layout, existing_blob_key);

        fs_tree->removeFile(pathToGenericString(path));
    }

    fs_tree->recordFile(pathToGenericString(path), FileRemoteInfo{.bytes_size = object.bytes_size, .last_modified = std::time(nullptr), .blob_key = new_blob_key});

    /// An explicit directory does not list its blobs, so the new file must be added to `prefix.path`. A blob outside
    /// of the default location cannot be discovered by listing either, so it forces the directory to the explicit form.
    if (!directory_info.has_explicit_file_list && new_blob_key == default_blob_key)
        return;

    previous_directory_info = directory_info;
    fs_tree->markDirectoryExplicit(pathToGenericString(directory));
    written_directory_info = getDirectoryInfoOrThrow(*fs_tree, directory);

    prefix_path_written = true;
    writeDirectoryMetadata(*object_storage, *layout, directory, written_directory_info.value(), /*replaced_info=*/ previous_directory_info.value());
}

void MetadataStorageFromPlainObjectStorageWriteFileOperation::undo()
{
    if (!prefix_path_written)
        return;

    LOG_TRACE(getLogger("MetadataStorageFromPlainObjectStorageWriteFileOperation"), "Reversing the metadata rewrite for the directory of '{}'", path);
    undoWithRetries(getLogger("MetadataStorageFromPlainObjectStorageWriteFileOperation"), fmt::format("restore the metadata of the directory of '{}'", path), [&]
    {
        writeDirectoryMetadata(
            *object_storage, *layout, normalizePath(pathToGenericString(path)).parent_path(), previous_directory_info.value(),
            /*replaced_info=*/ written_directory_info.value(), /*may_be_written_already=*/ true);
    });
}

void MetadataStorageFromPlainObjectStorageWriteFileOperation::finalize()
{
    if (!replaced_blob)
        return;

    LOG_TRACE(getLogger("MetadataStorageFromPlainObjectStorageWriteFileOperation"), "Removing the replaced blob '{}' of the file '{}'", replaced_blob->remote_path, path);
    object_storage->removeObjectIfExists(*replaced_blob);
    removed_objects.push_back(*replaced_blob);
}

MetadataStorageFromPlainObjectStorageUnlinkMetadataFileOperation::MetadataStorageFromPlainObjectStorageUnlinkMetadataFileOperation(
    std::filesystem::path path_,
    bool if_exists_,
    std::shared_ptr<FsSnapshot> fs_tree_,
    std::shared_ptr<IObjectStorage> object_storage_,
    std::shared_ptr<PlainRewritableLayout> layout_,
    std::shared_ptr<PlainRewritableMetrics> metrics_,
    std::string tombstone_owner_,
    StoredObjects & removed_objects_)
    : path(std::move(path_))
    , if_exists(if_exists_)
    , fs_tree(std::move(fs_tree_))
    , object_storage(object_storage_)
    , layout(std::move(layout_))
    , metrics(std::move(metrics_))
    , tombstone_owner(std::move(tombstone_owner_))
    , removed_objects(removed_objects_)
{
    chassert(metrics);
}

void MetadataStorageFromPlainObjectStorageUnlinkMetadataFileOperation::execute()
{
    LOG_TEST(
        getLogger("MetadataStorageFromPlainObjectStorageUnlinkMetadataFileOperation"),
        "Unlinking metadata for a write '{}'",
        path);

    if (!fs_tree->existsFile(pathToGenericString(path)))
    {
        if (if_exists)
            return;

        throw Exception(ErrorCodes::FILE_DOESNT_EXIST, "File '{}' does not exist", path);
    }

    const auto normalized_path = normalizePath(pathToGenericString(path));
    const auto directory = normalized_path.parent_path();
    const auto file_name = pathToGenericString(normalized_path.filename());

    auto directory_info = getDirectoryInfoOrThrow(*fs_tree, directory);
    const auto blob_key = getBlobKey(directory_info, file_name, directory_info.files.at(file_name));

    if (directory_info.has_explicit_file_list || fs_tree->getBlobLinkCount(blob_key) > 1)
    {
        /// The file is dropped from the explicit file list; the blob stays until the last link is gone, and is removed after the commit.
        previous_directory_info = directory_info;

        fs_tree->removeFile(pathToGenericString(path));
        blob_to_remove = removeLinkAndGetBlobToRemove(*fs_tree, *layout, blob_key);
        fs_tree->markDirectoryExplicit(pathToGenericString(directory));
        written_directory_info = getDirectoryInfoOrThrow(*fs_tree, directory);

        prefix_path_written = true;
        writeDirectoryMetadata(*object_storage, *layout, directory, written_directory_info.value(), /*replaced_info=*/ previous_directory_info.value());
        return;
    }

    remote_source_path = layout->constructBlobObjectKey(blob_key);
    tmp_name = PlainRewritableLayout::generateRemovedName();
    remote_tmp_path = layout->constructFileObjectKey(PlainRewritableLayout::ROOT_DIRECTORY_TOKEN, tmp_name);

    copy_attempted = true;

    /// The marker has to be there before the backup copy exists, so that a load never sees the copy unmarked.
    writeTombstoneMarker(*object_storage, *layout, tmp_name, tombstone_owner);

    copyBlobOfListedFile(*object_storage, path, remote_source_path, remote_tmp_path, getReadSettings(), getWriteSettings());

    remove_attempted = true;
    object_storage->removeObjectIfExists(StoredObject(remote_source_path));

    fs_tree->removeFile(pathToGenericString(path));
}

void MetadataStorageFromPlainObjectStorageUnlinkMetadataFileOperation::undo()
{
    if (prefix_path_written)
    {
        LOG_TRACE(getLogger("MetadataStorageFromPlainObjectStorageUnlinkMetadataFileOperation"), "Reversing the metadata rewrite for the directory of '{}'", path);
        undoWithRetries(getLogger("MetadataStorageFromPlainObjectStorageUnlinkMetadataFileOperation"), fmt::format("restore the metadata of the directory of '{}'", path), [&]
        {
            writeDirectoryMetadata(
                *object_storage, *layout, normalizePath(pathToGenericString(path)).parent_path(), previous_directory_info.value(),
                /*replaced_info=*/ written_directory_info.value(), /*may_be_written_already=*/ true);
        });
        return;
    }

    if (!copy_attempted)
        return;

    auto log = getLogger("MetadataStorageFromPlainObjectStorageUnlinkMetadataFileOperation");

    /// The temporary copy is dropped in a later stage, so a failure never strands the restore.
    if (remove_attempted)
    {
        undoWithRetries(log, fmt::format("restore the blob of the file '{}'", path), [&]
        {
            if (object_storage->exists(StoredObject(remote_source_path)))
                return;

            if (!object_storage->exists(StoredObject(remote_tmp_path)))
                throw Exception(
                    ErrorCodes::CORRUPTED_DATA,
                    "Cannot restore the blob of the file '{}': it is absent both under its own key '{}' and under the "
                    "temporary key '{}' the removal copied it to",
                    path,
                    remote_source_path,
                    remote_tmp_path);

            object_storage->copyObject(StoredObject(remote_tmp_path), StoredObject(remote_source_path), getReadSettings(), getWriteSettings());
        });
    }

    undoWithRetries(log, fmt::format("remove the temporary copy of the blob of the file '{}'", path), [&]
    {
        object_storage->removeObjectIfExists(StoredObject(remote_tmp_path));
    });

    /// The marker outlives the objects it marks, so that a process that dies in the middle of this always
    /// leaves either nothing or a marked leftover, never an unmarked one.
    undoWithRetries(log, fmt::format("remove the tombstone marker of the temporary copy of the blob of the file '{}'", path), [&]
    {
        removeTombstoneMarker(*object_storage, *layout, tmp_name, tombstone_owner);
    });
}

void MetadataStorageFromPlainObjectStorageUnlinkMetadataFileOperation::finalize()
{
    FailPointInjection::pauseFailPoint(FailPoints::plain_object_storage_pause_before_unlink_file_finalize);

    if (blob_to_remove)
    {
        LOG_TRACE(getLogger("MetadataStorageFromPlainObjectStorageUnlinkMetadataFileOperation"), "Removing the blob '{}' of the unlinked file '{}'", blob_to_remove->remote_path, path);
        object_storage->removeObjectIfExists(*blob_to_remove);
        removed_objects.push_back(*blob_to_remove);
    }

    if (copy_attempted)
    {
        fiu_do_on(FailPoints::plain_object_storage_fail_on_finalize, {
            throw Exception(ErrorCodes::FAULT_INJECTED, "Injecting fault when finalizing the removal of '{}'", path);
        });

        removed_objects.push_back(StoredObject(remote_source_path));
        object_storage->removeObjectIfExists(StoredObject(remote_tmp_path));
        /// The marker outlives the objects it marks, so that a process that dies in the middle of this always
        /// leaves either nothing or a marked leftover, never an unmarked one.
        removeTombstoneMarker(*object_storage, *layout, tmp_name, tombstone_owner);
    }
}

MetadataStorageFromPlainObjectStorageCopyFileOperation::MetadataStorageFromPlainObjectStorageCopyFileOperation(
    std::filesystem::path path_from_,
    std::filesystem::path path_to_,
    std::string blob_key_,
    std::shared_ptr<FsSnapshot> fs_tree_,
    std::shared_ptr<IObjectStorage> object_storage_,
    std::shared_ptr<PlainRewritableLayout> layout_,
    std::shared_ptr<PlainRewritableMetrics> metrics_)
    : path_from(std::move(path_from_))
    , path_to(std::move(path_to_))
    , blob_key(std::move(blob_key_))
    , fs_tree(std::move(fs_tree_))
    , object_storage(std::move(object_storage_))
    , layout(std::move(layout_))
    , metrics(std::move(metrics_))
{
    chassert(metrics);
}

void MetadataStorageFromPlainObjectStorageCopyFileOperation::execute()
{
    if (superseded)
    {
        LOG_TEST(getLogger("MetadataStorageFromPlainObjectStorageCopyFileOperation"), "Skipping the copy from '{}' to '{}': the transaction rewrites the target", path_from, path_to);
        return;
    }

    LOG_TEST(getLogger("MetadataStorageFromPlainObjectStorageCopyFileOperation"), "Copying file from '{}' to '{}'", path_from, path_to);

    if (!fs_tree->existsFile(pathToGenericString(path_from)))
        throw Exception(ErrorCodes::FILE_DOESNT_EXIST, "Metadata object for the source path '{}' does not exist", path_from);

    if (!fs_tree->existsDirectory(pathToGenericString(normalizePath(pathToGenericString(path_to)).parent_path())))
        throw Exception(ErrorCodes::DIRECTORY_DOESNT_EXIST, "Target directory '{}' does not exist", pathToGenericString(normalizePath(pathToGenericString(path_to)).parent_path()));

    if (fs_tree->existsFile(pathToGenericString(path_to)))
        throw Exception(ErrorCodes::FILE_ALREADY_EXISTS, "Target file '{}' already exists", path_to);

    const auto normalized_path_from = normalizePath(pathToGenericString(path_from));
    const auto directory_info_from = getDirectoryInfoOrThrow(*fs_tree, normalized_path_from.parent_path());
    const auto & file_info_from = directory_info_from.files.at(pathToGenericString(normalized_path_from.filename()));
    /// The source may belong to a directory in the explicit form, written while hard links were enabled.
    remote_path_from = layout->constructBlobObjectKey(getBlobKey(directory_info_from, pathToGenericString(normalized_path_from.filename()), file_info_from));

    const auto normalized_path_to = normalizePath(pathToGenericString(path_to));
    const auto directory_to = normalized_path_to.parent_path();
    const auto directory_info_to = getDirectoryInfoOrThrow(*fs_tree, directory_to);
    /// The default key of a directory in the explicit form may hold a blob that is still linked from elsewhere.
    if (directory_info_to.has_explicit_file_list && blob_key.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The copy of '{}' to the directory '{}' in the explicit form has no blob key", path_from, pathToGenericString(directory_to));

    const std::string default_blob_key = getDefaultBlobKey(directory_info_to.remote_path, pathToGenericString(normalized_path_to.filename()));
    const std::string new_blob_key = blob_key.empty() ? default_blob_key : blob_key;
    remote_path_to = layout->constructBlobObjectKey(new_blob_key);

    FailPointInjection::pauseFailPoint(FailPoints::plain_object_storage_pause_on_file_copy);

    copy_attempted = true;
    copyBlobOfListedFile(*object_storage, path_from, remote_path_from, remote_path_to, getReadSettings(), getWriteSettings());
    fs_tree->recordFile(pathToGenericString(path_to), FileRemoteInfo{.bytes_size = file_info_from.bytes_size, .last_modified = file_info_from.last_modified, .blob_key = new_blob_key});

    /// A blob at the default location of an implicit directory is found by listing, so it needs no explicit file list.
    /// A directory in the explicit form does not list its blobs, so the copy has to be added to `prefix.path`.
    /// This happens only on a disk that had hard links enabled before.
    if (!directory_info_to.has_explicit_file_list && new_blob_key == default_blob_key)
        return;

    previous_directory_info = directory_info_to;
    fs_tree->markDirectoryExplicit(pathToGenericString(directory_to));
    written_directory_info = getDirectoryInfoOrThrow(*fs_tree, directory_to);
    prefix_path_written = true;
    writeDirectoryMetadata(*object_storage, *layout, directory_to, written_directory_info.value(), /*replaced_info=*/ previous_directory_info.value());
}

void MetadataStorageFromPlainObjectStorageCopyFileOperation::undo()
{
    if (prefix_path_written)
    {
        LOG_TRACE(getLogger("MetadataStorageFromPlainObjectStorageCopyFileOperation"), "Reversing the metadata rewrite for the directory of '{}'", path_to);
        undoWithRetries(getLogger("MetadataStorageFromPlainObjectStorageCopyFileOperation"), fmt::format("restore the metadata of the directory of '{}'", path_to), [&]
        {
            writeDirectoryMetadata(
                *object_storage, *layout, normalizePath(pathToGenericString(path_to)).parent_path(), previous_directory_info.value(),
                /*replaced_info=*/ written_directory_info.value(), /*may_be_written_already=*/ true);
        });
    }

    if (!copy_attempted)
        return;

    auto log = getLogger("MetadataStorageFromPlainObjectStorageCopyFileOperation");
    LOG_WARNING(log, "Removing file '{}' that was copied from '{}", path_to, path_from);

    /// The target held no file before the copy, so the key has to be empty again whether or not the copy said so.
    undoWithRetries(log, fmt::format("remove the copy of the file '{}'", path_to), [&]
    {
        object_storage->removeObjectIfExists(StoredObject(remote_path_to));
    });
}

MetadataStorageFromPlainObjectStorageHardLinkOperation::MetadataStorageFromPlainObjectStorageHardLinkOperation(
    std::filesystem::path path_from_,
    std::filesystem::path path_to_,
    std::shared_ptr<FsSnapshot> fs_tree_,
    std::shared_ptr<IObjectStorage> object_storage_,
    std::shared_ptr<PlainRewritableLayout> layout_,
    std::shared_ptr<PlainRewritableMetrics> metrics_)
    : path_from(std::move(path_from_))
    , path_to(std::move(path_to_))
    , fs_tree(std::move(fs_tree_))
    , object_storage(std::move(object_storage_))
    , layout(std::move(layout_))
    , metrics(std::move(metrics_))
{
    chassert(metrics);
}

void MetadataStorageFromPlainObjectStorageHardLinkOperation::execute()
{
    LOG_TEST(getLogger("MetadataStorageFromPlainObjectStorageHardLinkOperation"), "Creating hard link '{}' to '{}'", path_to, path_from);

    if (!fs_tree->existsFile(pathToGenericString(path_from)))
        throw Exception(ErrorCodes::FILE_DOESNT_EXIST, "Metadata object for the source path '{}' does not exist", path_from);
    else if (!fs_tree->existsDirectory(pathToGenericString(path_to.parent_path())))
        throw Exception(ErrorCodes::DIRECTORY_DOESNT_EXIST, "Directory '{}' does not exist", path_to.parent_path());
    else if (!fs_tree->getDirectoryRemoteInfo(pathToGenericString(path_to.parent_path())))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Directory '{}' is virtual", path_to.parent_path());
    else if (fs_tree->existsFile(pathToGenericString(path_to)))
        throw Exception(ErrorCodes::FILE_ALREADY_EXISTS, "Target file '{}' already exists", path_to);

    const auto normalized_path_from = normalizePath(pathToGenericString(path_from));
    const auto directory_info_from = getDirectoryInfoOrThrow(*fs_tree, normalized_path_from.parent_path());
    const auto & file_info_from = directory_info_from.files.at(pathToGenericString(normalized_path_from.filename()));
    const auto blob_key = getBlobKey(directory_info_from, pathToGenericString(normalized_path_from.filename()), file_info_from);

    const auto directory_to = normalizePath(pathToGenericString(path_to)).parent_path();
    previous_directory_info = getDirectoryInfoOrThrow(*fs_tree, directory_to);

    fs_tree->recordFile(pathToGenericString(path_to), FileRemoteInfo{.bytes_size = file_info_from.bytes_size, .last_modified = file_info_from.last_modified, .blob_key = blob_key});
    fs_tree->addBlobLink(blob_key);
    fs_tree->markDirectoryExplicit(pathToGenericString(directory_to));
    written_directory_info = getDirectoryInfoOrThrow(*fs_tree, directory_to);

    prefix_path_written = true;
    writeDirectoryMetadata(*object_storage, *layout, directory_to, written_directory_info.value(), /*replaced_info=*/ previous_directory_info.value());
}

void MetadataStorageFromPlainObjectStorageHardLinkOperation::undo()
{
    if (!prefix_path_written)
        return;

    LOG_TRACE(getLogger("MetadataStorageFromPlainObjectStorageHardLinkOperation"), "Reversing the hard link '{}' to '{}'", path_to, path_from);
    undoWithRetries(getLogger("MetadataStorageFromPlainObjectStorageHardLinkOperation"), fmt::format("restore the metadata of the directory of '{}'", path_to), [&]
    {
        writeDirectoryMetadata(
            *object_storage, *layout, normalizePath(pathToGenericString(path_to)).parent_path(), previous_directory_info.value(),
            /*replaced_info=*/ written_directory_info.value(), /*may_be_written_already=*/ true);
    });
}

MetadataStorageFromPlainObjectStorageMoveFileOperation::MetadataStorageFromPlainObjectStorageMoveFileOperation(
    bool replaceable_,
    std::filesystem::path path_from_,
    std::filesystem::path path_to_,
    std::shared_ptr<FsSnapshot> fs_tree_,
    std::shared_ptr<IObjectStorage> object_storage_,
    std::shared_ptr<PlainRewritableLayout> layout_,
    std::shared_ptr<PlainRewritableMetrics> metrics_,
    std::string tombstone_owner_from_,
    std::string tombstone_owner_to_,
    StoredObjects & removed_objects_)
    : replaceable(replaceable_)
    , path_from(std::move(path_from_))
    , path_to(std::move(path_to_))
    , fs_tree(std::move(fs_tree_))
    , object_storage(std::move(object_storage_))
    , layout(std::move(layout_))
    , metrics(std::move(metrics_))
    , tombstone_owner_from(std::move(tombstone_owner_from_))
    , tombstone_owner_to(std::move(tombstone_owner_to_))
    , removed_objects(removed_objects_)
{
    chassert(metrics);
}

void MetadataStorageFromPlainObjectStorageMoveFileOperation::execute()
{
    LOG_TEST(
        getLogger("MetadataStorageFromPlainObjectStorageMoveFileOperation"),
        "Moving file (replaceable = {}) from '{}' to '{}'",
        replaceable,
        path_from,
        path_to);

    if (!fs_tree->existsFile(pathToGenericString(path_from)))
        throw Exception(ErrorCodes::FILE_DOESNT_EXIST, "File '{}' does not exist", path_from);
    else if (!fs_tree->existsDirectory(pathToGenericString(path_to.parent_path())))
        throw Exception(ErrorCodes::DIRECTORY_DOESNT_EXIST, "Directory '{}' does not exist", path_to.parent_path());
    else if (!fs_tree->getDirectoryRemoteInfo(pathToGenericString(path_to.parent_path())))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Directory '{}' is virtual", path_to.parent_path());

    const auto normalized_path_from = normalizePath(pathToGenericString(path_from));
    const auto normalized_path_to = normalizePath(pathToGenericString(path_to));
    const auto directory_from = normalized_path_from.parent_path();
    const auto directory_to = normalized_path_to.parent_path();
    const auto directory_info_from = getDirectoryInfoOrThrow(*fs_tree, directory_from);
    const auto directory_info_to = getDirectoryInfoOrThrow(*fs_tree, directory_to);

    file_from_remote_info = directory_info_from.files.at(pathToGenericString(normalized_path_from.filename()));
    const auto blob_key_from = getBlobKey(directory_info_from, pathToGenericString(normalized_path_from.filename()), file_from_remote_info.value());

    std::optional<std::string> blob_key_of_existing_target;
    if (const auto it = directory_info_to.files.find(pathToGenericString(normalized_path_to.filename())); it != directory_info_to.files.end())
        blob_key_of_existing_target = getBlobKey(directory_info_to, pathToGenericString(normalized_path_to.filename()), it->second);

    if (isMetadataOnlyMove(*fs_tree, directory_info_from, directory_info_to, blob_key_from, blob_key_of_existing_target))
    {
        metadata_only_move = true;
        previous_directory_info_from = directory_info_from;
        previous_directory_info_to = directory_info_to;

        if (blob_key_of_existing_target)
        {
            if (!replaceable)
                throw Exception(ErrorCodes::FILE_ALREADY_EXISTS, "Target file '{}' already exists", path_to);

            fs_tree->removeFile(pathToGenericString(path_to));
            replaced_blob = removeLinkAndGetBlobToRemove(*fs_tree, *layout, *blob_key_of_existing_target);
        }

        /// The blob stays in place, only the file lists change.
        fs_tree->removeFile(pathToGenericString(path_from));
        fs_tree->recordFile(pathToGenericString(path_to), FileRemoteInfo{.bytes_size = file_from_remote_info->bytes_size, .last_modified = file_from_remote_info->last_modified, .blob_key = blob_key_from});
        fs_tree->markDirectoryExplicit(pathToGenericString(directory_to));
        fs_tree->markDirectoryExplicit(pathToGenericString(directory_from));

        written_directory_info_to = getDirectoryInfoOrThrow(*fs_tree, directory_to);
        prefix_path_written_to = true;
        writeDirectoryMetadata(*object_storage, *layout, directory_to, written_directory_info_to.value(), /*replaced_info=*/ previous_directory_info_to.value());

        if (directory_from != directory_to)
        {
            written_directory_info_from = getDirectoryInfoOrThrow(*fs_tree, directory_from);
            prefix_path_written_from = true;
            writeDirectoryMetadata(*object_storage, *layout, directory_from, written_directory_info_from.value(), /*replaced_info=*/ previous_directory_info_from.value());
        }

        return;
    }

    remote_path_from = layout->constructFileObjectKey(directory_info_from.remote_path, pathToGenericString(normalized_path_from.filename()));
    remote_path_to = layout->constructFileObjectKey(directory_info_to.remote_path, pathToGenericString(normalized_path_to.filename()));
    tmp_name_from = PlainRewritableLayout::generateRemovedName();
    tmp_name_to = PlainRewritableLayout::generateRemovedName();
    tmp_remote_path_from = layout->constructFileObjectKey(PlainRewritableLayout::ROOT_DIRECTORY_TOKEN, tmp_name_from);
    tmp_remote_path_to = layout->constructFileObjectKey(PlainRewritableLayout::ROOT_DIRECTORY_TOKEN, tmp_name_to);
    const auto read_settings = getReadSettingsForMetadata();
    const auto write_settings = getWriteSettingsForMetadata();

    had_existing_target = fs_tree->existsFile(pathToGenericString(path_to));
    if (had_existing_target && !replaceable)
        throw Exception(ErrorCodes::FILE_ALREADY_EXISTS, "Target file '{}' already exists", path_to);

    /// Save the source before touching the target.
    source_copy_attempted = true;
    {
        fiu_do_on(FailPoints::plain_object_storage_copy_temp_source_file_fail_on_file_move, {
            throw Exception(ErrorCodes::FAULT_INJECTED, "Injecting fault when moving from '{}' to '{}'", path_from, path_to);
        });

        writeTombstoneMarker(*object_storage, *layout, tmp_name_from, tombstone_owner_from);
        copyBlobOfListedFile(*object_storage, path_from, remote_path_from, tmp_remote_path_from, read_settings, write_settings);
    }

    if (had_existing_target)
    {
        fiu_do_on(FailPoints::plain_object_storage_copy_temp_target_file_fail_on_file_move, {
            throw Exception(ErrorCodes::FAULT_INJECTED, "Injecting fault when moving from '{}' to '{}'", path_from, path_to);
        });

        /// The target is deleted below and replaced only later, so until then the backup is its only copy: the marker
        /// says the replacement is pending, which makes a load restore the backup rather than reclaim it.
        pending_replace = PlainRewritableLayout::PendingReplace{
            .directory_remote_path = directory_info_to.remote_path,
            .file_name = pathToGenericString(normalized_path_to.filename()),
            .size = fs_tree->getFileRemoteInfo(pathToGenericString(path_to)).value().bytes_size,
        };
        writePendingReplaceTombstoneMarker(*object_storage, *layout, tmp_name_to, tombstone_owner_to, *pending_replace);
        copyBlobOfListedFile(*object_storage, path_to, remote_path_to, tmp_remote_path_to, read_settings, write_settings);

        fs_tree->removeFile(pathToGenericString(path_to));
        fs_tree->recordFile(pathToGenericString(path_to), file_from_remote_info.value());

        target_remove_attempted = true;
        object_storage->removeObjectIfExists(StoredObject(remote_path_to));
    }
    else
    {
        fs_tree->recordFile(pathToGenericString(path_to), file_from_remote_info.value());
    }

    {
        fiu_do_on(FailPoints::plain_object_storage_copy_fail_on_file_move, {
            throw Exception(ErrorCodes::FAULT_INJECTED, "Injecting fault when moving from '{}' to '{}'", path_from, path_to);
        });
        object_storage->copyObject(
            /*object_from=*/StoredObject(remote_path_from), /*object_to=*/StoredObject(remote_path_to), read_settings, write_settings);

        /// Fires once the blob is published and before this method knows it.
        fiu_do_on(FailPoints::plain_object_storage_fail_after_copy_on_file_move, {
            throw Exception(ErrorCodes::FAULT_INJECTED, "Injecting fault after moving from '{}' to '{}'", path_from, path_to);
        });

        /// The replacement is in place, and the source is deleted only after this, so the move is complete as seen
        /// from the object storage: from now on the backup of the target is garbage.
        if (had_existing_target)
            writeTombstoneMarker(*object_storage, *layout, tmp_name_to, tombstone_owner_to);

        source_remove_attempted = true;
        object_storage->removeObjectIfExists(StoredObject(remote_path_from));
    }

    fs_tree->removeFile(pathToGenericString(path_from));
}

void MetadataStorageFromPlainObjectStorageMoveFileOperation::undo()
{
    if (metadata_only_move)
    {
        LOG_TRACE(getLogger("MetadataStorageFromPlainObjectStorageMoveFileOperation"), "Reversing the metadata rewrite for the move from '{}' to '{}'", path_from, path_to);

        if (prefix_path_written_to)
        {
            undoWithRetries(getLogger("MetadataStorageFromPlainObjectStorageMoveFileOperation"), fmt::format("restore the metadata of the directory of '{}'", path_to), [&]
            {
                writeDirectoryMetadata(
                    *object_storage, *layout, normalizePath(pathToGenericString(path_to)).parent_path(), previous_directory_info_to.value(),
                    /*replaced_info=*/ written_directory_info_to.value(), /*may_be_written_already=*/ true);
            });
        }

        if (prefix_path_written_from)
        {
            undoWithRetries(getLogger("MetadataStorageFromPlainObjectStorageMoveFileOperation"), fmt::format("restore the metadata of the directory of '{}'", path_from), [&]
            {
                writeDirectoryMetadata(
                    *object_storage, *layout, normalizePath(pathToGenericString(path_from)).parent_path(), previous_directory_info_from.value(),
                    /*replaced_info=*/ written_directory_info_from.value(), /*may_be_written_already=*/ true);
            });
        }

        return;
    }

    if (!source_copy_attempted)
        return;

    const auto read_settings = getReadSettings();
    const auto write_settings = getWriteSettings();

    auto log = getLogger("MetadataStorageFromPlainObjectStorageMoveFileOperation");
    LOG_WARNING(log, "Reversing the move (replaceable = {}) of '{}' to '{}'", replaceable, path_from, path_to);

    /// Each stage says where one key has to end up and asks object storage whether it is already there, so it holds
    /// whether the matching step of `execute` never ran, ran, or ran and lost its answer.
    if (source_remove_attempted)
    {
        undoWithRetries(log, fmt::format("restore the blob of the source file '{}'", path_from), [&]
        {
            if (object_storage->exists(StoredObject(remote_path_from)))
                return;

            /// Stops the reversal: with both keys gone, `remote_path_to` may hold the last copy of the source, which the
            /// stages below would overwrite or remove.
            if (!object_storage->exists(StoredObject(tmp_remote_path_from)))
                throw Exception(
                    ErrorCodes::CORRUPTED_DATA,
                    "Cannot restore the blob of the file '{}': it is absent both under its own key '{}' and under the "
                    "temporary key '{}' the move copied it to",
                    path_from,
                    remote_path_from,
                    tmp_remote_path_from);

            object_storage->copyObject(
                /*object_from=*/StoredObject(tmp_remote_path_from),
                /*object_to=*/StoredObject(remote_path_from),
                read_settings,
                write_settings);
        });
    }

    /// The source is back under its own key, so rolling the target back completes the rollback. The marker may already
    /// say that the replacement is committed, so a process that dies in the middle of this has to find it pending
    /// again, to restore the target from the backup rather than reclaim the backup.
    if (pending_replace)
    {
        undoWithRetries(log, fmt::format("mark the replacement of '{}' as pending", path_to), [&]
        {
            writePendingReplaceTombstoneMarker(*object_storage, *layout, tmp_name_to, tombstone_owner_to, *pending_replace);
        });
    }

    undoWithRetries(log, fmt::format("restore the blob of the target file '{}'", path_to), [&]
    {
        if (!had_existing_target)
        {
            /// The key held no file before the move, so nothing of value can be there.
            object_storage->removeObjectIfExists(StoredObject(remote_path_to));
            return;
        }

        /// The target is untouched until its removal is attempted, and by then its backup has completed.
        if (!target_remove_attempted)
            return;

        if (!object_storage->exists(StoredObject(tmp_remote_path_to)))
            throw Exception(
                ErrorCodes::CORRUPTED_DATA,
                "Cannot restore the blob of the file '{}': its temporary copy '{}' is gone, and the move may have removed "
                "or overwritten its own key '{}'",
                path_to,
                tmp_remote_path_to,
                remote_path_to);

        object_storage->copyObject(
            /*object_from=*/StoredObject(tmp_remote_path_to),
            /*object_to=*/StoredObject(remote_path_to),
            read_settings,
            write_settings);
    });

    /// The temporary copies go last, so a stage that fails never leaves the reversal without a copy it still needs.
    /// Each marker outlives the copy it marks, so that a process that dies in the middle of this always leaves
    /// either nothing or a marked leftover, never an unmarked one.
    undoWithRetries(log, fmt::format("remove the temporary copy of the blob of the source file '{}'", path_from), [&]
    {
        object_storage->removeObjectIfExists(StoredObject(tmp_remote_path_from));
    });

    undoWithRetries(log, fmt::format("remove the tombstone marker of the temporary copy of the blob of the source file '{}'", path_from), [&]
    {
        removeTombstoneMarker(*object_storage, *layout, tmp_name_from, tombstone_owner_from);
    });

    undoWithRetries(log, fmt::format("remove the temporary copy of the blob of the target file '{}'", path_to), [&]
    {
        object_storage->removeObjectIfExists(StoredObject(tmp_remote_path_to));
    });

    undoWithRetries(log, fmt::format("remove the tombstone marker of the temporary copy of the blob of the target file '{}'", path_to), [&]
    {
        removeTombstoneMarker(*object_storage, *layout, tmp_name_to, tombstone_owner_to);
    });
}

void MetadataStorageFromPlainObjectStorageMoveFileOperation::finalize()
{
    if (metadata_only_move)
    {
        if (replaced_blob)
        {
            LOG_TRACE(getLogger("MetadataStorageFromPlainObjectStorageMoveFileOperation"), "Removing the blob '{}' of the replaced file '{}'", replaced_blob->remote_path, path_to);
            object_storage->removeObjectIfExists(*replaced_blob);
            removed_objects.push_back(*replaced_blob);
        }

        return;
    }

    removed_objects.push_back(StoredObject(remote_path_from));

    if (source_copy_attempted)
    {
        fiu_do_on(FailPoints::plain_object_storage_fail_on_finalize, {
            throw Exception(ErrorCodes::FAULT_INJECTED, "Injecting fault when finalizing the move from '{}' to '{}'", path_from, path_to);
        });

        object_storage->removeObjectIfExists(StoredObject(tmp_remote_path_from));
        object_storage->removeObjectIfExists(StoredObject(tmp_remote_path_to));
        /// The markers outlive the objects they mark, so that a process that dies in the middle of this always
        /// leaves either nothing or a marked leftover, never an unmarked one.
        removeTombstoneMarker(*object_storage, *layout, tmp_name_from, tombstone_owner_from);
        removeTombstoneMarker(*object_storage, *layout, tmp_name_to, tombstone_owner_to);
    }
}

MetadataStorageFromPlainObjectStorageRemoveRecursiveOperation::MetadataStorageFromPlainObjectStorageRemoveRecursiveOperation(
    std::filesystem::path path_,
    std::shared_ptr<FsSnapshot> fs_tree_,
    std::shared_ptr<IObjectStorage> object_storage_,
    std::shared_ptr<PlainRewritableLayout> layout_,
    std::shared_ptr<PlainRewritableMetrics> metrics_,
    std::string tombstone_owner_,
    StoredObjects & removed_objects_)
    : path(std::move(path_))
    , fs_tree(std::move(fs_tree_))
    , object_storage(std::move(object_storage_))
    , layout(std::move(layout_))
    , metrics(std::move(metrics_))
    , tombstone_owner(std::move(tombstone_owner_))
    , leave_only_removed_blobs_in_leftovers(!tombstone_owner.empty())
    , removed_objects(removed_objects_)
    , log(getLogger("MetadataStorageFromPlainObjectStorageRemoveRecursiveOperation"))
{
    chassert(metrics);
    /// The subtree is moved under a reserved name, so that a concurrent load does not resurrect it under the original path,
    /// and so that the objects can be reclaimed on the next load if the process dies before `finalize` deletes them.
    tmp_name = PlainRewritableLayout::generateRemovedName();
    tmp_path = tmp_name;
    move_to_tmp_op = std::make_unique<MetadataStorageFromPlainObjectStorageMoveDirectoryOperation>(path / "", tmp_path / "", fs_tree, object_storage, layout, metrics);
}

UnorderedMapWithMemoryTracking<std::string, DirectoryRemoteInfo>
MetadataStorageFromPlainObjectStorageRemoveRecursiveOperation::getFileListsWithoutKeptBlobs()
{
    const auto subtree = fs_tree->getSubtreeRemoteInfo(pathToGenericString(path));

    /// A blob stays if it has more links than there are in the subtree. It is the same decision as `execute` makes
    /// for every file after the move, when it takes the links of the subtree away one by one.
    UnorderedMapWithMemoryTracking<std::string, uint32_t> links_in_subtree;
    for (const auto & [subdir, remote_info] : subtree)
    {
        if (!remote_info.has_value())
            continue;

        for (const auto & [filename, file_info] : remote_info->files)
            ++links_in_subtree[getBlobKey(remote_info.value(), filename, file_info)];
    }

    UnorderedMapWithMemoryTracking<std::string, DirectoryRemoteInfo> res;
    for (const auto & [subdir, remote_info] : subtree)
    {
        if (!remote_info.has_value())
            continue;

        auto file_list = remote_info.value();
        std::erase_if(file_list.files, [&](const auto & file)
        {
            const auto blob_key = getBlobKey(remote_info.value(), file.first, file.second);
            if (fs_tree->getBlobLinkCount(blob_key) <= links_in_subtree.at(blob_key))
                return false;
            kept_blob_keys.insert(blob_key);
            return true;
        });

        if (file_list.files.size() == remote_info->files.size())
            continue;

        /// Without the explicit file list, a blob that stays under the prefix of the directory would be listed as its file.
        file_list.has_explicit_file_list = true;
        res.emplace(subdir, std::move(file_list));
    }

    return res;
}

void MetadataStorageFromPlainObjectStorageRemoveRecursiveOperation::execute()
{
    if (normalizePath(pathToGenericString(path)).empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Can't remove root folder");

    if (fs_tree->existsDirectory(pathToGenericString(path)))
    {
        if (leave_only_removed_blobs_in_leftovers)
            move_to_tmp_op->setFileListsToWrite(getFileListsWithoutKeptBlobs());

        /// The marker has to be there before the subtree is moved under the reserved name, so that a load
        /// never sees the moved subtree unmarked, which would make it look like ordinary data.
        /// The move rewrites the directories one at a time, so until it is complete the marker says that the
        /// removal is pending: a load that finds it moves whatever is under the reserved name back.
        writeTombstoneMarker(*object_storage, *layout, tmp_name, tombstone_owner, pathToGenericString(path / ""));
        marker_written = true;

        move_tried = true;
        move_to_tmp_op->execute();

        FailPointInjection::pauseFailPoint(FailPoints::plain_object_storage_pause_after_remove_recursive_move);

        for (const auto & [subdir, remote_info] : fs_tree->getSubtreeRemoteInfo(pathToGenericString(tmp_path)))
        {
            auto subdir_path = tmp_path / subdir;

            if (!remote_info.has_value())
            {
                LOG_TRACE(log, "Directory '{}' is virtual, will not cleanup remote", subdir_path);
                continue;
            }

            LOG_TRACE(log, "Removing directory '{}'", subdir_path);

            auto metadata_object_key = layout->constructDirectoryObjectKey(remote_info->remote_path);
            metadata_objects_to_remove.emplace_back(metadata_object_key, pathToGenericString(path));

            /// We also need to remove all files inside each of the subdirectories, but only the blobs that are not shared with files outside.
            for (const auto & [filename, file_info] : remote_info->files)
            {
                auto file_path = subdir_path / filename;
                const auto blob_key = getBlobKey(remote_info.value(), filename, file_info);

                if (fs_tree->getBlobLinkCount(blob_key) == 1)
                {
                    /// The links outside of the subtree that made the leftovers keep the blob have been removed meanwhile,
                    /// by the transactions on other paths (they lock only their own paths), so the blob is to be deleted
                    /// by this removal, but its leftovers do not list it: if the removal were not finished, nobody would
                    /// delete the blob (a server that finishes it does not know the links, see the constructor). The
                    /// removal is not committed yet, so it is reversed instead, and the next one lists the blob.
                    if (kept_blob_keys.contains(blob_key))
                        throw Exception(ErrorCodes::ABORTED,
                            "Cannot remove '{}': the links to the blob of the file '{}' outside of it have been removed concurrently, "
                            "the removal has to be retried", pathToGenericString(path), pathToGenericString(path / subdir / filename));

                    LOG_TRACE(log, "Removing file '{}'", file_path);
                    data_objects_to_remove.emplace_back(layout->constructBlobObjectKey(blob_key), pathToGenericString(file_path));
                }
                else
                {
                    LOG_TRACE(log, "Keeping the blob of the file '{}', it is shared with other files", file_path);
                    fs_tree->removeBlobLink(blob_key);
                }
            }
        }

        /// Only now the whole subtree is under the reserved name, and the removal can be reclaimed instead.
        writeTombstoneMarker(*object_storage, *layout, tmp_name, tombstone_owner);

        fs_tree->removeDirectory(pathToGenericString(tmp_path));
    }
}

void MetadataStorageFromPlainObjectStorageRemoveRecursiveOperation::undo()
{
    if (move_tried)
    {
        /// The marker may already say that the removal is committed. Moving the subtree back rewrites the
        /// directories one at a time again, so a process that dies in the middle of it must find the removal
        /// pending, to finish moving the subtree back rather than reclaim what is still under the reserved name.
        undoWithRetries(log, fmt::format("mark the removal of '{}' as pending", path), [&]
        {
            writeTombstoneMarker(*object_storage, *layout, tmp_name, tombstone_owner, pathToGenericString(path / ""));
        });

        move_to_tmp_op->undo();
    }

    if (marker_written)
        removeTombstoneMarker(*object_storage, *layout, tmp_name, tombstone_owner);
}

void MetadataStorageFromPlainObjectStorageRemoveRecursiveOperation::finalize()
{
    if (!move_tried)
        return;

    FailPointInjection::pauseFailPoint(FailPoints::plain_object_storage_pause_before_remove_recursive_finalize);

    fiu_do_on(FailPoints::plain_object_storage_fail_on_finalize, {
        throw Exception(ErrorCodes::FAULT_INJECTED, "Injecting fault when finalizing the removal of '{}'", path);
    });

    /// The `prefix.path` object of a directory is the only thing that lets the next load find the objects of this
    /// subtree, so it has to outlive them: the data objects are deleted first, and the `prefix.path` objects only
    /// once all of them are gone. A single pass would not do, because the multi-object delete of S3 and Azure
    /// gives no ordering guarantees within a request: a directory could lose its `prefix.path` while still having
    /// data objects, and if the process died at that moment, they would become unreachable forever.
    /// The objects were chosen by `execute`, which keeps the blobs shared with the files outside of the subtree.
    object_storage->removeObjectsIfExist(data_objects_to_remove);

    FailPointInjection::pauseFailPoint(FailPoints::plain_object_storage_pause_before_remove_recursive_metadata);

    object_storage->removeObjectsIfExist(metadata_objects_to_remove);

    /// The marker is deleted last: it is what tells the next load that the leftovers of this removal are
    /// garbage, so it has to outlive every object it covers.
    removeTombstoneMarker(*object_storage, *layout, tmp_name, tombstone_owner);

    removed_objects.append_range(data_objects_to_remove);
    removed_objects.append_range(metadata_objects_to_remove);
}

}
