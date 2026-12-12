#include <Disks/DiskObjectStorage/MetadataStorages/Memory/MetadataStorageInMemory.h>
#include <Disks/DiskObjectStorage/MetadataStorages/StaticDirectoryIterator.h>

#include <Common/Exception.h>
#include <Common/logger_useful.h>
#include <Disks/DiskObjectStorage/Replication/ClusterConfiguration.h>

#include <ranges>
#include <set>
#include <shared_mutex>

namespace DB
{

namespace ErrorCodes
{
    extern const int FILE_DOESNT_EXIST;
    extern const int FILE_ALREADY_EXISTS;
    extern const int DIRECTORY_DOESNT_EXIST;
    extern const int CANNOT_RMDIR;
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
}

MetadataStorageInMemory::MetadataStorageInMemory(
    std::string compatible_key_prefix_,
    ObjectStorageKeyGeneratorPtr key_generator_)
    : compatible_key_prefix(std::move(compatible_key_prefix_))
    , key_generator(std::move(key_generator_))
    , root_path("/")
{
}

MetadataTransactionPtr MetadataStorageInMemory::createTransaction()
{
    return std::make_shared<MetadataStorageInMemoryTransaction>(*this);
}

const std::string & MetadataStorageInMemory::getPath() const
{
    return root_path;
}

MetadataStorageInMemory::FileEntry * MetadataStorageInMemory::findFile(const std::string & path) const
{
    auto it = files.find(path);
    if (it == files.end())
        return nullptr;
    return &it->second;
}

bool MetadataStorageInMemory::existsFile(const std::string & path) const
{
    std::shared_lock lock(metadata_mutex);
    return findFile(path) != nullptr;
}

bool MetadataStorageInMemory::existsDirectory(const std::string & path) const
{
    std::shared_lock lock(metadata_mutex);
    /// The disk root is implicit and not stored in `directories` (entries use relative paths
    /// like `a/`, `a/b/`). Other backends (`MetadataStorageFromDisk`, plain object storage)
    /// report the root as existing, so do the same here.
    if (path == "/" || path.empty())
        return true;
    std::string normalized = path;
    if (normalized.back() != '/')
        normalized += '/';
    return directories.contains(normalized);
}

bool MetadataStorageInMemory::existsFileOrDirectory(const std::string & path) const
{
    std::shared_lock lock(metadata_mutex);
    if (path == "/" || path.empty())
        return true;
    if (findFile(path) != nullptr)
        return true;

    std::string normalized = path;
    if (normalized.back() != '/')
        normalized += '/';
    return directories.contains(normalized);
}

uint64_t MetadataStorageInMemory::getFileSize(const std::string & path) const
{
    std::shared_lock lock(metadata_mutex);
    auto * entry = findFile(path);
    if (!entry)
        throw Exception(ErrorCodes::FILE_DOESNT_EXIST, "File does not exist: {}", path);
    /// A plain metadata file created by `writeStringToFile` (e.g. `frozen_metadata.txt`) has no
    /// backing objects: its inline data is the whole payload, so its size is the payload size.
    if (entry->blob_group->objects.empty())
        return entry->blob_group->inline_data.size();
    return getTotalSize(entry->blob_group->objects);
}

Poco::Timestamp MetadataStorageInMemory::getLastModified(const std::string & path) const
{
    std::shared_lock lock(metadata_mutex);
    auto * entry = findFile(path);
    if (entry)
        return entry->blob_group->last_modified;

    /// Root is always a directory, regardless of whether anything was created under it.
    if (path == "/" || path.empty())
        return {};

    /// Check if it's a directory and return its stored modification time. `MergeTree` reads
    /// this for a part directory and exposes it as the part `modification_time`, so it must
    /// reflect the real mtime rather than the epoch.
    std::string normalized = path;
    if (normalized.back() != '/')
        normalized += '/';
    auto dir_it = directories.find(normalized);
    if (dir_it != directories.end())
        return dir_it->second;

    throw Exception(ErrorCodes::FILE_DOESNT_EXIST, "Path does not exist: {}", path);
}

std::vector<std::string> MetadataStorageInMemory::listDirectory(const std::string & path) const
{
    std::shared_lock lock(metadata_mutex);

    /// Stored entries use relative paths (e.g. `a/`, `a/b/file`). For the disk root (`"/"` or
    /// empty), treat the prefix as empty so all top-level entries are matched as direct children.
    std::string prefix;
    if (path != "/" && !path.empty())
    {
        prefix = path;
        if (prefix.back() != '/')
            prefix += '/';
    }

    std::set<std::string> result;

    /// Find direct children among files
    for (const auto & [file_path, _] : files)
    {
        if (file_path.starts_with(prefix) && file_path.size() > prefix.size())
        {
            auto remainder = std::string_view(file_path).substr(prefix.size());
            auto slash_pos = remainder.find('/');
            if (slash_pos == std::string_view::npos)
                result.insert(std::string(remainder));
        }
    }

    /// Find direct children among directories
    for (const auto & [dir_path, _] : directories)
    {
        if (dir_path.starts_with(prefix) && dir_path.size() > prefix.size())
        {
            auto remainder = std::string_view(dir_path).substr(prefix.size());
            /// remainder ends with '/' since directory paths are normalized
            auto slash_pos = remainder.find('/');
            if (slash_pos == remainder.size() - 1)
                result.insert(std::string(remainder.substr(0, slash_pos)));
        }
    }

    return {result.begin(), result.end()};
}

DirectoryIteratorPtr MetadataStorageInMemory::iterateDirectory(const std::string & path) const
{
    auto children = listDirectory(path);

    /// Paths are stored relative to the disk root (e.g. `a/b/file` rather than `/a/b/file`),
    /// and lookup methods like `findFile` match the stored form. Keep the iterator output
    /// in the same form so its values can be passed back into other methods of this storage.
    std::string prefix;
    if (path != "/" && !path.empty())
    {
        prefix = path;
        if (prefix.back() != '/')
            prefix += '/';
    }

    std::vector<std::string> paths;
    paths.reserve(children.size());
    for (auto & child : children)
        paths.emplace_back(prefix + child);

    return std::make_unique<StaticDirectoryIterator>(std::move(paths));
}

uint32_t MetadataStorageInMemory::getHardlinkCount(const std::string & path) const
{
    std::shared_lock lock(metadata_mutex);
    auto * entry = findFile(path);
    if (!entry)
        throw Exception(ErrorCodes::FILE_DOESNT_EXIST, "File does not exist: {}", path);
    /// Match `MetadataStorageFromDisk::getHardlinkCount`: `ref_count` stores the number of *extra* links,
    /// so a regular non-hardlinked file returns 0. Internally we initialise `BlobGroup::ref_count = 1`
    /// to use it as a lifetime counter, so subtract one here to expose the on-disk-equivalent contract.
    return entry->blob_group->ref_count - 1;
}

std::string MetadataStorageInMemory::readFileToString(const std::string & path) const
{
    /// `readFileToString` reads back the raw content of a plain metadata file. For this backend the
    /// only such files are the ones written via `writeStringToFile` (e.g. `frozen_metadata.txt`
    /// during `FREEZE` of a replicated table), whose content is stored as the entry's inline data.
    /// It is never used to read a blob-backed data file here — those are read through
    /// `getStorageObjects` — so returning the inline data is exact.
    std::shared_lock lock(metadata_mutex);
    auto * entry = findFile(path);
    if (!entry)
        throw Exception(ErrorCodes::FILE_DOESNT_EXIST, "File does not exist: {}", path);
    return entry->blob_group->inline_data;
}

std::string MetadataStorageInMemory::readInlineDataToString(const std::string & path) const
{
    std::shared_lock lock(metadata_mutex);
    auto * entry = findFile(path);
    if (!entry)
        throw Exception(ErrorCodes::FILE_DOESNT_EXIST, "File does not exist: {}", path);
    return entry->blob_group->inline_data;
}

StoredObjects MetadataStorageInMemory::getStorageObjects(const std::string & path) const
{
    std::shared_lock lock(metadata_mutex);
    auto * entry = findFile(path);
    if (!entry)
        throw Exception(ErrorCodes::FILE_DOESNT_EXIST, "File does not exist: {}", path);
    return entry->blob_group->objects;
}

IMetadataStorage::BlobsToRemove MetadataStorageInMemory::getBlobsToRemove(const ClusterConfigurationPtr & cluster, int64_t max_count)
{
    std::lock_guard guard(removed_objects_mutex);

    if (max_count == 0)
        max_count = std::numeric_limits<int64_t>::max();

    BlobsToRemove blobs_to_remove;
    for (const auto & blob : objects_to_remove | std::views::take(max_count))
        blobs_to_remove[blob] = {cluster->getLocalLocation()};

    return blobs_to_remove;
}

int64_t MetadataStorageInMemory::recordAsRemoved(const StoredObjects & blobs)
{
    std::lock_guard guard(removed_objects_mutex);

    int64_t recorded_count = 0;
    for (const auto & removed_blob : blobs)
        recorded_count += objects_to_remove.erase(removed_blob);

    return recorded_count;
}

bool MetadataStorageInMemory::hasPendingRemovalBlobs(const StoredObjects & blobs) const
{
    std::lock_guard guard(removed_objects_mutex);

    for (const auto & blob : blobs)
        if (objects_to_remove.contains(blob))
            return true;

    return false;
}

int64_t MetadataStorageInMemory::getDeadBlobsQueueEstimate()
{
    std::lock_guard guard(removed_objects_mutex);
    return std::ssize(objects_to_remove);
}

/// ==================== Transaction ====================

MetadataStorageInMemoryTransaction::MetadataStorageInMemoryTransaction(MetadataStorageInMemory & metadata_storage_)
    : metadata_storage(metadata_storage_)
{
}

void MetadataStorageInMemoryTransaction::recordFileBefore(const std::string & path)
{
    if (files_undo.contains(path))
        return;
    auto it = metadata_storage.files.find(path);
    if (it == metadata_storage.files.end())
        files_undo.emplace(path, MetadataStorageInMemory::FileEntry{nullptr});
    else
        files_undo.emplace(path, it->second);
}

void MetadataStorageInMemoryTransaction::recordBlobGroupBefore(const std::shared_ptr<MetadataStorageInMemory::BlobGroup> & group)
{
    if (!group || blob_group_undo.contains(group.get()))
        return;
    /// Copy the content before publishing the journal entry: the copy allocates and can throw,
    /// and `rollback` must never see an entry without its snapshot.
    BlobGroupSnapshot snapshot{group, *group};
    blob_group_undo.emplace(group.get(), std::move(snapshot));
}

void MetadataStorageInMemoryTransaction::recordDirBefore(const std::string & dir)
{
    /// Capture the pre-transaction state once (first touch wins), mirroring `recordFileBefore`.
    /// A directory that did not exist before the transaction started is rolled back by erasing;
    /// a stored timestamp restores both the directory's existence and its original mtime.
    if (dirs_undo.contains(dir) || dirs_undo_absent.contains(dir))
        return;
    auto it = metadata_storage.directories.find(dir);
    if (it == metadata_storage.directories.end())
        dirs_undo_absent.insert(dir);
    else
        dirs_undo.emplace(dir, it->second);
}

void MetadataStorageInMemoryTransaction::rollback()
{
    /// Nothing here allocates: the journal already holds complete entries, and they are moved back
    /// as whole container nodes. Erasing never allocates either.

    /// Restore in-place `BlobGroup` content first, so subsequent file restoration
    /// re-attaches entries to groups whose `ref_count`/`objects` are already correct.
    for (auto & [ptr, snap] : blob_group_undo)
        *snap.alive = std::move(snap.snapshot);

    /// Erase the paths created by this transaction before re-inserting the erased original ones:
    /// then `files` never holds more entries than before the transaction, its bucket array (which
    /// never shrinks) is already large enough for that, and re-inserting a node cannot rehash.
    for (const auto & [path, entry] : files_undo)
        if (!entry.blob_group)
            metadata_storage.files.erase(path);

    while (!files_undo.empty())
    {
        auto node = files_undo.extract(files_undo.begin());
        if (!node.mapped().blob_group)
            continue;
        if (auto it = metadata_storage.files.find(node.key()); it != metadata_storage.files.end())
            it->second = std::move(node.mapped());
        else
            metadata_storage.files.insert(std::move(node));
    }

    for (const auto & dir : dirs_undo_absent)
        metadata_storage.directories.erase(dir);

    while (!dirs_undo.empty())
    {
        auto node = dirs_undo.extract(dirs_undo.begin());
        if (auto it = metadata_storage.directories.find(node.key()); it != metadata_storage.directories.end())
            it->second = node.mapped();
        else
            metadata_storage.directories.insert(std::move(node));
    }
}

void MetadataStorageInMemoryTransaction::commit(const TransactionCommitOptionsVariant & options)
{
    if (!std::holds_alternative<NoCommitOptions>(options))
        throwNotImplemented();

    std::unique_lock lock(metadata_storage.metadata_mutex);

    /// Operation-level rollback: each operation records the pre-mutation state of
    /// every entry it touches into `files_undo` / `blob_group_undo` / `dirs_undo`.
    /// On a partial-failure exception, `rollback` replays only those touched entries,
    /// keeping commit cost proportional to changed entries instead of the whole `files`
    /// map (which can be very large for `borrow_from_cache`).
    ///
    /// The displaced blobs are published to the removal set within the same rollback boundary:
    /// if that fails after the metadata mutations are already applied, the caller treats the
    /// commit as failed and undoes the written blobs, so the metadata must be rolled back too,
    /// or it would point at removed or rolled-back blobs.
    try
    {
        for (auto & op : operations)
            op();

        publishObjectsToRemove();
    }
    catch (...)
    {
        rollback();
        throw;
    }
}

void MetadataStorageInMemoryTransaction::publishObjectsToRemove()
{
    std::lock_guard guard(metadata_storage.removed_objects_mutex);

    /// Reserved upfront, so that recording an index cannot throw after its blob is published.
    std::vector<size_t> published_indices;
    published_indices.reserve(objects_to_remove.size());
    try
    {
        for (size_t i = 0; i < objects_to_remove.size(); ++i)
            if (metadata_storage.objects_to_remove.insert(objects_to_remove[i]).second)
                published_indices.push_back(i);
    }
    catch (...)
    {
        /// Take out only the entries added here: the metadata is about to be rolled back to
        /// reference these blobs again, so they must not be removed.
        for (size_t i : published_indices)
            metadata_storage.objects_to_remove.erase(objects_to_remove[i]);
        throw;
    }
}

TransactionCommitOutcomeVariant MetadataStorageInMemoryTransaction::tryCommit(const TransactionCommitOptionsVariant & options)
{
    if (!std::holds_alternative<NoCommitOptions>(options))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "In-memory metadata storage supports only tryCommit without options");

    commit(NoCommitOptions{});
    return true;
}

void MetadataStorageInMemoryTransaction::setReadOnly(const std::string & path)
{
    operations.emplace_back([this, path]()
    {
        /// `setReadOnly` marks a metadata file read-only during `FREEZE` and detached-part cloning
        /// (`BackupImpl` with `make_source_readonly`, also reached by `IMergeTreeDataPart::makeCloneInDetached`
        /// for broken parts and `DETACH PART`). On disk it flips the `read_only` flag in the serialized
        /// object metadata; nothing in the object-storage removal path consumes that flag, and this
        /// backend's blob lifetime is driven entirely by `ref_count` (see `unlinkFile`), so there is
        /// nothing to mark on the ephemeral in-memory metadata. Keep it a no-op, but validate existence
        /// to match the disk-backed `SetReadonlyFileOperation`, which throws when the file is missing.
        if (!metadata_storage.findFile(path))
            throw Exception(ErrorCodes::FILE_DOESNT_EXIST, "Can't update readonly flag for file: {}", path);
    });
}

void MetadataStorageInMemoryTransaction::writeStringToFile(const std::string & path, const std::string & data)
{
    operations.emplace_back([this, path, data]()
    {
        /// A plain metadata file whose content is `data` itself (e.g. `frozen_metadata.txt` written by
        /// `FreezeMetaData::save`), as opposed to a blob-backed data file. Store the content as inline
        /// data with no backing objects, so it round-trips through `readFileToString` and can be
        /// unlinked like any other file. Overwriting an existing file replaces its content.
        auto * entry = metadata_storage.findFile(path);
        if (!entry)
        {
            /// Reject creation at a path that already exists as a directory, and require the parent
            /// directory to exist — matching `createMetadataFile` and the disk-backed `WriteFileOperation`,
            /// which fails to open the file when the parent directory is missing.
            if (metadata_storage.directories.contains(path + "/"))
                throw Exception(ErrorCodes::FILE_ALREADY_EXISTS,
                    "Cannot create file {}: a directory already exists at this path", path);

            auto last_slash = path.rfind('/');
            if (last_slash != std::string::npos && last_slash > 0)
            {
                std::string parent = path.substr(0, last_slash + 1);
                if (!metadata_storage.directories.contains(parent))
                    throw Exception(ErrorCodes::DIRECTORY_DOESNT_EXIST,
                        "Cannot create file {}: parent directory does not exist", path);
            }

            recordFileBefore(path);
            metadata_storage.files[path] = MetadataStorageInMemory::FileEntry{};
            entry = &metadata_storage.files[path];
        }
        recordBlobGroupBefore(entry->blob_group);
        /// Inline data and backing objects are mutually exclusive representations of the file
        /// content (`DiskObjectStorage::prepareRead` asserts this). When an existing blob-backed
        /// file is rewritten with plain content, release its objects like `createMetadataFile`
        /// does on rewrite, so the borrowed cache segments are reclaimed and `getFileSize`/
        /// `truncateFile` follow the inline payload.
        for (const auto & obj : entry->blob_group->objects)
            objects_to_remove.push_back(obj);
        entry->blob_group->objects.clear();
        entry->blob_group->inline_data = data;
        entry->blob_group->last_modified = Poco::Timestamp();
    });
}

void MetadataStorageInMemoryTransaction::writeInlineDataToFile(const std::string & path, const std::string & data)
{
    /// `DiskObjectStorageTransaction::writeFile` routes a small `Rewrite` here, both for a new file and
    /// for an existing one. Plain files are already stored as inline data with no backing objects, so
    /// this is the same operation as `writeStringToFile`: it creates the file when missing, and on an
    /// existing blob-backed file it drops the old objects (otherwise they keep their borrowed cache
    /// segments pinned and the entry carries two conflicting content representations).
    writeStringToFile(path, data);
}

void MetadataStorageInMemoryTransaction::setLastModified(const std::string & path, const Poco::Timestamp & timestamp)
{
    operations.emplace_back([this, path, timestamp]()
    {
        auto * entry = metadata_storage.findFile(path);
        if (entry)
        {
            recordBlobGroupBefore(entry->blob_group);
            entry->blob_group->last_modified = timestamp;
            return;
        }

        /// Directories carry an mtime too: `MergeTree` sets a part directory's modification time
        /// before moving it into place, then reads it back as the part `modification_time`
        /// (`DataPartStorageOnDiskBase`). Update the stored directory timestamp, matching the
        /// disk-backed metadata which updates the inode mtime.
        std::string normalized = path;
        if (!normalized.empty() && normalized.back() != '/')
            normalized += '/';
        auto dir_it = metadata_storage.directories.find(normalized);
        if (dir_it != metadata_storage.directories.end())
        {
            recordDirBefore(normalized);
            dir_it->second = timestamp;
            return;
        }

        /// Match disk-backed `setLastModified`, which throws when the path is neither a file nor
        /// a directory instead of silently dropping the update.
        throw Exception(ErrorCodes::FILE_DOESNT_EXIST, "Path does not exist: {}", path);
    });
}

void MetadataStorageInMemoryTransaction::unlinkFile(const std::string & path, bool if_exists, bool /*should_remove_objects*/)
{
    operations.emplace_back([this, path, if_exists]()
    {
        auto it = metadata_storage.files.find(path);
        if (it == metadata_storage.files.end())
        {
            if (if_exists)
                return;
            throw Exception(ErrorCodes::FILE_DOESNT_EXIST, "File does not exist: {}", path);
        }

        recordFileBefore(path);
        recordBlobGroupBefore(it->second.blob_group);

        auto & blob_group = it->second.blob_group;
        blob_group->ref_count -= 1;

        /// `should_remove_objects` (i.e. `keep_shared_data`) is intentionally ignored for this backend:
        /// once the last metadata owner is unlinked (`ref_count == 0`), the underlying objects must always
        /// be released. `keep_shared_data == true` means "a durable out-of-band owner still references
        /// these blobs", which is meaningless here — `memory` metadata is node-local and ephemeral, is only
        /// valid with `borrow_from_cache`, and has zero-copy replication disabled, so no other replica keeps
        /// the blobs alive. Blobs legitimately shared by hardlinks are already tracked by `ref_count` (see
        /// `createHardLink`), so `ref_count == 0` is authoritative. Honoring `keep_shared_data` would instead
        /// leak the borrowed `FileSegmentsHolder` until shutdown — e.g. an aborted fetch's
        /// `removeSharedRecursive(true)` cleanup (`DataPartsExchange.cpp`) would pin cache space and
        /// eventually surface `NOT_ENOUGH_SPACE` on later writes.
        if (blob_group->ref_count == 0)
        {
            for (const auto & obj : blob_group->objects)
                objects_to_remove.push_back(obj);
        }

        metadata_storage.files.erase(it);
    });
}

void MetadataStorageInMemoryTransaction::createDirectory(const std::string & path)
{
    operations.emplace_back([this, path]()
    {
        std::string normalized = path;
        if (!normalized.empty() && normalized.back() != '/')
            normalized += '/';

        /// Match `DiskLocal::createDirectory` semantics (`mkdir`): reject if a file already
        /// exists at this path, and reject if the parent directory does not exist. Without
        /// these checks metadata can represent impossible states (file and directory with
        /// the same name, or orphan nested directories) that later break `moveDirectory`
        /// or `removeDirectory`.
        std::string without_trailing_slash = normalized.substr(0, normalized.size() - 1);
        if (metadata_storage.findFile(without_trailing_slash) != nullptr)
            throw Exception(ErrorCodes::FILE_ALREADY_EXISTS,
                "Cannot create directory {}: a file with this name already exists", path);

        /// Find parent prefix: for `a/b/`, parent is `a/`; for `a/`, parent is the implicit
        /// disk root (always present). Skip the trailing `/` and look for the previous `/`.
        if (normalized.size() > 1)
        {
            auto parent_end = normalized.rfind('/', normalized.size() - 2);
            if (parent_end != std::string::npos && parent_end > 0)
            {
                std::string parent = normalized.substr(0, parent_end + 1);
                if (!metadata_storage.directories.contains(parent))
                    throw Exception(ErrorCodes::DIRECTORY_DOESNT_EXIST,
                        "Cannot create directory {}: parent directory does not exist", path);
            }
        }

        recordDirBefore(normalized);
        /// A new directory gets the current time as its mtime, matching `mkdir` on disk.
        /// `try_emplace` keeps an existing directory's timestamp (re-creating is a no-op),
        /// preserving the prior insert-is-idempotent behavior.
        metadata_storage.directories.try_emplace(normalized, Poco::Timestamp());
    });
}

void MetadataStorageInMemoryTransaction::createDirectoryRecursive(const std::string & path)
{
    operations.emplace_back([this, path]()
    {
        /// Split in string space rather than through `std::filesystem::path`: these are logical
        /// metadata paths, always separated by `/`, and on Windows `std::filesystem::path` would
        /// also split on a backslash and decode the bytes through the active code page.
        std::string accumulated;
        if (path.starts_with('/'))
            accumulated = "/";
        for (const auto component : std::views::split(std::string_view(path), '/'))
        {
            /// Repeated or trailing slashes yield empty components (`a/` splits as `a`, ``), which
            /// would otherwise create a bogus `a//` entry: an empty-named child of `a/`.
            if (component.empty())
                continue;
            accumulated.append(component.begin(), component.end());
            accumulated += '/';

            /// Match `DiskLocal::createDirectories` semantics: refuse to traverse a path component
            /// that already exists as a file. Without this check, `createDirectoryRecursive("a/b")`
            /// would silently insert directory entries even when a file `a` already exists,
            /// fabricating an impossible state where a path is both a file and a directory prefix.
            std::string without_trailing_slash = accumulated.substr(0, accumulated.size() - 1);
            if (metadata_storage.findFile(without_trailing_slash) != nullptr)
                throw Exception(ErrorCodes::FILE_ALREADY_EXISTS,
                    "Cannot create directory {}: a file exists at intermediate path {}", path, without_trailing_slash);

            recordDirBefore(accumulated);
            metadata_storage.directories.try_emplace(accumulated, Poco::Timestamp());
        }
    });
}

void MetadataStorageInMemoryTransaction::removeDirectory(const std::string & path)
{
    operations.emplace_back([this, path]()
    {
        std::string normalized = path;
        if (!normalized.empty() && normalized.back() != '/')
            normalized += '/';

        if (!metadata_storage.directories.contains(normalized))
            throw Exception(ErrorCodes::DIRECTORY_DOESNT_EXIST, "Directory does not exist: {}", path);

        /// Match `DiskLocal::removeDirectory` semantics (`rmdir`): reject if the directory is not empty.
        for (const auto & [file_path, _] : metadata_storage.files)
        {
            if (file_path.starts_with(normalized))
                throw Exception(ErrorCodes::CANNOT_RMDIR, "Directory is not empty: {}", path);
        }

        auto dir_it = metadata_storage.directories.upper_bound(normalized);
        if (dir_it != metadata_storage.directories.end() && dir_it->first.starts_with(normalized))
            throw Exception(ErrorCodes::CANNOT_RMDIR, "Directory is not empty: {}", path);

        recordDirBefore(normalized);
        metadata_storage.directories.erase(normalized);
    });
}

void MetadataStorageInMemoryTransaction::removeRecursive(
    const std::string & path,
    const ShouldRemoveObjectsPredicate & /*should_remove_objects*/)
{
    operations.emplace_back([this, path]()
    {
        std::string prefix = path;
        if (!prefix.empty() && prefix.back() != '/')
            prefix += '/';

        /// Remove files with this prefix
        for (auto it = metadata_storage.files.begin(); it != metadata_storage.files.end();)
        {
            if (it->first.starts_with(prefix) || it->first == path)
            {
                recordFileBefore(it->first);
                recordBlobGroupBefore(it->second.blob_group);

                auto & blob_group = it->second.blob_group;
                blob_group->ref_count -= 1;

                /// The `should_remove_objects` predicate (built from `keep_all_shared_data` /
                /// `file_names_remove_metadata_only`) is intentionally ignored for this backend: once the
                /// last metadata owner is unlinked (`ref_count == 0`), the underlying objects must always be
                /// released. See the detailed rationale in `unlinkFile` — for the non-durable, node-local,
                /// zero-copy-disabled `memory` backend there is no out-of-band owner keeping the blobs alive,
                /// so honoring `keep_shared_data` would leak the borrowed cache segments. In particular
                /// `DataPartsExchange.cpp` cleans up an aborted fetch with an unconditional
                /// `removeSharedRecursive(true)`, whose predicate always returns `false`.
                if (blob_group->ref_count == 0)
                {
                    for (const auto & obj : blob_group->objects)
                        objects_to_remove.push_back(obj);
                }
                it = metadata_storage.files.erase(it);
            }
            else
            {
                ++it;
            }
        }

        /// Remove directories with this prefix
        auto dir_it = metadata_storage.directories.lower_bound(prefix);
        while (dir_it != metadata_storage.directories.end() && dir_it->first.starts_with(prefix))
        {
            recordDirBefore(dir_it->first);
            dir_it = metadata_storage.directories.erase(dir_it);
        }

        /// Also remove the directory itself
        recordDirBefore(prefix);
        metadata_storage.directories.erase(prefix);
    });
}

void MetadataStorageInMemoryTransaction::createHardLink(const std::string & path_from, const std::string & path_to)
{
    operations.emplace_back([this, path_from, path_to]()
    {
        auto * entry = metadata_storage.findFile(path_from);
        if (!entry)
            throw Exception(ErrorCodes::FILE_DOESNT_EXIST, "File does not exist: {}", path_from);

        if (metadata_storage.findFile(path_to))
            throw Exception(ErrorCodes::FILE_ALREADY_EXISTS, "File already exists: {}", path_to);

        /// Match disk-backed semantics (`link(2)`): the destination's parent directory must exist,
        /// and there must be no directory occupying the destination path. Without these checks the
        /// in-memory storage can create unreachable orphan entries (e.g. `non_existing/file`) or
        /// represent a path that is simultaneously a file and a directory prefix.
        auto last_slash = path_to.rfind('/');
        if (last_slash != std::string::npos && last_slash > 0)
        {
            std::string parent = path_to.substr(0, last_slash + 1);
            if (!metadata_storage.directories.contains(parent))
                throw Exception(ErrorCodes::DIRECTORY_DOESNT_EXIST,
                    "Cannot create hardlink at {}: parent directory does not exist", path_to);
        }
        if (metadata_storage.directories.contains(path_to + "/"))
            throw Exception(ErrorCodes::FILE_ALREADY_EXISTS,
                "Cannot create hardlink at {}: a directory already exists at this path", path_to);

        recordFileBefore(path_to);
        recordBlobGroupBefore(entry->blob_group);

        /// Share the blob group between source and destination so all hardlinks observe
        /// the same object list, inline data, and modification time (matching disk inode semantics).
        entry->blob_group->ref_count += 1;
        auto & new_entry = metadata_storage.files[path_to];
        new_entry.blob_group = entry->blob_group;
    });
}

void MetadataStorageInMemoryTransaction::moveFile(const std::string & path_from, const std::string & path_to)
{
    operations.emplace_back([this, path_from, path_to]()
    {
        auto it_from = metadata_storage.files.find(path_from);
        if (it_from == metadata_storage.files.end())
            throw Exception(ErrorCodes::FILE_DOESNT_EXIST, "File does not exist: {}", path_from);

        /// Match `DiskLocal::moveFile` semantics (`renameNoReplace`): reject if destination exists.
        /// Callers that need overwrite go through `replaceFile`, which routes through unlink semantics.
        if (metadata_storage.files.contains(path_to))
            throw Exception(ErrorCodes::FILE_ALREADY_EXISTS, "File already exists: {}", path_to);

        /// Match disk-backed semantics (`rename(2)`): the destination's parent directory must exist,
        /// and there must be no directory occupying the destination path. Without these checks the
        /// in-memory storage could create orphan entries (e.g. `non_existing/file`) or represent a
        /// path that is simultaneously a file and a directory prefix.
        auto last_slash = path_to.rfind('/');
        if (last_slash != std::string::npos && last_slash > 0)
        {
            std::string parent = path_to.substr(0, last_slash + 1);
            if (!metadata_storage.directories.contains(parent))
                throw Exception(ErrorCodes::DIRECTORY_DOESNT_EXIST,
                    "Cannot move file to {}: parent directory does not exist", path_to);
        }
        if (metadata_storage.directories.contains(path_to + "/"))
            throw Exception(ErrorCodes::FILE_ALREADY_EXISTS,
                "Cannot move file to {}: a directory already exists at this path", path_to);

        recordFileBefore(path_from);
        recordFileBefore(path_to);

        /// Re-key the node instead of inserting `path_to` while `it_from` is alive:
        /// the insertion may rehash `files` and invalidate `it_from`.
        auto node = metadata_storage.files.extract(it_from);
        node.key() = path_to;
        metadata_storage.files.insert(std::move(node));
    });
}

void MetadataStorageInMemoryTransaction::moveDirectory(const std::string & path_from, const std::string & path_to)
{
    operations.emplace_back([this, path_from, path_to]()
    {
        std::string prefix_from = path_from;
        if (!prefix_from.empty() && prefix_from.back() != '/')
            prefix_from += '/';

        std::string prefix_to = path_to;
        if (!prefix_to.empty() && prefix_to.back() != '/')
            prefix_to += '/';

        /// Reject moves where destination is the source itself or inside the source subtree
        /// (e.g. `a -> a/b`), matching `DiskLocal::moveDirectory` which would fail via `rename`.
        if (prefix_from == prefix_to || prefix_to.starts_with(prefix_from))
            throw Exception(ErrorCodes::FILE_ALREADY_EXISTS,
                "Cannot move directory {} to {}: destination is inside the source subtree",
                path_from, path_to);

        /// Match `DiskLocal::moveDirectory` semantics (`rename`): fail when the source does not
        /// exist as a directory. Without this check, a move of a non-existent source still
        /// inserts `prefix_to` into `directories`, fabricating an empty destination directory.
        if (!metadata_storage.directories.contains(prefix_from))
            throw Exception(ErrorCodes::DIRECTORY_DOESNT_EXIST,
                "Source directory does not exist: {}", path_from);

        /// Match `DiskLocal::moveDirectory` semantics (`rename`): reject moves whose destination
        /// already exists as a file or as a directory. Without this check, the loop below would
        /// silently merge source entries into the existing destination tree (overwriting any
        /// conflicting files), which diverges from `MetadataStorageFromDisk` and can hide bugs
        /// that depend on rename atomicity.
        std::string path_to_no_slash = prefix_to.substr(0, prefix_to.size() - 1);
        if (metadata_storage.findFile(path_to_no_slash) != nullptr)
            throw Exception(ErrorCodes::FILE_ALREADY_EXISTS,
                "Cannot move directory {} to {}: a file already exists at destination",
                path_from, path_to);
        if (metadata_storage.directories.contains(prefix_to))
            throw Exception(ErrorCodes::FILE_ALREADY_EXISTS,
                "Cannot move directory {} to {}: destination directory already exists",
                path_from, path_to);

        /// Match `DiskLocal::moveDirectory` semantics (`rename`): the destination's parent directory
        /// must exist. Without this check, `moveDirectory("a", "x/y")` would succeed even when `x/`
        /// has never been created, producing an invalid topology (the moved subtree becomes
        /// unreachable from a recursive listing rooted at `/`).
        if (prefix_to.size() > 1)
        {
            auto parent_end = prefix_to.rfind('/', prefix_to.size() - 2);
            if (parent_end != std::string::npos && parent_end > 0)
            {
                std::string parent = prefix_to.substr(0, parent_end + 1);
                if (!metadata_storage.directories.contains(parent))
                    throw Exception(ErrorCodes::DIRECTORY_DOESNT_EXIST,
                        "Cannot move directory {} to {}: parent of destination does not exist",
                        path_from, path_to);
            }
        }

        /// Move files
        std::vector<std::pair<std::string, MetadataStorageInMemory::FileEntry>> to_move;
        for (auto it = metadata_storage.files.begin(); it != metadata_storage.files.end();)
        {
            if (it->first.starts_with(prefix_from))
            {
                std::string new_path = prefix_to + it->first.substr(prefix_from.size());
                recordFileBefore(it->first);
                recordFileBefore(new_path);
                to_move.emplace_back(new_path, std::move(it->second));
                it = metadata_storage.files.erase(it);
            }
            else
            {
                ++it;
            }
        }
        for (auto & [new_path, entry] : to_move)
            metadata_storage.files[new_path] = std::move(entry);

        /// Move directories, preserving each directory's modification time. The source entry
        /// `prefix_from` is itself part of this range (it starts with `prefix_from`), so it is
        /// renamed to `prefix_to` here together with its whole subtree; no separate handling of
        /// the directory itself is needed.
        std::vector<std::pair<std::string, Poco::Timestamp>> dirs_to_add;
        auto dir_it = metadata_storage.directories.lower_bound(prefix_from);
        while (dir_it != metadata_storage.directories.end() && dir_it->first.starts_with(prefix_from))
        {
            dirs_to_add.emplace_back(prefix_to + dir_it->first.substr(prefix_from.size()), dir_it->second);
            recordDirBefore(dir_it->first);
            dir_it = metadata_storage.directories.erase(dir_it);
        }
        for (auto & [d, timestamp] : dirs_to_add)
        {
            recordDirBefore(d);
            metadata_storage.directories[d] = timestamp;
        }
    });
}

void MetadataStorageInMemoryTransaction::replaceFile(const std::string & path_from, const std::string & path_to)
{
    operations.emplace_back([this, path_from, path_to]()
    {
        auto it_from = metadata_storage.files.find(path_from);
        if (it_from == metadata_storage.files.end())
            throw Exception(ErrorCodes::FILE_DOESNT_EXIST, "File does not exist: {}", path_from);

        /// Self-replace is a no-op. Without this guard the destination lookup would alias
        /// `it_from`, the subsequent erase of `it_to` would invalidate `it_from`, and the move
        /// from `it_from->second` would dereference an invalidated iterator (undefined behavior).
        if (path_from == path_to)
            return;

        /// Match disk-backed semantics (`rename(2)`): the destination's parent directory must exist,
        /// and there must be no directory occupying the destination path. Without these checks the
        /// in-memory storage could create orphan entries or a path that is simultaneously a file
        /// and a directory prefix.
        auto last_slash = path_to.rfind('/');
        if (last_slash != std::string::npos && last_slash > 0)
        {
            std::string parent = path_to.substr(0, last_slash + 1);
            if (!metadata_storage.directories.contains(parent))
                throw Exception(ErrorCodes::DIRECTORY_DOESNT_EXIST,
                    "Cannot replace file at {}: parent directory does not exist", path_to);
        }
        if (metadata_storage.directories.contains(path_to + "/"))
            throw Exception(ErrorCodes::FILE_ALREADY_EXISTS,
                "Cannot replace file at {}: a directory already exists at this path", path_to);

        recordFileBefore(path_from);
        recordFileBefore(path_to);

        auto it_to = metadata_storage.files.find(path_to);
        if (it_to != metadata_storage.files.end())
        {
            recordBlobGroupBefore(it_to->second.blob_group);
            auto & blob_group = it_to->second.blob_group;
            blob_group->ref_count -= 1;
            if (blob_group->ref_count == 0)
            {
                for (const auto & obj : blob_group->objects)
                    objects_to_remove.push_back(obj);
            }
            metadata_storage.files.erase(it_to);
        }

        /// Re-key the node instead of inserting `path_to` while `it_from` is alive:
        /// the insertion may rehash `files` and invalidate `it_from`.
        auto node = metadata_storage.files.extract(it_from);
        node.key() = path_to;
        metadata_storage.files.insert(std::move(node));
    });
}

void MetadataStorageInMemoryTransaction::createMetadataFile(const std::string & path, const StoredObjects & objects)
{
    operations.emplace_back([this, path, objects]()
    {
        /// Match `MetadataStorageFromDisk` semantics (see `gtest_metadata_local_disk`
        /// `TestNonExistingObjectsInTransaction`): refuse to create a file when its parent
        /// directory does not exist. The disk-backed implementation fails when opening the
        /// underlying metadata file; without this check, in-memory transactions can fabricate
        /// orphan paths like `non-existing/file.txt` whose parent was never created.
        auto last_slash = path.rfind('/');
        if (last_slash != std::string::npos && last_slash > 0)
        {
            std::string parent = path.substr(0, last_slash + 1);
            if (!metadata_storage.directories.contains(parent))
                throw Exception(ErrorCodes::DIRECTORY_DOESNT_EXIST,
                    "Cannot create file {}: parent directory does not exist", path);
        }

        /// Reject creating a file at a path that already exists as a directory. Disk-backed
        /// metadata storage rejects this naturally because the underlying filesystem cannot
        /// have a file and a directory with the same name; without this check, in-memory
        /// metadata could represent that impossible state and confuse subsequent operations.
        if (metadata_storage.directories.contains(path + "/"))
            throw Exception(ErrorCodes::FILE_ALREADY_EXISTS,
                "Cannot create file {}: a directory already exists at this path", path);

        auto it = metadata_storage.files.find(path);
        if (it != metadata_storage.files.end())
        {
            /// Rewriting an existing file must preserve hardlink semantics:
            /// disk-backed metadata storage shares one inode across hardlinks, so updating
            /// metadata via any link is observable from every other link (see `TestHardlinkRewrite`
            /// in `gtest_metadata_local_disk.cpp`). Update the shared `BlobGroup` in place
            /// instead of replacing the pointer for just this path.
            recordBlobGroupBefore(it->second.blob_group);
            auto & blob_group = it->second.blob_group;
            for (const auto & obj : blob_group->objects)
                objects_to_remove.push_back(obj);
            blob_group->objects = objects;
            blob_group->inline_data.clear();
            blob_group->last_modified = Poco::Timestamp();
        }
        else
        {
            recordFileBefore(path);
            auto & entry = metadata_storage.files[path];
            entry.blob_group->objects = objects;
            entry.blob_group->last_modified = Poco::Timestamp();
        }
    });
}

void MetadataStorageInMemoryTransaction::addBlobToMetadata(const std::string & path, const StoredObject & object)
{
    operations.emplace_back([this, path, object]()
    {
        auto * entry = metadata_storage.findFile(path);
        if (!entry)
        {
            /// Reject implicit file creation at a path that already exists as a directory,
            /// matching the same constraint enforced in `createMetadataFile`.
            if (metadata_storage.directories.contains(path + "/"))
                throw Exception(ErrorCodes::FILE_ALREADY_EXISTS,
                    "Cannot create file {}: a directory already exists at this path", path);

            /// Match `MetadataStorageFromDisk::AddBlobOperation` semantics: implicit creation goes
            /// through `WriteFileOperation`, which fails if the parent directory is missing. Without
            /// this check, a transaction could create orphan paths (e.g. `non_existing/file`) that
            /// disk-backed metadata would reject.
            auto last_slash = path.rfind('/');
            if (last_slash != std::string::npos && last_slash > 0)
            {
                std::string parent = path.substr(0, last_slash + 1);
                if (!metadata_storage.directories.contains(parent))
                    throw Exception(ErrorCodes::DIRECTORY_DOESNT_EXIST,
                        "Cannot create file {}: parent directory does not exist", path);
            }

            /// Create new file entry if it doesn't exist
            recordFileBefore(path);
            metadata_storage.files[path] = MetadataStorageInMemory::FileEntry{};
            entry = &metadata_storage.files[path];
        }
        recordBlobGroupBefore(entry->blob_group);
        /// An empty append must not record the object. `supportsEmptyFilesWithoutBlobs()` is true
        /// for this backend, so `DiskObjectStorageTransaction` cancels the blob write when nothing
        /// was written and the backing object is never created; appending the zero-byte
        /// `StoredObject` here would leave the file pointing at a blob that does not exist, and a
        /// later read of the file would fail with `FILE_DOESNT_EXIST`. The file entry itself is
        /// still created above: the first append must materialize the file even when it is empty.
        if (object.bytes_size > 0)
        {
            /// Inline data and backing objects are mutually exclusive representations of the file
            /// content (`DiskObjectStorage::prepareRead` asserts this). The inline payload cannot be
            /// moved into a blob from the metadata layer, and keeping both would make reads return
            /// only the stale inline prefix, so reject appending to an inline-backed file.
            if (!entry->blob_group->inline_data.empty())
                throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                    "Cannot append to file {}: its content is stored inline in the metadata", path);
            entry->blob_group->objects.push_back(object);
        }
        entry->blob_group->last_modified = Poco::Timestamp();
    });
}

void MetadataStorageInMemoryTransaction::truncateFile(const std::string & path, size_t target_size)
{
    operations.emplace_back([this, path, target_size]()
    {
        auto * entry = metadata_storage.findFile(path);
        if (!entry)
        {
            /// Mirror the disk-backed `TruncateMetadataFileOperation`: truncating a missing file to
            /// zero is an idempotent no-op, and only a non-zero target size is an error. This keeps the
            /// public `IDisk::truncateFile` contract identical across metadata backends, as codified by
            /// `DiskObjectStorageTest.TruncateFileToZero`.
            if (target_size == 0)
                return;
            throw Exception(ErrorCodes::FILE_DOESNT_EXIST, "File does not exist: {}", path);
        }

        recordBlobGroupBefore(entry->blob_group);

        /// A plain metadata file created by `writeStringToFile` has no backing objects: its inline
        /// data is the whole payload, so truncation shrinks the inline data itself.
        if (entry->blob_group->objects.empty())
        {
            auto & inline_data = entry->blob_group->inline_data;
            if (target_size > inline_data.size())
                throw Exception(ErrorCodes::LOGICAL_ERROR, "File {} can't be truncated to size {}", path, target_size);
            inline_data.resize(target_size);
            entry->blob_group->last_modified = Poco::Timestamp();
            return;
        }

        auto & objects = entry->blob_group->objects;
        size_t current_size = 0;
        for (const auto & obj : objects)
            current_size += obj.bytes_size;

        while (current_size > target_size && !objects.empty())
        {
            current_size -= objects.back().bytes_size;
            objects_to_remove.push_back(objects.back());
            objects.pop_back();
        }

        if (current_size != target_size)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "File {} can't be truncated to size {}", path, target_size);

        entry->blob_group->last_modified = Poco::Timestamp();
    });
}

ObjectStorageKey MetadataStorageInMemoryTransaction::generateObjectKeyForPath(const std::string & /* path */)
{
    return metadata_storage.key_generator->generate();
}

StoredObjects MetadataStorageInMemoryTransaction::getSubmittedForRemovalBlobs()
{
    return objects_to_remove;
}

}
