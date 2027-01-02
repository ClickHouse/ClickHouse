#include <base/pathToString.h>
#include <Disks/DiskObjectStorage/MetadataStorages/PlainRewritable/MetadataStorageFromPlainRewritableObjectStorage.h>
#include <Disks/DiskObjectStorage/MetadataStorages/PlainRewritable/MetadataStorageFromPlainRewritableObjectStorageOperations.h>
#include <Disks/DiskObjectStorage/MetadataStorages/PlainRewritable/Metadata/FsSnapshot.h>
#include <Disks/DiskObjectStorage/MetadataStorages/PlainRewritable/Metadata/FsMetadata.h>
#include <Disks/DiskObjectStorage/MetadataStorages/PlainRewritable/Metadata/PlainRewritableSnapshotFile.h>
#include <Disks/DiskObjectStorage/MetadataStorages/PlainRewritable/Metadata/PrefixPath.h>
#include <Disks/DiskObjectStorage/MetadataStorages/PlainRewritable/Transactions/UncommittedState.h>
#include <Disks/DiskObjectStorage/MetadataStorages/PlainRewritable/Transactions/Preconditions.h>
#include <Disks/DiskObjectStorage/MetadataStorages/PlainRewritable/PlainRewritableLayout.h>
#include <Disks/DiskObjectStorage/MetadataStorages/PlainRewritable/PlainRewritableMetrics.h>
#include <Disks/DiskObjectStorage/MetadataStorages/StaticDirectoryIterator.h>
#include <Disks/DiskObjectStorage/MetadataStorages/NormalizedPath.h>
#include <Disks/DiskObjectStorage/ObjectStorages/ObjectStorageIterator.h>
#include <Disks/DiskObjectStorage/ObjectStorages/StoredObject.h>
#include <Disks/WriteMode.h>
#include <Core/BackgroundSchedulePool.h>
#include <Interpreters/Context.h>
#include <Parsers/StorageID.h>

#include <cstddef>
#include <memory>
#include <optional>
#include <unordered_map>
#include <unordered_set>
#include <vector>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <IO/WriteSettings.h>
#include <IO/S3Common.h>
#include <IO/WriteBufferFromFileBase.h>
#include <IO/WriteBufferFromString.h>
#include <IO/SharedThreadPools.h>
#include <Poco/Timestamp.h>
#include <Common/CurrentMetrics.h>
#include <Common/ErrnoException.h>
#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/ObjectStorageKey.h>
#include <Common/ProfileEvents.h>
#include <Common/getRandomASCIIString.h>
#include <Common/randomSeed.h>
#include <Common/logger_useful.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/setThreadName.h>
#include <Common/thread_local_rng.h>
#include <Common/threadPoolCallbackRunner.h>

#if USE_AZURE_BLOB_STORAGE
#    include <azure/storage/common/storage_exception.hpp>
#endif

namespace ProfileEvents
{
    extern const Event DiskPlainRewritableLegacyLayoutDiskCount;
    extern const Event DiskPlainRewritableSnapshotRead;
    extern const Event DiskPlainRewritableSnapshotWritten;
    extern const Event DiskPlainRewritableSnapshotWriteFailed;
    extern const Event DiskPlainRewritableOrphanedObjectsRemoved;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int ABORTED;
    extern const int AZURE_BLOB_STORAGE_ERROR;
    extern const int BAD_ARGUMENTS;
    extern const int FILE_DOESNT_EXIST;
    extern const int INCORRECT_DATA;
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
    extern const int S3_ERROR;
}

namespace FailPoints
{
    extern const char plain_object_storage_pause_before_first_conditional_snapshot_write[];
    extern const char plain_rewritable_object_storage_azure_not_found_on_init[];
}

namespace
{

fs::path normalizeDirectoryPath(const fs::path & path)
{
    return path / "";
}

/// The names of `PlainRewritableLayout::generateRemovedName` are used for the leftovers of a removal that has
/// been committed but not finished, and are deleted on the next load if they are marked as such, so nobody may
/// introduce a new top-level entry with such a name from now on. An entry of this shape that already exists on
/// a disk is not affected: without a marker it is ordinary data (see `PlainRewritableLayout::REMOVED_NAME_PREFIX`),
/// created by a version that reserved nothing, so it stays usable - it can be rewritten and written into.
/// A marked entry is never loaded, so it never exists here, and the check rejects it too.
void checkNotReservedPath(const std::string & path, const UncommittedState & uncommitted_state)
{
    const auto removed_name = PlainRewritableLayout::getRemovedNameOfLocalPath(path);
    if (!removed_name || uncommitted_state.existsFileOrDirectory(*removed_name))
        return;

    throw Exception(
        ErrorCodes::BAD_ARGUMENTS,
        "Cannot create '{}' on a plain_rewritable disk: the names of '{}' followed by {} lowercase Latin letters are reserved",
        path,
        PlainRewritableLayout::REMOVED_NAME_PREFIX,
        PlainRewritableLayout::REMOVED_NAME_RANDOM_PART_SIZE);
}

std::optional<std::string> getBlobKeyIfExists(const FsSnapshot & snapshot, const NormalizedPath & path)
{
    const auto directory = snapshot.getDirectoryRemoteInfo(pathToGenericString(path.parent_path()));
    if (!directory)
        return std::nullopt;

    const auto file_name = pathToGenericString(path.filename());
    const auto it = directory->files.find(file_name);
    if (it == directory->files.end())
        return std::nullopt;

    return getBlobKey(*directory, file_name, it->second);
}

/// The pages of one listing can only be fetched one after another, so enumerating a disk that holds
/// hundreds of thousands of objects takes hundreds of sequential requests, and no amount of threads
/// makes it faster. Directory names in this layout are random strings produced by `getRandomASCIIString`,
/// so grouping them by their first characters splits the key space into nearly equal parts that can be
/// listed in parallel. This alphabet must stay in sync with `getRandomASCIIString`; names outside of it
/// (written by another implementation) are still enumerated, by the two boundary shards below.
constexpr std::string_view DIRECTORY_NAME_ALPHABET = "abcdefghijklmnopqrstuvwxyz";

/// The point of the sharded listing is to replace many sequential pages with a few parallel ones,
/// so it only pays off once a plain listing would need many pages. Until then a plain listing costs
/// a single request while a sharded one costs one request per shard.
constexpr size_t MIN_DIRECTORIES_TO_LIST_IN_PARALLEL = 4096;

/// A listing returns at most `list_object_keys_size` (1000 by default) objects per request, so this
/// is how many directories a single shard should cover for its listing to fit in about one page.
/// It only controls how the work is split: a shard that turns out bigger is simply paginated.
constexpr size_t DIRECTORIES_PER_LISTING_SHARD = 64;

/// A longer prefix means more shards; 26^3 shards would be far more requests than pages to fetch.
constexpr size_t MAX_SHARD_PREFIX_LENGTH = 3;

/// A `__meta/{directory}/prefix.path` object, which is what makes a directory of the disk exist.
struct DirectoryObject
{
    std::string object_path;
    std::string remote_path;
    std::optional<ObjectMetadata> metadata;
};

/// The outcome of loading one directory. `loaded` stays false for a directory that disappeared while
/// it was being read, which is not an error: it is simply absent from the resulting layout.
struct DirectoryLoadResult
{
    bool loaded = false;
    /// The directory is a leftover of a removal that was committed but not finished: it is not put into
    /// the layout, its objects are deleted instead.
    bool is_orphaned = false;
    std::string object_path;
    std::string local_path;
    DirectoryRemoteInfo info;
};

/// Split `names` into groups by their common prefix, so that listing every returned prefix in turn
/// enumerates exactly the same objects as listing the whole directory, but in `target_count` requests
/// that can run in parallel.
std::vector<std::string> makeListingShards(const std::vector<std::string> & names, size_t target_count)
{
    std::unordered_set<std::string> prefixes;
    for (size_t length = 1; length <= MAX_SHARD_PREFIX_LENGTH; ++length)
    {
        prefixes.clear();
        for (const auto & name : names)
            prefixes.emplace(name, 0, length);
        if (prefixes.size() >= target_count)
            break;
    }
    return {prefixes.begin(), prefixes.end()};
}

DirectoryRemoteInfo makeRootDirectoryInfo()
{
    return DirectoryRemoteInfo{PlainRewritableLayout::ROOT_DIRECTORY_TOKEN, "fake_etag", 0, {}};
}

/// Only the root directory without files.
bool isEmptyLayout(const PlainRewritableRemoteLayout & remote_layout)
{
    if (remote_layout.empty())
        return true;
    if (remote_layout.size() > 1)
        return false;
    const auto & [path, info] = *remote_layout.begin();
    return path.empty() && info.files.empty();
}

/// How soon a failed snapshot write is retried, unless the configured delay is larger.
constexpr UInt64 SNAPSHOT_WRITE_RETRY_DELAY_MS = 1000;

/// The attribute of the snapshot file with the token of the object that wrote it, see `SnapshotBase`.
constexpr auto SNAPSHOT_WRITER_ATTRIBUTE = "writer";

/// The value of that attribute in a file without the state is the token with this prefix. Such a file is never the state
/// that a writer confirms after its publication (see `confirmSnapshotBase`): only the presence of the attribute matters.
constexpr std::string_view SNAPSHOT_WITHOUT_STATE_WRITER_PREFIX = "without_state.";

/// How many times a file without the state is written on the condition of the file that is there, when other servers
/// keep replacing the file (see `writeSnapshotWithoutState`).
constexpr size_t SNAPSHOT_WITHOUT_STATE_MAX_ATTEMPTS = 10;

/// After a listing of the whole storage that was needed to publish the snapshot, the next one starts not sooner than
/// in this many durations of it.
constexpr int SNAPSHOT_RELIST_PAUSE_FACTOR = 10;

/// The pause between such listings is doubled while they keep being needed, up to this one.
constexpr std::chrono::steady_clock::duration SNAPSHOT_RELIST_MAX_PAUSE = std::chrono::hours(1);

/// The token of a snapshot writer, see `SnapshotBase`. It has a generator of its own: `thread_local_rng` gives the
/// names of the directories in the object storage, and the token of a new storage must not change which names follow.
std::string generateSnapshotWriterToken()
{
    pcg64 rng(randomSeed());
    return getRandomASCIIString(32, rng);
}

/// Whether the current exception is the object storage refusing a conditional write because the object is not the
/// expected one. It only tells an expected outcome from a failure in the log: both are handled in the same way.
bool isCurrentExceptionFailedWriteCondition()
{
    const auto code = getCurrentExceptionCode();
    if (code != ErrorCodes::S3_ERROR && code != ErrorCodes::AZURE_BLOB_STORAGE_ERROR)
        return false;

    /// `NoSuchKey` is the answer when the object that the write is conditional on was removed,
    /// `ConditionalRequestConflict` when another conditional request to the object is in progress.
    const auto message = getCurrentExceptionMessage(/*with_stacktrace=*/ false);
    return message.contains("PreconditionFailed") || message.contains("ConditionNotMet")
        || message.contains("ConditionalRequestConflict") || message.contains("NoSuchKey");
}

}

PlainRewritableRemoteLayout MetadataStorageFromPlainRewritableObjectStorage::getCurrentLayout() const
{
    return getLayoutOf(*fs.takeReadOnlySnapshot());
}

PlainRewritableRemoteLayout MetadataStorageFromPlainRewritableObjectStorage::getLayoutOf(const FsSnapshot & tree)
{
    PlainRewritableRemoteLayout result;
    for (auto & [path, info] : tree.getSubtreeRemoteInfo(""))
    {
        /// Virtual directories (created only as parents of the real ones) are not stored anywhere.
        if (info)
            result.emplace(path, std::move(*info));
    }
    return result;
}

MetadataStorageFromPlainRewritableObjectStorage::SnapshotRole MetadataStorageFromPlainRewritableObjectStorage::chooseSnapshotRole() const
{
    if (!snapshot_settings.enabled)
        return SnapshotRole::None;

    /// A reader may read the snapshot at any moment, so the writer has to replace it atomically. An object storage that
    /// creates or truncates the destination before uploading (HDFS, OneLake) would expose an incomplete snapshot and lose
    /// the previous one on a failed write, so snapshots are not used there at all: neither written nor read.
    if (!object_storage->supportsAtomicWrite())
        return SnapshotRole::None;

    return isReadOnlyDisk() ? SnapshotRole::Reader : SnapshotRole::Writer;
}

MetadataStorageFromPlainRewritableObjectStorage::SnapshotFileContents MetadataStorageFromPlainRewritableObjectStorage::tryReadSnapshotFile(
    const LoggerPtr & log, bool skip_if_unchanged, bool read_contents) const
{
    SnapshotFileContents result;
    const auto key = layout->constructSnapshotObjectKey();

    const auto metadata = object_storage->tryGetObjectMetadata(key, /*with_tags=*/ false);
    if (!metadata)
    {
        LOG_DEBUG(log, "There is no snapshot file '{}'", key);
        return result;
    }

    result.exists = true;
    if (metadata->isEtagUsableAsCacheKey())
        result.etag = metadata->etag;

    /// A file without the token of its writer was written by a server that did not know that other servers write to the
    /// storage (see the comment on the class), so it may have replaced a newer file of one of them. The marker is looked
    /// at after the file: if there is no marker by now, nobody has written under the rules of such a storage before the
    /// file was seen, so there was no newer file to replace.
    auto may_have_replaced_newer_file = [&]
    {
        if (metadata->attributes.contains(SNAPSHOT_WRITER_ATTRIBUTE) || !hasMarkerOfStorageSharedWithOtherServers())
            return false;

        LOG_DEBUG(log, "The snapshot file '{}' was written by a server that did not know that other servers write to the storage, "
            "so the state will be loaded by listing the object storage", key);
        return true;
    };

    /// The same snapshot was already applied, there is nothing new to read.
    /// Only a strong ETag proves that: a weak or missing one may stay the same after a rewrite.
    if (skip_if_unchanged && !result.etag.empty() && result.etag == applied_snapshot_etag)
    {
        /// The ETag tells the content of the file, but neither the token nor the marker: such a server can write
        /// the content that was applied here once more, over a newer file. So the file that was applied is checked
        /// as well, also when it had the token, or there was no marker, at the time it was applied.
        if (may_have_replaced_newer_file())
            return result;

        result.unchanged = true;
        return result;
    }

    /// The state was loaded by listing the object storage while this file already existed, so applying the file would
    /// roll the state back (e.g. after a single failed read of the file).
    if (!result.etag.empty() && result.etag == superseded_snapshot_etag)
    {
        LOG_DEBUG(log, "The snapshot file '{}' is not newer than the state loaded by listing the object storage", key);
        return result;
    }

    if (!read_contents)
        return result;

    if (may_have_replaced_newer_file())
        return result;

    try
    {
        auto read_settings = getReadSettings();
        read_settings.enable_filesystem_cache = false;

        /// Pin the download to the generation seen by `HEAD`: the file is rewritten while readers download it, and a download
        /// may consist of several requests (ranged reads, retries), which must not splice bytes from different snapshots.
        /// A changed generation makes the read fail, and the state is loaded by listing the object storage.
        StoredObject object(key, /*local_path*/ "", metadata->size_bytes);
        object.etag = result.etag;
        auto in = object_storage->readObject(object, read_settings, metadata->size_bytes);
        result.layout = readPlainRewritableSnapshot(*in);
        if (result.layout)
            LOG_DEBUG(log, "Read the snapshot file '{}' ({} bytes) with {} directories", key, metadata->size_bytes, result.layout->size());
        else
            LOG_DEBUG(log, "The snapshot file '{}' has no state: a server could not write its changes to it, so the state will be loaded by listing the object storage", key);
    }
    catch (...)
    {
        /// The snapshot is only a copy of the state that can always be rebuilt from the object storage, so a file that
        /// cannot be read (e.g. written by a newer version in a newer format, or removed just now) does not make the disk unusable.
        /// Listing is not destructive: a read-only disk does not modify anything.
        tryLogCurrentException(log, fmt::format("Cannot read the snapshot file '{}', the state will be loaded by listing the object storage", key));
    }

    return result;
}

std::vector<MetadataStorageFromPlainRewritableObjectStorage::TombstoneMarkerObject>
MetadataStorageFromPlainRewritableObjectStorage::readTombstoneMarkers(const ReadSettings & settings) const
{
    std::vector<TombstoneMarkerObject> result;
    for (auto iterator = object_storage->iterate(layout->constructTombstoneDirectoryKey(), 0, /*with_tags=*/ false, std::nullopt); iterator->isValid(); iterator->next())
    {
        const auto marker = iterator->current();
        auto marker_key = layout->parseTombstoneMarkerKey(marker->getPath());
        if (!marker_key)
            continue;

        std::string content;
        try
        {
            auto read_buf = object_storage->readObject(StoredObject(marker->getPath()), settings);
            readStringUntilEOF(content, *read_buf);
        }
#if USE_AWS_S3
        catch (const S3Exception & e)
        {
            /// The removal has just been finished or rolled back by a concurrent transaction.
            if (e.getS3ErrorCode() == Aws::S3::S3Errors::NO_SUCH_KEY)
                continue;
            throw;
        }
#endif
#if USE_AZURE_BLOB_STORAGE
        catch (const Azure::Storage::StorageException & e)
        {
            if (e.StatusCode == Azure::Core::Http::HttpStatusCode::NotFound)
                continue;
            throw;
        }
#endif
        catch (const ErrnoException & e)
        {
            /// The same for the local object storage.
            if (e.getErrno() == ENOENT)
                continue;
            throw;
        }
        catch (...)
        {
            throw;
        }

        result.push_back({std::move(marker_key->removed_name), std::move(marker_key->owner), marker->getPath(), std::move(content)});
    }
    return result;
}

std::vector<MetadataStorageFromPlainRewritableObjectStorage::TargetReadFromBackup>
MetadataStorageFromPlainRewritableObjectStorage::findTargetsToReadFromBackups(const LoggerPtr & log, bool & has_malformed_markers) const
{
    auto settings = getReadSettings();
    settings.enable_filesystem_cache = false;
    settings.useForSmallRemoteRead(1024);  /// These files are small.

    std::vector<TargetReadFromBackup> result;
    for (const auto & marker : readTombstoneMarkers(settings))
    {
        const auto & removed_name = marker.removed_name;
        auto parsed = PlainRewritableLayout::parseTombstoneMarkerContent(marker.content, removed_name);
        if (parsed.kind == PlainRewritableLayout::TombstoneMarker::Kind::Malformed)
        {
            LOG_WARNING(log, "The marker '{}' of an unfinished operation is malformed: '{}'", marker.marker_path, marker.content);
            has_malformed_markers = true;
            continue;
        }
        if (parsed.kind != PlainRewritableLayout::TombstoneMarker::Kind::PendingReplace)
            continue;

        /// The same as `loadRemoteLayout` does on a read-only disk: without a complete backup the target is intact,
        /// and a backup of an unexpected size is left alone.
        const auto backup_key = layout->constructFileObjectKey(PlainRewritableLayout::ROOT_DIRECTORY_TOKEN, removed_name);
        const auto backup_metadata = object_storage->tryGetObjectMetadata(backup_key, /*with_tags=*/ false);
        if (!backup_metadata || backup_metadata->size_bytes != parsed.pending_replace.size)
            continue;

        LOG_DEBUG(log, "Reading '{}' from its backup '{}' left by a replacement that was not committed",
            layout->constructFileObjectKey(parsed.pending_replace.directory_remote_path, parsed.pending_replace.file_name), backup_key);
        result.push_back({std::move(parsed.pending_replace), backup_key, *backup_metadata});
    }
    return result;
}

bool MetadataStorageFromPlainRewritableObjectStorage::loadRemoteLayout(
    const PlainRewritableRemoteLayout * base,
    bool is_initial_load,
    const OwnersOfThisWriter & owners_of_this_writer,
    const LoggerPtr & log)
{
    ThreadPool & pool = getIOThreadPool().get();

    auto settings = getReadSettings();
    settings.enable_filesystem_cache = false;
    settings.useForSmallRemoteRead(1024);  /// These files are small.

    last_listing_skipped_pending_removal.store(false);

    /// This method can do both initial loading and incremental refresh of the metadata.
    ///
    /// We will list directories under __meta and compare it with the base (the current list in memory).
    /// Some directories may be new and some no longer exist in the storage.
    /// We want to update the state in memory without holding a lock,
    /// and we can do it while allowing certain race-conditions.

    /// So, we obtain a list, then apply changes by:
    /// 1. Deleting every directory in memory that no longer present in the storage;
    ///    This works correctly under the assumption that if a directory with a certain name was deleted it cannot appear again.
    ///    And this assumption is satisfied, because every name is a unique random value.
    /// 2. Checking the value of `prefix.path` for every new directory and adding it to the state in memory.
    ///    There is (?) a race condition, leading to the possibility to add a directory that was just deleted.
    ///    This race condition can be ignored for MergeTree tables.
    /// 3. Checking if the value of `prefix.path` changed for any already existing directory
    ///    and apply the corresponding rename.

    PlainRewritableRemoteLayout remote_layout;
    remote_layout[""] = makeRootDirectoryInfo();

    /// A directory whose `prefix.path` object has the same ETag as in the base has the same logical path, so `prefix.path`
    /// is not read again, and its files are taken from the base, which is as fresh as the previous refresh.
    std::unordered_map<std::string_view, const PlainRewritableRemoteLayout::value_type *> base_by_remote_path;
    if (base)
    {
        for (const auto & entry : *base)
        {
            if (!entry.first.empty())
                base_by_remote_path.emplace(entry.second.remote_path, &entry);
        }
    }
    size_t reused_directories = 0;

    /// The files of a directory in the implicit form are its blobs, so a file added to it does not change its `prefix.path`,
    /// and the base would keep the old list of files. A directory declared with `registerPathSharedWithOtherServers` is
    /// written by another server, which adds files to it directly (e.g. the entries of mutations of a `MergeTree` table
    /// with `leader_election`), so its files are always listed again: one more listing per such directory.
    UnorderedSetWithMemoryTracking<std::string> directories_to_relist;
    if (shared_with_other_servers.load(std::memory_order_relaxed))
    {
        std::lock_guard lock(shared_paths_mutex);
        for (const auto & shared_path : shared_paths)
            directories_to_relist.insert(shared_path.path);
    }

    /// A removal that has been committed but not finished leaves its objects under a reserved name
    /// (see `PlainRewritableLayout::REMOVED_NAME_PREFIX`) and a marker object for that name. Only a name that
    /// has a marker is a leftover of a removal: a name of the same shape without one is ordinary data, possibly
    /// created by a version that reserved nothing, so it is loaded and never touched.
    ///
    /// The marked objects are never loaded. They are deleted during the initial load only: a subsequent load may
    /// run concurrently with the `finalize` of a transaction that has just committed such a removal, and that
    /// `finalize` deletes them itself.
    ///
    /// A marker can also say that its removal is pending: the subtree was being moved under the reserved name and
    /// the move may be incomplete (see `PlainRewritableLayout::PENDING_TOMBSTONE_PREFIX`). Such a removal is
    /// rolled back during the initial load: the directories under its name are loaded under their original paths,
    /// and the writable load rewrites their `prefix.path` back. Nothing of it is deleted. A subsequent load skips
    /// them, because the removal may be running in this very process.
    ///
    /// A marker can also say that a replacement of a file is pending (see `PlainRewritableLayout::PENDING_REPLACE_TOMBSTONE_PREFIX`):
    /// the backup of the target it marks may be the only copy of the target. The initial load copies a complete
    /// backup back over the target before any listing, and then reclaims the backup like a committed removal.
    ///
    /// A read-only disk changes nothing on the object storage, but it shows the last committed state just the same:
    /// a pending removal is loaded under its original paths, and the target of a pending replacement is read from its
    /// complete backup. It does so on every load, not only on the initial one, because it never runs an operation
    /// itself, so every unfinished operation it sees belongs to another process.
    ///
    /// A marker whose content is torn (see `PlainRewritableLayout::parseTombstoneMarkerContent`) tells neither whether
    /// its removal was committed nor where its subtree came from. If anything on the disk still has its name, the load
    /// fails rather than guess: either guess may lose data. Otherwise the process died while writing the first marker
    /// of an operation that had not touched anything yet, and the initial load just deletes the marker.
    ///
    /// A marker of an operation under a path shared with other servers tells that path (it has an owner, see
    /// `PlainRewritableLayout::makeTombstoneOwner`), and "the initial load" above does not apply to it. The server
    /// that starts is not the one that writes under the path, and the operation may be running on the server that
    /// is: deleting its backup, restoring the previous content of its target or moving its directories back would
    /// break it. Such an operation is resolved, in the same way, by a load of the server that writes under the path
    /// (`owners_of_this_writer`): it runs under all the path locks, so the operation is not its own, and no other
    /// server writes there. Every other load of a writable disk skips what is under the name of the marker.
    ///
    /// The value is the original path of the subtree for a pending removal, and empty for a committed one.
    std::unordered_map<std::string, std::optional<std::string>> tombstones;
    std::unordered_set<std::string> malformed_markers;
    std::unordered_map<std::string, PlainRewritableLayout::PendingReplace> pending_replaces;
    /// The backups of pending replacements that can be neither restored nor reclaimed: they are not loaded and not deleted.
    std::unordered_set<std::string> kept_backups;
    /// The markers of the operations that this load resolves: it rolls back the ones that were not committed, deletes
    /// what the committed ones have left, and then deletes the markers. A read-only disk resolves nothing.
    UnorderedSetWithMemoryTracking<std::string> markers_to_resolve;
    /// The owners of the markers that have one.
    UnorderedMapWithMemoryTracking<std::string, std::string> owners_of_markers;
    const bool is_read_only_disk = isReadOnlyDisk();
    for (auto & [removed_name, owner, marker_path, content] : readTombstoneMarkers(settings))
    {
        if (!is_read_only_disk && (owner.empty() ? is_initial_load : owners_of_this_writer.contains(owner)))
            markers_to_resolve.insert(removed_name);
        if (!owner.empty())
            owners_of_markers.emplace(removed_name, std::move(owner));

        auto parsed = PlainRewritableLayout::parseTombstoneMarkerContent(content, removed_name);
        switch (parsed.kind)
        {
            case PlainRewritableLayout::TombstoneMarker::Kind::Committed:
                tombstones.emplace(std::move(removed_name), std::nullopt);
                break;
            case PlainRewritableLayout::TombstoneMarker::Kind::PendingRemoval:
                tombstones.emplace(std::move(removed_name), std::move(parsed.pending_original_path));
                break;
            case PlainRewritableLayout::TombstoneMarker::Kind::PendingReplace:
                /// The backup of a pending replacement is not loaded either, like one of a committed removal.
                pending_replaces.emplace(removed_name, std::move(parsed.pending_replace));
                tombstones.emplace(std::move(removed_name), std::nullopt);
                break;
            case PlainRewritableLayout::TombstoneMarker::Kind::Malformed:
                LOG_WARNING(log, "The marker '{}' of an unfinished operation is malformed: '{}'", marker_path, content);
                malformed_markers.insert(std::move(removed_name));
                break;
        }
    }

    auto get_marker_key = [this, &owners_of_markers](const std::string & name)
    {
        const auto owner = owners_of_markers.find(name);
        return layout->constructTombstoneMarkerKey(name, owner == owners_of_markers.end() ? std::string() : owner->second);
    };

    auto throw_malformed_marker = [&get_marker_key](const std::string & name, const std::string & what)
    {
        throw Exception(
            ErrorCodes::INCORRECT_DATA,
            "The marker '{}' of an unfinished operation on {} is malformed, most likely because the process died while "
            "writing it. It is unknown whether the operation has to be rolled back or finished, so it has to be resolved manually",
            get_marker_key(name),
            what);
    };

    /// Before every change that resolves an operation under a path shared with other servers. The listing of a large
    /// disk is long, and by the time when it is over another server may write under the path, and resolve the same
    /// operation or run a new one. The load stops then, before it has applied anything.
    auto check_still_writer_to_resolve = [&owners_of_markers, &owners_of_this_writer, &get_marker_key](const std::string & name)
    {
        const auto owner = owners_of_markers.find(name);
        if (owner == owners_of_markers.end())
            return;

        if (!owners_of_this_writer.at(owner->second).isStillWriter())
            throw Exception(
                ErrorCodes::ABORTED,
                "Cannot resolve the unfinished operation with the marker '{}': "
                "this server does not write under the path of the operation anymore",
                get_marker_key(name));
    };

    if (!tombstones.empty())
        LOG_DEBUG(log, "Found {} removals that were not finished, {} of them are resolved by this load", tombstones.size(), markers_to_resolve.size());

    /// A pending replacement appears and disappears without a change to the `prefix.path` of the directory of its target,
    /// and the info of such a directory in the previous snapshot may describe the target as read from its backup. So a
    /// directory that has a pending replacement now, or had one at the previous load, is always loaded anew.
    std::unordered_set<std::string> current_remote_directories_of_pending_replaces;
    for (const auto & [_, pending_replace] : pending_replaces)
        current_remote_directories_of_pending_replaces.insert(pending_replace.directory_remote_path);
    std::unordered_set<std::string> directories_with_pending_replaces = current_remote_directories_of_pending_replaces;
    directories_with_pending_replaces.insert(remote_directories_of_pending_replaces.begin(), remote_directories_of_pending_replaces.end());

    /// The targets of pending replacements that a read-only disk reads from their backups.
    std::vector<std::pair<PlainRewritableLayout::PendingReplace, ObjectMetadata>> targets_read_from_backups;
    auto backups_of_targets = std::make_shared<BlobObjectKeyRemap>();

    /// A load of a writable disk that does not resolve a pending replacement leaves it alone: the move may be running
    /// in this very process, or on the server that writes the directory of the target.
    for (const auto & [removed_name, pending_replace] : pending_replaces)
    {
        const bool resolves = markers_to_resolve.contains(removed_name);
        if (!resolves && !is_read_only_disk)
        {
            /// The blob of the target may be deleted at the moment, so the listing may lack the target, and if the
            /// replacement is undone, the server that undoes it does not publish anything: such a state must not be
            /// published, as one that lacks a directory whose removal is not committed.
            last_listing_skipped_pending_removal.store(true);
            continue;
        }

        const auto backup_key = layout->constructFileObjectKey(PlainRewritableLayout::ROOT_DIRECTORY_TOKEN, removed_name);
        const auto target_key = layout->constructFileObjectKey(pending_replace.directory_remote_path, pending_replace.file_name);

        /// The marker is written before the backup, and the target is touched only once the backup is complete,
        /// so without a complete backup the target is intact. A backup of an unexpected size is kept together with
        /// its marker instead of being reclaimed: it may still be the only copy of the target.
        const auto backup_metadata = object_storage->tryGetObjectMetadata(backup_key, /*with_tags=*/ false);
        if (backup_metadata && backup_metadata->size_bytes != pending_replace.size)
        {
            if (backup_metadata->size_bytes < pending_replace.size && object_storage->exists(StoredObject(target_key)))
            {
                LOG_INFO(log, "The backup '{}' of '{}' is incomplete ({} of {} bytes), so the target was not touched",
                    backup_key, target_key, backup_metadata->size_bytes, pending_replace.size);
            }
            else
            {
                LOG_WARNING(log, "The backup '{}' of '{}' has {} bytes instead of {}, keeping it",
                    backup_key, target_key, backup_metadata->size_bytes, pending_replace.size);
                kept_backups.insert(removed_name);
            }
        }
        else if (backup_metadata && !resolves)
        {
            LOG_DEBUG(log, "Reading '{}' from its backup '{}' left by a replacement that was not committed", target_key, backup_key);
            backups_of_targets->emplace(target_key, backup_key);
            targets_read_from_backups.emplace_back(pending_replace, *backup_metadata);
        }
        else if (backup_metadata)
        {
            check_still_writer_to_resolve(removed_name);
            LOG_INFO(log, "Restoring '{}' from its backup '{}' left by a replacement that was not committed", target_key, backup_key);
            object_storage->copyObject(StoredObject(backup_key), StoredObject(target_key), settings, getWriteSettings());
        }
    }

    /// The data objects of an orphaned subtree have to be deleted before its `prefix.path` objects, and the
    /// markers only after both, for the same reason as in `RemoveRecursiveOperation::finalize`: whatever is
    /// left after the process dies in the middle of this has to stay reachable and marked as garbage.
    StoredObjects orphaned_data_objects;
    StoredObjects orphaned_metadata_objects;
    /// The orphaned directories themselves: which of their blobs can be deleted is known only once the layout is complete.
    std::vector<DirectoryLoadResult> orphaned_directories;

    /// Whether the disk was large enough for the listings to be split into parallel requests.
    bool list_in_parallel = false;
    bool files_are_prelisted = false;

    /// The files of every directory of the disk, listed up front, and the slot every directory is loaded
    /// into. Both are declared before the runner so that they outlive the tasks that write into them.
    std::unordered_map<std::string, std::unordered_map<std::string, FileRemoteInfo>> prelisted_files;
    std::mutex prelisted_files_mutex;
    std::vector<DirectoryLoadResult> results;

    /// Record the files of every directory whose name starts with `name_prefix`. Listing by prefix makes
    /// one request cover many directories, and lets the listing of the disk be split into parallel parts.
    auto list_files_shard = [this, &prelisted_files, &prelisted_files_mutex](const std::string & name_prefix)
    {
        const std::string metadata_directory_prefix = layout->constructMetadataDirectoryKey() + "/";

        std::unordered_map<std::string, std::unordered_map<std::string, FileRemoteInfo>> shard;
        for (auto iterator = object_storage->iterate(layout->constructFilesDirectoryKey(name_prefix), 0, /*with_tags=*/ false, std::nullopt);
             iterator->isValid(); iterator->next())
        {
            const auto remote_file = iterator->current();
            const auto unpacked_remote_file_path = layout->parseFileObjectKey(remote_file->getPath());
            if (!unpacked_remote_file_path.has_value())
                continue;

            const auto & [directory_remote_path, filename] = unpacked_remote_file_path.value();
            /// A listing by prefix also reaches the metadata directory when a directory name starts with
            /// the same characters; the objects there describe directories, they are not files of one.
            if (directory_remote_path == PlainRewritableLayout::METADATA_DIRECTORY_TOKEN
                || remote_file->getPath().starts_with(metadata_directory_prefix))
                continue;

            shard[directory_remote_path].emplace(filename, FileRemoteInfo{
                .bytes_size = remote_file->metadata->size_bytes,
                .last_modified = remote_file->metadata->last_modified.epochTime(),
                .blob_key = {},
            });
        }

        std::lock_guard guard(prelisted_files_mutex);
        for (auto & [directory_remote_path, files] : shard)
            prelisted_files[directory_remote_path].merge(files);
    };

    ThreadPoolCallbackRunnerLocal<void> runner(pool, ThreadName::PLAIN_REWRITABLE_META_LOAD);
    try
    {
        /// Enumerate the directories of the disk, that is, the `__meta/{directory}/prefix.path` objects.
        std::vector<DirectoryObject> directories;

        const std::string metadata_directory_key = layout->constructMetadataDirectoryKey();
        const bool can_list_by_prefix = object_storage->supportsPrefixListing();

        auto collect_directory = [&](const RelativePathWithMetadataPtr & file)
        {
            auto remote_path = layout->parseDirectoryObjectKey(file->getPath());
            if (remote_path.has_value())
                directories.emplace_back(DirectoryObject{file->getPath(), std::move(remote_path.value()), file->metadata});
        };

        /// A plain listing costs a single request for a small disk, which is the common case, so start
        /// with one and only switch to the sharded listing once the disk turns out to be large enough
        /// for the sequential pages to dominate the load time. The few pages read here are then re-read
        /// by the sharded listing; that is cheaper than always paying for one request per shard.
        for (auto iterator = object_storage->iterate(metadata_directory_key, 0, /*with_tags=*/ false, std::nullopt); iterator->isValid(); iterator->next())
        {
            if (can_list_by_prefix && directories.size() >= MIN_DIRECTORIES_TO_LIST_IN_PARALLEL)
            {
                list_in_parallel = true;
                break;
            }
            collect_directory(iterator->current());
        }

        if (list_in_parallel)
        {
            directories.clear();
            std::mutex directories_mutex;

            auto list_shard = [&](const std::string & prefix, const std::optional<std::string> & start_after, bool stop_at_alphabet)
            {
                std::vector<DirectoryObject> shard;
                for (auto iterator = object_storage->iterate(prefix, 0, /*with_tags=*/ false, start_after); iterator->isValid(); iterator->next())
                {
                    const auto file = iterator->current();
                    auto remote_path = layout->parseDirectoryObjectKey(file->getPath());
                    if (!remote_path.has_value())
                        continue;
                    /// The shard that covers everything sorting before the alphabet must not go on to read
                    /// the whole directory once it reaches the alphabet - that is what it is splitting up.
                    if (stop_at_alphabet && !remote_path->empty()
                        && static_cast<unsigned char>(remote_path->front()) >= static_cast<unsigned char>(DIRECTORY_NAME_ALPHABET.front()))
                        break;
                    shard.emplace_back(DirectoryObject{file->getPath(), std::move(remote_path.value()), file->metadata});
                }

                std::lock_guard guard(directories_mutex);
                directories.insert(directories.end(), std::make_move_iterator(shard.begin()), std::make_move_iterator(shard.end()));
            };

            ThreadPoolCallbackRunnerLocal<void> listing_runner(pool, ThreadName::PLAIN_REWRITABLE_META_LOAD);
            try
            {
                for (char c : DIRECTORY_NAME_ALPHABET)
                    listing_runner.enqueueAndKeepTrack([&, c] { list_shard(fmt::format("{}/{}", metadata_directory_key, c), std::nullopt, false); });

                /// Two more shards for the names that sort outside of the alphabet, so that a directory
                /// written by another implementation is never silently dropped from the listing.
                listing_runner.enqueueAndKeepTrack([&] { list_shard(metadata_directory_key, std::nullopt, true); });
                listing_runner.enqueueAndKeepTrack([&]
                {
                    const char after_alphabet = static_cast<char>(static_cast<unsigned char>(DIRECTORY_NAME_ALPHABET.back()) + 1);
                    list_shard(metadata_directory_key, fmt::format("{}/{}", metadata_directory_key, after_alphabet), false);
                });
            }
            catch (...)
            {
                listing_runner.waitForAllToFinish();
                throw;
            }
            listing_runner.waitForAllToFinishAndRethrowFirstError();
        }

        /// Directories whose `prefix.path` did not change since the base are taken from it without reading.
        /// Only a strong ETag proves that: a weak or missing one may stay the same after a rewrite (a rename).
        /// A directory with a pending replacement (now or at the previous load) is always loaded anew, see above.
        {
            std::vector<DirectoryObject> directories_to_load;
            for (auto & directory : directories)
            {
                if (const auto it = base_by_remote_path.find(directory.remote_path);
                    it != base_by_remote_path.end()
                    && directory.metadata->isEtagUsableAsCacheKey()
                    && !directories_with_pending_replaces.contains(directory.remote_path)
                    && !directories_to_relist.contains(it->second->first)
                    && it->second->second.etag == directory.metadata->etag)
                {
                    remote_layout[it->second->first] = it->second->second;
                    ++reused_directories;
                    continue;
                }
                directories_to_load.push_back(std::move(directory));
            }
            directories = std::move(directories_to_load);
        }

        /// Listing the files of every directory separately costs one request per directory and dominates
        /// the load time of a large disk. Now that the directory names are known, the same objects can be
        /// enumerated by a few listings of the whole disk running in parallel.
        /// A refresh usually re-reads only a few directories whose `prefix.path` changed,
        /// so listing the whole disk is done only when there are many directories left to load.
        files_are_prelisted = list_in_parallel && directories.size() >= MIN_DIRECTORIES_TO_LIST_IN_PARALLEL;
        std::vector<std::string> listing_shards;
        if (files_are_prelisted)
        {
            std::vector<std::string> directory_names;
            directory_names.reserve(directories.size());
            for (const auto & directory : directories)
                directory_names.push_back(directory.remote_path);

            listing_shards = makeListingShards(directory_names, directories.size() / DIRECTORIES_PER_LISTING_SHARD);
        }

        /// Reading the `prefix.path` objects is independent of listing the files, and neither of the two
        /// saturates the object storage on its own, so they are meant to run at the same time. The pool
        /// takes tasks in the order they were scheduled, so scheduling all the listings first would make
        /// them an earlier stage instead; the two kinds of task are interleaved to avoid that.
        results.resize(directories.size());
        size_t scheduled_shards = 0;
        const size_t shard_every = listing_shards.empty() ? 0 : std::max<size_t>(1, directories.size() / listing_shards.size());
        for (size_t i = 0; i < directories.size(); ++i)
        {
            if (scheduled_shards < listing_shards.size() && shard_every && i % shard_every == 0)
            {
                runner.enqueueAndKeepTrack([&, name_prefix = listing_shards[scheduled_shards]] { list_files_shard(name_prefix); });
                ++scheduled_shards;
            }

            auto & directory = directories[i];

            /// Passing by reference:
            /// log: Created before runner, so it will be destroyed after
            /// settings: Same as log
            /// result: Same, and no two tasks are given the same slot
            /// In any case we have a try {} catch (...) around runner usage, so exceptions will call runner.waitForAllToFinish() first
            /// Thus the order of destruction of the variables is not important
            runner.enqueueAndKeepTrack([remote_path = std::move(directory.remote_path), object_path = std::move(directory.object_path), metadata = std::move(directory.metadata), files_are_prelisted, is_read_only_disk, &markers_to_resolve, &owners_of_markers, &check_still_writer_to_resolve, &tombstones, &malformed_markers, &throw_malformed_marker, &result = results[i], &log, &settings, this]
            {
                DB::setThreadName(ThreadName::PLAIN_REWRITABLE_META_LOAD);

                StoredObject object{object_path};
                String local_path;
                bool has_explicit_file_list = false;
                /// Assuming that local and the object storage clocks are synchronized.
                Poco::Timestamp last_modified = metadata->last_modified;
                std::unordered_map<std::string, FileRemoteInfo> files;
                /// The files that a removal of the directory keeps (see `PrefixPath.h`). The directory has them
                /// only if the removal was not committed, and it gets its path back.
                std::unordered_map<std::string, FileRemoteInfo> files_kept_by_removal;
                bool is_orphaned = false;

                try
                {
                    if (metadata->size_bytes == 0)
                        LOG_TRACE(log, "The object with the key '{}' has size 0, skipping the read", object_path);
                    else
                    {
                        auto read_buf = object_storage->readObject(object, settings);
                        String contents;
                        readStringUntilEOF(contents, *read_buf);

                        auto prefix_path = parsePrefixPath(contents);
                        local_path = std::move(prefix_path.logical_path);
                        has_explicit_file_list = prefix_path.has_explicit_file_list;

                        /// In the explicit form, the list of files comes from the metadata object and the blobs are not listed.
                        auto add_listed_files = [&](std::vector<PrefixPathContents::File> & listed_files, std::unordered_map<std::string, FileRemoteInfo> & to)
                        {
                            for (auto & listed_file : listed_files)
                            {
                                if (listed_file.blob_key == getDefaultBlobKey(remote_path, listed_file.name))
                                    listed_file.blob_key.clear();

                                to.emplace(std::move(listed_file.name), FileRemoteInfo{
                                    .bytes_size = listed_file.bytes_size,
                                    .last_modified = last_modified.epochTime(),
                                    .blob_key = std::move(listed_file.blob_key),
                                });
                            }
                        };

                        add_listed_files(prefix_path.files, files);
                        add_listed_files(prefix_path.kept_files, files_kept_by_removal);
                    }

                    /// The root directory has a metadata object only in the explicit form, and it is stored under the reserved remote path.
                    if (remote_path == PlainRewritableLayout::ROOT_DIRECTORY_TOKEN)
                        local_path.clear();
                    else if (normalizePath(local_path).empty())
                    {
                        /// Only the reserved metadata object maps to the logical root, so an empty logical path here means that
                        /// the object does not describe a directory: it is either not written yet (`LocalObjectStorage` writes
                        /// to the final key directly, so an interrupted write can leave the object empty and visible),
                        /// or it is a leftover of a directory that has been removed. Loading it as the root would hide the real
                        /// root and send lookups under it to the prefix of this directory.
                        LOG_WARNING(log, "The object with the key '{}' does not contain the logical path of a directory, ignoring it", object_path);
                        return;
                    }

                    const auto removed_name = PlainRewritableLayout::getRemovedNameOfLocalPath(local_path);
                    if (removed_name && malformed_markers.contains(removed_name.value()))
                        throw_malformed_marker(removed_name.value(), fmt::format("the directory '{}' with the key '{}'", local_path, object_path));

                    const bool resolves_marker = removed_name && markers_to_resolve.contains(removed_name.value());
                    const auto tombstone = removed_name ? tombstones.find(removed_name.value()) : tombstones.end();
                    if (tombstone != tombstones.end() && tombstone->second)
                    {
                        /// A read-only disk shows the directory under its original path as well.
                        if (!resolves_marker && !is_read_only_disk)
                        {
                            LOG_TRACE(log, "The directory '{}' with the key '{}' is being removed, skipping", local_path, object_path);
                            /// The removal may be rolled back yet: see `state_lacks_directories_of_pending_removals`.
                            last_listing_skipped_pending_removal.store(true);
                            return;
                        }

                        auto original_local_path = PlainRewritableLayout::restoreLocalPathOfPendingRemoval(local_path, tombstone->second.value());
                        LOG_TRACE(log, "The directory '{}' with the key '{}' was moved by a removal that was not committed, moving it back to '{}'",
                            local_path, object_path, original_local_path);

                        /// The removal has left out of the list the files whose blobs it was going to keep. They are
                        /// files of the directory as well, as long as the directory is not removed.
                        files.merge(files_kept_by_removal);

                        if (resolves_marker)
                        {
                            check_still_writer_to_resolve(removed_name.value());
                            /// The explicit file list, if any, is kept: it is the only record of the files of the directory.
                            DirectoryRemoteInfo directory_info{.remote_path = remote_path, .etag = {}, .last_modified = 0, .files = files, .has_explicit_file_list = has_explicit_file_list};
                            /// For a removal under a path that other servers write to (its marker has an owner), the lease
                            /// can be lost between the check above and the moment the write reaches the object storage, and
                            /// the next writer may restore the directory and rename it again in the meantime. So the write is
                            /// conditional on the object being the one that was listed and read above (a change after the
                            /// listing fails the condition as well). If the condition fails, the load fails, and the marker
                            /// is left for the current writer. A marker without an owner is resolved only by the initial load
                            /// of the only server that writes to the storage, so nothing races with that write.
                            auto write_settings = getWriteSettings();
                            if (owners_of_markers.contains(removed_name.value()))
                                write_settings.object_storage_write_if_match = metadata->etag;
                            auto write_buf = object_storage->writeObject(
                                object, WriteMode::Rewrite, /*object_attributes*/ std::nullopt, /*buf_size*/ 128, write_settings);
                            writeString(serializePrefixPath(original_local_path, directory_info), *write_buf);
                            write_buf->finalize();
                        }

                        local_path = std::move(original_local_path);
                    }

                    is_orphaned = tombstone != tombstones.end() && !tombstone->second;
                    if (is_orphaned && !resolves_marker)
                    {
                        LOG_TRACE(log, "The directory '{}' with the key '{}' is being removed, skipping", local_path, object_path);
                        return;
                    }

                    /// In the implicit form, the files of the directory are the blobs stored under its prefix.
                    /// When they were listed up front, the listing may still be running, so they are taken from
                    /// `prelisted_files` afterwards.
                    if (!has_explicit_file_list && !files_are_prelisted)
                    {
                        for (auto dir_iterator = object_storage->iterate(layout->constructFilesDirectoryKey(remote_path), 0, /*with_tags=*/ false, std::nullopt); dir_iterator->isValid(); dir_iterator->next())
                        {
                            const auto remote_file = dir_iterator->current();
                            const auto unpacked_remote_file_path = layout->parseFileObjectKey(remote_file->getPath());
                            if (!unpacked_remote_file_path.has_value())
                            {
                                LOG_WARNING(log, "Legacy layout is in use, ignoring '{}'", remote_file->getPath());
                                continue;
                            }

                            const auto & [directory_remote_path, filename] = unpacked_remote_file_path.value();
                            chassert(directory_remote_path == remote_path);

                            files.emplace(filename, FileRemoteInfo{
                                .bytes_size = remote_file->metadata->size_bytes,
                                .last_modified = remote_file->metadata->last_modified.epochTime(),
                                .blob_key = {},
                            });
                        }
                    }

#if USE_AZURE_BLOB_STORAGE
                    fiu_do_on(FailPoints::plain_rewritable_object_storage_azure_not_found_on_init, {
                        std::bernoulli_distribution fault(0.25);
                        if (fault(thread_local_rng))
                        {
                            LOG_TEST(log, "Fault injection");
                            throw Azure::Storage::StorageException::CreateFromResponse(std::make_unique<Azure::Core::Http::RawResponse>(
                                1, 0, Azure::Core::Http::HttpStatusCode::NotFound, "Fault injected"));
                        }
                    });
#endif
                }
#if USE_AWS_S3
                catch (const S3Exception & e)
                {
                    /// It is ok if a directory was removed just now.
                    if (e.getS3ErrorCode() == Aws::S3::S3Errors::NO_SUCH_KEY)
                        return;
                    throw;
                }
#endif
#if USE_AZURE_BLOB_STORAGE
                catch (const Azure::Storage::StorageException & e)
                {
                    if (e.StatusCode == Azure::Core::Http::HttpStatusCode::NotFound)
                        return;
                    throw;
                }
#endif
                catch (const ErrnoException & e)
                {
                    /// The same for the local object storage.
                    if (e.getErrno() == ENOENT)
                        return;
                    throw;
                }
                catch (...)
                {
                    throw;
                }

                result = DirectoryLoadResult{
                    true,
                    is_orphaned,
                    object_path,
                    std::move(local_path),
                    DirectoryRemoteInfo{remote_path, metadata->etag, last_modified.epochTime(), std::move(files), has_explicit_file_list}};
            });
        }

        for (; scheduled_shards < listing_shards.size(); ++scheduled_shards)
            runner.enqueueAndKeepTrack([&, name_prefix = listing_shards[scheduled_shards]] { list_files_shard(name_prefix); });
    }
    catch (...)
    {
        runner.waitForAllToFinish();
        throw;
    }

    runner.waitForAllToFinishAndRethrowFirstError();

    /// Everything has been read by now, so the directories and their files can be put together.
    for (auto & result : results)
    {
        if (!result.loaded)
            continue;

        /// A directory with the explicit file list takes its files from the metadata object, not from the listing.
        if (files_are_prelisted && !result.info.has_explicit_file_list)
        {
            if (auto it = prelisted_files.find(result.info.remote_path); it != prelisted_files.end())
                result.info.files = std::move(it->second);
        }

        if (result.is_orphaned)
        {
            orphaned_directories.push_back(std::move(result));
            continue;
        }

        /// The logical path in `prefix.path` ends with a slash, while the directories reused from the base above are keyed
        /// by the normalized path. Key both the same way, so that two `prefix.path` objects claiming the same directory
        /// (written by different servers sharing the disk) collapse into one entry instead of being recorded twice.
        remote_layout[pathToGenericString(normalizePath(result.local_path))] = std::move(result.info);
    }

    /// Root folder is a special case. Files are stored as /__root/{file-name}, unless the root has switched to the explicit file list.
    /// The leftovers of the removals of files are stored there too, so it is listed even in the explicit form.
    {
        const bool root_has_explicit_file_list = remote_layout[""].has_explicit_file_list;
        for (auto iterator = object_storage->iterate(layout->constructRootFilesDirectoryKey(), 0, /*with_tags=*/ false, std::nullopt); iterator->isValid(); iterator->next())
        {
            auto remote_file = iterator->current();
            if (malformed_markers.contains(remote_file->getFileName()))
                throw_malformed_marker(remote_file->getFileName(), fmt::format("the object '{}'", remote_file->getPath()));

            /// Only a committed removal leaves a file in the root directory, a pending one is of a directory.
            if (auto it = tombstones.find(remote_file->getFileName()); it != tombstones.end() && !it->second)
            {
                if (markers_to_resolve.contains(remote_file->getFileName()) && !kept_backups.contains(remote_file->getFileName()))
                    orphaned_data_objects.emplace_back(remote_file->getPath());
                continue;
            }

            if (root_has_explicit_file_list)
                continue;

            remote_layout[""].files.emplace(remote_file->getFileName(), FileRemoteInfo{
                .bytes_size = remote_file->metadata->size_bytes,
                .last_modified = remote_file->metadata->last_modified.epochTime(),
                .blob_key = {},
            });
        }
    }

    /// A blob of an orphaned directory may still be linked from a file outside of it (the removal kept such blobs),
    /// and an orphaned directory in the implicit form lists such a blob as its own file, so these blobs are not deleted.
    if (!orphaned_directories.empty())
    {
        std::unordered_set<std::string> referenced_blob_keys;
        for (const auto & [local_path, info] : remote_layout)
            for (const auto & [file_name, file_info] : info.files)
                referenced_blob_keys.insert(getBlobKey(info, file_name, file_info));

        for (const auto & orphaned_directory : orphaned_directories)
        {
            LOG_TRACE(log, "The directory '{}' with the key '{}' was not removed completely, its {} files will be removed",
                orphaned_directory.local_path, orphaned_directory.object_path, orphaned_directory.info.files.size());
            orphaned_metadata_objects.emplace_back(orphaned_directory.object_path);
            for (const auto & [file_name, file_info] : orphaned_directory.info.files)
            {
                const auto blob_key = getBlobKey(orphaned_directory.info, file_name, file_info);
                if (referenced_blob_keys.contains(blob_key))
                {
                    LOG_TRACE(log, "Keeping the blob '{}' of the orphaned file '{}', it is linked from elsewhere", blob_key, file_name);
                    continue;
                }
                orphaned_data_objects.emplace_back(layout->constructBlobObjectKey(blob_key));
            }
        }
    }

    LOG_DEBUG(log, "Listed metadata for {} directories (listed {}, files listed {}, {} directories unchanged since the base)",
        remote_layout.size(),
        list_in_parallel ? "by prefix shards" : "sequentially",
        files_are_prelisted ? "for the whole disk at once" : "per directory",
        reused_directories);

    std::unordered_map<std::string, std::string> local_paths;
    local_paths.reserve(remote_layout.size());
    for (const auto & [local_path, info] : remote_layout)
        local_paths.emplace(info.remote_path, local_path);

    /// The target may have been removed or overwritten with the source by now, but its committed content is the backup.
    for (const auto & [pending_replace, backup_metadata] : targets_read_from_backups)
    {
        const auto local_directory = local_paths.find(pending_replace.directory_remote_path);
        if (local_directory == local_paths.end())
            continue;

        remote_layout[local_directory->second].files.insert_or_assign(pending_replace.file_name, FileRemoteInfo{
            .bytes_size = backup_metadata.size_bytes,
            .last_modified = backup_metadata.last_modified.epochTime(),
            .blob_key = {},
        });
    }

    const bool is_empty = isEmptyLayout(remote_layout);
    remote_directories_of_pending_replaces = std::move(current_remote_directories_of_pending_replaces);
    fs.applyLayout(std::move(remote_layout), std::move(backups_of_targets));
    previous_refresh.restart();

    if (!markers_to_resolve.empty())
    {
        /// What is deleted below is garbage for every server, but a server that writes under the path now may be
        /// resolving the same operations, and its changes come first.
        for (const auto & removed_name : markers_to_resolve)
            check_still_writer_to_resolve(removed_name);

        StoredObjects marker_objects;
        marker_objects.reserve(markers_to_resolve.size());
        /// Nothing on the disk has these names, otherwise the load would have failed above.
        for (const auto & removed_name : malformed_markers)
        {
            if (markers_to_resolve.contains(removed_name))
                marker_objects.emplace_back(get_marker_key(removed_name));
        }
        size_t pending_removals = 0;
        size_t committed_removals = 0;
        for (const auto & [removed_name, pending_original_path] : tombstones)
        {
            if (!markers_to_resolve.contains(removed_name) || kept_backups.contains(removed_name))
                continue;
            marker_objects.emplace_back(get_marker_key(removed_name));
            pending_removals += pending_original_path.has_value();
            committed_removals += !pending_original_path.has_value();
        }

        if (pending_removals)
            LOG_INFO(
                log,
                "Rolled back {} removals that were not committed, most likely because the process died in the middle of them",
                pending_removals);

        LOG_INFO(
            log,
            "Removing {} orphaned objects left by {} removals that were committed but not finished, most likely because the process died in the middle of them",
            orphaned_data_objects.size() + orphaned_metadata_objects.size(),
            committed_removals);

        object_storage->removeObjectsIfExist(orphaned_data_objects);
        object_storage->removeObjectsIfExist(orphaned_metadata_objects);
        /// Only now, when nothing of these removals is left, the markers can go: a marker that outlives its
        /// objects only costs another pass, while an object that outlives its marker would look like data.
        /// The same holds for a pending removal: its directories have all been moved back by now.
        object_storage->removeObjectsIfExist(marker_objects);

        ProfileEvents::increment(
            ProfileEvents::DiskPlainRewritableOrphanedObjectsRemoved,
            orphaned_data_objects.size() + orphaned_metadata_objects.size());
    }

    return is_empty;
}

void MetadataStorageFromPlainRewritableObjectStorage::load(
    LoadMode mode, bool schedule_snapshot_write, bool resolve_unfinished_operations_of_this_writer)
{
    LoggerPtr log = getLogger("MetadataStorageFromPlainObjectStorage");
    LOG_DEBUG(log, "Loading metadata");

    /// See `getListedStateTime`: sampled before the object storage is looked at.
    const auto load_started = std::chrono::steady_clock::now();

    if (snapshot_role != chooseSnapshotRole())
        LOG_WARNING(log, "The `readonly` setting of the disk was changed after the disk was created. The disk keeps working as a "
            "{} of the metadata snapshot until the server is restarted", isSnapshotWriter() ? "writer" : "reader");

    /// The snapshot file (see `PlainRewritableSnapshotFile.h`) is written by the only writer of the disk for the readers.
    ///
    /// A reader (a disk with `readonly`) works on a delayed state anyway: it refreshes the state periodically and relies
    /// on the configuration of `MergeTree` tables (the lifetime of old parts) to make a delayed state usable. A snapshot
    /// is a delayed state of the same kind, so the reader trusts it fully: every load reads only the snapshot file (and
    /// does nothing if its ETag is the same as of the snapshot applied last time), without listing the object storage
    /// or reading `prefix.path`. That includes the files replaced or rewritten in place after the snapshot was written:
    /// the reader sees their previous size and blob (which may be overwritten or removed already) until the snapshot is
    /// rewritten, exactly as a reader that lists the object storage sees them until its next refresh; the snapshot only
    /// extends this window by `write_delay_ms`. Only if there is no snapshot file (e.g. the writer has snapshots disabled or is of an
    /// older version), or it cannot be read, the state is loaded by listing the object storage (see `loadRemoteLayout`).
    ///
    /// The writer must have the latest and precise state, which it fully controls, so it never reads the snapshot: it
    /// lists the object storage on startup and on reloads, and writes the snapshot after every change of the state.

    /// The ETag of the snapshot file that a reader did not apply. The state loaded by listing is at least as fresh as it.
    std::string snapshot_etag_to_supersede;

    if (isSnapshotReader())
    {
        /// The only exception from trusting the snapshot is a replacement of a file that the writer is doing right now:
        /// the target is overwritten in place, and until the replacement is committed, the committed content of the
        /// target is in its backup (see `PlainRewritableLayout::PENDING_REPLACE_TOMBSTONE_PREFIX`). Such files are read
        /// from their backups, as on a listing of the object storage. Finding them takes a listing of the markers,
        /// which is a single request, since there are no markers most of the time.
        ///
        /// A torn marker does not tell whether it belongs to a replacement whose target was already overwritten, so then
        /// the snapshot is not used at all: the listing of the object storage fails if anything still has its name.
        bool has_malformed_markers = false;
        auto targets_read_from_backups = findTargetsToReadFromBackups(log, has_malformed_markers);

        auto snapshot = tryReadSnapshotFile(
            log,
            /*skip_if_unchanged=*/ targets_read_from_backups.empty() && !applied_snapshot_had_pending_replaces && !has_malformed_markers,
            /*read_contents=*/ !has_malformed_markers);
        if (snapshot.unchanged)
        {
            LOG_DEBUG(log, "The snapshot file did not change since it was loaded");
            previous_refresh.restart();
            return;
        }

        if (snapshot.layout)
        {
            ProfileEvents::increment(ProfileEvents::DiskPlainRewritableSnapshotRead);

            std::unordered_map<std::string, std::string> local_paths;
            local_paths.reserve(snapshot.layout->size());
            for (const auto & [local_path, info] : *snapshot.layout)
                local_paths.emplace(info.remote_path, local_path);

            auto backups_of_targets = std::make_shared<BlobObjectKeyRemap>();
            for (const auto & [pending_replace, backup_key, backup_metadata] : targets_read_from_backups)
            {
                const auto local_directory = local_paths.find(pending_replace.directory_remote_path);
                if (local_directory == local_paths.end())
                    continue;

                backups_of_targets->emplace(layout->constructFileObjectKey(pending_replace.directory_remote_path, pending_replace.file_name), backup_key);
                (*snapshot.layout)[local_directory->second].files.insert_or_assign(pending_replace.file_name, FileRemoteInfo{
                    .bytes_size = backup_metadata.size_bytes,
                    .last_modified = backup_metadata.last_modified.epochTime(),
                    .blob_key = {},
                });
            }

            const size_t directories = snapshot.layout->size();
            bool applied = false;
            try
            {
                /// A file that was parsed can still be inconsistent (e.g. a file and a directory on the same path).
                /// `applyLayout` builds the new tree before replacing the current one, so a failure leaves the state as it was.
                fs.applyLayout(std::move(*snapshot.layout), std::move(backups_of_targets));
                applied = true;
            }
            catch (...)
            {
                /// The same as for a file that cannot be read (see `tryReadSnapshotFile`).
                tryLogCurrentException(log, "Cannot apply the snapshot file, the state will be loaded by listing the object storage");
            }

            if (applied)
            {
                applied_snapshot_etag = std::move(snapshot.etag);
                applied_snapshot_had_pending_replaces = !targets_read_from_backups.empty();
                state_loaded_from_snapshot = true;
                /// The state is not built by a listing anymore, also if the previous one was: see `getListedStateTime`.
                listed_state_time.store(std::chrono::steady_clock::time_point{}, std::memory_order_release);
                superseded_snapshot_etag.clear();
                /// The state came from the writer: the pending replacements seen by a previous listing are no longer relevant.
                remote_directories_of_pending_replaces.clear();
                previous_refresh.restart();
                LOG_DEBUG(log, "Loaded metadata for {} directories from the snapshot file", directories);
                return;
            }
        }

        applied_snapshot_etag.clear();
        applied_snapshot_had_pending_replaces = false;
        snapshot_etag_to_supersede = std::move(snapshot.etag);
    }

    bool has_metadata = true;
    if (mode == LoadMode::Initial)
    {
        has_metadata = object_storage->existsOrHasAnyChild(layout->constructMetadataDirectoryKey());

        /// Use iteration to determine if the disk contains data.
        /// LocalObjectStorage creates an empty top-level directory even when no data is stored,
        /// unlike blob storage, which has no concept of directories, therefore existsOrHasAnyChild
        /// is not applicable.
        auto common_key_prefix = appendObjectStorageKeySegment(object_storage->getCommonKeyPrefix(), "");
        bool has_data = object_storage->isRemote() ? object_storage->existsOrHasAnyChild(common_key_prefix) : object_storage->iterate(common_key_prefix, 0, /*with_tags=*/ false, std::nullopt)->isValid();
        /// No metadata directory: legacy layout is likely in use.
        if (has_data && !has_metadata)
        {
            ProfileEvents::increment(ProfileEvents::DiskPlainRewritableLegacyLayoutDiskCount, 1);
            LOG_WARNING(log, "Legacy layout is likely used for disk '{}'", object_storage->getCommonKeyPrefix());
        }

        if (!has_data && !has_metadata)
        {
            LOG_DEBUG(log, "Loaded metadata (empty)");
            PlainRewritableRemoteLayout remote_layout;
            remote_layout[""] = makeRootDirectoryInfo();
            fs.applyLayout(std::move(remote_layout));
            listed_state_time.store(load_started, std::memory_order_release);
            {
                std::lock_guard lock(snapshot_write_mutex);
                state_lacks_directories_of_pending_removals = false;
            }
            return;
        }
    }

    /// A state loaded from the snapshot file is not a base for an incremental listing: the listing reuses a directory when
    /// its `prefix.path` did not change, but the files of a directory change without rewriting it, and the state may also
    /// contain files read from the backups of pending replacements. So it is replaced by a full listing.
    std::optional<PlainRewritableRemoteLayout> base;
    if (mode == LoadMode::Incremental && !state_loaded_from_snapshot)
        base = getCurrentLayout();

    /// See `SnapshotBase`. Only a listing that takes nothing from the memory proves that the state includes the snapshot
    /// file that was there before it: a listing with a base keeps the files of a directory whose `prefix.path` did not
    /// change, and another server may have changed them. The lock is held from the moment the file is looked at until
    /// the base is recorded, so that a snapshot is never written with the new base and the state from before the listing.
    std::unique_lock snapshot_base_lock(snapshot_write_mutex, std::defer_lock);
    std::optional<SnapshotBase> observed_snapshot_base;
    if (isSnapshotWriter() && !base && (mode == LoadMode::Initial || shared_with_other_servers.load()))
    {
        snapshot_base_lock.lock();
        bool written_for_storage_shared_with_other_servers = false;
        auto observed = observeSnapshotBase(written_for_storage_shared_with_other_servers);

        /// A server that starts finds out that the storage is written by other servers before a table declares it
        /// (see `registerPathSharedWithOtherServers`), which is after the first snapshot would have been written.
        if (mode == LoadMode::Initial && (written_for_storage_shared_with_other_servers || hasMarkerOfStorageSharedWithOtherServers()))
        {
            LOG_INFO(log, "Several servers write to the storage, so this server writes the snapshot file under the rules of such a storage");
            ensureMarkerOfStorageSharedWithOtherServers();
            shared_with_other_servers.store(true);
        }

        if (shared_with_other_servers.load())
        {
            /// The write of the state will be conditional on this file, so it must be a file that cannot come back
            /// after it is replaced, and only a file with the token of its writer is such.
            if (observed.known && !written_for_storage_shared_with_other_servers)
                observed = replaceSnapshotThatMayComeBack(std::move(observed), log);
            observed_snapshot_base = std::move(observed);
        }
        else
            snapshot_base_lock.unlock();
    }

    const bool empty = loadRemoteLayout(
        base ? &base.value() : nullptr,
        /*is_initial_load=*/ mode == LoadMode::Initial,
        resolve_unfinished_operations_of_this_writer ? getOwnersOfThisWriter() : OwnersOfThisWriter(),
        log);
    state_loaded_from_snapshot = false;
    listed_state_time.store(load_started, std::memory_order_release);

    /// See `state_lacks_directories_of_pending_removals`. An incremental listing loses such a directory as well.
    const bool lacks_directories_of_pending_removals = last_listing_skipped_pending_removal.load() && shared_with_other_servers.load();
    if (observed_snapshot_base)
    {
        snapshot_base = std::move(*observed_snapshot_base);
        state_lacks_directories_of_pending_removals = lacks_directories_of_pending_removals;
        snapshot_base_lock.unlock();
    }
    else
    {
        if (snapshot_base_lock.owns_lock())
            snapshot_base_lock.unlock();
        std::lock_guard lock(snapshot_write_mutex);
        state_lacks_directories_of_pending_removals = lacks_directories_of_pending_removals;
    }

    if (isSnapshotReader())
        superseded_snapshot_etag = std::move(snapshot_etag_to_supersede);

    /// A writer with snapshots disabled must not leave a snapshot written before (e.g. when snapshots were enabled) for the
    /// readers: they would trust the stale state forever instead of listing the object storage.
    if (mode == LoadMode::Initial && has_metadata && snapshot_role == SnapshotRole::None && !isReadOnlyDisk())
    {
        const auto snapshot_key = layout->constructSnapshotObjectKey();
        const auto metadata = object_storage->tryGetObjectMetadata(snapshot_key, /*with_tags=*/ false);

        /// The file of a storage that several servers write to is not removed (see the comment on the class):
        /// it is replaced with a file without the state, now and after every change of this server.
        auto replace_instead_of_removing = [&]
        {
            {
                std::lock_guard lock(snapshot_write_mutex);
                shared_with_other_servers.store(true);
            }
            onLayoutChanged();
        };

        if (onlyInvalidatesSnapshot()
            && ((metadata && metadata->attributes.contains(SNAPSHOT_WRITER_ATTRIBUTE)) || hasMarkerOfStorageSharedWithOtherServers()))
        {
            ensureMarkerOfStorageSharedWithOtherServers();
            if (metadata)
            {
                LOG_INFO(log, "Several servers write to the storage, so the snapshot file '{}' will be replaced with a file without the state "
                    "as snapshots are disabled", snapshot_key);
                replace_instead_of_removing();
            }
            else
            {
                /// Nothing to replace now: only the changes of this server will do that.
                std::lock_guard lock(snapshot_write_mutex);
                shared_with_other_servers.store(true);
            }
        }
        else if (metadata)
        {
            object_storage->removeObjectIfExists(StoredObject(snapshot_key));
            LOG_INFO(log, "Removed the snapshot file '{}' as snapshots are disabled", snapshot_key);

            /// The marker is looked at again after the removal, as in `writeSnapshotIfDirty`.
            if (onlyInvalidatesSnapshot() && hasMarkerOfStorageSharedWithOtherServers())
            {
                LOG_INFO(log, "Several servers write to the storage, so the removed snapshot file '{}' is replaced with a file without the state", snapshot_key);
                replace_instead_of_removing();
            }
        }
    }

    /// Publish the state for the readers. A disk without metadata gets no snapshot until the first change, to not
    /// write to a storage that is only looked at. An empty disk with metadata may have a snapshot left (e.g. it was
    /// emptied by a server with snapshots disabled), which is removed then.
    if (isSnapshotWriter() && (!empty || has_metadata))
    {
        if (!shared_with_other_servers.load())
        {
            onLayoutChanged();
        }
        else if (mode != LoadMode::Incremental)
        {
            /// A server lists a storage shared with other servers in full when it starts (and has found that the
            /// storage is shared), when it takes over the writes of another server, or when it could not publish its
            /// own changes (see `tryReloadToPublishSnapshot`). What it has listed is published: the file may lack the
            /// changes that nobody else is going to publish, e.g. the last ones of a server that was killed (which may
            /// be this server before it was restarted), or the ones of the startup recovery of this server.
            if (schedule_snapshot_write)
                onLayoutChanged();
            else
                markSnapshotDirty();
        }
        /// What a periodic refresh of such a storage picks up is what the other servers changed, and each of them
        /// publishes its own changes. Publishing the same from here would replace the snapshot of the server that made
        /// the changes, and that server would have to list the object storage again before its next publication.
    }
}

bool MetadataStorageFromPlainRewritableObjectStorage::hasMarkerOfStorageSharedWithOtherServers() const
{
    /// The marker is never removed, so it is looked for until it is found.
    if (marker_of_storage_shared_with_other_servers_found.load(std::memory_order_relaxed))
        return true;

    if (!object_storage->exists(StoredObject(layout->constructSharedWithOtherServersMarkerKey())))
        return false;

    marker_of_storage_shared_with_other_servers_found.store(true, std::memory_order_relaxed);
    return true;
}

void MetadataStorageFromPlainRewritableObjectStorage::ensureMarkerOfStorageSharedWithOtherServers()
{
    if (hasMarkerOfStorageSharedWithOtherServers())
        return;

    /// Only the presence of the object matters, and several servers may write it at once.
    const auto key = layout->constructSharedWithOtherServersMarkerKey();
    auto out = object_storage->writeObject(StoredObject(key), WriteMode::Rewrite, /*attributes=*/ {}, DBMS_DEFAULT_BUFFER_SIZE, getWriteSettings());
    try
    {
        writeString("Several servers write to this storage, see `leader_election` of `MergeTree` tables.\n", *out);
        out->finalize();
    }
    catch (...)
    {
        out->cancel();
        throw;
    }

    marker_of_storage_shared_with_other_servers_found.store(true, std::memory_order_relaxed);
    LOG_INFO(getLogger("MetadataStorageFromPlainObjectStorage"), "Written the marker '{}' of a storage that several servers write to", key);
}

MetadataStorageFromPlainRewritableObjectStorage::SnapshotBase MetadataStorageFromPlainRewritableObjectStorage::observeSnapshotBase(
    bool & written_for_storage_shared_with_other_servers) const
{
    written_for_storage_shared_with_other_servers = false;

    const auto metadata = object_storage->tryGetObjectMetadata(layout->constructSnapshotObjectKey(), /*with_tags=*/ false);
    if (!metadata)
        return {.known = true, .write_not_confirmed = false, .etag = {}};

    /// Only a server that writes the file under the rules of a shared storage puts its token there.
    written_for_storage_shared_with_other_servers = metadata->attributes.contains(SNAPSHOT_WRITER_ATTRIBUTE);

    /// Only a strong ETag identifies the file: a weak or missing one may stay the same after a rewrite.
    if (!metadata->isEtagUsableAsCacheKey())
        return {};

    return {.known = true, .write_not_confirmed = false, .etag = metadata->etag};
}

MetadataStorageFromPlainRewritableObjectStorage::SnapshotBase MetadataStorageFromPlainRewritableObjectStorage::confirmSnapshotBase(
    const SnapshotBase & base_before_write) const
{
    const auto metadata = object_storage->tryGetObjectMetadata(layout->constructSnapshotObjectKey(), /*with_tags=*/ false);
    if (!metadata)
    {
        /// The write was not applied. If there was no file before it, there is still none: the file is never removed
        /// (see the comment on the class).
        if (base_before_write.etag.empty())
            return {.known = true, .write_not_confirmed = false, .etag = {}};
        return {};
    }

    if (!metadata->isEtagUsableAsCacheKey())
        return {};

    /// The write was not applied, and the file is still the one that the state is known to include.
    if (!base_before_write.etag.empty() && metadata->etag == base_before_write.etag)
        return {.known = true, .write_not_confirmed = false, .etag = metadata->etag};

    /// The write was applied, and no other server has replaced the file since then. The ETag alone does not tell that,
    /// the token does. An object storage that does not keep the attributes never confirms the write, and then the
    /// object storage is listed again before every publication. A file without the state that this server has written
    /// has another value of the attribute (see `getSnapshotWithoutStateAttributes`), so it is not taken for the state.
    const auto writer = metadata->attributes.find(SNAPSHOT_WRITER_ATTRIBUTE);
    if (writer != metadata->attributes.end() && writer->second == snapshot_writer_token)
        return {.known = true, .write_not_confirmed = false, .etag = metadata->etag};

    return {};
}

ObjectAttributes MetadataStorageFromPlainRewritableObjectStorage::getSnapshotWithoutStateAttributes() const
{
    return ObjectAttributes{{SNAPSHOT_WRITER_ATTRIBUTE, fmt::format("{}{}", SNAPSHOT_WITHOUT_STATE_WRITER_PREFIX, snapshot_writer_token)}};
}

bool MetadataStorageFromPlainRewritableObjectStorage::isSnapshotFileWithContent(const std::string & etag, const std::string & content) const
{
    if (etag.empty())
        return false;

    /// The read is pinned to the ETag that was seen. A file without the state is random and never comes back after it is
    /// replaced, so if it is read now, the ETag is its ETag.
    auto read_settings = getReadSettings();
    read_settings.enable_filesystem_cache = false;

    StoredObject object(layout->constructSnapshotObjectKey(), /*local_path*/ "", content.size());
    object.etag = etag;
    auto in = object_storage->readObject(object, read_settings, content.size());

    std::string read_content(content.size() + 1, '\0');
    const size_t read_bytes = in->read(read_content.data(), read_content.size());
    return read_bytes == content.size() && read_content.compare(0, read_bytes, content) == 0;
}

MetadataStorageFromPlainRewritableObjectStorage::SnapshotBase MetadataStorageFromPlainRewritableObjectStorage::replaceSnapshotThatMayComeBack(
    SnapshotBase observed, const LoggerPtr & log) const
{
    /// The file is replaced by other servers at any moment, so the condition may be refused. A few attempts are enough:
    /// the base is only needed to publish the state, and a listing that has no base is repeated for that later.
    static constexpr size_t MAX_ATTEMPTS = 3;
    const auto key = layout->constructSnapshotObjectKey();

    try
    {
        for (size_t attempt = 0; attempt < MAX_ATTEMPTS; ++attempt)
        {
            /// A file without the state is random, so no other file has its ETag (see `SNAPSHOT_FORMAT_VERSION_WITHOUT_STATE`).
            WriteBufferFromOwnString content_buffer;
            writePlainRewritableSnapshotWithoutState(content_buffer);
            const std::string content = content_buffer.str();

            /// The readers may read the file at any moment, as in `writeSnapshotIfDirty`.
            auto write_settings = getWriteSettings();
            write_settings.object_storage_write_atomically = true;
            if (observed.etag.empty())
                write_settings.object_storage_write_if_none_match = "*";
            else
                write_settings.object_storage_write_if_match = observed.etag;

            /// What the condition names can come back, and the condition holds again then. The client sends a request
            /// again after a timeout, with the same content, while the first one may still be in flight: if the object
            /// storage applied that one after the file of this attempt was replaced and the named file was back, this
            /// file would come back too, although a server may have taken it for the base of a listing. So the request
            /// is sent once. If it fails, the outcome is not known, and the next attempt writes another file.
            write_settings.object_storage_write_single_request = true;

            bool refused = false;
            auto out = object_storage->writeObject(
                StoredObject(key), WriteMode::Rewrite, getSnapshotWithoutStateAttributes(), DBMS_DEFAULT_BUFFER_SIZE, write_settings);
            try
            {
                out->write(content.data(), content.size());
                out->finalize();
            }
            catch (...)
            {
                out->cancel();
                if (!isCurrentExceptionFailedWriteCondition())
                    throw;
                refused = true;
            }

            bool has_token = false;
            auto current = observeSnapshotBase(has_token);
            if (!current.known)
                return {};

            /// The file that was written, or a file that another server has written under the same rules since then.
            if (has_token)
            {
                LOG_DEBUG(log, "The snapshot file '{}' was a file of a server that did not know that other servers write to the storage, "
                    "or there was no file: the state will be written on the condition of the file that has replaced it", key);
                return current;
            }

            /// The object storage does not keep the attributes, or a server that does not know has replaced the file
            /// again. The file that was written is told by its content then.
            if (!refused && isSnapshotFileWithContent(current.etag, content))
                return current;

            /// Another file without a token, or no file again: it is replaced in its turn.
            observed = std::move(current);
        }
    }
    catch (...)
    {
        /// The outcome of the write is not known then, so neither is the file. Nothing is lost: the state is not written
        /// until a listing has a base.
        tryLogCurrentException(log, fmt::format("Cannot replace the snapshot file '{}' with a file without the state", key));
    }

    return {};
}

bool MetadataStorageFromPlainRewritableObjectStorage::tryReloadToPublishSnapshot()
{
    /// The same as a periodic `refresh`: waiting for the transactions in flight would stall every new transaction.
    std::unique_lock load_lock(load_mutex, std::try_to_lock);
    if (!load_lock)
        return false;

    const auto tx_lock = path_locks.tryLockAll();
    if (!tx_lock)
        return false;

    /// In full: a listing with a base does not prove that the state includes the snapshot file (see `load`).
    /// The caller writes the snapshot itself, so the load does not schedule it.
    load(LoadMode::Full, /*schedule_snapshot_write=*/ false);
    return true;
}

UInt64 MetadataStorageFromPlainRewritableObjectStorage::markSnapshotDirty()
{
    /// The change was already applied to `fs`, so its version is not greater than the current one.
    const UInt64 generation = fs.getVersion();
    UInt64 dirty_generation = snapshot_dirty_generation.load();
    while (dirty_generation < generation && !snapshot_dirty_generation.compare_exchange_weak(dirty_generation, generation))
    {
    }
    return generation;
}

void MetadataStorageFromPlainRewritableObjectStorage::onLayoutChanged()
{
    const bool shared = shared_with_other_servers.load();
    if (!isSnapshotWriter() && !(shared && onlyInvalidatesSnapshot()))
        return;

    const UInt64 generation = markSnapshotDirty();

    /// When everything was removed from the disk, the snapshot is removed right away regardless of the delay:
    /// this is a single cheap request, and nothing should be left behind in the object storage after the last `DROP`.
    /// The file of a storage shared with other servers is not removed (see `writeSnapshotIfDirty`).
    if (snapshot_settings.write_delay_ms == 0 || (!shared && fs.takeReadOnlySnapshot()->listDirectory("").empty()))
        writeSnapshotIfDirty(generation);
    else
        snapshot_write_task->scheduleAfter(snapshot_settings.write_delay_ms, /*overwrite=*/ false);
}

void MetadataStorageFromPlainRewritableObjectStorage::writeSnapshotIfDirty(UInt64 required_generation, bool is_snapshot_task)
{
    std::lock_guard lock(snapshot_write_mutex);

    /// Concurrent committers coalesce: if a write that finished while we were waiting for the lock already included
    /// our change, there is nothing to do. So at most one more write follows the one in progress.
    if (required_generation && snapshot_written_generation >= required_generation)
        return;

    /// Nothing changed since the last write. A change applied while the previous write was in progress may have been
    /// included in it already, then the delayed write that it scheduled does nothing.
    if (!isSnapshotDirty())
        return;

    LoggerPtr log = getLogger("MetadataStorageFromPlainObjectStorage");
    const auto key = layout->constructSnapshotObjectKey();

    /// See `SnapshotBase`.
    const bool shared = shared_with_other_servers.load();

    bool file_written = false;
    bool conditional_write_started = false;
    std::unique_ptr<WriteBufferFromFileBase> out;
    try
    {
        if (shared)
        {
            /// The outcome of the previous write is not known: the file is looked at before anything else. If that
            /// fails as well, it is retried, and neither the object storage is listed nor the file is replaced until then.
            if (snapshot_base.write_not_confirmed)
                snapshot_base = confirmSnapshotBase(snapshot_base);

            /// The state is not known to include the current snapshot file, so it must not replace it. It is checked
            /// before the state is copied, because the task comes here again and again until it lists the object storage.
            /// The same for a state that lacks a directory whose removal is not committed: it is not the state of the
            /// storage if the removal is rolled back.
            if (!snapshot_base.known || state_lacks_directories_of_pending_removals)
            {
                /// The background task lists the object storage again first (see `snapshotWriteTask`).
                if (!is_snapshot_task)
                {
                    snapshot_write_task->schedule();
                    return;
                }

                /// The task could not list it this time (and never does it on a disk with the snapshots disabled),
                /// or the removal is still not committed, so the file lacks the changes of this server.
                const UInt64 generation = snapshot_dirty_generation.load();
                writeSnapshotWithoutState(log, generation);

                /// That is all that a disk with the snapshots disabled does. A writer still has to publish the state.
                if (!isSnapshotWriter())
                    snapshot_written_generation = generation;
                return;
            }
        }

        /// The tree and its version are taken together, so the recorded generation is exactly the state that is written.
        auto [tree, generation] = fs.takeReadOnlySnapshotWithVersion();
        auto remote_layout = getLayoutOf(*tree);
        if (!shared && isEmptyLayout(remote_layout))
        {
            /// Everything was removed from the disk: do not leave the snapshot behind. The file of a storage shared
            /// with other servers is not removed: an empty state is written to it like any other (see the comment on
            /// the class). This server may not know yet that the storage is such (no table has declared it), and
            /// the marker tells that.
            bool found_marker = hasMarkerOfStorageSharedWithOtherServers();
            if (!found_marker)
            {
                object_storage->removeObjectIfExists(StoredObject(key));
                LOG_DEBUG(log, "Removed the snapshot file '{}' as the disk is empty", key);

                /// The marker is looked at again: a check that is followed by a removal does not exclude a server that
                /// has started to write under the rules of a shared storage in between. If there is still no marker,
                /// no server has looked at the snapshot file under these rules before the removal.
                found_marker = hasMarkerOfStorageSharedWithOtherServers();
            }

            if (found_marker)
            {
                /// From now on this server writes the file as the other servers do. What it has published so far, it
                /// published without the condition, so it lists the object storage and publishes again, as when a
                /// table declares its directory (see `registerPathSharedWithOtherServers`).
                LOG_INFO(log, "Several servers write to the storage, so this server writes the snapshot file '{}' under the rules of such a storage", key);
                shared_with_other_servers.store(true);
                snapshot_base = {};
                snapshot_written_generation = 0;
                snapshot_write_task->schedule();

                /// Until then the file lacks the changes of this server, as when a server cannot publish its changes.
                /// And if the file was removed, also by an attempt that failed after that, the file without the state
                /// takes its place: a removal lets a server that saw no file publish a state from before whatever was
                /// published in between, because such a server writes on the condition that there is no file.
                writeSnapshotWithoutState(log, generation);
                return;
            }
        }
        else
        {
            /// The readers may read the snapshot at any moment, so they must never see it partially written.
            auto write_settings = getWriteSettings();
            write_settings.object_storage_write_atomically = true;

            std::optional<ObjectAttributes> attributes;
            std::string publication_id;
            if (shared)
            {
                /// The file is replaced only if it is still the one that the state is known to include.
                if (snapshot_base.etag.empty())
                    write_settings.object_storage_write_if_none_match = "*";
                else
                    write_settings.object_storage_write_if_match = snapshot_base.etag;
                attributes = ObjectAttributes{{SNAPSHOT_WRITER_ATTRIBUTE, snapshot_writer_token}};

                /// The condition tells one file from another only if no two files have the same ETag, and two files
                /// with the same state would have (see `SNAPSHOT_FORMAT_VERSION_WITH_PUBLICATION_ID`). The token is
                /// unique among the writers, and the number among the files of this one.
                publication_id = fmt::format("{}.{}", snapshot_writer_token, ++snapshot_publication_number);

                /// Whatever happens to the request, the file is not known until it is looked at again: the request may
                /// fail because another server replaced the file, or fail after the object storage has applied it.
                snapshot_base.known = false;
                snapshot_base.write_not_confirmed = true;
                conditional_write_started = true;

                /// Test hook: a server that has just started has taken the state it listed, and the storage and
                /// the snapshot file change before its request gets to the object storage.
                if (snapshot_publication_number == 1)
                    FailPointInjection::pauseFailPoint(FailPoints::plain_object_storage_pause_before_first_conditional_snapshot_write);
            }

            out = object_storage->writeObject(StoredObject(key), WriteMode::Rewrite, attributes, DBMS_DEFAULT_BUFFER_SIZE, write_settings);
            writePlainRewritableSnapshot(remote_layout, *out, publication_id);
            out->finalize();
            ProfileEvents::increment(ProfileEvents::DiskPlainRewritableSnapshotWritten);
            LOG_DEBUG(log, "Written the snapshot file '{}' ({} bytes) with {} directories", key, out->count(), remote_layout.size());
            file_written = true;
        }
        snapshot_written_generation = generation;
    }
    catch (...)
    {
        if (out)
            out->cancel();

        /// The state in memory is correct, only its copy in the object storage is stale, so a transaction commit
        /// must not fail because of this. The write is retried later: `snapshot_written_generation` is not advanced.
        if (conditional_write_started && isCurrentExceptionFailedWriteCondition())
        {
            /// Not a failure: this is how a server learns that its state may be older than the file (see `SnapshotBase`).
            /// The object storage has refused the write, so there is nothing to confirm.
            snapshot_base = {};

            /// The background task takes it from here.
            LOG_INFO(log, "The snapshot file '{}' was replaced by another server, it will be written after the object storage is listed again", key);
        }
        else
        {
            ProfileEvents::increment(ProfileEvents::DiskPlainRewritableSnapshotWriteFailed);
            tryLogCurrentException(log, fmt::format("Cannot write the snapshot file '{}', will retry", key));
        }
        snapshot_write_task->scheduleAfter(std::max(snapshot_settings.write_delay_ms, SNAPSHOT_WRITE_RETRY_DELAY_MS), /*overwrite=*/ false);
        return;
    }

    if (!shared || !file_written)
        return;

    /// The next publication is conditional on the file that was just written, if it is still there.
    try
    {
        snapshot_base = confirmSnapshotBase(snapshot_base);
    }
    catch (...)
    {
        /// The file was written. It is looked at again before the next publication.
        tryLogCurrentException(log, fmt::format("Cannot look at the snapshot file '{}' after writing it", key));
    }
}

void MetadataStorageFromPlainRewritableObjectStorage::writeSnapshotWithoutState(const LoggerPtr & log, UInt64 generation)
{
    /// A file that was written after the latest change of this server is enough, whatever has replaced it since then:
    /// a state is published over it only after a listing that started when it was already there (see `SnapshotBase`),
    /// so that state includes the change.
    if (snapshot_without_state_generation >= generation)
        return;

    const auto key = layout->constructSnapshotObjectKey();

    /// The file is replaced whatever it is: it lacks the changes of this server. And it is not removed: a server that
    /// saw no file writes on the condition that there is still none, the server that wrote the file writes the next one
    /// on the condition of its ETag, and an object storage may apply such a write to a file that does not exist.
    snapshot_base = {};

    /// Still, the write is conditional on the file that is there. The object storage may apply a request more than once,
    /// or late: the client repeats it with the same content after a timeout, and the first one may still be in flight.
    /// Without the condition, such a request would put this file back after another server has replaced it, and then
    /// a server that has seen this file before a listing would publish the state of that listing over a newer one on the
    /// condition of its ETag (see `SnapshotBase`). With the condition, a request is refused once the file it names is gone,
    /// so this file never comes back, as `replaceSnapshotThatMayComeBack` expects as well, provided that the named file
    /// does not come back itself. A file with the token of its writer does not. A file without the token, and the absence
    /// of the file, can (see the comment on the class), so a request that names one of them is sent only once: the client
    /// does not repeat it, a failure of it is the failure of this write, and the callers write another file later. Only
    /// when the file has no strong ETag, it cannot be named, and the file is replaced without the condition: no server
    /// publishes on the condition of such a file, and the file that replaces it has no strong ETag either.
    for (size_t attempt = 0;; ++attempt)
    {
        /// A file without the state is random, so no other file has its ETag (see `SNAPSHOT_FORMAT_VERSION_WITHOUT_STATE`).
        WriteBufferFromOwnString content_buffer;
        writePlainRewritableSnapshotWithoutState(content_buffer);
        const std::string content = content_buffer.str();

        bool has_token = false;
        const auto observed = observeSnapshotBase(has_token);

        /// The readers may read the file at any moment, as in `writeSnapshotIfDirty`.
        auto write_settings = getWriteSettings();
        write_settings.object_storage_write_atomically = true;
        if (observed.known && observed.etag.empty())
            write_settings.object_storage_write_if_none_match = "*";
        else if (observed.known)
            write_settings.object_storage_write_if_match = observed.etag;
        write_settings.object_storage_write_single_request = observed.known && !has_token;

        auto out = object_storage->writeObject(StoredObject(key), WriteMode::Rewrite, getSnapshotWithoutStateAttributes(), DBMS_DEFAULT_BUFFER_SIZE, write_settings);
        try
        {
            out->write(content.data(), content.size());
            out->finalize();
            break;
        }
        catch (...)
        {
            out->cancel();
            if (!observed.known || !isCurrentExceptionFailedWriteCondition())
                throw;
        }

        /// The request was refused: either another server has replaced the file, or the object storage has applied
        /// the request and then refused it when it was repeated. The file is this one in the latter case.
        bool has_token_after_write = false;
        const auto current = observeSnapshotBase(has_token_after_write);
        if (current.known && isSnapshotFileWithContent(current.etag, content))
            break;

        if (attempt + 1 >= SNAPSHOT_WITHOUT_STATE_MAX_ATTEMPTS)
            throw Exception(ErrorCodes::ABORTED,
                "Cannot replace the snapshot file '{}' with a file without the state: other servers keep replacing it", key);
    }

    snapshot_without_state_generation = generation;
    LOG_DEBUG(log, "Replaced the snapshot file '{}' with a file without the state: the changes of this server cannot be "
        "written to it until the object storage is listed again", key);
}

void MetadataStorageFromPlainRewritableObjectStorage::snapshotWriteTask()
{
    /// Only a disk that writes the state lists the object storage for that, and not while the outcome of its previous
    /// write is not known (see `SnapshotBase`).
    bool base_unknown = false;
    if (isSnapshotWriter() && shared_with_other_servers.load())
    {
        std::lock_guard lock(snapshot_write_mutex);
        /// A state that lacks a directory whose removal is not committed needs another listing as well.
        base_unknown = isSnapshotDirty() && !snapshot_base.write_not_confirmed
            && (!snapshot_base.known || state_lacks_directories_of_pending_removals);
    }

    /// See `SnapshotBase`: the state has to be built by a listing that starts after the snapshot file is looked at.
    /// Such a listing reads the whole storage under every path lock, so it takes only a small part of the time.
    ///
    /// While one server makes all the changes, the listing is needed rarely (e.g. when the server that made the changes
    /// before publishes the last of them late), and the file is published right after it. But when several servers make
    /// changes all the time, every publication of one of them makes the others list the storage, and what they publish
    /// is replaced within moments. So the pause is doubled while the listings keep being needed, and the file has no
    /// state meanwhile (see `writeSnapshotWithoutState`).
    const UInt64 retry_period_ms = std::max(snapshot_settings.write_delay_ms, SNAPSHOT_WRITE_RETRY_DELAY_MS);
    const auto started = std::chrono::steady_clock::now();
    if (base_unknown && started >= snapshot_relist_finished + snapshot_relist_pause)
    {
        /// A listing that failed took its time as well, so the pause follows it the same.
        bool attempted = true;
        try
        {
            attempted = tryReloadToPublishSnapshot();
        }
        catch (...)
        {
            tryLogCurrentException(getLogger("MetadataStorageFromPlainObjectStorage"), "Cannot list the object storage to publish the snapshot file, will retry after a pause");
        }

        if (attempted)
        {
            const auto finished = std::chrono::steady_clock::now();
            /// Not shorter than the period of this task: otherwise a listing that is needed again at the next run of
            /// the task would not count as needed again soon, and the pause would never grow.
            const auto minimal_pause = std::max<std::chrono::steady_clock::duration>(
                SNAPSHOT_RELIST_PAUSE_FACTOR * (finished - started), std::chrono::milliseconds(retry_period_ms));
            const bool needed_again_soon
                = snapshot_relist_pause > std::chrono::steady_clock::duration::zero() && started - snapshot_relist_finished < 2 * snapshot_relist_pause;

            snapshot_relist_pause = needed_again_soon
                ? std::max(minimal_pause, std::min(2 * snapshot_relist_pause, SNAPSHOT_RELIST_MAX_PAUSE))
                : minimal_pause;
            snapshot_relist_finished = finished;
        }
    }

    writeSnapshotIfDirty(/*required_generation=*/ 0, /*is_snapshot_task=*/ true);

    if (!isSnapshotDirty())
        return;

    /// A state that could not be published is tried again, and the changes that happened during the write are written
    /// after the next delay. Without a delay, the changes are written at once by `onLayoutChanged`, so the writer is
    /// still dirty here only when its state could not be published (e.g. the previous write with an unknown outcome turned
    /// out to be replaced by another server, and a file without the state was written): nothing else schedules the task then.
    if (base_unknown)
        snapshot_write_task->scheduleAfter(retry_period_ms, /*overwrite=*/ false);
    else if (snapshot_settings.write_delay_ms > 0)
        snapshot_write_task->scheduleAfter(snapshot_settings.write_delay_ms, /*overwrite=*/ false);
    else
        snapshot_write_task->scheduleAfter(SNAPSHOT_WRITE_RETRY_DELAY_MS, /*overwrite=*/ false);
}

MetadataStorageFromPlainRewritableObjectStorage::MetadataStorageFromPlainRewritableObjectStorage(
    ObjectStoragePtr object_storage_,
    String storage_path_prefix_,
    bool hard_links_enabled_,
    PlainRewritableSnapshotSettings snapshot_settings_,
    bool read_only_disk_)
    : object_storage(std::move(object_storage_))
    , metrics(createPlainRewritableMetrics(object_storage->getType()))
    , storage_path_prefix(std::move(storage_path_prefix_))
    , storage_path_full(appendObjectStorageKeySegment(object_storage->getRootPrefix(), storage_path_prefix))
    , hard_links_enabled(hard_links_enabled_)
    , snapshot_settings(snapshot_settings_)
    , read_only_disk(read_only_disk_)
    , snapshot_role(chooseSnapshotRole())
    , fs(metrics->directory_map_size, metrics->file_count)
    , layout(std::make_shared<PlainRewritableLayout>(object_storage->getCommonKeyPrefix()))
    , snapshot_writer_token(generateSnapshotWriterToken())
{
    auto context = Context::getGlobalContextInstance();
    if (isSnapshotWriter() && !context)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The global context is required to write the snapshots of the plain_rewritable metadata");

    /// See `onlyInvalidatesSnapshot`. Where the snapshot file cannot be replaced atomically, nobody reads it.
    const bool may_invalidate_snapshot = snapshot_role == SnapshotRole::None && !read_only_disk && object_storage->supportsAtomicWrite();

    if (context && (isSnapshotWriter() || may_invalidate_snapshot))
        snapshot_write_task = context->getSchedulePool()->createTask(StorageID::createEmpty(), "PlainRewritableSnapshotWriter", [this] { snapshotWriteTask(); });

    std::lock_guard lock(load_mutex);
    load(LoadMode::Initial);
}

MetadataTransactionPtr MetadataStorageFromPlainRewritableObjectStorage::createTransaction()
{
    return std::make_shared<MetadataStorageFromPlainRewritableObjectStorageTransaction>(*this);
}

void MetadataStorageFromPlainRewritableObjectStorage::dropCache()
{
    std::unique_lock reload_lock(load_mutex);
    const auto tx_lock = path_locks.lockAll();
    /// A table that takes over the writes of another server calls this, and it is when the operations that the
    /// previous writer did not finish are resolved (see `loadRemoteLayout`).
    load(LoadMode::Full, /*schedule_snapshot_write=*/ true, /*resolve_unfinished_operations_of_this_writer=*/ true);
}

void MetadataStorageFromPlainRewritableObjectStorage::refresh(UInt64 not_sooner_than_milliseconds)
{
    /// An explicit request (zero) must not be skipped: its caller relies on a reload that starts after the
    /// call, e.g. a `MergeTree` table with `leader_election` taking over writes needs to see every part the
    /// previous leader committed. So it bypasses the throttle and waits for a concurrent refresh (which may
    /// have listed the storage before the request) instead of returning, then reloads on its own.
    const bool explicit_request = not_sooner_than_milliseconds == 0;
    if (explicit_request)
        previous_refresh.restart();
    else if (!previous_refresh.compareAndRestart(0.001 * static_cast<double>(not_sooner_than_milliseconds)))
        return;

    std::unique_lock load_lock(load_mutex, std::defer_lock);
    if (explicit_request)
        load_lock.lock();
    else if (!load_lock.try_lock())
        return;

    /// The periodic refresh is best-effort. Waiting for the transactions in flight would make every new transaction
    /// wait behind this one, which is exactly the disk-wide stall during a long operation that the path locks avoid;
    /// so skip this round instead if anything is in flight. An explicit request (zero) waits for a reload in flight
    /// and then reloads itself.
    const auto tx_lock = explicit_request ? std::optional(path_locks.lockAll()) : path_locks.tryLockAll();
    if (!tx_lock)
        return;

    load(LoadMode::Incremental);
}

std::optional<std::chrono::steady_clock::time_point> MetadataStorageFromPlainRewritableObjectStorage::getListedStateTime() const
{
    const auto time = listed_state_time.load(std::memory_order_acquire);
    if (time == std::chrono::steady_clock::time_point{})
        return std::nullopt;
    return time;
}

void MetadataStorageFromPlainRewritableObjectStorage::shutdown()
{
    if (!snapshot_write_task)
        return;

    /// Stop the background writes and write the latest state synchronously: the next start loads it.
    snapshot_write_task->deactivate();
    writeSnapshotIfDirty();

    /// A server that stops with changes that it could not publish (see `SnapshotBase`) leaves a file without the state
    /// behind: the file that another server wrote meanwhile lacks these changes, and nothing else would tell the readers.
    if (!shared_with_other_servers.load() || !isSnapshotDirty())
        return;

    LoggerPtr log = getLogger("MetadataStorageFromPlainObjectStorage");
    std::lock_guard lock(snapshot_write_mutex);
    try
    {
        writeSnapshotWithoutState(log, snapshot_dirty_generation.load());
    }
    catch (...)
    {
        tryLogCurrentException(log, fmt::format(
            "Cannot replace the snapshot file '{}' that lacks the latest changes of this server", layout->constructSnapshotObjectKey()));
    }
}

void MetadataStorageFromPlainRewritableObjectStorage::registerPathSharedWithOtherServers(const std::string & path, SharedPathWriterPtr writer)
{
    /// Before this server writes anything under the rules of a storage shared with other servers (see the comment
    /// on the class). If the marker cannot be written, the path is not registered.
    if (!isReadOnlyDisk())
        ensureMarkerOfStorageSharedWithOtherServers();

    {
        auto normalized_path = pathToGenericString(normalizePath(path));
        std::lock_guard lock(shared_paths_mutex);
        const auto it = std::ranges::find(shared_paths, normalized_path, &SharedPath::path);
        if (it == shared_paths.end())
            shared_paths.push_back(SharedPath{.path = std::move(normalized_path), .writer = std::move(writer)});
        else
            it->writer = std::move(writer);
    }

    {
        /// A snapshot write in progress finishes first, and every next one is conditional (see `SnapshotBase`).
        std::lock_guard lock(snapshot_write_mutex);
        if (shared_with_other_servers.exchange(true))
            return;

        /// A read-only disk, or an object storage where the snapshot file is not used.
        if (!snapshot_write_task)
            return;

        if (isSnapshotWriter())
        {
            /// A server that has not written the file has nothing to correct.
            if (snapshot_written_generation == 0 && !isSnapshotDirty())
                return;

            /// What this server has published so far, it published without the condition: possibly over a newer snapshot
            /// of another server, and from a state that is not known to include what the other servers changed. So it
            /// publishes the state again, after it has listed the object storage (see `snapshotWriteTask`).
            snapshot_base = {};
            snapshot_written_generation = 0;
        }

        /// A disk with the snapshots disabled may have changed the storage after another server wrote the file,
        /// so it replaces the file with a file without the state (see `onlyInvalidatesSnapshot`).
    }

    markSnapshotDirty();
    snapshot_write_task->schedule();
}

std::optional<std::string> MetadataStorageFromPlainRewritableObjectStorage::getPathSharedWithOtherServers(const NormalizedPath & path) const
{
    if (!shared_with_other_servers.load(std::memory_order_relaxed))
        return std::nullopt;

    std::lock_guard lock(shared_paths_mutex);

    const auto * res = findInnermostSharedPath(pathToGenericString(path));
    if (!res)
        return std::nullopt;
    return res->path;
}

std::string MetadataStorageFromPlainRewritableObjectStorage::getTombstoneOwner(const NormalizedPath & path) const
{
    const auto shared_path = getPathSharedWithOtherServers(path);
    if (!shared_path)
        return {};
    return PlainRewritableLayout::makeTombstoneOwner(*shared_path);
}

MetadataStorageFromPlainRewritableObjectStorage::OwnersOfThisWriter
MetadataStorageFromPlainRewritableObjectStorage::getOwnersOfThisWriter() const
{
    if (!shared_with_other_servers.load(std::memory_order_relaxed))
        return {};

    VectorWithMemoryTracking<SharedPath> paths;
    {
        std::lock_guard lock(shared_paths_mutex);
        paths = shared_paths;
    }

    /// Without the mutex: a writer is code of the caller of `registerPathSharedWithOtherServers`.
    OwnersOfThisWriter res;
    for (auto & shared_path : paths)
    {
        OwnerOfThisWriter owner{.writer = std::move(shared_path.writer), .epoch = 0};
        if (owner.writer)
            owner.epoch = owner.writer->getEpoch();

        if (owner.isStillWriter())
            res.emplace(PlainRewritableLayout::makeTombstoneOwner(shared_path.path), std::move(owner));
    }
    return res;
}

const MetadataStorageFromPlainRewritableObjectStorage::SharedPath *
MetadataStorageFromPlainRewritableObjectStorage::findInnermostSharedPath(const std::string & normalized_path) const
{
    const SharedPath * res = nullptr;
    for (const auto & shared_path : shared_paths)
    {
        const auto & prefix = shared_path.path;
        const bool contains = prefix.empty()
            || (normalized_path.starts_with(prefix) && (normalized_path.size() == prefix.size() || normalized_path[prefix.size()] == '/'));

        if (contains && (!res || prefix.size() > res->path.size()))
            res = &shared_path;
    }
    return res;
}

void MetadataStorageFromPlainRewritableObjectStorage::addWritersOfSharedPaths(const std::vector<std::string> & paths, UndoFence & fence) const
{
    if (!shared_with_other_servers.load(std::memory_order_relaxed))
        return;

    VectorWithMemoryTracking<SharedPathWriterPtr> writers;
    {
        std::lock_guard lock(shared_paths_mutex);
        for (const auto & path : paths)
        {
            const auto * shared_path = findInnermostSharedPath(path);
            if (!shared_path)
                continue;

            fence.addSharedPath(shared_path->path);
            if (shared_path->writer && std::ranges::find(writers, shared_path->writer) == writers.end())
                writers.push_back(shared_path->writer);
        }
    }

    /// Without the mutex: a writer is code of the caller of `registerPathSharedWithOtherServers`.
    for (auto & writer : writers)
        fence.add(std::move(writer));
}

bool MetadataStorageFromPlainRewritableObjectStorage::crossesPathSharedWithOtherServers(
    const NormalizedPath & path_from, const NormalizedPath & path_to) const
{
    return getPathSharedWithOtherServers(path_from) != getPathSharedWithOtherServers(path_to);
}

bool MetadataStorageFromPlainRewritableObjectStorage::existsFile(const std::string & path) const
{
    return fs.takeReadOnlySnapshot()->existsFile(path);
}

bool MetadataStorageFromPlainRewritableObjectStorage::existsDirectory(const std::string & path) const
{
    return fs.takeReadOnlySnapshot()->existsDirectory(path);
}

bool MetadataStorageFromPlainRewritableObjectStorage::existsFileOrDirectory(const std::string & path) const
{
    const auto tree = fs.takeReadOnlySnapshot();
    return tree->existsFile(path) || tree->existsDirectory(path);
}

uint64_t MetadataStorageFromPlainRewritableObjectStorage::getFileSize(const std::string & path) const
{
    if (auto file_size = getFileSizeIfExists(path))
        return file_size.value();

    throw Exception(ErrorCodes::FILE_DOESNT_EXIST, "File {} does not exist", path);
}

std::optional<uint64_t> MetadataStorageFromPlainRewritableObjectStorage::getFileSizeIfExists(const std::string & path) const
{
    if (auto remote_info = fs.takeReadOnlySnapshot()->getFileRemoteInfo(path))
        return remote_info->bytes_size;

    return std::nullopt;
}

std::vector<std::string> MetadataStorageFromPlainRewritableObjectStorage::listDirectory(const std::string & path) const
{
    return fs.takeReadOnlySnapshot()->listDirectory(path);
}

DirectoryIteratorPtr MetadataStorageFromPlainRewritableObjectStorage::iterateDirectory(const std::string & path) const
{
    auto paths = listDirectory(path);

    /// Prepend path, since iterateDirectory() includes path, unlike listDirectory()
    std::for_each(paths.begin(), paths.end(), [&](auto & child) { child = appendObjectStorageKeySegment(path, child); });
    return std::make_unique<StaticDirectoryIterator>(std::move(paths));
}

StoredObjects MetadataStorageFromPlainRewritableObjectStorage::getStorageObjects(const std::string & path) const
{
    if (auto objects = getStorageObjectsIfExist(path))
        return std::move(objects.value());

    throw Exception(ErrorCodes::FILE_DOESNT_EXIST, "File {} does not exist", path);
}

std::optional<StoredObjects> MetadataStorageFromPlainRewritableObjectStorage::getStorageObjectsIfExist(const std::string & path) const
{
    const auto tree = fs.takeReadOnlySnapshot();

    const auto file = tree->getFileBlobKeyAndRemoteInfo(path);
    if (!file)
        return std::nullopt;

    auto object_key = layout->constructBlobObjectKey(file->first);
    if (isReadOnlyDisk())
    {
        /// Taken from the same snapshot as the file, so that the size and the key of the blob come from the same load.
        if (const auto backups = tree->getBackupsOfPendingReplaceTargets())
            if (auto it = backups->find(object_key); it != backups->end())
                object_key = it->second;
    }

    return StoredObjects{StoredObject(object_key, path, file->second.bytes_size)};
}

std::optional<std::string> MetadataStorageFromPlainRewritableObjectStorage::getDirectoryIdentity(const std::string & path) const
{
    /// The prefix is random, a directory gets it when it is created, and a rename only rewrites the `prefix.path`
    /// object under it. The blobs of the files do not tell one directory from another: a hard link keeps the blob
    /// of its source, so a directory made of hard links has the blobs of another directory, and a directory that
    /// is made of the same hard links again has them too.
    if (const auto remote_info = fs.takeReadOnlySnapshot()->getDirectoryRemoteInfo(path))
        return remote_info->remote_path;

    return std::nullopt;
}

uint32_t MetadataStorageFromPlainRewritableObjectStorage::getHardlinkCount(const std::string & path) const
{
    const auto tree = fs.takeReadOnlySnapshot();

    const auto normalized_path = normalizePath(path);
    const auto directory_remote_info = tree->getDirectoryRemoteInfo(pathToGenericString(normalized_path.parent_path()));
    if (!directory_remote_info)
        throw Exception(ErrorCodes::FILE_DOESNT_EXIST, "File {} does not exist", path);

    const auto file_name = pathToGenericString(normalized_path.filename());
    const auto file_it = directory_remote_info->files.find(file_name);
    if (file_it == directory_remote_info->files.end())
        throw Exception(ErrorCodes::FILE_DOESNT_EXIST, "File {} does not exist", path);

    /// As for the other metadata storages, this is the number of links besides the file itself.
    return tree->getBlobLinkCount(getBlobKey(*directory_remote_info, file_name, file_it->second)) - 1;
}

Poco::Timestamp MetadataStorageFromPlainRewritableObjectStorage::getLastModified(const std::string & path) const
{
    if (auto last_modified = getLastModifiedIfExists(path))
        return last_modified.value();

    throw Exception(ErrorCodes::FILE_DOESNT_EXIST, "File or directory {} does not exist", path);
}

std::optional<Poco::Timestamp> MetadataStorageFromPlainRewritableObjectStorage::getLastModifiedIfExists(const String & path) const
{
    const auto tree = fs.takeReadOnlySnapshot();

    if (tree->existsDirectory(path))
    {
        const auto remote_info = tree->getDirectoryRemoteInfo(path);

        if (remote_info)
            return Poco::Timestamp::fromEpochTime(remote_info->last_modified);

        /// Let's return something in this case to unblock fs garbage cleanup.
        return Poco::Timestamp::fromEpochTime(0);
    }

    if (auto remote_info = tree->getFileRemoteInfo(path))
        return Poco::Timestamp::fromEpochTime(remote_info->last_modified);

    return std::nullopt;
}

MetadataStorageFromPlainRewritableObjectStorageTransaction::MetadataStorageFromPlainRewritableObjectStorageTransaction(MetadataStorageFromPlainRewritableObjectStorage & metadata_storage_)
    : metadata_storage(metadata_storage_)
    , commit_snapshot(metadata_storage.fs.takeReadWriteSnapshot())
    , uncommitted_state(metadata_storage.fs.takeReadWriteSnapshot())
{
}

void MetadataStorageFromPlainRewritableObjectStorageTransaction::commit(const TransactionCommitOptionsVariant & options)
{
    if (!std::holds_alternative<NoCommitOptions>(options))
        throwNotImplemented();

    /// 0. Add preconditions for transaction commit and publishing of its result.
    operations.prependOperation(std::make_unique<MetadataStorageFromPlainObjectStorageValidatePreconditionsOperation>(uncommitted_state.getTxPreconditions(), commit_snapshot));
    operations.addOperation(std::make_unique<MetadataStorageFromPlainObjectStoragePublishOperation>(
        commit_snapshot, metadata_storage.fs, metadata_storage.object_storage, metadata_storage.layout, removed_objects));

    {
        /// 1. Exclude the transactions touching the same paths, their ancestors or descendants, as well as full reloads.
        ///    The preconditions refer only to the affected paths and their ancestors, so they cannot be invalidated
        ///    while the locks are held. Transactions on unrelated paths proceed concurrently, including their
        ///    requests to the object storage, which may take a long time.
        const auto path_locks = metadata_storage.path_locks.lock(affected_paths);

        /// 2. Setup up-to-date fs into snapshot being used during commit, and start recording the changes made to it.
        commit_snapshot->resetToRoot(metadata_storage.fs.takeReadOnlySnapshot()->getRoot());

        /// 3. Execute all operations on top of write set.
        ///    The last operation replays the recorded changes on top of the latest fs, which may have been advanced
        ///    by concurrent transactions on unrelated paths in the meantime, and publishes the result.
        ///    If an operation fails, the ones before it are reversed, which changes the object storage again. Under
        ///    a path that other servers write as well, that is done only while this server is still the one that
        ///    writes there, in the epoch that it has now, before the first change, and only if no directory was
        ///    renamed (see `UndoFence`).
        metadata_storage.addWritersOfSharedPaths(affected_paths, undo_fence);
        {
            UndoFence::Scope undo_fence_scope(undo_fence);
            operations.commit();
        }

        /// 4. Remove the temporary objects left by the operations (backup copies of unlinked and moved files, the
        ///    objects of removed directories). They live under reserved names with a tombstone marker, so a reload
        ///    never ingests them as metadata, even if this best-effort cleanup fails, and the next initial load
        ///    reclaims them, or, under a path shared with other servers, the next full load of the server that writes
        ///    there (see `PlainRewritableLayout::REMOVED_NAME_PREFIX`). It still runs under the locks, so
        ///    that a full reload (`dropCache`), which takes the lock of the root, does not see a removal half-done.
        ///    The locks are per path, so this does not delay unrelated transactions.
        operations.finalize();
    }

    /// 5. Publish the new state in the snapshot file.
    metadata_storage.onLayoutChanged();
}

void MetadataStorageFromPlainRewritableObjectStorageTransaction::addAffectedPath(const std::string & path)
{
    auto normalized_path = pathToGenericString(normalizePath(path));

    /// Operations on the root are no-ops, and a lock on the root would exclude every other transaction.
    if (!normalized_path.empty())
        affected_paths.push_back(std::move(normalized_path));
}

void MetadataStorageFromPlainRewritableObjectStorageTransaction::addAffectedFilePath(const std::string & path)
{
    addAffectedPath(path);

    /// An operation on a file of a directory in the explicit form rewrites the whole `prefix.path` of the directory, which
    /// lists all of its files, so it must exclude the operations on the other files of the directory: otherwise one of
    /// two concurrent rewrites would lose the file of the other. The same holds for an operation that switches the
    /// directory to the explicit form, which happens with hard links enabled or when the blob of the file is shared.
    /// Without hard links, a directory never switches to the explicit form and a blob never becomes shared, so the
    /// state seen by this transaction cannot change in a way that matters (a change of the directory itself is caught
    /// by the preconditions).
    const auto normalized_path = normalizePath(path);
    const auto directory = normalized_path.parent_path();

    bool may_rewrite_directory_metadata = metadata_storage.hard_links_enabled;
    if (!may_rewrite_directory_metadata)
    {
        const auto & snapshot = uncommitted_state.getSnapshot();
        if (const auto directory_info = snapshot.getDirectoryRemoteInfo(pathToGenericString(directory)))
        {
            may_rewrite_directory_metadata = directory_info->has_explicit_file_list;
            if (!may_rewrite_directory_metadata)
                if (const auto blob_key = getBlobKeyIfExists(snapshot, normalized_path))
                    may_rewrite_directory_metadata = snapshot.getBlobLinkCount(*blob_key) > 1;
        }
    }

    /// For a file in the root, this is the lock of the root, which excludes every other transaction.
    if (may_rewrite_directory_metadata)
        affected_paths.push_back(pathToGenericString(directory));
}

TransactionCommitOutcomeVariant MetadataStorageFromPlainRewritableObjectStorageTransaction::tryCommit(const TransactionCommitOptionsVariant & /*options*/)
{
    throw Exception(ErrorCodes::LOGICAL_ERROR, "Plain-Rewritable Metadata storage supports only commit");
}

void MetadataStorageFromPlainRewritableObjectStorageTransaction::createMetadataFile(const std::string & path, const StoredObjects & objects)
{
    addAffectedFilePath(path);

    /// The blob has been written to the key chosen by `generateObjectKeyForPath`; if the key was not generated
    /// by this transaction, the blob is expected at the default location.
    std::string blob_key;
    if (const auto it = generated_blob_keys.find(pathToGenericString(normalizePath(path))); it != generated_blob_keys.end())
        blob_key = it->second;

    /// The following operations of this transaction have to see the file: a hard link to it makes its blob shared,
    /// and then rewriting it has to pick a new blob instead of clobbering the shared one.
    uncommitted_state.recordCreatedFile(path, blob_key);

    operations.addOperation(std::make_unique<MetadataStorageFromPlainObjectStorageWriteFileOperation>(
        path,
        objects.front(),
        std::move(blob_key),
        commit_snapshot,
        metadata_storage.object_storage,
        metadata_storage.layout,
        metadata_storage.metrics,
        removed_objects));
}

void MetadataStorageFromPlainRewritableObjectStorageTransaction::createDirectory(const std::string & path)
{
    if (normalizePath(path).empty())
    {
        LOG_TRACE(getLogger("MetadataStorageFromPlainRewritableObjectStorageTransaction"), "Skipping creation of a directory '{}' with an empty normalized path", path);
        return;
    }

    addAffectedPath(path);
    checkNotReservedPath(path, uncommitted_state);
    uncommitted_state.createDirectory(path);

    operations.addOperation(std::make_unique<MetadataStorageFromPlainObjectStorageCreateDirectoryOperation>(
        /*recursive=*/false,
        normalizeDirectoryPath(pathFromString(path)),
        uncommitted_state.getDirectoryRemoteInfo(path)->remote_path,
        commit_snapshot,
        metadata_storage.object_storage,
        metadata_storage.layout,
        metadata_storage.metrics));
}

void MetadataStorageFromPlainRewritableObjectStorageTransaction::createDirectoryRecursive(const std::string & path)
{
    if (normalizePath(path).empty())
    {
        LOG_TRACE(getLogger("MetadataStorageFromPlainRewritableObjectStorageTransaction"), "Skipping creation of a directory '{}' with an empty normalized path", path);
        return;
    }

    addAffectedPath(path);
    checkNotReservedPath(path, uncommitted_state);
    uncommitted_state.createDirectory(path);

    operations.addOperation(std::make_unique<MetadataStorageFromPlainObjectStorageCreateDirectoryOperation>(
        /*recursive=*/true,
        normalizeDirectoryPath(pathFromString(path)),
        uncommitted_state.getDirectoryRemoteInfo(path)->remote_path,
        commit_snapshot,
        metadata_storage.object_storage,
        metadata_storage.layout,
        metadata_storage.metrics));
}

void MetadataStorageFromPlainRewritableObjectStorageTransaction::markFallbackCopyMoved(const std::string & path_from, const std::string & path_to)
{
    /// The copy puts its blob at the default key of the original target, and the move carries it from there at commit.
    /// A rewrite of either path cannot supersede the copy anymore: the move needs it as the source, and the blob that
    /// the move or the copy produces at commit would overwrite the bytes that the caller writes before the commit.
    if (const auto it = fallback_copies.find(path_from); it != fallback_copies.end())
    {
        it->second.moved = true;
        fallback_copies[path_to] = FallbackCopy{.copy = it->second.copy, .moved = true};
    }
    else if (const auto it_to = fallback_copies.find(path_to); it_to != fallback_copies.end())
    {
        it_to->second.moved = true;
    }
}

void MetadataStorageFromPlainRewritableObjectStorageTransaction::moveDirectory(const std::string & path_from, const std::string & path_to)
{
    addAffectedPath(path_from);
    addAffectedPath(path_to);
    checkNotReservedPath(path_to, uncommitted_state);
    uncommitted_state.moveDirectory(path_from, path_to);

    const auto directory_from = pathToGenericString(normalizePath(path_from));
    const auto directory_to = pathToGenericString(normalizePath(path_to));
    std::vector<std::pair<std::string, std::string>> moved_copies;
    for (const auto & [path, _] : fallback_copies)
        if (directory_from.empty() || path.starts_with(directory_from + "/"))
            moved_copies.emplace_back(path, pathToGenericString(pathFromString(directory_to) / pathFromString(path.substr(directory_from.empty() ? 0 : directory_from.size() + 1))));
    for (const auto & [moved_from, moved_to] : moved_copies)
        markFallbackCopyMoved(moved_from, moved_to);

    auto operation = std::make_unique<MetadataStorageFromPlainObjectStorageMoveDirectoryOperation>(
        normalizeDirectoryPath(pathFromString(path_from)),
        normalizeDirectoryPath(pathFromString(path_to)),
        commit_snapshot,
        metadata_storage.object_storage,
        metadata_storage.layout,
        metadata_storage.metrics);
    operation->setUndoFence(undo_fence);
    if (metadata_storage.getPathSharedWithOtherServers(normalizePath(path_from)) || metadata_storage.getPathSharedWithOtherServers(normalizePath(path_to)))
        operation->setConditionalOnStoredState();
    operations.addOperation(std::move(operation));
}

void MetadataStorageFromPlainRewritableObjectStorageTransaction::unlinkFile(const std::string & path, bool if_exists, bool /*should_remove_objects*/)
{
    addAffectedFilePath(path);

    const auto normalized_path = normalizePath(path);
    uncommitted_state.useDirectory(pathToGenericString(normalized_path.parent_path()));

    /// Removing a file whose blob is shared switches the directory to the explicit file list.
    if (const auto blob_key = getBlobKeyIfExists(uncommitted_state.getSnapshot(), normalized_path);
        blob_key && uncommitted_state.getSnapshot().getBlobLinkCount(*blob_key) > 1)
        uncommitted_state.markDirectoryExplicit(pathToGenericString(normalized_path.parent_path()));

    operations.addOperation(std::make_unique<MetadataStorageFromPlainObjectStorageUnlinkMetadataFileOperation>(
        pathFromString(path),
        if_exists,
        commit_snapshot,
        metadata_storage.object_storage,
        metadata_storage.layout,
        metadata_storage.metrics,
        metadata_storage.getTombstoneOwner(normalized_path),
        removed_objects));
}

void MetadataStorageFromPlainRewritableObjectStorageTransaction::removeDirectory(const std::string & path)
{
    addAffectedPath(path);
    if (!normalizePath(path).empty())
        uncommitted_state.removeDirectory(path);

    auto operation = std::make_unique<MetadataStorageFromPlainObjectStorageRemoveDirectoryOperation>(
        normalizeDirectoryPath(pathFromString(path)),
        commit_snapshot,
        metadata_storage.object_storage,
        metadata_storage.layout,
        metadata_storage.metrics);

    /// The object of the directory is not deleted by its key under a path shared with other servers, see the method.
    if (metadata_storage.getPathSharedWithOtherServers(normalizePath(path)))
    {
        auto removal = std::make_unique<MetadataStorageFromPlainObjectStorageRemoveRecursiveOperation>(
            pathFromString(path),
            commit_snapshot,
            metadata_storage.object_storage,
            metadata_storage.layout,
            metadata_storage.metrics,
            metadata_storage.getTombstoneOwner(normalizePath(path)),
            removed_objects);
        removal->setConditionalOnStoredState(undo_fence);
        operation->setRemovalUnderPathSharedWithOtherServers(std::move(removal));
    }

    operations.addOperation(std::move(operation));
}

void MetadataStorageFromPlainRewritableObjectStorageTransaction::removeRecursive(const std::string & path, const ShouldRemoveObjectsPredicate & /*should_remove_objects*/)
{
    addAffectedPath(path);
    if (!normalizePath(path).empty())
        uncommitted_state.removeDirectory(path);

    auto operation = std::make_unique<MetadataStorageFromPlainObjectStorageRemoveRecursiveOperation>(
        pathFromString(path),
        commit_snapshot,
        metadata_storage.object_storage,
        metadata_storage.layout,
        metadata_storage.metrics,
        metadata_storage.getTombstoneOwner(normalizePath(path)),
        removed_objects);
    if (metadata_storage.getPathSharedWithOtherServers(normalizePath(path)))
        operation->setConditionalOnStoredState(undo_fence);
    operations.addOperation(std::move(operation));
}

void MetadataStorageFromPlainRewritableObjectStorageTransaction::expectDirectoryIdentity(const std::string & path, const std::string & identity)
{
    /// Checked when the transaction is committed, under the lock of the path, against the state that the operations
    /// are applied to: neither a refresh nor another transaction can put another directory under the path in between.
    addAffectedPath(path);
    uncommitted_state.expectDirectory(path, identity);
}

void MetadataStorageFromPlainRewritableObjectStorageTransaction::createHardLink(const std::string & path_from, const std::string & path_to)
{
    addAffectedFilePath(path_from);
    addAffectedFilePath(path_to);
    checkNotReservedPath(path_to, uncommitted_state);

    const auto normalized_path_from = normalizePath(path_from);
    const auto normalized_path_to = normalizePath(path_to);
    uncommitted_state.useDirectory(pathToGenericString(normalized_path_from.parent_path()));
    uncommitted_state.useDirectory(pathToGenericString(normalized_path_to.parent_path()));
    materializeVirtualDirectory(normalized_path_to.parent_path());

    /// A real hard link would make the metadata of the target directory unreadable by older servers, so it is opt-in.
    /// And a blob must not be linked from both sides of the border of a directory that other servers write to: the two
    /// files are not written under the same lease, so the server that writes one of them would not know the link of
    /// the other one in time (see `registerPathSharedWithOtherServers`). Inside one such directory the link is real.
    if (!metadata_storage.hard_links_enabled
        || metadata_storage.crossesPathSharedWithOtherServers(normalized_path_from, normalized_path_to))
    {
        /// The copy is a new file with its own blob. In an implicit target directory the blob goes to the default location.
        /// A directory in the explicit form (written while hard links were enabled) may still have a blob at the default
        /// location that is linked from elsewhere after its file there was removed, so the copy gets a fresh random key,
        /// like any new file of such a directory (see `generateObjectKeyForPath`).
        std::string blob_key;
        if (const auto directory_to = uncommitted_state.getDirectoryRemoteInfo(pathToGenericString(normalized_path_to.parent_path()));
            directory_to && directory_to->has_explicit_file_list)
            blob_key = getDefaultBlobKey(directory_to->remote_path, getRandomASCIIString(32));

        /// The following operations of this transaction have to see the copy, like any other created file: otherwise
        /// a rewrite of the target would plan as the creation of a missing file, and the copy would overwrite it at commit.
        uncommitted_state.recordCreatedFile(path_to, blob_key);

        auto copy = std::make_unique<MetadataStorageFromPlainObjectStorageCopyFileOperation>(
            pathFromString(path_from),
            pathFromString(path_to),
            std::move(blob_key),
            commit_snapshot,
            metadata_storage.object_storage,
            metadata_storage.layout,
            metadata_storage.metrics);
        fallback_copies[pathToGenericString(normalized_path_to)] = FallbackCopy{.copy = copy.get()};
        operations.addOperation(std::move(copy));
        return;
    }

    /// The target directory switches to the explicit file list and the blob becomes shared.
    uncommitted_state.recordHardLink(path_from, path_to);

    operations.addOperation(std::make_unique<MetadataStorageFromPlainObjectStorageHardLinkOperation>(
        pathFromString(path_from),
        pathFromString(path_to),
        commit_snapshot,
        metadata_storage.object_storage,
        metadata_storage.layout,
        metadata_storage.metrics));
}

void MetadataStorageFromPlainRewritableObjectStorageTransaction::materializeVirtualDirectory(const NormalizedPath & directory)
{
    /// A file can be put only into a directory with its own `prefix.path`, not into one that exists only as an ancestor
    /// of other directories.
    const auto directory_string = pathToGenericString(directory);
    if (uncommitted_state.getDirectoryRemoteInfo(directory_string) || !uncommitted_state.getSnapshot().existsDirectory(directory_string))
        return;

    /// The same as for a new file in `generateObjectKeyForPath`.
    uncommitted_state.useMissingDirectory(directory_string);
    createDirectoryRecursive(directory_string);
}

void MetadataStorageFromPlainRewritableObjectStorageTransaction::planFileMove(const NormalizedPath & path_from, const NormalizedPath & path_to)
{
    markFallbackCopyMoved(pathToGenericString(path_from), pathToGenericString(path_to));

    uncommitted_state.useDirectory(pathToGenericString(path_from.parent_path()));
    uncommitted_state.useDirectory(pathToGenericString(path_to.parent_path()));
    materializeVirtualDirectory(path_to.parent_path());

    const auto & snapshot = uncommitted_state.getSnapshot();
    const auto directory_from = snapshot.getDirectoryRemoteInfo(pathToGenericString(path_from.parent_path()));
    const auto directory_to = snapshot.getDirectoryRemoteInfo(pathToGenericString(path_to.parent_path()));
    const auto blob_key_from = getBlobKeyIfExists(snapshot, path_from);
    if (!directory_from || !directory_to || !blob_key_from)
        return;

    const auto blob_key_of_existing_target = getBlobKeyIfExists(snapshot, path_to);
    const bool metadata_only = isMetadataOnlyMove(snapshot, *directory_from, *directory_to, *blob_key_from, blob_key_of_existing_target);

    /// A metadata-only move keeps the blob and changes only the file lists, so across the border of a directory that other
    /// servers write to it would do what a hard link never does there (see `createHardLink`): a source blob with another
    /// link would become linked from both sides of the border, and a replaced target would lose a link on the other side,
    /// decided by the number of links this server counted, which may be stale. Either way the server that writes one side
    /// could later remove a blob that the other side still references. Such a move is refused, before anything is written,
    /// and the move that only transfers the single link of its blob is still allowed.
    if (metadata_only
        && (snapshot.getBlobLinkCount(*blob_key_from) > 1 || blob_key_of_existing_target)
        && metadata_storage.crossesPathSharedWithOtherServers(path_from, path_to))
        throw Exception(
            ErrorCodes::NOT_IMPLEMENTED,
            "Cannot move file '{}' to '{}': the move crosses the border of a path that is written by other servers, "
            "and it would link a blob from both sides of it or remove a link on the other side",
            pathToGenericString(path_from), pathToGenericString(path_to));

    if (metadata_only)
    {
        /// A metadata-only move rewrites the `prefix.path` of both directories, even when only one of them is in the
        /// explicit form or only the source blob is shared, so both directories must be locked: `addAffectedFilePath`
        /// locks the directory of a path only by the state of that path. For a file in the root, this is the lock of the root.
        affected_paths.push_back(pathToGenericString(path_from.parent_path()));
        affected_paths.push_back(pathToGenericString(path_to.parent_path()));

        uncommitted_state.markDirectoryExplicit(pathToGenericString(path_from.parent_path()));
        uncommitted_state.markDirectoryExplicit(pathToGenericString(path_to.parent_path()));
    }

    /// The moved file has to be visible at its new path: a hard link to it makes its blob shared, and then rewriting it
    /// has to pick a new blob instead of clobbering the shared one.
    uncommitted_state.recordMovedFile(pathToGenericString(path_from), pathToGenericString(path_to), /*keeps_blob=*/metadata_only);
}

void MetadataStorageFromPlainRewritableObjectStorageTransaction::moveFile(const std::string & path_from, const std::string & path_to)
{
    addAffectedFilePath(path_from);
    addAffectedFilePath(path_to);
    checkNotReservedPath(path_to, uncommitted_state);
    planFileMove(normalizePath(path_from), normalizePath(path_to));

    operations.addOperation(std::make_unique<MetadataStorageFromPlainObjectStorageMoveFileOperation>(
        /*replaceable=*/false,
        pathFromString(path_from),
        pathFromString(path_to),
        commit_snapshot,
        metadata_storage.object_storage,
        metadata_storage.layout,
        metadata_storage.metrics,
        metadata_storage.getTombstoneOwner(normalizePath(path_from)),
        metadata_storage.getTombstoneOwner(normalizePath(path_to)),
        removed_objects));
}

void MetadataStorageFromPlainRewritableObjectStorageTransaction::replaceFile(const std::string & path_from, const std::string & path_to)
{
    addAffectedFilePath(path_from);
    addAffectedFilePath(path_to);
    checkNotReservedPath(path_to, uncommitted_state);
    planFileMove(normalizePath(path_from), normalizePath(path_to));

    operations.addOperation(std::make_unique<MetadataStorageFromPlainObjectStorageMoveFileOperation>(
        /*replaceable=*/true,
        pathFromString(path_from),
        pathFromString(path_to),
        commit_snapshot,
        metadata_storage.object_storage,
        metadata_storage.layout,
        metadata_storage.metrics,
        metadata_storage.getTombstoneOwner(normalizePath(path_from)),
        metadata_storage.getTombstoneOwner(normalizePath(path_to)),
        removed_objects));
}

ObjectStorageKey MetadataStorageFromPlainRewritableObjectStorageTransaction::generateObjectKeyForPath(const std::string & path)
{
    checkNotReservedPath(path, uncommitted_state);
    const auto normalized_path = normalizePath(path);
    if (normalized_path.filename().empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "File name is empty for path '{}'", path);

    /// The key is going to be used for writing the file, so the transaction depends on the parent directory,
    /// which is protected by the lock on the file path.
    addAffectedFilePath(path);

    /// The new blob replaces the copy that stood in for a hard link in this transaction, so the copy is redundant.
    /// It would also go to the same default key at commit (the target directory keeps the implicit form, where a file
    /// has one key) and overwrite the bytes that the caller writes to the key returned from here before the commit.
    if (const auto it = fallback_copies.find(pathToGenericString(normalized_path)); it != fallback_copies.end())
    {
        if (it->second.moved)
            throw Exception(
                ErrorCodes::NOT_IMPLEMENTED,
                "Cannot write the file '{}': the transaction has moved the copy of a file that stands in for a hard link "
                "(the disk has hard links disabled) to or from this path",
                path);

        it->second.copy->supersede();
        fallback_copies.erase(it);
    }

    const auto parent_path = normalized_path.parent_path();
    const auto parent_info = uncommitted_state.getDirectoryRemoteInfo(pathToGenericString(parent_path));

    if (!parent_info)
    {
        /// Validate during commit that directory will be created on S3.
        uncommitted_state.useMissingDirectory(pathToGenericString(parent_path));

        /// Materialize virtual parent.
        createDirectoryRecursive(pathToGenericString(parent_path));
    }
    else
    {
        /// Validate during commit that directory will not be recreated on S3.
        uncommitted_state.useDirectory(pathToGenericString(parent_path));
    }

    if (const auto directory_remote_info = uncommitted_state.getDirectoryRemoteInfo(pathToGenericString(parent_path)))
    {
        const auto file_name = pathToGenericString(normalized_path.filename());

        /// In a directory with the explicit file list the blob names are random: a new file must not clobber the blob
        /// of a removed file that is still linked from elsewhere. The same applies to rewriting a file whose blob is shared.
        bool use_random_name = directory_remote_info->has_explicit_file_list;
        if (!use_random_name)
            if (const auto it = directory_remote_info->files.find(file_name); it != directory_remote_info->files.end())
                use_random_name = uncommitted_state.getSnapshot().getBlobLinkCount(getBlobKey(*directory_remote_info, file_name, it->second)) > 1;

        auto blob_key = getDefaultBlobKey(directory_remote_info->remote_path, use_random_name ? getRandomASCIIString(32) : file_name);
        auto object_key = ObjectStorageKey::createAsAbsolute(metadata_storage.layout->constructBlobObjectKey(blob_key));
        generated_blob_keys[pathToGenericString(normalized_path)] = std::move(blob_key);
        return object_key;
    }

    throw Exception(ErrorCodes::LOGICAL_ERROR, "Directory '{}' does not exist", parent_path.string());
}

StoredObjects MetadataStorageFromPlainRewritableObjectStorageTransaction::getSubmittedForRemovalBlobs()
{
    return removed_objects;
}

}
