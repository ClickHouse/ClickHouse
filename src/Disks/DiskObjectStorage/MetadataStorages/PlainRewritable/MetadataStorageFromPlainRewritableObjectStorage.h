#pragma once

#include <Disks/DiskObjectStorage/MetadataStorages/PlainRewritable/Metadata/FsMetadata.h>
#include <Disks/DiskObjectStorage/MetadataStorages/PlainRewritable/Metadata/FsSnapshot.h>
#include <Disks/DiskObjectStorage/MetadataStorages/PlainRewritable/Metadata/PlainRewritableSnapshotFile.h>
#include <Disks/DiskObjectStorage/MetadataStorages/PlainRewritable/PlainRewritableLayout.h>
#include <Disks/DiskObjectStorage/MetadataStorages/PlainRewritable/PlainRewritableMetrics.h>
#include <Disks/DiskObjectStorage/MetadataStorages/PlainRewritable/Transactions/PathLocks.h>
#include <Disks/DiskObjectStorage/MetadataStorages/PlainRewritable/Transactions/UncommittedState.h>
#include <Disks/DiskObjectStorage/MetadataStorages/PlainRewritable/UndoWithRetries.h>
#include <Disks/DiskObjectStorage/MetadataStorages/MetadataOperationsHolder.h>
#include <Disks/DiskObjectStorage/MetadataStorages/IMetadataStorage.h>
#include <Disks/DiskObjectStorage/MetadataStorages/NormalizedPath.h>
#include <Disks/DiskObjectStorage/ObjectStorages/StoredObject.h>
#include <Core/BackgroundSchedulePoolTaskHolder.h>
#include <Common/Logger.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>

#include <atomic>
#include <chrono>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>

namespace DB
{

/** Stores data in immutable files, but allows atomic directory renames and hard links, which is suitable for MergeTree tables.
  *
  * The structure in object storage is as follows:
  * - every directory, regardless of its name and depth, is stored in a randomly-named directory at root;
  * - files inside the directory are stored as is;
  * - additionally, there is metadata, which contains mappings from random names to actual, logical paths;
  * - this directory (named `__meta` and located at root) contains subdirectories with the corresponding random name,
  *   each containing a single file, `prefix.path`, with the content as the logical path of the corresponding directory.
  * - when a logical directory is renamed or moved, we don't touch its randomly assigned name,
  *   and simply rewrite the contents of `prefix.path`.
  * - a removal is committed by moving the directory (or a backup copy of the file) under a logical name
  *   starting with `__removed.`, and the objects are deleted afterwards; if the process dies in between,
  *   such objects are deleted on the next initial load, see `PlainRewritableLayout::REMOVED_NAME_PREFIX`.
  *
  * Example. Let's suppose, the logical filesystem structure is:
  * /hello/world/test1.txt
  * /test2.txt
  *
  * The physical structure will be:
  * /__meta/aaealinyzgdzycgcnpgaapdssrjirnnr/prefix.path, contents: /
  * /__meta/gfkoqxvyhaasroiodbeurnftnwieiihy/prefix.path, contents: /hello/world/
  * /__meta/xelohvynszqqinrvcygwzpdwvsklbxkk/prefix.path, contents: /hello/
  * /aaealinyzgdzycgcnpgaapdssrjirnnr/test2.txt
  * /gfkoqxvyhaasroiodbeurnftnwieiihy/test1.txt
  *
  * The `prefix.path` above is in the implicit form: the files of the directory are whatever blobs are stored under its prefix.
  * To support hard links, a directory can be switched to the explicit form, where `prefix.path` also lists the files
  * with the keys of their blobs (see `PrefixPath.h`), so a file can point to a blob under the prefix of another directory:
  *
  * /__meta/gfkoqxvyhaasroiodbeurnftnwieiihy/prefix.path, contents:
  *     /hello/world/
  *     files: 2
  *     link.txt    aaealinyzgdzycgcnpgaapdssrjirnnr/test2.txt    42
  *     test1.txt   gfkoqxvyhaasroiodbeurnftnwieiihy/test1.txt    7
  *
  * The number of links to every blob is maintained in memory (and recalculated on load): a blob is removed together with its last link.
  * New blobs of a directory in the explicit form get random names, so that a new file cannot clobber the blob of a deleted file
  * that is still linked from elsewhere. Directories that never had hard links stay in the implicit form, so the layout of a disk
  * without hard links is unchanged.
  *
  * The explicit form cannot be read by servers older than the version that introduced it, so a disk that has it is not readable
  * after a downgrade. Therefore the creation of hard links can be disabled by the `enable_hard_links` setting of the disk
  * (on by default); with hard links disabled, `createHardLink` copies the blob, as it did before, and no directory ever
  * switches to the explicit form. The explicit form is always *read*, so a disk written with hard links enabled stays usable
  * after they are disabled again.
  *
  * Additionally, `/__meta/snapshot.bin` may contain a compact copy of the whole state (see `PlainRewritableSnapshotFile.h`),
  * which is written by the disk that owns the data and allows read-only disks to load the state in a single request instead
  * of listing the metadata directory and reading every `prefix.path`.
  *
  * Several servers may write to the same storage if they coordinate the writes among themselves (a `MergeTree` table with
  * `leader_election` does). What a server keeps only in its memory is not coordinated by that, so such a table declares its
  * directory with `registerPathSharedWithOtherServers`, and then:
  *
  * - A hard link between two files under that directory is a hard link. The links are stored in the `prefix.path` objects,
  *   and only the server that writes under the directory (the one with the lease) adds and removes them, so that server
  *   knows the number of links to every blob under the directory: it has loaded the storage in full when it took over the
  *   writes, and every change since then is its own. The other servers count the links from their own listings, which
  *   may be older, but they remove nothing under the directory.
  *
  * - A hard link that crosses the border of that directory (from or to a file outside of it, also inside another declared
  *   directory) is made as a copy, as with `enable_hard_links` disabled. The file on the other side is not written under
  *   the same lease: the server that writes it finds a link made by this server only when it loads the storage again,
  *   and until then it would remove the blob with what it believes is its last link. So no blob is linked from both
  *   sides of the border, and a server needs the exact number of links only for the directories it writes itself.
  *
  * - What an operation under that directory leaves when it is not finished (see `PlainRewritableLayout::REMOVED_NAME_PREFIX`)
  *   is rolled back or deleted only by the server that writes under the directory, when it loads the storage in full
  *   (`dropCache`, which a table does when it takes over the writes). The marker of such an operation tells the directory
  *   (see `PlainRewritableLayout::makeTombstoneOwner`). A server that starts cannot tell an operation of a server that
  *   died from one that the writer is in the middle of: it would delete the backup that the writer needs to reverse the
  *   operation, or copy the previous content of a file over the new one. So every other load only skips what is under
  *   the name of the marker, as a load that runs next to the operation in the same process does. What a writer that
  *   died has left stays until the next server takes over, which is when it has to be resolved anyway.
  *
  * - A recursive removal under that directory moves the directories under the reserved name without the files whose blobs
  *   stay (the blobs that are linked from outside of the removed subtree), so what is left of the removal lists only the
  *   blobs that the removal deletes (see `MetadataStorageFromPlainObjectStorageRemoveRecursiveOperation`), and the
  *   server that deletes them later does not have to know the links.
  *
  * - The snapshot file is replaced only by a state that is not older than the file: the state of a server that wrote the
  *   file itself, or a state built by a listing of the whole object storage that started after the file was seen. The
  *   write is conditional on the ETag of that file (see `SnapshotBase`), so of two servers that publish at once, one does
  *   not publish and lists the object storage again. Without the condition, a server with a state from an older listing
  *   (e.g. one that has just lost the lease, or is shutting down) would replace a newer snapshot, and the readers would
  *   keep the older state until the next change. Every such file has an identifier of its publication in it (see
  *   `SNAPSHOT_FORMAT_VERSION_WITH_PUBLICATION_ID`), so its ETag is not the ETag of any earlier file, also of one with
  *   the same state: otherwise a server with an older state would pass the condition after the storage has returned
  *   to the state of the file that the server remembers. For the same reason the condition never names a file of
  *   a server that did not know that other servers write to the storage, nor the absence of the file: such a server
  *   writes the same bytes for the same state, and without a condition, so it can put its file back over a newer
  *   one, and it removes the file of an empty disk. A server that finds such a file, or no file, replaces it with
  *   a file without the state before it lists the object storage, and names that file in the condition
  *   (see `replaceSnapshotThatMayComeBack`). The request that replaces such a file, or the absence of the file, has
  *   to name it in its own condition, and that condition can hold again. So this request is sent to the object
  *   storage once and is never repeated with the same content (`WriteSettings::object_storage_write_single_request`):
  *   a copy of it that is applied late would put the replacement back as well.
  *
  *   Every server publishes its own changes, and a server that takes over the writes of another one publishes what it
  *   has listed. What a server picks up from the others by the periodic refresh, it does not publish. So while one
  *   server makes all the changes, it rewrites its own file and never lists the object storage for that.
  *
  *   A server that cannot publish its changes replaces the file with a file without the state (see
  *   `SNAPSHOT_FORMAT_VERSION_WITHOUT_STATE`), so that the readers list the object storage instead of using a state
  *   without these changes, and lists the whole object storage in the background to publish again. When several servers
  *   make changes at the same time, every publication of one of them makes the others do that, so the pauses between
  *   these listings grow, and the readers mostly list the object storage themselves, as without the snapshot file.
  *   A server with the snapshots disabled does only the first half: it never writes the state, and it replaces the file
  *   with a file without the state after its changes. So the setting may differ between the servers.
  *
  *   These servers never remove the file, even when nothing else is left in the storage: a server that saw no file
  *   creates it on the condition that there is still none, and that would be true again after a removal, whatever
  *   was written in between.
  *
  *   The file tells that it was written this way (by the token of its writer in the attributes), so a server that starts
  *   applies these rules from its first load, before a table declares the directory. It publishes what that load has
  *   listed, as a server that takes over the writes does: the file may lack the changes that nobody else is going to
  *   publish, e.g. the ones that this server made right before it was killed. (The access check of a disk that starts
  *   is a change of this server as well, so most of the time the server would publish anyway.)
  *
  *   A server that has not learned yet that other servers write to the storage (it has started when nothing told that,
  *   and its table has not declared the directory yet) writes the file as the only writer of a storage does: without
  *   the condition and without the token, and it removes the file when the storage looks empty to it. Such a file may
  *   replace a newer one, written by a server that follows these rules already. So the storage has a marker,
  *   `/__meta/multiple_writers`: a server writes it before it does anything under these rules, and nobody
  *   removes it. Then:
  *   - a read-only disk does not use a snapshot file without the token while the marker is there, and lists the object
  *     storage instead (it looks at the marker after the file: without the marker, nobody has written a file under
  *     these rules before, so the file has replaced nothing newer). That includes a file with the content that the disk
  *     has already applied: such a server can write the same content once more, over a newer file;
  *   - a server that starts applies these rules from its first load if the marker is there, also when there is
  *     no snapshot file, or the file has no token;
  *   - a server looks at the marker before it removes the file, and again after that. If the marker is there, the server
  *     switches to these rules and writes a file without the state (also in place of a file that it has just removed).
  *     If the marker is still not there after the removal, no server has looked at the file under these rules before
  *     the removal.
  */

struct PlainRewritableSnapshotSettings
{
    /// Whether to write the snapshot file after modifications (if the object storage is writable),
    /// or to load the state from it instead of listing the object storage (if the object storage is read-only).
    bool enabled = true;
    /// Zero means the snapshot is rewritten right after every modification (in the committing thread).
    /// A larger value means it is rewritten in the background not more often than the delay, as long as there were modifications.
    /// The whole state is serialized on every write, so writing it in the committing thread would make the latency of
    /// every commit proportional to the size of the whole disk; that is why it is delayed by default.
    UInt64 write_delay_ms = 1000;
};

class MetadataStorageFromPlainRewritableObjectStorage final : public IMetadataStorage
{
    friend class MetadataStorageFromPlainRewritableObjectStorageTransaction;

    enum class LoadMode
    {
        /// The first load in the constructor.
        Initial,
        /// Periodic `refresh`: pick up the changes made by another server, keeping the unchanged directories.
        Incremental,
        /// `dropCache`: rebuild the state from scratch.
        Full,
    };

    /// Must be called under `load_mutex`.
    /// After the first load and after a load in full of a storage shared with other servers (see
    /// `registerPathSharedWithOtherServers`), what was listed is published; `schedule_snapshot_write` is false if the
    /// caller writes the snapshot itself. What a periodic refresh of such a storage picks up is not published.
    /// With `resolve_unfinished_operations_of_this_writer`, the unfinished operations under the paths that this server
    /// writes are rolled back or reclaimed (see `getOwnersOfThisWriter`): the caller holds all the path locks,
    /// so none of them is an operation of this server in flight.
    void load(LoadMode mode, bool schedule_snapshot_write = true, bool resolve_unfinished_operations_of_this_writer = false);

    struct SnapshotFileContents
    {
        /// The file exists (but `layout` is empty if it could not be read or did not change).
        bool exists = false;
        /// The file has the same ETag as the one applied last time, so it was not read.
        bool unchanged = false;
        std::optional<PlainRewritableRemoteLayout> layout;
        /// The strong ETag of the file (also if it was not read), empty if there is none.
        std::string etag;
    };

    /// Reads the snapshot file if it exists, unless `skip_if_unchanged` and it is the same as the one applied last time,
    /// or it is the same as `superseded_snapshot_etag`, or not `read_contents` (then only `exists` and `etag` are filled).
    /// Must be called under `load_mutex`.
    SnapshotFileContents tryReadSnapshotFile(const LoggerPtr & log, bool skip_if_unchanged, bool read_contents) const;

    struct TombstoneMarkerObject
    {
        std::string removed_name;
        /// See `PlainRewritableLayout::makeTombstoneOwner`. Empty if the operation is not under a path shared with other servers.
        std::string owner;
        std::string marker_path;
        std::string content;
    };

    /// Lists and reads the markers of unfinished operations (see `PlainRewritableLayout::REMOVED_NAME_PREFIX`).
    /// A marker that disappears in the meantime is skipped.
    std::vector<TombstoneMarkerObject> readTombstoneMarkers(const ReadSettings & settings) const;

    struct TargetReadFromBackup
    {
        PlainRewritableLayout::PendingReplace pending_replace;
        std::string backup_key;
        ObjectMetadata backup_metadata;
    };

    /// The targets of the replacements that are not committed yet, which a read-only disk reads from their complete backups.
    /// Sets `has_malformed_markers` if there is a marker whose content is torn (see `PlainRewritableLayout::parseTombstoneMarkerContent`).
    std::vector<TargetReadFromBackup> findTargetsToReadFromBackups(const LoggerPtr & log, bool & has_malformed_markers) const;

    /// Lists the object storage and publishes the result in `fs`. If `base` is provided, directories whose `prefix.path`
    /// has the same ETag as in `base` are taken from it without reading `prefix.path` and listing their files.
    /// A path shared with other servers that this server writes, as the owner of the markers of the operations under
    /// it (see `PlainRewritableLayout::makeTombstoneOwner`).
    struct OwnerOfThisWriter
    {
        /// Null if the path was declared without a writer: then this server is taken as the writer at any time.
        SharedPathWriterPtr writer;
        /// The epoch in which the writer said that this server writes under the path.
        UInt64 epoch = 0;

        /// The server may stop being the writer while a load runs (the listing of a large disk is long), and another
        /// server resolves the same operations then. So the writer is asked again right before every change.
        [[nodiscard]] bool isStillWriter() const { return !writer || writer->isWriterInEpoch(epoch); }
    };
    using OwnersOfThisWriter = UnorderedMapWithMemoryTracking<std::string, OwnerOfThisWriter>;

    /// Returns whether the disk has nothing but the empty root. The initial load of a writable disk also rolls back or
    /// reclaims the unfinished operations (see `PlainRewritableLayout::REMOVED_NAME_PREFIX`), except the ones under a path
    /// shared with other servers: of those, any load of a writable disk resolves the ones whose owner is in
    /// `owners_of_this_writer`, and no other. Must be called under `load_mutex`.
    bool loadRemoteLayout(
        const PlainRewritableRemoteLayout * base,
        bool is_initial_load,
        const OwnersOfThisWriter & owners_of_this_writer,
        const LoggerPtr & log);
    PlainRewritableRemoteLayout getCurrentLayout() const;
    static PlainRewritableRemoteLayout getLayoutOf(const FsSnapshot & tree);

    /// Whether the disk does not write to the object storage: either the object storage is read-only, or the disk is
    /// attached with `read_only` (wrapped with `ReadOnlyDiskWrapper`), which does not make the object storage read-only.
    bool isReadOnlyDisk() const { return read_only_disk || object_storage->isReadOnly(); }

    /// The role of the disk regarding the snapshot file. It is chosen once when the disk is created: the task that writes
    /// the snapshot does not exist for a reader, which must never publish its own state over the one of the writer.
    /// Changing `readonly` of the object storage by `SYSTEM RELOAD CONFIG` does not change it, that requires a restart.
    enum class SnapshotRole : uint8_t
    {
        None,
        /// Snapshots are enabled and the disk is writable.
        Writer,
        /// Snapshots are enabled and the disk is read-only.
        Reader,
    };
    SnapshotRole chooseSnapshotRole() const;
    bool isSnapshotWriter() const { return snapshot_role == SnapshotRole::Writer; }
    bool isSnapshotReader() const { return snapshot_role == SnapshotRole::Reader; }
    /// A writable disk with the snapshots disabled. It never writes the state, but if other servers write to the storage
    /// as well (see `registerPathSharedWithOtherServers`), one of them may: so after its changes this disk replaces the
    /// snapshot file with a file without the state, as a writer that cannot publish its changes does.
    bool onlyInvalidatesSnapshot() const { return snapshot_role == SnapshotRole::None && snapshot_write_task; }
    /// Called after the in-memory state was changed; writes the snapshot right away or schedules the write.
    void onLayoutChanged();
    /// Records that the current state has to be written to the snapshot, and returns its version.
    UInt64 markSnapshotDirty();
    /// Writes the current state to the snapshot file if there were changes (or removes the file if the disk is empty and
    /// no other server writes to the storage). Only one write is performed even if there were several changes, since the
    /// latest state is written.
    /// If `required_generation` is non-zero, nothing is done if a previous write already included the change of this generation.
    /// If the state cannot be published because it is not known to include the current snapshot file (see `SnapshotBase`),
    /// it is left for the background task, which lists the object storage first; the task itself (`is_snapshot_task`),
    /// when it could not do that, replaces the file with a file without the state.
    void writeSnapshotIfDirty(UInt64 required_generation = 0, bool is_snapshot_task = false);
    /// Replaces the snapshot file with a file without the state, unless that was done after the latest change.
    /// The write is conditional on the file that is there, so that a request that the object storage applies late cannot
    /// put the file back after it was replaced; if that file can come back itself, the request is sent only once.
    /// Must be called under `snapshot_write_mutex`.
    void writeSnapshotWithoutState(const LoggerPtr & log, UInt64 generation);
    /// The attributes of a file without the state: the token of the writer, which differs from the one of a state.
    ObjectAttributes getSnapshotWithoutStateAttributes() const;
    /// Whether the snapshot file with the given ETag has the given content. False if there is no file.
    bool isSnapshotFileWithContent(const std::string & etag, const std::string & content) const;
    void snapshotWriteTask();

    /// What is known about the snapshot file when other servers write to the storage as well
    /// (see `registerPathSharedWithOtherServers`); otherwise this server is the only writer of the file, and nothing
    /// has to be known.
    struct SnapshotBase
    {
        /// The current state includes everything that the snapshot file with the ETag `etag` contains: either this server
        /// wrote that file, or the state was built by a listing of the object storage that started after the file was seen
        /// and took nothing from the memory. A listing that keeps the directories whose `prefix.path` did not change is
        /// not enough: another server may have changed the files of such a directory, and the file may tell that.
        bool known = false;
        /// This server has started to replace the file with the ETag `etag`, and has not seen the file since then. The
        /// request may have failed with the file as it was, or after the object storage applied it, so the file is
        /// looked at again before anything else is done with it (see `confirmSnapshotBase`).
        bool write_not_confirmed = false;
        /// Empty if there was no snapshot file.
        std::string etag;
    };

    /// Whether the storage has the marker of a storage shared with other servers (see the comment on the class).
    [[nodiscard]] bool hasMarkerOfStorageSharedWithOtherServers() const;
    /// Writes the marker unless it is there. A server does it before it writes anything under the rules of such a storage.
    void ensureMarkerOfStorageSharedWithOtherServers();
    /// The marker is never removed, so once it is found, it is not looked for again.
    mutable std::atomic<bool> marker_of_storage_shared_with_other_servers_found = false;

    /// Looks at the snapshot file before a listing of the object storage. Also tells if the file was written under
    /// the rules of a storage shared with other servers.
    SnapshotBase observeSnapshotBase(bool & written_for_storage_shared_with_other_servers) const;
    /// Looks at the snapshot file after this server tried to replace the file of the given base. The base is known if
    /// the file is what this server wrote, or if it is still the file of the given base.
    SnapshotBase confirmSnapshotBase(const SnapshotBase & base_before_write) const;
    /// Makes the base of a listing a file that never comes back after it is replaced. `observed` is a file without
    /// the token of its writer, or no file (see the comment on the class): it is replaced with a file without the state,
    /// on the condition that it is still there, by a request that is sent once, and the result is the base with the ETag
    /// of the new file. If another
    /// server has put a file with a token there meanwhile, that file is the base. The base is not known if neither
    /// could be done.
    SnapshotBase replaceSnapshotThatMayComeBack(SnapshotBase observed, const LoggerPtr & log) const;
    /// Lists the whole object storage again if nothing is in flight, so that the state includes the current snapshot
    /// file. Returns false if it has to be retried.
    bool tryReloadToPublishSnapshot();
    bool isSnapshotDirty() const { return snapshot_written_generation < snapshot_dirty_generation.load(); }

    /// The innermost of the paths declared with `registerPathSharedWithOtherServers` that contains `path`, if any.
    std::optional<std::string> getPathSharedWithOtherServers(const NormalizedPath & path) const;
    /// The owner of the marker of an operation on `path` (see `PlainRewritableLayout::makeTombstoneOwner`): tells the
    /// path shared with other servers that contains `path`, and is empty if there is none.
    std::string getTombstoneOwner(const NormalizedPath & path) const;
    /// The owners of the markers under the paths that this server writes now: the declared paths whose writer says so
    /// (see `ISharedPathWriter`), and the ones declared without a writer.
    OwnersOfThisWriter getOwnersOfThisWriter() const;
    /// Whether one of the two paths is under a path declared with `registerPathSharedWithOtherServers` and the other
    /// one is not under the same declared path.
    bool crossesPathSharedWithOtherServers(const NormalizedPath & path_from, const NormalizedPath & path_to) const;
    /// Adds to `fence` the writers of the paths declared with `registerPathSharedWithOtherServers` that contain the
    /// given normalized paths, each of them once.
    void addWritersOfSharedPaths(const std::vector<std::string> & paths, UndoFence & fence) const;

public:
    MetadataStorageFromPlainRewritableObjectStorage(
        ObjectStoragePtr object_storage_,
        std::string storage_path_prefix_,
        bool hard_links_enabled_,
        PlainRewritableSnapshotSettings snapshot_settings_ = {},
        bool read_only_disk_ = false);

    MetadataStorageType getType() const override { return MetadataStorageType::PlainRewritable; }
    const std::string & getPath() const override { return storage_path_full; }
    uint32_t getHardlinkCount(const std::string & path) const override;
    bool supportsStat() const override { return false; }
    bool isReadOnly() const override { return false; }
    bool isRemote() const override { return object_storage->isRemote(); }
    bool areBlobPathsRandom() const override { return false; }
    bool isPlain() const override { return true; }
    bool isWriteOnce() const override { return false; }
    /// Blobs are removed right in the transaction, and there is nothing to replicate.
    bool hasDeadBlobsQueue() const override { return false; }
    bool hasMissingBlobsQueue() const override { return false; }
    /// For the storage as a whole: a hard link that crosses the border of a path declared with
    /// `registerPathSharedWithOtherServers` is a copy even when this is true.
    bool supportsHardLinks() const override { return hard_links_enabled; }
    void registerPathSharedWithOtherServers(const std::string & path, SharedPathWriterPtr writer) override;
    std::optional<std::chrono::steady_clock::time_point> getListedStateTime() const override;

    MetadataTransactionPtr createTransaction() override;

    /// Will reload in-memory structure from scratch.
    void dropCache() override;
    void refresh(UInt64 not_sooner_than_milliseconds) override;
    void shutdown() override;

    bool existsFile(const std::string & path) const override;
    bool existsDirectory(const std::string & path) const override;
    bool existsFileOrDirectory(const std::string & path) const override;

    uint64_t getFileSize(const std::string & path) const override;
    std::optional<uint64_t> getFileSizeIfExists(const std::string & path) const override;

    std::vector<std::string> listDirectory(const std::string & path) const override;
    DirectoryIteratorPtr iterateDirectory(const std::string & path) const override;

    StoredObjects getStorageObjects(const std::string & path) const override;
    std::optional<StoredObjects> getStorageObjectsIfExist(const std::string & path) const override;

    /// The key prefix of the directory in the object storage (see the comment on the class).
    [[nodiscard]] std::optional<std::string> getDirectoryIdentity(const std::string & path) const override;

    Poco::Timestamp getLastModified(const std::string & path) const override;
    std::optional<Poco::Timestamp> getLastModifiedIfExists(const std::string & path) const override;

private:
    const std::shared_ptr<IObjectStorage> object_storage;
    const std::shared_ptr<PlainRewritableMetrics> metrics;
    const std::string storage_path_prefix;
    const std::string storage_path_full;
    /// Real hard links require the explicit form of `prefix.path`, which older servers cannot read,
    /// so they can be disabled by the `enable_hard_links` setting of the disk. See the comment above.
    /// The setting is startup-only (`applyNewSettings` is not overridden): `DiskObjectStorage::applyNewSettings` passes the
    /// config prefix of the outer disk, which is not the prefix of this one when the disk is wrapped with a cache, so a reload
    /// would read the setting from the wrong place. Changing it requires a restart, as a downgrade does anyway.
    const bool hard_links_enabled;
    const PlainRewritableSnapshotSettings snapshot_settings;
    /// The disk is attached with `read_only`, see `isReadOnlyDisk`.
    const bool read_only_disk;
    const SnapshotRole snapshot_role;

    /// Transactions hold the locks for the paths they modify while they talk to the object storage and publish the result;
    /// full reloads of the metadata hold the lock for the root. Transactions on unrelated paths run concurrently.
    PathLocks path_locks;
    FsMetadata fs;
    std::shared_ptr<PlainRewritableLayout> layout;

    std::mutex load_mutex;
    /// The remote paths of the directories of the targets of the pending replacements seen by the last completed load.
    /// Protected by `load_mutex`.
    std::unordered_set<std::string> remote_directories_of_pending_replaces;
    /// The ETag of the snapshot file applied by the last load of a reader, empty if the state was not loaded from it.
    /// Protected by `load_mutex`.
    std::string applied_snapshot_etag;
    /// Some files of the state loaded from the snapshot file are read from the backups of pending replacements.
    /// Protected by `load_mutex`.
    bool applied_snapshot_had_pending_replaces = false;
    /// The current state was loaded from the snapshot file (even if its ETag is not usable and `applied_snapshot_etag` is
    /// empty), so it cannot be a base of an incremental listing. Protected by `load_mutex`.
    bool state_loaded_from_snapshot = false;
    /// The ETag of the snapshot file that existed when a reader loaded the state by listing the object storage instead
    /// (e.g. the file could not be read), empty if there is none. That state is at least as fresh as the file, so the file
    /// is not applied until it changes. Protected by `load_mutex`.
    std::string superseded_snapshot_etag;
    AtomicStopwatch previous_refresh;

    /// See `getListedStateTime`. The default value means that the current state was not built by listing the object storage:
    /// there was no load yet, or the state was read from the snapshot file.
    std::atomic<std::chrono::steady_clock::time_point> listed_state_time{std::chrono::steady_clock::time_point{}};

    /// See `registerPathSharedWithOtherServers`. The paths are normalized, and are never removed.
    struct SharedPath
    {
        std::string path;
        /// Can be null.
        SharedPathWriterPtr writer;
    };
    mutable std::mutex shared_paths_mutex;
    VectorWithMemoryTracking<SharedPath> shared_paths;
    /// The innermost of the declared paths that contains the given normalized path, if any. Under `shared_paths_mutex`.
    [[nodiscard]] const SharedPath * findInnermostSharedPath(const std::string & normalized_path) const;
    /// Whether other servers write to the storage: there are such paths, or this server has found the marker of such
    /// a storage or a snapshot file written by a server that had such paths. Set under `snapshot_write_mutex`, so that
    /// a snapshot write in progress finishes before the first conditional one starts.
    std::atomic<bool> shared_with_other_servers = false;

    /// The version of `fs` after the latest change that has to be written to the snapshot.
    std::atomic<UInt64> snapshot_dirty_generation = 0;
    /// Serializes the snapshot writes. A load of a storage shared with other servers holds it from the moment it looks
    /// at the snapshot file until it records the base, so it is taken after `load_mutex` and the path locks.
    std::mutex snapshot_write_mutex;
    /// Protected by `snapshot_write_mutex`.
    SnapshotBase snapshot_base;
    /// Whether the last listing of the object storage has skipped a directory because of a removal that is not committed,
    /// or has left alone a replacement of a file that is not committed, whose target it may lack (see `loadRemoteLayout`).
    /// Set under `load_mutex`; the tasks of the listing set it, so it is atomic.
    std::atomic<bool> last_listing_skipped_pending_removal = false;
    /// The state lacks a directory of a storage shared with other servers because of such a removal. If the removal is
    /// rolled back, the directory is where it was, and neither the snapshot file nor the state of the server that rolled
    /// it back changes, so nobody would publish it again. Such a state is not published: the object storage is listed
    /// again first, and while the removal is there, the file is written without the state, so the readers list the
    /// object storage and see the directory under its path. The same for the target of a replacement that is not
    /// committed. Protected by `snapshot_write_mutex`.
    bool state_lacks_directories_of_pending_removals = false;
    /// The version of `fs` that this server could not publish, so it replaced the snapshot file with a file without
    /// the state. Every state that is published after that includes the changes up to this version: it is built by
    /// a listing that starts after that file is seen. Protected by `snapshot_write_mutex`.
    UInt64 snapshot_without_state_generation = 0;
    /// See `snapshotWriteTask`, which is the only one to use them.
    std::chrono::steady_clock::time_point snapshot_relist_finished{};
    std::chrono::steady_clock::duration snapshot_relist_pause{};
    /// Identifies the snapshot files written by this object: it is stored in the attributes of the file.
    const std::string snapshot_writer_token;
    /// The number of the snapshot files with the state that this object has started to write to a storage shared with
    /// other servers. With the token, it is the identifier of a publication. Protected by `snapshot_write_mutex`.
    UInt64 snapshot_publication_number = 0;
    /// The version of `fs` in the last successfully written snapshot. The snapshot is dirty while it is less than
    /// `snapshot_dirty_generation`. Modified under `snapshot_write_mutex`.
    std::atomic<UInt64> snapshot_written_generation = 0;
    /// Must be the last member: it is deactivated first in the destructor, and the task uses the other members.
    BackgroundSchedulePoolTaskHolder snapshot_write_task;
};

class MetadataStorageFromPlainObjectStorageCopyFileOperation;

class MetadataStorageFromPlainRewritableObjectStorageTransaction : public IMetadataTransaction
{
protected:
    MetadataStorageFromPlainRewritableObjectStorage & metadata_storage;

    std::shared_ptr<FsSnapshot> commit_snapshot;
    UncommittedState uncommitted_state;
    MetadataOperationsHolder operations;
    StoredObjects removed_objects;
    /// Blob keys chosen by `generateObjectKeyForPath`, by normalized file path, for the files this transaction is going to create.
    std::unordered_map<std::string, std::string> generated_blob_keys;
    /// The copies that stand in for hard links while hard links are disabled, by the normalized path of the target.
    /// A rewrite of the target in the same transaction supersedes its copy. Once the target is moved or replaced, both the
    /// old and the new path are marked as `moved`, and a rewrite of them is refused.
    struct FallbackCopy
    {
        MetadataStorageFromPlainObjectStorageCopyFileOperation * copy = nullptr;
        bool moved = false;
    };
    std::unordered_map<std::string, FallbackCopy> fallback_copies;

    void planFileMove(const NormalizedPath & path_from, const NormalizedPath & path_to);
    void materializeVirtualDirectory(const NormalizedPath & directory);
    void markFallbackCopyMoved(const std::string & path_from, const std::string & path_to);

    /// Normalized paths of the files and directories the operations modify; locked for the duration of the commit.
    std::vector<std::string> affected_paths;

    /// Decides whether a commit that failed may still reverse what it changed (see `ISharedPathWriter`).
    UndoFence undo_fence;

    void addAffectedPath(const std::string & path);
    /// The same for a file, and also for its directory if the operation may rewrite the `prefix.path` of the directory.
    void addAffectedFilePath(const std::string & path);

public:
    explicit MetadataStorageFromPlainRewritableObjectStorageTransaction(MetadataStorageFromPlainRewritableObjectStorage & metadata_storage_);

    void setLastModified(const String &, const Poco::Timestamp &) override { /* Noop */ }
    void setReadOnly(const std::string & /*path*/) override { /* Noop */ }

    void commit(const TransactionCommitOptionsVariant & options) override;
    TransactionCommitOutcomeVariant tryCommit(const TransactionCommitOptionsVariant & options) override;

    void createMetadataFile(const std::string & /* path */, const StoredObjects & /* objects */) override;
    void createDirectory(const std::string & path) override;
    void createDirectoryRecursive(const std::string & path) override;
    void moveDirectory(const std::string & path_from, const std::string & path_to) override;

    void unlinkFile(const std::string & path, bool if_exists, bool should_remove_objects) override;
    void removeDirectory(const std::string & path) override;
    void removeRecursive(const std::string & path, const ShouldRemoveObjectsPredicate & should_remove_objects) override;
    void expectDirectoryIdentity(const std::string & path, const std::string & identity) override;

    void createHardLink(const std::string & path_from, const std::string & path_to) override;
    void moveFile(const std::string & path_from, const std::string & path_to) override;
    void replaceFile(const std::string & path_from, const std::string & path_to) override;

    ObjectStorageKey generateObjectKeyForPath(const std::string & path) override;
    StoredObjects getSubmittedForRemovalBlobs() override;
    [[nodiscard]] bool hasAbandonedRollback() const override { return undo_fence.hasRefused(); }
};

}
