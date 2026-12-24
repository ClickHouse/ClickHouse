#pragma once

#include <string>
#include <string_view>
#include <optional>

namespace DB
{

class PlainRewritableLayout
{
public:
    constexpr static std::string PREFIX_PATH_FILE_NAME = "prefix.path";
    constexpr static std::string METADATA_DIRECTORY_TOKEN = "__meta";
    constexpr static std::string ROOT_DIRECTORY_TOKEN = "__root";
    /// A compact serialized copy of the whole in-memory state, see `PlainRewritableSnapshotFile.h`.
    constexpr static std::string SNAPSHOT_FILE_NAME = "snapshot.bin";
    /// An object under `__meta` that tells that several servers have written to the storage (see the comment on
    /// `MetadataStorageFromPlainRewritableObjectStorage`). It is written before the first of them writes under the
    /// rules of such a storage, and it is never removed.
    constexpr static std::string SHARED_WITH_OTHER_SERVERS_MARKER_FILE_NAME = "multiple_writers";
    /// Holds the markers of the removals that have been committed but not finished, see `REMOVED_NAME_PREFIX`.
    /// It lives under `__meta`, where a name of this shape can never be the remote path of a directory,
    /// and the objects in it are ignored by `parseDirectoryObjectKey`.
    constexpr static std::string TOMBSTONE_DIRECTORY_TOKEN = "__tombstone";

    /// A local name of the shape of `generateRemovedName` (of a top-level directory, or of a file in the root
    /// directory) belongs to a removal that has been committed but not finished yet:
    /// - `RemoveRecursive` moves the subtree being removed under such a name (by rewriting `prefix.path`
    ///   of every directory in it), commits, and only then deletes the objects;
    /// - file operations keep a backup copy of a file they remove or overwrite under such a name in `__root`,
    ///   to be able to undo, and delete it after the commit.
    /// If the process dies in between, these objects are garbage: they are skipped when the metadata is loaded,
    /// and deleted during the initial load. Such names are reserved: an attempt to create them is rejected.
    ///
    /// The shape of the name alone never means anything: a name of this shape could have been created as
    /// ordinary data by an older version, which reserved nothing, so treating it as garbage would delete or
    /// hide the data of such a disk after an upgrade. What makes a name garbage is an explicit marker object
    /// (`constructTombstoneMarkerKey`), written before the removal is committed and deleted after its objects
    /// are gone. Only a name that has one is skipped on load and reclaimed; everything else is ordinary data.
    constexpr static std::string REMOVED_NAME_PREFIX = "__removed.";
    constexpr static size_t REMOVED_NAME_RANDOM_PART_SIZE = 16;

    /// `RemoveRecursive` moves a subtree by rewriting `prefix.path` of its directories one at a time, so a process
    /// that dies in the middle leaves only a part of the subtree under the removed name. Such a removal was never
    /// committed and has to be rolled back rather than reclaimed. So the marker is first written as pending, with
    /// the original path of the subtree, and rewritten as committed only once every directory has been moved.
    /// A pending marker never causes anything to be deleted: the directories under its name are moved back.
    /// The content of any other marker is the removed name itself, and such a marker is committed.
    constexpr static std::string PENDING_TOMBSTONE_PREFIX = "pending\n";

    /// `MoveFile` with replacement copies the target it overwrites to a backup under a removed name in `__root`, then
    /// deletes the target and copies the source over it. Until the source is in place, the target key is either
    /// missing or holds content of a move that is not committed, and the backup is the only copy of the target. So the
    /// marker of the backup is first written as a pending replacement, with the key of the target and the size of the
    /// backup, and rewritten as committed only once the source is in place. A pending replacement is rolled back during
    /// the initial load: a complete backup is copied back over the target before the backup is reclaimed.
    constexpr static std::string PENDING_REPLACE_TOMBSTONE_PREFIX = "pending replace\n";

    /// The marker of an operation under a path that several servers write to (see
    /// `IMetadataStorage::registerPathSharedWithOtherServers`) is stored one level deeper, under the name of its owner:
    /// a token of that path (`makeTombstoneOwner`). Such an operation may be running in another server right now, and
    /// a server cannot tell that from an operation of a process that died. So only the server that is the writer
    /// under that path rolls the operation back or reclaims its leftovers, when it takes over the writes; every other
    /// load only skips the objects under the removed name, as a load that runs next to the operation does. The owner
    /// is in the key, and not in the content, so that it is there with the first byte of the marker, and so that a
    /// marker without an owner is exactly what it was before.
    constexpr static std::string TOMBSTONE_OWNER_PREFIX = "owner.";
    static std::string makeTombstoneOwner(std::string_view path_shared_with_other_servers);
    static bool isTombstoneOwner(std::string_view name);

    struct PendingReplace
    {
        /// The target is `constructFileObjectKey(directory_remote_path, file_name)`.
        std::string directory_remote_path;
        std::string file_name;
        /// The size of the target, to tell a complete backup from one the process died in the middle of writing.
        size_t size = 0;
    };

    static std::string generateRemovedName();
    static bool isRemovedName(std::string_view name);
    /// Whether the first component of a local path (as stored in `prefix.path`) is a removed name.
    static bool isRemovedLocalPath(const std::string & local_path);
    /// The first component of a local path (as stored in `prefix.path`), if it is a removed name.
    static std::optional<std::string> getRemovedNameOfLocalPath(const std::string & local_path);
    /// The local path the directory with `local_path` under the removed name had before a pending removal moved it.
    static std::string restoreLocalPathOfPendingRemoval(const std::string & local_path, const std::string & original_local_path);

    struct TombstoneMarker
    {
        enum class Kind
        {
            Committed,
            PendingRemoval,
            PendingReplace,
            /// Not one of the contents that are written, see `parseTombstoneMarkerContent`.
            Malformed,
        };

        Kind kind = Kind::Malformed;
        /// The original path of the subtree, for `PendingRemoval`.
        std::string pending_original_path;
        /// For `PendingReplace`.
        PendingReplace pending_replace;
    };

    /// The content of a committed marker is the removed name itself.
    static std::string makeCommittedTombstoneContent(const std::string & removed_name);
    static std::string makePendingTombstoneContent(const std::string & original_local_path);
    static std::string makePendingReplaceTombstoneContent(const PendingReplace & pending_replace);
    /// A marker is rewritten in place, and on the local object storage a process that dies in the middle of it leaves
    /// the content torn: empty, or a prefix of the one being written. A torn content must never be taken for another
    /// valid one: a truncated original path of a pending removal would restore the subtree under a wrong path, and a
    /// torn pending marker taken for a committed one would reclaim a subtree whose removal was never committed. So every
    /// content is complete only with its last byte (the pending ones end with a line feed, and the committed one must
    /// be exactly the removed name), and anything else is `Malformed`.
    static TombstoneMarker parseTombstoneMarkerContent(std::string_view content, std::string_view removed_name);

    explicit PlainRewritableLayout(const std::string & object_storage_common_key_prefix_);

    [[nodiscard]] std::string constructMetadataDirectoryKey() const;
    [[nodiscard]] std::string constructSnapshotObjectKey() const;
    [[nodiscard]] std::string constructSharedWithOtherServersMarkerKey() const;
    [[nodiscard]] std::string constructRootFilesDirectoryKey() const;
    [[nodiscard]] std::string constructFilesDirectoryKey(const std::string & directory_remote_path) const;
    [[nodiscard]] std::string constructFileObjectKey(const std::string & directory_remote_path, const std::string & file_name) const;
    /// Object key of a blob given its key relative to the common key prefix (see `FileRemoteInfo::blob_key`).
    [[nodiscard]] std::string constructBlobObjectKey(const std::string & blob_key) const;
    [[nodiscard]] std::string constructDirectoryObjectKey(const std::string & directory_remote_path) const;
    [[nodiscard]] std::string constructTombstoneDirectoryKey() const;
    /// `owner` is empty for an operation that is not under a path shared with other servers.
    [[nodiscard]] std::string constructTombstoneMarkerKey(const std::string & removed_name, const std::string & owner = {}) const;

    [[nodiscard]] std::optional<std::pair<std::string, std::string>> parseFileObjectKey(const std::string & key) const;
    [[nodiscard]] std::optional<std::string> parseDirectoryObjectKey(const std::string & key) const;
    struct TombstoneMarkerKey
    {
        std::string removed_name;
        /// Empty if the marker has no owner.
        std::string owner;
    };
    [[nodiscard]] std::optional<TombstoneMarkerKey> parseTombstoneMarkerKey(const std::string & key) const;

private:
    const std::string object_storage_common_key_prefix;
};

}
