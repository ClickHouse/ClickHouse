#pragma once

#include <chrono>
#include <functional>
#include <memory>
#include <optional>
#include <vector>
#include <unordered_map>
#include <Poco/Timestamp.h>
#include <IO/ReadSettings.h>
#include <IO/WriteSettings.h>
#include <IO/ReadBufferFromFileBase.h>
#include <IO/WriteBufferFromFileBase.h>
#include <Disks/DirectoryIterator.h>
#include <Disks/WriteMode.h>
#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>
#include <Disks/DiskObjectStorage/ObjectStorages/StoredObject.h>
#include <Disks/DiskObjectStorage/Replication/ClusterConfiguration.h>
#include <Disks/DiskObjectStorage/Replication/Location.h>
#include <Disks/DiskObjectStorage/MetadataStorages/ISharedPathWriter.h>
#include <Disks/DiskCommitTransactionOptions.h>
#include <Disks/DiskType.h>
#include <Common/ErrorCodes.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int NOT_IMPLEMENTED;
}

/// Identifies a batch of blobs in the removal queue.
using BatchId = std::string;

/// Tries to provide some "transactions" interface, which allow
/// to execute (commit) operations simultaneously. We don't provide
/// any snapshot isolation here, so no read operations in transactions
/// interface. This transaction is more like "batch operation" than real "transaction".
///
/// But for better usability we can get MetadataStorage interface and use some read methods.
class IMetadataTransaction : private boost::noncopyable
{
public:
    virtual void commit(const TransactionCommitOptionsVariant & options) = 0;
    virtual TransactionCommitOutcomeVariant tryCommit(const TransactionCommitOptionsVariant & options) = 0;

    /// Request that every metadata file this transaction writes is fsync'ed once written.
    /// Default is a no-op for metadata not backed by a syncable local file.
    virtual void setSyncMetadata(bool /* sync */) {}

    /// General purpose methods

    /// Write metadata string to file
    virtual void writeStringToFile(const std::string & /* path */, const std::string & /* data */)
    {
        throwNotImplemented();
    }

    /// Writes the data inline with the metadata
    virtual void writeInlineDataToFile(const std::string & /* path */, const std::string & /* data */)
    {
        throwNotImplemented();
    }

    virtual void setLastModified(const std::string & /* path */, const Poco::Timestamp & /* timestamp */)
    {
        throwNotImplemented();
    }

    virtual void setReadOnly(const std::string & /* path */)
    {
        throwNotImplemented();
    }

    virtual void unlinkFile(const std::string & /* path */, bool /* if_exists */, bool /* should_remove_objects */)
    {
        throwNotImplemented();
    }

    virtual void createDirectory(const std::string & /* path */)
    {
        throwNotImplemented();
    }

    virtual void createDirectoryRecursive(const std::string & /* path */)
    {
        throwNotImplemented();
    }

    virtual void removeDirectory(const std::string & /* path */)
    {
        throwNotImplemented();
    }

    using ShouldRemoveObjectsPredicate = std::function<bool(const std::string & relative_path)>;
    virtual void removeRecursive(const std::string & /* path */, const ShouldRemoveObjectsPredicate & /* should_remove_objects */)
    {
        throwNotImplemented();
    }

    /// Makes the commit of the transaction fail, without changing anything, unless the directory `path` is still
    /// the one with this identity (see `IMetadataStorage::getDirectoryIdentity`). It is for an operation on
    /// a directory that is found by its path some time after the path was looked at: on a storage that other
    /// servers write to as well, the path may refer to a directory of another server by then.
    virtual void expectDirectoryIdentity(const std::string & /* path */, const std::string & /* identity */)
    {
        throwNotImplemented();
    }

    virtual void createHardLink(const std::string & /* path_from */, const std::string & /* path_to */)
    {
        throwNotImplemented();
    }

    virtual void moveFile(const std::string & /* path_from */, const std::string & /* path_to */)
    {
        throwNotImplemented();
    }

    virtual void moveDirectory(const std::string & /* path_from */, const std::string & /* path_to */)
    {
        throwNotImplemented();
    }

    virtual void replaceFile(const std::string & /* path_from */, const std::string & /* path_to */)
    {
        throwNotImplemented();
    }

    /// Metadata related methods

    /// Generate blob name for passed absolute local path.
    /// Path can be generated either independently or based on `path`.
    virtual ObjectStorageKey generateObjectKeyForPath(const std::string & path) = 0;
    virtual void recordBlobsReplication(const StoredObject & /*blob*/, const Locations & missing_locations)
    {
        if (!missing_locations.empty())
            throwNotImplemented();
    }
    virtual StoredObjects getSubmittedForRemovalBlobs() = 0;

    /// Whether `commit` failed and did not reverse what it had changed under a path shared with other servers,
    /// because another server may rely on it by now (see `ISharedPathWriter`). What is left in the storage may refer
    /// to the blobs that were written for the transaction, so the caller must not remove these blobs either.
    [[nodiscard]] virtual bool hasAbandonedRollback() const { return false; }

    /// Create metadata file on paths with content consisting of objects
    virtual void createMetadataFile(const std::string & path, const StoredObjects & objects) = 0;

    /// Add to new blob to metadata file (way to implement appends).
    virtual void addBlobToMetadata(const std::string & /* path */, const StoredObject & /* object */)
    {
        throwNotImplemented();
    }

    virtual void truncateFile(const std::string & /* path */, size_t /* size */)
    {
        throwNotImplemented();
    }

    /// Increment the reference count of a data blob shared between metadata files.
    virtual void incrementBlobRefCount(const std::string & /* blob */)
    {
        throwNotImplemented();
    }

    /// Decrement the reference count of a data blob; at zero the blob becomes eligible for removal.
    virtual void decrementBlobRefCount(const std::string & /* blob */)
    {
        throwNotImplemented();
    }

    /// Register a data blob for background removal, atomically with the commit.
    virtual void submitBlobForRemoval(const std::string & /* remote_path */)
    {
        throwNotImplemented();
    }

    virtual ~IMetadataTransaction() = default;

protected:
    [[noreturn]] static void throwNotImplemented()
    {
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Operation is not implemented");
    }
};

using MetadataTransactionPtr = std::shared_ptr<IMetadataTransaction>;

/// Metadata storage for remote disks like DiskObjectStorage.
/// Support some subset of Disk operations, allow to read/write only
/// small amounts of data (strings).
class IMetadataStorage : private boost::noncopyable
{
public:
    virtual MetadataTransactionPtr createTransaction() = 0;

    /// Get metadata root path.
    [[nodiscard]] virtual const std::string & getPath() const = 0;

    [[nodiscard]] virtual MetadataStorageType getType() const = 0;

    /// fsync the already-committed metadata file for `path`. Throws if it does not exist: callers
    /// reach this only after the metadata was written. Default no-op where there is no local file.
    virtual void syncMetadataFile(const std::string & /* path */) {}

    [[nodiscard]] virtual std::string getZooKeeperName() const { return ""; }
    [[nodiscard]] virtual std::string getZooKeeperPath() const { return ""; }

    /// Returns true if empty file can be created without any blobs in the corresponding object storage.
    /// E.g. metadata storage can store the empty list of blobs corresponding to a file without actually storing any blobs.
    /// But if the metadata storage just relies on for example local FS to store data under logical path, then a file has to be created even if it's empty.
    [[nodiscard]] virtual bool supportsEmptyFilesWithoutBlobs() const { return false; }

    /// Whether small file content can be stored inside the metadata itself, with no backing blob
    /// (see `WriteSettings::inline_file_max_bytes`).
    [[nodiscard]] virtual bool supportsInlineData() const { return false; }

    /// Returns true if underlying blob ids generator uses random.
    [[nodiscard]] virtual bool areBlobPathsRandom() const = 0;

    /// Whether a cache keyed by the object path may hold a file's data. An object named after the
    /// path and rewritten in place would be read back as its previous content, since nothing
    /// invalidates it. Read-only metadata rewrites nothing, so its paths need not be random.
    [[nodiscard]] bool mayCacheByObjectPath() const { return areBlobPathsRandom() || isReadOnly(); }

    /// ==== General purpose methods. Define properties of object storage file based on metadata files ====

    [[nodiscard]] virtual bool existsFile(const std::string & path) const = 0;
    [[nodiscard]] virtual bool existsDirectory(const std::string & path) const = 0;
    [[nodiscard]] virtual bool existsFileOrDirectory(const std::string & path) const = 0;

    [[nodiscard]] virtual uint64_t getFileSize(const std::string & path) const = 0;

    [[nodiscard]] virtual std::optional<uint64_t> getFileSizeIfExists(const std::string & path) const
    {
        if (existsFile(path))
            return getFileSize(path);
        return std::nullopt;
    }

    [[nodiscard]] virtual Poco::Timestamp getLastModified(const std::string & path) const = 0;

    [[nodiscard]] virtual std::optional<Poco::Timestamp> getLastModifiedIfExists(const std::string & path) const
    {
        if (existsFileOrDirectory(path))
            return getLastModified(path);
        return std::nullopt;
    }

    [[nodiscard]] virtual time_t getLastChanged(const std::string & /* path */) const
    {
        throwNotImplemented();
    }

    [[nodiscard]] virtual bool supportsStat() const = 0;
    [[nodiscard]] virtual struct stat stat(const String & /* path */) const
    {
        throwNotImplemented();
    }

    [[nodiscard]] virtual std::vector<std::string> listDirectory(const std::string & path) const = 0;

    [[nodiscard]] virtual DirectoryIteratorPtr iterateDirectory(const std::string & path) const = 0;

    [[nodiscard]] virtual bool isDirectoryEmpty(const std::string & path) const
    {
        return !iterateDirectory(path)->isValid();
    }

    [[nodiscard]] virtual uint32_t getHardlinkCount(const std::string & path) const = 0;

    /// Read metadata file to string from path
    [[nodiscard]] virtual std::string readFileToString(const std::string & /* path */) const
    {
        throwNotImplemented();
    }

    /// Read inline data for file to string from path
    [[nodiscard]] virtual std::string readInlineDataToString(const std::string & /* path */) const
    {
        throwNotImplemented();
    }

    virtual void startup() {}
    virtual void shutdown()
    {
        /// This method is overridden for specific metadata implementations in ClickHouse Cloud.
    }

    /// If the state can be changed under the hood and become outdated in memory, perform a reload if necessary,
    /// but don't do it more frequently than the specified parameter.
    /// Note: for performance reasons, it's allowed to assume that only some subset of changes are possible
    /// (those that MergeTree tables can make).
    virtual void refresh(UInt64 /* not_sooner_than_milliseconds */)
    {
        /// The default no-op implementation when the state in memory cannot be out of sync of the actual state.
    }

    /// For a storage whose state in memory is built by listing an object storage that other servers write to
    /// (see `refresh`): a moment of the steady clock of this server that is not later than the start of the listing
    /// the current state was built from. Every directory another server had created, renamed or removed in the object
    /// storage before that moment is in the state; a `refresh` that was skipped or failed does not move it. The files
    /// of a directory that existed before may be older than that: an incremental `refresh` keeps them when the directory
    /// itself was not rewritten. So the time describes the set of directories (e.g. the data parts of a `MergeTree`
    /// table, each of which is a directory of its own), not the files inside them. `std::nullopt` if the state was not
    /// built this way, so nothing is known about its age.
    [[nodiscard]] virtual std::optional<std::chrono::steady_clock::time_point> getListedStateTime() const { return std::nullopt; }

    virtual ~IMetadataStorage() = default;

    /// ==== More specific methods. Previous were almost general purpose. ====

    /// Read multiple metadata files into strings and return mapping from file_path -> metadata
    [[nodiscard]] virtual std::unordered_map<std::string, std::string> getSerializedMetadata(const std::vector<String> & /* file_paths */) const
    {
        throwNotImplemented();
    }

    /// Return object information (absolute_path, bytes_size, ...) for metadata path.
    /// object_storage_path is absolute.
    [[nodiscard]] virtual StoredObjects getStorageObjects(const std::string & path) const = 0;

    [[nodiscard]] virtual std::optional<StoredObjects> getStorageObjectsIfExist(const std::string & path) const
    {
        if (existsFile(path))
            return getStorageObjects(path);
        return std::nullopt;
    }

    /// What tells the directory `path` from every other directory that has had, or will have, the same path:
    /// no two directories of the storage have the same identity, and a directory keeps its identity when it is
    /// renamed or moved. The files of the directory do not take part in it, so two directories whose files are
    /// hard links to the same blobs have different identities.
    /// `std::nullopt` if there is no such directory, or if the storage keeps nothing of this kind.
    [[nodiscard]] virtual std::optional<std::string> getDirectoryIdentity(const std::string & /* path */) const
    {
        return std::nullopt;
    }

    [[nodiscard]] virtual bool isReadOnly() const = 0;
    [[nodiscard]] virtual bool isRemote() const = 0;

    /// True if transactions apply operations immediately instead of accumulating them until commit.
    [[nodiscard]] virtual bool appliesOperationsEagerly() const
    {
        return false;
    }

    /// The generator of object storage keys for new blobs, if this storage owns one.
    [[nodiscard]] virtual ObjectStorageKeyGeneratorPtr getKeyGenerator() const
    {
        return nullptr;
    }

    [[nodiscard]] virtual bool isTransactional() const
    {
        return false;
    }

    [[nodiscard]] virtual bool isPlain() const
    {
        return false;
    }

    [[nodiscard]] virtual bool isWriteOnce() const
    {
        return false;
    }

    /// Whether this process publishes a snapshot of the whole metadata of the disk to the object storage for the readers of
    /// the disk (see `metadata_snapshot_enabled` of `plain_rewritable`). The publication is not coordinated with other
    /// processes that write to the same disk.
    [[nodiscard]] virtual bool writesMetadataSnapshot() const { return false; }

    /// Declares that other servers write under the directory `path` of this storage as well, and that the servers
    /// coordinate these writes among themselves (a `MergeTree` table with `leader_election` does it with a lease).
    /// `writer` tells whether this server is the one that writes under `path` now; it replaces the one of an earlier
    /// declaration of the same path. Without a `writer` (null), this server is taken as the one that writes under
    /// `path` whenever the storage has to know.
    /// The state that a storage keeps only in the memory of one server is not coordinated by that, so from this call
    /// and for the lifetime of the storage object:
    /// - a hard link between a file under `path` and a file outside of it is made as a copy (see `createHardLink`):
    ///   the two files are written by different servers, each of them knows only the links that it made itself or
    ///   found when it loaded the storage, and would remove a blob that is still linked from the other side. A hard
    ///   link between two files under `path` stays a hard link: only one server at a time writes under `path`;
    /// - what an operation under `path` leaves behind when it is not finished is rolled back or deleted only by the
    ///   server that writes under `path`, when it reads the storage in full (`dropCache`), and never by a server that
    ///   starts: the operation may be running on the writer. Until then no server changes what is left, and a
    ///   server declares `path` before it calls `dropCache` to take over the writes;
    /// - a transaction under `path` that failed is reversed only while this server is still the writer in the same
    ///   epoch, and only if it has not renamed a directory (see `ISharedPathWriter`); otherwise it is left as it is
    ///   (see `IMetadataTransaction::hasAbandonedRollback`).
    /// A storage that cannot do this must not be used by several writers, so the default refuses.
    virtual void registerPathSharedWithOtherServers(const std::string & /*path*/, SharedPathWriterPtr /*writer*/) { throwNotImplemented(); }

    /// Whether a hard link created by `createHardLink` really shares the blob between the two files,
    /// instead of copying it. The write-once (`plain`) metadata cannot represent hard links at all,
    /// and `plain_rewritable` does it only when the disk is configured for it.
    [[nodiscard]] virtual bool supportsHardLinks() const
    {
        return !isWriteOnce() && !isPlain();
    }

    using BlobsToRemove = std::unordered_map<StoredObject, LocationSet>;
    /// Blobs that share one queue node. Record the batch only after all its blobs are removed from all locations.
    struct BatchToRemove
    {
        BatchId batch_id;
        BlobsToRemove blobs;
    };
    using BatchesToRemove = std::vector<BatchToRemove>;
    virtual BlobsToRemove getBlobsToRemove(const ClusterConfigurationPtr & /*cluster*/, int64_t /*max_count*/) { return {}; }
    virtual BatchesToRemove getBatchesToRemove(const ClusterConfigurationPtr & /*cluster*/, int64_t /*max_count*/) { return {}; }
    virtual int64_t recordAsRemoved(const StoredObjects & /*blobs*/) { return 0; }
    virtual int64_t recordBatchesAsRemoved(const BatchesToRemove & /*batches*/) { return 0; }
    virtual int64_t getDeadBlobsQueueEstimate() { return 0; }

    /// Whether this storage ever puts anything into the queue of dead blobs above. The queue is drained in
    /// background by `BlobKillerThread`, which never schedules its task for a storage that answers `false`:
    /// `plain` and `plain_rewritable` remove blobs synchronously inside the transaction and the `web`
    /// storages are read-only, so for them the task would only wake up every second to find nothing to do.
    [[nodiscard]] virtual bool hasDeadBlobsQueue() const { return true; }

    /// For a storage whose `hasDeadBlobsQueue` may change from `false` to `true` at runtime (a cache layer over
    /// a read-only `plain` disk, which still drains the blobs queued before a reload), `BlobKillerThread` stops
    /// polling once there is nothing left to do. The storage calls `callback` after it queued new dead blobs,
    /// so that the blob killer wakes up. An empty `callback` unregisters it.
    virtual void setDeadBlobsQueuedCallback(std::function<void()> /*callback*/) {}

    struct BlobsReplication
    {
        StoredObject blob;
        Location from;
        Location to;
    };
    using BlobsToReplicate = std::vector<BlobsReplication>;
    virtual BlobsToReplicate getBlobsToReplicate(const ClusterConfigurationPtr & /*cluster*/, int64_t /*max_count*/) { return {}; }
    virtual int64_t recordAsReplicated(const BlobsToReplicate & /*blobs*/) { return 0; }
    virtual bool hasUnreplicatedBlobs(const Location & /*location_to_check*/) { return false; }
    virtual int64_t getMissingBlobsQueueEstimate() { return 0; }

    /// The same as `hasDeadBlobsQueue`, but for the queue of blobs missing in some of the cluster locations,
    /// which is drained in background by `BlobCopierThread`. Only a storage spanning several locations
    /// fills it, so every single-location storage, including `local`, answers `false`.
    [[nodiscard]] virtual bool hasMissingBlobsQueue() const { return true; }

    /// Re-read paths or their full subtrees from disk and update cache.
    /// Can return serialized description of cache update which can be used to populate cache on other nodes.
    virtual void updateCache(const std::vector<std::string> & /* paths */, bool /* recursive */, bool /* enforce_fresh */,
        std::string * /* serialized_cache_update_description */) {}
    /// Allows to apply cache update from serialized description.
    virtual void updateCacheFromSerializedDescription(const std::string & /* serialized_cache_update_description */) {}
    virtual void invalidateCache(const std::string & /* path */) {}

    /// Clear all cache content.
    virtual void dropCache() {}

    /// Apply configuration changes.
    virtual void applyNewSettings(
        const Poco::Util::AbstractConfiguration & /* config */,
        const std::string & /* config_prefix */,
        ContextPtr /* context */) {}

    /// True if write with Append mode supported.
    [[nodiscard]] virtual bool supportWritingWithAppend() const { return false; }

protected:
    [[noreturn]] static void throwNotImplemented()
    {
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Operation is not implemented");
    }
};

using MetadataStoragePtr = std::shared_ptr<IMetadataStorage>;

}
