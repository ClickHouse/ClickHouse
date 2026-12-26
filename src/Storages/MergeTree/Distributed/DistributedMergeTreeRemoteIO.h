#pragma once

#include <Disks/IDisk.h>
#include <IO/ConnectionTimeouts.h>
#include <IO/ReadSettings.h>
#include <Interpreters/InterserverIOHandler.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/SecretString.h>

#include <atomic>
#include <mutex>
#include <optional>


namespace DB
{

/** The remote IO of `DistributedMergeTree`: a replica reads the files of a data part that another replica has,
  * without having a copy of the part. It is used by the queries that process the parts of other replicas by themselves
  * and by the merges whose source parts are on other replicas.
  *
  * The server side is an endpoint of the interserver HTTP server (the same server that the parts are fetched from).
  * It has two actions:
  * - `list`: the list of the files of a part with their sizes. The contents of small files (the metadata of the part:
  *   the columns, the checksums, the number of rows, the partition, the minimum and maximum of the partition key, etc)
  *   are returned along with it, so a part is opened by one request;
  * - `read`: a range of bytes of a file of a part.
  *
  * The client side is a read-only disk with the files of one part, so the part is an ordinary data part
  * for the rest of the code: it is read by the same code that reads the local parts.
  */

/// The files of a part as the `list` action returns them.
struct DistributedMergeTreeRemotePartFiles
{
    struct File
    {
        UInt64 size = 0;
        /// The content of a small file, if it was returned along with the list.
        std::shared_ptr<const String> content;
    };

    time_t modification_time = 0;
    /// The path of a file is relative to the directory of the part, a file of a projection has the directory of the projection in it.
    MapWithMemoryTracking<String, File> files;
};

/// How to reach the endpoint of a replica.
struct DistributedMergeTreeRemoteIOAddress
{
    String replica;
    String scheme;
    String host;
    UInt16 port = 0;
    /// The identifier of the endpoint of the table on that replica.
    String endpoint_id;
    String user;
    SecretString password;
    ConnectionTimeouts timeouts;
};

class DistributedMergeTreeRemoteIOService final : public InterserverIOEndpoint
{
public:
    explicit DistributedMergeTreeRemoteIOService(MergeTreeData & data_);

    static std::string getEndpointId(const std::string & node_id);
    std::string getId(const std::string & node_id) const override { return getEndpointId(node_id); }

    void processQuery(const String & principal, const HTMLForm & params, ReadBufferPtr body, WriteBuffer & out, HTTPServerResponse & response) override;

    /// Forgets about the parts that were not read for a while, so they can be deleted if they are outdated.
    void releaseUnusedParts();

private:
    /// A part that is being read by another replica is kept from being deleted from the disk, also between the requests:
    /// a part is deleted only when nothing refers to it. A replica reads a part by many requests, and the part can become
    /// outdated on this replica in the meantime (it is merged, or the replica does not have to store it anymore).
    struct UsedPart
    {
        MergeTreeData::DataPartPtr part;
        UInt64 last_used_ms = 0;
    };

    MergeTreeData::DataPartPtr getPart(const String & part_name);

    MergeTreeData & data;

    std::mutex mutex;
    MapWithMemoryTracking<String, UsedPart> used_parts;
};

/// The replicas of a table to which a request has failed recently because there is no connection to them.
/// A replica that has stopped is in the list of working replicas until its session in Keeper expires:
/// meanwhile the other replicas that have its parts are asked, and it is asked only for the parts that no other replica has.
class DistributedMergeTreeUnreachableReplicas
{
public:
    void add(const String & replica);
    void remove(const String & replica);
    [[nodiscard]] NameSet get() const;

    /// Whether the exception that is being handled tells that there is no connection (and not that the request is refused).
    [[nodiscard]] static bool isCurrentExceptionAboutConnection();

private:
    /// It is longer than it takes for a session in Keeper to expire with the default settings.
    static constexpr UInt64 TIME_MS = 60000;

    mutable std::mutex mutex;
    /// The time of the last failed request, in milliseconds of the monotonic clock.
    MapWithMemoryTracking<String, UInt64> replicas TSA_GUARDED_BY(mutex);
};

using DistributedMergeTreeUnreachableReplicasPtr = std::shared_ptr<DistributedMergeTreeUnreachableReplicas>;

/// Requests the list of the files of a part from a replica.
DistributedMergeTreeRemotePartFiles listFilesOfRemotePart(
    const DistributedMergeTreeRemoteIOAddress & address, const String & part_name, const ReadSettings & read_settings);

/// A disk with the files of one part of another replica, read-only. The paths are relative to the directory
/// that has the directory of the part: `{part_name}/{file}`.
class DiskDistributedMergeTreeRemotePart final : public IDisk
{
public:
    DiskDistributedMergeTreeRemotePart(
        const String & root_path_,
        DistributedMergeTreeRemoteIOAddress address_,
        const String & part_name_,
        DistributedMergeTreeRemotePartFiles files_,
        DistributedMergeTreeUnreachableReplicasPtr unreachable_replicas_);

    [[nodiscard]] const String & getReplica() const { return address.replica; }

    /// Whether a request to the replica for a range of a file has failed: the replica has stopped
    /// or it does not have the part anymore. The part has to be opened again, possibly from another replica.
    [[nodiscard]] bool hasReadFailed() const { return read_failed->load(std::memory_order_relaxed); }

    const String & getPath() const override { return root_path; }

    ReservationPtr reserve(UInt64 bytes) override;
    ReservationPtr reserve(UInt64 bytes, const ReservationConstraints & constraints) override;

    std::optional<UInt64> getTotalSpace() const override { return {}; }
    std::optional<UInt64> getAvailableSpace() const override { return 0; }
    std::optional<UInt64> getUnreservedSpace() const override { return 0; }

    bool existsFile(const String & path) const override;
    bool existsDirectory(const String & path) const override;
    bool existsFileOrDirectory(const String & path) const override;
    size_t getFileSize(const String & path) const override;

    void createDirectory(const String & path) override;
    void createDirectories(const String & path) override;
    void moveDirectory(const String & from_path, const String & to_path) override;
    DirectoryIteratorPtr iterateDirectory(const String & path) const override;
    void createFile(const String & path) override;
    void moveFile(const String & from_path, const String & to_path) override;
    void replaceFile(const String & from_path, const String & to_path) override;
    void listFiles(const String & path, std::vector<String> & file_names) const override;

    void prepareRead(const String & path, const ReadSettings & settings, std::optional<size_t> read_hint, ReadPipeline & pipeline) const override;

    std::unique_ptr<WriteBufferFromFileBase> writeFile(const String & path, size_t buf_size, WriteMode mode, const WriteSettings & settings) override;

    Strings getBlobPath(const String & path) const override;
    bool areBlobPathsRandom() const override { return false; }
    void writeFileUsingBlobWritingFunction(const String & path, WriteMode mode, WriteBlobFunction && write_blob_function) override;

    void removeFile(const String & path) override;
    void removeFileIfExists(const String & path) override;
    void removeDirectory(const String & path) override;
    void removeRecursive(const String & path) override;

    void setLastModified(const String & path, const Poco::Timestamp & timestamp) override;
    Poco::Timestamp getLastModified(const String & path) const override;
    time_t getLastChanged(const String & path) const override;
    void setReadOnly(const String & path) override;
    void createHardLink(const String & src_path, const String & dst_path) override;

    DataSourceDescription getDataSourceDescription() const override;
    bool isRemote() const override { return true; }
    bool supportZeroCopyReplication() const override { return false; }
    bool isBroken() const override { return false; }
    bool isReadOnly() const override { return true; }

private:
    /// The path of a file inside the part, or nothing if the path is not inside the directory of the part.
    /// An empty string is the directory of the part itself.
    [[nodiscard]] std::optional<String> getPathInPart(const String & path) const;
    [[noreturn]] void throwReadOnly() const;

    const String root_path;
    const DistributedMergeTreeRemoteIOAddress address;
    const String part_name;
    const DistributedMergeTreeRemotePartFiles files;
    /// These are shared with the buffers that read the files: they can outlive the disk.
    const std::shared_ptr<std::atomic<bool>> read_failed = std::make_shared<std::atomic<bool>>(false);
    const DistributedMergeTreeUnreachableReplicasPtr unreachable_replicas;
};

}
