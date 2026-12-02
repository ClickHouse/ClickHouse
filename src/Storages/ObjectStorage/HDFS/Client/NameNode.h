#pragma once

#include <Storages/ObjectStorage/HDFS/Client/Protocol.h>
#include <Storages/ObjectStorage/HDFS/Client/RPC.h>

#include <atomic>


namespace DB::HDFS
{

/// The flags of `CreateRequestProto.createFlag` and `AppendRequestProto.flag`.
/// `CreateFlagProto` of `ClientNamenodeProtocol.proto`.
enum CreateFlag : UInt32
{
    CREATE_FLAG_CREATE = 0x01,
    CREATE_FLAG_OVERWRITE = 0x02,
    CREATE_FLAG_APPEND = 0x04,
    CREATE_FLAG_NEW_BLOCK = 0x20,
};

struct AppendResult
{
    /// The last block of the file, if it is not full, to continue writing into it.
    std::optional<LocatedBlock> last_block;
    FileStatus status;
};

/// The methods of `ClientNamenodeProtocol` that the client uses, on a namenode or on the namenodes of a nameservice.
/// With several namenodes, a call that fails because the namenode is in the standby state or cannot be reached
/// is repeated on the next one, up to `dfs.client.failover.max.attempts` times. The namenode that answered
/// is remembered for the next calls. Thread-safe.
///
/// The methods throw `RemoteException` for the errors of the namenode, for example `FileNotFoundException`.
class NameNode
{
public:
    NameNode(const VectorWithMemoryTracking<std::pair<String, UInt16>> & addresses, const Credentials & credentials, std::shared_ptr<const ClientSettings> settings_);

    /// Returns nothing if the file does not exist.
    std::optional<FileStatus> getFileInfo(const String & path);
    LocatedBlocks getBlockLocations(const String & path, UInt64 offset, UInt64 length);
    /// Throws `RemoteException` with `FileNotFoundException` if the directory does not exist.
    VectorWithMemoryTracking<FileStatus> getListing(const String & path);
    bool mkdirs(const String & path, UInt32 permission, bool create_parent);
    bool remove(const String & path, bool recursive);

    FileStatus create(const String & path, UInt32 permission, const String & client_name, UInt32 flags, bool create_parent, UInt32 replication, UInt64 block_size);
    AppendResult append(const String & path, const String & client_name, UInt32 flags);
    LocatedBlock addBlock(const String & path, const String & client_name, const std::optional<ExtendedBlock> & previous,
        const VectorWithMemoryTracking<DatanodeInfo> & excluded, UInt64 file_id);
    void abandonBlock(const ExtendedBlock & block, const String & path, const String & client_name, UInt64 file_id);
    bool complete(const String & path, const String & client_name, const std::optional<ExtendedBlock> & last, UInt64 file_id);
    void fsync(const String & path, const String & client_name, UInt64 file_id, Int64 last_block_length);
    void renewLease(const String & client_name);
    /// Closes the file of a write that failed, which releases its lease.
    void recoverLease(const String & path, const String & client_name);

    /// The pipeline recovery.
    LocatedBlock getAdditionalDatanode(const String & path, const ExtendedBlock & block, const VectorWithMemoryTracking<DatanodeInfo> & existing,
        const VectorWithMemoryTracking<String> & existing_storage_ids, const VectorWithMemoryTracking<DatanodeInfo> & excluded, const String & client_name, UInt64 file_id);
    LocatedBlock updateBlockForPipeline(const ExtendedBlock & block, const String & client_name);
    void updatePipeline(const String & client_name, const ExtendedBlock & old_block, const ExtendedBlock & new_block,
        const VectorWithMemoryTracking<DatanodeInfo> & new_nodes, const VectorWithMemoryTracking<String> & storage_ids);

    /// See `RPCClient::setOnIdleConnection` and `RPCClient::closeIdleConnections`.
    void setOnIdleConnection(const std::function<void()> & callback);
    bool closeIdleConnections();

private:
    String call(const String & method, std::string_view request, bool idempotent);
    void failOver(size_t index);

    const std::shared_ptr<const ClientSettings> settings;
    VectorWithMemoryTracking<RPCClientPtr> namenodes;
    /// The index of the namenode that answered the last call.
    std::atomic<size_t> active = 0;
    /// The addresses of the namenodes, which identify the namenode that answered last in the process.
    String active_key;
    LoggerPtr log;
};

}
