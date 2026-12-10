#pragma once

#include <Storages/ObjectStorage/HDFS/Client/ClientConfiguration.h>
#include <Storages/ObjectStorage/HDFS/Client/Protocol.h>
#include <Storages/ObjectStorage/HDFS/Client/RPC.h>

#include <memory>


namespace DB::HDFS
{

/// Reads a range of a block from one of its replicas. The checksums of the data are verified.
class BlockReader
{
public:
    virtual ~BlockReader() = default;

    /// Reads at most `size` bytes. Returns 0 at the end of the range.
    virtual size_t read(char * to, size_t size) = 0;
};

using BlockReaderPtr = std::unique_ptr<BlockReader>;

/// What a block reader needs from the client.
struct BlockReaderContext
{
    std::shared_ptr<const ClientSettings> settings;
    const Credentials & credentials;
    const String & client_name;
};

/// Opens a reader of `length` bytes from the `offset` in the block on the datanode.
///
/// If the datanode is on this host, and `dfs.client.read.shortcircuit` is enabled, the block is read
/// directly from the files of the datanode (short-circuit local read). The datanode passes the open files over
/// the Unix domain socket `dfs.domain.socket.path`, or, with `dfs.client.use.legacy.blockreader.local`
/// and the simple authentication, returns their paths by `ClientDatanodeProtocol.getBlockLocalPathInfo`.
/// If the local read cannot be set up, the block is read over the network, as in Hadoop.
BlockReaderPtr openBlockReader(
    const BlockReaderContext & context,
    const DatanodeInfo & datanode,
    const ExtendedBlock & block,
    const Token & token,
    UInt64 offset,
    UInt64 length,
    bool allow_local);

/// Reads exactly `size` bytes, or throws `CANNOT_READ_ALL_DATA`.
void readFully(BlockReader & reader, char * to, size_t size, const String & description);

/// Calls `ClientDatanodeProtocol.getReplicaVisibleLength`: the length of a block that is being written.
/// Throws `RemoteException` with `ReplicaNotFoundException` if the datanode does not have the replica.
UInt64 getReplicaVisibleLength(const BlockReaderContext & context, const DatanodeInfo & datanode, const ExtendedBlock & block, const Token & token);

}
