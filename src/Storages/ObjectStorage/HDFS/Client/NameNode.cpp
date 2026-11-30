#include <Storages/ObjectStorage/HDFS/Client/NameNode.h>

#include <Common/logger_useful.h>
#include <Common/thread_local_rng.h>
#include <base/sleep.h>

#include <random>


namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int INCORRECT_DATA;
}

namespace HDFS
{

static constexpr auto NAMENODE_PROTOCOL = "org.apache.hadoop.hdfs.protocol.ClientProtocol";

NameNode::NameNode(const VectorWithMemoryTracking<std::pair<String, UInt16>> & addresses, const Credentials & credentials, std::shared_ptr<const ClientSettings> settings_)
    : settings(std::move(settings_))
    , log(getLogger("HDFSNameNode"))
{
    if (addresses.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "No HDFS namenodes are specified");
    /// With several namenodes, the failover retries the connection, so a namenode that is down is skipped
    /// without the attempts of `rpc.client.connect.retry`, the same as in Hadoop.
    const size_t connect_attempts = addresses.size() > 1 ? 1 : 0;
    for (const auto & [host, port] : addresses)
    {
        namenodes.push_back(std::make_shared<RPCClient>(host, port, NAMENODE_PROTOCOL, credentials, settings, std::nullopt, connect_attempts));
    }
}

String NameNode::call(const String & method, std::string_view request, bool idempotent)
{
    if (namenodes.size() == 1)
        return namenodes.front()->call(method, request, idempotent);

    /// The same call on another namenode has the same id, so a call that is not idempotent is not executed twice
    /// if the first namenode executed it, but the connection broke before the response.
    const Int32 call_id = nextRPCCallId();
    for (size_t attempt = 0;; ++attempt)
    {
        const size_t index = active.load(std::memory_order_relaxed);
        const auto & namenode = namenodes[index];
        try
        {
            /// Each attempt on a namenode may retry once more.
            return namenode->call(method, request, idempotent, call_id, static_cast<Int32>(attempt * 2));
        }
        catch (const RemoteException & e)
        {
            /// The namenode is starting, the same one is tried again.
            const bool retriable = e.is("RetriableException");
            if ((!retriable && !e.is("StandbyException")) || attempt >= settings->failover_max_attempts)
                throw;
            LOG_DEBUG(log, "HDFS namenode {} returned {}, retrying", namenode->getAddress(), e.getClassName());
            if (!retriable)
                failOver(index);
        }
        catch (const ConnectionException & e)
        {
            if (attempt >= settings->failover_max_attempts)
                throw;
            LOG_DEBUG(log, "HDFS namenode {} is unavailable, failing over: {}", namenode->getAddress(), e.message());
            failOver(index);
        }
        /// The same backoff as in Hadoop (`RetryPolicies.FailoverOnNetworkExceptionRetry`): the first retry is immediate,
        /// then 500 ms, doubling up to 15 seconds, with a random jitter of 50%.
        if (attempt > 0)
        {
            const double milliseconds = std::min(500.0 * static_cast<double>(1ULL << std::min<size_t>(attempt - 1, 10)), 15000.0);
            std::uniform_real_distribution<double> jitter(0.5, 1.5);
            sleepForMilliseconds(static_cast<UInt64>(milliseconds * jitter(thread_local_rng)));
        }
    }
}

void NameNode::failOver(size_t index)
{
    /// Another thread may have failed over already.
    size_t expected = index;
    active.compare_exchange_strong(expected, (index + 1) % namenodes.size());
}


namespace
{

void writePermission(ProtobufWireWriter & writer, UInt32 field, UInt32 permission)
{
    writeMessage(writer, field, [&](ProtobufWireWriter & w) { w.writeVarint(1, permission); });
}

void writeBlock(ProtobufWireWriter & writer, UInt32 field, const ExtendedBlock & block)
{
    writeMessage(writer, field, [&](ProtobufWireWriter & w) { block.serialize(w); });
}

void writeDatanode(ProtobufWireWriter & writer, UInt32 field, const DatanodeInfo & datanode)
{
    writeMessage(writer, field, [&](ProtobufWireWriter & w) { datanode.serialize(w); });
}

bool getBoolResult(std::string_view response)
{
    return getVarintField(response, 1).value_or(0) != 0;
}

LocatedBlock parseBlockResponse(const String & response, const String & method)
{
    auto field = getField(response, 1);
    if (!field)
        throw Exception(ErrorCodes::INCORRECT_DATA, "The response of HDFS {} has no block", method);
    LocatedBlock block;
    block.parse(*field);
    return block;
}

}


std::optional<FileStatus> NameNode::getFileInfo(const String & path)
{
    String request;
    ProtobufWireWriter writer(request);
    writer.writeBytes(1, path);

    const String response = call("getFileInfo", request, true);
    auto field = getField(response, 1);
    if (!field)
        return {};
    FileStatus status;
    status.parse(*field);
    return status;
}

LocatedBlocks NameNode::getBlockLocations(const String & path, UInt64 offset, UInt64 length)
{
    String request;
    ProtobufWireWriter writer(request);
    writer.writeBytes(1, path);
    writer.writeVarint(2, offset);
    writer.writeVarint(3, length);

    const String response = call("getBlockLocations", request, true);
    auto field = getField(response, 1);
    if (!field)
        throw RemoteException("java.io.FileNotFoundException", fmt::format("File does not exist: {}", path), "HDFS getBlockLocations");
    LocatedBlocks blocks;
    blocks.parse(*field);
    return blocks;
}

VectorWithMemoryTracking<FileStatus> NameNode::getListing(const String & path)
{
    VectorWithMemoryTracking<FileStatus> result;
    String start_after;
    while (true)
    {
        String request;
        ProtobufWireWriter writer(request);
        writer.writeBytes(1, path);
        writer.writeBytes(2, start_after);
        writer.writeVarint(3, false); /// needLocation

        const String response = call("getListing", request, true);
        auto listing = getField(response, 1);
        if (!listing)
            throw RemoteException("java.io.FileNotFoundException", fmt::format("File {} does not exist", path), "HDFS getListing");

        UInt64 remaining = 0;
        size_t received = 0;
        MessageReader reader(*listing);
        while (reader.next())
        {
            switch (reader.field())
            {
                case 1: result.emplace_back().parse(reader.bytes()); ++received; break;
                case 2: remaining = reader.varint(); break;
                default: reader.skip();
            }
        }

        if (remaining == 0 || received == 0)
            return result;
        start_after = result.back().path;
    }
}

bool NameNode::mkdirs(const String & path, UInt32 permission, bool create_parent)
{
    String request;
    ProtobufWireWriter writer(request);
    writer.writeBytes(1, path);
    writePermission(writer, 2, permission);
    writer.writeVarint(3, create_parent);
    return getBoolResult(call("mkdirs", request, true));
}

bool NameNode::remove(const String & path, bool recursive)
{
    String request;
    ProtobufWireWriter writer(request);
    writer.writeBytes(1, path);
    writer.writeVarint(2, recursive);
    return getBoolResult(call("delete", request, false));
}

FileStatus NameNode::create(const String & path, UInt32 permission, const String & client_name, UInt32 flags, bool create_parent, UInt32 replication, UInt64 block_size)
{
    String request;
    ProtobufWireWriter writer(request);
    writer.writeBytes(1, path);
    writePermission(writer, 2, permission);
    writer.writeBytes(3, client_name);
    writer.writeVarint(4, flags);
    writer.writeVarint(5, create_parent);
    writer.writeVarint(6, replication);
    writer.writeVarint(7, block_size);

    const String response = call("create", request, false);
    auto field = getField(response, 1);
    if (!field)
        throw Exception(ErrorCodes::INCORRECT_DATA, "The response of HDFS create has no file status for {}", path);
    FileStatus status;
    status.parse(*field);
    return status;
}

AppendResult NameNode::append(const String & path, const String & client_name, UInt32 flags)
{
    String request;
    ProtobufWireWriter writer(request);
    writer.writeBytes(1, path);
    writer.writeBytes(2, client_name);
    writer.writeVarint(3, flags);

    String response = call("append", request, false);
    AppendResult result;
    bool has_status = false;
    MessageReader reader(response);
    while (reader.next())
    {
        switch (reader.field())
        {
            case 1: result.last_block.emplace().parse(reader.bytes()); break;
            case 2: result.status.parse(reader.bytes()); has_status = true; break;
            default: reader.skip();
        }
    }
    /// Hadoop 2 does not return the status, then it is requested separately.
    if (!has_status)
    {
        auto status = getFileInfo(path);
        if (!status)
            throw RemoteException("java.io.FileNotFoundException", fmt::format("File does not exist: {}", path), "HDFS append");
        result.status = std::move(*status);
    }
    return result;
}

LocatedBlock NameNode::addBlock(const String & path, const String & client_name, const std::optional<ExtendedBlock> & previous,
    const VectorWithMemoryTracking<DatanodeInfo> & excluded, UInt64 file_id)
{
    String request;
    ProtobufWireWriter writer(request);
    writer.writeBytes(1, path);
    writer.writeBytes(2, client_name);
    if (previous)
        writeBlock(writer, 3, *previous);
    for (const auto & datanode : excluded)
        writeDatanode(writer, 4, datanode);
    writer.writeVarint(5, file_id);
    return parseBlockResponse(call("addBlock", request, true), "addBlock");
}

void NameNode::abandonBlock(const ExtendedBlock & block, const String & path, const String & client_name, UInt64 file_id)
{
    String request;
    ProtobufWireWriter writer(request);
    writeBlock(writer, 1, block);
    writer.writeBytes(2, path);
    writer.writeBytes(3, client_name);
    writer.writeVarint(4, file_id);
    call("abandonBlock", request, true);
}

bool NameNode::complete(const String & path, const String & client_name, const std::optional<ExtendedBlock> & last, UInt64 file_id)
{
    String request;
    ProtobufWireWriter writer(request);
    writer.writeBytes(1, path);
    writer.writeBytes(2, client_name);
    if (last)
        writeBlock(writer, 3, *last);
    writer.writeVarint(4, file_id);
    return getBoolResult(call("complete", request, true));
}

void NameNode::fsync(const String & path, const String & client_name, UInt64 file_id, Int64 last_block_length)
{
    String request;
    ProtobufWireWriter writer(request);
    writer.writeBytes(1, path);
    writer.writeBytes(2, client_name);
    writer.writeSignedVarint(3, last_block_length);
    /// `fileId` is field 4 in Hadoop 2.7 and later, older versions skip it.
    writer.writeVarint(4, file_id);
    call("fsync", request, true);
}

void NameNode::renewLease(const String & client_name)
{
    String request;
    ProtobufWireWriter writer(request);
    writer.writeBytes(1, client_name);
    call("renewLease", request, true);
}

LocatedBlock NameNode::getAdditionalDatanode(const String & path, const ExtendedBlock & block, const VectorWithMemoryTracking<DatanodeInfo> & existing,
    const VectorWithMemoryTracking<String> & existing_storage_ids, const VectorWithMemoryTracking<DatanodeInfo> & excluded, const String & client_name, UInt64 file_id)
{
    String request;
    ProtobufWireWriter writer(request);
    writer.writeBytes(1, path);
    writeBlock(writer, 2, block);
    for (const auto & datanode : existing)
        writeDatanode(writer, 3, datanode);
    for (const auto & datanode : excluded)
        writeDatanode(writer, 4, datanode);
    writer.writeVarint(5, 1); /// numAdditionalNodes
    writer.writeBytes(6, client_name);
    for (const auto & storage_id : existing_storage_ids)
        writer.writeBytes(7, storage_id);
    /// `fileId` is field 8 in Hadoop 2.7 and later.
    writer.writeVarint(8, file_id);
    return parseBlockResponse(call("getAdditionalDatanode", request, true), "getAdditionalDatanode");
}

LocatedBlock NameNode::updateBlockForPipeline(const ExtendedBlock & block, const String & client_name)
{
    String request;
    ProtobufWireWriter writer(request);
    writeBlock(writer, 1, block);
    writer.writeBytes(2, client_name);
    return parseBlockResponse(call("updateBlockForPipeline", request, true), "updateBlockForPipeline");
}

void NameNode::updatePipeline(const String & client_name, const ExtendedBlock & old_block, const ExtendedBlock & new_block,
    const VectorWithMemoryTracking<DatanodeInfo> & new_nodes, const VectorWithMemoryTracking<String> & storage_ids)
{
    String request;
    ProtobufWireWriter writer(request);
    writer.writeBytes(1, client_name);
    writeBlock(writer, 2, old_block);
    writeBlock(writer, 3, new_block);
    for (const auto & datanode : new_nodes)
        writeMessage(writer, 4, [&](ProtobufWireWriter & w) { datanode.serializeID(w); });
    for (const auto & storage_id : storage_ids)
        writer.writeBytes(5, storage_id);
    call("updatePipeline", request, false);
}

}

}
