#include <Storages/ObjectStorage/HDFS/Client/NameNode.h>

#include <Common/logger_useful.h>
#include <Common/parseAddress.h>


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

std::pair<String, UInt16> parseHostAndPort(const String & address)
{
    auto [host, port] = parseAddress(address, /* default_port= */ 0);
    /// `parseAddress` keeps the brackets of an IPv6 address.
    if (host.size() >= 2 && host.front() == '[' && host.back() == ']')
        host = host.substr(1, host.size() - 2);
    return {host, port};
}

NameNode::NameNode(const VectorWithMemoryTracking<String> & addresses, const Credentials & credentials, std::shared_ptr<const ClientSettings> settings_)
    : settings(std::move(settings_))
    , log(getLogger("HDFSNameNode"))
{
    if (addresses.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "No HDFS namenodes are specified");
    for (const auto & address : addresses)
    {
        auto [host, port] = parseHostAndPort(address);
        if (port == 0)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The address of the HDFS namenode '{}' has no port", address);
        namenodes.push_back(std::make_shared<RPCClient>(host, port, NAMENODE_PROTOCOL, credentials, settings));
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
            if (!e.is("StandbyException") || attempt >= settings->failover_max_attempts)
                throw;
            LOG_DEBUG(log, "HDFS namenode {} is in the standby state, failing over", namenode->getAddress());
        }
        catch (const ConnectionException & e)
        {
            if (attempt >= settings->failover_max_attempts)
                throw;
            LOG_DEBUG(log, "HDFS namenode {} is unavailable, failing over: {}", namenode->getAddress(), e.message());
        }
        /// Another thread may have failed over already.
        size_t expected = index;
        active.compare_exchange_strong(expected, (index + 1) % namenodes.size());
    }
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

/// Parses a response with a single message field, returns it, or nothing if there is no such field.
/// The result points into the response, so the response must not be a temporary.
std::optional<std::string_view> getField(const String & response, UInt32 field)
{
    std::optional<std::string_view> result;
    MessageReader reader(response);
    while (reader.next())
    {
        if (reader.field() == field)
            result = reader.bytes();
        else
            reader.skip();
    }
    return result;
}

std::optional<std::string_view> getField(String && response, UInt32 field) = delete;

bool getBoolResult(std::string_view response)
{
    bool result = false;
    MessageReader reader(response);
    while (reader.next())
    {
        if (reader.field() == 1)
            result = reader.boolean();
        else
            reader.skip();
    }
    return result;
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

ServerDefaults NameNode::getServerDefaults()
{
    const String response = call("getServerDefaults", {}, true);
    auto field = getField(response, 1);
    if (!field)
        throw Exception(ErrorCodes::INCORRECT_DATA, "The response of HDFS getServerDefaults is empty");
    ServerDefaults defaults;
    defaults.parse(*field);
    return defaults;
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
    call("abandonBlock", request, false);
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
    return getBoolResult(call("complete", request, false));
}

void NameNode::fsync(const String & path, const String & client_name, UInt64 file_id)
{
    String request;
    ProtobufWireWriter writer(request);
    writer.writeBytes(1, path);
    writer.writeBytes(2, client_name);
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
