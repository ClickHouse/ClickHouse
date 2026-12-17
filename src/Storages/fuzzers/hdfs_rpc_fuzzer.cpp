#include <Storages/ObjectStorage/HDFS/Client/DataTransfer.h>
#include <Storages/ObjectStorage/HDFS/Client/Protocol.h>
#include <Storages/ObjectStorage/HDFS/Client/RPC.h>

#include <IO/ReadBufferFromMemory.h>
#include <IO/VarInt.h>


/** Feeds arbitrary data to the decoders of what the HDFS servers send to the client.
  * The first byte of the input chooses the stream, the rest is the stream:
  * 0: Hadoop IPC responses from a namenode: frames, each with its 4-byte size. The body of a response is parsed
  *    as the response of a method, chosen by the call id of the response, as the client does for its calls.
  * 1: the response of a datanode to `OP_READ_BLOCK`: a varint-delimited `BlockOpResponseProto`, then the packets
  *    of the block, whose checksums are verified, as `RemoteBlockReader` does.
  * 2: the acknowledgements of a write pipeline: varint-delimited `PipelineAckProto` messages.
  */

using namespace DB;
using namespace DB::HDFS;

extern "C" int LLVMFuzzerTestOneInput(const uint8_t * data, size_t size);

namespace
{

/// `PBHelperClient.vintPrefixed` in Hadoop, the same as `DataNodeConnection::receiveMessage`.
String readDelimited(ReadBuffer & in)
{
    UInt64 message_size = 0;
    readVarUInt(message_size, in);
    if (message_size > MAX_MESSAGE_SIZE)
        return {};
    return readReceivedSize(in, message_size);
}

void parseResponseBody(Int32 call_id, const String & body)
{
    switch (static_cast<UInt32>(call_id) % 5)
    {
        case 0: /// `getFileInfo`: `GetFileInfoResponseProto.fs`
        {
            if (auto field = getField(body, 1))
            {
                FileStatus status;
                status.parse(*field);
            }
            break;
        }
        case 1: /// `getBlockLocations`: `GetBlockLocationsResponseProto.locations`
        {
            if (auto field = getField(body, 1))
            {
                LocatedBlocks blocks;
                blocks.parse(*field);
            }
            break;
        }
        case 2: /// `getListing`: `GetListingResponseProto.dirList`, `DirectoryListingProto`
        {
            if (auto field = getField(body, 1))
            {
                MessageReader reader(*field);
                while (reader.next())
                {
                    if (reader.field() == 1) /// partialListing
                    {
                        FileStatus status;
                        status.parse(reader.bytes());
                    }
                    else
                    {
                        reader.skip();
                    }
                }
            }
            break;
        }
        case 3: /// `addBlock`: `AddBlockResponseProto.block`
        {
            if (auto field = getField(body, 1))
            {
                LocatedBlock block;
                block.parse(*field);
            }
            break;
        }
        default: /// `getReplicaVisibleLength`, `create`, `append`: one varint or a nested status.
        {
            (void)getVarintField(body, 1);
            if (auto field = getField(body, 1))
            {
                FileStatus status;
                status.parse(*field);
            }
        }
    }
}

void readRPCResponses(ReadBuffer & in)
{
    while (!in.eof())
    {
        const String frame = readRPCResponseFrame(in, "fuzzer");
        const RPCResponse response = parseRPCResponseFrame(frame);
        if (!response.error)
            parseResponseBody(response.call_id, response.body);
    }
}

/// The same checks as in `RemoteBlockReader`.
void readBlock(ReadBuffer & in)
{
    BlockOpResponse response;
    response.parse(readDelimited(in));
    if (response.bytes_per_checksum == 0)
        return;

    UInt64 next_packet_offset = response.chunk_offset;
    while (!in.eof())
    {
        Packet packet = readPacket(in);
        if (packet.header.offset_in_block != static_cast<Int64>(next_packet_offset))
            return;
        verifyChecksums(response.checksum_type, response.bytes_per_checksum, next_packet_offset, packet.data, packet.checksums, "the block");
        next_packet_offset += packet.data.size();
        if (packet.header.last_packet_in_block)
            return;
    }
}

void readPipelineAcks(ReadBuffer & in)
{
    while (!in.eof())
    {
        PipelineAck ack;
        ack.parse(readDelimited(in));
    }
}

}

extern "C" int LLVMFuzzerTestOneInput(const uint8_t * data, size_t size)
{
    if (size < 1)
        return 0;

    ReadBufferFromMemory in(data + 1, size - 1);
    try
    {
        switch (data[0] % 3)
        {
            case 0: readRPCResponses(in); break;
            case 1: readBlock(in); break;
            default: readPipelineAcks(in); break;
        }
    }
    catch (...) // NOLINT(bugprone-empty-catch)
    {
        /// Malformed responses are rejected with exceptions.
    }

    return 0;
}
