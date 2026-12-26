#pragma once

#include <Storages/ObjectStorage/HDFS/Client/ClientConfig.h>
#include <Storages/ObjectStorage/HDFS/Client/Protocol.h>
#include <IO/ReadBuffer.h>
#include <IO/WriteBuffer.h>

#include <Poco/Net/StreamSocket.h>
#include <Poco/Timespan.h>

#include <memory>


/// The data transfer protocol between the client and the datanodes, which is not documented besides the code of Hadoop:
/// hadoop-hdfs-project/hadoop-hdfs-client/src/main/java/org/apache/hadoop/hdfs/protocol/datatransfer/
///
/// Every request starts with the version of the protocol (2 bytes, big endian), the opcode (1 byte),
/// and a varint-delimited protobuf message. The responses are varint-delimited protobuf messages.
/// The block data goes in packets:
///     PLEN (4 bytes) | HLEN (2 bytes) | PacketHeaderProto (HLEN bytes) | checksums | data
/// where PLEN = 4 + the size of the checksums + the size of the data, and there is a checksum
/// (4 bytes, big endian) for every chunk of `bytes_per_checksum` bytes of the data, aligned in the block.

namespace DB::HDFS
{

/// The limit of a varint-delimited message from a datanode.
constexpr size_t MAX_MESSAGE_SIZE = 10 * 1024 * 1024;
/// The default of `dfs.data.transfer.max.packet.size`: `PacketReceiver.MAX_PACKET_SIZE` in Hadoop.
constexpr size_t MAX_PACKET_SIZE = 16 * 1024 * 1024;

/// Reads exactly `size` bytes, where the size was received from the server. The result grows as the bytes arrive,
/// so its memory is never much more than what was received: a server that declares a large size and then sends less
/// or nothing does not make the client allocate the declared size. Throws `CANNOT_READ_ALL_DATA` at the end of the data.
String readReceivedSize(ReadBuffer & in, size_t size);

/// Connects with `timeout`, or without a timeout if it is zero.
void connectSocket(Poco::Net::StreamSocket & socket, const Poco::Net::SocketAddress & address, Poco::Timespan timeout);

/// A TCP connection to a datanode. Its address is checked with `ClientSettings::checkDatanodeAddress`.
class DataNodeConnection
{
public:
    DataNodeConnection(
        const DatanodeInfo & datanode_,
        const ClientSettings & settings,
        Poco::Timespan connect_timeout,
        Poco::Timespan read_timeout,
        Poco::Timespan write_timeout);
    ~DataNodeConnection();

    void sendRequest(DataTransferOp op, std::string_view message);
    /// Sends a varint-delimited message.
    void sendMessage(std::string_view message);
    /// Receives a varint-delimited message.
    String receiveMessage();
    BlockOpResponse receiveResponse();

    /// Whether there is received data to read without blocking.
    bool hasDataToRead();

    /// Sends `data` only if it does not have to wait for the socket, and returns whether it was sent.
    /// If only a part was sent, the connection is shut down, and the next operation with it fails.
    bool trySendWithoutBlocking(std::string_view data);

    ReadBuffer & in() { return *in_buffer; }
    WriteBuffer & out() { return *out_buffer; }
    [[nodiscard]] const DatanodeInfo & getDatanode() const { return datanode; }

private:
    DatanodeInfo datanode;
    Poco::Net::StreamSocket socket;
    std::unique_ptr<ReadBuffer> in_buffer;
    std::unique_ptr<WriteBuffer> out_buffer;
};

/// A request: the version of the protocol, the opcode, and the varint-delimited message.
String serializeDataTransferRequest(DataTransferOp op, std::string_view message);

/// Throws an exception if the response is not a success.
void checkResponse(const BlockOpResponse & response, const DatanodeInfo & datanode, std::string_view operation);

/// The size of a checksum.
UInt32 checksumSize(ChecksumType type);
/// Computes the checksums of the chunks of `data`, which starts at `offset_in_block`,
/// and appends them to `out` in big endian.
void computeChecksums(ChecksumType type, UInt32 bytes_per_checksum, UInt64 offset_in_block, std::string_view data, String & out);
/// Verifies the checksums. Throws `CHECKSUM_DOESNT_MATCH`.
void verifyChecksums(ChecksumType type, UInt32 bytes_per_checksum, UInt64 offset_in_block, std::string_view data, std::string_view checksums,
    const String & description);

/// A received packet.
struct Packet
{
    PacketHeader header;
    String checksums;
    String data;
};

/// Reads a packet. Packets are limited to 16 MiB.
Packet readPacket(ReadBuffer & in);

/// Serializes a packet with the checksums of its data.
String serializePacket(const PacketHeader & header, ChecksumType checksum_type, UInt32 bytes_per_checksum, std::string_view data);

}
