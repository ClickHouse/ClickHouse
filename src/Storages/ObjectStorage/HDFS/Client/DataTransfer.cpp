#include <Storages/ObjectStorage/HDFS/Client/DataTransfer.h>

#include <Common/DNSResolver.h>
#include <Common/ErrnoException.h>
#include <Common/Exception.h>
#include <IO/Deflate/Checksums.h>
#include <IO/ReadBufferFromPocoSocket.h>
#include <IO/ReadHelpers.h>
#include <IO/VarInt.h>
#include <IO/WriteBufferFromPocoSocket.h>
#include <IO/WriteHelpers.h>
#include <base/unaligned.h>

#include <zlib.h>

#include <sys/socket.h>
#include <cerrno>


/// `Sender`, `PacketReceiver`, `PacketHeader` and `DFSPacket` in Hadoop, the messages of `datatransfer.proto`.
namespace DB
{

namespace ErrorCodes
{
    extern const int ACCESS_DENIED;
    extern const int CHECKSUM_DOESNT_MATCH;
    extern const int HDFS_ERROR;
    extern const int INCORRECT_DATA;
    extern const int NETWORK_ERROR;
}

namespace HDFS
{


String readReceivedSize(ReadBuffer & in, size_t size)
{
    /// The first step is the size of the buffer of a socket, then the result doubles with each step.
    static constexpr size_t initial_size = 64 * 1024;
    String result;
    while (result.size() < size)
    {
        const size_t received = result.size();
        result.resize(std::min(size, std::max(initial_size, received * 2)));
        in.readStrict(result.data() + received, result.size() - received);
    }
    return result;
}

void connectSocket(Poco::Net::StreamSocket & socket, const Poco::Net::SocketAddress & address, Poco::Timespan timeout)
{
    if (timeout == 0)
        socket.connect(address);
    else
        socket.connect(address, timeout);
}

DataNodeConnection::DataNodeConnection(
    const DatanodeInfo & datanode_,
    const ClientSettings & settings,
    Poco::Timespan connect_timeout,
    Poco::Timespan read_timeout,
    Poco::Timespan write_timeout)
    : datanode(datanode_)
{
    const String & host = settings.use_datanode_hostname ? datanode.host_name : datanode.ip_address;
    settings.checkDatanodeAddress(host, datanode.xfer_port);
    const auto address = DNSResolver::instance().resolveAddress(host, static_cast<UInt16>(datanode.xfer_port));
    connectSocket(socket, address, connect_timeout);
    socket.setReceiveTimeout(read_timeout);
    socket.setSendTimeout(write_timeout);
    socket.setNoDelay(true);
    in_buffer = std::make_unique<ReadBufferFromPocoSocket>(socket);
    out_buffer = std::make_unique<WriteBufferFromPocoSocket>(socket);
}

DataNodeConnection::~DataNodeConnection()
{
    /// The connection is not reused, there is nothing to flush.
    out_buffer->cancel();
}

/// The same as `Sender.op` and `Sender.send` in Hadoop.
String serializeDataTransferRequest(DataTransferOp op, std::string_view message)
{
    String request(3, '\0');
    unalignedStoreBigEndian<UInt16>(request.data(), DATA_TRANSFER_VERSION);
    request[2] = static_cast<char>(op);
    ProtobufWireWriter::appendDelimited(request, message);
    return request;
}

void DataNodeConnection::sendRequest(DataTransferOp op, std::string_view message)
{
    const String request = serializeDataTransferRequest(op, message);
    out_buffer->write(request.data(), request.size());
    out_buffer->next();
}

void DataNodeConnection::sendMessage(std::string_view message)
{
    writeVarUInt(message.size(), *out_buffer);
    out_buffer->write(message.data(), message.size());
    out_buffer->next();
}

/// The same as `PBHelperClient.vintPrefixed` in Hadoop.
String DataNodeConnection::receiveMessage()
{
    UInt64 size = 0;
    readVarUInt(size, *in_buffer);
    if (size > MAX_MESSAGE_SIZE)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Too large message of size {} from HDFS datanode {}", size, datanode.toString());
    return readReceivedSize(*in_buffer, size);
}

/// `BlockOpResponseProto` of `datatransfer.proto`.
BlockOpResponse DataNodeConnection::receiveResponse()
{
    BlockOpResponse response;
    response.parse(receiveMessage());
    return response;
}

bool DataNodeConnection::hasDataToRead()
{
    return in_buffer->hasPendingData() || socket.poll(Poco::Timespan(0), Poco::Net::Socket::SELECT_READ);
}

bool DataNodeConnection::trySendWithoutBlocking(std::string_view data)
{
    /// The data written to the buffer is always sent with `next`, so nothing is buffered here.
    if (out_buffer->offset())
        return false;
    int flags = MSG_DONTWAIT;
#if defined(MSG_NOSIGNAL)
    flags |= MSG_NOSIGNAL;
#endif
    const int fd = socket.impl()->sockfd();
    ssize_t sent = 0;
    do
    {
        sent = ::send(fd, data.data(), data.size(), flags);
    } while (sent < 0 && errno == EINTR);

    if (sent < 0 && (errno == EAGAIN || errno == EWOULDBLOCK))
        return false;
    if (sent < 0)
        throw ErrnoException(ErrorCodes::NETWORK_ERROR, "Cannot send to HDFS datanode {}", datanode.toString());
    if (static_cast<size_t>(sent) != data.size())
    {
        /// The rest of the data cannot be sent later without blocking, and the stream would be broken without it.
        /// Ok: if it fails, the connection is already broken.
        [[maybe_unused]] int res = ::shutdown(fd, SHUT_RDWR);
        throw Exception(ErrorCodes::NETWORK_ERROR, "Sent only {} of {} bytes to HDFS datanode {} without blocking, the connection is closed",
            sent, data.size(), datanode.toString());
    }
    return true;
}

/// The same as `DataTransferProtoUtil.checkBlockOpStatus` in Hadoop.
void checkResponse(const BlockOpResponse & response, const DatanodeInfo & datanode, std::string_view operation)
{
    if (response.status == DataTransferStatus::Success)
        return;
    /// The block token expired or is invalid: the reader requests new locations, which have a new one.
    throw Exception(response.status == DataTransferStatus::ErrorAccessToken ? ErrorCodes::ACCESS_DENIED : ErrorCodes::HDFS_ERROR, "HDFS datanode {} returned {} to {}{}{}",
        datanode.toString(), toString(response.status), operation,
        response.message.empty() ? "" : ": ", response.message);
}

UInt32 checksumSize(ChecksumType type)
{
    return type == ChecksumType::Null ? 0 : 4;
}

static UInt32 checksum(ChecksumType type, const char * data, size_t size)
{
    if (type == ChecksumType::CRC32C)
        return Deflate::crc32c(0, data, size);
    return static_cast<UInt32>(crc32(0, reinterpret_cast<const Bytef *>(data), static_cast<uInt>(size)));
}

/// Calls `f(chunk_begin, chunk_size)` for the chunks of `data` aligned by `bytes_per_checksum` in the block.
template <typename F>
static void forEachChunk(UInt32 bytes_per_checksum, UInt64 offset_in_block, std::string_view data, F && f)
{
    size_t pos = 0;
    while (pos < data.size())
    {
        const size_t till_boundary = bytes_per_checksum - (offset_in_block + pos) % bytes_per_checksum;
        const size_t size = std::min(till_boundary, data.size() - pos);
        f(data.data() + pos, size);
        pos += size;
    }
}

void computeChecksums(ChecksumType type, UInt32 bytes_per_checksum, UInt64 offset_in_block, std::string_view data, String & out)
{
    if (type == ChecksumType::Null)
        return;
    forEachChunk(bytes_per_checksum, offset_in_block, data, [&](const char * chunk, size_t size)
    {
        char buf[4];
        unalignedStoreBigEndian<UInt32>(buf, checksum(type, chunk, size));
        out.append(buf, 4);
    });
}

void verifyChecksums(ChecksumType type, UInt32 bytes_per_checksum, UInt64 offset_in_block, std::string_view data, std::string_view checksums,
    const String & description)
{
    if (type == ChecksumType::Null)
        return;
    size_t index = 0;
    forEachChunk(bytes_per_checksum, offset_in_block, data, [&](const char * chunk, size_t size)
    {
        if ((index + 1) * 4 > checksums.size())
            throw Exception(ErrorCodes::INCORRECT_DATA, "Not enough checksums for the data of {}", description);
        const UInt32 expected = unalignedLoadBigEndian<UInt32>(checksums.data() + index * 4);
        const UInt32 actual = checksum(type, chunk, size);
        if (expected != actual)
            throw Exception(ErrorCodes::CHECKSUM_DOESNT_MATCH,
                "Checksum mismatch in {} at the offset {} in the block: expected {:08x}, got {:08x}",
                description, offset_in_block + (chunk - data.data()), expected, actual);
        ++index;
    });
}

/// The same as `PacketReceiver.doRead` in Hadoop.
Packet readPacket(ReadBuffer & in)
{
    UInt32 payload_length = 0;
    UInt16 header_length = 0;
    readBinaryBigEndian(payload_length, in);
    readBinaryBigEndian(header_length, in);
    if (payload_length < 4 || payload_length > MAX_PACKET_SIZE)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Invalid packet length {} from HDFS", payload_length);

    Packet packet;
    String header(header_length, '\0');
    in.readStrict(header.data(), header_length);
    packet.header.parse(header);

    const size_t body_length = payload_length - 4;
    if (packet.header.data_length < 0 || static_cast<size_t>(packet.header.data_length) > body_length)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Invalid data length {} in a packet of length {} from HDFS", packet.header.data_length, payload_length);

    packet.checksums = readReceivedSize(in, body_length - packet.header.data_length);
    packet.data = readReceivedSize(in, packet.header.data_length);
    return packet;
}

/// The same layout as `DFSPacket.writeTo` and `PacketHeader.putInBuffer` in Hadoop.
String serializePacket(const PacketHeader & header, ChecksumType checksum_type, UInt32 bytes_per_checksum, std::string_view data)
{
    String serialized_header;
    ProtobufWireWriter writer(serialized_header);
    header.serialize(writer);

    String checksums;
    computeChecksums(checksum_type, bytes_per_checksum, header.offset_in_block, data, checksums);

    String result;
    result.resize(6);
    unalignedStoreBigEndian<UInt32>(result.data(), static_cast<UInt32>(4 + checksums.size() + data.size()));
    unalignedStoreBigEndian<UInt16>(result.data() + 4, static_cast<UInt16>(serialized_header.size()));
    result += serialized_header;
    result += checksums;
    result.append(data);
    return result;
}

}

}
