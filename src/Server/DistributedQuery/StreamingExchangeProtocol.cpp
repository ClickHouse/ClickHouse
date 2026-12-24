#include <Server/DistributedQuery/StreamingExchangeProtocol.h>

#include <Columns/ColumnString.h>
#include <Common/Exception.h>
#include <Common/ProfileEvents.h>
#include <Common/Stopwatch.h>
#include <Compression/CompressedReadBuffer.h>
#include <Compression/CompressedWriteBuffer.h>
#include <Core/Block.h>
#include <Core/DistributedExecutionFormats.h>
#include <Core/ProtocolDefines.h>
#include <DataTypes/DataTypeString.h>
#include <Formats/FormatSettings.h>
#include <Formats/NativeReader.h>
#include <Formats/NativeWriter.h>
#include <IO/ReadBufferFromMemory.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <Processors/Chunk.h>
#include <Processors/Transforms/AggregatingTransform.h>
#include <Poco/Net/NetException.h>
#include <Poco/Net/StreamSocket.h>

#include <algorithm>
#include <atomic>
#include <climits>
#include <cerrno>
#include <cstddef>
#include <cstring>

namespace ProfileEvents
{
    extern const Event StreamingExchangeSerializedBytes;
    extern const Event StreamingExchangeSerializeMicroseconds;
    extern const Event StreamingExchangeDeserializeMicroseconds;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int EXCHANGE_PEER_DISCONNECTED;
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
    extern const int UNEXPECTED_PACKET_FROM_CLIENT;
}

/// Every formats version stays reachable, so the exchange protocol of each must be one this server speaks.
static consteval bool exchangeProtocolVersionsAreSupported()
{
    for (UInt64 version = DistributedExecutionFormatsVersion::min; version <= DistributedExecutionFormatsVersion::max; ++version)
    {
        const UInt64 protocol_version = DistributedExecutionFormatsVersion(version).exchangeProtocolVersion();
        if (protocol_version < StreamingExchangeProtocol::MIN_SUPPORTED_PROTOCOL_VERSION || protocol_version > StreamingExchangeProtocol::PROTOCOL_VERSION)
            return false;
    }
    return true;
}
static_assert(exchangeProtocolVersionsAreSupported());

namespace StreamingExchangeProtocol
{

namespace
{
    std::atomic<UInt64> socket_sndbuf{0};
    std::atomic<UInt64> socket_rcvbuf{0};
}

/// Every reader and writer of the protocol is given the version of its stream, so a version this build does not speak fails here.
static void checkProtocolVersion(UInt64 protocol_version)
{
    if (protocol_version < MIN_SUPPORTED_PROTOCOL_VERSION || protocol_version > PROTOCOL_VERSION)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Streaming exchange protocol version {} is not between {} and {}",
            protocol_version, MIN_SUPPORTED_PROTOCOL_VERSION, PROTOCOL_VERSION);
}

UInt64 SourceHelloBody::readVersion(ReadBuffer & in)
{
    UInt64 version = 0;
    readIntBinary(version, in);
    return version;
}

void SourceHelloBody::readAfterVersion(ReadBuffer & in)
{
    checkProtocolVersion(source_version);
    readStringBinary(query_id, in);
    readStringBinary(stream_name, in);
    readStringBinary(auth_token, in);
}

void SourceHelloBody::write(WriteBuffer & out) const
{
    writeIntBinary(source_version, out);
    writeStringBinary(query_id, out);
    writeStringBinary(stream_name, out);
    writeStringBinary(auth_token, out);
}

void SinkHelloBody::read(ReadBuffer & in)
{
    readIntBinary(sink_version, in);
}

void SinkHelloBody::write(WriteBuffer & out) const
{
    writeIntBinary(sink_version, out);
}

namespace
{
    /// The errors `recv` and `send` report when the other side of an established connection is gone.
    bool isPeerGoneError(int socket_errno)
    {
        return socket_errno == ECONNRESET || socket_errno == ECONNABORTED || socket_errno == EPIPE
            || socket_errno == ENETRESET || socket_errno == ENOTCONN || socket_errno == ETIMEDOUT;
    }
}

size_t writeDataPacket(
    const Chunk & chunk, const SharedHeader & header, WriteBuffer & out, const CompressionCodecPtr & codec,
    const DistributedExecutionFormatsVersion & formats, NativeWriterTypeCache * type_cache)
{
    checkProtocolVersion(formats.exchangeProtocolVersion());
    Stopwatch watch;
    const size_t packet_offset = out.count();
    PacketHeader packet_header{.packet_type = PacketType::Data, .bytes_size = 0};
    out.write(reinterpret_cast<const char *>(&packet_header), sizeof(packet_header));

    /// Only `writeEndOfStreamPacket` sets the end-of-stream flag: a chunk without rows and columns is
    /// data too, and written as the marker it would end the stream early.
    auto agg_info = chunk.getChunkInfos().get<AggregatedChunkInfo>();
    UInt64 flags = 0;
    if (agg_info)
        flags |= 2;
    writeVarUInt(flags, out);
    writeVarUInt(chunk.getNumRows(), out);
    writeVarUInt(chunk.getNumColumns(), out);
    /// chunk_num has no BlockInfo field; carry it in the exchange framing so memory-bound merging
    /// can restore chunk order on the receiver.
    if (agg_info)
        writeVarUInt(agg_info->chunk_num, out);

    if (chunk.getNumColumns() > 0)
    {
        /// A chunk can be much smaller than the default buffer of 1 MiB, and a task can send thousands of such chunks.
        /// The buffer starts at the size of the chunk plus room for the block header (the names and types of the columns),
        /// so a chunk that fits is one compressed frame. The buffer grows if the serialized chunk is larger.
        const size_t initial_buffer_size = chunk.bytes() + DBMS_DEFAULT_INITIAL_ADAPTIVE_BUFFER_SIZE;
        /// Every compressed frame names its codec, so the receiver decodes whatever codec the sender chose.
        CompressedWriteBuffer compressed_buf(
            out, codec, DBMS_DEFAULT_BUFFER_SIZE, /*use_adaptive_buffer_size_=*/ true, initial_buffer_size);
        try
        {
            NativeWriter writer(compressed_buf, formats.nativeRevision(), header, /*format_settings_=*/ std::nullopt,
                /*remove_low_cardinality_=*/ false, /*index_=*/ nullptr, /*initial_size_of_file_=*/ 0, type_cache);
            Block block = header->cloneWithColumns(chunk.getColumns());
            /// Carry the remaining aggregation metadata in block.info, the same way partial-aggregation
            /// results are transported for distributed/parallel reads.
            if (agg_info)
            {
                block.info.bucket_num = agg_info->bucket_num;
                block.info.is_overflows = agg_info->is_overflows;
                block.info.out_of_order_buckets = agg_info->out_of_order_buckets;
            }
            writer.write(block);
            writer.flush();
            compressed_buf.finalize();
            ProfileEvents::increment(ProfileEvents::StreamingExchangeSerializedBytes, compressed_buf.count());
        }
        catch (...)
        {
            compressed_buf.cancel();
            throw;
        }
    }

    ProfileEvents::increment(ProfileEvents::StreamingExchangeSerializeMicroseconds, watch.elapsedMicroseconds());
    return packet_offset;
}

size_t writeEndOfStreamPacket(WriteBuffer & out, const DistributedExecutionFormatsVersion & formats)
{
    checkProtocolVersion(formats.exchangeProtocolVersion());
    /// The body is three one-byte varints: the end-of-stream flag, no rows, no columns.
    constexpr UInt64 body_bytes = 3;
    const size_t packet_offset = out.count();
    PacketHeader packet_header{.packet_type = PacketType::Data, .bytes_size = body_bytes};
    out.write(reinterpret_cast<const char *>(&packet_header), sizeof(packet_header));
    writeVarUInt(1, out);
    writeVarUInt(0, out);
    writeVarUInt(0, out);
    chassert(out.count() - packet_offset == sizeof(packet_header) + body_bytes);
    return packet_offset;
}

void finishDataPacket(char * packet, size_t packet_bytes)
{
    const size_t packet_data_size = packet_bytes - sizeof(PacketHeader);

    /// The receiver rejects Data packets above this limit; fail here with a clear, local error
    /// instead of sending one the peer would reject. Splitting large chunks is not implemented yet.
    if (packet_data_size > MAX_DATA_PACKET_BODY_BYTES)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "Exchange data packet of {} bytes exceeds the maximum {}; splitting large chunks is not implemented",
            packet_data_size, MAX_DATA_PACKET_BODY_BYTES);

    /// memcpy: the header may sit at an unaligned offset of the buffer.
    static_assert(sizeof(PacketHeader::bytes_size) == sizeof(packet_data_size));
    memcpy(packet + offsetof(PacketHeader, bytes_size), &packet_data_size, sizeof(packet_data_size));
}

const SharedHeader & packetStreamHeader()
{
    static const SharedHeader header = std::make_shared<const Block>(
        Block{ColumnWithTypeAndName(ColumnString::create(), make_intrusive<DataTypeString>(), "__streaming_exchange_packet")});
    return header;
}

DataPacketPrefix readDataPacketPrefix(
    const char * body, size_t body_size, const String & stream_name, const DistributedExecutionFormatsVersion & formats)
{
    checkProtocolVersion(formats.exchangeProtocolVersion());
    ReadBufferFromMemory in(body, body_size);
    UInt64 flags = 0;
    readVarUInt(flags, in);
    DataPacketPrefix prefix;
    prefix.end_of_stream = flags & 1;
    readVarUInt(prefix.num_rows, in);
    UInt64 num_columns = 0;
    readVarUInt(num_columns, in);
    if (flags & 2)
    {
        UInt64 chunk_num = 0;
        readVarUInt(chunk_num, in);
    }

    if (prefix.end_of_stream && (flags != 1 || prefix.num_rows != 0 || num_columns != 0 || !in.eof()))
        throw Exception(ErrorCodes::UNEXPECTED_PACKET_FROM_CLIENT,
            "Final data packet on exchange stream {} is not the empty end-of-stream marker: flags 0x{:x}, {} rows, {} columns, {} bytes after the fields",
            stream_name, flags, prefix.num_rows, num_columns, in.available());
    return prefix;
}

DataPacket readDataPacketBody(
    ReadBuffer & body, const Block & header, const String & stream_name, const DistributedExecutionFormatsVersion & formats,
    NativeReaderTypeCache * type_cache)
{
    checkProtocolVersion(formats.exchangeProtocolVersion());
    UInt64 flags = 0;
    readVarUInt(flags, body);
    const bool end_of_stream = flags & 1;
    const bool has_aggregated_chunk_info = flags & 2;
    UInt64 num_rows = 0;
    readVarUInt(num_rows, body);
    UInt64 num_columns = 0;
    readVarUInt(num_columns, body);
    UInt64 chunk_num = 0;
    if (has_aggregated_chunk_info)
        readVarUInt(chunk_num, body);

    /// The end-of-stream packet is the flag alone: no chunk number, no rows, no columns, nothing
    /// after the fields. Anything else in it would be dropped once the stream is finished, so reject
    /// it as a protocol violation. `readDataPacketPrefix` applies the same rule.
    if (end_of_stream && (flags != 1 || num_rows != 0 || num_columns != 0 || !body.eof()))
        throw Exception(ErrorCodes::UNEXPECTED_PACKET_FROM_CLIENT,
            "Final data packet on exchange stream {} is not the empty end-of-stream marker: flags 0x{:x}, {} rows, {} columns, {} bytes after the fields",
            stream_name, flags, num_rows, num_columns, body.available());

    /// A data packet must carry exactly the header's columns, or values would be dropped while the
    /// row count is kept. A header-less stream (e.g. SELECT count()) sends rows with zero columns.
    if (num_rows != 0 && num_columns != header.columns())
        throw Exception(ErrorCodes::UNEXPECTED_PACKET_FROM_CLIENT,
            "Data packet on exchange stream {} carries {} rows with {} columns, but the stream header has {} columns",
            stream_name, num_rows, num_columns, header.columns());

    DataPacket packet;
    packet.end_of_stream = end_of_stream;
    if (num_columns != 0)
    {
        Stopwatch watch;
        CompressedReadBuffer compressed_buf(body);
        NativeReader reader(compressed_buf, header, formats.nativeRevision(), /*format_settings_=*/ std::nullopt,
            /*block_missing_values_=*/ nullptr, type_cache);
        Block block = reader.read();
        ProfileEvents::increment(ProfileEvents::StreamingExchangeDeserializeMicroseconds, watch.elapsedMicroseconds());
        packet.chunk = Chunk(block.getColumns(), num_rows);
        if (has_aggregated_chunk_info)
        {
            auto info = std::make_shared<AggregatedChunkInfo>();
            info->bucket_num = block.info.bucket_num;
            info->is_overflows = block.info.is_overflows;
            info->out_of_order_buckets = block.info.out_of_order_buckets;
            info->chunk_num = chunk_num;
            packet.chunk.getChunkInfos().add(std::move(info));
        }
    }
    else if (num_rows == 0)
        packet.chunk = Chunk(header.cloneEmptyColumns(), 0);
    else
        packet.chunk = Chunk(Columns{}, num_rows);
    return packet;
}

String describePeer(const Poco::Net::StreamSocket & socket)
{
    try
    {
        return socket.peerAddress().toString();
    }
    catch (const Poco::Exception &)
    {
        return "unknown peer";
    }
}

void throwSocketError(int socket_errno, const Poco::Net::StreamSocket & socket, const String & what)
{
    if (isPeerGoneError(socket_errno))
        throw Exception(ErrorCodes::EXCHANGE_PEER_DISCONNECTED, "Failed to {} ({}), errno {}", what, describePeer(socket), socket_errno);
    throw Poco::Net::NetException(fmt::format("Failed to {} ({}), errno {}", what, describePeer(socket), socket_errno));
}

void rethrowSocketException(const Poco::Net::StreamSocket & socket, const String & what)
{
    try
    {
        throw;
    }
    catch (const Poco::IOException & e)
    {
        if (!isPeerGoneError(e.code()))
            throw;
        throw Exception(ErrorCodes::EXCHANGE_PEER_DISCONNECTED, "Failed to {} ({}): {}", what, describePeer(socket), e.displayText());
    }
    catch (const Poco::TimeoutException & e)
    {
        /// The kernel's connection timeout (`ETIMEDOUT`: the peer stopped answering) comes as a timeout
        /// exception carrying that errno. A deadline that ran out carries `EAGAIN` and stays a timeout.
        if (e.code() != ETIMEDOUT)
            throw;
        throw Exception(ErrorCodes::EXCHANGE_PEER_DISCONNECTED, "Failed to {} ({}), connection timed out", what, describePeer(socket));
    }
}

ssize_t tryReceive(Poco::Net::StreamSocket & socket, char * buffer, size_t size, const String & description)
{
    /// Poco's receiveBytes takes int. Cap the request at INT_MAX so a >2 GiB buffer
    /// (the data-path body is sized by an untrusted peer) does not wrap negative.
    const int chunk = static_cast<int>(std::min<size_t>(size, INT_MAX));
    while (true)
    {
        ssize_t received = 0;
        try
        {
            received = socket.receiveBytes(buffer, chunk);
        }
        catch (const Poco::Exception &)
        {
            rethrowSocketException(socket, "receive " + description);
        }
        if (received > 0)
            return received;
        if (received == 0)
            return -1;

        const int last_error = errno;
        if (last_error == EINTR)
            continue;
        if (last_error == EAGAIN || last_error == EWOULDBLOCK)
            return 0;
        throwSocketError(last_error, socket, "receive " + description);
    }
}

void sendAll(Poco::Net::StreamSocket & socket, const char * buffer, size_t size, const String & description)
{
    size_t position = 0;
    while (position < size)
    {
        const int chunk = static_cast<int>(std::min<size_t>(size - position, INT_MAX));
        int sent = 0;
        try
        {
            sent = socket.sendBytes(buffer + position, chunk);
        }
        catch (const Poco::Exception &)
        {
            rethrowSocketException(socket, "send " + description);
        }
        if (sent >= 0)
        {
            position += sent;
            continue;
        }

        const int last_error = errno;
        if (last_error == EINTR)
            continue;
        throwSocketError(last_error, socket, "send " + description);
    }
}

void applySocketBufferSizes(Poco::Net::StreamSocket & socket)
{
    if (const UInt64 sndbuf = socket_sndbuf.load(std::memory_order_relaxed); sndbuf > 0)
        socket.setSendBufferSize(static_cast<int>(sndbuf));
    if (const UInt64 rcvbuf = socket_rcvbuf.load(std::memory_order_relaxed); rcvbuf > 0)
        socket.setReceiveBufferSize(static_cast<int>(rcvbuf));
}

void validateSocketBufferSizes(UInt64 sndbuf, UInt64 rcvbuf)
{
    if (sndbuf > static_cast<UInt64>(INT_MAX) || rcvbuf > static_cast<UInt64>(INT_MAX))
    {
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "`streaming_exchange_sndbuf` and `streaming_exchange_rcvbuf` must not exceed {}",
            INT_MAX);
    }
}

void setSocketBufferSizes(UInt64 sndbuf, UInt64 rcvbuf)
{
    socket_sndbuf.store(sndbuf, std::memory_order_relaxed);
    socket_rcvbuf.store(rcvbuf, std::memory_order_relaxed);
}

SocketBufferSizes getSocketBufferSizes()
{
    SocketBufferSizes sizes;
    sizes.sndbuf = socket_sndbuf.load(std::memory_order_relaxed);
    sizes.rcvbuf = socket_rcvbuf.load(std::memory_order_relaxed);
    return sizes;
}

}
}
