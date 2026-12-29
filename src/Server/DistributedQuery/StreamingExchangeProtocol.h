#pragma once

#include <base/types.h>
#include <Core/Block_fwd.h>
#include <Core/DistributedExecutionFormats.h>
#include <Formats/NativeReaderTypeCache.h>
#include <Formats/NativeWriterTypeCache.h>
#include <Processors/Chunk.h>

namespace Poco::Net
{
    class StreamSocket;
}

namespace DB
{

class ReadBuffer;
class WriteBuffer;
class ICompressionCodec;
using CompressionCodecPtr = std::shared_ptr<ICompressionCodec>;

namespace StreamingExchangeProtocol
{
    /// Wire-format version, bumped on any change to packet layouts. The source sends the version of the
    /// formats of its query in SourceHello, and the sink answers in it if it is between
    /// `MIN_SUPPORTED_PROTOCOL_VERSION` and its own. Every reader and writer of the packets takes the
    /// version of its stream (`DistributedExecutionFormatsVersion::exchangeProtocolVersion`), so a layout change
    /// branches on it. Version 3 carries a `auth_token` in `SourceHelloBody` for authenticating the
    /// connecting source (empty when authentication is not used).
    static constexpr UInt64 PROTOCOL_VERSION = 3;
    static constexpr UInt64 MIN_SUPPORTED_PROTOCOL_VERSION = 3;

    /// Sanity cap for the body of a Hello packet.
    static constexpr UInt64 MAX_HELLO_BODY_BYTES = 64 * 1024;

    /// The size of the Data packets a sender makes: a larger chunk is sent as several packets, each
    /// with a range of its rows. See `StreamingExchangeSerializingTransform` for the larger packets.
    static constexpr UInt64 TARGET_DATA_PACKET_BODY_BYTES = 16ULL * 1024 * 1024;

    /// The largest body of a Data packet, by default: the default of the setting
    /// `distributed_plan_exchange_max_packet_bytes`, and the fixed limit of versions without it.
    static constexpr UInt64 DEFAULT_MAX_DATA_PACKET_BODY_BYTES = 256ULL * 1024 * 1024;

    /// Per-recv/send timeout applied to the Hello exchange on the server side.
    /// The handshake runs inline on the accept thread, so a silent peer must not
    /// hold it indefinitely.
    static constexpr int HELLO_TIMEOUT_SECONDS = 10;

    /// Packet types between StreamingExchangeSink and StreamingExchangeSource.
    /// SourceHello/SinkHello magic numbers were changed when framing was introduced,
    /// so peers on the older unframed handshake fail with UNEXPECTED_PACKET_FROM_CLIENT.
    enum PacketType : UInt64
    {
        SourceHello = 0x0004e110,   /// Sent by source to sink when initiating connection
        SinkHello   = 0x1004e110,   /// Response from sink to source
        Data        = 0x0000da7a,   /// Data packet
        NoMoreDataNeeded  = 0x00a11fed, /// Sent by source to sink when no more data is needed; not framed by PacketHeader
    };

    /// Packet header used by Data, SourceHello, and SinkHello packets. Contains size in bytes
    /// of the whole serialized body. This allows to first read full packet from the socket with
    /// non-blocking reads and epoll and then deserialize the body from memory buffer to also avoid blocking.
    struct PacketHeader
    {
        UInt64 packet_type;
        UInt64 bytes_size;  /// Size of the packet body (does not include this header)
    };

    /// Wire format of the SourceHello body. The version is read first and must be one this node
    /// supports; the rest of the body is parsed only after that check, so a peer at another
    /// version never has its (possibly differently-laid-out) body parsed further.
    struct SourceHelloBody
    {
        UInt64 source_version = 0;
        String query_id;
        String stream_name;
        /// Auth token for authenticating the source; empty when the source has none.
        String auth_token;

        static UInt64 readVersion(ReadBuffer & in);
        /// Reads the fields after the version in the layout of `source_version`.
        void readAfterVersion(ReadBuffer & in);
        void write(WriteBuffer & out) const;
    };

    /// Wire format of the SinkHello body. Currently carries the sink's protocol version
    /// so the source can produce a precise diagnostic on a mismatch.
    struct SinkHelloBody
    {
        UInt64 sink_version = 0;

        void read(ReadBuffer & in);
        void write(WriteBuffer & out) const;
    };

    /// Appends one Data packet for `chunk` to `out`: the packet header, the flags, the row and column
    /// counts, the aggregation chunk number when the chunk carries one, and the Native block with the
    /// columns of `header` compressed with `codec`. A chunk without rows or columns is a data packet
    /// too; only `writeEndOfStreamPacket` ends the stream. The body size in the packet header is known
    /// only after the block is serialized; the caller fills it in with `finishDataPacket` once it can
    /// address the written bytes. Returns the offset of the packet in `out`. The packet is written in the
    /// layout of `formats.exchangeProtocolVersion()` and the block at `formats.nativeRevision()`. A sender
    /// passes its own `type_cache` with every packet, so that the type name and the serialization of each
    /// column type are made only once (see `NativeWriterTypeCache`).
    size_t writeDataPacket(
        const Chunk & chunk, const SharedHeader & header, WriteBuffer & out, const CompressionCodecPtr & codec,
        const DistributedExecutionFormatsVersion & formats, NativeWriterTypeCache * type_cache = nullptr);

    /// Appends the end-of-stream packet to `out`: the end-of-stream flag, no rows, no columns and
    /// nothing else. The packet is complete, its header carries the body size. Returns the offset of
    /// the packet in `out`.
    size_t writeEndOfStreamPacket(WriteBuffer & out, const DistributedExecutionFormatsVersion & formats);

    /// Writes the body size into the header of the packet that starts at `packet` and is
    /// `packet_bytes` long in total. The caller keeps the body within the limit of the receiver.
    void finishDataPacket(char * packet, size_t packet_bytes);

    /// The header of a stream of packets: one `String` column with one packet per row. The
    /// serializer and a source that hands out packets output it; the deserializer takes it.
    const SharedHeader & packetStreamHeader();

    /// The fields of a Data packet body that come before the block, read without deserializing the
    /// block. A source that hands packets on drops the end-of-stream marker after this read, so the
    /// marker is checked completely here: the end-of-stream flag alone, no rows, no columns and
    /// nothing after the fields.
    struct DataPacketPrefix
    {
        bool end_of_stream = false;
        UInt64 num_rows = 0;
    };
    DataPacketPrefix readDataPacketPrefix(
        const char * body, size_t body_size, const String & stream_name, const DistributedExecutionFormatsVersion & formats);

    /// One parsed Data packet body. The end-of-stream packet has a chunk without rows.
    struct DataPacket
    {
        Chunk chunk;
        bool end_of_stream = false;
    };
    /// Parses a Data packet body written by `writeDataPacket`: the flags, the counts, the aggregation
    /// chunk number and the compressed Native block with the columns of `header`. A final packet must
    /// be the empty end-of-stream marker, checked as in `readDataPacketPrefix`. `stream_name` is for
    /// messages. The packet is read in the layout of `formats.exchangeProtocolVersion()` and the block at
    /// `formats.nativeRevision()`. A receiver passes its own `type_cache` with every packet, so that the
    /// column types are parsed only once (see `NativeReaderTypeCache`).
    DataPacket readDataPacketBody(
        ReadBuffer & body, const Block & header, const String & stream_name, const DistributedExecutionFormatsVersion & formats,
        NativeReaderTypeCache * type_cache = nullptr);

    /// The peer address for messages; a socket whose peer is gone may not know it anymore.
    String describePeer(const Poco::Net::StreamSocket & socket);

    /// Throw for an errno from `recv` or `send`: `EXCHANGE_PEER_DISCONNECTED` when the other side of
    /// the connection is gone, a generic network error otherwise. `what` names the operation.
    [[noreturn]] void throwSocketError(int socket_errno, const Poco::Net::StreamSocket & socket, const String & what);

    /// For a catch block around `receiveBytes` or `sendBytes`: rethrows the in-flight Poco exception,
    /// as `EXCHANGE_PEER_DISCONNECTED` when the other side of the connection is gone.
    [[noreturn]] void rethrowSocketException(const Poco::Net::StreamSocket & socket, const String & what);

    /// Single receive that retries on EINTR. Returns the bytes read, 0 if the socket would block, or
    /// -1 if the peer closed its side. `description` labels the call site in the exception message.
    ssize_t tryReceive(Poco::Net::StreamSocket & socket, char * buffer, size_t size, const String & description);

    /// Send the whole buffer on a blocking socket, retrying on EINTR. A send that timed out stays a
    /// timeout: Poco reports it without the errno that would tell the send deadline from the kernel's
    /// connection timeout. `description` labels the call site in the exception message.
    void sendAll(Poco::Net::StreamSocket & socket, const char * buffer, size_t size, const String & description);

    /// Apply configured socket buffer sizes; zero leaves TCP autotuning enabled.
    void applySocketBufferSizes(Poco::Net::StreamSocket & socket);

    /// `setsockopt` takes `int`. Throw before the value is published.
    void validateSocketBufferSizes(UInt64 sndbuf, UInt64 rcvbuf);

    /// Publish buffer sizes for new connections. The caller has already validated them.
    void setSocketBufferSizes(UInt64 sndbuf, UInt64 rcvbuf);

    struct SocketBufferSizes
    {
        UInt64 sndbuf = 0;
        UInt64 rcvbuf = 0;
    };
    SocketBufferSizes getSocketBufferSizes();
}
}
