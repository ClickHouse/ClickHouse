#pragma once

#include <cstdint>
#include <string_view>

#include <boost/noncopyable.hpp>

#include <Common/PODArray.h>
#include <mysqlxx/Protocol.h>
#include <mysqlxx/Transport.h>


namespace mysqlxx
{

/** Cuts the stream of a `Transport` into the packets of the MySQL protocol and back.
  *
  * A packet is a header (three bytes of the payload length and a sequence number) followed by the payload.
  * A payload of 2^24 - 1 bytes or more is split into several packets, the last of which is shorter than that.
  *
  * With the compressed protocol the stream of packets is additionally cut into pieces with a header of their own,
  * and every piece is compressed with zlib unless it is too short or does not get smaller.
  */
class PacketChannel : private boost::noncopyable
{
public:
    explicit PacketChannel(Transport & transport_) : transport(transport_) {}

    /// Forgets everything about the previous connection of the transport.
    void resetState();

    /// Starts a new command: the sequence numbers start from zero again.
    void startCommand();

    /// Reads a whole payload, joining it if it was split.
    /// The returned memory is owned by the channel and is valid until its next method is called.
    std::string_view readPacket();

    /// Puts a packet into the output buffer. The payload is `head` followed by `tail`.
    void writePacket(std::string_view head, std::string_view tail = {});

    /// Sends the output buffer.
    void flush();

    /// Both directions are compressed from now on.
    void enableCompression() { compression = true; }

    /// A payload which is larger is not read: an error is thrown instead.
    void setMaxPacketSize(size_t size) { max_packet_size = size; }

    /// The largest payload the client accepts: the default `max_allowed_packet` of MySQL and MariaDB clients.
    static constexpr size_t MAX_ALLOWED_PACKET = 1ULL << 30;

private:
    using Buffer = DB::PODArray<char>;

    /// Makes at least `size` bytes available in `buffer` after `pos`, reading from the transport.
    void readFromTransport(Buffer & buffer, size_t & pos, size_t size);
    /// Makes at least `size` bytes of the stream of packets available in `input` after `input_pos`.
    void ensureInput(size_t size);
    /// Reads a piece of the compressed protocol and appends its contents to `input`.
    void readCompressedPiece();
    /// Sends the output buffer as pieces of the compressed protocol.
    void flushCompressed();
    /// Adds to the output buffer.
    void append(const char * from, size_t size);

    Transport & transport;

    bool compression = false;
    size_t max_packet_size = MAX_ALLOWED_PACKET;
    uint8_t sequence = 0;
    uint8_t compressed_sequence = 0;

    /// The stream of packets, decompressed if needed. The bytes before `input_pos` have been consumed.
    Buffer input;
    size_t input_pos = 0;

    /// The stream of the transport when the compressed protocol is on.
    Buffer compressed_input;
    size_t compressed_input_pos = 0;

    /// A payload which was split into several packets.
    Buffer joined_payload;

    Buffer output;
    Buffer compressed_output;
};

}
