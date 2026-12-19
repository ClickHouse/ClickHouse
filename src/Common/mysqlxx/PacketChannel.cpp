#include <mysqlxx/PacketChannel.h>

#include <IO/ReadBufferFromMemory.h>
#include <IO/WriteBufferFromVector.h>
#include <IO/ZlibDeflatingWriteBuffer.h>
#include <IO/ZlibInflatingReadBuffer.h>
#include <Common/Exception.h>
#include <base/scope_guard.h>

#include <algorithm>
#include <cstring>


namespace DB::ErrorCodes
{
    extern const int CANNOT_DECOMPRESS;
    extern const int CANNOT_READ_ALL_DATA;
}

namespace mysqlxx
{

namespace
{

/// How much is asked from the transport at once, at least.
constexpr size_t read_portion = 65536;

/// A payload at least this large is sent from the memory of the caller instead of being copied to the output buffer.
constexpr size_t direct_write_threshold = 65536;

/// Buffers which grew beyond this are released between commands instead of being kept for the life of the connection.
constexpr size_t max_idle_buffer_size = 16 * 1024 * 1024;

/// The default compression level of zlib.
constexpr int compression_level = 6;

size_t readUInt24(const char * pos)
{
    const auto * bytes = reinterpret_cast<const uint8_t *>(pos);
    return static_cast<size_t>(bytes[0]) | (static_cast<size_t>(bytes[1]) << 8) | (static_cast<size_t>(bytes[2]) << 16);
}

void writeUInt24(char * pos, size_t value)
{
    pos[0] = static_cast<char>(value & 0xFF);
    pos[1] = static_cast<char>((value >> 8) & 0xFF);
    pos[2] = static_cast<char>((value >> 16) & 0xFF);
}

void releaseIfLarge(DB::PODArray<char> & buffer)
{
    if (buffer.capacity() > max_idle_buffer_size)
        DB::PODArray<char>().swap(buffer);
    else
        buffer.clear();
}

void inflate(const char * from, size_t from_size, char * to, size_t to_size)
{
    try
    {
        DB::ZlibInflatingReadBuffer in(
            std::make_unique<DB::ReadBufferFromMemory>(from, from_size), DB::CompressionMethod::Zlib, std::min(to_size, read_portion));
        in.readStrict(to, to_size);
        if (!in.eof())
            throw Exception("Error while uncompressing packet: it is longer than declared", CR_ERR_NET_UNCOMPRESS);
    }
    catch (const DB::Exception & e)
    {
        /// Only what means that the data is not a valid zlib stream of the declared size.
        if (e.code() != DB::ErrorCodes::CANNOT_DECOMPRESS && e.code() != DB::ErrorCodes::CANNOT_READ_ALL_DATA)
            throw;
        throw Exception("Error while uncompressing packet: " + e.message(), CR_ERR_NET_UNCOMPRESS);
    }
}

/// Appends the compressed data to `to`.
void deflate(const char * from, size_t from_size, DB::PODArray<char> & to)
{
    DB::WriteBufferFromVector<DB::PODArray<char>> out(to, DB::AppendModeTag{});
    DB::ZlibDeflatingWriteBuffer deflating(&out, DB::CompressionMethod::Zlib, compression_level, read_portion);
    deflating.write(from, from_size);
    deflating.finalize();
}

}


void PacketChannel::resetState()
{
    compression = false;
    max_packet_size = MAX_ALLOWED_PACKET;
    startCommand();
}

void PacketChannel::startCommand()
{
    sequence = 0;
    compressed_sequence = 0;

    /// The server sends nothing between commands, so whatever is left belongs to the previous one.
    input_pos = 0;
    compressed_input_pos = 0;
    releaseIfLarge(input);
    releaseIfLarge(compressed_input);
    releaseIfLarge(joined_payload);
    releaseIfLarge(output);
    releaseIfLarge(compressed_output);
}

void PacketChannel::readFromTransport(Buffer & buffer, size_t & pos, size_t size)
{
    const size_t available = buffer.size() - pos;
    if (available >= size)
        return;

    if (pos)
    {
        memmove(buffer.data(), buffer.data() + pos, available);
        buffer.resize(available);
        pos = 0;
    }

    while (buffer.size() < size)
    {
        const size_t old_size = buffer.size();
        const size_t portion = std::max(size - old_size, read_portion);
        buffer.resize(old_size + portion);

        size_t read_bytes = 0;
        SCOPE_EXIT(buffer.resize(old_size + read_bytes));
        read_bytes = transport.read(buffer.data() + old_size, portion);
    }
}

void PacketChannel::readCompressedPiece()
{
    readFromTransport(compressed_input, compressed_input_pos, COMPRESSED_PACKET_HEADER_SIZE);

    const char * header = compressed_input.data() + compressed_input_pos;
    const size_t compressed_size = readUInt24(header);
    compressed_sequence = static_cast<uint8_t>(header[3]) + 1;
    /// Zero if the piece is not compressed.
    const size_t uncompressed_size = readUInt24(header + 4);
    compressed_input_pos += COMPRESSED_PACKET_HEADER_SIZE;

    readFromTransport(compressed_input, compressed_input_pos, compressed_size);
    const char * body = compressed_input.data() + compressed_input_pos;
    compressed_input_pos += compressed_size;

    if (input_pos)
    {
        const size_t available = input.size() - input_pos;
        memmove(input.data(), input.data() + input_pos, available);
        input.resize(available);
        input_pos = 0;
    }

    if (!uncompressed_size)
    {
        input.insert(body, body + compressed_size);
        return;
    }

    const size_t old_size = input.size();
    input.resize(old_size + uncompressed_size);
    try
    {
        inflate(body, compressed_size, input.data() + old_size, uncompressed_size);
    }
    catch (...)
    {
        input.resize(old_size);
        throw;
    }
}

void PacketChannel::ensureInput(size_t size)
{
    if (!compression)
    {
        readFromTransport(input, input_pos, size);
        return;
    }

    while (input.size() - input_pos < size)
        readCompressedPiece();
}

std::string_view PacketChannel::readPacket()
{
    bool is_joined = false;
    while (true)
    {
        ensureInput(PACKET_HEADER_SIZE);
        const size_t size = readUInt24(input.data() + input_pos);
        sequence = static_cast<uint8_t>(input[input_pos + 3]) + 1;
        input_pos += PACKET_HEADER_SIZE;

        /// The size is checked before the memory for the payload is asked for.
        if (size > max_packet_size || (is_joined && joined_payload.size() + size > max_packet_size))
            throw Exception("Got packet bigger than 'max_allowed_packet'", CR_NET_PACKET_TOO_LARGE);

        ensureInput(size);
        const char * payload = input.data() + input_pos;
        input_pos += size;

        if (size < MAX_PACKET_PAYLOAD_SIZE && !is_joined)
            return {payload, size};

        /// The payload continues in the next packet.
        if (!is_joined)
        {
            joined_payload.clear();
            is_joined = true;
        }

        joined_payload.insert(payload, payload + size);
        if (size < MAX_PACKET_PAYLOAD_SIZE)
            return {joined_payload.data(), joined_payload.size()};
    }
}

void PacketChannel::append(const char * from, size_t size)
{
    if (!compression)
    {
        output.insert(from, from + size);
        return;
    }

    /// A piece of the compressed protocol is sent as soon as it is full, so that a large command
    /// is not kept in memory as a whole once more.
    while (size)
    {
        const size_t portion = std::min(size, MAX_PACKET_PAYLOAD_SIZE - output.size());
        output.insert(from, from + portion);
        from += portion;
        size -= portion;

        if (output.size() == MAX_PACKET_PAYLOAD_SIZE)
        {
            flushCompressed();
            output.clear();
        }
    }
}

void PacketChannel::writePacket(std::string_view head, std::string_view tail)
{
    const size_t total_size = head.size() + tail.size();
    size_t pos = 0;
    while (true)
    {
        const size_t size = std::min(total_size - pos, MAX_PACKET_PAYLOAD_SIZE);

        char header[PACKET_HEADER_SIZE];
        writeUInt24(header, size);
        header[3] = static_cast<char>(sequence);
        ++sequence;
        append(header, PACKET_HEADER_SIZE);

        size_t rest = size;
        if (pos < head.size())
        {
            const size_t from_head = std::min(rest, head.size() - pos);
            append(head.data() + pos, from_head);
            pos += from_head;
            rest -= from_head;
        }

        if (rest)
        {
            const char * from = tail.data() + (pos - head.size());
            if (!compression && rest >= direct_write_threshold)
            {
                flush();
                transport.write(from, rest);
            }
            else
                append(from, rest);
            pos += rest;
        }

        /// A payload which ends exactly at the boundary is followed by an empty packet.
        if (size < MAX_PACKET_PAYLOAD_SIZE)
            break;
    }
}

void PacketChannel::flushCompressed()
{
    size_t pos = 0;
    while (pos < output.size())
    {
        const size_t size = std::min(output.size() - pos, MAX_PACKET_PAYLOAD_SIZE);
        const char * from = output.data() + pos;
        pos += size;

        compressed_output.resize(COMPRESSED_PACKET_HEADER_SIZE);

        bool is_compressed = false;
        if (size >= MIN_COMPRESS_LENGTH)
        {
            deflate(from, size, compressed_output);
            is_compressed = compressed_output.size() - COMPRESSED_PACKET_HEADER_SIZE < size;
        }

        if (!is_compressed)
        {
            compressed_output.resize(COMPRESSED_PACKET_HEADER_SIZE);
            compressed_output.insert(from, from + size);
        }

        writeUInt24(compressed_output.data(), compressed_output.size() - COMPRESSED_PACKET_HEADER_SIZE);
        compressed_output[3] = static_cast<char>(compressed_sequence);
        ++compressed_sequence;
        writeUInt24(compressed_output.data() + 4, is_compressed ? size : 0);

        transport.write(compressed_output.data(), compressed_output.size());
    }
}

void PacketChannel::flush()
{
    if (output.empty())
        return;

    /// A connection of a pool lives long: it does not keep the memory of a large command.
    SCOPE_EXIT({
        releaseIfLarge(output);
        releaseIfLarge(compressed_output);
    });

    if (compression)
        flushCompressed();
    else
        transport.write(output.data(), output.size());
}

}
