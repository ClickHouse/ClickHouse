#pragma once

#include <Core/Oracle/Protocol.h>
#include <Common/Exception.h>
#include <Common/StringWithMemoryTracking.h>
#include <IO/ReadBuffer.h>
#include <base/types.h>

#include <algorithm>
#include <string_view>

namespace DB
{

class WriteBuffer;

namespace ErrorCodes
{
    extern const int ATTEMPT_TO_READ_AFTER_EOF;
    extern const int TOO_LARGE_STRING_SIZE;
}

/** Encoding of the primitive values of the TTC layer of the Oracle Net protocol.
  *
  * Integers are sent either with a fixed width (big endian, in a few places little endian), or in the
  * "universal" form: a length byte followed by that many bytes of the value in big endian order, where
  * the high bit of the length byte is the sign.
  *
  * Byte strings are sent with a length byte in front. The value 254 instead of a length starts a sequence of
  * chunks, each with a universal 32-bit length in front, that ends with a chunk of zero length. The values 0
  * and 255 denote an empty value (`NULL`).
  *
  * Every length that comes from the server is checked against a limit given by the caller, and memory is
  * allocated only for the bytes that have really arrived.
  */
namespace Oracle
{

UInt8 readUInt8(ReadBuffer & in);
UInt16 readUInt16BE(ReadBuffer & in);
UInt16 readUInt16LE(ReadBuffer & in);
UInt32 readUInt32BE(ReadBuffer & in);

/// Universal integers.
UInt16 readUB2(ReadBuffer & in);
UInt32 readUB4(ReadBuffer & in);
UInt64 readUB8(ReadBuffer & in);
Int16 readSB2(ReadBuffer & in);
Int32 readSB4(ReadBuffer & in);

void skipBytes(ReadBuffer & in, size_t size);

/// Reads the length byte of a byte string and calls `consume(const char * data, size_t size)` for every piece
/// of the value, without accumulating it. Returns false if the value is empty (`NULL`).
/// Throws if the value is longer than `max_size`.
template <typename Consume>
bool readBytesInPieces(ReadBuffer & in, size_t max_size, Consume && consume)
{
    auto read_piece = [&](size_t size, size_t & total)
    {
        if (size > max_size - total)
            throw Exception(ErrorCodes::TOO_LARGE_STRING_SIZE,
                "Too long value in a response of the Oracle server: more than {} bytes", max_size);
        total += size;
        while (size)
        {
            if (in.eof())
                throw Exception(ErrorCodes::ATTEMPT_TO_READ_AFTER_EOF, "Unexpected end of a response of the Oracle server");
            const size_t piece = std::min<size_t>(size, in.available());
            consume(in.position(), piece);
            in.position() += piece;
            size -= piece;
        }
    };

    const UInt8 length = readUInt8(in);
    if (length == 0 || length == LENGTH_NULL_INDICATOR)
        return false;

    size_t total = 0;
    if (length != LENGTH_LONG_INDICATOR)
    {
        read_piece(length, total);
        return true;
    }

    while (true)
    {
        const UInt32 chunk_size = readUB4(in);
        if (chunk_size == 0)
            break;
        read_piece(chunk_size, total);
    }
    return true;
}

/// Reads a byte string with a length in front. The string is appended to `out`; returns false if the
/// value is empty (`NULL`). Throws if the value is longer than `max_size`.
bool readBytes(ReadBuffer & in, StringWithMemoryTracking & out, size_t max_size);

/// Skips a byte string with a length in front.
void skipBytesWithLength(ReadBuffer & in);

/// A universal 32-bit length, and if it is not zero, a byte string with a length in front.
bool readBytesWithUB4Length(ReadBuffer & in, StringWithMemoryTracking & out, size_t max_size);
void skipBytesWithUB4Length(ReadBuffer & in);

void writeUInt8(WriteBuffer & out, UInt8 value);
void writeUInt16BE(WriteBuffer & out, UInt16 value);
void writeUInt16LE(WriteBuffer & out, UInt16 value);
void writeUInt32BE(WriteBuffer & out, UInt32 value);
void writeUInt64BE(WriteBuffer & out, UInt64 value);

void writeUB2(WriteBuffer & out, UInt16 value);
void writeUB4(WriteBuffer & out, UInt32 value);
void writeUB8(WriteBuffer & out, UInt64 value);

/// A byte string with a length in front, in chunks if it is long.
void writeBytesWithLength(WriteBuffer & out, std::string_view value);

/// A universal 32-bit length, and if the value is not empty, the byte string with a length in front.
void writeBytesWithTwoLengths(WriteBuffer & out, std::string_view value);

}

}
