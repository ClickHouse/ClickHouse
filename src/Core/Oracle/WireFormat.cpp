#include <Core/Oracle/WireFormat.h>

#include <IO/ReadHelpers.h>
#include <IO/WriteBuffer.h>
#include <IO/WriteHelpers.h>
#include <base/unaligned.h>

#include <limits>

namespace DB
{

namespace ErrorCodes
{
    extern const int INCORRECT_DATA;
    extern const int TOO_LARGE_STRING_SIZE;
}

namespace Oracle
{

namespace
{

/// The length byte of a universal integer: the number of bytes that follow and the sign.
struct UniversalLength
{
    UInt8 size;
    bool negative;
};

UniversalLength readUniversalLength(ReadBuffer & in, UInt8 max_size, bool allow_negative)
{
    const UInt8 byte = readUInt8(in);
    UniversalLength res{.size = static_cast<UInt8>(byte & 0x7f), .negative = (byte & 0x80) != 0};
    if (res.negative && !allow_negative)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected negative integer in a response of the Oracle server");
    if (res.size > max_size)
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "Too long integer in a response of the Oracle server: {} bytes, expected at most {}",
            static_cast<UInt32>(res.size), static_cast<UInt32>(max_size));
    return res;
}

UInt64 readUniversalUnsigned(ReadBuffer & in, UInt8 max_size)
{
    const auto length = readUniversalLength(in, max_size, false);
    if (length.size == 0)
        return 0;
    char bytes[8];
    in.readStrict(bytes, length.size);
    return unalignedLoadBigEndian<UInt64>(bytes, length.size);
}

Int64 readUniversalSigned(ReadBuffer & in, UInt8 max_size)
{
    const auto length = readUniversalLength(in, max_size, true);
    if (length.size == 0)
        return 0;
    char bytes[8];
    in.readStrict(bytes, length.size);
    /// The magnitude has at most four bytes here, so that the negation cannot overflow.
    const Int64 magnitude = static_cast<Int64>(unalignedLoadBigEndian<UInt64>(bytes, length.size));
    return length.negative ? -magnitude : magnitude;
}

void writeUniversal(WriteBuffer & out, UInt64 value)
{
    if (value == 0)
    {
        writeUInt8(out, 0);
    }
    else if (value <= std::numeric_limits<UInt8>::max())
    {
        writeUInt8(out, 1);
        writeUInt8(out, static_cast<UInt8>(value));
    }
    else if (value <= std::numeric_limits<UInt16>::max())
    {
        writeUInt8(out, 2);
        writeUInt16BE(out, static_cast<UInt16>(value));
    }
    else if (value <= std::numeric_limits<UInt32>::max())
    {
        writeUInt8(out, 4);
        writeUInt32BE(out, static_cast<UInt32>(value));
    }
    else
    {
        writeUInt8(out, 8);
        writeUInt64BE(out, value);
    }
}

}

UInt8 readUInt8(ReadBuffer & in)
{
    char c = 0;
    in.readStrict(c);
    return static_cast<UInt8>(c);
}

UInt16 readUInt16BE(ReadBuffer & in)
{
    char bytes[2];
    in.readStrict(bytes, sizeof(bytes));
    return unalignedLoadBigEndian<UInt16>(bytes);
}

UInt16 readUInt16LE(ReadBuffer & in)
{
    char bytes[2];
    in.readStrict(bytes, sizeof(bytes));
    return unalignedLoadLittleEndian<UInt16>(bytes);
}

UInt32 readUInt32BE(ReadBuffer & in)
{
    char bytes[4];
    in.readStrict(bytes, sizeof(bytes));
    return unalignedLoadBigEndian<UInt32>(bytes);
}

UInt16 readUB2(ReadBuffer & in)
{
    return static_cast<UInt16>(readUniversalUnsigned(in, 2));
}

UInt32 readUB4(ReadBuffer & in)
{
    return static_cast<UInt32>(readUniversalUnsigned(in, 4));
}

UInt64 readUB8(ReadBuffer & in)
{
    return readUniversalUnsigned(in, 8);
}

Int16 readSB2(ReadBuffer & in)
{
    return static_cast<Int16>(readUniversalSigned(in, 2));
}

Int32 readSB4(ReadBuffer & in)
{
    return static_cast<Int32>(readUniversalSigned(in, 4));
}

void skipBytes(ReadBuffer & in, size_t size)
{
    in.ignore(size);
}

bool readBytes(ReadBuffer & in, StringWithMemoryTracking & out, size_t max_size)
{
    return readBytesInPieces(in, max_size, [&](const char * data, size_t size) { out.append(data, size); });
}

void skipBytesWithLength(ReadBuffer & in)
{
    readBytesInPieces(in, std::numeric_limits<size_t>::max(), [](const char *, size_t) {});
}

bool readBytesWithUB4Length(ReadBuffer & in, StringWithMemoryTracking & out, size_t max_size)
{
    if (readUB4(in) == 0)
        return false;
    return readBytes(in, out, max_size);
}

void skipBytesWithUB4Length(ReadBuffer & in)
{
    if (readUB4(in) != 0)
        skipBytesWithLength(in);
}

void writeUInt8(WriteBuffer & out, UInt8 value)
{
    out.write(static_cast<char>(value));
}

void writeUInt16BE(WriteBuffer & out, UInt16 value)
{
    char bytes[2];
    unalignedStoreBigEndian<UInt16>(bytes, value);
    out.write(bytes, sizeof(bytes));
}

void writeUInt16LE(WriteBuffer & out, UInt16 value)
{
    char bytes[2];
    unalignedStoreLittleEndian<UInt16>(bytes, value);
    out.write(bytes, sizeof(bytes));
}

void writeUInt32BE(WriteBuffer & out, UInt32 value)
{
    char bytes[4];
    unalignedStoreBigEndian<UInt32>(bytes, value);
    out.write(bytes, sizeof(bytes));
}

void writeUInt64BE(WriteBuffer & out, UInt64 value)
{
    char bytes[8];
    unalignedStoreBigEndian<UInt64>(bytes, value);
    out.write(bytes, sizeof(bytes));
}

void writeUB2(WriteBuffer & out, UInt16 value)
{
    writeUniversal(out, value);
}

void writeUB4(WriteBuffer & out, UInt32 value)
{
    writeUniversal(out, value);
}

void writeUB8(WriteBuffer & out, UInt64 value)
{
    writeUniversal(out, value);
}

void writeBytesWithLength(WriteBuffer & out, std::string_view value)
{
    if (value.size() <= LENGTH_MAX_SHORT)
    {
        writeUInt8(out, static_cast<UInt8>(value.size()));
        out.write(value.data(), value.size());
        return;
    }

    writeUInt8(out, LENGTH_LONG_INDICATOR);
    while (!value.empty())
    {
        const std::string_view chunk = value.substr(0, CHUNK_SIZE);
        writeUB4(out, static_cast<UInt32>(chunk.size()));
        out.write(chunk.data(), chunk.size());
        value.remove_prefix(chunk.size());
    }
    writeUB4(out, 0);
}

void writeBytesWithTwoLengths(WriteBuffer & out, std::string_view value)
{
    if (value.size() > std::numeric_limits<UInt32>::max())
        throw Exception(ErrorCodes::TOO_LARGE_STRING_SIZE, "Too long value for the Oracle server: {} bytes", value.size());
    writeUB4(out, static_cast<UInt32>(value.size()));
    if (!value.empty())
        writeBytesWithLength(out, value);
}

}

}
