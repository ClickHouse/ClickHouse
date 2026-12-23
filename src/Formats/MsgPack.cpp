#include <Formats/MsgPack.h>

#include <Common/Exception.h>
#include <IO/WriteBuffer.h>

#include <limits>
#include <string_view>


namespace DB
{

namespace ErrorCodes
{
    extern const int INCORRECT_DATA;
    extern const int TOO_DEEP_RECURSION;
    extern const int TOO_LARGE_STRING_SIZE;
    extern const int TOO_LARGE_ARRAY_SIZE;
}

namespace MsgPack
{

void throwUnusedFormatByte()
{
    throw Exception(ErrorCodes::INCORRECT_DATA, "Error occurred while parsing msgpack data.");
}

bool ValueScanner::scan(const char * data, size_t size, size_t & offset)
{
    const char * end = data + size;
    while (true)
    {
        const char * begin = data + offset;
        ValueHeader header;
        if (!parseHeader(begin, end, header))
            return false;

        size_t value_size = header.size;
        if (hasPayload(header.kind))
        {
            if (header.length > static_cast<size_t>(end - begin) - header.size)
                return false;
            value_size += header.length;
        }
        else if (header.kind == ValueKind::Array || header.kind == ValueKind::Map)
        {
            /// The same limit as `max_parser_depth` for the nesting of arrays and maps in schema inference.
            if (max_depth && missing_items.size() >= max_depth)
                throw Exception(
                    ErrorCodes::TOO_DEEP_RECURSION,
                    "Too deep recursion while inferring the MsgPack schema: the nesting depth exceeds the limit ({}). "
                    "It can be raised with the setting 'max_parser_depth', but a very deep schema is rarely intentional",
                    max_depth);

            /// At most 2 * (2^32 - 1), no overflow.
            const UInt64 items = header.kind == ValueKind::Map ? header.length * 2 : header.length;
            if (items != 0)
            {
                missing_items.push_back(items);
                offset += header.size;
                continue;
            }
        }
        offset += value_size;

        /// A value is complete. It is an item of the innermost open array or map, which can be complete in turn.
        while (!missing_items.empty() && --missing_items.back() == 0)
            missing_items.pop_back();

        if (missing_items.empty())
            return true;
    }
}

namespace
{

/// The values of the headers: a format byte and a big-endian field.
template <typename T>
void writeFormatAndField(UInt8 format, T field, WriteBuffer & out)
{
    char bytes[1 + sizeof(T)];
    bytes[0] = static_cast<char>(format);
    unalignedStoreBigEndian<T>(bytes + 1, field);
    out.write(bytes, sizeof(bytes));
}

void writeByte(UInt8 byte, WriteBuffer & out)
{
    out.write(static_cast<char>(byte));
}

/// MessagePack has 32-bit lengths.
void checkLength(size_t length, int error_code, std::string_view what)
{
    if (length > std::numeric_limits<UInt32>::max())
        throw Exception(error_code, "Too large {} for the MsgPack format: {}, the maximum is {}", what, length, std::numeric_limits<UInt32>::max());
}

}

void writeNil(WriteBuffer & out)
{
    writeByte(0xc0, out);
}

void writeUnsignedInteger(UInt64 value, WriteBuffer & out)
{
    if (value < (1ULL << 7))
        writeByte(static_cast<UInt8>(value), out);
    else if (value < (1ULL << 8))
        writeFormatAndField<UInt8>(0xcc, static_cast<UInt8>(value), out);
    else if (value < (1ULL << 16))
        writeFormatAndField<UInt16>(0xcd, static_cast<UInt16>(value), out);
    else if (value < (1ULL << 32))
        writeFormatAndField<UInt32>(0xce, static_cast<UInt32>(value), out);
    else
        writeFormatAndField<UInt64>(0xcf, value, out);
}

void writeSignedInteger(Int64 value, WriteBuffer & out)
{
    if (value >= 0)
        writeUnsignedInteger(static_cast<UInt64>(value), out);
    else if (value >= -(1LL << 5))
        /// Negative fixint: the byte of the value.
        writeByte(static_cast<UInt8>(static_cast<Int8>(value)), out);
    else if (value >= -(1LL << 7))
        writeFormatAndField<Int8>(0xd0, static_cast<Int8>(value), out);
    else if (value >= -(1LL << 15))
        writeFormatAndField<Int16>(0xd1, static_cast<Int16>(value), out);
    else if (value >= -(1LL << 31))
        writeFormatAndField<Int32>(0xd2, static_cast<Int32>(value), out);
    else
        writeFormatAndField<Int64>(0xd3, value, out);
}

void writeFloat32(Float32 value, WriteBuffer & out)
{
    writeFormatAndField<UInt32>(0xca, std::bit_cast<UInt32>(value), out);
}

void writeFloat64(Float64 value, WriteBuffer & out)
{
    writeFormatAndField<UInt64>(0xcb, std::bit_cast<UInt64>(value), out);
}

void writeStringHeader(size_t length, WriteBuffer & out)
{
    checkLength(length, ErrorCodes::TOO_LARGE_STRING_SIZE, "string");
    if (length < 32)
        writeByte(static_cast<UInt8>(0xa0 | length), out);
    else if (length < (1ULL << 8))
        writeFormatAndField<UInt8>(0xd9, static_cast<UInt8>(length), out);
    else if (length < (1ULL << 16))
        writeFormatAndField<UInt16>(0xda, static_cast<UInt16>(length), out);
    else
        writeFormatAndField<UInt32>(0xdb, static_cast<UInt32>(length), out);
}

void writeBinaryHeader(size_t length, WriteBuffer & out)
{
    checkLength(length, ErrorCodes::TOO_LARGE_STRING_SIZE, "binary string");
    if (length < (1ULL << 8))
        writeFormatAndField<UInt8>(0xc4, static_cast<UInt8>(length), out);
    else if (length < (1ULL << 16))
        writeFormatAndField<UInt16>(0xc5, static_cast<UInt16>(length), out);
    else
        writeFormatAndField<UInt32>(0xc6, static_cast<UInt32>(length), out);
}

void writeExtensionHeader(size_t length, Int8 type, WriteBuffer & out)
{
    checkLength(length, ErrorCodes::TOO_LARGE_STRING_SIZE, "extension");
    switch (length)
    {
        case 1: writeFormatAndField<Int8>(0xd4, type, out); return;
        case 2: writeFormatAndField<Int8>(0xd5, type, out); return;
        case 4: writeFormatAndField<Int8>(0xd6, type, out); return;
        case 8: writeFormatAndField<Int8>(0xd7, type, out); return;
        case 16: writeFormatAndField<Int8>(0xd8, type, out); return;
        default: break;
    }
    if (length < (1ULL << 8))
        writeFormatAndField<UInt8>(0xc7, static_cast<UInt8>(length), out);
    else if (length < (1ULL << 16))
        writeFormatAndField<UInt16>(0xc8, static_cast<UInt16>(length), out);
    else
        writeFormatAndField<UInt32>(0xc9, static_cast<UInt32>(length), out);
    writeByte(static_cast<UInt8>(type), out);
}

void writeArrayHeader(size_t size, WriteBuffer & out)
{
    checkLength(size, ErrorCodes::TOO_LARGE_ARRAY_SIZE, "array");
    if (size < 16)
        writeByte(static_cast<UInt8>(0x90 | size), out);
    else if (size < (1ULL << 16))
        writeFormatAndField<UInt16>(0xdc, static_cast<UInt16>(size), out);
    else
        writeFormatAndField<UInt32>(0xdd, static_cast<UInt32>(size), out);
}

void writeMapHeader(size_t size, WriteBuffer & out)
{
    checkLength(size, ErrorCodes::TOO_LARGE_ARRAY_SIZE, "map");
    if (size < 16)
        writeByte(static_cast<UInt8>(0x80 | size), out);
    else if (size < (1ULL << 16))
        writeFormatAndField<UInt16>(0xde, static_cast<UInt16>(size), out);
    else
        writeFormatAndField<UInt32>(0xdf, static_cast<UInt32>(size), out);
}

}

}
