#pragma once

#include <base/defines.h>
#include <base/types.h>
#include <base/unaligned.h>
#include <Common/VectorWithMemoryTracking.h>
#include <IO/WriteBuffer.h>

#include <bit>
#include <limits>
#include <string_view>


namespace DB
{

/// The parts of MessagePack (https://github.com/msgpack/msgpack/blob/master/spec.md) that the `MsgPack` formats need:
/// the header of a value, finding the end of a value that may arrive in parts, and writing values.
namespace MsgPack
{

enum class ValueKind : uint8_t
{
    Nil,
    Boolean,
    /// Positive fixint and `uint 8` to `uint 64`.
    UnsignedInteger,
    /// Negative fixint and `int 8` to `int 64`, also when the value is not negative.
    SignedInteger,
    Float32,
    Float64,
    String,
    Binary,
    Extension,
    Array,
    Map,
};

/// The part of a value before its payload.
struct ValueHeader
{
    ValueKind kind = ValueKind::Nil;
    /// The number of bytes of the header, including the type byte of an extension.
    UInt8 size = 0;
    /// The type of an extension.
    Int8 extension_type = 0;
    union
    {
        bool boolean_value;
        UInt64 unsigned_value;
        Int64 signed_value;
        Float32 float32_value;
        Float64 float64_value;
        /// The bytes of a string, binary or extension after the header, the elements of an array, the pairs of a map.
        UInt64 length = 0;
    };
};

/// Throws `INCORRECT_DATA` for the byte that MessagePack never uses.
[[noreturn]] void throwUnusedFormatByte();

/// Reads the header of the value at `begin`. Returns false if fewer than its bytes are before `end`.
/// The payload of a string, binary or extension is not checked.
ALWAYS_INLINE inline bool parseHeader(const char * begin, const char * end, ValueHeader & header)
{
    if (begin == end)
        return false;

    const size_t available = end - begin;
    const UInt8 format = static_cast<UInt8>(*begin);
    const char * field = begin + 1;

    /// The header has `size` bytes in total: returns false if they are not all available.
    auto need = [&](UInt8 size)
    {
        header.size = size;
        return available >= size;
    };

    if (format <= 0x7f)
    {
        header.kind = ValueKind::UnsignedInteger;
        header.size = 1;
        header.unsigned_value = format;
        return true;
    }
    if (format >= 0xe0)
    {
        header.kind = ValueKind::SignedInteger;
        header.size = 1;
        header.signed_value = static_cast<Int8>(format);
        return true;
    }
    if (format <= 0x8f)
    {
        header.kind = ValueKind::Map;
        header.size = 1;
        header.length = format & 0x0f;
        return true;
    }
    if (format <= 0x9f)
    {
        header.kind = ValueKind::Array;
        header.size = 1;
        header.length = format & 0x0f;
        return true;
    }
    if (format <= 0xbf)
    {
        header.kind = ValueKind::String;
        header.size = 1;
        header.length = format & 0x1f;
        return true;
    }

    switch (format)
    {
        case 0xc0:
            header.kind = ValueKind::Nil;
            header.size = 1;
            header.length = 0;
            return true;
        case 0xc2: [[fallthrough]];
        case 0xc3:
            header.kind = ValueKind::Boolean;
            header.size = 1;
            header.boolean_value = format == 0xc3;
            return true;
        case 0xc4:
            header.kind = ValueKind::Binary;
            if (!need(2))
                return false;
            header.length = static_cast<UInt8>(*field);
            return true;
        case 0xc5:
            header.kind = ValueKind::Binary;
            if (!need(3))
                return false;
            header.length = unalignedLoadBigEndian<UInt16>(field);
            return true;
        case 0xc6:
            header.kind = ValueKind::Binary;
            if (!need(5))
                return false;
            header.length = unalignedLoadBigEndian<UInt32>(field);
            return true;
        case 0xc7:
            header.kind = ValueKind::Extension;
            if (!need(3))
                return false;
            header.length = static_cast<UInt8>(field[0]);
            header.extension_type = static_cast<Int8>(field[1]);
            return true;
        case 0xc8:
            header.kind = ValueKind::Extension;
            if (!need(4))
                return false;
            header.length = unalignedLoadBigEndian<UInt16>(field);
            header.extension_type = static_cast<Int8>(field[2]);
            return true;
        case 0xc9:
            header.kind = ValueKind::Extension;
            if (!need(6))
                return false;
            header.length = unalignedLoadBigEndian<UInt32>(field);
            header.extension_type = static_cast<Int8>(field[4]);
            return true;
        case 0xca:
            header.kind = ValueKind::Float32;
            if (!need(5))
                return false;
            header.float32_value = std::bit_cast<Float32>(unalignedLoadBigEndian<UInt32>(field));
            return true;
        case 0xcb:
            header.kind = ValueKind::Float64;
            if (!need(9))
                return false;
            header.float64_value = std::bit_cast<Float64>(unalignedLoadBigEndian<UInt64>(field));
            return true;
        case 0xcc:
            header.kind = ValueKind::UnsignedInteger;
            if (!need(2))
                return false;
            header.unsigned_value = static_cast<UInt8>(*field);
            return true;
        case 0xcd:
            header.kind = ValueKind::UnsignedInteger;
            if (!need(3))
                return false;
            header.unsigned_value = unalignedLoadBigEndian<UInt16>(field);
            return true;
        case 0xce:
            header.kind = ValueKind::UnsignedInteger;
            if (!need(5))
                return false;
            header.unsigned_value = unalignedLoadBigEndian<UInt32>(field);
            return true;
        case 0xcf:
            header.kind = ValueKind::UnsignedInteger;
            if (!need(9))
                return false;
            header.unsigned_value = unalignedLoadBigEndian<UInt64>(field);
            return true;
        case 0xd0:
            header.kind = ValueKind::SignedInteger;
            if (!need(2))
                return false;
            header.signed_value = static_cast<Int8>(*field);
            return true;
        case 0xd1:
            header.kind = ValueKind::SignedInteger;
            if (!need(3))
                return false;
            header.signed_value = unalignedLoadBigEndian<Int16>(field);
            return true;
        case 0xd2:
            header.kind = ValueKind::SignedInteger;
            if (!need(5))
                return false;
            header.signed_value = unalignedLoadBigEndian<Int32>(field);
            return true;
        case 0xd3:
            header.kind = ValueKind::SignedInteger;
            if (!need(9))
                return false;
            header.signed_value = unalignedLoadBigEndian<Int64>(field);
            return true;
        case 0xd4: [[fallthrough]];
        case 0xd5: [[fallthrough]];
        case 0xd6: [[fallthrough]];
        case 0xd7: [[fallthrough]];
        case 0xd8:
            /// fixext 1, 2, 4, 8, 16.
            header.kind = ValueKind::Extension;
            if (!need(2))
                return false;
            header.length = 1u << (format - 0xd4);
            header.extension_type = static_cast<Int8>(*field);
            return true;
        case 0xd9:
            header.kind = ValueKind::String;
            if (!need(2))
                return false;
            header.length = static_cast<UInt8>(*field);
            return true;
        case 0xda:
            header.kind = ValueKind::String;
            if (!need(3))
                return false;
            header.length = unalignedLoadBigEndian<UInt16>(field);
            return true;
        case 0xdb:
            header.kind = ValueKind::String;
            if (!need(5))
                return false;
            header.length = unalignedLoadBigEndian<UInt32>(field);
            return true;
        case 0xdc:
            header.kind = ValueKind::Array;
            if (!need(3))
                return false;
            header.length = unalignedLoadBigEndian<UInt16>(field);
            return true;
        case 0xdd:
            header.kind = ValueKind::Array;
            if (!need(5))
                return false;
            header.length = unalignedLoadBigEndian<UInt32>(field);
            return true;
        case 0xde:
            header.kind = ValueKind::Map;
            if (!need(3))
                return false;
            header.length = unalignedLoadBigEndian<UInt16>(field);
            return true;
        case 0xdf:
            header.kind = ValueKind::Map;
            if (!need(5))
                return false;
            header.length = unalignedLoadBigEndian<UInt32>(field);
            return true;
        default:
            /// 0xc1.
            throwUnusedFormatByte();
    }
}

/// The checks of the extensions that ClickHouse reads, shared by reading and schema inference.
/// `BAD_ARGUMENTS` for an extension type other than the UUID.
void checkExtensionType(Int8 type);
/// `INCORRECT_DATA` for a UUID extension of a size other than 16 bytes.
void checkUUIDExtensionSize(UInt64 length);
/// Both.
void checkExtension(const ValueHeader & header);

/// True for the values that have a payload of `length` bytes after the header.
inline bool hasPayload(ValueKind kind)
{
    return kind == ValueKind::String || kind == ValueKind::Binary || kind == ValueKind::Extension;
}

/// Finds the end of one value. The value may arrive in parts: `scan` can be called again with more data after it.
/// It needs no recursion. Without a depth limit it keeps only the number of values that are still missing, with a limit
/// it keeps that number for every array and map that is open.
class ValueScanner
{
public:
    /// A `max_depth` of 0 means no limit. Otherwise an array or a map nested deeper gives `TOO_DEEP_RECURSION`.
    /// With `check_extensions_`, every extension is checked with `checkExtension`, as reading checks it.
    explicit ValueScanner(size_t max_depth_ = 0, bool check_extensions_ = false)
        : max_depth(max_depth_), check_extensions(check_extensions_)
    {
    }

    /// Starts a new value.
    void reset()
    {
        missing_items.clear();
        missing_values = 1;
    }

    /// Continues at `data + offset`, where an earlier call stopped, with the same data or more (the data can move).
    /// Returns true when the value is complete: then `offset` is its end. Returns false if more data is needed.
    bool scan(const char * data, size_t size, size_t & offset);

private:
    /// Without a depth limit. A template, so that the loop without the checks of the extensions has no call in it.
    template <bool check_extensions_in_loop>
    bool scanWithoutDepthLimit(const char * data, size_t size, size_t & offset);
    bool scanWithDepthLimit(const char * data, size_t size, size_t & offset);

    size_t max_depth;
    bool check_extensions;
    /// Without a depth limit: the number of values that are not yet read, the value itself included.
    UInt64 missing_values = 1;
    /// With a depth limit, for every array and map that is open: the number of its keys, values and elements that are not
    /// yet read.
    VectorWithMemoryTracking<UInt64> missing_items;
};

[[noreturn]] void throwTooLarge(size_t length, bool is_array, std::string_view what);

/// Writers. Every value is written with its shortest encoding, as `msgpack-c` did.
/// The header functions write only the header: the caller writes the payload, the elements or the pairs.
namespace Detail
{

/// The values of the headers: a format byte and a big-endian field.
template <typename T>
inline void writeFormatAndField(UInt8 format, T field, WriteBuffer & out)
{
    char bytes[1 + sizeof(T)];
    bytes[0] = static_cast<char>(format);
    unalignedStoreBigEndian<T>(bytes + 1, field);
    out.write(bytes, sizeof(bytes));
}

inline void writeByte(UInt8 byte, WriteBuffer & out)
{
    out.write(static_cast<char>(byte));
}

/// MessagePack has 32-bit lengths.
inline void checkLength(size_t length, bool is_array, std::string_view what)
{
    if (length > std::numeric_limits<UInt32>::max()) [[unlikely]]
        throwTooLarge(length, is_array, what);
}

}

inline void writeNil(WriteBuffer & out)
{
    Detail::writeByte(0xc0, out);
}

inline void writeUnsignedInteger(UInt64 value, WriteBuffer & out)
{
    if (value < (1ULL << 7))
        Detail::writeByte(static_cast<UInt8>(value), out);
    else if (value < (1ULL << 8))
        Detail::writeFormatAndField<UInt8>(0xcc, static_cast<UInt8>(value), out);
    else if (value < (1ULL << 16))
        Detail::writeFormatAndField<UInt16>(0xcd, static_cast<UInt16>(value), out);
    else if (value < (1ULL << 32))
        Detail::writeFormatAndField<UInt32>(0xce, static_cast<UInt32>(value), out);
    else
        Detail::writeFormatAndField<UInt64>(0xcf, value, out);
}

inline void writeSignedInteger(Int64 value, WriteBuffer & out)
{
    if (value >= 0)
        writeUnsignedInteger(static_cast<UInt64>(value), out);
    else if (value >= -(1LL << 5))
        /// Negative fixint: the byte of the value.
        Detail::writeByte(static_cast<UInt8>(static_cast<Int8>(value)), out);
    else if (value >= -(1LL << 7))
        Detail::writeFormatAndField<Int8>(0xd0, static_cast<Int8>(value), out);
    else if (value >= -(1LL << 15))
        Detail::writeFormatAndField<Int16>(0xd1, static_cast<Int16>(value), out);
    else if (value >= -(1LL << 31))
        Detail::writeFormatAndField<Int32>(0xd2, static_cast<Int32>(value), out);
    else
        Detail::writeFormatAndField<Int64>(0xd3, value, out);
}

inline void writeFloat32(Float32 value, WriteBuffer & out)
{
    Detail::writeFormatAndField<UInt32>(0xca, std::bit_cast<UInt32>(value), out);
}

inline void writeFloat64(Float64 value, WriteBuffer & out)
{
    Detail::writeFormatAndField<UInt64>(0xcb, std::bit_cast<UInt64>(value), out);
}

inline void writeStringHeader(size_t length, WriteBuffer & out)
{
    Detail::checkLength(length, false, "string");
    if (length < 32)
        Detail::writeByte(static_cast<UInt8>(0xa0 | length), out);
    else if (length < (1ULL << 8))
        Detail::writeFormatAndField<UInt8>(0xd9, static_cast<UInt8>(length), out);
    else if (length < (1ULL << 16))
        Detail::writeFormatAndField<UInt16>(0xda, static_cast<UInt16>(length), out);
    else
        Detail::writeFormatAndField<UInt32>(0xdb, static_cast<UInt32>(length), out);
}

inline void writeBinaryHeader(size_t length, WriteBuffer & out)
{
    Detail::checkLength(length, false, "binary string");
    if (length < (1ULL << 8))
        Detail::writeFormatAndField<UInt8>(0xc4, static_cast<UInt8>(length), out);
    else if (length < (1ULL << 16))
        Detail::writeFormatAndField<UInt16>(0xc5, static_cast<UInt16>(length), out);
    else
        Detail::writeFormatAndField<UInt32>(0xc6, static_cast<UInt32>(length), out);
}

inline void writeExtensionHeader(size_t length, Int8 type, WriteBuffer & out)
{
    Detail::checkLength(length, false, "extension");
    switch (length)
    {
        case 1: Detail::writeFormatAndField<Int8>(0xd4, type, out); return;
        case 2: Detail::writeFormatAndField<Int8>(0xd5, type, out); return;
        case 4: Detail::writeFormatAndField<Int8>(0xd6, type, out); return;
        case 8: Detail::writeFormatAndField<Int8>(0xd7, type, out); return;
        case 16: Detail::writeFormatAndField<Int8>(0xd8, type, out); return;
        default: break;
    }
    if (length < (1ULL << 8))
        Detail::writeFormatAndField<UInt8>(0xc7, static_cast<UInt8>(length), out);
    else if (length < (1ULL << 16))
        Detail::writeFormatAndField<UInt16>(0xc8, static_cast<UInt16>(length), out);
    else
        Detail::writeFormatAndField<UInt32>(0xc9, static_cast<UInt32>(length), out);
    Detail::writeByte(static_cast<UInt8>(type), out);
}

inline void writeArrayHeader(size_t size, WriteBuffer & out)
{
    Detail::checkLength(size, true, "array");
    if (size < 16)
        Detail::writeByte(static_cast<UInt8>(0x90 | size), out);
    else if (size < (1ULL << 16))
        Detail::writeFormatAndField<UInt16>(0xdc, static_cast<UInt16>(size), out);
    else
        Detail::writeFormatAndField<UInt32>(0xdd, static_cast<UInt32>(size), out);
}

inline void writeMapHeader(size_t size, WriteBuffer & out)
{
    Detail::checkLength(size, true, "map");
    if (size < 16)
        Detail::writeByte(static_cast<UInt8>(0x80 | size), out);
    else if (size < (1ULL << 16))
        Detail::writeFormatAndField<UInt16>(0xde, static_cast<UInt16>(size), out);
    else
        Detail::writeFormatAndField<UInt32>(0xdf, static_cast<UInt32>(size), out);
}

}

}
