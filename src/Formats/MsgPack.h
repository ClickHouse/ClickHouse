#pragma once

#include <base/types.h>
#include <base/unaligned.h>
#include <Common/VectorWithMemoryTracking.h>

#include <bit>


namespace DB
{

class WriteBuffer;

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
inline bool parseHeader(const char * begin, const char * end, ValueHeader & header)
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

/// True for the values that have a payload of `length` bytes after the header.
inline bool hasPayload(ValueKind kind)
{
    return kind == ValueKind::String || kind == ValueKind::Binary || kind == ValueKind::Extension;
}

/// Finds the end of one value. The value may arrive in parts: `scan` can be called again with more data after it.
/// It needs no recursion: it keeps the number of values that are still missing in every array and map that is open.
class ValueScanner
{
public:
    /// A `max_depth` of 0 means no limit. Otherwise an array or a map nested deeper gives `TOO_DEEP_RECURSION`.
    explicit ValueScanner(size_t max_depth_ = 0) : max_depth(max_depth_) {}

    /// Starts a new value.
    void reset() { missing_items.clear(); }

    /// Continues at `data + offset`, where an earlier call stopped, with the same data or more (the data can move).
    /// Returns true when the value is complete: then `offset` is its end. Returns false if more data is needed.
    bool scan(const char * data, size_t size, size_t & offset);

private:
    size_t max_depth;
    /// For every array and map that is open: the number of its keys, values and elements that are not yet read.
    VectorWithMemoryTracking<UInt64> missing_items;
};

/// Writers. Every value is written with its shortest encoding, as `msgpack-c` did.
void writeNil(WriteBuffer & out);
void writeUnsignedInteger(UInt64 value, WriteBuffer & out);
void writeSignedInteger(Int64 value, WriteBuffer & out);
void writeFloat32(Float32 value, WriteBuffer & out);
void writeFloat64(Float64 value, WriteBuffer & out);
/// Only the headers: the caller writes the payload, the elements or the pairs.
void writeStringHeader(size_t length, WriteBuffer & out);
void writeBinaryHeader(size_t length, WriteBuffer & out);
void writeExtensionHeader(size_t length, Int8 type, WriteBuffer & out);
void writeArrayHeader(size_t size, WriteBuffer & out);
void writeMapHeader(size_t size, WriteBuffer & out);

}

}
