#include <IO/ProtobufWire.h>

#include <Common/Exception.h>

#include <bit>
#include <cstring>
#include <limits>


namespace DB
{

namespace ErrorCodes
{
    extern const int INCORRECT_DATA;
}

void ProtobufWireReader::check(size_t n) const
{
    if (static_cast<size_t>(end - pos) < n)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Truncated protobuf message");
}

UInt64 ProtobufWireReader::readVarint()
{
    UInt64 result = 0;
    for (size_t shift = 0; shift < 64; shift += 7)
    {
        check(1);
        UInt8 byte = static_cast<UInt8>(*pos);
        ++pos;
        /// The 10th byte has only the highest bit of the value.
        if (shift == 63 && byte > 1)
            break;
        result |= static_cast<UInt64>(byte & 0x7F) << shift;
        if (!(byte & 0x80))
            return result;
    }
    throw Exception(ErrorCodes::INCORRECT_DATA, "Malformed varint in protobuf message");
}

UInt64 ProtobufWireReader::readFixed64()
{
    check(8);
    UInt64 v = 0;
    memcpy(&v, pos, 8);
    pos += 8;
    if constexpr (std::endian::native == std::endian::big)
        v = std::byteswap(v);
    return v;
}

UInt32 ProtobufWireReader::readFixed32()
{
    check(4);
    UInt32 v = 0;
    memcpy(&v, pos, 4);
    pos += 4;
    if constexpr (std::endian::native == std::endian::big)
        v = std::byteswap(v);
    return v;
}

double ProtobufWireReader::readDouble()
{
    return std::bit_cast<double>(readFixed64());
}

std::string_view ProtobufWireReader::readBytes()
{
    UInt64 size = readVarint();
    check(size);
    std::string_view res(pos, size);
    pos += size;
    return res;
}

bool ProtobufWireReader::nextField(UInt32 & field_number, WireType & wire_type)
{
    if (pos == end)
        return false;
    UInt64 key = readVarint();
    field_number = static_cast<UInt32>(key >> 3);
    wire_type = static_cast<WireType>(key & 7);
    if (field_number == 0 || (key >> 3) > std::numeric_limits<UInt32>::max())
        throw Exception(ErrorCodes::INCORRECT_DATA, "Malformed field key in protobuf message");
    return true;
}

void ProtobufWireReader::skip(WireType wire_type)
{
    switch (wire_type)
    {
        case VARINT: readVarint(); return;
        case FIXED64: check(8); pos += 8; return;
        case LENGTH_DELIMITED: readBytes(); return;
        case FIXED32: check(4); pos += 4; return;
        case START_GROUP:
        case END_GROUP:
            break;
    }
    throw Exception(ErrorCodes::INCORRECT_DATA, "Unsupported protobuf wire type {}", static_cast<int>(wire_type));
}

bool ProtobufWireReader::readRepeatedVarint(WireType wire_type, VectorWithMemoryTracking<UInt64> & out)
{
    if (wire_type == LENGTH_DELIMITED)
    {
        ProtobufWireReader packed(readBytes());
        while (packed.pos != packed.end)
            out.push_back(packed.readVarint());
        return true;
    }
    if (wire_type == VARINT)
    {
        out.push_back(readVarint());
        return true;
    }
    return false;
}


void ProtobufWireWriter::appendRawVarint(std::string & s, UInt64 value)
{
    while (value >= 0x80)
    {
        s.push_back(static_cast<char>((value & 0x7F) | 0x80));
        value >>= 7;
    }
    s.push_back(static_cast<char>(value));
}

void ProtobufWireWriter::appendDelimited(std::string & s, std::string_view message)
{
    appendRawVarint(s, message.size());
    s.append(message);
}

void ProtobufWireWriter::writeVarint(UInt32 field, UInt64 value)
{
    writeKey(field, ProtobufWireReader::VARINT);
    appendRawVarint(out, value);
}

void ProtobufWireWriter::writeFixed64(UInt32 field, UInt64 value)
{
    writeKey(field, ProtobufWireReader::FIXED64);
    if constexpr (std::endian::native == std::endian::big)
        value = std::byteswap(value);
    out.append(reinterpret_cast<const char *>(&value), 8);
}

void ProtobufWireWriter::writeFixed32(UInt32 field, UInt32 value)
{
    writeKey(field, ProtobufWireReader::FIXED32);
    if constexpr (std::endian::native == std::endian::big)
        value = std::byteswap(value);
    out.append(reinterpret_cast<const char *>(&value), 4);
}

void ProtobufWireWriter::writeDouble(UInt32 field, double value)
{
    writeFixed64(field, std::bit_cast<UInt64>(value));
}

void ProtobufWireWriter::writeBytes(UInt32 field, std::string_view value)
{
    writeKey(field, ProtobufWireReader::LENGTH_DELIMITED);
    appendRawVarint(out, value.size());
    out.append(value);
}

void ProtobufWireWriter::writePackedVarint(UInt32 field, const VectorWithMemoryTracking<UInt64> & values)
{
    if (values.empty())
        return;
    std::string packed;
    for (UInt64 v : values)
        appendRawVarint(packed, v);
    writeBytes(field, packed);
}

void ProtobufWireWriter::writePackedFixed64(UInt32 field, const VectorWithMemoryTracking<UInt64> & values)
{
    if (values.empty())
        return;
    std::string packed;
    for (UInt64 v : values)
    {
        if constexpr (std::endian::native == std::endian::big)
            v = std::byteswap(v);
        packed.append(reinterpret_cast<const char *>(&v), 8);
    }
    writeBytes(field, packed);
}

}
