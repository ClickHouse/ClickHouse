#pragma once

#include <base/types.h>
#include <Common/VectorWithMemoryTracking.h>
#include <IO/VarInt.h>

#include <string>
#include <string_view>


namespace DB
{

/// Low-level reader of the Protocol Buffers wire format over a contiguous buffer:
/// https://protobuf.dev/programming-guides/encoding/
/// It is used to parse the few messages of the ORC metadata and of the HDFS protocols,
/// so these formats do not need the generated code of `protoc`.
/// Throws `INCORRECT_DATA` on a malformed or truncated message.
class ProtobufWireReader
{
public:
    enum WireType : UInt8
    {
        VARINT = 0,
        FIXED64 = 1,
        LENGTH_DELIMITED = 2,
        START_GROUP = 3,
        END_GROUP = 4,
        FIXED32 = 5,
    };

    ProtobufWireReader(const char * begin_, const char * end_) : pos(begin_), end(end_) {}
    explicit ProtobufWireReader(std::string_view data) : pos(data.data()), end(data.data() + data.size()) {}

    /// Reads the next field key. Returns false at the end of the message.
    bool nextField(UInt32 & field_number, WireType & wire_type);

    [[nodiscard]] bool atEnd() const { return pos == end; }

    UInt64 readVarint();
    Int64 readSignedVarint() { return decodeZigZag(readVarint()); }
    UInt64 readFixed64();
    UInt32 readFixed32();
    double readDouble();
    /// A length-delimited field, or a varint-delimited message.
    std::string_view readBytes();

    /// Skips a field of the given wire type.
    void skip(WireType wire_type);

    /// Reads a scalar field that can be either packed or not packed.
    /// Returns false (and reads nothing) if the wire type is not suitable.
    [[nodiscard]] bool readRepeatedVarint(WireType wire_type, VectorWithMemoryTracking<UInt64> & out);

private:
    void check(size_t n) const;

    const char * pos;
    const char * end;
};

/// Low-level writer of the Protocol Buffers wire format.
class ProtobufWireWriter
{
public:
    explicit ProtobufWireWriter(std::string & out_) : out(out_) {}

    void writeVarint(UInt32 field, UInt64 value);
    void writeSignedVarint(UInt32 field, Int64 value) { writeVarint(field, encodeZigZag(value)); }
    void writeFixed64(UInt32 field, UInt64 value);
    void writeFixed32(UInt32 field, UInt32 value);
    void writeDouble(UInt32 field, double value);
    void writeBytes(UInt32 field, std::string_view value);
    void writePackedVarint(UInt32 field, const VectorWithMemoryTracking<UInt64> & values);
    void writePackedFixed64(UInt32 field, const VectorWithMemoryTracking<UInt64> & values);

    static void appendRawVarint(std::string & s, UInt64 value);
    /// Appends a varint-delimited message.
    static void appendDelimited(std::string & s, std::string_view message);

private:
    void writeKey(UInt32 field, UInt8 wire_type) { appendRawVarint(out, (static_cast<UInt64>(field) << 3) | wire_type); }

    std::string & out;
};

}
