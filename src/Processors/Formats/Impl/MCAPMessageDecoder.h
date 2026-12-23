#pragma once

#include <Common/VectorWithMemoryTracking.h>
#include <Processors/Formats/Impl/MCAPRecords.h>

#include <memory>

namespace DB
{

class WriteBuffer;

/// The paths of the arrays that a decoder writes as null because of their size, for one message.
/// A path has the names of the fields of the schema, so the same field of all the elements of an array has one path.
class MCAPOmittedPaths
{
public:
    void clear();
    /// The fields that follow are the ones of the message in `field`, until `leave`. The name must live as long as the decoder.
    void enter(std::string_view field) { nesting.push_back(field); }
    void leave() { nesting.pop_back(); }
    /// Without `field`, the path is the one of the message that was entered last.
    void add(std::string_view field);

    [[nodiscard]] const VectorWithMemoryTracking<String> & get() const { return paths; }

private:
    VectorWithMemoryTracking<String> paths;
    VectorWithMemoryTracking<std::string_view> nesting;
};

/// Writes the messages of one channel as JSON objects.
class IMCAPMessageDecoder
{
public:
    virtual ~IMCAPMessageDecoder() = default;
    /// `omitted` can be null.
    virtual void decode(std::string_view data, WriteBuffer & out, MCAPOmittedPaths * omitted) = 0;
};

using MCAPMessageDecoderPtr = std::unique_ptr<IMCAPMessageDecoder>;

/// Returns null if the message encoding of the channel or the encoding of its schema is not supported.
/// An array of a message with more than `max_array_size` elements is written as null.
MCAPMessageDecoderPtr createMCAPMessageDecoder(const MCAPChannel & channel, const MCAPSchema & schema, UInt64 max_array_size);

/// Returns null if ClickHouse is built without Protobuf.
MCAPMessageDecoderPtr createMCAPProtobufMessageDecoder(const MCAPSchema & schema, UInt64 max_array_size);

/// Replaces the bytes that are not valid UTF-8, because the JSON type takes only valid UTF-8.
void writeMCAPJSONString(std::string_view value, WriteBuffer & out);

/// Writes null for a NaN and for an infinity, which JSON does not have.
void writeMCAPJSONFloat(Float32 value, WriteBuffer & out);
void writeMCAPJSONFloat(Float64 value, WriteBuffer & out);

}
