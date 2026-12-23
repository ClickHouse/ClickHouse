#pragma once

#include <Processors/Formats/Impl/MCAPRecords.h>

#include <memory>

namespace DB
{

class WriteBuffer;

/// Writes the messages of one channel as JSON objects.
class IMCAPMessageDecoder
{
public:
    virtual ~IMCAPMessageDecoder() = default;
    virtual void decode(std::string_view data, WriteBuffer & out) = 0;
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
