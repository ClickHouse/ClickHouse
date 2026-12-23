#include <IO/ProtobufWire.h>

#include "config.h"

#if USE_ORC
#    include <Processors/Formats/Impl/ORC/Proto.h>
#endif

#if USE_HDFS
#    include <Storages/ObjectStorage/HDFS/Client/Protocol.h>
#endif

#include <cstdlib>
#include <functional>
#include <string>
#include <string_view>


/** Feeds arbitrary data to the hand-written decoder of the Protocol Buffers wire format (`ProtobufWireReader`)
  * and to the messages built on it: the metadata of ORC files and the messages of the HDFS protocols.
  * The first byte of the input chooses the target, the rest is the message.
  *
  * The target 0 walks the message generically, descending into every length-delimited field that parses as a message,
  * then writes the fields it read with `ProtobufWireWriter`, and checks that reading them again gives the same fields.
  * The serializable ORC messages are checked to serialize to the same bytes after a second parse,
  * except a string upper bound, which may only grow.
  */

using namespace DB;

extern "C" int LLVMFuzzerTestOneInput(const uint8_t * data, size_t size);

namespace
{

constexpr size_t MAX_DEPTH = 16;

/// Limits of the same order as in the ORC reader, which takes them from the footer.
[[maybe_unused]] constexpr size_t ORC_MAX_COLUMNS = 1000;
[[maybe_unused]] constexpr size_t ORC_MAX_STRIPES = 1000;
[[maybe_unused]] constexpr size_t ORC_MAX_ENTRIES = 10000;

struct Field
{
    UInt32 number = 0;
    ProtobufWireReader::WireType wire_type = ProtobufWireReader::VARINT;
    UInt64 value = 0;
    std::string bytes;

    bool operator==(const Field & other) const = default;
};

/// Reads the top-level fields. Throws on a malformed message.
VectorWithMemoryTracking<Field> readFields(std::string_view message)
{
    VectorWithMemoryTracking<Field> fields;
    ProtobufWireReader reader(message);
    UInt32 number = 0;
    ProtobufWireReader::WireType wire_type = ProtobufWireReader::VARINT;
    while (reader.nextField(number, wire_type))
    {
        Field & field = fields.emplace_back();
        field.number = number;
        field.wire_type = wire_type;
        switch (wire_type)
        {
            case ProtobufWireReader::VARINT: field.value = reader.readVarint(); break;
            case ProtobufWireReader::FIXED64: field.value = reader.readFixed64(); break;
            case ProtobufWireReader::FIXED32: field.value = reader.readFixed32(); break;
            case ProtobufWireReader::LENGTH_DELIMITED: field.bytes = std::string(reader.readBytes()); break;
            default: reader.skip(wire_type); /// Groups are not supported, it throws.
        }
    }
    return fields;
}

void walk(std::string_view message, size_t depth)
{
    ProtobufWireReader reader(message);
    UInt32 number = 0;
    ProtobufWireReader::WireType wire_type = ProtobufWireReader::VARINT;
    while (reader.nextField(number, wire_type))
    {
        switch (wire_type)
        {
            case ProtobufWireReader::VARINT:
                (void)reader.readSignedVarint();
                break;
            case ProtobufWireReader::FIXED64:
                (void)reader.readDouble();
                break;
            case ProtobufWireReader::LENGTH_DELIMITED:
            {
                const std::string_view nested = reader.readBytes();
                /// A length-delimited field is a message, a string or a packed repeated field: try them all.
                if (depth < MAX_DEPTH)
                {
                    try
                    {
                        walk(nested, depth + 1);
                    }
                    catch (...) // NOLINT(bugprone-empty-catch)
                    {
                        /// Ok: the field is not a message.
                    }
                }
                try
                {
                    ProtobufWireReader packed(nested);
                    VectorWithMemoryTracking<UInt64> values;
                    while (!packed.atEnd())
                        (void)packed.readRepeatedVarint(ProtobufWireReader::VARINT, values);
                }
                catch (...) // NOLINT(bugprone-empty-catch)
                {
                    /// Ok: the field is not a packed repeated field.
                }
                break;
            }
            default:
                reader.skip(wire_type);
        }
    }
}

void checkRoundTrip(std::string_view message)
{
    const auto fields = readFields(message);

    std::string serialized;
    ProtobufWireWriter writer(serialized);
    for (const auto & field : fields)
    {
        switch (field.wire_type)
        {
            case ProtobufWireReader::VARINT: writer.writeVarint(field.number, field.value); break;
            case ProtobufWireReader::FIXED64: writer.writeFixed64(field.number, field.value); break;
            case ProtobufWireReader::FIXED32: writer.writeFixed32(field.number, static_cast<UInt32>(field.value)); break;
            case ProtobufWireReader::LENGTH_DELIMITED: writer.writeBytes(field.number, field.bytes); break;
            default: abort();
        }
    }

    /// The writer writes the canonical encoding, which the reader must read as the same fields.
    if (readFields(serialized) != fields)
        abort();
}

template <typename Message>
void checkSerializationIsStable(std::string_view data, void (*restore)(const Message & first, Message & second) = nullptr)
{
    Message first;
    first.parse(data);
    const std::string serialized = first.serialize();
    Message second;
    second.parse(serialized);
    if (restore)
        restore(first, second);
    if (second.serialize() != serialized)
        abort();
}

#if USE_ORC
/// The ORC reader increments a string upper bound without its last character on every parse, also a bound it wrote itself.
void restoreStringUpperBound(const ORC::Proto::ColumnStatistics & first, ORC::Proto::ColumnStatistics & second)
{
    if (!first.string_statistics || !first.string_statistics->upper_bound || !second.string_statistics)
        return;
    auto & bound = second.string_statistics->upper_bound;
    /// A tighter bound could exclude values from the file. A looser one, or none, is still a bound.
    if (bound && *bound < *first.string_statistics->upper_bound)
        abort();
    bound = first.string_statistics->upper_bound;
}
#endif

using Target = std::function<void(std::string_view)>;

VectorWithMemoryTracking<Target> makeTargets()
{
    VectorWithMemoryTracking<Target> targets;
    targets.emplace_back([](std::string_view message)
    {
        try
        {
            walk(message, 0);
        }
        catch (...) // NOLINT(bugprone-empty-catch)
        {
            /// Ok: the round trip below reports the malformed message by itself.
        }
        checkRoundTrip(message);
    });

#if USE_ORC
    {
        using namespace DB::ORC::Proto;
        targets.emplace_back([](std::string_view message) { checkSerializationIsStable<PostScript>(message); });
        targets.emplace_back([](std::string_view message) { Footer footer; footer.parse(message); });
        targets.emplace_back([](std::string_view message) { StripeFooter footer; footer.parse(message, ORC_MAX_COLUMNS); });
        targets.emplace_back([](std::string_view message) { Metadata metadata; metadata.parse(message, ORC_MAX_STRIPES, ORC_MAX_COLUMNS); });
        targets.emplace_back([](std::string_view message) { RowIndex index; index.parse(message, ORC_MAX_ENTRIES); });
        targets.emplace_back([](std::string_view message) { BloomFilterIndex index; index.parse(message, ORC_MAX_ENTRIES); });
        targets.emplace_back([](std::string_view message) { checkSerializationIsStable<ColumnStatistics>(message, restoreStringUpperBound); });
    }
#endif

#if USE_HDFS
    {
        using namespace DB::HDFS;
        targets.emplace_back([](std::string_view message) { Token token; token.parse(message); });
        targets.emplace_back([](std::string_view message) { ExtendedBlock block; block.parse(message); });
        targets.emplace_back([](std::string_view message) { DatanodeInfo datanode; datanode.parse(message); });
        targets.emplace_back([](std::string_view message) { LocatedBlock block; block.parse(message); });
        targets.emplace_back([](std::string_view message) { ErasureCodingPolicy policy; policy.parse(message); });
        targets.emplace_back([](std::string_view message) { LocatedBlocks blocks; blocks.parse(message); });
        targets.emplace_back([](std::string_view message) { FileStatus status; status.parse(message); });
        targets.emplace_back([](std::string_view message) { BlockOpResponse response; response.parse(message); });
        targets.emplace_back([](std::string_view message) { PacketHeader header; header.parse(message); });
        targets.emplace_back([](std::string_view message) { PipelineAck ack; ack.parse(message); });
    }
#endif

    return targets;
}

}

extern "C" int LLVMFuzzerTestOneInput(const uint8_t * data, size_t size)
{
    static const auto targets = makeTargets();

    if (size < 1)
        return 0;
    const std::string_view message(reinterpret_cast<const char *>(data) + 1, size - 1);

    try
    {
        targets[data[0] % targets.size()](message);
    }
    catch (...) // NOLINT(bugprone-empty-catch)
    {
        /// Malformed messages are rejected with exceptions.
    }

    return 0;
}
