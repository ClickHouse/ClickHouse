#pragma once

#include <Common/StringWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <IO/ByteRange.h>
#include <base/types.h>
#include <base/unaligned.h>

#include <string_view>
#include <utility>

/// The records of the MCAP container, https://mcap.dev/spec

namespace DB
{

/// A file starts and ends with these bytes.
constexpr std::string_view mcap_magic = "\x89MCAP0\r\n";

enum class MCAPOpcode : UInt8
{
    Header = 0x01,
    Footer = 0x02,
    Schema = 0x03,
    Channel = 0x04,
    Message = 0x05,
    Chunk = 0x06,
    MessageIndex = 0x07,
    ChunkIndex = 0x08,
    Attachment = 0x09,
    AttachmentIndex = 0x0A,
    Statistics = 0x0B,
    Metadata = 0x0C,
    MetadataIndex = 0x0D,
    SummaryOffset = 0x0E,
    DataEnd = 0x0F,
};

struct MCAPRecordHeader
{
    MCAPOpcode opcode{};
    UInt64 size = 0;
};

constexpr size_t mcap_record_header_size = sizeof(UInt8) + sizeof(UInt64);

using MCAPMap = VectorWithMemoryTracking<std::pair<StringWithMemoryTracking, StringWithMemoryTracking>>;

struct MCAPSchema
{
    UInt16 id = 0;
    StringWithMemoryTracking name;
    StringWithMemoryTracking encoding;
    StringWithMemoryTracking data;

    bool operator==(const MCAPSchema &) const = default;
};

struct MCAPChannel
{
    UInt16 id = 0;
    /// Zero if the channel has no schema.
    UInt16 schema_id = 0;
    StringWithMemoryTracking topic;
    StringWithMemoryTracking message_encoding;
    MCAPMap metadata;

    bool operator==(const MCAPChannel &) const = default;
};

/// Reads the fields of a record one after another. `name` is what has the fields, for the messages of exceptions.
class MCAPRecordFields
{
public:
    MCAPRecordFields(std::string_view fields_, std::string_view name_)
        : fields(fields_)
        , name(name_)
    {
    }

    std::string_view take(UInt64 size)
    {
        if (size > fields.size())
            throwTooShort(size);

        const std::string_view res = fields.substr(0, size);
        fields.remove_prefix(size);
        return res;
    }

    void skip(UInt64 size) { take(size); }

    template <typename T>
    T read()
    {
        return unalignedLoadLittleEndian<T>(take(sizeof(T)).data());
    }

    /// A string, an array or a map has the size of its bytes before them.
    std::string_view readPrefixed() { return take(read<UInt32>()); }
    MCAPRecordFields readNested() { return {readPrefixed(), name}; }
    MCAPMap readMap();
    /// The place of other records, which must be inside `section` and have at least `min_size` bytes.
    ByteRange readRange(ByteRange section, UInt64 min_size);

    MCAPRecordHeader readHeader()
    {
        const std::string_view header = take(mcap_record_header_size);
        if (header[0] == 0) [[unlikely]]
            throwZeroOpcode();
        return {static_cast<MCAPOpcode>(header[0]), unalignedLoadLittleEndian<UInt64>(header.data() + sizeof(UInt8))};
    }

    [[nodiscard]] size_t size() const { return fields.size(); }
    [[nodiscard]] bool empty() const { return fields.empty(); }

private:
    std::string_view fields;
    std::string_view name;

    [[noreturn]] void throwTooShort(UInt64 size) const;
    [[noreturn]] static void throwZeroOpcode();
};

MCAPSchema readMCAPSchema(std::string_view record);
MCAPChannel readMCAPChannel(std::string_view record);

/// Calls `f` with the opcode and the content of each record. `name` is what has the records, for the messages of exceptions.
template <typename F>
void forEachMCAPRecord(std::string_view records, std::string_view name, F && f)
{
    MCAPRecordFields fields(records, name);
    while (!fields.empty())
    {
        const MCAPRecordHeader header = fields.readHeader();
        f(header.opcode, fields.take(header.size));
    }
}

void checkMCAPMagic(std::string_view start_of_file);
[[noreturn]] void throwTruncatedMCAPFile();

/// The times of MCAP are unsigned nanoseconds, so the ones after the year 2262 are saturated.
Int64 mcapTimeToDateTime64(UInt64 nanoseconds);

}
