#pragma once

#include <Common/PODArray.h>
#include <Common/StringWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <base/types.h>
#include <base/unaligned.h>

#include <string_view>
#include <utility>

/// The records of the MCAP container, https://mcap.dev/spec

namespace DB
{

class ReadBuffer;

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

/// The opcode and the size of a record.
constexpr size_t mcap_record_header_size = sizeof(UInt8) + sizeof(UInt64);
/// The Footer record with its header.
constexpr size_t mcap_footer_size = mcap_record_header_size + 2 * sizeof(UInt64) + sizeof(UInt32);

using MCAPMap = VectorWithMemoryTracking<std::pair<StringWithMemoryTracking, StringWithMemoryTracking>>;

struct MCAPSchema
{
    UInt16 id = 0;
    StringWithMemoryTracking name;
    StringWithMemoryTracking encoding;
    StringWithMemoryTracking data;
};

struct MCAPChannel
{
    UInt16 id = 0;
    /// Zero if the channel has no schema.
    UInt16 schema_id = 0;
    StringWithMemoryTracking topic;
    StringWithMemoryTracking message_encoding;
    MCAPMap metadata;
};

class MCAPRecordFields
{
public:
    MCAPRecordFields(std::string_view fields_, std::string_view record_name_)
        : fields(fields_)
        , record_name(record_name_)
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

    template <typename T>
    T read()
    {
        return unalignedLoadLittleEndian<T>(take(sizeof(T)).data());
    }

    /// A string or a map has its size in 4 bytes before its bytes.
    std::string_view readPrefixed()
    {
        return take(read<UInt32>());
    }

    MCAPMap readMap();

    std::string_view takeRest()
    {
        return std::exchange(fields, {});
    }

    [[nodiscard]] bool empty() const { return fields.empty(); }

private:
    std::string_view fields;
    std::string_view record_name;

    [[noreturn]] void throwTooShort(UInt64 size) const;
};

MCAPSchema readMCAPSchema(std::string_view record);
MCAPChannel readMCAPChannel(std::string_view record);

[[noreturn]] void throwZeroMCAPOpcode();

inline MCAPRecordHeader parseMCAPRecordHeader(std::string_view bytes)
{
    chassert(bytes.size() == mcap_record_header_size);
    if (bytes[0] == 0) [[unlikely]]
        throwZeroMCAPOpcode();
    return {static_cast<MCAPOpcode>(bytes[0]), unalignedLoadLittleEndian<UInt64>(bytes.data() + sizeof(UInt8))};
}

/// Calls `f` with the opcode and the content of each record. `name` is what holds the records, for the messages of exceptions.
template <typename F>
void forEachMCAPRecord(std::string_view records, std::string_view name, F && f)
{
    MCAPRecordFields fields(records, name);
    while (!fields.empty())
    {
        const MCAPRecordHeader header = parseMCAPRecordHeader(fields.take(mcap_record_header_size));
        f(header.opcode, fields.take(header.size));
    }
}

void readMCAPMagic(ReadBuffer & in, std::string_view place);
MCAPRecordHeader readMCAPRecordHeader(ReadBuffer & in);
void skipMCAPRecord(ReadBuffer & in, UInt64 size);
/// Returns the record in place if the working buffer of `in` has it all, otherwise in `buffer`.
std::string_view readMCAPRecord(ReadBuffer & in, UInt64 size, PaddedPODArray<char> & buffer);

/// Return false if the input ends before the end of the magic bytes or of the record.
bool tryReadMCAPMagic(ReadBuffer & in, std::string_view place);
bool tryReadMCAPRecordHeader(ReadBuffer & in, MCAPRecordHeader & header);
bool trySkipMCAPRecord(ReadBuffer & in, UInt64 size);
bool tryReadMCAPRecord(ReadBuffer & in, UInt64 size, PaddedPODArray<char> & buffer, std::string_view & record);

/// The times of MCAP are unsigned nanoseconds, so the ones after the year 2262 are saturated.
Int64 mcapTimeToDateTime64(UInt64 nanoseconds);

}
