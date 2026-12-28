#include <Processors/Formats/Impl/MCAPRecords.h>

#include <Common/Exception.h>

#include <algorithm>
#include <limits>

namespace DB
{

namespace ErrorCodes
{
    extern const int INCORRECT_DATA;
}

void MCAPRecordFields::throwTooShort(UInt64 size) const
{
    throw Exception(ErrorCodes::INCORRECT_DATA,
        "Damaged MCAP file: {} bytes do not fit into the {} bytes that are left in the {}", size, fields.size(), name);
}

void MCAPRecordFields::throwZeroOpcode()
{
    throw Exception(ErrorCodes::INCORRECT_DATA, "Damaged MCAP file: a record has the opcode 0, which is not valid");
}

MCAPMap MCAPRecordFields::readMap()
{
    MCAPMap res;
    MCAPRecordFields entries = readNested();
    while (!entries.empty())
    {
        const std::string_view key = entries.readPrefixed();
        const std::string_view value = entries.readPrefixed();
        res.emplace_back(key, value);
    }
    return res;
}

ByteRange MCAPRecordFields::readRange(ByteRange section, UInt64 min_size)
{
    const auto offset = read<UInt64>();
    const auto length = read<UInt64>();
    if (offset < section.offset || offset > section.end() || length > section.end() - offset || length < min_size)
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "Damaged MCAP file: the {} refers to {} bytes at {}, but it must refer to at least {} bytes between {} and {}",
            name, length, offset, min_size, section.offset, section.end());
    return {offset, length};
}

MCAPSchema readMCAPSchema(std::string_view record)
{
    MCAPRecordFields fields(record, "Schema record");
    MCAPSchema schema;
    schema.id = fields.read<UInt16>();
    schema.name.assign(fields.readPrefixed());
    schema.encoding.assign(fields.readPrefixed());
    schema.data.assign(fields.readPrefixed());
    return schema;
}

MCAPChannel readMCAPChannel(std::string_view record)
{
    MCAPRecordFields fields(record, "Channel record");
    MCAPChannel channel;
    channel.id = fields.read<UInt16>();
    channel.schema_id = fields.read<UInt16>();
    channel.topic.assign(fields.readPrefixed());
    channel.message_encoding.assign(fields.readPrefixed());
    channel.metadata = fields.readMap();
    return channel;
}

void checkMCAPMagic(std::string_view start_of_file)
{
    if (!start_of_file.starts_with(mcap_magic))
        throw Exception(ErrorCodes::INCORRECT_DATA, "Not an MCAP file: it does not start with the magic bytes");
}

void throwTruncatedMCAPFile()
{
    throw Exception(ErrorCodes::INCORRECT_DATA,
        "The MCAP file is truncated: it does not end with the magic bytes, for example because the recording was interrupted. "
        "Enable the setting `input_format_mcap_allow_truncated_file` to read such files");
}

Int64 mcapTimeToDateTime64(UInt64 nanoseconds)
{
    return static_cast<Int64>(std::min<UInt64>(nanoseconds, std::numeric_limits<Int64>::max()));
}

}
