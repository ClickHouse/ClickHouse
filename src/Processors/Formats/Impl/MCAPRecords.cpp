#include <Processors/Formats/Impl/MCAPRecords.h>

#include <IO/ReadBuffer.h>
#include <Common/Exception.h>

#include <algorithm>
#include <array>
#include <limits>

namespace DB
{

namespace ErrorCodes
{
    extern const int CANNOT_READ_ALL_DATA;
    extern const int INCORRECT_DATA;
}

void MCAPRecordFields::throwTooShort(UInt64 size) const
{
    throw Exception(ErrorCodes::INCORRECT_DATA,
        "Damaged MCAP {} record: a field of {} bytes does not fit into the {} bytes that are left",
        record_name, size, fields.size());
}

MCAPMap MCAPRecordFields::readMap()
{
    MCAPMap res;
    MCAPRecordFields entries(readPrefixed(), record_name);
    while (!entries.empty())
    {
        const std::string_view key = entries.readPrefixed();
        const std::string_view value = entries.readPrefixed();
        res.emplace_back(key, value);
    }
    return res;
}

MCAPSchema readMCAPSchema(std::string_view record)
{
    MCAPRecordFields fields(record, "Schema");
    MCAPSchema schema;
    schema.id = fields.read<UInt16>();
    schema.name.assign(fields.readPrefixed());
    schema.encoding.assign(fields.readPrefixed());
    schema.data.assign(fields.readPrefixed());
    return schema;
}

MCAPChannel readMCAPChannel(std::string_view record)
{
    MCAPRecordFields fields(record, "Channel");
    MCAPChannel channel;
    channel.id = fields.read<UInt16>();
    channel.schema_id = fields.read<UInt16>();
    channel.topic.assign(fields.readPrefixed());
    channel.message_encoding.assign(fields.readPrefixed());
    channel.metadata = fields.readMap();
    return channel;
}

static void readExact(ReadBuffer & in, char * to, size_t size, std::string_view what)
{
    const size_t bytes_read = in.read(to, size);
    if (bytes_read != size)
        throw Exception(ErrorCodes::CANNOT_READ_ALL_DATA,
            "Unexpected end of the MCAP file while reading {}: {} bytes are needed, {} are left", what, size, bytes_read);
}

void readMCAPMagic(ReadBuffer & in, std::string_view place)
{
    if (!tryReadMCAPMagic(in, place))
        throw Exception(ErrorCodes::CANNOT_READ_ALL_DATA, "Unexpected end of the MCAP file while reading the magic bytes");
}

bool tryReadMCAPMagic(ReadBuffer & in, std::string_view place)
{
    std::array<char, mcap_magic.size()> bytes{};
    if (in.read(bytes.data(), bytes.size()) != bytes.size())
        return false;
    if (std::string_view(bytes.data(), bytes.size()) != mcap_magic)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Not an MCAP file: the magic bytes are wrong at the {} of the file", place);
    return true;
}

MCAPRecordHeader parseMCAPRecordHeader(std::string_view bytes)
{
    chassert(bytes.size() == mcap_record_header_size);
    if (bytes[0] == 0)
        throw Exception(ErrorCodes::INCORRECT_DATA, "MCAP record has the opcode 0, which is not valid");
    return {static_cast<MCAPOpcode>(bytes[0]), unalignedLoadLittleEndian<UInt64>(bytes.data() + sizeof(UInt8))};
}

MCAPRecordHeader readMCAPRecordHeader(ReadBuffer & in)
{
    char header[mcap_record_header_size];
    readExact(in, header, sizeof(header), "the header of a record");
    return parseMCAPRecordHeader({header, sizeof(header)});
}

void skipMCAPRecord(ReadBuffer & in, UInt64 size)
{
    const size_t bytes_skipped = in.tryIgnore(size);
    if (bytes_skipped != size)
        throw Exception(ErrorCodes::CANNOT_READ_ALL_DATA,
            "Unexpected end of the MCAP file while reading a record: {} bytes are needed, {} are left", size, bytes_skipped);
}

std::string_view readMCAPRecord(ReadBuffer & in, UInt64 size, PaddedPODArray<char> & buffer)
{
    std::string_view record;
    if (!tryReadMCAPRecord(in, size, buffer, record))
        throw Exception(ErrorCodes::CANNOT_READ_ALL_DATA,
            "Unexpected end of the MCAP file while reading a record: {} bytes are needed, {} are left", size, buffer.size());
    return record;
}

bool tryReadMCAPRecordHeader(ReadBuffer & in, MCAPRecordHeader & header)
{
    char bytes[mcap_record_header_size];
    if (in.read(bytes, sizeof(bytes)) != sizeof(bytes))
        return false;
    header = parseMCAPRecordHeader({bytes, sizeof(bytes)});
    return true;
}

bool trySkipMCAPRecord(ReadBuffer & in, UInt64 size)
{
    return in.tryIgnore(size) == size;
}

bool tryReadMCAPRecord(ReadBuffer & in, UInt64 size, PaddedPODArray<char> & buffer, std::string_view & record)
{
    if (size == 0)
    {
        record = {};
        return true;
    }

    if (!in.eof() && in.available() >= size)
    {
        record = {in.position(), size};
        in.position() += size;
        return true;
    }

    /// The buffer grows as the bytes arrive, so a damaged size does not allocate more than the input has.
    buffer.clear();
    while (buffer.size() < size)
    {
        if (in.eof())
            return false;

        const size_t part_size = std::min<UInt64>(in.available(), size - buffer.size());
        buffer.insert(in.position(), in.position() + part_size);
        in.position() += part_size;
    }
    record = {buffer.data(), buffer.size()};
    return true;
}

Int64 mcapTimeToDateTime64(UInt64 nanoseconds)
{
    return static_cast<Int64>(std::min<UInt64>(nanoseconds, std::numeric_limits<Int64>::max()));
}

}
