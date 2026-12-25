#include <Processors/Formats/Impl/MCAPSequentialReader.h>

#include <Common/Exception.h>
#include <IO/ReadBuffer.h>
#include <base/unaligned.h>

#include <algorithm>

namespace DB
{

namespace ErrorCodes
{
    extern const int INCORRECT_DATA;
}

/// Small chunks and records are read together, so that a block has more than a few rows.
static constexpr size_t min_size_to_read = 1024 * 1024;

MCAPSequentialReader::MCAPSequentialReader(ReadBuffer & in_, bool verify_checksums_, bool allow_truncated_file_)
    : in(in_)
    , allow_truncated_file(allow_truncated_file_)
    , chunk_reader(verify_checksums_)
{
}

bool MCAPSequentialReader::read(PaddedPODArray<char> & records)
{
    records.clear();
    while (section != Section::End && records.size() < min_size_to_read)
    {
        if (readRecord(records))
            continue;
        if (!allow_truncated_file)
            throwTruncatedMCAPFile();
        section = Section::End;
    }
    return !records.empty();
}

std::string_view MCAPSequentialReader::readBytes(UInt64 size)
{
    if (size == 0)
        return {};

    if (!in.eof() && in.available() >= size)
    {
        const std::string_view bytes(in.position(), size);
        in.position() += size;
        return bytes;
    }

    /// The buffer grows as the bytes arrive, so a damaged size does not allocate more than the input has.
    buffer.clear();
    while (buffer.size() < size && !in.eof())
    {
        const size_t part_size = std::min<UInt64>(in.available(), size - buffer.size());
        buffer.insert(in.position(), in.position() + part_size);
        in.position() += part_size;
    }
    return {buffer.data(), buffer.size()};
}

bool MCAPSequentialReader::readRecord(PaddedPODArray<char> & records)
{
    if (section == Section::Magic)
    {
        checkMCAPMagic(readBytes(mcap_magic.size()));
        section = Section::Data;
    }

    const std::string_view header_bytes = readBytes(mcap_record_header_size);
    if (header_bytes.size() != mcap_record_header_size)
        return false;
    const MCAPRecordHeader header = MCAPRecordFields(header_bytes, "record").readHeader();

    const bool has_messages = header.opcode == MCAPOpcode::Message || header.opcode == MCAPOpcode::Chunk;
    if (section == Section::Summary && has_messages)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Damaged MCAP file: it has messages after the Data End record");

    /// The summary section repeats the schemas and the channels of the data section.
    const bool is_needed = has_messages
        || (section == Section::Data && (header.opcode == MCAPOpcode::Schema || header.opcode == MCAPOpcode::Channel));
    if (!is_needed)
    {
        if (in.tryIgnore(header.size) != header.size)
            return false;
        if (header.opcode == MCAPOpcode::Footer)
            return readEnd();
        if (header.opcode == MCAPOpcode::DataEnd)
            section = Section::Summary;
        return true;
    }

    const std::string_view record = readBytes(header.size);
    if (record.size() != header.size)
        return false;

    if (header.opcode == MCAPOpcode::Chunk)
    {
        chunk_reader.append(record, records);
        return true;
    }

    const size_t offset = records.size();
    records.resize(offset + mcap_record_header_size);
    records[offset] = static_cast<char>(header.opcode);
    unalignedStoreLittleEndian<UInt64>(records.data() + offset + sizeof(UInt8), header.size);
    records.insert(record.data(), record.data() + record.size());
    return true;
}

bool MCAPSequentialReader::readEnd()
{
    const std::string_view magic = readBytes(mcap_magic.size());
    if (magic.size() != mcap_magic.size())
        return false;
    if (magic != mcap_magic || !in.eof())
        throw Exception(ErrorCodes::INCORRECT_DATA, "Damaged MCAP file: it does not end with the magic bytes after the Footer record");
    section = Section::End;
    return true;
}

}
