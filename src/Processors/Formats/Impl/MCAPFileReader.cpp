#include <Processors/Formats/Impl/MCAPFileReader.h>

#include <Common/Exception.h>
#include <IO/ReadBuffer.h>
#include <base/unaligned.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int CANNOT_READ_ALL_DATA;
    extern const int INCORRECT_DATA;
}

/// Small chunks and records are read together, so that a block has more than a few rows.
static constexpr size_t min_size_to_read = 1024 * 1024;

MCAPFileReader::MCAPFileReader(ReadBuffer & in_, bool verify_checksums_, bool allow_truncated_file_)
    : in(in_)
    , allow_truncated_file(allow_truncated_file_)
    , chunk_reader(verify_checksums_)
{
}

bool MCAPFileReader::read(PaddedPODArray<char> & records)
{
    records.clear();
    while (section != Section::End && records.size() < min_size_to_read)
        readRecord(records);
    return !records.empty();
}

void MCAPFileReader::endTruncatedFile()
{
    if (!allow_truncated_file)
        throw Exception(ErrorCodes::CANNOT_READ_ALL_DATA,
            "Unexpected end of the MCAP file: it ends before its Footer record. "
            "The setting `input_format_mcap_allow_truncated_file` reads the messages before the place where the file ends");

    section = Section::End;
}

void MCAPFileReader::readRecord(PaddedPODArray<char> & records)
{
    if (section == Section::Magic)
    {
        readMCAPMagic(in, "start");
        section = Section::Data;
    }

    MCAPRecordHeader header;
    if (!tryReadMCAPRecordHeader(in, header))
    {
        endTruncatedFile();
        return;
    }

    if (header.opcode == MCAPOpcode::Footer)
    {
        if (!trySkipMCAPRecord(in, header.size) || !tryReadMCAPMagic(in, "end"))
        {
            endTruncatedFile();
            return;
        }
        if (!in.eof())
            throw Exception(ErrorCodes::INCORRECT_DATA, "MCAP file has data after its end");
        section = Section::End;
        return;
    }

    const bool has_messages = header.opcode == MCAPOpcode::Message || header.opcode == MCAPOpcode::Chunk;
    if (section == Section::Summary && has_messages)
        throw Exception(ErrorCodes::INCORRECT_DATA, "MCAP file has messages after the Data End record");

    /// The summary section repeats the schemas and the channels of the data section.
    if (section == Section::Summary
        || !(has_messages || header.opcode == MCAPOpcode::Schema || header.opcode == MCAPOpcode::Channel))
    {
        if (header.opcode == MCAPOpcode::DataEnd)
            section = Section::Summary;
        if (!trySkipMCAPRecord(in, header.size))
            endTruncatedFile();
        return;
    }

    std::string_view record;
    if (!tryReadMCAPRecord(in, header.size, record_buffer, record))
    {
        endTruncatedFile();
        return;
    }

    if (header.opcode == MCAPOpcode::Chunk)
    {
        chunk_reader.append(record, records);
        return;
    }

    const size_t offset = records.size();
    records.resize(offset + mcap_record_header_size);
    records[offset] = static_cast<char>(header.opcode);
    unalignedStoreLittleEndian<UInt64>(records.data() + offset + sizeof(UInt8), header.size);
    records.insert(record.data(), record.data() + record.size());
}

}
