#include <Processors/Formats/Impl/MCAPSummary.h>

#include <Common/Exception.h>
#include <Formats/FormatSettings.h>
#include <IO/ReadBufferFromMemory.h>
#include <IO/SeekableReadBuffer.h>
#include <IO/WithFileSize.h>

#include <algorithm>

namespace DB
{

namespace ErrorCodes
{
    extern const int INCORRECT_DATA;
}

namespace
{

void addRecord(MCAPSummary & summary, MCAPOpcode opcode, std::string_view record)
{
    switch (opcode)
    {
        case MCAPOpcode::Schema:
        {
            summary.schemas.push_back(readMCAPSchema(record));
            break;
        }
        case MCAPOpcode::Channel:
        {
            summary.channels.push_back(readMCAPChannel(record));
            break;
        }
        case MCAPOpcode::Statistics:
        {
            MCAPRecordFields fields(record, "Statistics");
            MCAPStatistics statistics;
            statistics.message_count = fields.read<UInt64>();
            statistics.schema_count = fields.read<UInt16>();
            statistics.channel_count = fields.read<UInt32>();
            /// The numbers of attachments and of metadata records.
            fields.take(2 * sizeof(UInt32));
            statistics.chunk_count = fields.read<UInt32>();
            statistics.message_start_time = fields.read<UInt64>();
            statistics.message_end_time = fields.read<UInt64>();

            MCAPRecordFields counts(fields.readPrefixed(), "Statistics");
            while (!counts.empty())
            {
                const auto channel_id = counts.read<UInt16>();
                statistics.channel_message_counts[channel_id] = counts.read<UInt64>();
            }
            summary.statistics = std::move(statistics);
            break;
        }
        case MCAPOpcode::ChunkIndex:
        {
            MCAPRecordFields fields(record, "Chunk Index");
            MCAPChunkIndex chunk;
            chunk.message_start_time = fields.read<UInt64>();
            chunk.message_end_time = fields.read<UInt64>();
            chunk.offset = fields.read<UInt64>();
            chunk.length = fields.read<UInt64>();

            MCAPRecordFields message_index_offsets(fields.readPrefixed(), "Chunk Index");
            while (!message_index_offsets.empty())
            {
                chunk.channel_ids.push_back(message_index_offsets.read<UInt16>());
                message_index_offsets.take(sizeof(UInt64));
            }

            chunk.message_index_length = fields.read<UInt64>();
            chunk.compression.assign(fields.readPrefixed());
            chunk.compressed_size = fields.read<UInt64>();
            chunk.uncompressed_size = fields.read<UInt64>();
            summary.chunks.push_back(std::move(chunk));
            break;
        }
        case MCAPOpcode::AttachmentIndex:
        {
            MCAPRecordFields fields(record, "Attachment Index");
            MCAPAttachmentIndex attachment;
            attachment.offset = fields.read<UInt64>();
            attachment.length = fields.read<UInt64>();
            attachment.log_time = fields.read<UInt64>();
            /// The time when the attachment was created.
            fields.take(sizeof(UInt64));
            attachment.data_size = fields.read<UInt64>();
            attachment.name.assign(fields.readPrefixed());
            attachment.media_type.assign(fields.readPrefixed());
            summary.attachments.push_back(std::move(attachment));
            break;
        }
        case MCAPOpcode::MetadataIndex:
        {
            MCAPRecordFields fields(record, "Metadata Index");
            MCAPMetadataIndex metadata;
            metadata.offset = fields.read<UInt64>();
            metadata.length = fields.read<UInt64>();
            summary.metadata.push_back(metadata);
            break;
        }
        default:
            break;
    }
}

constexpr UInt32 opcodeBit(MCAPOpcode opcode)
{
    return 1U << static_cast<UInt8>(opcode);
}

constexpr UInt32 summary_opcodes = opcodeBit(MCAPOpcode::Schema) | opcodeBit(MCAPOpcode::Channel) | opcodeBit(MCAPOpcode::Statistics)
    | opcodeBit(MCAPOpcode::ChunkIndex) | opcodeBit(MCAPOpcode::AttachmentIndex) | opcodeBit(MCAPOpcode::MetadataIndex);

bool hasOpcode(UInt32 opcodes, UInt8 opcode)
{
    return opcode < 32 && (opcodes & (1U << opcode));
}

/// Calls `add_record` for the records with one of `opcodes` and skips the other records.
template <typename AddRecord>
void readRecords(ReadBuffer & in, UInt64 size, UInt32 opcodes, AddRecord && add_record)
{
    PaddedPODArray<char> buffer;
    while (size != 0)
    {
        if (size < mcap_record_header_size)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Damaged MCAP file: the summary section ends inside a record");
        const MCAPRecordHeader header = readMCAPRecordHeader(in);
        size -= mcap_record_header_size;

        if (header.size > size)
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "Damaged MCAP file: a record of {} bytes does not fit into the {} bytes of the summary section that are left",
                header.size, size);
        size -= header.size;

        if (hasOpcode(opcodes, static_cast<UInt8>(header.opcode)))
            add_record(header.opcode, readMCAPRecord(in, header.size, buffer));
        else
            skipMCAPRecord(in, header.size);
    }
}

/// The summary of a file that ends before its Footer record. Such a file still starts as an MCAP file.
MCAPSummary readTruncatedMCAPSummary(SeekableReadBuffer & in, size_t file_size)
{
    seekToMCAPRange(in, 0, std::min(file_size, mcap_magic.size()));
    readMCAPMagic(in, "start");
    in.setReadUntilEnd();

    MCAPSummary summary;
    summary.data_end = file_size;
    return summary;
}

/// The end of a file usually holds its whole summary section, so one read gets it.
constexpr size_t tail_size_limit = 256 * 1024;

}

SeekableReadBuffer * tryGetSeekableMCAPInput(ReadBuffer & in, const FormatSettings & format_settings, size_t & file_size)
{
    auto * seekable = dynamic_cast<SeekableReadBuffer *>(&in);
    const auto size = tryGetFileSizeFromReadBuffer(in);
    if (!format_settings.seekable_read || !seekable || !size || !seekable->checkIfActuallySeekable())
        return nullptr;

    file_size = *size;
    return seekable;
}

void seekToMCAPRange(SeekableReadBuffer & in, UInt64 begin, UInt64 end)
{
    /// The input can be after `end`, and then a new end of the reads is an error before the seek.
    in.setReadUntilEnd();
    in.seek(begin, SEEK_SET);
    in.setReadUntilPosition(end);
}

MCAPSummary readMCAPSummary(SeekableReadBuffer & in, size_t file_size, bool with_chunk_indexes, bool allow_truncated_file)
{
    const size_t magic_and_footer_size = mcap_footer_size + mcap_magic.size();
    if (file_size < mcap_magic.size() + magic_and_footer_size)
    {
        if (allow_truncated_file)
            return readTruncatedMCAPSummary(in, file_size);
        throw Exception(ErrorCodes::INCORRECT_DATA, "Not an MCAP file: it has only {} bytes", file_size);
    }

    MCAPSummary summary;
    MCAPTail & tail = summary.tail;
    tail.bytes.resize_exact(std::min(file_size, tail_size_limit));
    tail.offset = file_size - tail.bytes.size();
    in.seek(tail.offset, SEEK_SET);
    in.readStrict(tail.bytes.data(), tail.bytes.size());

    const size_t footer_offset = file_size - magic_and_footer_size;
    const char * footer = tail.find(footer_offset, magic_and_footer_size);
    if (std::string_view(footer + mcap_footer_size, mcap_magic.size()) != mcap_magic)
    {
        if (allow_truncated_file)
            return readTruncatedMCAPSummary(in, file_size);
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "Not an MCAP file: the magic bytes are wrong at the end of the file. "
            "The setting `input_format_mcap_allow_truncated_file` reads a file that ends before its Footer record");
    }

    const MCAPRecordHeader footer_header = parseMCAPRecordHeader({footer, mcap_record_header_size});
    if (footer_header.opcode != MCAPOpcode::Footer || footer_header.size != mcap_footer_size - mcap_record_header_size)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Damaged MCAP file: it does not end with the Footer record");

    summary.data_end = footer_offset;

    /// Zero if the file has no summary section.
    if (const auto summary_offset = unalignedLoadLittleEndian<UInt64>(footer + mcap_record_header_size))
    {
        if (summary_offset < mcap_magic.size() || summary_offset > footer_offset)
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "Damaged MCAP file: the summary section starts at {}, and the Footer record starts at {}", summary_offset, footer_offset);

        summary.data_end = summary_offset;

        auto read_records = [&](UInt64 offset, UInt64 size, UInt32 opcodes, auto && add_record)
        {
            if (const char * records = tail.find(offset, size))
            {
                ReadBufferFromMemory part_in(records, size);
                readRecords(part_in, size, opcodes, add_record);
                return;
            }

            seekToMCAPRange(in, offset, offset + size);
            readRecords(in, size, opcodes, add_record);
        };

        const UInt32 opcodes = with_chunk_indexes ? summary_opcodes : (summary_opcodes & ~opcodeBit(MCAPOpcode::ChunkIndex));
        VectorWithMemoryTracking<std::pair<UInt64, UInt64>> parts;

        /// Zero if the file has no offsets of the groups of its summary section.
        const auto groups_offset = unalignedLoadLittleEndian<UInt64>(footer + mcap_record_header_size + sizeof(UInt64));
        if (with_chunk_indexes || !groups_offset)
        {
            parts.emplace_back(summary_offset, footer_offset);
        }
        else
        {
            if (groups_offset < summary_offset || groups_offset > footer_offset)
                throw Exception(ErrorCodes::INCORRECT_DATA,
                    "Damaged MCAP file: the offsets of its summary section start at {}, and the summary section is from {} to {}",
                    groups_offset, summary_offset, footer_offset);

            UInt64 size_of_groups = 0;
            read_records(groups_offset, footer_offset - groups_offset, opcodeBit(MCAPOpcode::SummaryOffset),
                [&](MCAPOpcode, std::string_view record)
                {
                    MCAPRecordFields fields(record, "Summary Offset");
                    const auto group_opcode = fields.read<UInt8>();
                    const auto group_offset = fields.read<UInt64>();
                    const auto group_size = fields.read<UInt64>();
                    if (group_offset < summary_offset || group_offset > groups_offset || group_size > groups_offset - group_offset)
                        throw Exception(ErrorCodes::INCORRECT_DATA,
                            "Damaged MCAP file: a Summary Offset record refers to {} bytes at {}", group_size, group_offset);
                    size_of_groups += group_size;
                    if (group_size != 0 && hasOpcode(opcodes, group_opcode))
                        parts.emplace_back(group_offset, group_offset + group_size);
                });

            /// The writer did not write the offset of some group, so it can be anywhere in the section.
            if (size_of_groups != groups_offset - summary_offset)
            {
                parts.clear();
                parts.emplace_back(summary_offset, groups_offset);
            }

            /// The groups that are next to each other take one read.
            std::ranges::sort(parts);
            size_t last = 0;
            for (size_t i = 1; i < parts.size(); ++i)
            {
                if (parts[i].first < parts[last].second)
                    throw Exception(ErrorCodes::INCORRECT_DATA, "Damaged MCAP file: the groups of its summary section overlap");
                if (parts[i].first == parts[last].second)
                    parts[last].second = parts[i].second;
                else
                    parts[++last] = parts[i];
            }
            if (!parts.empty())
                parts.resize(last + 1);
        }

        for (const auto & [begin, end] : parts)
            read_records(begin, end - begin, opcodes, [&](MCAPOpcode opcode, std::string_view record) { addRecord(summary, opcode, record); });
        in.setReadUntilEnd();
    }

    return summary;
}

}
