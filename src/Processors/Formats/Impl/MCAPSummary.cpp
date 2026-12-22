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

void readRecords(ReadBuffer & in, UInt64 size, MCAPSummary & summary)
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

        switch (header.opcode)
        {
            case MCAPOpcode::Schema:
            case MCAPOpcode::Channel:
            case MCAPOpcode::Statistics:
            case MCAPOpcode::ChunkIndex:
            case MCAPOpcode::AttachmentIndex:
            case MCAPOpcode::MetadataIndex:
                addRecord(summary, header.opcode, readMCAPRecord(in, header.size, buffer));
                break;
            default:
                skipMCAPRecord(in, header.size);
        }
    }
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

MCAPSummary readMCAPSummary(SeekableReadBuffer & in, size_t file_size)
{
    const size_t magic_and_footer_size = mcap_footer_size + mcap_magic.size();
    if (file_size < mcap_magic.size() + magic_and_footer_size)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Not an MCAP file: it has only {} bytes", file_size);

    const size_t tail_size = std::min(file_size, tail_size_limit);
    const size_t tail_offset = file_size - tail_size;
    PaddedPODArray<char> tail(tail_size);
    in.seek(tail_offset, SEEK_SET);
    in.readStrict(tail.data(), tail_size);

    const size_t footer_offset = file_size - magic_and_footer_size;
    const char * footer = tail.data() + (footer_offset - tail_offset);
    if (std::string_view(footer + mcap_footer_size, mcap_magic.size()) != mcap_magic)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Not an MCAP file: the magic bytes are wrong at the end of the file");

    const MCAPRecordHeader footer_header = parseMCAPRecordHeader({footer, mcap_record_header_size});
    if (footer_header.opcode != MCAPOpcode::Footer || footer_header.size != mcap_footer_size - mcap_record_header_size)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Damaged MCAP file: it does not end with the Footer record");

    MCAPSummary summary;
    summary.data_end = footer_offset;
    summary.tail_offset = tail_offset;

    /// Zero if the file has no summary section.
    if (const auto summary_offset = unalignedLoadLittleEndian<UInt64>(footer + mcap_record_header_size))
    {
        if (summary_offset < mcap_magic.size() || summary_offset > footer_offset)
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "Damaged MCAP file: the summary section starts at {}, and the Footer record starts at {}", summary_offset, footer_offset);

        summary.data_end = summary_offset;
        const size_t summary_size = footer_offset - summary_offset;
        if (summary_offset >= tail_offset)
        {
            ReadBufferFromMemory summary_in(tail.data() + (summary_offset - tail_offset), summary_size);
            readRecords(summary_in, summary_size, summary);
        }
        else
        {
            in.seek(summary_offset, SEEK_SET);
            readRecords(in, summary_size, summary);
        }
    }

    summary.tail = std::move(tail);
    return summary;
}

}
