#include <Processors/Formats/Impl/MCAPSummary.h>

#include <Common/Exception.h>
#include <Processors/Formats/Impl/MCAPFile.h>

#include <algorithm>

namespace DB
{

namespace ErrorCodes
{
    extern const int INCORRECT_DATA;
}

namespace
{

MCAPStatistics readStatistics(std::string_view record)
{
    MCAPRecordFields fields(record, "Statistics record");
    MCAPStatistics statistics;
    statistics.message_count = fields.read<UInt64>();
    /// The numbers of schemas, channels, attachments and metadata records.
    fields.skip(sizeof(UInt16) + 3 * sizeof(UInt32));
    statistics.chunk_count = fields.read<UInt32>();
    statistics.message_start_time = fields.read<UInt64>();
    statistics.message_end_time = fields.read<UInt64>();

    MCAPRecordFields counts = fields.readNested();
    while (!counts.empty())
    {
        const auto channel_id = counts.read<UInt16>();
        statistics.channel_message_counts[channel_id] = counts.read<UInt64>();
    }
    return statistics;
}

MCAPChunkIndex readChunkIndex(std::string_view record)
{
    MCAPRecordFields fields(record, "Chunk Index record");
    MCAPChunkIndex chunk;
    chunk.message_start_time = fields.read<UInt64>();
    chunk.message_end_time = fields.read<UInt64>();
    chunk.offset = fields.read<UInt64>();
    chunk.length = fields.read<UInt64>();

    MCAPRecordFields message_index_offsets = fields.readNested();
    chunk.channel_ids.reserve(message_index_offsets.size() / (sizeof(UInt16) + sizeof(UInt64)));
    while (!message_index_offsets.empty())
    {
        chunk.channel_ids.push_back(message_index_offsets.read<UInt16>());
        message_index_offsets.skip(sizeof(UInt64));
    }

    /// The length of the message indexes.
    fields.skip(sizeof(UInt64));
    chunk.compression.assign(fields.readPrefixed());
    chunk.compressed_size = fields.read<UInt64>();
    chunk.uncompressed_size = fields.read<UInt64>();
    return chunk;
}

MCAPAttachmentIndex readAttachmentIndex(std::string_view record)
{
    MCAPRecordFields fields(record, "Attachment Index record");
    MCAPAttachmentIndex attachment;
    attachment.offset = fields.read<UInt64>();
    attachment.length = fields.read<UInt64>();
    attachment.log_time = fields.read<UInt64>();
    /// The time when the attachment was created.
    fields.skip(sizeof(UInt64));
    attachment.data_size = fields.read<UInt64>();
    attachment.name.assign(fields.readPrefixed());
    attachment.media_type.assign(fields.readPrefixed());
    return attachment;
}

ByteRange readMetadataIndex(std::string_view record)
{
    MCAPRecordFields fields(record, "Metadata Index record");
    const auto offset = fields.read<UInt64>();
    const auto length = fields.read<UInt64>();
    return {offset, length};
}

void addRecord(MCAPSummary & summary, MCAPOpcode opcode, std::string_view record)
{
    switch (opcode)
    {
        case MCAPOpcode::Schema:
        {
            MCAPSchema schema = readMCAPSchema(record);
            /// The specification tells readers to ignore a schema with this id, which means that a channel has no schema.
            if (schema.id != 0)
                summary.schemas.push_back(std::move(schema));
            break;
        }
        case MCAPOpcode::Channel:
            summary.channels.push_back(readMCAPChannel(record));
            break;
        case MCAPOpcode::Statistics:
            summary.statistics = readStatistics(record);
            break;
        case MCAPOpcode::ChunkIndex:
            summary.chunks.push_back(readChunkIndex(record));
            break;
        case MCAPOpcode::AttachmentIndex:
            summary.attachments.push_back(readAttachmentIndex(record));
            break;
        case MCAPOpcode::MetadataIndex:
            summary.metadata.push_back(readMetadataIndex(record));
            break;
        default:
            break;
    }
}

/// Returns the place of the Chunk Index records, which are next to each other, or an empty range if it is not known.
ByteRange findChunkIndexes(std::string_view summary_offsets, ByteRange groups)
{
    ByteRange res;
    forEachMCAPRecord(summary_offsets, "summary section", [&](MCAPOpcode opcode, std::string_view record)
    {
        if (opcode != MCAPOpcode::SummaryOffset)
            return;

        MCAPRecordFields fields(record, "Summary Offset record");
        const auto group_opcode = static_cast<MCAPOpcode>(fields.read<UInt8>());
        const auto offset = fields.read<UInt64>();
        const auto length = fields.read<UInt64>();
        if (group_opcode == MCAPOpcode::ChunkIndex)
            res = {offset, length};
    });
    if (groups.intersect(res).size != res.size)
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "Damaged MCAP file: a Summary Offset record refers to {} bytes at {}, which are not in the summary section", res.size, res.offset);
    return res;
}

/// The offsets of the summary section and of its Summary Offset records, and a checksum.
constexpr UInt64 footer_record_size = mcap_record_header_size + 2 * sizeof(UInt64) + sizeof(UInt32);

bool isTruncated(MCAPFile & file)
{
    return file.size() < mcap_magic.size() + footer_record_size + mcap_magic.size()
        || file.read({file.size() - mcap_magic.size(), mcap_magic.size()}) != mcap_magic;
}

}

MCAPSummary readMCAPSummary(MCAPFile & file, bool with_chunks, bool allow_truncated_file)
{
    MCAPSummary summary;
    if (isTruncated(file))
    {
        checkMCAPMagic(file.read({0, std::min<UInt64>(file.size(), mcap_magic.size())}));
        if (!allow_truncated_file)
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "The MCAP file is truncated: it does not end with the magic bytes, for example because the recording was interrupted. "
                "Enable the setting `input_format_mcap_allow_truncated_file` to read such files");
        return summary;
    }

    const UInt64 footer_offset = file.size() - mcap_magic.size() - footer_record_size;
    MCAPRecordFields footer(file.readRecord({footer_offset, footer_record_size}, MCAPOpcode::Footer), "Footer record");
    const auto summary_offset = footer.read<UInt64>();
    const auto summary_offsets_offset = footer.read<UInt64>();
    if (summary_offset == 0)
        return summary;

    const UInt64 groups_end = summary_offsets_offset == 0 ? footer_offset : summary_offsets_offset;
    if (summary_offset > groups_end || groups_end > footer_offset)
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "Damaged MCAP file: its summary section is from {} to {}, and its Footer record is at {}",
            summary_offset, groups_end, footer_offset);

    const ByteRange groups{summary_offset, groups_end - summary_offset};
    const ByteRange chunk_indexes = findChunkIndexes(file.read({groups_end, footer_offset - groups_end}), groups);
    const auto [before, after] = groups.subtract(with_chunks ? ByteRange{} : chunk_indexes);
    for (const ByteRange & range : {before, after})
    {
        forEachMCAPRecord(file.read(range), "summary section", [&](MCAPOpcode opcode, std::string_view record)
        {
            if (with_chunks || opcode != MCAPOpcode::ChunkIndex)
                addRecord(summary, opcode, record);
        });
    }
    return summary;
}

}
