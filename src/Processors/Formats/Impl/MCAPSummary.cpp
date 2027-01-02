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
    statistics.schema_count = fields.read<UInt16>();
    statistics.channel_count = fields.read<UInt32>();
    /// The numbers of attachments and metadata records.
    fields.skip(2 * sizeof(UInt32));
    statistics.chunk_count = fields.read<UInt32>();
    statistics.message_start_time = fields.read<UInt64>();
    statistics.message_end_time = fields.read<UInt64>();

    MCAPRecordFields counts = fields.readNested();
    UInt64 num_counted_messages = 0;
    while (!counts.empty())
    {
        const auto channel_id = counts.read<UInt16>();
        const auto num_messages = counts.read<UInt64>();
        statistics.channel_message_counts[channel_id] = num_messages;
        num_counted_messages += num_messages;
    }
    statistics.has_all_messages_in_channel_counts = num_counted_messages == statistics.message_count;
    return statistics;
}

MCAPChunkIndex readChunkIndex(std::string_view record, ByteRange data_section)
{
    MCAPRecordFields fields(record, "Chunk Index record");
    MCAPChunkIndex chunk;
    chunk.message_start_time = fields.read<UInt64>();
    chunk.message_end_time = fields.read<UInt64>();
    chunk.range = fields.readRange(data_section, mcap_record_header_size);

    MCAPRecordFields message_index_offsets = fields.readNested();
    chunk.channel_ids.reserve(message_index_offsets.size() / (sizeof(UInt16) + sizeof(UInt64)));
    while (!message_index_offsets.empty())
    {
        chunk.channel_ids.push_back(message_index_offsets.read<UInt16>());
        message_index_offsets.skip(sizeof(UInt64));
    }

    chunk.message_index_length = fields.read<UInt64>();
    chunk.compression.assign(fields.readPrefixed());
    chunk.compressed_size = fields.read<UInt64>();
    chunk.uncompressed_size = fields.read<UInt64>();
    return chunk;
}

MCAPAttachmentIndex readAttachmentIndex(std::string_view record, ByteRange data_section)
{
    MCAPRecordFields fields(record, "Attachment Index record");
    MCAPAttachmentIndex attachment;
    attachment.range = fields.readRange(data_section, mcap_record_header_size);
    attachment.log_time = fields.read<UInt64>();
    /// The time when the attachment was created.
    fields.skip(sizeof(UInt64));
    attachment.data_size = fields.read<UInt64>();
    attachment.name.assign(fields.readPrefixed());
    attachment.media_type.assign(fields.readPrefixed());
    return attachment;
}

/// A file can repeat a schema or a channel, but all records with the same id must be identical.
template <typename Record>
void addById(MapWithMemoryTracking<UInt16, Record> & records, Record record, std::string_view name)
{
    const auto [it, is_new] = records.try_emplace(record.id, std::move(record));
    if (!is_new && it->second != record)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Damaged MCAP file: two different {} records have the id {}", name, it->first);
}

void addRecord(MCAPSummary & summary, ByteRange data_section, MCAPOpcode opcode, std::string_view record)
{
    switch (opcode)
    {
        case MCAPOpcode::Schema:
        {
            MCAPSchema schema = readMCAPSchema(record);
            /// The specification tells readers to ignore a schema with this id, which means that a channel has no schema.
            if (schema.id != 0)
                addById(summary.schemas, std::move(schema), "Schema");
            break;
        }
        case MCAPOpcode::Channel:
            addById(summary.channels, readMCAPChannel(record), "Channel");
            break;
        case MCAPOpcode::Statistics:
            summary.statistics = readStatistics(record);
            break;
        case MCAPOpcode::ChunkIndex:
            summary.chunks.push_back(readChunkIndex(record, data_section));
            break;
        case MCAPOpcode::AttachmentIndex:
            summary.attachments.push_back(readAttachmentIndex(record, data_section));
            break;
        case MCAPOpcode::MetadataIndex:
            summary.metadata.push_back(MCAPRecordFields(record, "Metadata Index record").readRange(data_section, mcap_record_header_size));
            break;
        default:
            break;
    }
}

/// Returns the place of the Chunk Index records, which are next to each other, or an empty range if it is not known.
ByteRange findChunkIndexes(std::string_view summary_offsets, ByteRange groups)
{
    ByteRange res;
    VectorWithMemoryTracking<ByteRange> other_groups;
    forEachMCAPRecord(summary_offsets, "summary section", [&](MCAPOpcode opcode, std::string_view record)
    {
        if (opcode != MCAPOpcode::SummaryOffset)
            return;

        MCAPRecordFields fields(record, "Summary Offset record");
        const auto group_opcode = static_cast<MCAPOpcode>(fields.read<UInt8>());
        /// The reference Python writer adds groups without records.
        const ByteRange group = fields.readRange(groups, /* min_size = */ 0);
        if (group_opcode == MCAPOpcode::ChunkIndex)
            res = group;
        else
            other_groups.push_back(group);
    });

    if (std::ranges::any_of(other_groups, [&](ByteRange group) { return group.overlaps(res); }))
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "Damaged MCAP file: the {} bytes of Chunk Index records at {} overlap with other records", res.size, res.offset);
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
    summary.is_file_truncated = isTruncated(file);
    if (summary.is_file_truncated)
    {
        checkMCAPMagic(file.read({0, std::min<UInt64>(file.size(), mcap_magic.size())}));
        if (!allow_truncated_file)
            throwTruncatedMCAPFile();
        return summary;
    }

    const UInt64 footer_offset = file.size() - mcap_magic.size() - footer_record_size;
    MCAPRecordFields footer(file.readRecord({footer_offset, footer_record_size}, MCAPOpcode::Footer), "Footer record");
    const auto summary_offset = footer.read<UInt64>();
    const auto summary_offsets_offset = footer.read<UInt64>();
    if (summary_offset == 0)
        return summary;

    const UInt64 groups_end = summary_offsets_offset == 0 ? footer_offset : summary_offsets_offset;
    if (summary_offset < mcap_magic.size() || summary_offset > groups_end || groups_end > footer_offset)
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "Damaged MCAP file: its summary section is from {} to {}, and its Footer record is at {}",
            summary_offset, groups_end, footer_offset);
    summary.data_end = summary_offset;

    const ByteRange data_section{mcap_magic.size(), summary_offset - mcap_magic.size()};
    const ByteRange groups{summary_offset, groups_end - summary_offset};
    const ByteRange chunk_indexes = findChunkIndexes(file.read({groups_end, footer_offset - groups_end}), groups);
    if (chunk_indexes.size != 0)
    {
        /// A wrong place would hide other records. This read also takes the records before it, so they need no request of their own.
        const UInt64 size_before = chunk_indexes.offset - groups.offset;
        const std::string_view records = file.read(with_chunks ? groups : ByteRange{groups.offset, size_before + mcap_record_header_size});
        if (MCAPRecordFields(records.substr(size_before), "summary section").readHeader().opcode != MCAPOpcode::ChunkIndex)
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "Damaged MCAP file: the Summary Offset record refers to Chunk Index records at {}, but they are not there", chunk_indexes.offset);
    }

    const auto [before, after] = groups.subtract(with_chunks ? ByteRange{} : chunk_indexes);
    for (const ByteRange & range : {before, after})
    {
        forEachMCAPRecord(file.read(range), "summary section", [&](MCAPOpcode opcode, std::string_view record)
        {
            if (with_chunks || opcode != MCAPOpcode::ChunkIndex)
                addRecord(summary, data_section, opcode, record);
        });
    }
    return summary;
}

}
