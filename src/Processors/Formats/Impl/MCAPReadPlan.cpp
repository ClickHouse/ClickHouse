#include <Processors/Formats/Impl/MCAPReadPlan.h>

#include <Common/Exception.h>
#include <Common/UnorderedSetWithMemoryTracking.h>

#include <algorithm>

namespace DB
{

namespace ErrorCodes
{
    extern const int INCORRECT_DATA;
}

namespace
{

/// A Message Index record has the id of a channel and the size of its entries. An entry has a time and an offset.
constexpr UInt64 message_index_record_size = mcap_record_header_size + sizeof(UInt16) + sizeof(UInt32);
constexpr UInt64 message_index_entry_size = 2 * sizeof(UInt64);

/// A Message record has at least a channel, a sequence number and two times.
constexpr UInt64 min_message_record_size = mcap_record_header_size + sizeof(UInt16) + sizeof(UInt32) + 2 * sizeof(UInt64);

/// A part gets chunks until it has as many bytes. A remote storage needs larger reads.
constexpr UInt64 local_part_size = 1024 * 1024;
constexpr UInt64 remote_part_size = 4 * 1024 * 1024;
constexpr UInt64 max_part_uncompressed_size = 16 * 1024 * 1024;
/// So many bytes without messages, such as the message indexes of a chunk, are cheaper to read than to skip.
constexpr UInt64 max_gap_size = 64 * 1024;
/// More bytes outside of chunks are most likely attachments, so they are not read into memory as one part.
constexpr UInt64 max_size_outside_of_chunks = 16 * 1024 * 1024;
/// While a remote storage answers a request, the same connection could read about as many bytes.
constexpr UInt64 remote_request_cost = 2 * 1024 * 1024;

using Ranges = VectorWithMemoryTracking<MCAPPart::Range>;

/// The number of messages that the message indexes of the chunk have. It is known if there is a record for each listed channel and nothing else.
std::optional<UInt64> getNumIndexedMessages(const MCAPChunkIndex & chunk)
{
    const UInt64 records_size = message_index_record_size * chunk.channel_ids.size();
    if (chunk.channel_ids.empty() || chunk.message_index_length < records_size
        || (chunk.message_index_length - records_size) % message_index_entry_size != 0)
        return std::nullopt;
    return (chunk.message_index_length - records_size) / message_index_entry_size;
}

/// The times and the channels that the messages outside of chunks can have.
MCAPChunkIndex getBoundsOutsideOfChunks(const MCAPStatistics & statistics)
{
    MCAPChunkIndex bounds;
    bounds.message_start_time = statistics.message_start_time;
    bounds.message_end_time = statistics.message_end_time;

    UInt64 num_counted_messages = 0;
    for (const auto & [channel_id, num_messages] : statistics.channel_message_counts)
    {
        num_counted_messages += num_messages;
        if (num_messages != 0)
            bounds.channel_ids.push_back(channel_id);
    }
    /// The channels are not known if the writer did not count the messages of each of them.
    if (num_counted_messages != statistics.message_count)
        bounds.channel_ids.clear();
    return bounds;
}

VectorWithMemoryTracking<const MCAPChunkIndex *> getOrderedChunks(const MCAPSummary & summary)
{
    VectorWithMemoryTracking<const MCAPChunkIndex *> chunks;
    chunks.reserve(summary.chunks.size());
    for (const auto & chunk : summary.chunks)
        chunks.push_back(&chunk);
    std::ranges::sort(chunks, {}, &MCAPChunkIndex::offset);

    UInt64 position = mcap_magic.size();
    for (const auto * chunk : chunks)
    {
        if (chunk->offset < position || chunk->offset > summary.data_end || chunk->length > summary.data_end - chunk->offset
            || chunk->message_index_length > summary.data_end - chunk->offset - chunk->length)
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "Damaged MCAP file: its index of chunks has a chunk of {} bytes at {} with {} bytes of message indexes, "
                "which is not between {} and {}. The file is read without the index if the setting `input_format_allow_seeks` is disabled",
                chunk->length, chunk->offset, chunk->message_index_length, position, summary.data_end);
        position = chunk->offset + chunk->length + chunk->message_index_length;
    }
    return chunks;
}

/// The attachments and the metadata records in the order of the file.
Ranges getRangesWithoutMessages(const MCAPSummary & summary)
{
    Ranges ranges;
    ranges.reserve(summary.attachments.size() + summary.metadata.size());
    for (const auto & attachment : summary.attachments)
        ranges.push_back({attachment.offset, attachment.length});
    for (const auto & metadata : summary.metadata)
        ranges.push_back({metadata.offset, metadata.length});
    std::ranges::sort(ranges, {}, &MCAPPart::Range::offset);
    return ranges;
}

class PlanBuilder
{
public:
    PlanBuilder(const MCAPSummary & summary, bool is_remote_, bool use_message_index_)
        : is_remote(is_remote_)
        , use_message_index(use_message_index_)
        , ranges_without_messages(getRangesWithoutMessages(summary))
    {
    }

    void addChunk(const MCAPChunkIndex & chunk)
    {
        /// The entries of a message index are what is left of the messages after decompression.
        if (use_message_index)
            add(MCAPPart::Kind::MessageIndexes, {chunk.offset + chunk.length, chunk.message_index_length}, chunk.message_index_length, 0);
        else
            add(MCAPPart::Kind::Records, {chunk.offset, chunk.length}, chunk.uncompressed_size, 1);
    }

    void skipChunk()
    {
        ++plan.num_pruned_chunks;
        is_after_skipped_chunk = true;
    }

    /// Returns false if there are too many bytes outside of chunks.
    bool addOutsideOfChunks(UInt64 begin, UInt64 end)
    {
        for (; next_without_messages < ranges_without_messages.size() && begin < end; ++next_without_messages)
        {
            const auto & range = ranges_without_messages[next_without_messages];
            if (range.offset < begin || range.offset >= end || range.size > end - range.offset)
                break;
            if (!addRecords(begin, range.offset))
                return false;
            begin = range.end();
        }
        return addRecords(begin, end);
    }

    MCAPReadPlan plan;

private:
    const bool is_remote;
    const bool use_message_index;
    const Ranges ranges_without_messages;
    size_t next_without_messages = 0;
    bool is_after_skipped_chunk = false;

    [[nodiscard]] bool hasSpace(const MCAPPart & part, UInt64 uncompressed_size) const
    {
        return part.size < (is_remote ? remote_part_size : local_part_size)
            && part.uncompressed_size < max_part_uncompressed_size
            && uncompressed_size <= max_part_uncompressed_size - part.uncompressed_size;
    }

    void add(MCAPPart::Kind kind, MCAPPart::Range range, UInt64 uncompressed_size, size_t num_chunks)
    {
        auto & parts = plan.parts;
        /// The records outside of chunks are before the chunks of a part.
        const bool has_space = !parts.empty() && parts.back().kind == kind && hasSpace(parts.back(), uncompressed_size)
            && (num_chunks != 0 || parts.back().num_chunks == 0);
        const bool is_near = has_space && kind == MCAPPart::Kind::Records && !is_after_skipped_chunk
            && range.offset - parts.back().ranges.back().end() <= max_gap_size;
        is_after_skipped_chunk = false;

        /// A read of a local file is cheap, so a part of it can have many. A remote storage answers the requests of different parts at once.
        if (!has_space || (is_remote && !is_near))
        {
            parts.emplace_back();
            parts.back().kind = kind;
        }

        auto & part = parts.back();
        if (is_near)
        {
            const auto last = part.ranges.back();
            part.ranges.pop_back();
            part.size -= last.size;
            range = {last.offset, range.end() - last.offset};
        }
        part.ranges.push_back(range);
        part.size += range.size;
        part.uncompressed_size += uncompressed_size;
        part.num_chunks += num_chunks;
    }

    bool addRecords(UInt64 begin, UInt64 end)
    {
        /// Such as the Data End record.
        if (end - begin < min_message_record_size)
            return true;
        if (end - begin > max_size_outside_of_chunks)
            return false;
        add(MCAPPart::Kind::Records, {begin, end - begin}, end - begin, 0);
        return true;
    }
};

}

bool hasAllMCAPChunksAndChannels(const MCAPSummary & summary)
{
    const auto & statistics = summary.statistics;
    if (!statistics || statistics->chunk_count != summary.chunks.size())
        return false;

    UnorderedSetWithMemoryTracking<UInt16> schema_ids;
    for (const auto & schema : summary.schemas)
        schema_ids.insert(schema.id);

    UnorderedSetWithMemoryTracking<UInt16> channel_ids;
    for (const auto & channel : summary.channels)
        if (channel.schema_id == 0 || schema_ids.contains(channel.schema_id))
            channel_ids.insert(channel.id);

    /// Without the number of messages of each channel it is not known which channels have messages, so all of them are needed.
    /// With it, the statistics of some writers count only the channels that have messages, and the summary section has more.
    if (statistics->channel_message_counts.empty()
        && (statistics->channel_count != channel_ids.size() || statistics->schema_count != schema_ids.size()))
        return false;

    for (const auto & [channel_id, num_messages] : statistics->channel_message_counts)
        if (num_messages != 0 && !channel_ids.contains(channel_id))
            return false;

    for (const auto & chunk : summary.chunks)
        for (const UInt16 channel_id : chunk.channel_ids)
            if (!channel_ids.contains(channel_id))
                return false;

    return true;
}

std::optional<MCAPReadPlan>
planMCAPRead(const MCAPSummary & summary, const MCAPChunkPredicate & is_chunk_needed, bool can_use_message_index, bool is_remote)
{
    const auto chunks = getOrderedChunks(summary);

    VectorWithMemoryTracking<UInt8> needed(chunks.size());
    std::optional<UInt64> num_indexed_messages = 0;
    UInt64 num_needed = 0;
    UInt64 chunk_bytes = 0;
    UInt64 index_bytes = 0;
    for (size_t i = 0; i < chunks.size(); ++i)
    {
        const auto num_messages = getNumIndexedMessages(*chunks[i]);
        num_indexed_messages = num_indexed_messages && num_messages ? std::optional(*num_indexed_messages + *num_messages) : std::nullopt;

        needed[i] = is_chunk_needed(*chunks[i]);
        if (needed[i])
        {
            ++num_needed;
            chunk_bytes += chunks[i]->length;
            index_bytes += chunks[i]->message_index_length;
        }
    }

    const auto & statistics = *summary.statistics;
    const bool are_all_messages_indexed = num_indexed_messages == statistics.message_count;

    /// Adjacent chunks take one request, also with the records before them. The message indexes of each chunk take their own.
    const UInt64 num_chunk_requests = std::min(num_needed, chunk_bytes / remote_part_size + 1);
    const UInt64 chunks_cost = chunk_bytes + (is_remote ? num_chunk_requests * remote_request_cost : 0);
    const UInt64 indexes_cost = index_bytes + (is_remote ? (num_needed + 1) * remote_request_cost : 0);
    const bool use_message_index = can_use_message_index && are_all_messages_indexed && indexes_cost < chunks_cost;

    /// No index has the messages outside of chunks, only the statistics can tell that no message of the file is needed. Some writers
    /// write wrong times there, mostly zeros, so the statistics are used if the index of chunks agrees with them. The times of a chunk
    /// without messages are also zeros.
    const auto is_inside_statistics = [&](const MCAPChunkIndex * chunk)
    {
        return statistics.message_start_time <= chunk->message_start_time && chunk->message_end_time <= statistics.message_end_time;
    };
    const bool can_use_statistics
        = statistics.message_end_time != 0 && !chunks.empty() && std::ranges::all_of(chunks, is_inside_statistics);
    const bool is_outside_of_chunks_needed
        = num_needed != 0 || !can_use_statistics || is_chunk_needed(getBoundsOutsideOfChunks(statistics));

    PlanBuilder builder(summary, is_remote, use_message_index);
    UInt64 position = mcap_magic.size();
    for (size_t i = 0; i < chunks.size(); ++i)
    {
        if (is_outside_of_chunks_needed && !builder.addOutsideOfChunks(position, chunks[i]->offset))
            return std::nullopt;
        if (needed[i])
            builder.addChunk(*chunks[i]);
        else
            builder.skipChunk();
        position = chunks[i]->offset + chunks[i]->length + chunks[i]->message_index_length;
    }

    if (is_outside_of_chunks_needed && !builder.addOutsideOfChunks(position, summary.data_end))
        return std::nullopt;

    return std::move(builder.plan);
}

}
