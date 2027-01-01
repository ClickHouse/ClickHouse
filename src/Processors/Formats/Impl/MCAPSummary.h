#pragma once

#include <Common/MapWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <IO/ByteRange.h>
#include <Processors/Formats/Impl/MCAPRecords.h>

#include <optional>

namespace DB
{

class MCAPFile;

struct MCAPStatistics
{
    UInt64 message_count = 0;
    UInt16 schema_count = 0;
    UInt32 channel_count = 0;
    UInt32 chunk_count = 0;
    /// The times are zero if the file has no messages.
    UInt64 message_start_time = 0;
    UInt64 message_end_time = 0;
    /// Empty if the writer did not count the messages of each channel.
    UnorderedMapWithMemoryTracking<UInt16, UInt64> channel_message_counts;
    bool has_all_messages_in_channel_counts = false;

    [[nodiscard]] bool canHaveMessages(UInt16 channel_id) const
    {
        const auto count = channel_message_counts.find(channel_id);
        return !has_all_messages_in_channel_counts || (count != channel_message_counts.end() && count->second != 0);
    }
};

struct MCAPChunkIndex
{
    UInt64 message_start_time = 0;
    UInt64 message_end_time = 0;
    ByteRange range;
    /// The Message Index records of the chunk are right after it.
    UInt64 message_index_length = 0;
    StringWithMemoryTracking compression;
    UInt64 compressed_size = 0;
    UInt64 uncompressed_size = 0;
    /// The channels that have a Message Index record for the chunk. Empty if the writer does not write these records.
    VectorWithMemoryTracking<UInt16> channel_ids;
};

struct MCAPAttachmentIndex
{
    ByteRange range;
    UInt64 log_time = 0;
    UInt64 data_size = 0;
    StringWithMemoryTracking name;
    StringWithMemoryTracking media_type;
};

/// The summary section of a file. It is optional, and so is every part of it.
struct MCAPSummary
{
    bool is_file_truncated = false;
    std::optional<MCAPStatistics> statistics;
    /// By id.
    MapWithMemoryTracking<UInt16, MCAPSchema> schemas;
    MapWithMemoryTracking<UInt16, MCAPChannel> channels;
    VectorWithMemoryTracking<MCAPChunkIndex> chunks;
    VectorWithMemoryTracking<MCAPAttachmentIndex> attachments;
    /// The places of the Metadata records.
    VectorWithMemoryTracking<ByteRange> metadata;
    /// The offset of the summary section, or zero without it.
    UInt64 data_end = 0;
};

/// The Chunk Index records are most of the summary section of a long recording. Without `with_chunks`
/// they are not even read from the storage, if the file has their Summary Offset record.
/// With `allow_truncated_file` the summary of a file without its end has only `is_file_truncated`.
MCAPSummary readMCAPSummary(MCAPFile & file, bool with_chunks, bool allow_truncated_file);

}
