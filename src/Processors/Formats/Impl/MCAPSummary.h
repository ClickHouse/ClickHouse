#pragma once

#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Processors/Formats/Impl/MCAPRecords.h>

#include <optional>

namespace DB
{

class SeekableReadBuffer;
struct FormatSettings;

struct MCAPStatistics
{
    UInt64 message_count = 0;
    UInt16 schema_count = 0;
    UInt32 channel_count = 0;
    UInt32 chunk_count = 0;
    UInt64 message_start_time = 0;
    UInt64 message_end_time = 0;
    /// Empty if the writer did not count the messages of each channel.
    UnorderedMapWithMemoryTracking<UInt16, UInt64> channel_message_counts;
};

struct MCAPChunkIndex
{
    UInt64 message_start_time = 0;
    UInt64 message_end_time = 0;
    UInt64 offset = 0;
    UInt64 length = 0;
    /// The Message Index records of the chunk are right after it.
    UInt64 message_index_length = 0;
    StringWithMemoryTracking compression;
    UInt64 compressed_size = 0;
    UInt64 uncompressed_size = 0;
    /// The channels that have a Message Index record for the chunk. Empty if the writer did not write them.
    VectorWithMemoryTracking<UInt16> channel_ids;
};

struct MCAPAttachmentIndex
{
    UInt64 offset = 0;
    UInt64 length = 0;
    UInt64 log_time = 0;
    UInt64 data_size = 0;
    StringWithMemoryTracking name;
    StringWithMemoryTracking media_type;
};

/// The place of a Metadata record.
struct MCAPMetadataIndex
{
    UInt64 offset = 0;
    UInt64 length = 0;
};

/// The end of a file, which is read to get the summary section.
struct MCAPTail
{
    PaddedPODArray<char> bytes;
    UInt64 offset = 0;

    /// Returns null if a part of the range is before the tail.
    [[nodiscard]] const char * find(UInt64 range_offset, UInt64 range_size) const
    {
        if (range_offset < offset || range_size > bytes.size() || range_offset - offset > bytes.size() - range_size)
            return nullptr;
        return bytes.data() + (range_offset - offset);
    }
};

/// What the summary section of a file has. Every part of it is optional.
struct MCAPSummary
{
    /// The data section ends here. It is the offset of the summary section or, without it, of the Footer record.
    UInt64 data_end = 0;
    std::optional<MCAPStatistics> statistics;
    VectorWithMemoryTracking<MCAPSchema> schemas;
    VectorWithMemoryTracking<MCAPChannel> channels;
    /// Empty if they were not asked for.
    VectorWithMemoryTracking<MCAPChunkIndex> chunks;
    VectorWithMemoryTracking<MCAPAttachmentIndex> attachments;
    VectorWithMemoryTracking<MCAPMetadataIndex> metadata;

    MCAPTail tail;
};

/// Returns the input if it supports seek and has a known size, which goes to `file_size`.
SeekableReadBuffer * tryGetSeekableMCAPInput(ReadBuffer & in, const FormatSettings & format_settings, size_t & file_size);

/// Makes `in` read from `begin` and, for a remote storage, request nothing after `end`.
void seekToMCAPRange(SeekableReadBuffer & in, UInt64 begin, UInt64 end);

/// Reads the Footer record and the summary section. It usually takes one read of the end of the file.
/// The Chunk Index records are most of the summary section of a long recording. Without `with_chunk_indexes`
/// they are not read from the storage, if the file has the offsets of all the groups of its summary section.
/// With `allow_truncated_file`, a file that ends before its Footer record gives a summary without parts.
MCAPSummary readMCAPSummary(SeekableReadBuffer & in, size_t file_size, bool with_chunk_indexes, bool allow_truncated_file);

}
