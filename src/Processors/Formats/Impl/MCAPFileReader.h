#pragma once

#include <Processors/Formats/Impl/MCAPRecords.h>

#include <memory>

namespace DB
{

class SeekableReadBuffer;
struct MCAPSummary;

/// The offsets of the start and of the end of each range.
using MCAPRanges = VectorWithMemoryTracking<std::pair<UInt64, UInt64>>;

struct MCAPMessage
{
    /// The position of the channel in `MCAPFileReader::getChannels`.
    size_t channel_index = 0;
    UInt32 sequence = 0;
    /// Nanoseconds since the epoch that the writer chose.
    UInt64 log_time = 0;
    UInt64 publish_time = 0;
    /// Valid until the next call of `MCAPFileReader::next`.
    std::string_view data;
};

/// Reads the messages of an MCAP file sequentially, without its summary section and indexes.
class MCAPFileReader
{
public:
    /// With `allow_truncated_file_`, a file that ends before its Footer record ends at its last whole record outside of chunks.
    MCAPFileReader(ReadBuffer & in_, bool verify_checksums_, bool allow_truncated_file_);
    ~MCAPFileReader();

    /// Makes `next` jump over the ranges of the file, which are sorted and start at records, and stop at the end of the data section.
    /// The schemas and the channels are taken from `summary`, because a range can hold their definitions.
    /// A range of `message_indexes` has the Message Index records of a skipped chunk. `next` returns a message
    /// with only `channel_index` and `log_time` for each of their entries, in the order of the messages in the chunk.
    void skipRanges(SeekableReadBuffer & seekable_in_, const MCAPSummary & summary, MCAPRanges ranges, MCAPRanges message_indexes);

    /// Returns false at the end of the file.
    bool next(MCAPMessage & message);

    /// The ones defined so far, in the order of their definition. The lists only grow.
    [[nodiscard]] const VectorWithMemoryTracking<MCAPChannel> & getChannels() const { return channels; }
    /// The first schema, with the id 0, is the one of the channels without a schema.
    [[nodiscard]] const VectorWithMemoryTracking<MCAPSchema> & getSchemas() const { return schemas; }
    [[nodiscard]] size_t getSchemaIndex(const MCAPChannel & channel) const { return schema_index_by_id[channel.schema_id]; }

private:
    enum class Section : UInt8
    {
        Magic,
        Data,
        Summary,
        End,
    };

    class Decompressor;

    ReadBuffer & in;
    const bool verify_checksums;
    const bool allow_truncated_file;
    Section section = Section::Magic;

    VectorWithMemoryTracking<MCAPSchema> schemas;
    VectorWithMemoryTracking<MCAPChannel> channels;
    VectorWithMemoryTracking<UInt32> schema_index_by_id;
    VectorWithMemoryTracking<UInt32> channel_index_by_id;

    /// Set by `skipRanges`.
    SeekableReadBuffer * seekable_in = nullptr;
    MCAPRanges skipped_ranges;
    size_t next_skipped_range = 0;
    MCAPRanges message_index_ranges;
    size_t next_message_index_range = 0;
    UInt64 data_end = 0;

    struct MessageIndexEntry
    {
        UInt64 offset = 0;
        UInt64 log_time = 0;
        size_t channel_index = 0;
    };

    /// The entries of the current chunk that `next` did not return yet.
    VectorWithMemoryTracking<MessageIndexEntry> message_index_entries;
    size_t next_message_index_entry = 0;

    /// The rest of the current chunk. It can point into the working buffer of `in`, so `in` is not read until it is empty.
    std::string_view chunk_records;

    /// Holds a record that is not contiguous in the working buffer of `in`.
    PaddedPODArray<char> record_buffer;
    PaddedPODArray<char> chunk_buffer;
    std::unique_ptr<Decompressor> decompressor;

    void addSchema(MCAPSchema schema);
    void addChannel(MCAPChannel channel);
    void readMessage(std::string_view record, MCAPMessage & message) const;
    void readMessageIndexes(UInt64 end);
    void openChunk(std::string_view record);
    bool endTruncatedFile();
};

}
