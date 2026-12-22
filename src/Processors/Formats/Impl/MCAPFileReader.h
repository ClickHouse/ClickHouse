#pragma once

#include <Processors/Formats/Impl/MCAPRecords.h>

#include <memory>

namespace DB
{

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
    MCAPFileReader(ReadBuffer & in_, bool verify_checksums_);
    ~MCAPFileReader();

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
    Section section = Section::Magic;

    VectorWithMemoryTracking<MCAPSchema> schemas;
    VectorWithMemoryTracking<MCAPChannel> channels;
    VectorWithMemoryTracking<UInt32> schema_index_by_id;
    VectorWithMemoryTracking<UInt32> channel_index_by_id;

    /// The rest of the current chunk. It can point into the working buffer of `in`, so `in` is not read until it is empty.
    std::string_view chunk_records;

    /// Holds a record that is not contiguous in the working buffer of `in`.
    PaddedPODArray<char> record_buffer;
    PaddedPODArray<char> chunk_buffer;
    std::unique_ptr<Decompressor> decompressor;

    void addSchema(std::string_view record);
    void addChannel(std::string_view record);
    void readMessage(std::string_view record, MCAPMessage & message) const;
    void openChunk(std::string_view record);
};

}
