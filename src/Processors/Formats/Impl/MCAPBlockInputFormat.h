#pragma once

#include <Formats/FormatSettings.h>
#include <Processors/Formats/IInputFormat.h>
#include <Processors/Formats/ISchemaReader.h>
#include <Processors/Formats/Impl/MCAPBlockBuilder.h>
#include <Processors/Formats/Impl/MCAPFilter.h>
#include <Processors/Formats/Impl/MCAPPartsReader.h>
#include <Processors/Formats/Impl/MCAPSequentialReader.h>

#include <algorithm>
#include <optional>

namespace DB
{

using FormatFilterInfoPtr = std::shared_ptr<FormatFilterInfo>;
using FormatParserSharedResourcesPtr = std::shared_ptr<FormatParserSharedResources>;

/// Produces one row per message of an MCAP file, with the properties of its channel and schema.
class MCAPBlockInputFormat final : public IInputFormat
{
public:
    MCAPBlockInputFormat(
        ReadBuffer & in_,
        SharedHeader header_,
        const FormatSettings & format_settings_,
        UInt64 max_part_size_,
        bool is_remote_,
        FormatParserSharedResourcesPtr parser_shared_resources_,
        FormatFilterInfoPtr format_filter_info_);

    String getName() const override { return "MCAPBlockInputFormat"; }

    /// Zero would mean that the bytes are not known.
    size_t getApproxBytesReadForChunk() const override { return std::max<size_t>(num_bytes_read, 1); }
    size_t getApproxRowsReadForChunk() const override { return num_rows_read; }
    std::pair<size_t, size_t> getApproxRowsAndBytesReadAfterLastChunk() const override { return {num_rows_read, num_bytes_read}; }

    void resetReadBuffer() override;

protected:
    Chunk read() override;

private:
    const FormatSettings format_settings;
    /// See `MCAPReadOptions`.
    const UInt64 max_part_size;
    const bool is_remote;
    const FormatParserSharedResourcesPtr parser_shared_resources;
    const FormatFilterInfoPtr format_filter_info;

    bool is_open = false;
    MCAPChannels channels;
    std::optional<MCAPFilter> filter;
    std::optional<MCAPBlockBuilder> builder;

    /// The number of messages by the statistics of the file that `read` did not return yet, for a query that only counts rows.
    std::optional<UInt64> rows_to_count;

    /// Reads the file by its index of chunks.
    std::optional<MCAPPartsReader> parts_reader;

    /// Otherwise the file is read from its start.
    std::optional<MCAPSequentialReader> sequential_reader;
    PaddedPODArray<char> records;
    MCAPMessages messages;
    std::span<const MCAPMessage> rest_messages;
    MCAPBlockBuilder::Decoders decoders;

    /// To make the last chunk, or after it.
    size_t num_rows_read = 0;
    size_t num_bytes_read = 0;

    /// The engine of a table takes the settings of the format from `CREATE TABLE`, so the topic of the query would be ignored.
    void checkTopicOfQuery() const;
    void open();
    /// Returns false if the file has to be read from its start.
    bool openParts(MCAPFile & file, const MCAPSummary & summary);
    /// Returns false at the end of the file. A block can have no rows.
    bool readBlockFromStart(Chunk & block);
};

class MCAPSchemaReader final : public ISchemaReader
{
public:
    MCAPSchemaReader(ReadBuffer & in_, const FormatSettings & format_settings_);

    NamesAndTypesList readSchema() override;

private:
    const FormatSettings format_settings;

    MCAPChannels readChannels();
    /// The type of the messages of the topic from the settings. It is null if their schema does not tell it.
    DataTypePtr readMessageType();
};

}
