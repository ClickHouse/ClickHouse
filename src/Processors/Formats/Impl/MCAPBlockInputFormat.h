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

    /// Zero means unknown.
    size_t getApproxBytesReadForChunk() const override { return std::max<size_t>(num_bytes_read, 1); }
    size_t getApproxRowsReadForChunk() const override { return num_rows_read; }
    std::pair<size_t, size_t> getApproxRowsAndBytesReadAfterLastChunk() const override { return {num_rows_read, num_bytes_read}; }

    void setJSONPathsToRead(const NameToNameSetMap & paths) override { json_paths_to_read = paths; }

    void resetReadBuffer() override;

protected:
    Chunk read() override;

private:
    const FormatSettings format_settings;
    const UInt64 max_part_size;
    const bool is_remote;
    const FormatParserSharedResourcesPtr parser_shared_resources;
    const FormatFilterInfoPtr format_filter_info;
    NameToNameSetMap json_paths_to_read;

    bool is_open = false;
    MCAPChannels channels;
    std::optional<MCAPFilter> filter;
    std::optional<MCAPBlockBuilder> builder;

    /// The rows left to return if the query needs only their number.
    std::optional<UInt64> rows_to_count;

    /// For a file with a complete index.
    std::optional<MCAPPartsReader> parts_reader;

    /// For the other files.
    std::optional<MCAPSequentialReader> sequential_reader;
    PaddedPODArray<char> records;
    MCAPMessages messages;
    std::span<const MCAPMessage> rest_messages;
    MCAPBlockBuilder::Decoders decoders;

    size_t num_rows_read = 0;
    size_t num_bytes_read = 0;

    /// A table takes the format settings only from `CREATE TABLE`, so another topic in the query is an error.
    void checkTopicOfQuery() const;
    void open();
    /// Returns false if the file has to be read from its start.
    bool openParts(MCAPFile & file, const MCAPSummary & summary);
    /// Returns false at the end of the file. A block can be empty.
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
    DataTypePtr readMessageType();
};

}
