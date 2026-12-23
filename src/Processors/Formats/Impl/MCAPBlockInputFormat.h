#pragma once

#include <Core/Range.h>
#include <Formats/FormatSettings.h>
#include <Processors/Formats/IInputFormat.h>
#include <Processors/Formats/ISchemaReader.h>
#include <Processors/Formats/Impl/MCAPFileReader.h>
#include <Processors/Formats/Impl/MCAPMessageDecoder.h>

#include <optional>

namespace DB
{

class KeyCondition;
struct FormatFilterInfo;
using FormatFilterInfoPtr = std::shared_ptr<FormatFilterInfo>;

/// Produces one row per message of an MCAP file, with the properties of its channel and schema.
class MCAPBlockInputFormat final : public IInputFormat
{
public:
    MCAPBlockInputFormat(
        ReadBuffer & in_,
        SharedHeader header_,
        const FormatSettings & format_settings_,
        bool is_remote_fs_,
        FormatFilterInfoPtr format_filter_info_);

    String getName() const override { return "MCAPBlockInputFormat"; }

    size_t getApproxBytesReadForChunk() const override { return approx_bytes_read_for_chunk; }

protected:
    Chunk read() override;

private:
    const FormatSettings format_settings;
    const bool is_remote_fs;
    const FormatFilterInfoPtr format_filter_info;

    /// The MCAP column of each column of the header.
    VectorWithMemoryTracking<size_t> column_indexes;

    std::optional<MCAPFileReader> reader;
    /// Not null if `reader` skips chunks.
    SeekableReadBuffer * seekable_in = nullptr;

    /// The condition of the query. It is null if it cannot show that a channel or a chunk has no rows for the query.
    std::shared_ptr<const KeyCondition> key_condition;
    DataTypes key_types;
    /// The key column of `key_condition` for each MCAP column whose values the condition can use.
    VectorWithMemoryTracking<std::optional<size_t>> key_columns;
    /// For each channel of `reader`, whether the condition allows its messages. Zero if it is not known yet.
    VectorWithMemoryTracking<UInt8> channel_verdicts;

    /// The number of messages by the statistics of the file that `read` did not return yet, for a query that only counts rows.
    std::optional<UInt64> rows_to_count;

    /// The position in the current block of each channel and schema of `reader`, `not_in_block` before its first row.
    VectorWithMemoryTracking<UInt32> channel_positions;
    VectorWithMemoryTracking<UInt32> schema_positions;

    /// The decoder of each channel of `reader`, which is null for an encoding that is not supported. Not set before the first message.
    VectorWithMemoryTracking<std::optional<MCAPMessageDecoderPtr>> decoders;

    size_t data_bytes_of_previous_block = 0;
    size_t approx_bytes_read_for_chunk = 0;

    void open();
    /// Writes the message as a JSON object.
    void decodeMessage(const MCAPMessage & message, WriteBuffer & out, MCAPOmittedPaths * omitted);
    void initKeyCondition();
    /// The values of the channel are points, and the other columns are not limited.
    Hyperrectangle getRanges(const MCAPChannel & channel, const MCAPSchema & schema) const;
    bool canHaveRows(const Hyperrectangle & ranges) const;
    /// Finds by the index of chunks what `reader` skips and which message indexes it reads instead of chunks.
    /// Returns false if the whole file is read.
    bool planRanges(const MCAPSummary & summary, bool can_use_message_index, MCAPRanges & skipped, MCAPRanges & message_indexes) const;
};

class MCAPSchemaReader final : public ISchemaReader
{
public:
    explicit MCAPSchemaReader(ReadBuffer & in_);

    NamesAndTypesList readSchema() override;
};

}
