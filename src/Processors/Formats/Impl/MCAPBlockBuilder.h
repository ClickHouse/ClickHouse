#pragma once

#include <Formats/FormatSettings.h>
#include <Processors/Chunk.h>
#include <Processors/Formats/Impl/MCAPColumns.h>
#include <Processors/Formats/Impl/MCAPMessageDecoder.h>
#include <Processors/Formats/Impl/MCAPMessages.h>

#include <span>

namespace DB
{

class Block;

/// Turns messages into blocks. `build` is thread-safe, `update` is not.
class MCAPBlockBuilder
{
public:
    /// By channel, null until its first message.
    using ChannelDecoders = VectorWithMemoryTracking<std::unique_ptr<MCAPMessageDecoder>>;
    /// By `message_columns`. Each thread has its own.
    using Decoders = VectorWithMemoryTracking<ChannelDecoders>;

    /// `json_paths` are by column, see `ReadFromFormatInfo::json_paths_to_read`.
    MCAPBlockBuilder(
        const Block & header_, const NameToNameSetMap & json_paths, const MCAPChannels & channels_, const FormatSettings & format_settings_);

    /// Call it after adding channels.
    void update();

    [[nodiscard]] bool needsOnlyChannelAndLogTime() const;

    /// Takes the messages of one block from the front of `messages`.
    [[nodiscard]] Chunk build(std::span<const MCAPMessage> & messages, Decoders & decoders) const;

private:
    struct Column
    {
        MCAPColumn source{};
        size_t position = 0;
        /// Only for the columns with one value per channel, such as `topic`.
        ColumnPtr channel_values;
    };

    struct MessageColumns
    {
        MCAPMessageColumns columns;
        VectorWithMemoryTracking<size_t> positions;
    };

    const Block & header;
    const MCAPChannels & channels;
    const FormatSettings & format_settings;

    VectorWithMemoryTracking<Column> columns;
    /// `JSON` is decoded apart from the typed fields, because it can have a field `null` and a tuple cannot.
    VectorWithMemoryTracking<MessageColumns> message_columns;

    size_t row_bytes = 0;
    size_t num_known_channels = 0;

    [[nodiscard]] size_t getBlockSize(std::span<const MCAPMessage> messages) const;

    void makeColumns(std::span<const MCAPMessage> messages, Columns & res) const;
    [[nodiscard]] Columns
    decode(std::span<const MCAPMessage> messages, const MCAPMessageColumns & decoded_columns, ChannelDecoders & decoders) const;
    [[nodiscard]] ColumnPtr castTo(size_t position, const ColumnPtr & values, const DataTypePtr & values_type) const;
};

}
