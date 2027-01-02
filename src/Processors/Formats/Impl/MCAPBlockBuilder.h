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

/// Makes the blocks of the format from messages. Several threads can use one builder.
class MCAPBlockBuilder
{
public:
    /// A decoder for each channel, null before the first message of the channel.
    using ChannelDecoders = VectorWithMemoryTracking<std::unique_ptr<MCAPMessageDecoder>>;
    /// What one thread keeps between the calls of `build`.
    using Decoders = VectorWithMemoryTracking<ChannelDecoders>;

    /// The channels can change only between the calls of `build`.
    MCAPBlockBuilder(const Block & header_, const MCAPChannels & channels_, const FormatSettings & format_settings_);

    /// Has to be called after new channels.
    void update();

    /// Whether the message indexes, which have only the channel and the time of a message, are enough for the blocks.
    [[nodiscard]] bool needsOnlyChannelAndLogTime() const;

    /// Makes a block from the first messages and removes them from `messages`.
    [[nodiscard]] Chunk build(std::span<const MCAPMessage> & messages, Decoders & decoders) const;

private:
    struct Column
    {
        MCAPColumn source{};
        /// In the header.
        size_t position = 0;
        /// For a property of a channel, its value for each channel in the type of the format.
        ColumnPtr channel_values;
    };

    /// The columns that one decoder makes.
    struct MessageColumns
    {
        MCAPMessageColumns columns;
        /// In the header.
        VectorWithMemoryTracking<size_t> positions;
    };

    const Block & header;
    const MCAPChannels & channels;
    const FormatSettings & format_settings;

    VectorWithMemoryTracking<Column> columns;
    /// The type JSON takes all the fields, also the ones that a tuple cannot name, so it is decoded apart from the columns of the fields.
    VectorWithMemoryTracking<MessageColumns> message_columns;

    /// The bytes that a row has besides its message.
    size_t row_bytes = 0;
    size_t num_known_channels = 0;

    /// The number of the messages, from the first one, that make one block.
    [[nodiscard]] size_t getBlockSize(std::span<const MCAPMessage> messages) const;

    void makeColumns(std::span<const MCAPMessage> messages, Columns & res) const;
    [[nodiscard]] Columns
    decode(std::span<const MCAPMessage> messages, const MCAPMessageColumns & decoded_columns, ChannelDecoders & decoders) const;
    [[nodiscard]] ColumnPtr castTo(size_t position, const ColumnPtr & values, const DataTypePtr & values_type) const;
};

}
