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
    /// What one thread keeps between the calls of `build`: a decoder for each channel, null before the first message of the channel.
    using Decoders = VectorWithMemoryTracking<std::unique_ptr<MCAPMessageDecoder>>;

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

    const Block & header;
    const MCAPChannels & channels;
    const FormatSettings & format_settings;

    VectorWithMemoryTracking<Column> columns;
    MCAPMessageColumns message_columns;
    /// Of `message_columns` in the header.
    VectorWithMemoryTracking<size_t> message_column_positions;

    /// The bytes that each row has whatever its message is.
    size_t row_bytes = 0;
    /// How many bytes of a block a byte of a message can give.
    size_t message_bytes_ratio = 0;
    /// The bytes that each row copies from its channel.
    VectorWithMemoryTracking<UInt64> channel_bytes;
    size_t num_known_channels = 0;

    /// The number of the messages, from the first one, that make one block.
    [[nodiscard]] size_t getBlockSize(std::span<const MCAPMessage> messages) const;

    void makeColumns(std::span<const MCAPMessage> messages, Columns & res) const;
    void makeMessageColumns(std::span<const MCAPMessage> messages, Decoders & decoders, Columns & res) const;
    /// Decodes the messages and puts the rows of different channels in the order of the messages.
    [[nodiscard]] Columns decode(std::span<const MCAPMessage> messages, Decoders & decoders) const;
    [[nodiscard]] ColumnPtr castTo(size_t position, const ColumnPtr & values, const DataTypePtr & values_type) const;
};

}
