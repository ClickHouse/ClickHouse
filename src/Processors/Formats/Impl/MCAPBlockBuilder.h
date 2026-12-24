#pragma once

#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Core/Names.h>
#include <Formats/FormatSettings.h>
#include <Processors/Chunk.h>
#include <Processors/Formats/Impl/MCAPColumns.h>
#include <Processors/Formats/Impl/MCAPMessageDecoder.h>
#include <Processors/Formats/Impl/MCAPMessages.h>

#include <memory>
#include <optional>
#include <span>

namespace DB
{

class ActionsDAG;
class Block;
class ExpressionActions;
struct FormatFilterInfo;

/// A block of the format with what was read to make it.
struct MCAPBlock
{
    /// It has no rows if no message passes the filters.
    Chunk chunk;
    size_t num_messages = 0;
    UInt64 num_bytes = 0;
};

/// Makes the blocks of the format from messages. It applies the row policy and PREWHERE first, and makes the columns that they do not
/// need only for the rows that pass. Several threads can use one builder.
class MCAPBlockBuilder
{
public:
    /// What one thread keeps between the calls of `build`.
    struct Decoders
    {
        /// For each channel, not set before its first message. An encoding that is not supported has a null.
        VectorWithMemoryTracking<std::optional<MCAPMessageDecoderPtr>> json;
        /// For each step and channel, null before the first message of the channel.
        VectorWithMemoryTracking<VectorWithMemoryTracking<MCAPTypedMessageDecoderPtr>> typed;
        /// The messages of the block that passed the filters so far.
        MCAPMessages passed_messages;
    };

    /// `filter_info` can be null. The channels can change only between the calls of `build`.
    MCAPBlockBuilder(const Block & header_, const MCAPChannels & channels_, const FormatSettings & format_settings_, const FormatFilterInfo * filter_info);
    ~MCAPBlockBuilder();

    /// Has to be called after new channels.
    void update();

    /// Whether the message indexes, which have only the channel and the time of a message, are enough for the blocks.
    [[nodiscard]] bool needsOnlyChannelAndLogTime() const;

    /// Makes a block from the first messages and removes them from `messages`.
    [[nodiscard]] MCAPBlock build(std::span<const MCAPMessage> & messages, Decoders & decoders) const;

private:
    struct Column
    {
        MCAPColumn source{};
        /// For `MCAPColumn::Message`, the field that is needed. Empty for the whole message.
        String path;
        String name;
        DataTypePtr type;
        /// For a property of a channel, its value for each channel in the type of the format.
        ColumnPtr channel_values;
    };

    /// The columns that are made together, and then the actions on them.
    struct Step
    {
        VectorWithMemoryTracking<Column> columns;
        /// The columns that are made from the messages without JSON.
        MCAPMessageColumns typed_message_columns;
        /// Null in the last step, which makes the rest of the header.
        std::shared_ptr<const ExpressionActions> actions;
        /// Empty if the actions only compute columns.
        String filter_column_name;
        /// The columns that the next steps or the header have.
        NameSet needed_later;
    };

    using NamedColumns = UnorderedMapWithMemoryTracking<String, ColumnPtr>;

    const Block & header;
    const MCAPChannels & channels;
    const FormatSettings & format_settings;
    VectorWithMemoryTracking<Step> steps;

    /// The bytes that each row has whatever its message is.
    size_t row_bytes = 0;
    /// How many bytes of a block a byte of a message can give.
    size_t message_bytes_ratio = 0;
    /// The bytes that each row copies from its channel.
    VectorWithMemoryTracking<UInt64> channel_bytes;
    size_t num_known_channels = 0;

    /// The number of the messages, from the first one, that make one block.
    [[nodiscard]] size_t getBlockSize(std::span<const MCAPMessage> messages) const;
    [[nodiscard]] Chunk buildChunk(std::span<const MCAPMessage> messages, Decoders & decoders) const;

    void addStep(const NamesAndTypesList & inputs, NameSet & made_columns);
    void addActions(const ActionsDAG & dag, const String & filter_column_name, const FormatFilterInfo & filter_info, NameSet & made_columns);

    void makeColumns(size_t step_index, std::span<const MCAPMessage> messages, Decoders & decoders, NamedColumns & columns) const;
    void decodeAsJSON(const Step & step, std::span<const MCAPMessage> messages, Decoders & decoders, NamedColumns & columns) const;
    void decodeAsColumns(size_t step_index, std::span<const MCAPMessage> messages, Decoders & decoders, NamedColumns & columns) const;
    void castTo(const Column & column, const ColumnPtr & values, const DataTypePtr & type, NamedColumns & columns) const;
};

}
